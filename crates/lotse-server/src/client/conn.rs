//! What every client connection task does, whatever protocol it speaks: the
//! session and its ends (revocation, an access token's expiry), the writer,
//! the inventory of certificates, and holding a throttled connection's data
//! requests (ADR 0148). The native protocol ([`super::serve`]) and Kafka
//! ([`crate::kafka::serve`]) each decode frames and answer their own sign-in
//! requests; the rest they hand to [`Connection::dispatch`].

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use lotse_rt::{Clock, Conn, Instant, Runtime, Spawn};

use super::session::Session;
use super::{ClientRequest, NOTE_CERT_EVERY, NetStats, Outbox, TOKEN_RECHECK, hold, write_to};
use crate::auth::Auth;
use crate::signal::{Signal, before, race};

/// Hands a request to the node's main loop.
pub(crate) type Commands = Arc<dyn Fn(ClientRequest) + std::marker::Send + Sync>;

/// One client connection, from the reader's side.
pub(crate) struct Connection<R: Runtime> {
    rt: R,
    conn: Arc<R::Conn>,
    /// Who the connection acts as.
    pub(crate) session: Session<R>,
    /// Answers and pushes on their way out.
    pub(crate) outbox: Arc<Outbox>,
    net: Arc<NetStats>,
    /// The node stops.
    pub(crate) stop: Signal,
    closed: Signal,
    writer: <R as Spawn>::JoinHandle<()>,
    held: hold::Hold<ClientRequest>,
    /// When the certificate was last noted for the inventory.
    noted: Instant,
    commands: Commands,
}

impl<R: Runtime> Connection<R> {
    /// Starts serving `conn`: its session from what the handshake proved,
    /// and its writer. A connection through a Kafka listener (`kafka`)
    /// answers in Kafka's protocol ([`Outbox::kafka`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open(
        rt: R,
        conn: R::Conn,
        peer: String,
        commands: Commands,
        net: Arc<NetStats>,
        stop: Signal,
        auth: Arc<Auth<R>>,
        kafka: Option<Arc<crate::kafka::KafkaListener>>,
    ) -> Connection<R> {
        let now_ms = unix_ms(&rt);
        // A runtime that verifies peers speaks TLS on every connection; one
        // that does not is plain TCP, allowed only on loopback (ADR 0037).
        let tls = rt.verifies_peers();
        let session =
            Session::new(auth, conn.peer_identity(), conn.peer_cert(), peer.clone(), now_ms, kafka.is_some(), tls);
        // The inventory learns of the certificate now, and again every so
        // often while the connection lives (ADR 0091).
        session.note_cert(now_ms);
        let conn = Arc::new(conn);
        let outbox = match kafka {
            Some(listener) => Outbox::kafka(listener),
            None => Outbox::default(),
        };
        let outbox = Arc::new(Outbox { peer, presented: session.presented(), ..outbox });
        let closed = Signal::default();
        let writer = rt.spawn(write_to(conn.clone(), outbox.clone(), net.clone(), stop.clone(), closed.clone()));
        let noted = rt.now();
        Connection {
            rt,
            conn,
            session,
            outbox,
            net,
            stop,
            closed,
            writer,
            held: hold::Hold::default(),
            noted,
            commands,
        }
    }

    /// The next frame to serve; `None` once the connection is to close:
    /// the client went away or broke the framing, the node stops, the
    /// session was revoked or its token expired. Held requests whose pause
    /// ended go to the main loop first.
    pub(crate) async fn next(&mut self) -> Option<Bytes> {
        loop {
            // A revoked session ends the connection, also while it waits
            // (ADR 0070); the client then authenticates afresh.
            let changed = self.session.revocations_changed();
            // A Kafka close (a refused produce with acks=0) ends reading.
            if self.ended() || self.outbox.ending.is_set() {
                return None;
            }
            // Held data requests whose pause ended are served first, in
            // order (ADR 0148); a connection that holds too many is not read
            // until its next pause ends.
            for req in self.held.due(self.outbox.pauses(), self.rt.now()) {
                (self.commands)(req);
            }
            let wake = self.held.wake(self.outbox.pauses());
            // A session signed in with an access token ends with the token,
            // and the connection with it, also while it waits (ADR 0133).
            // It wakes at least every `TOKEN_RECHECK` to compare the token's
            // expiry with the wall clock, which may have stepped forward
            // past it while monotonic time did not.
            let closes_at = self.session.closes_at();
            let rt = &self.rt;
            let ends = async {
                let token = closes_at.map(|t| t.saturating_duration_since(rt.now()).min(TOKEN_RECHECK));
                let pause = wake.map(|t| t.saturating_duration_since(rt.now()));
                match token.into_iter().chain(pause).min() {
                    Some(d) => rt.sleep(d).await,
                    None => std::future::pending().await,
                }
            };
            if self.held.full() {
                if race(ends, &[&self.stop, &changed, &self.outbox.ending]).await.is_none() && self.stop.is_set() {
                    return None;
                }
                continue;
            }
            let frame = match race(before(self.conn.recv(), ends), &[&self.stop, &changed, &self.outbox.ending]).await {
                Some(Some(Ok(Some(frame)))) => frame,
                // The token expired, or it is time to compare its expiry
                // with the wall clock: the checks above end the connection
                // if so.
                Some(None) => continue,
                None if !self.stop.is_set() => continue,
                _ => return None,
            };
            // The wall clock may have stepped past the token's expiry while
            // the connection waited, less than a `TOKEN_RECHECK` ago: such a
            // frame is not served.
            if self.ended() {
                return None;
            }
            NetStats::add(&self.net.client_in, frame.len());
            if self.rt.now() - self.noted >= NOTE_CERT_EVERY {
                self.noted = self.rt.now();
                self.session.note_cert(unix_ms(&self.rt));
            }
            return Some(frame);
        }
    }

    /// Whether the session ended: revoked (recorded in the audit log) or
    /// its token expired.
    fn ended(&self) -> bool {
        let now_ms = unix_ms(&self.rt);
        if self.session.revoked(now_ms) {
            self.session.record_revoked(now_ms);
            return true;
        }
        self.session.closes_at().is_some_and(|t| self.rt.now() >= t)
    }

    /// Hands `req` to the main loop, or holds it while its direction `dir`
    /// is paused (ADR 0148).
    pub(crate) fn dispatch(&mut self, dir: Option<hold::Dir>, req: ClientRequest) {
        if let Some(req) = self.held.offer(dir, req, self.outbox.pauses(), self.rt.now()) {
            (self.commands)(req);
        }
    }

    /// Hands `req` to the main loop, or holds it behind a request held in
    /// direction `dir`, which it must not overtake; a pause alone does not
    /// hold it.
    pub(crate) fn dispatch_after(&mut self, dir: hold::Dir, req: ClientRequest) {
        if let Some(req) = self.held.follow(dir, req) {
            (self.commands)(req);
        }
    }

    /// Hands `req` to the main loop at once, never held.
    pub(crate) fn send(&self, req: ClientRequest) {
        (self.commands)(req);
    }

    /// One SASL step; `None` if the node stopped meanwhile.
    pub(crate) async fn authenticate(
        &mut self,
        req: &lotse_proto::SaslAuthenticateRequest,
    ) -> Option<super::session::Step> {
        race(self.session.authenticate(&self.rt, req), &[&self.stop]).await
    }

    /// Records a sign-in refused before the session judged it (see
    /// [`Session::record_refused`]).
    pub(crate) fn record_refused(&mut self, sasl: Option<&[u8]>) {
        let now_ms = unix_ms(&self.rt);
        self.session.record_refused(now_ms, sasl);
    }

    /// Who the connection acts as now, and how it signed in; `None` before
    /// it signed in or after its session ended.
    pub(crate) fn principal(&self) -> Option<(crate::auth::Principal, u8)> {
        let p = self.session.principal(self.rt.now())?;
        Some((p.clone(), self.session.mechanism()))
    }

    /// Ends the connection: what is queued still goes out, then the writer
    /// stops and the connection's subscriptions end.
    pub(crate) async fn close(self) {
        self.closed.set();
        self.outbox.closed.store(true, Ordering::Release);
        self.writer.await;
    }
}

/// Now, in ms since the Unix epoch.
fn unix_ms<R: Clock>(rt: &R) -> u64 {
    u64::try_from(rt.unix_time().as_millis()).unwrap_or(u64::MAX)
}
