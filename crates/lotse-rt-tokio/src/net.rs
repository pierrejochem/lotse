//! Frames over TCP, inside TLS 1.3 or, on loopback only, plain.

use std::future::Future;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use lotse_rt::{CertInfo, Conn, Link, Listener, MAX_FRAME, Net, PeerIdentity};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, mpsc};

use crate::TokioRuntime;
use crate::tls::{TlsConfig, chain_identity};

/// How a runtime talks to the network.
#[derive(Debug, Clone)]
pub(crate) enum Security {
    /// Not chosen: the network is refused, so nobody runs plaintext by
    /// accident.
    Unset,
    /// Plain TCP, loopback only.
    Plain,
    /// TLS 1.3, with material that may be replaced while running.
    Tls(Arc<Shared>),
}

/// TLS material shared by a runtime and its clones, and the connections made
/// with it, so that new material reaches every listener and connection.
#[derive(Debug)]
pub(crate) struct Shared {
    current: RwLock<TlsConfig>,
    conns: Mutex<Vec<Weak<Watch>>>,
}

/// What a reload needs to know about one connection: the certificate the
/// other end showed, and a way to end it.
#[derive(Debug)]
struct Watch {
    cert: Vec<u8>,
    /// When the certificate stops being valid: the connection ends then
    /// (ADR 0068). `None` if its end does not fit a clock.
    expires: Option<tokio::time::Instant>,
    closed: AtomicBool,
    wake: Notify,
}

/// What a certificate (DER) says about itself: issuer fingerprint, serial and
/// validity, for revoking it by serial (ADR 0090, issuer as in ADR 0096).
pub(crate) fn cert_info(cert: &[u8]) -> Option<CertInfo> {
    let f = lotse_auth::x509::facts(cert)?;
    Some(CertInfo { issuer: f.issuer, serial: f.serial, not_before_ms: f.not_before_ms, not_after_ms: f.not_after_ms })
}

/// The moment `cert` (DER) expires, on Tokio's clock.
fn expiry(cert: &[u8]) -> Option<tokio::time::Instant> {
    let (_, c) = x509_parser::parse_x509_certificate(cert).ok()?;
    let not_after = u64::try_from(c.validity().not_after.timestamp()).ok()?;
    // This crate is the one that reads the real clock (rule 1).
    #[allow(clippy::disallowed_methods)]
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok()?.as_secs();
    // A second past the last second it is valid in.
    let left = Duration::from_secs(not_after.saturating_sub(now) + 1);
    tokio::time::Instant::now().checked_add(left)
}

impl Shared {
    pub(crate) fn new(tls: TlsConfig) -> Arc<Shared> {
        Arc::new(Shared { current: RwLock::new(tls), conns: Mutex::new(Vec::new()) })
    }

    pub(crate) fn current(&self) -> TlsConfig {
        self.current.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Remembers a connection whose other end showed `cert`, so that a later
    /// revocation, or the certificate's expiry, can end it.
    fn watch(&self, cert: Option<&rustls::pki_types::CertificateDer<'_>>) -> Option<Arc<Watch>> {
        let cert = cert?;
        let w = Arc::new(Watch {
            cert: cert.to_vec(),
            expires: expiry(cert),
            closed: AtomicBool::new(false),
            wake: Notify::new(),
        });
        let mut conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        conns.retain(|c| c.strong_count() > 0);
        conns.push(Arc::downgrade(&w));
        Some(w)
    }

    /// Takes `tls` for every handshake from now on and ends the connections
    /// whose certificate it revokes; returns how many.
    pub(crate) fn reload(&self, tls: TlsConfig) -> usize {
        let mut closed = 0;
        {
            let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
            for w in conns.iter().filter_map(Weak::upgrade) {
                if tls.revokes(&w.cert) && !w.closed.swap(true, Ordering::SeqCst) {
                    w.wake.notify_waiters();
                    closed += 1;
                }
            }
        }
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = tls;
        closed
    }
}

/// How long a TLS handshake may take before the connection is dropped.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a TCP connect may take. An address whose host is gone (a
/// replaced Kubernetes pod's) answers nothing, and the kernel's own limit
/// is about two minutes (ADR 0130).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long data written may stay unacknowledged before the connection
/// fails, so that writes into an address nobody answers at fail within
/// seconds rather than TCP's retransmission limit of many minutes
/// (`TCP_USER_TIMEOUT`, Linux; ADR 0130).
#[cfg(any(target_os = "linux", target_os = "android"))]
const UNACKED_TIMEOUT: Duration = Duration::from_secs(10);

/// Connects to `addr` within [`CONNECT_TIMEOUT`], tuned like every
/// connection.
async fn tcp_connect(addr: &str) -> io::Result<tokio::net::TcpStream> {
    let tcp = tokio::time::timeout(CONNECT_TIMEOUT, tokio::net::TcpStream::connect(addr))
        .await
        .map_err(|_| io::Error::new(ErrorKind::TimedOut, format!("connecting to {addr} timed out")))??;
    tune(&tcp)?;
    Ok(tcp)
}

/// No delay for small frames, and a bound on unacknowledged data.
fn tune(tcp: &tokio::net::TcpStream) -> io::Result<()> {
    tcp.set_nodelay(true)?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket2::SockRef::from(tcp).set_tcp_user_timeout(Some(UNACKED_TIMEOUT))?;
    Ok(())
}

/// Handshaken connections waiting for `accept`.
const BACKLOG: usize = 128;

fn unset() -> io::Error {
    io::Error::new(
        ErrorKind::PermissionDenied,
        "the network is not configured: give the runtime TLS (with_tls), or allow plain TCP on loopback \
         (plaintext_on_loopback)",
    )
}

/// Plain TCP may only reach this machine: every address `addr` resolves to
/// must be a loopback address.
async fn loopback_only(addr: &str) -> io::Result<()> {
    let resolved: Vec<std::net::SocketAddr> = tokio::net::lookup_host(addr).await?.collect();
    if resolved.is_empty() || resolved.iter().any(|a| !a.ip().is_loopback()) {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!("{addr} is not a loopback address; plain TCP is only allowed on loopback, configure TLS"),
        ));
    }
    Ok(())
}

/// A listener. Connections are accepted and handshaken in the background,
/// each on its own, so a slow or hostile peer delays nobody else.
#[derive(Debug)]
pub struct TokioListener {
    addr: String,
    ready: tokio::sync::Mutex<mpsc::Receiver<(TokioConn, String)>>,
    acceptor: tokio::task::AbortHandle,
}

impl Drop for TokioListener {
    fn drop(&mut self) {
        // The accept task owns the socket: stopping it closes the port.
        self.acceptor.abort();
    }
}

/// The read half of a connection and the frame it is part way through.
/// The partial frame lives here, behind the connection's mutex, and not in
/// the `recv` future, so a `recv` dropped mid-frame (callers race it against
/// timers and signals) loses no bytes: the next `recv` goes on where it
/// stopped.
struct Reader {
    stream: Box<dyn AsyncRead + Send + Unpin>,
    /// The length prefix, `head_read` bytes of it read.
    head: [u8; 4],
    head_read: usize,
    /// The payload once the prefix is complete, `body_read` bytes of it read.
    body: BytesMut,
    body_read: usize,
    /// A read failed: the stream is out of step and every later `recv`
    /// fails too.
    failed: bool,
}

type Writer = Box<dyn AsyncWrite + Send + Unpin>;

/// A connection carrying length-prefixed frames, over TLS or plain TCP.
pub struct TokioConn {
    rd: tokio::sync::Mutex<Reader>,
    wr: tokio::sync::Mutex<Writer>,
    peer: Option<PeerIdentity>,
    /// What the other end's certificate says, if it showed one.
    cert: Option<CertInfo>,
    /// Set for TLS connections whose other end showed a certificate.
    watch: Option<Arc<Watch>>,
    /// The server name an accepting end was asked for (SNI).
    server_name: Option<String>,
}

impl std::fmt::Debug for TokioConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioConn").field("peer", &self.peer).finish()
    }
}

impl TokioConn {
    fn new<S: AsyncRead + AsyncWrite + Send + 'static>(
        stream: S,
        peer: Option<PeerIdentity>,
        cert: Option<CertInfo>,
        watch: Option<Arc<Watch>>,
    ) -> Self {
        let (rd, wr) = tokio::io::split(stream);
        TokioConn {
            rd: tokio::sync::Mutex::new(Reader {
                stream: Box::new(rd),
                head: [0; 4],
                head_read: 0,
                body: BytesMut::new(),
                body_read: 0,
                failed: false,
            }),
            wr: tokio::sync::Mutex::new(Box::new(wr)),
            peer,
            cert,
            watch,
            server_name: None,
        }
    }

    /// Runs `io` unless or until the connection ends: its other end's
    /// certificate is revoked (ADR 0060) or expires (ADR 0068). An ended
    /// connection fails every call from then on.
    async fn unless_revoked<T>(&self, io: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        let Some(w) = &self.watch else { return io.await };
        let revoked = || io::Error::new(ErrorKind::ConnectionAborted, "the other end's certificate was revoked");
        let expired = || io::Error::new(ErrorKind::ConnectionAborted, "the other end's certificate expired");
        let woken = w.wake.notified();
        // Checked after `notified` exists, so a revocation in between is not
        // missed.
        if w.closed.load(Ordering::SeqCst) {
            return Err(revoked());
        }
        let Some(at) = w.expires else {
            return tokio::select! {
                r = io => r,
                () = woken => Err(revoked()),
            };
        };
        if at <= tokio::time::Instant::now() {
            return Err(expired());
        }
        tokio::select! {
            r = io => r,
            () = woken => Err(revoked()),
            () = tokio::time::sleep_until(at) => Err(expired()),
        }
    }
}

/// The identity a handshake proved, checked against what the link demands:
/// a node link without a node certificate on the other end fails, as if the
/// handshake had.
fn checked(
    link: Link,
    certs: Option<&[rustls::pki_types::CertificateDer<'static>]>,
) -> io::Result<Option<PeerIdentity>> {
    let identity = certs.and_then(chain_identity);
    if link == Link::Node && !matches!(identity, Some(PeerIdentity::Node(_))) {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "a node link needs a node certificate (lotse://node/<id>) on the other end",
        ));
    }
    Ok(identity)
}

async fn handshake_in(
    tcp: tokio::net::TcpStream,
    cfg: Arc<rustls::ServerConfig>,
    link: Link,
    shared: Arc<Shared>,
) -> io::Result<TokioConn> {
    let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
    let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp))
        .await
        .map_err(|_| io::Error::new(ErrorKind::TimedOut, "TLS handshake timed out"))??;
    let certs = tls.get_ref().1.peer_certificates();
    let peer = checked(link, certs)?;
    let first = certs.and_then(|c| c.first());
    let watch = shared.watch(first);
    let cert = first.and_then(|c| cert_info(c.as_ref()));
    let server_name = tls.get_ref().1.server_name().map(str::to_owned);
    Ok(TokioConn { server_name, ..TokioConn::new(tls, peer, cert, watch) })
}

async fn accept_loop(
    tcp: tokio::net::TcpListener,
    tls: Option<Arc<Shared>>,
    link: Link,
    out: mpsc::Sender<(TokioConn, String)>,
) {
    loop {
        let (stream, peer) = match tcp.accept().await {
            Ok(c) => c,
            Err(e) => {
                // Out of file descriptors and the like: wait, then go on.
                tracing::warn!(error = %e, "accepting a connection failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        if tune(&stream).is_err() {
            continue;
        }
        let peer = peer.to_string();
        match &tls {
            None => {
                if out.send((TokioConn::new(stream, None, None, None), peer)).await.is_err() {
                    return;
                }
            }
            Some(shared) => {
                // The material of the moment: a reload reaches the next
                // handshake.
                let Some(cfg) = shared.current().server(link) else { continue };
                let (shared, out) = (shared.clone(), out.clone());
                tokio::spawn(async move {
                    match handshake_in(stream, cfg, link, shared).await {
                        Ok(conn) => {
                            let _ = out.send((conn, peer)).await;
                        }
                        Err(e) => tracing::debug!(%peer, error = %e, "TLS handshake refused"),
                    }
                });
            }
        }
    }
}

impl Net for TokioRuntime {
    type Conn = TokioConn;
    type Listener = TokioListener;

    fn listen(&self, addr: &str, link: Link) -> impl Future<Output = io::Result<TokioListener>> + Send {
        let (addr, security) = (addr.to_owned(), self.security.clone());
        async move {
            let tls = match &security {
                Security::Unset => return Err(unset()),
                Security::Plain => {
                    loopback_only(&addr).await?;
                    tracing::warn!(%addr, "listening with plain TCP: nothing is encrypted or authenticated");
                    None
                }
                Security::Tls(t) => {
                    t.current().server(link).ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidInput, "listening with TLS needs a certificate and key")
                    })?;
                    Some(t.clone())
                }
            };
            let tcp = tokio::net::TcpListener::bind(&addr).await?;
            let addr = tcp.local_addr()?.to_string();
            let (tx, rx) = mpsc::channel(BACKLOG);
            let acceptor = tokio::spawn(accept_loop(tcp, tls, link, tx)).abort_handle();
            Ok(TokioListener { addr, ready: tokio::sync::Mutex::new(rx), acceptor })
        }
    }

    fn connect(&self, addr: &str, link: Link) -> impl Future<Output = io::Result<TokioConn>> + Send {
        let (addr, security) = (addr.to_owned(), self.security.clone());
        async move {
            match security {
                Security::Unset => Err(unset()),
                Security::Plain => {
                    loopback_only(&addr).await?;
                    let tcp = tcp_connect(&addr).await?;
                    Ok(TokioConn::new(tcp, None, None, None))
                }
                Security::Tls(t) => {
                    let host = addr.rsplit_once(':').map_or(addr.as_str(), |(h, _)| h);
                    let host = host.trim_start_matches('[').trim_end_matches(']');
                    let name = ServerName::try_from(host.to_owned())
                        .map_err(|e| io::Error::new(ErrorKind::InvalidInput, format!("{host}: {e}")))?;
                    let tcp = tcp_connect(&addr).await?;
                    let connector = tokio_rustls::TlsConnector::from(t.current().client(link));
                    let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, connector.connect(name, tcp))
                        .await
                        .map_err(|_| io::Error::new(ErrorKind::TimedOut, "TLS handshake timed out"))??;
                    let certs = tls.get_ref().1.peer_certificates();
                    let peer = checked(link, certs)?;
                    let first = certs.and_then(|c| c.first());
                    let watch = t.watch(first);
                    let cert = first.and_then(|c| cert_info(c.as_ref()));
                    Ok(TokioConn::new(tls, peer, cert, watch))
                }
            }
        }
    }

    fn verifies_peers(&self) -> bool {
        matches!(self.security, Security::Tls(_))
    }
}

impl Listener for TokioListener {
    type Conn = TokioConn;

    fn local_addr(&self) -> String {
        self.addr.clone()
    }

    async fn accept(&self) -> io::Result<(TokioConn, String)> {
        self.ready.lock().await.recv().await.ok_or_else(|| io::Error::other("listener closed"))
    }
}

impl Conn for TokioConn {
    async fn send(&self, frame: Bytes) -> io::Result<()> {
        if frame.len() > MAX_FRAME {
            return Err(io::Error::new(ErrorKind::InvalidInput, "frame too large"));
        }
        self.unless_revoked(async {
            let mut wr = self.wr.lock().await;
            wr.write_all(&(frame.len() as u32).to_be_bytes()).await?;
            wr.write_all(&frame).await?;
            wr.flush().await
        })
        .await
    }

    async fn recv(&self) -> io::Result<Option<Bytes>> {
        self.unless_revoked(self.recv_frame()).await
    }

    fn peer_identity(&self) -> Option<PeerIdentity> {
        self.peer.clone()
    }

    fn peer_cert(&self) -> Option<CertInfo> {
        self.cert.clone()
    }

    fn server_name(&self) -> Option<String> {
        self.server_name.clone()
    }
}

impl TokioConn {
    /// The next frame. Cancel-safe: every await is a `read`, which takes
    /// nothing when dropped, and what each read returns is kept in the
    /// [`Reader`] at once.
    async fn recv_frame(&self) -> io::Result<Option<Bytes>> {
        let mut guard = self.rd.lock().await;
        let rd = &mut *guard;
        if rd.failed {
            return Err(io::Error::new(ErrorKind::BrokenPipe, "an earlier read on this connection failed"));
        }
        let res = rd.next_frame().await;
        if res.is_err() {
            rd.failed = true;
        }
        res
    }
}

impl Reader {
    async fn next_frame(&mut self) -> io::Result<Option<Bytes>> {
        let cut_short = || io::Error::new(ErrorKind::UnexpectedEof, "the connection closed inside a frame");
        while self.head_read < 4 {
            // A clean close lands between frames; anywhere else it is an
            // error. A TLS peer that goes away without close_notify ends the
            // stream with UnexpectedEof: between frames that is a close like
            // TCP's FIN, and a frame cut short still fails.
            let n = match self.stream.read(&mut self.head[self.head_read..]).await {
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::UnexpectedEof && self.head_read == 0 => 0,
                Err(e) => return Err(e),
            };
            if n == 0 {
                return if self.head_read == 0 { Ok(None) } else { Err(cut_short()) };
            }
            self.head_read += n;
            if self.head_read == 4 {
                let len = u32::from_be_bytes(self.head) as usize;
                if len > MAX_FRAME {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("frame of {len} bytes exceeds the limit"),
                    ));
                }
                self.body = BytesMut::zeroed(len);
                self.body_read = 0;
            }
        }
        while self.body_read < self.body.len() {
            let n = self.stream.read(&mut self.body[self.body_read..]).await?;
            if n == 0 {
                return Err(cut_short());
            }
            self.body_read += n;
        }
        self.head_read = 0;
        Ok(Some(std::mem::take(&mut self.body).freeze()))
    }
}

#[cfg(test)]
mod tests;
