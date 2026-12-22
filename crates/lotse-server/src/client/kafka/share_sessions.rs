//! Kafka's share sessions (KIP-932), as Kafka 4.4.0's `SharePartitionManager.newContext`, `ShareSessionCache` and
//! `ShareSessionContext` keep them: a `ShareFetch` with epoch 0 opens a session of the partitions it names (replacing
//! one the member had), each one after it continues the session with the next epoch, naming only partitions to add or
//! forget, and is answered with only the partitions that have records, an error, or were added; epoch −1 closes the
//! session, and the member's acquired records in its partitions are released (`Clients::share_fetch`).
//!
//! A session is the node's and is keyed by the listener's tenant, the group and the member, as Kafka keys it by group
//! and member. It belongs to the principal that opened it: anyone else naming it is told it does not exist
//! (`SHARE_SESSION_NOT_FOUND`), so no one can close another's session and release what it holds. A session also ends
//! when the connection that opened it closes, as Kafka's `ConnectionDisconnectListener` ends it, and the member's
//! records are released then too. Sessions live in memory only: after a restart a member's next fetch gets
//! `SHARE_SESSION_NOT_FOUND`, and Kafka's share consumer opens a new session.
//!
//! Memory is bounded as for Kafka's fetch sessions ([`super::sessions`]): at most `group.share.max.share.sessions`
//! sessions, Kafka's default 2,000 ([`MAX_SHARE_SESSIONS`]), [`MAX_SESSION_PARTITIONS`] partitions in one and
//! [`MAX_CACHED_PARTITIONS`] in all, which Kafka does not bound. A share fetch cannot be served without a session, so
//! one that would go past any of them gets `SHARE_SESSION_LIMIT_REACHED` after its wait, as Kafka answers it for the
//! first, and Kafka's consumer tries again with a new session. A continued fetch so refused changed nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::code::{INVALID_REQUEST, INVALID_SHARE_SESSION_EPOCH, SHARE_SESSION_NOT_FOUND};
use super::sessions::{MAX_CACHED_PARTITIONS, MAX_SESSION_PARTITIONS, Owner};
use crate::client::Outbox;

/// The sessions a node keeps at most: Kafka's default `group.share.max.share.sessions`.
pub(crate) const MAX_SHARE_SESSIONS: usize = 2000;

/// The epoch that opens a session.
pub(crate) const INITIAL_EPOCH: i32 = 0;
/// The epoch that closes one.
pub(crate) const FINAL_EPOCH: i32 = -1;

/// A session's key: the listener's tenant, the group and the member.
pub(crate) type SessionKey = (String, String, String);

/// A partition of a session: the topic id and the partition index.
pub(crate) type Tp = ([u8; 16], i32);

/// Kafka's `ShareRequestMetadata.nextEpoch`: after the highest epoch comes 1 again, 0 being the one that opens.
pub(crate) fn next_epoch(epoch: i32) -> i32 {
    match epoch {
        e if e < 0 => FINAL_EPOCH,
        i32::MAX => 1,
        e => e + 1,
    }
}

/// A partition of a session, Kafka's `CachedSharePartition`.
#[derive(Debug)]
struct Cached {
    /// Its place among the session's partitions: the order they were named in.
    order: u64,
    /// Answered in the next answer whatever it holds: added since the last answer, or an error last time.
    requires_update: bool,
    /// What the node holds of the partition was compared with the coordinator's state since the partition is in the
    /// session ([`super::share::SharePartitions::check`]).
    checked: bool,
}

struct Session {
    owner: Owner,
    /// Which session this is of all the node ever had: a member's new session is not the one before.
    serial: u64,
    /// The epoch the next fetch names.
    epoch: i32,
    /// The fetches that continued it. Which partition comes first goes by them, not by the epoch, which a
    /// `ShareAcknowledge` moves on too: a member that sends one after each fetch would always start at the same.
    turns: u64,
    partitions: BTreeMap<Tp, Cached>,
    next_order: u64,
    /// The connection that opened it: the session ends with it.
    conn: Arc<Outbox>,
}

impl Session {
    /// Its partitions in the order they were named.
    fn named(&self) -> Vec<Tp> {
        let mut all: Vec<(u64, Tp)> = self.partitions.iter().map(|(tp, c)| (c.order, *tp)).collect();
        all.sort_unstable();
        all.into_iter().map(|(_, tp)| tp).collect()
    }

    fn add(&mut self, tp: Tp, requires_update: bool) {
        let order = self.next_order;
        self.partitions.entry(tp).or_insert_with(|| {
            self.next_order += 1;
            Cached { order, requires_update, checked: false }
        });
    }
}

/// The session a fetch runs in, to find it again once the fetch waited ([`ShareSessions::check`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Within {
    /// The session.
    pub(crate) serial: u64,
    /// The epoch a continuing fetch named; `None` for the fetch that opened it.
    pub(crate) continued: Option<i32>,
}

/// What a `ShareFetch` gets from its session.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Context {
    /// Epoch 0: a new session of these partitions; the answer names each of them.
    Full {
        /// The new session.
        within: Within,
        /// Its partitions.
        partitions: Vec<Tp>,
    },
    /// A continued session: fetch all of these; the answer names those with news ([`ShareSessions::answered`]).
    Subsequent {
        /// The session and the epoch the request named.
        within: Within,
        /// The session's partitions, in the order they were named, but with each fetch starting at the next one, so
        /// that none is served last every time.
        partitions: Vec<Tp>,
    },
    /// Epoch −1: the session is gone and nothing is fetched; the member's records in these partitions are released.
    Final(Vec<Tp>),
}

/// Why a `ShareFetch` gets no session.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Answered with this top-level code at once.
    Code(i16),
    /// The node holds as many sessions or partitions as it may, or the session would: `SHARE_SESSION_LIMIT_REACHED` once the fetch's wait is over.
    LimitReached,
}

/// What a fetch asks of its session.
pub(crate) struct Asked<'a> {
    /// Whose it is.
    pub(crate) owner: Owner,
    /// The epoch it names.
    pub(crate) epoch: i32,
    /// The partitions it names, in its order.
    pub(crate) wanted: &'a [Tp],
    /// The partitions it forgets.
    pub(crate) forgotten: &'a [Tp],
    /// Whether it carries acknowledgements.
    pub(crate) acknowledges: bool,
    /// The connection it came on.
    pub(crate) conn: &'a Arc<Outbox>,
}

/// The share sessions of a node.
pub(crate) struct ShareSessions {
    sessions: BTreeMap<SessionKey, Session>,
    /// The partitions all sessions hold.
    cached: usize,
    next_serial: u64,
    limits: Limits,
}

/// What a node keeps at most.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Sessions.
    pub(crate) sessions: usize,
    /// Partitions in one session.
    pub(crate) per_session: usize,
    /// Partitions in all sessions together.
    pub(crate) cached: usize,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits { sessions: MAX_SHARE_SESSIONS, per_session: MAX_SESSION_PARTITIONS, cached: MAX_CACHED_PARTITIONS }
    }
}

impl Default for ShareSessions {
    fn default() -> Self {
        ShareSessions::with_limits(Limits::default())
    }
}

impl ShareSessions {
    /// Sessions within `limits`.
    pub(crate) fn with_limits(limits: Limits) -> ShareSessions {
        ShareSessions { sessions: BTreeMap::new(), cached: 0, next_serial: 0, limits }
    }

    /// Takes a session out.
    fn remove(&mut self, key: &SessionKey) -> Option<Session> {
        let s = self.sessions.remove(key)?;
        self.cached -= s.partitions.len();
        Some(s)
    }

    /// How many sessions there are.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.sessions.len()
    }

    /// The session context of a fetch for `key`, Kafka's `newContext`.
    pub(crate) fn context(&mut self, key: &SessionKey, asked: Asked<'_>) -> Result<Context, Refusal> {
        let theirs = self.sessions.get(key).is_none_or(|s| s.owner == asked.owner);
        match asked.epoch {
            FINAL_EPOCH => {
                if !theirs || !self.sessions.contains_key(key) {
                    return Err(Refusal::Code(SHARE_SESSION_NOT_FOUND));
                }
                let s = self.remove(key).expect("checked");
                Ok(Context::Final(s.named()))
            }
            INITIAL_EPOCH => {
                if asked.acknowledges {
                    return Err(Refusal::Code(INVALID_REQUEST));
                }
                if !theirs {
                    return Err(Refusal::Code(SHARE_SESSION_NOT_FOUND));
                }
                // The member's earlier session goes whether or not there is room for the new one, as in Kafka.
                self.remove(key);
                let distinct = asked.wanted.iter().collect::<BTreeSet<_>>().len();
                if self.sessions.len() >= self.limits.sessions
                    || distinct > self.limits.per_session
                    || self.cached + distinct > self.limits.cached
                {
                    return Err(Refusal::LimitReached);
                }
                let mut session = Session {
                    owner: asked.owner,
                    serial: self.next_serial,
                    epoch: next_epoch(INITIAL_EPOCH),
                    turns: 0,
                    partitions: BTreeMap::new(),
                    next_order: 0,
                    conn: asked.conn.clone(),
                };
                self.next_serial += 1;
                for &tp in asked.wanted {
                    session.add(tp, false);
                }
                self.cached += session.partitions.len();
                let within = Within { serial: session.serial, continued: None };
                let partitions = session.named();
                self.sessions.insert(key.clone(), session);
                Ok(Context::Full { within, partitions })
            }
            epoch => {
                let Some(s) = self.sessions.get_mut(key).filter(|_| theirs) else {
                    return Err(Refusal::Code(SHARE_SESSION_NOT_FOUND));
                };
                if s.epoch != epoch {
                    return Err(Refusal::Code(INVALID_SHARE_SESSION_EPOCH));
                }
                // Judged before anything changes: what is added, less what is forgotten (Kafka adds first, so a
                // partition both named and forgotten is gone).
                let forgotten: BTreeSet<&Tp> = asked.forgotten.iter().collect();
                let new = |tp: &&Tp| !s.partitions.contains_key(*tp) && !forgotten.contains(*tp);
                let added = asked.wanted.iter().filter(new).collect::<BTreeSet<_>>().len();
                let before = s.partitions.len();
                let kept = before - forgotten.iter().filter(|tp| s.partitions.contains_key(**tp)).count();
                let after = kept + added;
                // A session that does not grow is never refused.
                if after > before
                    && (after > self.limits.per_session || self.cached - before + after > self.limits.cached)
                {
                    return Err(Refusal::LimitReached);
                }
                for tp in forgotten.iter().copied() {
                    s.partitions.remove(tp);
                }
                for &tp in asked.wanted.iter().filter(|tp| !forgotten.contains(tp)) {
                    s.add(tp, true);
                }
                self.cached = self.cached - before + after;
                s.epoch = next_epoch(epoch);
                s.turns += 1;
                let within = Within { serial: s.serial, continued: Some(epoch) };
                let mut partitions = s.named();
                let turn = s.turns % (partitions.len() as u64).max(1);
                partitions.rotate_left(turn as usize);
                Ok(Context::Subsequent { within, partitions })
            }
        }
    }

    /// A `ShareAcknowledge` of `owner` at `epoch` in the session of `key`, Kafka's `acknowledgeSessionUpdate`: the
    /// session's next epoch, which it then moves on from, or −1, which ends it and gives its partitions, for the
    /// member's records there to be released once the acknowledgements were taken. It cannot open one
    /// (`INVALID_SHARE_SESSION_EPOCH` for epoch 0).
    pub(crate) fn acknowledge(&mut self, key: &SessionKey, owner: &Owner, epoch: i32) -> Result<Option<Vec<Tp>>, i16> {
        if epoch == INITIAL_EPOCH {
            return Err(INVALID_SHARE_SESSION_EPOCH);
        }
        let s = self.sessions.get_mut(key).filter(|s| s.owner == *owner).ok_or(SHARE_SESSION_NOT_FOUND)?;
        if epoch == FINAL_EPOCH {
            return Ok(self.remove(key).map(|s| s.named()));
        }
        if s.epoch != epoch {
            return Err(INVALID_SHARE_SESSION_EPOCH);
        }
        s.epoch = next_epoch(epoch);
        Ok(None)
    }

    /// The session of a fetch that waited, if it is still there to acquire records for and to answer within:
    /// `SHARE_SESSION_NOT_FOUND` once it ended, also when the member opened another since, and
    /// `INVALID_SHARE_SESSION_EPOCH` when a later fetch moved it past the epoch a continuing fetch named.
    pub(crate) fn check(&self, key: &SessionKey, within: Within) -> Result<(), i16> {
        let s = self.sessions.get(key).filter(|s| s.serial == within.serial).ok_or(SHARE_SESSION_NOT_FOUND)?;
        match within.continued {
            Some(epoch) if s.epoch != next_epoch(epoch) => Err(INVALID_SHARE_SESSION_EPOCH),
            _ => Ok(()),
        }
    }

    /// Which partitions of a continued session's answer go out, Kafka's `updateAndGenerateResponseData`: each
    /// `(partition, has records, has an error)` in the answer's order gets whether it is included, or the answer is
    /// refused as [`ShareSessions::check`] refuses it (a fetch sent twice).
    pub(crate) fn answered(
        &mut self,
        key: &SessionKey,
        within: Within,
        parts: &[(Tp, bool, bool)],
    ) -> Result<Vec<bool>, i16> {
        self.check(key, within)?;
        let s = self.sessions.get_mut(key).expect("checked");
        Ok(parts
            .iter()
            .map(|&(tp, records, error)| {
                let Some(c) = s.partitions.get_mut(&tp) else { return records || error };
                let must = records || c.requires_update || error;
                // An error is answered again once it is gone.
                c.requires_update = error;
                must
            })
            .collect())
    }

    /// The partitions of the session of `key` whose state was not compared with the coordinator's yet: those it was
    /// opened with, added since, or that no fetch of it could check so far.
    pub(crate) fn unchecked(&self, key: &SessionKey) -> BTreeSet<Tp> {
        let partitions = self.sessions.get(key).into_iter().flat_map(|s| &s.partitions);
        partitions.filter(|(_, c)| !c.checked).map(|(tp, _)| *tp).collect()
    }

    /// The comparison of `tp` is under way: no later fetch of this session asks for it again.
    pub(crate) fn checked(&mut self, key: &SessionKey, tp: &Tp) {
        if let Some(c) = self.sessions.get_mut(key).and_then(|s| s.partitions.get_mut(tp)) {
            c.checked = true;
        }
    }

    /// Whether a member of `group` in `tenant` has a session here.
    pub(crate) fn has_group(&self, tenant: &str, group: &str) -> bool {
        let from = (tenant.to_string(), group.to_string(), String::new());
        self.sessions.range(from..).next().is_some_and(|((t, g, _), _)| t == tenant && g == group)
    }

    /// Ends the sessions whose connections closed: their keys and partitions, for the members' records to be
    /// released.
    pub(crate) fn closed(&mut self) -> Vec<(SessionKey, Vec<Tp>)> {
        let gone: Vec<SessionKey> = self
            .sessions
            .iter()
            .filter(|(_, s)| s.conn.closed.load(Ordering::Acquire))
            .map(|(k, _)| k.clone())
            .collect();
        gone.into_iter()
            .filter_map(|k| {
                let s = self.remove(&k)?;
                Some((k, s.named()))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
