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
//! A node keeps at most `group.share.max.share.sessions` sessions, Kafka's default 2,000 ([`MAX_SHARE_SESSIONS`]); a
//! fetch that would open one more gets `SHARE_SESSION_LIMIT_REACHED` after its wait, as in Kafka, and Kafka's
//! consumer tries again.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::code::{INVALID_REQUEST, INVALID_SHARE_SESSION_EPOCH, SHARE_SESSION_NOT_FOUND};
use super::sessions::Owner;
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
    tp: Tp,
    /// Answered in the next answer whatever it holds: added since the last answer, or an error last time.
    requires_update: bool,
}

struct Session {
    owner: Owner,
    /// The epoch the next fetch names.
    epoch: i32,
    partitions: Vec<Cached>,
    /// The connection that opened it: the session ends with it.
    conn: Arc<Outbox>,
}

/// What a `ShareFetch` gets from its session.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Context {
    /// Epoch 0: a new session of these partitions; the answer names each of them.
    Full(Vec<Tp>),
    /// A continued session: fetch all of these; the answer names those with news ([`ShareSessions::answered`]).
    Subsequent {
        /// The epoch the request named.
        epoch: i32,
        /// The session's partitions.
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
    /// The node holds as many sessions as it may: `SHARE_SESSION_LIMIT_REACHED` once the fetch's wait is over.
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
    max: usize,
}

impl Default for ShareSessions {
    fn default() -> Self {
        ShareSessions::with_limit(MAX_SHARE_SESSIONS)
    }
}

impl ShareSessions {
    /// Sessions of which a node keeps at most `max`.
    pub(crate) fn with_limit(max: usize) -> ShareSessions {
        ShareSessions { sessions: BTreeMap::new(), max }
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
                let s = self.sessions.remove(key).expect("checked");
                Ok(Context::Final(s.partitions.into_iter().map(|c| c.tp).collect()))
            }
            INITIAL_EPOCH => {
                if asked.acknowledges {
                    return Err(Refusal::Code(INVALID_REQUEST));
                }
                if !theirs {
                    return Err(Refusal::Code(SHARE_SESSION_NOT_FOUND));
                }
                // The member's earlier session goes whether or not there is room for the new one, as in Kafka.
                self.sessions.remove(key);
                if self.sessions.len() >= self.max {
                    return Err(Refusal::LimitReached);
                }
                let mut partitions: Vec<Cached> = Vec::with_capacity(asked.wanted.len());
                for &tp in asked.wanted {
                    if partitions.iter().all(|c| c.tp != tp) {
                        partitions.push(Cached { tp, requires_update: false });
                    }
                }
                let tps = partitions.iter().map(|c| c.tp).collect();
                let session = Session {
                    owner: asked.owner,
                    epoch: next_epoch(INITIAL_EPOCH),
                    partitions,
                    conn: asked.conn.clone(),
                };
                self.sessions.insert(key.clone(), session);
                Ok(Context::Full(tps))
            }
            epoch => {
                let Some(s) = self.sessions.get_mut(key).filter(|_| theirs) else {
                    return Err(Refusal::Code(SHARE_SESSION_NOT_FOUND));
                };
                if s.epoch != epoch {
                    return Err(Refusal::Code(INVALID_SHARE_SESSION_EPOCH));
                }
                for &tp in asked.wanted {
                    if s.partitions.iter().all(|c| c.tp != tp) {
                        s.partitions.push(Cached { tp, requires_update: true });
                    }
                }
                s.partitions.retain(|c| !asked.forgotten.contains(&c.tp));
                s.epoch = next_epoch(epoch);
                Ok(Context::Subsequent { epoch, partitions: s.partitions.iter().map(|c| c.tp).collect() })
            }
        }
    }

    /// Whether the session of a fetch that waited is still there to acquire records for: `SHARE_SESSION_NOT_FOUND` once
    /// it ended, `INVALID_SHARE_SESSION_EPOCH` when it moved past `continued`, the epoch a continuing fetch named.
    pub(crate) fn check(&self, key: &SessionKey, continued: Option<i32>) -> Result<(), i16> {
        let s = self.sessions.get(key).ok_or(SHARE_SESSION_NOT_FOUND)?;
        match continued {
            Some(epoch) if s.epoch != next_epoch(epoch) => Err(INVALID_SHARE_SESSION_EPOCH),
            _ => Ok(()),
        }
    }

    /// Which partitions of a continued session's answer go out, Kafka's `updateAndGenerateResponseData`: each
    /// `(partition, has records, has an error)` in the answer's order gets whether it is included, or the answer is
    /// `INVALID_SHARE_SESSION_EPOCH` when the session moved on meanwhile (a fetch sent twice).
    pub(crate) fn answered(
        &mut self,
        key: &SessionKey,
        epoch: i32,
        parts: &[(Tp, bool, bool)],
    ) -> Result<Vec<bool>, i16> {
        let Some(s) = self.sessions.get_mut(key).filter(|s| s.epoch == next_epoch(epoch)) else {
            return Err(INVALID_SHARE_SESSION_EPOCH);
        };
        Ok(parts
            .iter()
            .map(|&(tp, records, error)| {
                let Some(c) = s.partitions.iter_mut().find(|c| c.tp == tp) else { return records || error };
                let must = records || c.requires_update || error;
                // An error is answered again once it is gone.
                c.requires_update = error;
                must
            })
            .collect())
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
                let s = self.sessions.remove(&k)?;
                Some((k, s.partitions.into_iter().map(|c| c.tp).collect()))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
