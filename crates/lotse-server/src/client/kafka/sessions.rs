//! Kafka's fetch sessions (KIP-227), as Kafka 4.4.0's `FetchManager`,
//! `FetchSession` and `FetchContext` keep them: a full fetch with epoch 0
//! makes a session of the partitions it names once it is answered; each
//! incremental fetch after it names only the partitions whose fetch
//! position changed, or that the client forgets, fetches all of the
//! session's, and is answered with only the partitions that have news.
//! Epoch −1 means no session and closes the one it names.
//!
//! A session belongs to the node and to the principal in the listener's
//! tenant: anyone else naming its id is told it does not exist, and cannot
//! close it. Sessions live in memory only; after a restart a client's
//! incremental fetch gets `FETCH_SESSION_ID_NOT_FOUND` and it starts over
//! with a full fetch, as against Kafka. A session gives no access: every
//! fetch is checked against the principal's roles as a sessionless one is.
//!
//! Memory is bounded three ways: at most [`MAX_FETCH_SESSIONS`] sessions,
//! [`MAX_SESSION_PARTITIONS`] partitions in one (a larger fetch is served
//! without a session, as Kafka serves one when its cache has no room), and
//! [`MAX_CACHED_PARTITIONS`] in all; the least recently used sessions go to
//! make room. A cached partition is its key and Kafka's request fields,
//! about 200 bytes with a short topic name, so all of them together take
//! tens of megabytes at most.

use std::collections::BTreeMap;

use lotse_kafka::messages::fetch_request::FetchPartition;

use super::code::{
    FETCH_SESSION_ID_NOT_FOUND as NOT_FOUND, FETCH_SESSION_TOPIC_ID_ERROR as TOPIC_ID_ERROR,
    INVALID_FETCH_SESSION_EPOCH as INVALID_EPOCH,
};
use crate::auth::Principal;

/// The sessions a node keeps at most (Kafka's default for
/// `max.incremental.fetch.session.cache.slots`); the least recently used
/// goes for a new one.
pub(crate) const MAX_FETCH_SESSIONS: usize = 1000;

/// The partitions one session holds at most: a consumer reads more than
/// that from one node only in very large clusters, and is then served
/// without a session.
pub(crate) const MAX_SESSION_PARTITIONS: usize = 5000;

/// The partitions all sessions of a node hold together at most.
pub(crate) const MAX_CACHED_PARTITIONS: usize = 50_000;

/// The first fetch version with session fields.
const SESSIONS_FROM: i16 = 7;
/// The first fetch version that names topics by id.
const IDS_FROM: i16 = 13;

/// A topic as a session names it: by name before version 13, by id from it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Topic {
    /// By name.
    Name(String),
    /// By topic id.
    Id([u8; 16]),
}

/// A partition of a session.
pub(crate) type Key = (Topic, i32);

/// Whose a session is: the principal in the listener's tenant. An identity
/// provider's groups are left out, so a client whose token names other
/// groups after a sign-in keeps its session; they grant nothing here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Owner {
    tenant: String,
    principal: Principal,
}

impl Owner {
    /// `principal` signed in through a listener of `tenant`.
    pub(crate) fn new(tenant: &str, principal: &Principal) -> Owner {
        let principal = match principal {
            Principal::User { name, .. } => Principal::User { name: name.clone(), groups: Vec::new() },
            other => other.clone(),
        };
        Owner { tenant: tenant.to_owned(), principal }
    }
}

/// What a fetch asks of the sessions.
pub(crate) struct FetchChanges {
    /// Who asks.
    pub(crate) owner: Owner,
    /// The fetch's version.
    pub(crate) version: i16,
    /// The partitions it names, in its order.
    pub(crate) wanted: Vec<(Topic, FetchPartition)>,
    /// The partitions it forgets (incremental fetches only).
    pub(crate) forgotten: Vec<Key>,
}

/// What a fetch is answered within.
#[derive(Debug)]
pub(crate) enum SessionView {
    /// No session: every partition is named in the answer.
    None,
    /// A full fetch that makes session `id` when it is answered.
    Create {
        /// The new session's id.
        id: i32,
        /// Whose it is.
        owner: Owner,
        /// Whether it names topics by id.
        uses_ids: bool,
        /// Its partitions.
        wanted: Vec<(Topic, FetchPartition)>,
    },
    /// An incremental fetch of session `id`, which this fetch moved to
    /// `epoch`.
    Incremental {
        /// The session.
        id: i32,
        /// The session's epoch after this fetch.
        epoch: i32,
    },
}

/// What [`FetchSessions::apply`] decided.
#[derive(Debug)]
pub(crate) struct Applied {
    /// What the answer is made within.
    pub(crate) view: SessionView,
    /// The partitions to fetch, in order.
    pub(crate) fetch: Vec<(Topic, FetchPartition)>,
}

/// What a partition's answer says.
#[derive(Debug, Clone)]
pub(crate) struct Sent {
    /// The partition.
    pub(crate) key: Key,
    /// `high_watermark`.
    pub(crate) high_watermark: i64,
    /// `last_stable_offset`.
    pub(crate) last_stable_offset: i64,
    /// `log_start_offset`.
    pub(crate) log_start_offset: i64,
    /// Whether it carries records.
    pub(crate) records: bool,
    /// `error_code`.
    pub(crate) error: i16,
    /// Whether it names a preferred read replica.
    pub(crate) preferred_replica: bool,
}

/// What [`FetchSessions::answered`] decided.
#[derive(Debug)]
pub(crate) struct Answered {
    /// The answer's `session_id`: 0 for none.
    pub(crate) session_id: i32,
    /// The answer's top-level `error_code`; with an error, no partition is
    /// named.
    pub(crate) error: i16,
    /// Whether each partition, in the order given, is named in the answer.
    pub(crate) include: Vec<bool>,
}

/// A partition of a session.
struct Cached {
    /// Kafka's request fields as last named: offset, leader epoch, bytes.
    request: FetchPartition,
    /// Its place in the fetch order: a partition that returned records goes
    /// behind the others, as Kafka rotates them, so a full answer does not
    /// starve the partitions at its end.
    order: u64,
    /// What the last answer that named it said: high watermark (−1 after
    /// an error, so it is named again once the error clears), last stable
    /// offset and log start.
    high_watermark: i64,
    last_stable_offset: i64,
    log_start_offset: i64,
}

struct Session {
    owner: Owner,
    /// The epoch the next incremental fetch must name.
    epoch: i32,
    uses_ids: bool,
    partitions: BTreeMap<Key, Cached>,
    next_order: u64,
    /// When it was last used, by the sessions' counter.
    used: u64,
}

impl Session {
    fn put(&mut self, topic: Topic, request: FetchPartition) {
        let key = (topic, request.partition);
        match self.partitions.get_mut(&key) {
            Some(c) => c.request = request,
            None => {
                let order = self.next_order;
                self.next_order += 1;
                let unsent =
                    Cached { request, order, high_watermark: -1, last_stable_offset: -1, log_start_offset: -1 };
                self.partitions.insert(key, unsent);
            }
        }
    }

    /// The partitions in fetch order.
    fn fetch(&self) -> Vec<(Topic, FetchPartition)> {
        let mut all: Vec<(&Key, &Cached)> = self.partitions.iter().collect();
        all.sort_by_key(|(_, c)| c.order);
        all.into_iter().map(|((t, _), c)| (t.clone(), c.request.clone())).collect()
    }
}

/// A node's fetch sessions.
#[derive(Default)]
pub(crate) struct FetchSessions {
    sessions: BTreeMap<i32, Session>,
    /// Sessions by last use, oldest first.
    lru: BTreeMap<u64, i32>,
    /// Counts uses, for [`FetchSessions::lru`]: deterministic, unlike a clock.
    uses: u64,
    /// The partitions all sessions hold.
    cached: usize,
}

/// Kafka's `FetchMetadata.nextEpoch`: from `i32::MAX` back to 1.
fn next_epoch(epoch: i32) -> i32 {
    if epoch == i32::MAX { 1 } else { epoch + 1 }
}

impl FetchSessions {
    /// Takes the session fields of a fetch: `id` and `epoch` as the client
    /// sent them. Refused with Kafka's error for a session that does not
    /// exist or is not the owner's, an epoch other than the session's, or a
    /// version that names topics otherwise than the session does. `draw`
    /// gives random ids for new sessions.
    pub(crate) fn apply(
        &mut self,
        id: i32,
        epoch: i32,
        changes: &FetchChanges,
        draw: &mut dyn FnMut() -> u64,
    ) -> Result<Applied, i16> {
        let uses_ids = changes.version >= IDS_FROM;
        if epoch == 0 || epoch == -1 || changes.version < SESSIONS_FROM {
            // A full fetch closes the session it names, if it is the asker's.
            if id != 0 && self.sessions.get(&id).is_some_and(|s| s.owner == changes.owner) {
                self.remove(id);
            }
            let fetch = changes.wanted.clone();
            if epoch != 0 || changes.version < SESSIONS_FROM || fetch.len() > MAX_SESSION_PARTITIONS {
                return Ok(Applied { view: SessionView::None, fetch });
            }
            let id = self.new_id(draw);
            let view = SessionView::Create { id, owner: changes.owner.clone(), uses_ids, wanted: fetch.clone() };
            return Ok(Applied { view, fetch });
        }
        let session = match self.sessions.get_mut(&id) {
            Some(s) if s.owner == changes.owner => s,
            // Another's session is not there for this principal.
            _ => return Err(NOT_FOUND),
        };
        if session.epoch != epoch {
            return Err(INVALID_EPOCH);
        }
        if session.uses_ids != uses_ids {
            return Err(TOPIC_ID_ERROR);
        }
        let before = session.partitions.len();
        for (topic, p) in &changes.wanted {
            session.put(topic.clone(), p.clone());
        }
        for key in &changes.forgotten {
            session.partitions.remove(key);
        }
        let after = session.partitions.len();
        session.epoch = next_epoch(session.epoch);
        let view = SessionView::Incremental { id, epoch: session.epoch };
        let fetch = session.fetch();
        self.cached = self.cached + after - before;
        if after == 0 || after > MAX_SESSION_PARTITIONS {
            // Kafka closes a session left empty and answers without one; a
            // session grown past its bound ends the same way, and the
            // client starts over with a full fetch, served without one.
            self.remove(id);
            return Ok(Applied { view: SessionView::None, fetch: changes.wanted.clone() });
        }
        self.touch(id);
        self.make_room(0, id);
        Ok(Applied { view, fetch })
    }

    /// The answer's session fields, and which partitions it names, for the
    /// partitions as answered (`sent`), within `view`: what [`apply`] gave
    /// the fetch. An incremental answer names a partition that has records,
    /// an error, a preferred read replica, or a high watermark, last stable
    /// offset or log start other than the last answer said; it remembers
    /// what it said. A session moved on by a later fetch in the meantime
    /// refuses the answer with `INVALID_FETCH_SESSION_EPOCH`, as Kafka's
    /// broker does.
    ///
    /// [`apply`]: FetchSessions::apply
    pub(crate) fn answered(&mut self, view: &SessionView, sent: &[Sent]) -> Answered {
        let all = Answered { session_id: 0, error: 0, include: vec![true; sent.len()] };
        match view {
            SessionView::None => all,
            SessionView::Create { id, owner, uses_ids, wanted } => {
                if self.sessions.contains_key(id) {
                    // Drawn twice before either was answered: served without.
                    return all;
                }
                let mut session = Session {
                    owner: owner.clone(),
                    epoch: next_epoch(0),
                    uses_ids: *uses_ids,
                    partitions: BTreeMap::new(),
                    next_order: 0,
                    used: 0,
                };
                for (topic, p) in wanted {
                    session.put(topic.clone(), p.clone());
                }
                for s in sent {
                    if let Some(c) = session.partitions.get_mut(&s.key) {
                        remember(c, s);
                    }
                }
                let size = session.partitions.len();
                self.make_room(size, *id);
                self.cached += size;
                self.sessions.insert(*id, session);
                self.touch(*id);
                Answered { session_id: *id, ..all }
            }
            SessionView::Incremental { id, epoch } => {
                let none = vec![false; sent.len()];
                let Some(session) = self.sessions.get_mut(id) else {
                    // Gone since the fetch: the client starts over.
                    return Answered { session_id: 0, error: NOT_FOUND, include: none };
                };
                if session.epoch != *epoch {
                    return Answered { session_id: *id, error: INVALID_EPOCH, include: none };
                }
                let mut include = Vec::with_capacity(sent.len());
                for s in sent {
                    let news = match session.partitions.get_mut(&s.key) {
                        Some(c) => {
                            let news = news(c, s);
                            remember(c, s);
                            if s.records {
                                c.order = session.next_order;
                                session.next_order += 1;
                            }
                            news
                        }
                        None => false,
                    };
                    include.push(news);
                }
                Answered { session_id: *id, error: 0, include }
            }
        }
    }

    /// A new session id: drawn at random, as Kafka's, so a client cannot
    /// guess another's; positive and not in use.
    fn new_id(&self, draw: &mut dyn FnMut() -> u64) -> i32 {
        loop {
            let id = (draw() & 0x7fff_ffff) as i32;
            if id != 0 && !self.sessions.contains_key(&id) {
                return id;
            }
        }
    }

    /// Marks session `id` used now.
    fn touch(&mut self, id: i32) {
        self.uses += 1;
        let now = self.uses;
        if let Some(s) = self.sessions.get_mut(&id) {
            self.lru.remove(&s.used);
            s.used = now;
            self.lru.insert(now, id);
        }
    }

    /// Removes the least recently used sessions other than `keep` until
    /// there is room for one more session (`adding` > 0) of `adding`
    /// partitions, or until the partitions held fit.
    fn make_room(&mut self, adding: usize, keep: i32) {
        loop {
            let sessions = self.sessions.len() + usize::from(adding > 0);
            let over = sessions > MAX_FETCH_SESSIONS || self.cached + adding > MAX_CACHED_PARTITIONS;
            let oldest = self.lru.values().copied().find(|id| *id != keep);
            match (over, oldest) {
                (true, Some(id)) => self.remove(id),
                _ => return,
            }
        }
    }

    fn remove(&mut self, id: i32) {
        if let Some(s) = self.sessions.remove(&id) {
            self.lru.remove(&s.used);
            self.cached -= s.partitions.len();
        }
    }
}

/// Whether an incremental answer names a partition: Kafka's
/// `CachedPartition.maybeUpdateResponseData`, with the last stable offset
/// too, which a read_committed consumer moves on by.
fn news(c: &Cached, s: &Sent) -> bool {
    s.records
        || s.error != 0
        || s.preferred_replica
        || c.high_watermark != s.high_watermark
        || c.last_stable_offset != s.last_stable_offset
        || c.log_start_offset != s.log_start_offset
}

/// Remembers what an answer said of a partition.
fn remember(c: &mut Cached, s: &Sent) {
    c.high_watermark = if s.error != 0 { -1 } else { s.high_watermark };
    c.last_stable_offset = s.last_stable_offset;
    c.log_start_offset = s.log_start_offset;
}

#[cfg(test)]
mod tests;
