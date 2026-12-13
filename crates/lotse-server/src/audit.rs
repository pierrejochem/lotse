//! The audit log (ADR 0149): what an event holds, its canonical bytes and
//! the hash that chains it to the one before, and the events a node holds
//! until its next write.
//!
//! Only the audit group's leader chains events; nodes and the metadata
//! leader's pump send them unchained.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lotse_proto::ErrorCode;
use lotse_raft::NodeId;
use sha2::{Digest, Sha256};

pub(crate) mod changes;
pub(crate) mod pump;

#[cfg(test)]
mod tests;

/// The audit log's name: no stream, queue or exchange may take it.
pub(crate) const NAME: &str = "__audit";

/// The version of an event's canonical encoding.
const VERSION: u8 = 1;

/// What happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    /// A change to the metadata group.
    Change,
    /// A client signed in.
    SignIn,
    /// A sign-in was refused.
    SignInRefused,
    /// A request was refused by the access check.
    Denied,
    /// A connection ended because its credential was revoked.
    Revoked,
    /// A node dropped events it could not hold; `count` says how many.
    Dropped,
}

impl Kind {
    const ALL: [Kind; 6] =
        [Kind::Change, Kind::SignIn, Kind::SignInRefused, Kind::Denied, Kind::Revoked, Kind::Dropped];

    /// The name events and filters use.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Kind::Change => "change",
            Kind::SignIn => "sign_in",
            Kind::SignInRefused => "sign_in_refused",
            Kind::Denied => "denied",
            Kind::Revoked => "revoked",
            Kind::Dropped => "dropped",
        }
    }

    /// The kind with `name`.
    pub(crate) fn from_name(name: &str) -> Option<Kind> {
        Kind::ALL.into_iter().find(|k| k.name() == name)
    }

    pub(crate) fn code(self) -> u8 {
        Kind::ALL.iter().position(|k| *k == self).expect("listed") as u8
    }
}

/// Who did it.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Actor {
    /// `user:alice`, `node:3`, `anonymous`, or the name a refused sign-in
    /// tried.
    pub(crate) principal: String,
    /// How it signed in: `certificate`, `scram`, `oauth`, `token`.
    pub(crate) mechanism: Option<String>,
    /// The identity provider group whose binding allowed it, if that is how.
    pub(crate) group: Option<String>,
}

/// One audit event, before the audit leader chains it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Event {
    /// When, by the clock of the node that saw it.
    pub(crate) time_ms: u64,
    /// The node that saw it.
    pub(crate) node: NodeId,
    /// What happened.
    pub(crate) kind: Kind,
    /// Who.
    pub(crate) actor: Actor,
    /// The tenant it concerns; empty for cluster-wide events.
    pub(crate) tenant: String,
    /// A change's name, or a denied request's.
    pub(crate) action: String,
    /// The name it concerns, if any.
    pub(crate) resource: String,
    /// For a change, what it touches as it was, as JSON.
    pub(crate) before: String,
    /// For a change, what it touches as it is after, as JSON.
    pub(crate) after: String,
    /// For refusals and denials, the error.
    pub(crate) outcome: Option<ErrorCode>,
    /// The client's address, for sign-ins and denials.
    pub(crate) peer: String,
    /// How many identical events of one round this stands for.
    pub(crate) count: u32,
    /// For a change, its index in the metadata log.
    pub(crate) meta_index: Option<u64>,
    /// For a node's event, its place in what that node sent.
    pub(crate) node_seq: Option<u64>,
}

/// An event as the audit log stores it: with the hash of the record before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Chained {
    /// The event.
    pub(crate) event: Event,
    /// SHA-256 of the previous record's canonical bytes.
    pub(crate) prev_hash: [u8; 32],
}

impl Chained {
    /// The canonical bytes: fixed field order, little-endian numbers,
    /// strings with a 4-byte length.
    pub(crate) fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        b.put_u8(VERSION);
        put_event(&mut b, &self.event);
        b.put_slice(&self.prev_hash);
        b.freeze()
    }

    /// Reads [`Chained::encode`]'s bytes.
    pub(crate) fn decode(mut b: &[u8]) -> Result<Chained, String> {
        let b = &mut b;
        need(b, 1)?;
        if b.get_u8() != VERSION {
            return Err("audit record has an unknown version".into());
        }
        let event = get_event(b)?;
        need(b, 32)?;
        let mut prev_hash = [0; 32];
        b.copy_to_slice(&mut prev_hash);
        if b.has_remaining() {
            return Err("audit record has trailing bytes".into());
        }
        Ok(Chained { event, prev_hash })
    }

    /// SHA-256 of the canonical bytes: what the next record names.
    pub(crate) fn hash(&self) -> [u8; 32] {
        Sha256::digest(self.encode()).into()
    }
}

/// An unchained event's bytes, as nodes send it in `AppendAudit`.
pub(crate) fn encode_event(e: &Event) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u8(VERSION);
    put_event(&mut b, e);
    b.freeze()
}

/// Reads [`encode_event`]'s bytes.
pub(crate) fn decode_event(mut b: &[u8]) -> Result<Event, String> {
    let b = &mut b;
    need(b, 1)?;
    if b.get_u8() != VERSION {
        return Err("audit event has an unknown version".into());
    }
    let e = get_event(b)?;
    if b.has_remaining() {
        return Err("audit event has trailing bytes".into());
    }
    Ok(e)
}

fn put_event(b: &mut BytesMut, e: &Event) {
    b.put_u64_le(e.time_ms);
    b.put_u64_le(e.node);
    b.put_u8(e.kind.code());
    put_str(b, &e.actor.principal);
    put_opt_str(b, e.actor.mechanism.as_deref());
    put_opt_str(b, e.actor.group.as_deref());
    for s in [&e.tenant, &e.action, &e.resource, &e.before, &e.after] {
        put_str(b, s);
    }
    match e.outcome {
        Some(c) => {
            b.put_u8(1);
            b.put_u16_le(c.0);
        }
        None => b.put_u8(0),
    }
    put_str(b, &e.peer);
    b.put_u32_le(e.count);
    put_opt_u64(b, e.meta_index);
    put_opt_u64(b, e.node_seq);
}

fn get_event(b: &mut &[u8]) -> Result<Event, String> {
    need(b, 8 + 8 + 1)?;
    let time_ms = b.get_u64_le();
    let node = b.get_u64_le();
    let kind = *Kind::ALL.get(usize::from(b.get_u8())).ok_or("audit event has an unknown kind")?;
    let actor = Actor { principal: get_str(b)?, mechanism: get_opt_str(b)?, group: get_opt_str(b)? };
    let (tenant, action, resource, before, after) = (get_str(b)?, get_str(b)?, get_str(b)?, get_str(b)?, get_str(b)?);
    need(b, 1)?;
    let outcome = match b.get_u8() {
        0 => None,
        _ => {
            need(b, 2)?;
            Some(ErrorCode(b.get_u16_le()))
        }
    };
    let peer = get_str(b)?;
    need(b, 4)?;
    let count = b.get_u32_le();
    let (meta_index, node_seq) = (get_opt_u64(b)?, get_opt_u64(b)?);
    Ok(Event {
        time_ms,
        node,
        kind,
        actor,
        tenant,
        action,
        resource,
        before,
        after,
        outcome,
        peer,
        count,
        meta_index,
        node_seq,
    })
}

fn need(b: &&[u8], n: usize) -> Result<(), String> {
    if b.remaining() < n { Err("audit record is cut short".into()) } else { Ok(()) }
}

fn put_str(b: &mut BytesMut, s: &str) {
    b.put_u32_le(s.len() as u32);
    b.put_slice(s.as_bytes());
}

fn get_str(b: &mut &[u8]) -> Result<String, String> {
    need(b, 4)?;
    let n = b.get_u32_le() as usize;
    need(b, n)?;
    let s = String::from_utf8(b[..n].to_vec()).map_err(|_| "audit record has a string that is not UTF-8")?;
    b.advance(n);
    Ok(s)
}

fn put_opt_str(b: &mut BytesMut, s: Option<&str>) {
    match s {
        Some(s) => {
            b.put_u8(1);
            put_str(b, s);
        }
        None => b.put_u8(0),
    }
}

fn get_opt_str(b: &mut &[u8]) -> Result<Option<String>, String> {
    need(b, 1)?;
    if b.get_u8() == 0 { Ok(None) } else { get_str(b).map(Some) }
}

fn put_opt_u64(b: &mut BytesMut, v: Option<u64>) {
    match v {
        Some(v) => {
            b.put_u8(1);
            b.put_u64_le(v);
        }
        None => b.put_u8(0),
    }
}

fn get_opt_u64(b: &mut &[u8]) -> Result<Option<u64>, String> {
    need(b, 1)?;
    if b.get_u8() == 0 {
        Ok(None)
    } else {
        need(b, 8)?;
        Ok(Some(b.get_u64_le()))
    }
}

/// A node acting on its own.
pub(crate) fn node_actor(node: NodeId) -> Actor {
    Actor { principal: format!("node:{node}"), mechanism: None, group: None }
}

/// `principal` as the audit log names it: `user:alice`, `node:3` or
/// `anonymous`, how it signed in, and the identity provider group whose
/// binding lets it act when no binding names it directly.
pub(crate) fn actor(principal: &crate::auth::Principal, mechanism: u8, access: &crate::access::Access) -> Actor {
    use crate::auth::Principal;
    use lotse_auth::roles::Subject;
    let mechanism = mechanism_name(mechanism);
    match principal {
        Principal::Anonymous => Actor { principal: "anonymous".into(), mechanism, group: None },
        Principal::Node(id) => Actor { principal: format!("node:{id}"), mechanism, group: None },
        Principal::User { name, groups } => {
            let direct = access.grants.bindings.iter().any(|b| b.subject == Subject::User(name.clone()))
                || access.configured.iter().any(|b| b.subject == Subject::User(name.clone()));
            let group = if direct {
                None
            } else {
                access.grants.bindings.iter().find_map(|b| match &b.subject {
                    Subject::Group(g) if groups.contains(g) => Some(g.clone()),
                    _ => None,
                })
            };
            Actor { principal: format!("user:{name}"), mechanism, group }
        }
    }
}

/// The event as one line of JSON, for the node's log (target `lotse::audit`).
pub(crate) fn json_line(e: &Event) -> String {
    serde_json::json!({
        "time_ms": e.time_ms,
        "node": e.node,
        "kind": e.kind.name(),
        "principal": e.actor.principal,
        "mechanism": e.actor.mechanism,
        "group": e.actor.group,
        "tenant": e.tenant,
        "action": e.action,
        "resource": e.resource,
        "before": e.before,
        "after": e.after,
        "outcome": e.outcome.map(|c| c.name()),
        "peer": e.peer,
        "count": e.count,
        "meta_index": e.meta_index,
        "node_seq": e.node_seq,
    })
    .to_string()
}

/// The events a node holds until its next write: identical ones fold into
/// one with a count, and beyond `cap` the rest are only counted.
#[derive(Debug)]
pub(crate) struct Pending {
    cap: usize,
    events: Vec<Event>,
    /// Where each event's folding key sits in `events`.
    index: BTreeMap<Bytes, usize>,
    dropped: u64,
}

impl Pending {
    /// Holds at most `cap` distinct events.
    pub(crate) fn new(cap: usize) -> Pending {
        Pending { cap, events: Vec::new(), index: BTreeMap::new(), dropped: 0 }
    }

    /// Adds `e`, folding it into an equal pending one.
    pub(crate) fn push(&mut self, e: Event) {
        // Folded by host: each connection comes from its own port.
        let peer = crate::throttle::host(&e.peer).to_string();
        let key = encode_event(&Event { time_ms: 0, count: 0, node_seq: None, peer, ..e.clone() });
        if let Some(&i) = self.index.get(&key) {
            let held = &mut self.events[i];
            held.count = held.count.saturating_add(e.count);
            return;
        }
        if self.events.len() >= self.cap {
            self.dropped += u64::from(e.count.max(1));
            return;
        }
        self.index.insert(key, self.events.len());
        self.events.push(e);
    }

    /// Whether nothing waits.
    pub(crate) fn is_empty(&self) -> bool {
        self.events.is_empty() && self.dropped == 0
    }

    /// The pending events, then one `Dropped` event if any were dropped;
    /// starts afresh.
    pub(crate) fn take(&mut self, now_ms: u64, node: NodeId) -> Vec<Event> {
        let mut out = std::mem::take(&mut self.events);
        self.index.clear();
        if self.dropped > 0 {
            out.push(Event {
                time_ms: now_ms,
                node,
                kind: Kind::Dropped,
                actor: Actor { principal: format!("node:{node}"), mechanism: None, group: None },
                tenant: String::new(),
                action: String::new(),
                resource: String::new(),
                before: String::new(),
                after: String::new(),
                outcome: None,
                peer: String::new(),
                count: u32::try_from(self.dropped).unwrap_or(u32::MAX),
                meta_index: None,
                node_seq: None,
            });
            self.dropped = 0;
        }
        out
    }
}

/// What every replica of the audit group derives from the records it has
/// applied: where the chain ends and what is in already, so a new leader
/// chains on and drops what a sender sends again.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AuditState {
    /// The highest metadata index copied.
    pub(crate) last_meta_index: u64,
    /// Each node's highest event sequence written.
    pub(crate) node_seqs: BTreeMap<NodeId, u64>,
    /// The hash of the last record.
    pub(crate) last_hash: [u8; 32],
    /// Records applied.
    pub(crate) records: u64,
}

impl AuditState {
    /// Takes in a batch of the audit group: every record one chained event.
    pub(crate) fn apply(&mut self, batch: &lotse_record::Batch) -> Result<(), String> {
        if batch.attributes().control {
            return Ok(());
        }
        for r in batch.records().map_err(|e| e.to_string())? {
            let Some(value) = r.value else { continue };
            let c = Chained::decode(&value)?;
            self.note(&c);
        }
        Ok(())
    }

    fn note(&mut self, c: &Chained) {
        if let Some(i) = c.event.meta_index {
            self.last_meta_index = self.last_meta_index.max(i);
        }
        if let Some(seq) = c.event.node_seq {
            let held = self.node_seqs.entry(c.event.node).or_default();
            *held = (*held).max(seq);
        }
        self.last_hash = c.hash();
        self.records += 1;
    }

    /// Whether `e` is in already: a change at or below the last index
    /// copied, or a node's event at or below its last sequence.
    /// Whether `e` is a node's event numbered from an earlier start than
    /// one the log holds: the node's clock went back across a restart, and
    /// its events count as had until the clock catches up. A retry
    /// resends numbers of the same start, which says nothing.
    pub(crate) fn numbered_from_an_earlier_start(&self, e: &Event) -> bool {
        match (e.meta_index, e.node_seq) {
            (None, Some(seq)) => {
                self.node_seqs.get(&e.node).is_some_and(|held| seq >> NODE_SEQ_SHIFT < held >> NODE_SEQ_SHIFT)
            }
            _ => false,
        }
    }

    fn has(&self, e: &Event) -> bool {
        match (e.meta_index, e.node_seq) {
            (Some(i), _) => i <= self.last_meta_index,
            (None, Some(seq)) => self.node_seqs.get(&e.node).is_some_and(|held| seq <= *held),
            (None, None) => false,
        }
    }

    /// The state's bytes, for the replica's snapshot.
    pub(crate) fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        b.put_u64_le(self.last_meta_index);
        b.put_u32_le(self.node_seqs.len() as u32);
        for (node, seq) in &self.node_seqs {
            b.put_u64_le(*node);
            b.put_u64_le(*seq);
        }
        b.put_slice(&self.last_hash);
        b.put_u64_le(self.records);
        b.freeze()
    }

    /// Reads [`AuditState::encode`]'s bytes; empty bytes are an empty state.
    pub(crate) fn decode(mut b: &[u8]) -> Result<AuditState, String> {
        let b = &mut b;
        if b.is_empty() {
            return Ok(AuditState::default());
        }
        need(b, 12)?;
        let last_meta_index = b.get_u64_le();
        let mut node_seqs = BTreeMap::new();
        for _ in 0..b.get_u32_le() {
            need(b, 16)?;
            node_seqs.insert(b.get_u64_le(), b.get_u64_le());
        }
        need(b, 40)?;
        let mut last_hash = [0; 32];
        b.copy_to_slice(&mut last_hash);
        let records = b.get_u64_le();
        if b.has_remaining() {
            return Err("audit state has trailing bytes".into());
        }
        Ok(AuditState { last_meta_index, node_seqs, last_hash, records })
    }
}

/// Room left in a batch of audit records below the batch limit, for a
/// record's framing.
const BATCH_SLACK: usize = 4096;
/// What a field of an event too large keeps at most.
const FIELD_BYTES: usize = 1024;
/// What an event too large says in place of its `before` and `after`.
const OMITTED: &str = r#"{"omitted":"larger than an audit record takes"}"#;

/// `s` cut to at most `max` bytes, at a character boundary.
fn cut(s: &mut String, max: usize) {
    if s.len() > max {
        let mut at = max;
        while !s.is_char_boundary(at) {
            at -= 1;
        }
        s.truncate(at);
    }
}

/// The audit leader's batches of `events`: those not in yet (by `state`,
/// the leader's own copy, moved on past what it proposed), each chained to
/// the one before and stamped with its event's time, as many batches as
/// they need; empty if all were in. The events come off the wire, so their
/// size is not trusted: a round that does not fit one batch of at most
/// `limit` bytes, the audit group's batch limit (ADR 0150), is split, and
/// an event larger than half of that loses its `before` and `after` and
/// has its other text cut to [`FIELD_BYTES`], saying so.
pub(crate) fn chain(state: &mut AuditState, events: Vec<Event>, limit: usize) -> Vec<Bytes> {
    let batch_bytes = limit.saturating_sub(BATCH_SLACK);
    let record_bytes = batch_bytes / 2;
    let new = || lotse_record::BatchBuilder::new(lotse_record::BatchOptions::default());
    let finish =
        |b: lotse_record::BatchBuilder| b.finish_within(limit).expect("an audit batch is kept below the batch limit");
    let mut out = Vec::new();
    let mut b = new();
    for e in events {
        if state.has(&e) {
            continue;
        }
        let mut c = Chained { event: e, prev_hash: state.last_hash };
        let mut value = c.encode();
        if value.len() > record_bytes {
            let ev = &mut c.event;
            ev.before = OMITTED.into();
            ev.after = OMITTED.into();
            for f in [&mut ev.actor.principal, &mut ev.tenant, &mut ev.action, &mut ev.resource, &mut ev.peer] {
                cut(f, FIELD_BYTES);
            }
            for f in [&mut ev.actor.mechanism, &mut ev.actor.group].into_iter().flatten() {
                cut(f, FIELD_BYTES);
            }
            value = c.encode();
        }
        if !b.is_empty() && b.encoded_len() + value.len() + 32 > batch_bytes {
            out.push(finish(std::mem::replace(&mut b, new())));
        }
        state.note(&c);
        let time = i64::try_from(c.event.time_ms).unwrap_or(i64::MAX);
        b.push(time, None, Some(&value), &[]);
    }
    if !b.is_empty() {
        out.push(finish(b));
    }
    out
}

/// A node numbers its events from its start time in ms shifted by this
/// many bits, so numbers rise across restarts without being stored.
pub(crate) const NODE_SEQ_SHIFT: u32 = 20;

/// Bytes of events one `AppendAudit` carries at most, well below a frame.
pub(crate) const WRITE_BYTES: usize = 4 << 20;

/// How many of `events`, from the first, one write carries: no more than
/// [`WRITE_BYTES`], but at least one, which the audit leader cuts down if
/// it must. The rest wait for the next write, in their order.
pub(crate) fn write_len(events: &[Event]) -> usize {
    let mut bytes = 0;
    for (i, e) in events.iter().enumerate() {
        bytes += encode_event(e).len();
        if bytes > WRITE_BYTES {
            return i.max(1);
        }
    }
    events.len()
}

/// Events a node holds at most until its next write.
pub(crate) const MAX_PENDING: usize = 10_000;

/// Where a node's connections and main loop leave the events they see
/// (ADR 0149): each is logged as a JSON line at once and held, folded,
/// until the node's next write to the audit group. Nothing is kept while
/// the cluster has no audit log in force.
#[derive(Clone, Default)]
pub(crate) struct Sink(std::sync::Arc<SinkInner>);

#[derive(Default)]
struct SinkInner {
    node: std::sync::atomic::AtomicU64,
    active: std::sync::atomic::AtomicBool,
    pending: std::sync::Mutex<Option<Pending>>,
    /// Events recorded, by kind, for `/metrics`.
    counts: [std::sync::atomic::AtomicU64; 6],
    /// Events dropped because too many waited.
    dropped: std::sync::atomic::AtomicU64,
}

impl Sink {
    /// The node the events are from.
    pub(crate) fn set_node(&self, node: NodeId) {
        self.0.node.store(node, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether events are kept: the node has an audit group and the
    /// cluster runs at 0.4 or newer.
    pub(crate) fn set_active(&self, on: bool) {
        self.0.active.store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether events are kept now.
    pub(crate) fn active(&self) -> bool {
        self.0.active.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Logs `e` and holds it for the next write.
    pub(crate) fn record(&self, mut e: Event) {
        if !self.active() {
            return;
        }
        e.node = self.0.node.load(std::sync::atomic::Ordering::Relaxed);
        // A refused sign-in names whatever the client sent: keep a little.
        for f in [&mut e.actor.principal, &mut e.tenant, &mut e.action, &mut e.resource, &mut e.peer] {
            cut(f, FIELD_BYTES);
        }
        for f in [&mut e.actor.mechanism, &mut e.actor.group].into_iter().flatten() {
            cut(f, FIELD_BYTES);
        }
        self.count(e.kind, u64::from(e.count));
        tracing::info!(target: "lotse::audit", "{}", json_line(&e));
        let mut p = self.0.pending.lock().expect("audit lock");
        p.get_or_insert_with(|| Pending::new(MAX_PENDING)).push(e);
    }

    /// What waits, with a `Dropped` event if any were dropped.
    pub(crate) fn take(&self, now_ms: u64) -> Vec<Event> {
        let node = self.0.node.load(std::sync::atomic::Ordering::Relaxed);
        let out = match self.0.pending.lock().expect("audit lock").as_mut() {
            Some(p) if !p.is_empty() => p.take(now_ms, node),
            _ => Vec::new(),
        };
        for e in out.iter().filter(|e| e.kind == Kind::Dropped) {
            self.0.dropped.fetch_add(u64::from(e.count), std::sync::atomic::Ordering::Relaxed);
        }
        out
    }

    /// Counts `n` events of `kind` this node recorded.
    pub(crate) fn count(&self, kind: Kind, n: u64) {
        self.0.counts[usize::from(kind.code())].fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// Changes the metadata leader copied and the audit leader took: each
    /// a JSON line, as every event a node records is, and counted. After a
    /// failover a line may come twice; `meta_index` tells them apart.
    pub(crate) fn copied(&self, events: &[Event]) {
        for e in events {
            tracing::info!(target: "lotse::audit", "{}", json_line(e));
        }
        self.count(Kind::Change, events.len() as u64);
    }

    /// Events recorded by kind, and those dropped, for `/metrics`.
    pub(crate) fn counted(&self) -> (Vec<(&'static str, u64)>, u64) {
        let by_kind = Kind::ALL
            .iter()
            .filter(|k| **k != Kind::Dropped)
            .map(|k| (k.name(), self.0.counts[usize::from(k.code())].load(std::sync::atomic::Ordering::Relaxed)))
            .collect();
        (by_kind, self.0.dropped.load(std::sync::atomic::Ordering::Relaxed))
    }
}

/// An event of `kind` by `actor`, with the fields a node event leaves
/// empty empty.
pub(crate) fn node_event(kind: Kind, actor: Actor, time_ms: u64, peer: &str) -> Event {
    Event {
        time_ms,
        node: 0,
        kind,
        actor,
        tenant: String::new(),
        action: String::new(),
        resource: String::new(),
        before: String::new(),
        after: String::new(),
        outcome: None,
        peer: peer.to_string(),
        count: 1,
        meta_index: None,
        node_seq: None,
    }
}

/// The name of the mechanism code `m`, [`lotse_proto::session_mechanism`].
pub(crate) fn mechanism_name(m: u8) -> Option<String> {
    use lotse_proto::session_mechanism as s;
    match m {
        s::CERTIFICATE => Some("certificate"),
        s::SCRAM_SHA_512 => Some("scram"),
        s::SCRAM_SHA_256 => Some("scram-sha-256"),
        s::PLAIN => Some("plain"),
        s::OAUTHBEARER => Some("oauth"),
        s::TOKEN => Some("token"),
        _ => None,
    }
    .map(str::to_string)
}

/// The user name a SCRAM client-first message tries (`n,,n=alice,r=...`),
/// for a refused sign-in's record; `=2C` and `=3D` stand for `,` and `=`.
pub(crate) fn scram_name(first: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(first).ok()?;
    let n = text.split(',').find_map(|part| part.strip_prefix("n="))?;
    Some(n.replace("=2C", ",").replace("=3D", "="))
}
