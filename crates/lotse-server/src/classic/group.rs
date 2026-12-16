//! The classic group protocol's state machine (`JoinGroup`, `SyncGroup`,
//! `Heartbeat`, `LeaveGroup`) for one group, as Kafka 4.4.0's
//! `ClassicGroup` and `GroupMetadataManager` run it (ADR 0154).
//!
//! It is free of I/O: time comes in as milliseconds on the caller's clock,
//! and waiting requests are opaque waiters (the coordinator's outbox and
//! request id) kept here until an answer is due, so every request is
//! answered exactly once, through a [`Completion`]. Only [`ClassicGroup::tick`]
//! lets time act. What must survive a coordinator failover is handed out as
//! [`Completion::Persist`]: a generation once its leader synced, a static
//! member's new id, and a group that became empty.
//!
//! As in Kafka, a generation's assignments and a static member's new id are
//! given out only once their record is written: the coordinator calls
//! [`ClassicGroup::persisted`] with the record's generation and sequence
//! number when it applies the record, and until then the group stays where
//! it was (syncs wait, a new rebalance supersedes the held answers). Each
//! held answer is released by its own record or a later one of the same
//! generation, which holds its state too, since every record is the whole
//! group and records apply in the order they were asked for. A held static
//! join that a rebalance supersedes takes part in that rebalance and is
//! answered once, at its end, with the new generation; Kafka would still
//! answer it with the old one and let the member's sync be refused. An append that fails means the coordinator lost its
//! leadership; the next leader rebuilds the group with
//! [`ClassicGroup::loaded`], so nothing held needs undoing.
//!
//! Where Lotse differs from Kafka on purpose: a waiter that a member's next
//! request of the same kind replaces, or that a removed member left, is
//! answered with an error rather than dropped, since Lotse writes a
//! connection's answers in the order of its requests and an unanswered one
//! would hold back the rest.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use super::{ClassicMember, ClassicStable};

/// Kafka's error codes the machine answers with.
pub(crate) const UNKNOWN_SERVER_ERROR: i16 = -1;
pub(crate) const NONE: i16 = 0;
pub(crate) const ILLEGAL_GENERATION: i16 = 22;
pub(crate) const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
pub(crate) const UNKNOWN_MEMBER_ID: i16 = 25;
pub(crate) const INVALID_SESSION_TIMEOUT: i16 = 26;
pub(crate) const REBALANCE_IN_PROGRESS: i16 = 27;
pub(crate) const MEMBER_ID_REQUIRED: i16 = 79;
pub(crate) const FENCED_INSTANCE_ID: i16 = 82;

/// Kafka's `group.min.session.timeout.ms`.
pub(crate) const MIN_SESSION_TIMEOUT_MS: u32 = 6_000;
/// Kafka's `group.max.session.timeout.ms`.
pub(crate) const MAX_SESSION_TIMEOUT_MS: u32 = 1_800_000;
/// Kafka's `group.initial.rebalance.delay.ms`.
pub(crate) const INITIAL_REBALANCE_DELAY_MS: u64 = 3_000;
/// How long a new member's join may wait before it is dropped, as it
/// cannot heartbeat yet: Kafka's fixed `CLASSIC_GROUP_NEW_MEMBER_JOIN_TIMEOUT_MS`.
pub(crate) const NEW_MEMBER_JOIN_TIMEOUT_MS: u64 = 300_000;

/// A classic group's state, as Kafka names them (a group that is gone is
/// simply not kept, so there is no `Dead`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClassicState {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
}

/// A `JoinGroup` request's fields that the machine reads.
#[derive(Debug, Clone)]
pub(crate) struct JoinArgs {
    /// Empty for a member without an id yet.
    pub(crate) member_id: String,
    pub(crate) instance_id: Option<String>,
    pub(crate) protocol_type: String,
    /// In the member's order of preference, each with its metadata.
    pub(crate) protocols: Vec<(String, Bytes)>,
    pub(crate) session_timeout_ms: u32,
    pub(crate) rebalance_timeout_ms: u32,
    pub(crate) client_id: String,
    pub(crate) client_host: String,
    /// JoinGroup v4 and later: a member without an id is first given one.
    pub(crate) require_known_member_id: bool,
    /// JoinGroup v9 and later: a static leader's new instance may be told
    /// it leads while keeping the current assignment (`skip_assignment`).
    pub(crate) supports_skip_assignment: bool,
}

/// An answer that is due, or a state to persist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Completion<W> {
    Join {
        waiter: W,
        error: i16,
        /// −1 with an error.
        generation: i32,
        protocol: Option<String>,
        leader: Option<String>,
        member_id: String,
        /// For the leader only: every member's id, instance id and metadata
        /// for the chosen protocol.
        members: Vec<(String, Option<String>, Bytes)>,
        /// The leader is to keep the current assignment and not compute
        /// one (a static leader's new instance, v9 and later).
        skip_assignment: bool,
    },
    Sync {
        waiter: W,
        error: i16,
        protocol: Option<String>,
        assignment: Bytes,
    },
    /// The group to write as a `ClassicGroup` record; once it is applied,
    /// the coordinator calls [`ClassicGroup::persisted`] with its generation
    /// and `seq`, which numbers this group's records from 1 since it was
    /// loaded.
    Persist {
        record: ClassicStable,
        seq: u64,
    },
}

/// A static member's join answer, held until the record with its new
/// member id is written.
#[derive(Debug, Clone)]
struct HeldJoin {
    generation: i32,
    /// The record that holds the new member id.
    seq: u64,
    member_id: String,
    /// Named leader in an answer below v9.
    leader_before: Option<String>,
    skip_assignment: bool,
}

/// What only the coordinator's leader keeps about a member.
#[derive(Debug, Clone)]
struct Live<W> {
    /// When its session ends; `None` while it waits in a join or a sync,
    /// which keeps it alive, as Kafka's satisfied heartbeat does.
    session_deadline: Option<u64>,
    /// Joined in the rebalance under way and not yet given a generation: it
    /// cannot heartbeat, so waiting does not keep it alive.
    is_new: bool,
    join: Option<W>,
    sync: Option<W>,
}

/// The delayed completion of a join phase.
#[derive(Debug, Clone, Copy)]
enum JoinTimer {
    /// A rebalance out of `Empty`: waits `delay_ms`, then again while new
    /// members arrive, within `remaining_ms`.
    Initial { at: u64, delay_ms: u64, remaining_ms: u64 },
    /// Any other rebalance: completes at the largest rebalance timeout.
    Rebalance { at: u64 },
}

impl JoinTimer {
    fn at(&self) -> u64 {
        match *self {
            JoinTimer::Initial { at, .. } | JoinTimer::Rebalance { at } => at,
        }
    }
}

/// One classic group on the coordinator's leader.
#[derive(Debug)]
pub(crate) struct ClassicGroup<W> {
    /// The group as it stands: during a rebalance, members that joined and
    /// members that may still rejoin; persisted through [`Completion::Persist`].
    pub(crate) stable: ClassicStable,
    pub(crate) state: ClassicState,
    previous_state: ClassicState,
    live: BTreeMap<String, Live<W>>,
    /// Members in the order they joined the rebalance under way.
    joined: Vec<String>,
    /// Member ids given with `MEMBER_ID_REQUIRED`, until their session ends.
    pending: BTreeMap<String, u64>,
    /// Members of the generation that have not synced yet.
    pending_sync: BTreeSet<String>,
    join_timer: Option<JoinTimer>,
    /// When the members that have not synced are removed, and the
    /// generation it was set for.
    sync_timer: Option<(u64, i32)>,
    /// A member joined during the initial delay, which extends it.
    new_member_added: bool,
    /// The leader's assignments for a generation, every member's, and the
    /// record that holds them, held until it is written.
    held_assignments: Option<(i32, u64, BTreeMap<String, Bytes>)>,
    /// The sequence number of the last record asked for.
    last_seq: u64,
    /// Static replacements whose join answers wait for their record.
    held_joins: Vec<HeldJoin>,
    /// The group's coordinator key, which its record names: the group refuses a change whose record would be
    /// longer than a batch ([`ClassicGroup::keyed`]); `None` bounds nothing.
    key: Option<String>,
}

/// Adds member `id` as its first join makes it, to `g`: what the group and its record hold of it, its assignment
/// empty until the leader names one; the first member names the group's protocol type and leads.
fn admit(g: &mut ClassicStable, id: &str, args: JoinArgs) {
    if g.members.is_empty() {
        g.protocol_type = args.protocol_type.clone();
    }
    if g.leader.is_none() {
        g.leader = Some(id.to_string());
    }
    let member = ClassicMember {
        instance_id: args.instance_id,
        client_id: args.client_id,
        client_host: args.client_host,
        session_timeout_ms: args.session_timeout_ms,
        rebalance_timeout_ms: args.rebalance_timeout_ms,
        protocols: args.protocols,
        assignment: Bytes::new(),
    };
    g.members.insert(id.to_string(), member);
}

/// Sets member `id`'s protocols and timeouts in `g` from its join, as a rejoin and a static replacement do; the
/// rest of it stays.
fn refresh(g: &mut ClassicStable, id: &str, args: &JoinArgs) {
    let m = g.members.get_mut(id).expect("a member");
    m.protocols.clone_from(&args.protocols);
    m.session_timeout_ms = args.session_timeout_ms;
    m.rebalance_timeout_ms = args.rebalance_timeout_ms;
}

/// Moves member `old`'s place in `g` to `id`, assignment, client and all, the lead with it: a static member's new
/// instance (KIP-345).
fn rename(g: &mut ClassicStable, old: &str, id: &str) {
    let member = g.members.remove(old).expect("a static member");
    g.members.insert(id.to_string(), member);
    if g.leader.as_deref() == Some(old) {
        g.leader = Some(id.to_string());
    }
}

/// `g` with every member's assignment empty: what a join is measured as when a rebalance follows it.
fn without_assignments(g: &ClassicStable) -> ClassicStable {
    let mut g = g.clone();
    for m in g.members.values_mut() {
        m.assignment = Bytes::new();
    }
    g
}

/// `now` plus `ms`, at least one millisecond later, so a timer never fires
/// again at the time it fired.
fn after(now: u64, ms: u64) -> u64 {
    now.saturating_add(ms.max(1))
}

impl<W: Clone> ClassicGroup<W> {
    /// A group read back from the coordinator's state: `Stable`, or `Empty`
    /// with no members; every member's session starts at `now`.
    pub(crate) fn loaded(stable: ClassicStable, now: u64) -> Self {
        let state = if stable.members.is_empty() { ClassicState::Empty } else { ClassicState::Stable };
        let live = stable
            .members
            .iter()
            .map(|(id, m)| {
                let session_deadline = Some(after(now, m.session_timeout_ms.into()));
                (id.clone(), Live { session_deadline, is_new: false, join: None, sync: None })
            })
            .collect();
        ClassicGroup {
            stable,
            state,
            previous_state: state,
            live,
            joined: Vec::new(),
            pending: BTreeMap::new(),
            pending_sync: BTreeSet::new(),
            join_timer: None,
            sync_timer: None,
            new_member_added: false,
            held_assignments: None,
            last_seq: 0,
            held_joins: Vec::new(),
            key: None,
        }
    }

    /// The group under coordinator key `key`, which refuses with `UNKNOWN_SERVER_ERROR` a join or a leader's sync
    /// whose record would be longer than a batch, as Kafka's `storeGroup` answers a record too large, leaving the
    /// group as it was.
    pub(crate) fn keyed(mut self, key: &str) -> Self {
        self.key = Some(key.to_string());
        self
    }

    /// Handles a `JoinGroup`; `new_member_id` makes an id for a member
    /// without one.
    pub(crate) fn join(
        &mut self,
        now: u64,
        args: JoinArgs,
        waiter: W,
        new_member_id: impl FnOnce() -> String,
    ) -> Vec<Completion<W>> {
        let mut out = Vec::new();
        let refuse = |out: &mut Vec<_>, waiter: W, error, member_id: &str| {
            out.push(join_error(waiter, error, member_id.to_string()));
        };
        if !(MIN_SESSION_TIMEOUT_MS..=MAX_SESSION_TIMEOUT_MS).contains(&args.session_timeout_ms) {
            refuse(&mut out, waiter, INVALID_SESSION_TIMEOUT, &args.member_id);
            return out;
        }
        if !self.supports(&args.protocol_type, &args.protocols) {
            refuse(&mut out, waiter, INCONSISTENT_GROUP_PROTOCOL, &args.member_id);
            return out;
        }
        if args.member_id.is_empty() {
            let id = new_member_id();
            match args.instance_id.as_deref().and_then(|i| self.static_member(i)) {
                Some(old) => self.replace_static(now, args, old, id, waiter, &mut out),
                None if args.instance_id.is_none() && args.require_known_member_id => {
                    self.pending.insert(id.clone(), after(now, args.session_timeout_ms.into()));
                    refuse(&mut out, waiter, MEMBER_ID_REQUIRED, &id);
                }
                None => self.add_member(now, id, args, waiter, &mut out),
            }
            return out;
        }
        let id = args.member_id.clone();
        if args.instance_id.is_none() && self.pending.contains_key(&id) {
            self.add_member(now, id, args, waiter, &mut out);
            return out;
        }
        if let Err(error) = self.validate(&id, args.instance_id.as_deref()) {
            refuse(&mut out, waiter, error, &id);
            return out;
        }
        let unchanged = self.stable.members[&id].protocols == args.protocols;
        match self.state {
            ClassicState::PreparingRebalance => {
                if !self.update_fits(&id, &args) {
                    refuse(&mut out, waiter, UNKNOWN_SERVER_ERROR, &id);
                    return out;
                }
                self.update_member(&id, args, waiter, &mut out);
                self.maybe_prepare_rebalance_or_complete_join(now, &mut out);
            }
            // The same metadata again (its join answer may have been lost):
            // the current generation, the members for the leader. In Stable
            // the leader's join always rebalances, so that it can react to
            // what the coordinator cannot see, such as new partitions.
            ClassicState::CompletingRebalance if unchanged => {
                let members = if self.is_leader(&id) { self.member_list() } else { Vec::new() };
                out.push(self.join_answer(waiter, &id, members));
            }
            ClassicState::Stable if unchanged && !self.is_leader(&id) => {
                out.push(self.join_answer(waiter, &id, Vec::new()));
            }
            ClassicState::CompletingRebalance | ClassicState::Stable => {
                if !self.update_fits(&id, &args) {
                    refuse(&mut out, waiter, UNKNOWN_SERVER_ERROR, &id);
                    return out;
                }
                self.update_member(&id, args, waiter, &mut out);
                self.maybe_prepare_rebalance_or_complete_join(now, &mut out);
            }
            ClassicState::Empty => refuse(&mut out, waiter, UNKNOWN_MEMBER_ID, &id),
        }
        out
    }

    /// Handles a `SyncGroup`: the leader's carries the assignments.
    /// Takes `_now` like the other requests, though a sync renews no
    /// session: an answer given later, through [`Self::persisted`], does.
    #[expect(clippy::too_many_arguments, reason = "one per field of the request")]
    pub(crate) fn sync(
        &mut self,
        _now: u64,
        member_id: &str,
        instance_id: Option<&str>,
        generation: i32,
        protocol_type: Option<&str>,
        protocol: Option<&str>,
        assignments: Vec<(String, Bytes)>,
        waiter: W,
    ) -> Vec<Completion<W>> {
        let mut out = Vec::new();
        let inconsistent = |asked: Option<&str>, have: Option<&str>| asked.is_some_and(|a| Some(a) != have);
        let error = match self.validate(member_id, instance_id) {
            Err(error) => Some(error),
            Ok(()) if generation != self.stable.generation => Some(ILLEGAL_GENERATION),
            Ok(())
                if inconsistent(protocol_type, Some(&self.stable.protocol_type))
                    || inconsistent(protocol, self.stable.protocol.as_deref()) =>
            {
                Some(INCONSISTENT_GROUP_PROTOCOL)
            }
            Ok(()) if self.state == ClassicState::PreparingRebalance => Some(REBALANCE_IN_PROGRESS),
            Ok(()) => None,
        };
        if let Some(error) = error {
            out.push(Completion::Sync { waiter, error, protocol: None, assignment: Bytes::new() });
            return out;
        }
        match self.state {
            ClassicState::CompletingRebalance => {
                let record = self.is_leader(member_id).then(|| self.with_assignments(assignments));
                // The leader's assignments whose record would not fit one batch: refused before anything changes,
                // so the generation stays as it was and its members wait for a sync that fits or their timeout.
                if record.as_ref().is_some_and(|r| !self.fits(r)) {
                    out.push(sync_error(waiter, UNKNOWN_SERVER_ERROR));
                    return out;
                }
                let live = self.live.get_mut(member_id).expect("validated");
                if let Some(old) = live.sync.replace(waiter) {
                    out.push(sync_error(old, REBALANCE_IN_PROGRESS));
                }
                self.synced(member_id);
                if let Some(record) = record {
                    let held = record.members.iter().map(|(id, m)| (id.clone(), m.assignment.clone())).collect();
                    // A second sync of the leader replaces the first: its
                    // own record, a later one, releases it.
                    let persist = self.persist(record);
                    self.held_assignments = Some((self.stable.generation, self.last_seq, held));
                    out.push(persist);
                }
            }
            ClassicState::Stable => {
                self.synced(member_id);
                let assignment = self.stable.members[member_id].assignment.clone();
                out.push(Completion::Sync { waiter, error: NONE, protocol: self.stable.protocol.clone(), assignment });
            }
            // A member validated, so the group is not empty, and a sync
            // while preparing was refused above.
            ClassicState::Empty | ClassicState::PreparingRebalance => unreachable!("refused above"),
        }
        out
    }

    /// The record `seq` of `generation` that a [`Completion::Persist`] asked
    /// for is written: what it holds, and what earlier records of the
    /// generation held, is given out (the leader's assignments take effect
    /// and the waiting syncs are answered, or a static member's held join is
    /// answered), but only while the group is still at that generation and
    /// state; otherwise what was held has been superseded and nothing
    /// happens. What a later record holds keeps waiting for it.
    pub(crate) fn persisted(&mut self, now: u64, generation: i32, seq: u64) -> Vec<Completion<W>> {
        let mut out = Vec::new();
        if generation != self.stable.generation {
            return out;
        }
        if self.state == ClassicState::CompletingRebalance
            && let Some((_, _, held)) = self.held_assignments.take_if(|(g, s, _)| *g == generation && *s <= seq)
        {
            for (id, m) in &mut self.stable.members {
                m.assignment = held.get(id).cloned().unwrap_or_default();
            }
            self.previous_state = self.state;
            self.state = ClassicState::Stable;
            self.propagate(now, NONE, &mut out);
        }
        if self.state == ClassicState::Stable {
            let (due, later): (Vec<_>, Vec<_>) =
                std::mem::take(&mut self.held_joins).into_iter().partition(|h| h.seq <= seq);
            self.held_joins = later;
            for h in due {
                if h.generation != generation {
                    continue;
                }
                let Some(waiter) = self.live.get_mut(&h.member_id).and_then(|l| l.join.take()) else { continue };
                self.joined.retain(|j| *j != h.member_id);
                self.renew(now, &h.member_id);
                let is_leader = self.is_leader(&h.member_id);
                let mut answer = self.join_answer(waiter, &h.member_id, Vec::new());
                if let Completion::Join { leader, members, skip_assignment, .. } = &mut answer {
                    if h.skip_assignment {
                        // v9 and later: the new id is named, and as leader it
                        // gets the members but keeps the current assignment.
                        if is_leader {
                            *members = self.member_list();
                        }
                        *skip_assignment = is_leader;
                    } else {
                        // Below v9: the leader before the replacement, so the
                        // new instance syncs as a follower.
                        *leader = h.leader_before;
                    }
                }
                out.push(answer);
            }
        }
        out
    }

    /// Handles a `Heartbeat`: Kafka's error code, and the member's session
    /// renewed when it is the current generation's.
    pub(crate) fn heartbeat(&mut self, now: u64, member_id: &str, instance_id: Option<&str>, generation: i32) -> i16 {
        if let Err(error) = self.validate(member_id, instance_id) {
            return error;
        }
        if generation != self.stable.generation {
            return ILLEGAL_GENERATION;
        }
        let error = match self.state {
            ClassicState::Empty => return UNKNOWN_MEMBER_ID,
            ClassicState::PreparingRebalance => REBALANCE_IN_PROGRESS,
            ClassicState::CompletingRebalance | ClassicState::Stable => NONE,
        };
        self.renew(now, member_id);
        error
    }

    /// Checks an `OffsetCommit` as Kafka's `ClassicGroup.validateOffsetCommit` does: Kafka's error code, or `Ok`
    /// for a commit the group takes. Generation −1 with neither member id nor instance id is an admin's or a simple
    /// consumer's, taken only while the group is empty (`UNKNOWN_MEMBER_ID` otherwise); anything else must name a
    /// member of the group (`UNKNOWN_MEMBER_ID`, `FENCED_INSTANCE_ID`) and its current generation
    /// (`ILLEGAL_GENERATION`), and is refused with `REBALANCE_IN_PROGRESS` while the generation awaits its
    /// assignment. During `PreparingRebalance` the generation is still the current one and its members still hold
    /// their partitions, so their commits are taken: Kafka's consumers commit there before they rejoin. A commit of
    /// a member in `Stable` or `PreparingRebalance` renews its session, as Kafka's coordinator does.
    ///
    /// A `TxnOffsetCommit` (`transactional`) is checked the same way where it names a member, so a zombie of a
    /// generation that is gone is refused and its transaction must abort; without member fields it is taken whatever
    /// the group's state, and it is not refused during `CompletingRebalance`, as Kafka checks a transactional commit.
    /// It renews no session: Kafka's `commitTransactionalOffset` schedules no heartbeat.
    pub(crate) fn commit_check(
        &mut self,
        now: u64,
        member_id: &str,
        instance_id: Option<&str>,
        generation: i32,
        transactional: bool,
    ) -> Result<(), i16> {
        if generation < 0 && self.state == ClassicState::Empty {
            return Ok(());
        }
        if generation >= 0 || !member_id.is_empty() || instance_id.is_some() {
            self.validate(member_id, instance_id)?;
            if generation != self.stable.generation {
                return Err(ILLEGAL_GENERATION);
            }
        } else if !transactional && self.state != ClassicState::Empty {
            return Err(UNKNOWN_MEMBER_ID);
        }
        if transactional {
            return Ok(());
        }
        match self.state {
            ClassicState::CompletingRebalance => Err(REBALANCE_IN_PROGRESS),
            ClassicState::Stable | ClassicState::PreparingRebalance => {
                self.renew(now, member_id);
                Ok(())
            }
            ClassicState::Empty => Ok(()),
        }
    }

    /// Handles a `LeaveGroup` of members by id and instance id (an empty
    /// member id with an instance id removes that static member, as an
    /// administrator may): an error code per member, and what follows.
    pub(crate) fn leave(&mut self, now: u64, members: Vec<(String, Option<String>)>) -> (Vec<i16>, Vec<Completion<W>>) {
        let mut out = Vec::new();
        let mut codes = Vec::with_capacity(members.len());
        let mut left = false;
        for (member_id, instance_id) in members {
            let code = if member_id.is_empty() {
                match instance_id.as_deref().and_then(|i| self.static_member(i)) {
                    Some(id) => {
                        self.remove_member(&id, &mut out);
                        NONE
                    }
                    None => UNKNOWN_MEMBER_ID,
                }
            } else if self.pending.remove(&member_id).is_some() {
                NONE
            } else {
                match self.validate(&member_id, instance_id.as_deref()) {
                    Ok(()) => {
                        self.remove_member(&member_id, &mut out);
                        NONE
                    }
                    Err(error) => error,
                }
            };
            left |= code == NONE;
            codes.push(code);
        }
        if left {
            match self.state {
                ClassicState::Stable | ClassicState::CompletingRebalance => {
                    self.maybe_prepare_rebalance_or_complete_join(now, &mut out)
                }
                ClassicState::PreparingRebalance => self.maybe_complete_join_phase(now, &mut out),
                ClassicState::Empty => {}
            }
        }
        (codes, out)
    }

    /// Lets time act: ends sessions and pending member ids, completes a
    /// join phase whose time is up, and ends a sync wait.
    pub(crate) fn tick(&mut self, now: u64) -> Vec<Completion<W>> {
        let mut out = Vec::new();
        // One event at a time, earliest first, as each may change the
        // others: the join timer before a session ending at the same time,
        // so a member is given its generation rather than dropped.
        loop {
            let join = self.join_timer.map(|t| t.at()).filter(|&at| at <= now);
            let sync = self.sync_timer.map(|(at, _)| at).filter(|&at| at <= now);
            let pending = self.pending.iter().map(|(id, &at)| (at, id)).filter(|&(at, _)| at <= now).min();
            let session = self
                .live
                .iter()
                .filter_map(|(id, l)| l.session_deadline.map(|at| (at, id)))
                .filter(|&(at, _)| at <= now)
                .min();
            let earliest = [join, sync, pending.map(|p| p.0), session.map(|s| s.0)].into_iter().flatten().min();
            let Some(at) = earliest else { break };
            if join == Some(at) {
                self.join_timer_fired(now, &mut out);
            } else if sync == Some(at) {
                self.sync_timer_fired(now, &mut out);
            } else if let Some((_, id)) = pending.filter(|p| p.0 == at) {
                let id = id.clone();
                self.pending.remove(&id);
                if self.state == ClassicState::PreparingRebalance && self.all_joined() {
                    self.complete_join(now, &mut out);
                }
            } else {
                let id = session.expect("the earliest event").1.clone();
                self.session_ended(now, &id, &mut out);
            }
        }
        out
    }

    /// Every request waiting here, taken out unanswered: for a coordinator that stops leading, which answers
    /// them all with `NOT_COORDINATOR` and drops the group.
    pub(crate) fn into_waiters(self) -> Vec<W> {
        self.live.into_values().flat_map(|l| l.join.into_iter().chain(l.sync)).collect()
    }

    /// Whether the group holds nothing but what its record says: empty, with no member and no member id handed
    /// out that may still join.
    pub(crate) fn idle(&self) -> bool {
        self.state == ClassicState::Empty && self.live.is_empty() && self.pending.is_empty()
    }

    /// When [`Self::tick`] next has something to do.
    pub(crate) fn next_deadline(&self) -> Option<u64> {
        let timers = [self.join_timer.map(|t| t.at()), self.sync_timer.map(|(at, _)| at)];
        let sessions = self.live.values().filter_map(|l| l.session_deadline);
        timers.into_iter().flatten().chain(self.pending.values().copied()).chain(sessions).min()
    }

    fn join_timer_fired(&mut self, now: u64, out: &mut Vec<Completion<W>>) {
        match self.join_timer.take().expect("due") {
            JoinTimer::Initial { delay_ms, remaining_ms, .. } if self.new_member_added && remaining_ms != 0 => {
                self.new_member_added = false;
                let next = INITIAL_REBALANCE_DELAY_MS.min(remaining_ms);
                self.join_timer = Some(JoinTimer::Initial {
                    at: after(now, next),
                    delay_ms: next,
                    remaining_ms: remaining_ms.saturating_sub(delay_ms),
                });
            }
            JoinTimer::Initial { .. } | JoinTimer::Rebalance { .. } => self.complete_join(now, out),
        }
    }

    fn sync_timer_fired(&mut self, now: u64, out: &mut Vec<Completion<W>>) {
        let (_, generation) = self.sync_timer.take().expect("due");
        let waiting = matches!(self.state, ClassicState::CompletingRebalance | ClassicState::Stable);
        if generation == self.stable.generation && waiting && !self.pending_sync.is_empty() {
            for id in std::mem::take(&mut self.pending_sync) {
                self.remove_member(&id, out);
            }
            self.prepare_rebalance(now, out);
        }
    }

    fn session_ended(&mut self, now: u64, id: &str, out: &mut Vec<Completion<W>>) {
        let live = self.live.get_mut(id).expect("a member's session");
        if !live.is_new && (live.join.is_some() || live.sync.is_some()) {
            // Waiting keeps it alive; its session starts again with its answer.
            live.session_deadline = None;
            return;
        }
        self.remove_member(id, out);
        match self.state {
            ClassicState::Stable | ClassicState::CompletingRebalance => {
                self.maybe_prepare_rebalance_or_complete_join(now, out)
            }
            ClassicState::PreparingRebalance if self.all_joined() => self.complete_join(now, out),
            ClassicState::PreparingRebalance | ClassicState::Empty => {}
        }
    }

    /// Whether a join of `protocol_type` with `protocols` fits the group:
    /// any non-empty one fits an empty group, otherwise the type must match
    /// and one protocol be supported by every member.
    fn supports(&self, protocol_type: &str, protocols: &[(String, Bytes)]) -> bool {
        if self.state == ClassicState::Empty {
            return !protocol_type.is_empty() && !protocols.is_empty();
        }
        protocol_type == self.stable.protocol_type
            && protocols
                .iter()
                .any(|(name, _)| self.stable.members.values().all(|m| m.protocols.iter().any(|(n, _)| n == name)))
    }

    /// The member id of the static member with `instance_id`.
    fn static_member(&self, instance_id: &str) -> Option<String> {
        self.stable
            .members
            .iter()
            .find(|(_, m)| m.instance_id.as_deref() == Some(instance_id))
            .map(|(id, _)| id.clone())
    }

    /// Kafka's `validateMember`: an instance id must name this member id,
    /// and the member must be in the group.
    fn validate(&self, member_id: &str, instance_id: Option<&str>) -> Result<(), i16> {
        if let Some(instance_id) = instance_id {
            match self.static_member(instance_id) {
                None => return Err(UNKNOWN_MEMBER_ID),
                Some(id) if id != member_id => return Err(FENCED_INSTANCE_ID),
                Some(_) => {}
            }
        }
        if !self.stable.members.contains_key(member_id) {
            return Err(UNKNOWN_MEMBER_ID);
        }
        Ok(())
    }

    fn is_leader(&self, id: &str) -> bool {
        self.stable.leader.as_deref() == Some(id)
    }

    /// Members in join order: those that joined the rebalance under way
    /// first, then the others by id.
    fn ordered(&self) -> Vec<String> {
        let mut ids = self.joined.clone();
        ids.extend(self.stable.members.keys().filter(|id| !self.joined.contains(id)).cloned());
        ids
    }

    /// The leader's view of the members, with their metadata for the
    /// generation's protocol.
    fn member_list(&self) -> Vec<(String, Option<String>, Bytes)> {
        let protocol = self.stable.protocol.as_deref();
        self.ordered()
            .into_iter()
            .map(|id| {
                let m = &self.stable.members[&id];
                let metadata = m.protocols.iter().find(|(n, _)| Some(n.as_str()) == protocol).map(|p| p.1.clone());
                (id, m.instance_id.clone(), metadata.unwrap_or_default())
            })
            .collect()
    }

    fn join_answer(&self, waiter: W, id: &str, members: Vec<(String, Option<String>, Bytes)>) -> Completion<W> {
        Completion::Join {
            waiter,
            error: NONE,
            generation: self.stable.generation,
            protocol: self.stable.protocol.clone(),
            leader: self.stable.leader.clone(),
            member_id: id.to_string(),
            members,
            skip_assignment: false,
        }
    }

    /// Asks for `record` to be written, as the next record.
    fn persist(&mut self, record: ClassicStable) -> Completion<W> {
        self.last_seq += 1;
        Completion::Persist { record, seq: self.last_seq }
    }

    fn renew(&mut self, now: u64, id: &str) {
        let timeout = self.stable.members[id].session_timeout_ms;
        if let Some(live) = self.live.get_mut(id) {
            live.session_deadline = Some(after(now, timeout.into()));
        }
    }

    /// Sets a member's join waiter, answering one it replaces.
    fn await_join(&mut self, id: &str, waiter: W, out: &mut Vec<Completion<W>>) {
        let live = self.live.get_mut(id).expect("a member");
        if let Some(old) = live.join.replace(waiter) {
            out.push(join_error(old, REBALANCE_IN_PROGRESS, id.to_string()));
        }
        if !self.joined.iter().any(|j| j == id) {
            self.joined.push(id.to_string());
        }
    }

    fn add_member(&mut self, now: u64, id: String, args: JoinArgs, waiter: W, out: &mut Vec<Completion<W>>) {
        let mut next = self.stable.clone();
        admit(&mut next, &id, args);
        // A rebalance follows, whose record carries the leader's new assignments: the join is measured without the
        // ones it replaces, and the leader's sync must fit.
        if !self.fits(&without_assignments(&next)) {
            out.push(join_error(waiter, UNKNOWN_SERVER_ERROR, id));
            return;
        }
        if self.state == ClassicState::PreparingRebalance && self.previous_state == ClassicState::Empty {
            self.new_member_added = true;
        }
        self.stable = next;
        self.pending.remove(&id);
        let session_deadline = Some(after(now, NEW_MEMBER_JOIN_TIMEOUT_MS));
        self.live.insert(id.clone(), Live { session_deadline, is_new: true, join: None, sync: None });
        self.await_join(&id, waiter, out);
        self.maybe_prepare_rebalance_or_complete_join(now, out);
    }

    fn update_member(&mut self, id: &str, args: JoinArgs, waiter: W, out: &mut Vec<Completion<W>>) {
        refresh(&mut self.stable, id, &args);
        self.await_join(id, waiter, out);
    }

    /// Whether a member's rejoin with `args` fits: a rebalance follows, so it is measured without the assignments
    /// the next generation replaces.
    fn update_fits(&self, id: &str, args: &JoinArgs) -> bool {
        let mut next = self.stable.clone();
        refresh(&mut next, id, args);
        self.fits(&without_assignments(&next))
    }

    /// Whether `g` fits one record under the group's key; anything does without one.
    fn fits(&self, g: &ClassicStable) -> bool {
        self.key.as_deref().is_none_or(|key| super::classic_fits(key, g))
    }

    /// The group with the leader's `assignments`: every member its own, empty when the leader names none, as the
    /// record of the generation holds them.
    fn with_assignments(&self, assignments: Vec<(String, Bytes)>) -> ClassicStable {
        let mut named: BTreeMap<_, _> = assignments.into_iter().collect();
        let mut record = self.stable.clone();
        for (id, m) in &mut record.members {
            m.assignment = named.remove(id).unwrap_or_default();
        }
        record
    }

    /// A static member's new instance takes over the old member id's place
    /// (KIP-345); the old id is fenced from then on.
    fn replace_static(
        &mut self,
        now: u64,
        args: JoinArgs,
        old: String,
        id: String,
        waiter: W,
        out: &mut Vec<Completion<W>>,
    ) {
        let leader_before = self.stable.leader.clone();
        // The group as the replacement leaves it, with the same edits, which it takes once it fits: the old place
        // and its assignment under the new id, the new protocols and timeouts. In `Stable` it is written as it is.
        let mut next = self.stable.clone();
        rename(&mut next, &old, &id);
        refresh(&mut next, &id, &args);
        if !self.fits(&next) {
            out.push(join_error(waiter, UNKNOWN_SERVER_ERROR, id));
            return;
        }
        self.stable = next;
        if let Some(live) = self.live.remove(&old) {
            if let Some(w) = live.join {
                out.push(join_error(w, FENCED_INSTANCE_ID, old.clone()));
            }
            if let Some(w) = live.sync {
                out.push(sync_error(w, FENCED_INSTANCE_ID));
            }
        }
        let session_deadline = Some(after(now, self.stable.members[&id].session_timeout_ms.into()));
        self.live.insert(id.clone(), Live { session_deadline, is_new: false, join: None, sync: None });
        if let Some(j) = self.joined.iter_mut().find(|j| **j == old) {
            *j = id.clone();
        }
        // The new instance syncs for itself; the old id never will.
        self.pending_sync.remove(&old);
        let supports_skip_assignment = args.supports_skip_assignment;
        self.await_join(&id, waiter, out);
        match self.state {
            // Unless the next generation's protocol would change, nothing
            // is reassigned: the group is persisted with the new id, and the
            // new instance, waiting in its join meanwhile, gets the
            // generation once that is written (`persisted`) and its
            // assignment with its sync.
            ClassicState::Stable if Some(self.select_protocol()) == self.stable.protocol => {
                let persist = self.persist(self.stable.clone());
                out.push(persist);
                self.held_joins.push(HeldJoin {
                    generation: self.stable.generation,
                    seq: self.last_seq,
                    member_id: id,
                    leader_before,
                    skip_assignment: supports_skip_assignment,
                });
            }
            ClassicState::Stable => self.maybe_prepare_rebalance_or_complete_join(now, out),
            // The leader may already have the old id in its assignment.
            ClassicState::CompletingRebalance => self.prepare_rebalance(now, out),
            ClassicState::PreparingRebalance => self.maybe_complete_join_phase(now, out),
            ClassicState::Empty => unreachable!("a static member makes the group non-empty"),
        }
    }

    /// Removes a member, answering what it waited for; a leader that goes
    /// hands over to the first member in join order.
    fn remove_member(&mut self, id: &str, out: &mut Vec<Completion<W>>) {
        self.stable.members.remove(id);
        if let Some(live) = self.live.remove(id) {
            if let Some(w) = live.join {
                out.push(join_error(w, UNKNOWN_MEMBER_ID, String::new()));
            }
            if let Some(w) = live.sync {
                out.push(sync_error(w, UNKNOWN_MEMBER_ID));
            }
        }
        self.joined.retain(|j| j != id);
        self.pending.remove(id);
        self.pending_sync.remove(id);
        if self.is_leader(id) {
            self.stable.leader = self.ordered().into_iter().next();
        }
    }

    /// Every member is waiting in a join, and no member id handed out is
    /// still to come.
    fn all_joined(&self) -> bool {
        self.pending.is_empty() && self.live.values().all(|l| l.join.is_some())
    }

    /// The largest rebalance timeout of the members.
    fn rebalance_timeout(&self) -> u64 {
        self.stable.members.values().map(|m| u64::from(m.rebalance_timeout_ms)).max().unwrap_or(0)
    }

    fn maybe_prepare_rebalance_or_complete_join(&mut self, now: u64, out: &mut Vec<Completion<W>>) {
        if self.state == ClassicState::PreparingRebalance {
            self.maybe_complete_join_phase(now, out);
        } else {
            self.prepare_rebalance(now, out);
        }
    }

    fn prepare_rebalance(&mut self, now: u64, out: &mut Vec<Completion<W>>) {
        if self.state == ClassicState::CompletingRebalance {
            for m in self.stable.members.values_mut() {
                m.assignment = Bytes::new();
            }
            self.propagate(now, REBALANCE_IN_PROGRESS, out);
        }
        self.pending_sync.clear();
        self.sync_timer = None;
        // What waited for a record is superseded: waiting syncs were told
        // to rejoin above, and a held join takes part in this rebalance.
        self.held_assignments = None;
        self.held_joins.clear();
        let initial = self.state == ClassicState::Empty;
        self.previous_state = self.state;
        self.state = ClassicState::PreparingRebalance;
        if initial {
            self.join_timer = Some(JoinTimer::Initial {
                at: after(now, INITIAL_REBALANCE_DELAY_MS),
                delay_ms: INITIAL_REBALANCE_DELAY_MS,
                remaining_ms: self.rebalance_timeout().saturating_sub(INITIAL_REBALANCE_DELAY_MS),
            });
        } else if self.all_joined() {
            self.complete_join(now, out);
        } else {
            self.join_timer = Some(JoinTimer::Rebalance { at: after(now, self.rebalance_timeout()) });
        }
    }

    /// Completes the join phase once every member is in, except during the
    /// initial delay, which always runs out.
    fn maybe_complete_join_phase(&mut self, now: u64, out: &mut Vec<Completion<W>>) {
        if self.state == ClassicState::PreparingRebalance
            && self.previous_state != ClassicState::Empty
            && self.all_joined()
        {
            self.complete_join(now, out);
        }
    }

    /// Ends the join phase: dynamic members that did not rejoin go (static
    /// ones stay until their session ends), and the next generation starts.
    fn complete_join(&mut self, now: u64, out: &mut Vec<Completion<W>>) {
        self.join_timer = None;
        let gone: Vec<String> = self
            .stable
            .members
            .iter()
            .filter(|(id, m)| m.instance_id.is_none() && self.live.get(*id).is_none_or(|l| l.join.is_none()))
            .map(|(id, _)| id.clone())
            .collect();
        for id in gone {
            self.remove_member(&id, out);
        }
        if !self.stable.members.is_empty() && !self.elect_joined_leader() {
            // No member rejoined: wait another rebalance timeout, until
            // sessions have removed the silent static members.
            self.join_timer = Some(JoinTimer::Rebalance { at: after(now, self.rebalance_timeout()) });
            return;
        }
        self.stable.generation += 1;
        self.pending_sync.clear();
        self.previous_state = self.state;
        if self.stable.members.is_empty() {
            self.stable.protocol = None;
            self.stable.leader = None;
            self.state = ClassicState::Empty;
            self.joined.clear();
            let persist = self.persist(self.stable.clone());
            out.push(persist);
            return;
        }
        self.stable.protocol = Some(self.select_protocol());
        self.state = ClassicState::CompletingRebalance;
        let members = self.member_list();
        for id in self.ordered() {
            let is_leader = self.is_leader(&id);
            let session = self.stable.members[&id].session_timeout_ms;
            let live = self.live.get_mut(&id).expect("a member");
            live.is_new = false;
            live.session_deadline = Some(after(now, session.into()));
            if let Some(w) = live.join.take() {
                let list = if is_leader { members.clone() } else { Vec::new() };
                out.push(self.join_answer(w, &id, list));
            }
            self.pending_sync.insert(id);
        }
        self.joined.clear();
        self.sync_timer = Some((after(now, self.rebalance_timeout()), self.stable.generation));
    }

    /// Keeps a leader that rejoined, else names the first member that did;
    /// false when none did.
    fn elect_joined_leader(&mut self) -> bool {
        let joined = |id: &str| self.live.get(id).is_some_and(|l| l.join.is_some());
        if self.stable.leader.as_deref().is_some_and(joined) {
            return true;
        }
        match self.ordered().into_iter().find(|id| joined(id)) {
            Some(id) => {
                self.stable.leader = Some(id);
                true
            }
            None => false,
        }
    }

    /// Kafka's vote: each member names its most preferred protocol that
    /// every member supports, and the most named wins; a tie goes to the
    /// protocol named first in join order (Kafka leaves it to a hash map).
    fn select_protocol(&self) -> String {
        let ids = self.ordered();
        let supported = |name: &str| self.stable.members.values().all(|m| m.protocols.iter().any(|(n, _)| n == name));
        let mut votes: Vec<(&str, usize)> = Vec::new();
        for id in &ids {
            let m = &self.stable.members[id];
            let Some((name, _)) = m.protocols.iter().find(|(n, _)| supported(n)) else { continue };
            match votes.iter_mut().find(|v| v.0 == name.as_str()) {
                Some(v) => v.1 += 1,
                None => votes.push((name, 1)),
            }
        }
        let mut best: Option<(&str, usize)> = None;
        for (name, count) in votes {
            if best.is_none_or(|(_, c)| count > c) {
                best = Some((name, count));
            }
        }
        best.expect("joins are checked for a common protocol").0.to_string()
    }

    /// A member's sync arrived: once all have, the sync wait ends.
    fn synced(&mut self, id: &str) {
        self.pending_sync.remove(id);
        if self.pending_sync.is_empty() {
            self.sync_timer = None;
        }
    }

    /// Answers every waiting sync with `error` and, without one, the
    /// member's assignment; each such member's session starts again.
    fn propagate(&mut self, now: u64, error: i16, out: &mut Vec<Completion<W>>) {
        let protocol = if error == NONE { self.stable.protocol.clone() } else { None };
        for (id, m) in &self.stable.members {
            let Some(live) = self.live.get_mut(id) else { continue };
            if let Some(waiter) = live.sync.take() {
                let assignment = m.assignment.clone();
                out.push(Completion::Sync { waiter, error, protocol: protocol.clone(), assignment });
                live.session_deadline = Some(after(now, m.session_timeout_ms.into()));
            }
        }
    }
}

fn join_error<W>(waiter: W, error: i16, member_id: String) -> Completion<W> {
    Completion::Join {
        waiter,
        error,
        generation: -1,
        protocol: None,
        leader: None,
        member_id,
        members: Vec::new(),
        skip_assignment: false,
    }
}

fn sync_error<W>(waiter: W, error: i16) -> Completion<W> {
    Completion::Sync { waiter, error, protocol: None, assignment: Bytes::new() }
}
