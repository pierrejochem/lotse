//! Which node leads which group, as the leaders say (ADR 0151).
//!
//! A Kafka client asks any node for every partition's leader, also of
//! groups that node does not host. Every node tells every other node of
//! its view which groups it leads, with their terms, in a `LeaderReport`
//! frame: on every change of that set and every [`LEADER_REPORT_INTERVAL`].
//! A node names a group only while it leads it and a quorum answered a
//! round it sent within an election timeout (ADR 0095), so a deposed
//! leader that has not heard of the new term yet claims nothing.
//!
//! What a report says is a hint for clients, never a safety decision: a
//! client sent to a node that no longer leads gets `NOT_LEADER_OR_FOLLOWER`
//! and asks again.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use lotse_raft::NodeId;
use lotse_rt::Instant;

use crate::wire::GroupId;

/// How often a node reports the groups it leads when nothing changed.
pub(crate) const LEADER_REPORT_INTERVAL: Duration = Duration::from_secs(2);

/// How long an entry lasts without a report that names it again: three
/// intervals, so one or two lost reports forget nothing.
const FORGET_AFTER: Duration = Duration::from_secs(6);

const _: () = assert!(FORGET_AFTER.as_nanos() == 3 * LEADER_REPORT_INTERVAL.as_nanos());

/// The leader a node last reported for a group.
#[derive(Debug, Clone, Copy)]
struct Entry {
    node: NodeId,
    term: u64,
    at: Instant,
}

/// Each group's leader as the leaders reported it: at most one entry per
/// group, and only entries reported within [`FORGET_AFTER`].
#[derive(Debug, Default)]
pub(crate) struct Leaders {
    groups: BTreeMap<GroupId, Entry>,
}

impl Leaders {
    /// Takes node `from`'s report that it leads `groups` (each with its
    /// term) at `now`. Per group the highest term wins; a lower term than
    /// the entry's is a stale report and changes nothing; a group this
    /// report leaves out is no longer `from`'s.
    pub(crate) fn report(&mut self, from: NodeId, groups: &[(GroupId, u64)], now: Instant) {
        let named: BTreeSet<GroupId> = groups.iter().map(|(g, _)| *g).collect();
        self.groups.retain(|g, e| fresh(e, now) && (e.node != from || named.contains(g)));
        for &(group, term) in groups {
            if self.groups.get(&group).is_some_and(|e| e.term > term) {
                continue;
            }
            self.groups.insert(group, Entry { node: from, term, at: now });
        }
    }

    /// The node that leads `group` and its term, as last reported within
    /// [`FORGET_AFTER`] of `now`.
    pub(crate) fn leader(&self, group: GroupId, now: Instant) -> Option<(NodeId, u64)> {
        self.groups.get(&group).filter(|e| fresh(e, now)).map(|e| (e.node, e.term))
    }

    /// The entries held, fresh or not yet pruned.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.groups.len()
    }
}

fn fresh(e: &Entry, now: Instant) -> bool {
    now.saturating_duration_since(e.at) < FORGET_AFTER
}

#[cfg(test)]
mod tests;
