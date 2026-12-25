//! What a node counts for `DescribeMetrics`: traffic and connections (in
//! the tasks that own them, so atomics), and per group what the main loop
//! sees: acknowledged produces, fetches, deliveries and acks, and how long
//! produces took to be acknowledged.
//!
//! Counters only grow while the node runs; rates are the difference of two
//! answers, which the reader (the console) takes. A group's counters grow
//! only while this node leads it, so summing the answers of all nodes
//! counts every produce once.
//!
//! Nothing here decides anything: metrics are read, never acted on.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use lotse_proto::{
    CommittedOffset, ConsumerMetrics, ConsumerState, DescribeMetricsResponse, GroupMemberMetrics, GroupMetrics,
    GroupResponsive, HostMetrics, LATENCY_BUCKETS, PartitionMetrics, QueueMetrics, ReplicaProgress, Response,
    ShareMetrics, TxnResource,
};
use lotse_raft::NodeId;
use lotse_rt::{HostStats, Instant, Runtime};

use super::{Clients, ClusterView, Outbox, ids, queues};
use crate::auth::Principal;
use crate::groups::GroupKind;
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;
use lotse_auth::roles::Operation;

/// Traffic and connections, counted by the tasks that own them.
#[derive(Debug, Default)]
pub(crate) struct NetStats {
    pub(crate) client_in: AtomicU64,
    pub(crate) client_out: AtomicU64,
    pub(crate) peer_in: AtomicU64,
    pub(crate) peer_out: AtomicU64,
    pub(crate) connections: AtomicU64,
}

impl NetStats {
    /// Counts `n` more of `counter`.
    pub(crate) fn add(counter: &AtomicU64, n: usize) {
        counter.fetch_add(n as u64, Ordering::Relaxed);
    }
}

/// What the node itself is, for `DescribeMetrics`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NodeView<'a> {
    pub(crate) id: NodeId,
    /// Whether its network proves who each peer is: off on plain TCP,
    /// where nodes reach each other as anonymous (ADR 0149).
    pub(crate) verifies_peers: bool,
    /// Whether every client must authenticate: then nobody acts as
    /// anonymous, not even through a forwarded request (ADR 0152).
    pub(crate) auth_required: bool,
    pub(crate) started: Instant,
    pub(crate) net: &'a NetStats,
    /// The host as last read (every few seconds).
    pub(crate) host: HostStats,
    /// The node's open client sessions (ADR 0121).
    pub(crate) sessions: &'a crate::auth::OpenSessions,
    /// Its token sign-ins so far (ADR 0133).
    pub(crate) token_sign_ins: &'a crate::auth::TokenSignIns,
    /// Connections it refused (ADR 0148).
    pub(crate) refusals: &'a crate::throttle::Refusals,
    /// Its free disk limit and whether it is below it (ADR 0122); `None`
    /// until the host was read.
    pub(crate) disk: Option<lotse_proto::DiskMetrics>,
    /// Nodes whose disk is below their limit (ADR 0122): those the metadata
    /// group recorded, and this node itself at once when it is.
    pub(crate) disk_low: &'a std::collections::BTreeSet<NodeId>,
    /// Storage limits the metadata group recorded full (ADR 0147), by
    /// tenant and prefix; the empty prefix is the tenant's own.
    pub(crate) quotas_full: &'a std::collections::BTreeSet<(String, String)>,
    /// On the metadata leader: when it last counted storage usage, ms
    /// since the Unix epoch, and what it found (ADR 0147).
    pub(crate) quota_usage: Option<&'a (u64, crate::quota::Usage)>,
    /// Byte rates and connection limits as this node applied them
    /// (ADR 0148).
    pub(crate) limits: &'a crate::throttle::Limits,
    /// Whether access tokens sign in (`[auth] tokens`, ADR 0133): Kafka's
    /// delegation token requests are refused while they do not (ADR 0159).
    pub(crate) tokens: bool,
    /// The cluster's defaults for share groups (`[kafka]` in the cluster
    /// file), which `DescribeGroupConfigs` names as the source of a value
    /// no group sets. The same on every node: the cluster file is.
    pub(crate) kafka_group_defaults: crate::KafkaGroupDefaults,
}

static NO_LIMITS: crate::throttle::Limits = crate::throttle::Limits::NONE;

static NO_FULL_QUOTAS: std::collections::BTreeSet<(String, String)> = std::collections::BTreeSet::new();

static NO_LOW: std::collections::BTreeSet<NodeId> = std::collections::BTreeSet::new();

static NO_SESSIONS: crate::auth::OpenSessions = crate::auth::OpenSessions::new();

static NO_SIGN_INS: crate::auth::TokenSignIns = crate::auth::TokenSignIns::new();

static NO_REFUSALS: crate::throttle::Refusals = crate::throttle::Refusals::new();

static NO_NET: NetStats = NetStats {
    client_in: AtomicU64::new(0),
    client_out: AtomicU64::new(0),
    peer_in: AtomicU64::new(0),
    peer_out: AtomicU64::new(0),
    connections: AtomicU64::new(0),
};

impl Default for NodeView<'_> {
    fn default() -> Self {
        NodeView {
            id: 0,
            verifies_peers: false,
            auth_required: false,
            started: Instant::ZERO,
            net: &NO_NET,
            host: HostStats::default(),
            sessions: &NO_SESSIONS,
            token_sign_ins: &NO_SIGN_INS,
            refusals: &NO_REFUSALS,
            disk: None,
            disk_low: &NO_LOW,
            quotas_full: &NO_FULL_QUOTAS,
            quota_usage: None,
            limits: &NO_LIMITS,
            tokens: true,
            kafka_group_defaults: crate::KafkaGroupDefaults::default(),
        }
    }
}

/// Counted per group while this node leads it.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct GroupCounters {
    pub(crate) produce_bytes: u64,
    pub(crate) produce_records: u64,
    pub(crate) fetch_bytes: u64,
    pub(crate) delivered: u64,
    pub(crate) acked: u64,
}

/// Everything the main loop counts.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub(crate) groups: BTreeMap<GroupId, GroupCounters>,
    latency: [u64; LATENCY_BUCKETS],
}

impl Stats {
    /// A produce of `bytes` and `records` to `group`, acknowledged `took`
    /// after it arrived.
    pub(crate) fn produced(&mut self, group: GroupId, bytes: u64, records: u64, took: Duration) {
        let c = self.groups.entry(group).or_default();
        c.produce_bytes += bytes;
        c.produce_records += records;
        self.latency[bucket(took)] += 1;
    }

    pub(crate) fn group(&mut self, group: GroupId) -> &mut GroupCounters {
        self.groups.entry(group).or_default()
    }
}

/// The most share groups on partitions one answer lists, and the most bytes
/// they take in it: group ids may be 32,767 bytes long.
const MAX_SHARES: usize = 10_000;
const MAX_SHARE_BYTES: usize = 1 << 20;

/// The room for share groups in a `DescribeMetrics` answer whose frame has
/// `rest` bytes without them.
fn share_room(rest: usize) -> usize {
    (lotse_rt::MAX_FRAME - crate::version::FRAME_HEADROOM).saturating_sub(rest).min(MAX_SHARE_BYTES)
}

/// The histogram bucket of `took`: the first `i` with `took < 2^i` ms.
fn bucket(took: Duration) -> usize {
    let ms = took.as_millis();
    (0..LATENCY_BUCKETS - 1).find(|&i| ms < 1u128 << i).unwrap_or(LATENCY_BUCKETS - 1)
}

impl Clients {
    /// Answers `DescribeMetrics` from what this node has and counts.
    pub(super) fn describe_metrics<R: Runtime, S: StateMachine>(
        &self,
        outbox: &Outbox,
        id: u32,
        view: &ClusterView<'_>,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
        who: &Principal,
    ) {
        let mut resp = self.metrics(view, groups);
        let host = crate::access::acl_host(&outbox.peer);
        // Who answers its leaders lately is told to other nodes, which
        // judge from it whether one may stop, and to who sees the whole
        // cluster (ADR 0117).
        if !matches!(who, Principal::Node(_)) && !view.access.sees_cluster(who) {
            resp.responsive.clear();
        }
        // Only what `who` may see: resources by their tenant and role, and
        // a consumer group only if every resource it touches is visible
        // (one that touches none, only to who sees the whole cluster).
        // The cluster's own groups (metadata, coordinator) belong to no
        // resource: only cluster admins and viewers see them.
        let visible = |r: u64| match view.access.resources.get(&r) {
            Some((name, tenant)) => view.access.may(who, host, Operation::Describe, tenant, name),
            None => view.access.sees_cluster(who),
        };
        resp.partitions.retain(|p| visible(p.resource_id));
        resp.queues.retain(|q| visible(q.resource_id));
        resp.groups.retain(|g| {
            // The group itself, by its tenant and id (ADR 0062).
            if view.access.describe_group_id(who, host, &g.tenant, &g.group_id).is_err() {
                return false;
            }
            let owned = g.members.iter().flat_map(|m| m.owned.iter().map(|t| t.resource_id));
            let mut touched = owned.chain(g.offsets.iter().map(|o| o.resource_id)).peekable();
            if touched.peek().is_none() {
                return view.access.sees_cluster(who);
            }
            touched.all(visible)
        });
        // Share groups last, in the room the rest leaves: their ids are the
        // clients' to choose, and an answer too long for a frame would be
        // none. A node reads sizes and who answers whom from another, and
        // must get those whatever the groups are, so it is told of none.
        if !matches!(who, Principal::Node(_)) {
            let mut resp = Response::DescribeMetrics(Box::new(resp));
            let room = share_room(lotse_proto::encode_response(id, &resp).len());
            // Both the stream and the group's id.
            let (shares, left_out) = self.share_metrics(view, room, |s, tenant, group| {
                visible(s) && view.access.describe_group_id(who, host, tenant, group).is_ok()
            });
            if let Response::DescribeMetrics(r) = &mut resp {
                (r.shares, r.shares_left_out) = (shares, left_out);
            }
            return outbox.push(id, &resp);
        }
        outbox.push(id, &Response::DescribeMetrics(Box::new(resp)));
    }

    /// The share groups on partitions of this node that `visible` lets
    /// through (by stream, tenant and group id), within [`MAX_SHARES`] and
    /// `room` bytes, and how many did not fit. Those with the shortest ids
    /// come first, so long ones crowd out none but their like. What the node
    /// counted before it lost a partition stays, as every counter does, but
    /// not for a stream that is gone.
    fn share_metrics(
        &self,
        view: &ClusterView<'_>,
        room: usize,
        visible: impl Fn(u64, &str, &str) -> bool,
    ) -> (Vec<ShareMetrics>, u64) {
        let partitions: BTreeMap<u64, usize> =
            view.streams.iter().map(|s| (s.resource_id, s.partitions.len())).collect();
        let mut all: Vec<_> = self
            .shares
            .observe()
            .filter(|((tenant, group, stream, partition), ..)| {
                partitions.get(stream).is_some_and(|n| (*partition as usize) < *n) && visible(*stream, tenant, group)
            })
            .map(|entry| (ShareMetrics::encoded_len(&entry.0.0, &entry.0.1), entry))
            .collect();
        // Stable: those of one length stay in the order of their keys.
        all.sort_by_key(|(len, _)| *len);
        let mut used = 0;
        let fit = all.iter().take(MAX_SHARES).take_while(|(len, _)| {
            used += len;
            used <= room
        });
        let fit = fit.count();
        let left_out = (all.len() - fit) as u64;
        all.truncate(fit);
        all.sort_by_key(|(_, (key, ..))| *key);
        let shares =
            all.into_iter().map(|(_, ((tenant, group_id, resource_id, partition), in_flight, counts))| ShareMetrics {
                tenant: tenant.clone(),
                group_id: group_id.clone(),
                resource_id: *resource_id,
                partition: *partition,
                in_flight,
                archived: counts.archived,
                dead_letters: counts.letters,
                dead_letters_failed: counts.letters_failed,
            });
        (shares.collect(), left_out)
    }

    /// Everything this node has and counts but its share groups
    /// ([`Clients::share_metrics`]), unfiltered: `DescribeMetrics` shows
    /// each principal part of it, the operator's endpoint all of it (ADR
    /// 0117).
    pub(crate) fn metrics<R: Runtime, S: StateMachine>(
        &self,
        view: &ClusterView<'_>,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
    ) -> DescribeMetricsResponse {
        let node = &view.node;
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let h = node.host;
        let host = HostMetrics {
            cpu_permille: h.cpu.map(|c| (c.clamp(0.0, 1.0) * 1000.0).round() as u16),
            memory_bytes: h.memory_bytes,
            memory_limit_bytes: h.memory_limit_bytes,
            disk_free_bytes: h.disk_free_bytes,
            disk_total_bytes: h.disk_total_bytes,
        };
        let mut resp = DescribeMetricsResponse {
            node_id: node.id as u32,
            version: env!("CARGO_PKG_VERSION").into(),
            uptime_ms: (view.now - node.started).as_millis() as u64,
            metadata_group: view.admin.metadata.unwrap_or(0),
            coordinator_group: view.coordinator.unwrap_or(0),
            connections: load(&node.net.connections) as u32,
            client_in_bytes: load(&node.net.client_in),
            client_out_bytes: load(&node.net.client_out),
            peer_in_bytes: load(&node.net.peer_in),
            peer_out_bytes: load(&node.net.peer_out),
            commit_latency: self.stats.latency.to_vec(),
            host,
            // The view is rebuilt from the metadata only once the groups of
            // what it shows deleted are closed and their files removed.
            removed_through: (view.deleted.applied > 0).then_some(view.deleted.applied),
            disk: node.disk,
            ..DescribeMetricsResponse::default()
        };
        for (&g, replica) in groups {
            let raft = replica.raft_ref();
            if raft.leads_with_quorum()
                && let Some(heard) = raft.responsive()
            {
                resp.responsive.push(GroupResponsive {
                    group: g,
                    term: raft.term(),
                    nodes: heard.into_iter().map(|n| n as u32).collect(),
                });
            }
            let (resource_id, partition) = view.resource_of(g).unwrap_or((0, 0));
            let c = self.stats.groups.get(&g).copied().unwrap_or_default();
            // Raft index = offset + 1: a replica holding index i holds offsets below i.
            let replicas = raft
                .matched()
                .map(|m| m.into_iter().map(|(n, i)| ReplicaProgress { node_id: n as u32, log_end: i }).collect())
                .unwrap_or_default();
            let hw = raft.commit();
            resp.partitions.push(PartitionMetrics {
                group: g,
                resource_id,
                partition,
                // Led only while a quorum answers: a deposed leader that has
                // not heard of the new term yet does not claim it (ADR 0095).
                leader: raft.leads_with_quorum(),
                term: raft.term(),
                high_watermark: hw,
                last_stable: replica.last_stable_offset(),
                log_start: replica.log_start(),
                log_end: replica.log().next_offset(),
                size_bytes: replica.log().size_bytes(),
                produce_bytes: c.produce_bytes,
                produce_records: c.produce_records,
                fetch_bytes: c.fetch_bytes,
                replicas,
                oldest_timestamp_ms: replica.oldest_timestamp_ms(),
                open_transactions: replica.open_transactions() as u32,
            });
        }
        // Every queue this node leads with a quorum behind it, served
        // (subscribed to) or not.
        for qc in view.queues {
            let Some(replica) = groups.get(&qc.group).filter(|r| r.raft_ref().leads_with_quorum()) else { continue };
            let Some(q) = replica.queue() else { continue };
            let serving = self.queues.get(&qc.group).filter(|s| s.term == replica.raft_ref().term());
            let in_flight = serving.map_or(0, |s| s.dispatcher.in_flight_count());
            let limit = queues::deliverable(replica);
            let ready = q.unsettled_in(q.floor(), limit.max(q.floor())).saturating_sub(in_flight);
            let c = self.stats.groups.get(&qc.group).copied().unwrap_or_default();
            let consumers = serving.map_or_else(Vec::new, |s| {
                s.dispatcher
                    .subscriptions()
                    .map(|(sub, conn)| ConsumerMetrics {
                        subscription_id: sub,
                        peer: s.conns.get(&conn).map(|o| o.peer.clone()).unwrap_or_default(),
                        in_flight: s.dispatcher.in_flight_of(sub).len() as u32,
                        credit: s.dispatcher.credit_of(sub),
                        state: if s.dispatcher.active() == Some(sub) {
                            ConsumerState::Active
                        } else if s.dispatcher.is_standby(sub) {
                            ConsumerState::Standby
                        } else {
                            ConsumerState::Shared
                        },
                        in_flight_bytes: s.dispatcher.in_flight_bytes_of(sub),
                    })
                    .collect()
            });
            // Per priority level (ADR 0120): what the leader has not read
            // for levels yet, a queue nobody subscribed to all of it, is
            // counted apart.
            let (ready_by_level, ready_level_unread) = if qc.priority_levels > 1 {
                serving
                    .and_then(|s| s.ready_by_level(q, limit, qc.priority_levels))
                    .unwrap_or_else(|| (vec![0; usize::from(qc.priority_levels)], ready))
            } else {
                (Vec::new(), 0)
            };
            resp.queues.push(QueueMetrics {
                resource_id: qc.resource_id,
                ready,
                in_flight,
                in_open_txns: q.in_open_transactions(),
                delivered: c.delivered,
                acked: c.acked,
                consumers,
                ready_by_level,
                ready_level_unread,
            });
        }
        // Consumer groups, from the coordinator's leader.
        if let Some(coord) = view.coordinator.and_then(|g| groups.get(&g))
            && coord.raft_ref().leads_with_quorum()
        {
            let state = coord.coordinator().groups();
            for (group_id, g) in &state.groups {
                let members = g
                    .members
                    .iter()
                    .map(|(member_id, m)| {
                        let mut owned: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
                        for (r, p) in &m.assigned {
                            owned.entry(*r).or_default().push(*p);
                        }
                        let owned =
                            owned.into_iter().map(|(resource_id, partitions)| TxnResource { resource_id, partitions });
                        GroupMemberMetrics { member_id: member_id.clone(), owned: owned.collect() }
                    })
                    .collect();
                let offsets = state
                    .offsets
                    .iter()
                    .filter(|((g, _, _), _)| g == group_id)
                    .map(|((_, r, p), c)| CommittedOffset { resource_id: *r, partition: *p, offset: c.offset })
                    .collect();
                let (tenant, group_id) = ids::split(group_id);
                resp.groups.push(GroupMetrics {
                    group_id: group_id.to_string(),
                    tenant: tenant.to_string(),
                    epoch: g.epoch,
                    members,
                    offsets,
                    kind: match g.kind {
                        GroupKind::Native => lotse_proto::GroupKind::Native,
                        GroupKind::Kafka => lotse_proto::GroupKind::Consumer,
                        GroupKind::Share => lotse_proto::GroupKind::Share,
                    },
                });
            }
        }
        resp
    }

    /// What node `me` sees of itself for the operator's endpoint (ADR
    /// 0117): all its metrics, the names behind them and where each of its
    /// groups stands. Whether the asker may read the metrics is the
    /// caller's to fill in.
    pub(crate) fn observe<R: Runtime, S: StateMachine>(
        &self,
        view: &ClusterView<'_>,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
    ) -> crate::ops::Observation {
        use crate::ops::{GroupHealth, GroupState, ResourceName};
        let mut resources = BTreeMap::new();
        let named = |id: u64, kind: &'static str| {
            let (name, tenant) = view.access.resources.get(&id).cloned().unwrap_or_default();
            ResourceName { kind, tenant, name }
        };
        for s in view.streams {
            resources.insert(s.resource_id, named(s.resource_id, "stream"));
        }
        for q in view.queues {
            resources.insert(q.resource_id, named(q.resource_id, "queue"));
        }
        let health = groups
            .iter()
            .map(|(&g, replica)| {
                let raft = replica.raft_ref();
                let leads = raft.role() == lotse_raft::Role::Leader;
                let state =
                    GroupState::of(leads, raft.leads_with_quorum(), raft.hears_leader(), view.lagging.contains(&g));
                (g, GroupHealth { membership: raft.membership().clone(), state })
            })
            .collect();
        let metadata = view.admin.metadata.and_then(|g| groups.get(&g)).map(|replica| replica.metadata());
        let certificate_requests_pending =
            metadata.map(|state| state.cert_requests.values().filter(|r| r.pending(view.unix_ms)).count() as u64);
        let tokens = metadata.map(|state| state.live_tokens(view.unix_ms) as u64);
        let (token_sign_ins_ok, token_sign_ins_failed) = view.node.token_sign_ins.get();
        let (rates, throttle_ms) = self.throttles.observe(crate::throttle::millis(view.now));
        let (connections_refused_principal, connections_refused_address) = view.node.refusals.get();
        let rate_limits = metadata
            .map(|state| {
                let mut all = Vec::new();
                for ((tenant, subject), r) in &state.rates {
                    let dirs = [(crate::throttle::Dir::In, r.in_bps), (crate::throttle::Dir::Out, r.out_bps)];
                    for (dir, bps) in dirs {
                        if let Some(bps) = bps {
                            all.push(crate::ops::RateLimitGauge {
                                tenant: tenant.clone(),
                                subject: crate::throttle::subject_label(subject.as_ref()),
                                direction: dir.name(),
                                bps,
                            });
                        }
                    }
                }
                all
            })
            .unwrap_or_default();
        let connection_limits = metadata
            .map(|state| {
                let l = state.connection_limits.iter();
                l.map(|(s, max)| (crate::throttle::subject_label(s.as_ref()), *max)).collect()
            })
            .unwrap_or_default();
        let (audit_events, audit_dropped) = self.audit_sink.counted();
        // On the metadata leader: what applied and is not in the audit log
        // yet (ADR 0149).
        let audit_pump_lag = view.admin.metadata.and_then(|g| groups.get(&g)).and_then(|replica| {
            let leads = replica.raft_ref().role() == lotse_raft::Role::Leader;
            let on = view.admin.audit.is_some() && replica.metadata().writes(crate::version::AUDIT_SINCE);
            (leads && on).then(|| replica.metadata().audit_lag(replica.applied()))
        });
        let mut metrics = self.metrics(view, groups);
        (metrics.shares, metrics.shares_left_out) = self.share_metrics(view, MAX_SHARE_BYTES, |_, _, _| true);
        crate::ops::Observation {
            audit_events,
            audit_dropped,
            audit_pump_lag,
            rate_limits,
            rates,
            throttle_ms,
            connection_limits,
            connections_refused_principal,
            connections_refused_address,
            node_id: view.node.id,
            metrics,
            resources,
            groups: health,
            certificate_requests_pending,
            tokens,
            token_sign_ins_ok,
            token_sign_ins_failed,
            may_scrape: false,
            quotas: metadata
                .map(|state| {
                    state
                        .quotas
                        .iter()
                        .map(|((tenant, prefix), q)| crate::ops::QuotaGauge {
                            tenant: tenant.clone(),
                            prefix: prefix.clone(),
                            bytes: q.bytes,
                            full: q.full,
                        })
                        .collect()
                })
                .unwrap_or_default(),
            quota_usage: view.node.quota_usage.map(|(_, u)| {
                let tenants = u.per_tenant.iter().map(|(t, n)| (t.clone(), String::new(), *n));
                let limits = u
                    .per_limit
                    .iter()
                    .filter(|((_, p), _)| !p.is_empty())
                    .map(|((t, p), n)| (t.clone(), p.clone(), *n));
                let mut all: Vec<crate::ops::QuotaUsage> = tenants
                    .chain(limits)
                    .map(|(tenant, prefix, used_bytes)| crate::ops::QuotaUsage { tenant, prefix, used_bytes })
                    .collect();
                all.sort_by(|a, b| (&a.tenant, &a.prefix).cmp(&(&b.tenant, &b.prefix)));
                all
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn share_groups_take_what_the_rest_of_the_frame_leaves() {
        let most = lotse_rt::MAX_FRAME - crate::version::FRAME_HEADROOM;
        assert_eq!(share_room(1_000), MAX_SHARE_BYTES);
        assert_eq!(share_room(most - 100), 100);
        assert_eq!(share_room(lotse_rt::MAX_FRAME), 0);
    }

    #[test]
    fn latencies_fall_into_power_of_two_buckets() {
        let ms = Duration::from_millis;
        assert_eq!(bucket(ms(0)), 0);
        assert_eq!(bucket(ms(1)), 1, "1 ms is not under 1 ms");
        assert_eq!(bucket(ms(3)), 2);
        assert_eq!(bucket(ms(4)), 3);
        assert_eq!(bucket(ms(1 << 15)), LATENCY_BUCKETS - 1);
        assert_eq!(bucket(Duration::from_secs(3_600)), LATENCY_BUCKETS - 1);
    }
}
