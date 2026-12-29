//! A node whose metadata state may be behind does not refuse for the
//! cluster version (ADR 0164): what a version it does not have in force
//! would allow is answered with a code the client retries, Kafka's and
//! native, and the coordinator writes no record whose form depends on it.
//! The same requests on a node whose state is current, at no cluster
//! version, are refused for good, as before.

use std::time::Duration;

use bytes::Bytes;
use lotse_kafka::frame::{KafkaRequest, RequestHeader as KafkaHeader};
use lotse_kafka::wire::Decode;
use lotse_proto::{DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsResource, DescribeAuditRequest};

use super::*;
use crate::kafka::{DEFAULT_ADVERTISE, KafkaCall, KafkaListener};

/// Kafka's codes these tests expect.
const UNSUPPORTED_VERSION: i16 = 35;
const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const LEADER_NOT_AVAILABLE: i16 = 5;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;

/// `G` is both the metadata and the coordinator group: one replica that
/// leads and has applied an entry of its term, and no cluster version set.
async fn unversioned(rt: &SimRuntime) -> Groups {
    let mut r = single(rt).await;
    lead(&mut r).await;
    assert_eq!(r.metadata().cluster_version, None);
    BTreeMap::from([(G, r)])
}

/// The view of the node holding [`unversioned`], its metadata state `behind`
/// or current (ADR 0145).
fn view(now: Instant, behind: bool) -> ClusterView<'static> {
    static STREAMS: std::sync::LazyLock<[StreamConfig; 1]> =
        std::sync::LazyLock::new(|| [StreamConfig { name: "orders".into(), resource_id: 7, partitions: vec![G] }]);
    static ADDRS: BTreeMap<NodeId, String> = BTreeMap::new();
    static VOTERS: BTreeMap<GroupId, Vec<NodeId>> = BTreeMap::new();
    ClusterView {
        streams: &STREAMS[..],
        queues: &[],
        exchanges: &[],
        deleted: &NOTHING_DELETED,
        group_session: Duration::from_secs(45),
        group_heartbeat: Duration::from_secs(5),
        admin: AdminView {
            metadata: Some(G),
            nodes: &[1],
            configured_groups: 1,
            voters: &VOTERS,
            ..AdminView::default()
        },
        client_addrs: &ADDRS,
        zones: &NO_ZONES,
        coordinator: Some(G),
        node: NodeView::default(),
        now,
        unix_ms: 0,
        access: &KNOWN,
        lagging: &NOT_LAGGING,
        current_voters: &NO_CURRENT,
        metadata_behind: behind,
    }
}

/// The body of the Kafka answer to `request`, asked of the node in `groups`
/// at version `api_version` of `api_key`, its header cut (a flexible one with
/// its empty tags).
async fn kafka_on(
    clients: &mut Clients,
    rt: &SimRuntime,
    groups: &mut Groups,
    behind: bool,
    (api_key, api_version, flexible): (i16, i16, bool),
    request: KafkaRequest,
) -> Bytes {
    let listener = Arc::new(KafkaListener {
        tenant: crate::DEFAULT_TENANT.into(),
        port: Some(9092),
        server_names: Vec::new(),
        advertise: DEFAULT_ADVERTISE.into(),
        auto_create_topics: false,
    });
    let outbox = Arc::new(Outbox::kafka(listener.clone()));
    let header = KafkaHeader { api_key, api_version, correlation_id: 7, client_id: Some("c".into()) };
    assert!(outbox.kafka_reserve(7));
    let call = KafkaCall { header, request, listener };
    let req = ClientRequest::kafka(outbox.clone(), call, Principal::Anonymous, 0);
    clients.handle(req, &view(rt.now(), behind), groups).await.unwrap();
    let frame = outbox.queue.lock().unwrap().pop_front().expect("an answer");
    frame.slice(if flexible { 5 } else { 4 }..)
}

/// [`kafka_on`] with a node's first request.
async fn kafka(
    rt: &SimRuntime,
    groups: &mut Groups,
    behind: bool,
    about: (i16, i16, bool),
    request: KafkaRequest,
) -> Bytes {
    kafka_on(&mut Clients::default(), rt, groups, behind, about, request).await
}

/// Kafka's group and transaction requests: `COORDINATOR_LOAD_IN_PROGRESS`
/// while the node cannot tell, which Kafka's clients retry against the
/// same coordinator.
#[test]
fn kafka_coordinator_requests_on_a_node_behind_are_retried() {
    use lotse_kafka::messages::*;
    for behind in [false, true] {
        Sim::new(11).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let expected = if behind { COORDINATOR_LOAD_IN_PROGRESS } else { UNSUPPORTED_VERSION };

            let r = HeartbeatRequest {
                group_id: "g".into(),
                generation_id: 1,
                member_id: "m".into(),
                ..Default::default()
            };
            let mut b = kafka(&rt, &mut groups, behind, (12, 3, false), KafkaRequest::Heartbeat(r)).await;
            assert_eq!(
                HeartbeatResponse::decode(&mut b, 3).unwrap().error_code,
                expected,
                "Heartbeat, behind {behind}"
            );

            let r = ConsumerGroupHeartbeatRequest {
                group_id: "g".into(),
                member_id: "m".into(),
                member_epoch: 0,
                rebalance_timeout_ms: 1_000,
                subscribed_topic_names: Some(vec!["orders".into()]),
                topic_partitions: Some(Vec::new()),
                ..Default::default()
            };
            let mut b = kafka(&rt, &mut groups, behind, (68, 0, true), KafkaRequest::ConsumerGroupHeartbeat(r)).await;
            let got = ConsumerGroupHeartbeatResponse::decode(&mut b, 0).unwrap().error_code;
            assert_eq!(got, expected, "ConsumerGroupHeartbeat, behind {behind}");

            let r = DeleteGroupsRequest { groups_names: vec!["g".into()], ..Default::default() };
            let mut b = kafka(&rt, &mut groups, behind, (42, 1, false), KafkaRequest::DeleteGroups(r)).await;
            let got = DeleteGroupsResponse::decode(&mut b, 1).unwrap().results[0].error_code;
            assert_eq!(got, expected, "DeleteGroups, behind {behind}");

            let r = InitProducerIdRequest {
                transactional_id: Some("t".into()),
                transaction_timeout_ms: 60_000,
                producer_id: -1,
                producer_epoch: -1,
                ..Default::default()
            };
            let mut b = kafka(&rt, &mut groups, behind, (22, 1, false), KafkaRequest::InitProducerId(r)).await;
            let got = InitProducerIdResponse::decode(&mut b, 1).unwrap().error_code;
            assert_eq!(got, expected, "InitProducerId, behind {behind}");

            let r = EndTxnRequest {
                transactional_id: "t".into(),
                producer_id: 1,
                producer_epoch: 0,
                committed: true,
                ..Default::default()
            };
            let mut b = kafka(&rt, &mut groups, behind, (26, 2, false), KafkaRequest::EndTxn(r)).await;
            assert_eq!(EndTxnResponse::decode(&mut b, 2).unwrap().error_code, expected, "EndTxn, behind {behind}");

            // A share fetch would claim share state in the coordinator group: nothing is loaded.
            let r = ShareFetchRequest {
                group_id: Some("g".into()),
                member_id: Some("m".into()),
                share_session_epoch: 0,
                max_records: 500,
                batch_size: 500,
                max_bytes: 1 << 20,
                topics: vec![share_fetch_request::FetchTopic {
                    topic_id: crate::client::kafka::topic_id(7),
                    partitions: vec![share_fetch_request::FetchPartition::default()],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut b = kafka(&rt, &mut groups, behind, (78, 1, true), KafkaRequest::ShareFetch(r)).await;
            let got = ShareFetchResponse::decode(&mut b, 1).unwrap();
            if behind {
                // The session goes on; each partition is retried elsewhere after metadata, nothing loaded.
                let codes: Vec<i16> =
                    got.responses.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code)).collect();
                assert_eq!((got.error_code, codes), (0, vec![NOT_LEADER_OR_FOLLOWER]), "ShareFetch, behind");
            } else {
                assert_eq!((got.error_code, got.responses.len()), (UNSUPPORTED_VERSION, 0), "ShareFetch");
            }
        });
    }
}

/// Acknowledgements of a share group would be written to the coordinator group: refused for good below 0.5, and while
/// the node cannot tell each partition `NOT_LEADER_OR_FOLLOWER`, which Kafka's share consumer sends again; nothing is
/// loaded or written.
#[test]
fn share_acknowledgements_on_a_node_behind_are_retried() {
    use lotse_kafka::messages::*;
    for behind in [false, true] {
        Sim::new(13).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let before = groups[&G].raft_ref().last_index();
            let mut clients = Clients::default();
            let topic_id = crate::client::kafka::topic_id(7);
            let fetch = |epoch: i32, acknowledgement_batches| {
                let partition = share_fetch_request::FetchPartition { acknowledgement_batches, ..Default::default() };
                KafkaRequest::ShareFetch(ShareFetchRequest {
                    group_id: Some("g".into()),
                    member_id: Some("m".into()),
                    share_session_epoch: epoch,
                    topics: vec![share_fetch_request::FetchTopic {
                        topic_id,
                        partitions: vec![partition],
                        ..Default::default()
                    }],
                    ..Default::default()
                })
            };
            kafka_on(&mut clients, &rt, &mut groups, behind, (78, 1, true), fetch(0, Vec::new())).await;
            let batch = share_fetch_request::AcknowledgementBatch { acknowledge_types: vec![1], ..Default::default() };
            let mut b = kafka_on(&mut clients, &rt, &mut groups, behind, (78, 1, true), fetch(1, vec![batch])).await;
            let got = ShareFetchResponse::decode(&mut b, 1).unwrap();
            let codes: Vec<i16> =
                got.responses.iter().flat_map(|t| t.partitions.iter().map(|p| p.acknowledge_error_code)).collect();

            let batch =
                share_acknowledge_request::AcknowledgementBatch { acknowledge_types: vec![1], ..Default::default() };
            let r = ShareAcknowledgeRequest {
                group_id: Some("g".into()),
                member_id: Some("m".into()),
                share_session_epoch: 2,
                topics: vec![share_acknowledge_request::AcknowledgeTopic {
                    topic_id,
                    partitions: vec![share_acknowledge_request::AcknowledgePartition {
                        acknowledgement_batches: vec![batch],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let request = KafkaRequest::ShareAcknowledge(r);
            let mut b = kafka_on(&mut clients, &rt, &mut groups, behind, (79, 1, true), request).await;
            let ack = ShareAcknowledgeResponse::decode(&mut b, 1).unwrap();
            let acked: Vec<i16> =
                ack.responses.iter().flat_map(|t| t.partitions.iter().map(|p| p.error_code)).collect();
            if behind {
                assert_eq!((got.error_code, codes), (0, vec![NOT_LEADER_OR_FOLLOWER]));
                assert_eq!((ack.error_code, acked), (0, vec![NOT_LEADER_OR_FOLLOWER]));
            } else {
                assert_eq!((got.error_code, codes), (UNSUPPORTED_VERSION, vec![]));
                assert_eq!((ack.error_code, acked), (UNSUPPORTED_VERSION, vec![]));
            }
            assert!(clients.take_share_jobs().is_empty());
            assert_eq!(groups[&G].raft_ref().last_index(), before, "nothing written");
        });
    }
}

/// The share group requests the coordinator's leader answers, with 0.4 in force: those that would write are refused for
/// good, or with `COORDINATOR_LOAD_IN_PROGRESS` while the node cannot tell, and write nothing, though the groups are
/// there to change; a description, which needs nothing of 0.5, is answered either way. (The offsets requests:
/// `share_group_offsets_requests_on_a_node_behind_are_retried`.)
#[test]
fn share_group_requests_on_a_node_behind_are_retried_and_write_nothing() {
    use lotse_kafka::messages::*;
    const GROUP_ID_NOT_FOUND: i16 = 69;
    for behind in [false, true] {
        Sim::new(18).run(move |rt| async move {
            let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
            // What a node that could tell would delete, and one with a member.
            put_share(&mut groups, "g", &[]).await;
            put_share(&mut groups, "members", &["m"]).await;
            let last = groups[&G].raft_ref().last_index();
            let expected = if behind { COORDINATOR_LOAD_IN_PROGRESS } else { UNSUPPORTED_VERSION };

            for (group, epoch) in [("new", 0), ("members", 0), ("members", 1), ("members", -1)] {
                let r = ShareGroupHeartbeatRequest {
                    group_id: group.into(),
                    member_id: "m".into(),
                    member_epoch: epoch,
                    subscribed_topic_names: Some(vec!["orders".into()]),
                    ..Default::default()
                };
                let mut b = kafka(&rt, &mut groups, behind, (76, 1, true), KafkaRequest::ShareGroupHeartbeat(r)).await;
                let got = ShareGroupHeartbeatResponse::decode(&mut b, 1).unwrap();
                assert_eq!((got.error_code, got.assignment), (expected, None), "{group} {epoch}, behind {behind}");
            }

            let r = DeleteGroupsRequest { groups_names: vec!["g".into()], ..Default::default() };
            let mut b = kafka(&rt, &mut groups, behind, (42, 1, false), KafkaRequest::DeleteGroups(r)).await;
            let got = DeleteGroupsResponse::decode(&mut b, 1).unwrap().results[0].error_code;
            assert_eq!(got, expected, "DeleteGroups, behind {behind}");

            // Of nothing: there is no such group, whatever the version.
            let r = ShareGroupDescribeRequest { group_ids: vec!["none".into()], ..Default::default() };
            let mut b = kafka(&rt, &mut groups, behind, (77, 1, true), KafkaRequest::ShareGroupDescribe(r)).await;
            let got = ShareGroupDescribeResponse::decode(&mut b, 1).unwrap();
            assert_eq!(got.groups[0].error_code, GROUP_ID_NOT_FOUND, "ShareGroupDescribe, behind {behind}");
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written, behind {behind}");
        });
    }
    // A version in force stays so, however far behind the state may be: the node serves.
    Sim::new(19).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE).await;
        let last = groups[&G].raft_ref().last_index();
        let mut d = CoordDriver::new(&rt);
        d.behind = true;
        let r = share_write_code(&mut d, &mut groups, share_write(3, 1, 10)).await;
        assert_eq!(r, ErrorCode::NONE);
        assert!(groups[&G].raft_ref().last_index() > last);
    });
}

/// A share group `id` with `members` and offset 5 on partition 0 of stream 7, straight into the coordinator.
async fn put_share(groups: &mut Groups, id: &str, members: &[&str]) {
    use crate::groups::{GroupKind, GroupMeta, MemberMeta};
    let mut g = GroupMeta { epoch: 1, kind: GroupKind::Share, ..Default::default() };
    for m in members {
        let member = MemberMeta { epoch: 1, subscribed: BTreeSet::from([7]), ..Default::default() };
        g.members.insert((*m).to_string(), member);
    }
    let settled = crate::share::Settled { start_offset: 5, state_epoch: 0, write: 1, batches: Vec::new() };
    let state = crate::share::record::ShareRecord::Write {
        group: id.into(),
        resource: 7,
        partition: 0,
        leader_epoch: 1,
        settled,
    };
    let r = groups.get_mut(&G).unwrap();
    r.propose_internal(crate::groups::group_change_record(id, None, &g, true).unwrap()).unwrap();
    r.propose_internal(crate::share::record::share_batch(&state).unwrap()).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
    assert!(r.coordinator().groups().groups.contains_key(id));
    assert!(r.coordinator().shares().get(id, 7, 0).is_some());
}

async fn set_version_0_5(groups: &mut Groups) {
    let version = crate::version::KAFKA_SINCE;
    let r = groups.get_mut(&G).unwrap();
    r.propose_internal(crate::metadata::record(&crate::metadata::Change::SetClusterVersion { version })).unwrap();
    for _ in 0..3 {
        r.process().await.unwrap();
    }
}

/// The record that removes the share states of deleted streams is one of 0.5: a coordinator that cannot tell leaves it,
/// and writes it once it can.
#[test]
fn a_coordinator_behind_leaves_the_states_of_deleted_streams() {
    for behind in [false, true] {
        Sim::new(20).run(move |rt| async move {
            let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
            put_share(&mut groups, "g", &[]).await;
            let mut d = CoordDriver::new(&rt);
            d.behind = behind;
            d.deleted = Box::leak(Box::new(crate::metadata::Deleted {
                tombstones: BTreeSet::from([7]),
                ..crate::metadata::Deleted::NONE
            }));
            let last = groups[&G].raft_ref().last_index();
            for _ in 0..3 {
                d.now = d.now + Duration::from_secs(2);
                d.rounds(&mut groups).await;
            }
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written, behind {behind}");
            set_version_0_5(&mut groups).await;
            d.now = d.now + Duration::from_secs(2);
            d.rounds(&mut groups).await;
            assert!(groups[&G].coordinator().shares().resources().is_empty(), "removed, behind {behind}");
        });
    }
}

/// A coordinator that cannot tell the version refuses the heartbeats of Kafka's members, so their absence says nothing
/// of them, nor does a partition one could not say it released: it removes no one, and counts both from when it can
/// tell, also where it had begun to count before.
#[test]
fn a_member_refused_by_a_coordinator_behind_is_not_removed_once_it_can_tell() {
    use crate::groups::{GroupKind, GroupMeta, MemberMeta};
    Sim::new(21).run(|rt| async move {
        let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
        put_share(&mut groups, "g", &["m"]).await;
        let releasing = MemberMeta {
            epoch: 1,
            revoking: BTreeSet::from([(7, 0)]),
            rebalance_timeout_ms: 1_000,
            ..Default::default()
        };
        let consumers =
            GroupMeta { epoch: 1, kind: GroupKind::Kafka, members: BTreeMap::from([("c".to_string(), releasing)]) };
        let record = crate::groups::group_change_record("k", None, &consumers, true).unwrap();
        groups.get_mut(&G).unwrap().propose_internal(record).unwrap();
        let mut d = CoordDriver::new(&rt);
        let start = d.now;
        // Current at first, then behind. The session is 45 s: it runs out once meanwhile, and nearly again.
        for (s, behind) in [(0, false), (44, true), (46, true), (89, true)] {
            (d.now, d.behind) = (start + Duration::from_secs(s), behind);
            d.rounds(&mut groups).await;
        }
        let members = |groups: &Groups| {
            let state = &groups[&G].coordinator().groups().groups;
            ["g", "k"].map(|id| state.get(id).map_or(0, |g| g.members.len()))
        };
        assert_eq!(members(&groups), [1, 1], "no one is removed");
        set_version_0_5(&mut groups).await;
        d.behind = false;
        for (s, left) in [(92, 1), (136, 1), (138, 0)] {
            d.now = start + Duration::from_secs(s);
            d.rounds(&mut groups).await;
            assert_eq!(members(&groups), [left; 2], "after {s} s");
        }
    });
}

/// Kafka's admin requests that write what 0.5 brought: `LEADER_NOT_AVAILABLE`
/// while the node cannot tell, as every admin translation answers a write
/// refused before anything was written; nothing is sent.
#[test]
fn kafka_admin_requests_on_a_node_behind_are_retried() {
    use lotse_kafka::messages::alter_client_quotas_request::{EntityData, EntryData, OpData};
    use lotse_kafka::messages::alter_user_scram_credentials_request::ScramCredentialUpsertion;
    use lotse_kafka::messages::create_acls_request::AclCreation;
    use lotse_kafka::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
    use lotse_kafka::messages::*;
    for behind in [false, true] {
        Sim::new(12).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let expected = if behind { LEADER_NOT_AVAILABLE } else { UNSUPPORTED_VERSION };

            let creation = AclCreation {
                resource_type: 2,
                resource_name: "orders".into(),
                resource_pattern_type: 3,
                principal: "User:bob".into(),
                host: "*".into(),
                operation: 3,
                permission_type: 3,
                ..Default::default()
            };
            let r = CreateAclsRequest { creations: vec![creation], ..Default::default() };
            let mut b = kafka(&rt, &mut groups, behind, (30, 1, false), KafkaRequest::CreateAcls(r)).await;
            let got = CreateAclsResponse::decode(&mut b, 1).unwrap().results[0].error_code;
            assert_eq!(got, expected, "CreateAcls, behind {behind}");

            let upsertion = ScramCredentialUpsertion {
                name: "bob".into(),
                mechanism: 2,
                iterations: 8_192,
                salt: Bytes::from_static(b"0123456789abcdef"),
                salted_password: Bytes::from(vec![7u8; 64]),
                ..Default::default()
            };
            let r = AlterUserScramCredentialsRequest { upsertions: vec![upsertion], ..Default::default() };
            let mut b =
                kafka(&rt, &mut groups, behind, (51, 0, true), KafkaRequest::AlterUserScramCredentials(r)).await;
            let got = AlterUserScramCredentialsResponse::decode(&mut b, 0).unwrap().results[0].error_code;
            assert_eq!(got, expected, "AlterUserScramCredentials, behind {behind}");

            let config = AlterableConfig {
                name: "max.message.bytes".into(),
                config_operation: 0,
                value: Some("100000".into()),
                ..Default::default()
            };
            let resource = AlterConfigsResource {
                resource_type: 2,
                resource_name: "orders".into(),
                configs: vec![config],
                ..Default::default()
            };
            let r = IncrementalAlterConfigsRequest { resources: vec![resource], ..Default::default() };
            let mut b = kafka(&rt, &mut groups, behind, (44, 0, false), KafkaRequest::IncrementalAlterConfigs(r)).await;
            let got = IncrementalAlterConfigsResponse::decode(&mut b, 0).unwrap().responses[0].error_code;
            assert_eq!(got, expected, "IncrementalAlterConfigs, behind {behind}");

            // A share group's configs, set and by the legacy request, are a record of 0.5; validated the same.
            for validate_only in [false, true] {
                let config = AlterableConfig {
                    name: "share.record.lock.duration.ms".into(),
                    config_operation: 0,
                    value: Some("20000".into()),
                    ..Default::default()
                };
                let resource = AlterConfigsResource {
                    resource_type: 32,
                    resource_name: "g".into(),
                    configs: vec![config],
                    ..Default::default()
                };
                let r =
                    IncrementalAlterConfigsRequest { resources: vec![resource], validate_only, ..Default::default() };
                let request = KafkaRequest::IncrementalAlterConfigs(r);
                let mut b = kafka(&rt, &mut groups, behind, (44, 0, false), request).await;
                let got = IncrementalAlterConfigsResponse::decode(&mut b, 0).unwrap().responses[0].error_code;
                assert_eq!(got, expected, "a group's IncrementalAlterConfigs, behind {behind}");

                let resource = alter_configs_request::AlterConfigsResource {
                    resource_type: 32,
                    resource_name: "g".into(),
                    configs: vec![alter_configs_request::AlterableConfig {
                        name: "share.record.lock.duration.ms".into(),
                        value: Some("20000".into()),
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let r = AlterConfigsRequest { resources: vec![resource], validate_only, ..Default::default() };
                let mut b = kafka(&rt, &mut groups, behind, (33, 1, false), KafkaRequest::AlterConfigs(r)).await;
                let got = AlterConfigsResponse::decode(&mut b, 1).unwrap().responses[0].error_code;
                assert_eq!(got, expected, "a group's AlterConfigs, behind {behind}");
            }

            // A quota entry: before 0.5 its rates are judged against cluster version 0.3, and the node picks the
            // entry's form by 0.5, so a node behind asks again; one that is current refuses for the version.
            let entry = EntryData {
                entity: vec![EntityData {
                    entity_type: "user".into(),
                    entity_name: Some("bob".into()),
                    ..Default::default()
                }],
                ops: vec![OpData {
                    key: "producer_byte_rate".into(),
                    value: 1_000.0,
                    remove: false,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let r = AlterClientQuotasRequest { entries: vec![entry], ..Default::default() };
            let mut b = kafka(&rt, &mut groups, behind, (49, 0, false), KafkaRequest::AlterClientQuotas(r)).await;
            let got = AlterClientQuotasResponse::decode(&mut b, 0).unwrap().entries[0].error_code;
            assert_eq!(got, expected, "AlterClientQuotas, behind {behind}");
        });
    }
}

/// The native answer to `request` from the node in `groups`.
async fn native(rt: &SimRuntime, groups: &mut Groups, behind: bool, request: Request) -> Response {
    native_as(rt, groups, behind, Principal::Anonymous, request).await
}

/// The native answer to `request` from `principal`, asked of the node in `groups`.
async fn native_as(
    rt: &SimRuntime,
    groups: &mut Groups,
    behind: bool,
    principal: Principal,
    request: Request,
) -> Response {
    let outbox = Arc::new(Outbox::default());
    let key = request.api_key();
    let req = ClientRequest {
        outbox: outbox.clone(),
        header: RequestHeader { api_key: key, api_version: 0, correlation_id: 3, flags: 0 },
        request,
        principal,
        mechanism: 0,
        read_at_least: Vec::new(),
        dialect: Dialect::Native,
    };
    let mut clients = Clients::default();
    clients.handle(req, &view(rt.now(), behind), groups).await.unwrap();
    let frame = outbox.queue.lock().unwrap().pop_front().expect("an answer");
    lotse_proto::decode_response(frame, key).unwrap().1
}

/// Native requests: `NOT_LEADER` from a node that serves them for itself (a
/// read, a partition's leader), `COORDINATOR_NOT_AVAILABLE` from the
/// coordinator; both retriable, and the clients count them as not answered.
#[test]
fn native_requests_on_a_node_behind_are_retried() {
    for behind in [false, true] {
        Sim::new(13).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let audit = Request::DescribeAudit(DescribeAuditRequest {
                from: None,
                limit: 0,
                tenant: None,
                principal: None,
                kind: None,
                since_ms: None,
                until_ms: None,
            });
            let Response::DescribeAudit(r) = native(&rt, &mut groups, behind, audit).await else {
                panic!("an audit answer")
            };
            let expected = if behind { ErrorCode::NOT_LEADER } else { ErrorCode::UNSUPPORTED_VERSION };
            assert_eq!(r.error, expected, "DescribeAudit, behind {behind}");

            let delete = Request::DeleteRecords(DeleteRecordsRequest {
                resources: vec![DeleteRecordsResource {
                    resource_id: 7,
                    partitions: vec![DeleteRecordsPartition { partition: 0, offset: -1 }],
                }],
                timeout_ms: 1_000,
            });
            let Response::DeleteRecords(r) = native(&rt, &mut groups, behind, delete).await else {
                panic!("a delete answer")
            };
            assert_eq!(r.resources[0].partitions[0].error, expected, "DeleteRecords, behind {behind}");

            let delete = Request::DeleteGroups(lotse_proto::DeleteGroupsRequest {
                group_ids: vec!["g".into()],
                tenant: String::new(),
            });
            let Response::DeleteGroups(r) = native(&rt, &mut groups, behind, delete).await else {
                panic!("a delete answer")
            };
            let expected = if behind { ErrorCode::COORDINATOR_NOT_AVAILABLE } else { ErrorCode::UNSUPPORTED_VERSION };
            assert_eq!(r.results[0].error, expected, "DeleteGroups, behind {behind}");
        });
    }
}

/// `WriteShareState` is a format of cluster version 0.5: a coordinator that
/// cannot tell whether it is in force answers `COORDINATOR_NOT_AVAILABLE`,
/// which the share partition's leader retries, and one that can tell it is
/// not answers `UNSUPPORTED_VERSION`; neither writes anything (ADR 0164).
#[test]
fn a_share_write_on_a_node_behind_is_retried_and_writes_nothing() {
    for behind in [false, true] {
        Sim::new(15).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let last = groups[&G].raft_ref().last_index();
            let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
            let answer = native_as(&rt, &mut groups, behind, Principal::Node(2), Request::WriteShareState(w)).await;
            let Response::Outcome(o) = answer else { panic!("an outcome") };
            let expected = if behind { ErrorCode::COORDINATOR_NOT_AVAILABLE } else { ErrorCode::UNSUPPORTED_VERSION };
            assert_eq!(o.error, expected, "no cluster version, behind {behind}");
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written, behind {behind}");
            assert!(groups[&G].coordinator().shares().is_empty());
        });
        // 0.4 in force, which the node can tell: refused for good, unless its view may be behind.
        Sim::new(16).run(move |rt| async move {
            let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
            let last = groups[&G].raft_ref().last_index();
            let Request::WriteShareState(w) = share_write(3, 1, 10) else { unreachable!() };
            let answer = native_as(&rt, &mut groups, behind, Principal::Node(2), Request::WriteShareState(w)).await;
            let Response::Outcome(o) = answer else { panic!("an outcome") };
            let expected = if behind { ErrorCode::COORDINATOR_NOT_AVAILABLE } else { ErrorCode::UNSUPPORTED_VERSION };
            assert_eq!(o.error, expected, "0.4 in force, behind {behind}");
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written, behind {behind}");
        });
    }
}

/// A share partition's leader claiming a state (a read with a leader epoch) writes a record, so a coordinator that
/// cannot tell the cluster version writes none and is retried, as for a write.
#[test]
fn a_share_claim_on_a_node_behind_is_retried_and_writes_nothing() {
    for behind in [false, true] {
        Sim::new(17).run(move |rt| async move {
            let mut groups = coordinator_at(&rt, crate::version::KAFKA_SINCE - 1).await;
            let last = groups[&G].raft_ref().last_index();
            let answer = native_as(&rt, &mut groups, behind, Principal::Node(2), share_read_at(2)).await;
            let Response::ReadShareState(r) = answer else { panic!("a read's answer") };
            let expected = if behind { ErrorCode::COORDINATOR_NOT_AVAILABLE } else { ErrorCode::UNSUPPORTED_VERSION };
            assert_eq!(r.error, expected, "0.4 in force, behind {behind}");
            assert!(!r.found);
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written, behind {behind}");
        });
    }
}

/// Every group record's form follows the cluster version (version 4 before
/// 0.5, version 5 from it): a coordinator whose metadata view may be behind
/// writes none and asks the member to retry, where one whose view is current
/// writes the native group's change in the form of the version it has.
#[test]
fn a_coordinator_behind_writes_no_group_record() {
    for behind in [false, true] {
        Sim::new(14).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let last = groups[&G].raft_ref().last_index();
            let join = Request::GroupHeartbeat(lotse_proto::GroupHeartbeatRequest {
                group_id: "g".into(),
                tenant: String::new(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 1_000,
                subscribed: Some(vec![7]),
                owned: None,
                instance_id: None,
                subscribed_pattern: None,
            });
            let outbox = Arc::new(Outbox::default());
            let req = ClientRequest {
                outbox: outbox.clone(),
                header: RequestHeader { api_key: ApiKey::GROUP_HEARTBEAT, api_version: 0, correlation_id: 3, flags: 0 },
                request: join,
                principal: Principal::Anonymous,
                mechanism: 0,
                read_at_least: Vec::new(),
                dialect: Dialect::Native,
            };
            let mut clients = Clients::default();
            clients.handle(req, &view(rt.now(), behind), &mut groups).await.unwrap();
            let written = groups[&G].raft_ref().last_index() > last;
            assert_eq!(written, !behind, "a record proposed, behind {behind}");
            if behind {
                let frame = outbox.queue.lock().unwrap().pop_front().expect("an answer");
                let Response::GroupHeartbeat(r) =
                    lotse_proto::decode_response(frame, ApiKey::GROUP_HEARTBEAT).unwrap().1
                else {
                    panic!("a heartbeat answer")
                };
                assert_eq!(r.error, ErrorCode::COORDINATOR_NOT_AVAILABLE);
            }
        });
    }
}

/// A produce's batch that only cluster version 0.5 takes (longer than the
/// 1 MiB before it, or gzip and snappy): refused for good by a leader whose
/// metadata view is current at an earlier version, and with `NOT_LEADER`,
/// which the client retries, by one whose view may be behind.
#[test]
fn a_leader_behind_refuses_a_batch_of_0_5_retriably() {
    let admission = |behind: bool| Admission {
        full: None,
        quota: None,
        gate: None,
        cluster_version: None,
        behind,
        max_len: lotse_record::LEGACY_MAX_BATCH_LEN,
        max_len_at_0_5: 2 * lotse_record::LEGACY_MAX_BATCH_LEN,
        in_sync: None,
        copies: 1,
    };
    let batch = |compression, value: &[u8]| {
        let mut options = BatchOptions::default();
        options.attributes.compression = compression;
        let mut b = BatchBuilder::new(options);
        b.push(0, None, Some(value), &[]);
        Batch::parse_within(&b.finish_within(4 << 20).unwrap(), 4 << 20).unwrap().0
    };
    let long = batch(lotse_record::Compression::None, &vec![1u8; lotse_record::LEGACY_MAX_BATCH_LEN]);
    let gzip = batch(lotse_record::Compression::Gzip, b"x");
    let plain = batch(lotse_record::Compression::None, b"x");
    for behind in [false, true] {
        let a = admission(behind);
        assert!(a.check(&plain).is_ok(), "behind {behind}");
        match (behind, a.check(&long)) {
            (true, Err(ProposeError::NotLeader(_))) | (false, Err(ProposeError::TooLarge { .. })) => {}
            (_, other) => panic!("a long batch, behind {behind}: {other:?}"),
        }
        match (behind, a.check(&gzip)) {
            (true, Err(ProposeError::NotLeader(_))) | (false, Err(ProposeError::Invalid(_))) => {}
            (_, other) => panic!("a gzip batch, behind {behind}: {other:?}"),
        }
    }
    // Longer than 0.5 takes too: refused for good, however far behind.
    let longer = batch(lotse_record::Compression::None, &vec![1u8; 2 * lotse_record::LEGACY_MAX_BATCH_LEN]);
    assert!(matches!(admission(true).check(&longer), Err(ProposeError::TooLarge { .. })));
    // A leader that has 0.5 in force takes both, behind or not.
    for behind in [false, true] {
        let a = Admission {
            cluster_version: Some(crate::version::KAFKA_SINCE),
            max_len: 2 * lotse_record::LEGACY_MAX_BATCH_LEN,
            ..admission(behind)
        };
        assert!(a.check(&long).is_ok() && a.check(&gzip).is_ok(), "behind {behind}");
    }
}

/// A Kafka producer of transaction version 2 adds no partitions itself; the leader asks the coordinator to add them
/// only while 0.5 is in force. A leader that cannot tell does not ask without `add`, which the coordinator would
/// refuse for good: the producer's first batch of a transaction is answered `NOT_LEADER`, and nothing is held.
#[test]
fn a_leader_behind_asks_a_transaction_version_2_producer_to_retry() {
    for behind in [false, true] {
        Sim::new(15).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let outbox = Arc::new(Outbox::default());
            let req = ProduceRequest {
                txn_id: Some("t".into()),
                tenant: String::new(),
                timeout_ms: 1_000,
                resources: vec![ProduceResource {
                    resource_id: 7,
                    partitions: vec![ProducePartition { partition: 0, batch: transactional_batch(5, 0, 0) }],
                }],
            };
            let mut clients = Clients::default();
            clients.produce(
                outbox.clone(),
                3,
                req,
                (&Principal::Anonymous, true, Some(12)),
                &view(rt.now(), behind),
                &mut groups,
            );
            let got = answers(&outbox);
            if behind {
                let [Response::Produce(r)] = &got[..] else { panic!("one answer: {got:?}") };
                assert_eq!(r.resources[0].partitions[0].error, ErrorCode::NOT_LEADER);
                assert!(clients.take_verify_jobs().is_empty(), "the coordinator is not asked");
            } else {
                assert!(got.is_empty(), "held for the coordinator: {got:?}");
            }
        });
    }
}

/// The same through the produce path with a real replica, whose own limit
/// comes from the same view: 1 MiB while 0.5 is not in force there. A batch
/// longer than that and within the configured limit is refused for good on a
/// node whose view is current and with `NOT_LEADER` on one whose view may be
/// behind, not with `MESSAGE_TOO_LARGE` by the replica before the admission
/// sees it.
#[test]
fn a_leader_behind_refuses_a_long_produce_retriably() {
    for behind in [false, true] {
        Sim::new(16).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            assert_eq!(groups[&G].batch_limit(), lotse_record::LEGACY_MAX_BATCH_LEN);
            let mut b = BatchBuilder::new(BatchOptions::default());
            b.push(0, None, Some(&vec![1u8; lotse_record::LEGACY_MAX_BATCH_LEN][..]), &[]);
            let batch = b.finish_within(4 << 20).unwrap();
            assert!(batch.len() > lotse_record::LEGACY_MAX_BATCH_LEN && batch.len() < 2 << 20);
            let outbox = Arc::new(Outbox::default());
            let req = ProduceRequest {
                txn_id: None,
                tenant: String::new(),
                timeout_ms: 1_000,
                resources: vec![ProduceResource {
                    resource_id: 7,
                    partitions: vec![ProducePartition { partition: 0, batch }],
                }],
            };
            let mut v = view(rt.now(), behind);
            v.admin.max_batch_bytes = Some(2 << 20);
            let last = groups[&G].raft_ref().last_index();
            let mut clients = Clients::default();
            clients.produce(outbox.clone(), 3, req, (&Principal::Anonymous, true, None), &v, &mut groups);
            let got = answers(&outbox);
            let [Response::Produce(r)] = &got[..] else { panic!("one answer: {got:?}") };
            let expected = if behind { ErrorCode::NOT_LEADER } else { ErrorCode::MESSAGE_TOO_LARGE };
            assert_eq!(r.resources[0].partitions[0].error, expected, "behind {behind}");
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing proposed, behind {behind}");
        });
    }
}

/// An alter or a deletion of a share group's offsets writes records of cluster version 0.5, and a description reads
/// what only they made: a node that cannot tell whether 0.5 is in force answers `COORDINATOR_LOAD_IN_PROGRESS`, which
/// Kafka's admin client sends again, and one that can tell `UNSUPPORTED_VERSION`; neither writes anything.
#[test]
fn share_group_offsets_requests_on_a_node_behind_are_retried() {
    use lotse_kafka::messages::*;
    for behind in [false, true] {
        Sim::new(18).run(move |rt| async move {
            let mut groups = unversioned(&rt).await;
            let last = groups[&G].raft_ref().last_index();
            let mut clients = Clients::default();
            let describe = KafkaRequest::DescribeShareGroupOffsets(DescribeShareGroupOffsetsRequest {
                groups: vec![describe_share_group_offsets_request::DescribeShareGroupOffsetsRequestGroup {
                    group_id: "g".into(),
                    ..Default::default()
                }],
                ..Default::default()
            });
            let mut b = kafka_on(&mut clients, &rt, &mut groups, behind, (90, 1, true), describe).await;
            let described = DescribeShareGroupOffsetsResponse::decode(&mut b, 1).unwrap().groups[0].error_code;
            let topic = alter_share_group_offsets_request::AlterShareGroupOffsetsRequestTopic {
                topic_name: "orders".into(),
                partitions: vec![Default::default()],
                ..Default::default()
            };
            let alter = KafkaRequest::AlterShareGroupOffsets(AlterShareGroupOffsetsRequest {
                group_id: "g".into(),
                topics: vec![topic],
                ..Default::default()
            });
            let mut b = kafka_on(&mut clients, &rt, &mut groups, behind, (91, 0, true), alter).await;
            let altered = AlterShareGroupOffsetsResponse::decode(&mut b, 0).unwrap().error_code;
            let delete = KafkaRequest::DeleteShareGroupOffsets(DeleteShareGroupOffsetsRequest {
                group_id: "g".into(),
                ..Default::default()
            });
            let mut b = kafka_on(&mut clients, &rt, &mut groups, behind, (92, 0, true), delete).await;
            let deleted = DeleteShareGroupOffsetsResponse::decode(&mut b, 0).unwrap().error_code;
            assert_eq!([described, altered, deleted], [if behind { 14 } else { 35 }; 3], "behind {behind}");
            assert_eq!(groups[&G].raft_ref().last_index(), last, "nothing written, behind {behind}");
        });
    }
}
