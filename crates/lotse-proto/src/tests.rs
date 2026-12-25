use bytes::{BufMut, Bytes, BytesMut};

use super::*;
use crate::samples::{self, requests, responses};

#[test]
fn every_request_round_trips() {
    for (i, req) in requests().into_iter().enumerate() {
        let frame = encode_request(i as u32 + 1, &req);
        let (header, back) = decode_request(frame).unwrap();
        assert_eq!(back, req);
        assert_eq!((header.api_key, header.api_version, header.correlation_id), (req.api_key(), 0, i as u32 + 1));
    }
}

#[test]
fn a_node_says_how_much_metadata_it_has_applied_and_clients_say_nothing() {
    // The tag is internal (ADR 0105): a client's request is as it was.
    let plain = encode_request(1, &Request::DescribeNodes(DescribeNodesRequest::default()));
    assert_eq!(plain.last(), Some(&0), "a client's request ends in an empty tag block, as before");
    let plain = decode_request(plain).unwrap().1;
    assert_eq!(plain, Request::DescribeNodes(DescribeNodesRequest { applied_at_least: None }));
    let req = Request::DescribeNodes(DescribeNodesRequest { applied_at_least: Some(u64::MAX - 1) });
    assert_eq!(decode_request(encode_request(1, &req)).unwrap().1, req);
}

/// `TxnMarker`'s tag 0 `decision` (ADR 0155): absent, the marker is
/// written exactly as before, so a node of an earlier release reads it.
#[test]
fn a_txn_marker_s_decision_is_tag_0_and_absent_without_one() {
    let marker = |decision| {
        Request::WriteTxnMarkers(WriteTxnMarkersRequest {
            markers: vec![TxnMarker {
                producer_id: 17,
                producer_epoch: 3,
                commit: true,
                coordinator_epoch: 9,
                decision,
                resources: vec![TxnResource { resource_id: 7, partitions: vec![1] }],
            }],
        })
    };
    let plain = encode_request(1, &marker(None));
    let decided = encode_request(1, &marker(Some(5)));
    // The marker's tag block and the request's: two empty ones without it;
    // with it, the marker's holds one tag (count and tag zigzag varints),
    // 0, its length (u32) 8 and the u64.
    assert_eq!(&plain[plain.len() - 2..], &[0, 0]);
    let mut tail = vec![2, 0, 8, 0, 0, 0];
    tail.extend_from_slice(&5u64.to_le_bytes());
    tail.push(0);
    assert_eq!(&decided[decided.len() - tail.len()..], &tail[..]);
    assert_eq!(decided[..decided.len() - tail.len()], plain[..plain.len() - 2], "the rest is as before");
    assert_eq!(decode_request(plain).unwrap().1, marker(None));
    assert_eq!(decode_request(decided).unwrap().1, marker(Some(5)));
}

/// `VerifyTxn`'s tag 2 `add` (ADR 0155): absent, the question is written
/// exactly as before, so a node of an earlier release reads it; with the
/// tenant's tag beside it, both are read.
#[test]
fn a_verify_txn_s_add_is_tag_2_and_absent_without_it() {
    let verify = |tenant: &str, add| {
        Request::VerifyTxn(VerifyTxnRequest {
            txn_id: "t".into(),
            tenant: tenant.into(),
            producer_id: 4,
            producer_epoch: 1,
            resource_id: 7,
            partition: 0,
            add,
        })
    };
    let plain = encode_request(1, &verify(DEFAULT_TENANT, false));
    assert_eq!(plain.last(), Some(&0), "no tags without it");
    let adding = encode_request(1, &verify(DEFAULT_TENANT, true));
    // One tag: count 1 and tag 2 as zigzag varints, its length (u32) 1, the byte 1.
    assert_eq!(&adding[adding.len() - 7..], &[2, 4, 1, 0, 0, 0, 1]);
    assert_eq!(adding[..adding.len() - 7], plain[..plain.len() - 1], "the rest is as before");
    for req in [verify(DEFAULT_TENANT, false), verify(DEFAULT_TENANT, true), verify("acme", true)] {
        assert_eq!(decode_request(encode_request(1, &req)).unwrap().1, req);
    }
}

/// `AlterUser`'s tag 0 `credential_256` (ADR 0157): absent, the request is
/// written exactly as before, so a node of an earlier release reads it and
/// stores the SHA-512 credential alone.
#[test]
fn an_alter_user_s_sha256_credential_is_tag_0_and_absent_without_one() {
    let data = |len: usize, fill: u8| ScramCredentialData {
        iterations: 4096,
        salt: Bytes::from(vec![fill; 16]),
        stored_key: Bytes::from(vec![fill; len]),
        server_key: Bytes::from(vec![fill + 1; len]),
    };
    let alter = |credential_256| {
        Request::AlterUser(AlterUserRequest {
            user: "alice".into(),
            credential: Some(data(64, 1)),
            credential_256,
            mechanisms: None,
        })
    };
    let plain = encode_request(1, &alter(None));
    assert_eq!(plain.last(), Some(&0), "no tags without it");
    let both = encode_request(1, &alter(Some(Box::new(data(32, 7)))));
    assert_eq!(both[..plain.len() - 1], plain[..plain.len() - 1], "the rest is as before");
    // One tag: count 1 and tag 0 as zigzag varints, then its bytes.
    assert_eq!(&both[plain.len() - 1..plain.len() + 1], &[2, 0]);
    for req in [alter(None), alter(Some(Box::new(data(32, 7))))] {
        assert_eq!(decode_request(encode_request(1, &req)).unwrap().1, req);
    }
}

/// `AlterUser`'s tag 1 `mechanisms` and `DescribeUsers`' tag 0
/// `each_mechanism` (ADR 0157): absent, each request is written exactly as
/// before.
#[test]
fn an_alter_of_one_mechanism_is_tag_1_and_a_describe_of_each_mechanism_tag_0() {
    let only = |mechanisms| {
        Request::AlterUser(AlterUserRequest {
            user: "alice".into(),
            credential: None,
            credential_256: None,
            mechanisms,
        })
    };
    let before = encode_request(1, &only(None));
    assert_eq!(before.last(), Some(&0), "no tags without it");
    let tagged = encode_request(1, &only(Some(1)));
    // One tag: count 1 and tag 1 as zigzag varints, its length (u32) and its byte.
    assert_eq!(&tagged[before.len() - 1..], &[2, 2, 1, 0, 0, 0, 1]);
    let all = Request::DescribeUsers(DescribeUsersRequest::default());
    let each = Request::DescribeUsers(DescribeUsersRequest { each_mechanism: true });
    assert_eq!(encode_request(1, &all).last(), Some(&0));
    for req in [only(None), only(Some(1)), only(Some(2)), all, each] {
        assert_eq!(decode_request(encode_request(1, &req)).unwrap().1, req);
    }
}

#[test]
fn a_session_mechanism_names_sha256_and_reserves_plain() {
    assert_eq!(session_mechanism::SCRAM_SHA_256, 5);
    assert_eq!(session_mechanism::PLAIN, 6);
}

#[test]
fn every_response_round_trips() {
    for (i, (key, resp)) in responses().into_iter().enumerate() {
        let frame = encode_response(i as u32, &resp);
        assert_eq!(response_correlation_id(&frame).unwrap(), i as u32);
        assert_eq!(decode_response(frame, key).unwrap(), (i as u32, resp));
    }
}

#[test]
fn a_partition_without_a_pin_or_placement_is_written_as_before() {
    // ADR 0121: the tags appear only when set, so an earlier reader sees
    // the same bytes.
    let partition = |pinned_leader, placed| PartitionMetadata {
        partition: 0,
        leader: 1,
        leader_term: 2,
        voters: vec![1, 2],
        pinned_leader,
        placed,
    };
    let answer = |p: PartitionMetadata| {
        Response::Metadata(MetadataResponse {
            brokers: Vec::new(),
            resources: vec![ResourceMetadata {
                error: ErrorCode::NONE,
                name: "s".into(),
                tenant: "t".into(),
                resource_id: 9,
                kind: kind::STREAM,
                partitions: vec![p],
                exchange: None,
            }],
        })
    };
    let plain = encode_response(1, &answer(partition(0, false)));
    let pinned = encode_response(1, &answer(partition(3, false)));
    let placed = encode_response(1, &answer(partition(0, true)));
    // One tag each: its number (a varint) and its value's length (4 bytes),
    // then a u32 for the pin and nothing for the placement.
    assert_eq!(pinned.len(), plain.len() + 1 + 4 + 4);
    assert_eq!(placed.len(), plain.len() + 1 + 4);
    for (frame, p) in [(plain, partition(0, false)), (pinned, partition(3, false)), (placed, partition(0, true))] {
        assert_eq!(decode_response(frame, ApiKey::METADATA).unwrap().1, answer(p));
    }
}

#[test]
fn records_are_not_copied_on_decode() {
    let records = Bytes::from(vec![9u8; 4096]);
    let resp = Response::Fetch(FetchResponse {
        throttle_ms: 0,
        resources: vec![FetchResourceResponse {
            resource_id: 1,
            partitions: vec![FetchPartitionResponse {
                partition: 0,
                error: ErrorCode::NONE,
                high_watermark: 1,
                last_stable_offset: 1,
                log_start_offset: 0,
                aborted_txns: vec![],
                records,
                leader_hint: None,
                preferred_replica: None,
            }],
        }],
    });
    let frame = encode_response(1, &resp);
    let start = frame.as_ptr() as usize;
    let end = start + frame.len();
    let (_, Response::Fetch(back)) = decode_response(frame, ApiKey::FETCH).unwrap() else { panic!() };
    let p = back.resources[0].partitions[0].records.as_ptr() as usize;
    assert!((start..end).contains(&p), "records point into the frame");
}

#[test]
fn an_unknown_key_or_version_is_reported_with_its_header() {
    let mut frame = BytesMut::from(&encode_request(77, &Request::ApiVersions)[..]);
    frame[2..4].copy_from_slice(&9u16.to_le_bytes()); // version 9
    match decode_request(frame.freeze()) {
        Err(DecodeError::Unsupported(h)) => assert_eq!((h.correlation_id, h.api_version), (77, 9)),
        other => panic!("{other:?}"),
    }
    let mut frame = BytesMut::from(&encode_request(5, &Request::ApiVersions)[..]);
    frame[0..2].copy_from_slice(&ApiKey(18).0.to_le_bytes()); // a key the design leaves free
    assert!(matches!(decode_request(frame.freeze()), Err(DecodeError::Unsupported(_))));
}

#[test]
fn damaged_frames_are_refused_not_misread() {
    for req in requests() {
        let frame = encode_request(1, &req);
        for cut in 0..frame.len() {
            assert!(decode_request(frame.slice(..cut)).is_err(), "{req:?} cut at {cut}");
        }
        let mut longer = BytesMut::from(&frame[..]);
        longer.put_u8(0);
        assert!(decode_request(longer.freeze()).is_err(), "trailing bytes");
    }
    for (key, resp) in responses() {
        let frame = encode_response(1, &resp);
        for cut in 0..frame.len() {
            assert!(decode_response(frame.slice(..cut), key).is_err(), "{resp:?} cut at {cut}");
        }
    }
    // A count the frame cannot hold is refused before allocating.
    let mut w = codec::Writer::new();
    w.varint(i64::MAX / 2);
    let mut r = codec::Reader::new(w.finish());
    assert!(r.array(1, codec::Reader::u8).is_err());
}

#[test]
fn unknown_tags_are_skipped() {
    let mut w = codec::Writer::new();
    w.u32(1);
    w.u16(0);
    w.tags(&[(42, Bytes::from_static(b"from the future"))]);
    MetadataResponse::default().put(&mut w);
    assert_eq!(
        decode_response(w.finish(), ApiKey::METADATA).unwrap(),
        (1, Response::Metadata(MetadataResponse::default()))
    );
}

#[test]
fn error_codes_have_names_and_retry_classes() {
    assert_eq!(ErrorCode::NOT_LEADER.name(), "NOT_LEADER");
    assert_eq!(ErrorCode::UNSUPPORTED_VERSION.name(), "UNSUPPORTED_VERSION");
    assert_eq!(ErrorCode::COORDINATOR_NOT_AVAILABLE.name(), "COORDINATOR_NOT_AVAILABLE");
    assert!(ErrorCode::COORDINATOR_NOT_AVAILABLE.retriable() && ErrorCode::CONCURRENT_TRANSACTIONS.retriable());
    assert_eq!(ErrorCode::COORDINATOR_FENCED.name(), "COORDINATOR_FENCED");
    assert_eq!(ErrorCode::ACK_TIMED_OUT.name(), "ACK_TIMED_OUT");
    assert_eq!(ErrorCode(999).name(), "UNKNOWN");
    assert!(ErrorCode::NOT_LEADER.retriable() && ErrorCode::REQUEST_TIMED_OUT.retriable());
    assert!(!ErrorCode::CORRUPT_BATCH.retriable() && !ErrorCode::UNKNOWN_RESOURCE.retriable());
}

#[test]
fn pushes_round_trip_and_are_told_from_responses() {
    let push = DeliverPush {
        subscription_id: 3,
        error: ErrorCode::NONE,
        batch: Bytes::from_static(b"a batch as stored"),
        deliveries: vec![
            DeliveredOffset { offset: 40, delivery_count: 1 },
            DeliveredOffset { offset: 42, delivery_count: 3 },
        ],
        leader_hint: None,
    };
    let frame = encode_push(&push);
    assert!(is_push(&frame));
    assert_eq!(decode_push(frame.clone()).unwrap(), push);
    for cut in 0..frame.len() {
        assert!(decode_push(frame.slice(..cut)).is_err(), "cut at {cut}");
    }
    let ended = DeliverPush {
        subscription_id: 3,
        error: ErrorCode::NOT_LEADER,
        batch: Bytes::new(),
        deliveries: vec![],
        leader_hint: Some(LeaderHint { leader: 1, term: 7 }),
    };
    assert_eq!(decode_push(encode_push(&ended)).unwrap(), ended);
    let resp = encode_response(5, &Response::Outcome(OutcomeResponse { error: ErrorCode::NONE, leader_hint: None }));
    assert!(!is_push(&resp), "a response is not a push");
}

/// Array counts are checked against the smallest encoding of an element:
/// a response of nothing but minimal bindings must still decode.
#[test]
fn the_smallest_bindings_decode() {
    let minimal =
        |queue_id| BindingMetadata { queue_id, binding_key: String::new(), header_match: vec![], match_all: true };
    let resp = Response::Metadata(MetadataResponse {
        brokers: vec![],
        resources: vec![ResourceMetadata {
            error: ErrorCode::NONE,
            name: String::new(),
            tenant: String::new(),
            resource_id: 1,
            kind: kind::EXCHANGE,
            partitions: vec![],
            exchange: Some(ExchangeMetadata {
                exchange_type: exchange_type::FANOUT,
                bindings: vec![minimal(1), minimal(2)],
            }),
        }],
    });
    let frame = encode_response(1, &resp);
    assert_eq!(decode_response(frame, ApiKey::METADATA).unwrap().1, resp);
}

/// The smallest described resources (no settings) and settings (empty
/// strings) must decode too: responses of nothing else.
#[test]
fn the_smallest_described_configs_decode() {
    let none = |resource_id| ResourceConfigs { resource_id, error: ErrorCode::NONE, configs: vec![] };
    let empty = ConfigEntry { key: String::new(), value: String::new(), source: config_source::DEFAULT };
    let only = |resources| {
        Response::DescribeConfigs(DescribeConfigsResponse { error: ErrorCode::NONE, leader_hint: None, resources })
    };
    let entries = ResourceConfigs { resource_id: 3, error: ErrorCode::NONE, configs: vec![empty; 4] };
    for resp in [only((1..=4).map(none).collect()), only(vec![entries])] {
        let frame = encode_response(1, &resp);
        assert_eq!(decode_response(frame, ApiKey::DESCRIBE_CONFIGS).unwrap().1, resp);
    }
}

fn kind_name(kind: GroupKind) -> String {
    kind.name().into()
}

fn metrics_round_trip(resp: DescribeMetricsResponse) {
    let resp = Response::DescribeMetrics(Box::new(resp));
    let frame = encode_response(3, &resp);
    assert_eq!(decode_response(frame.clone(), ApiKey::DESCRIBE_METRICS).unwrap().1, resp);
    for cut in 0..frame.len() {
        assert!(decode_response(frame.slice(..cut), ApiKey::DESCRIBE_METRICS).is_err(), "cut at {cut}");
    }
}

#[test]
fn metrics_round_trip_in_full() {
    let req = Request::DescribeMetrics(DescribeMetricsRequest);
    assert_eq!(decode_request(encode_request(9, &req)).unwrap().1, req);
    metrics_round_trip(samples::metrics());
    metrics_round_trip(DescribeMetricsResponse { removed_through: Some(1 << 40), ..samples::metrics() });
    metrics_round_trip(DescribeMetricsResponse { removed_through: Some(0), ..DescribeMetricsResponse::default() });
    let responsive = vec![
        GroupResponsive { group: 1, term: 3, nodes: vec![1, 2, 3] },
        GroupResponsive { group: 1 << 33, term: 1 << 40, nodes: Vec::new() },
    ];
    metrics_round_trip(DescribeMetricsResponse { responsive: responsive.clone(), ..samples::metrics() });
    metrics_round_trip(DescribeMetricsResponse {
        removed_through: Some(7),
        responsive,
        ..DescribeMetricsResponse::default()
    });
    let share = ShareMetrics {
        tenant: "shop".into(),
        group_id: "workers".into(),
        resource_id: 7,
        partition: 3,
        in_flight: 40,
        archived: 1 << 33,
        dead_letters: 5,
        dead_letters_failed: 2,
    };
    metrics_round_trip(DescribeMetricsResponse {
        shares: vec![share.clone(), ShareMetrics { partition: 4, ..share.clone() }],
        shares_left_out: 3,
        ..samples::metrics()
    });
    metrics_round_trip(DescribeMetricsResponse { shares_left_out: 1, ..DescribeMetricsResponse::default() });
    let of = |kind| GroupMetrics { group_id: kind_name(kind), kind, ..GroupMetrics::default() };
    metrics_round_trip(DescribeMetricsResponse {
        groups: vec![of(GroupKind::Native), of(GroupKind::Share), of(GroupKind::Consumer)],
        ..samples::metrics()
    });
    let len = |shares| {
        encode_response(
            3,
            &Response::DescribeMetrics(Box::new(DescribeMetricsResponse { shares, ..samples::metrics() })),
        )
        .len()
    };
    let more = len(vec![share.clone(); 3]) - len(vec![share.clone(); 2]);
    assert_eq!(more, ShareMetrics::encoded_len(&share.tenant, &share.group_id));
    // Tags of ADR 0122 only for what has something to say: a partition
    // without an oldest record or open transactions, a consumer holding no
    // bytes and a node that cannot tell its disk add nothing.
    let quiet = DescribeMetricsResponse {
        partitions: vec![PartitionMetrics::default()],
        queues: vec![QueueMetrics {
            consumers: vec![ConsumerMetrics {
                subscription_id: 1,
                peer: String::new(),
                in_flight: 0,
                credit: 0,
                state: ConsumerState::Shared,
                in_flight_bytes: 0,
            }],
            ..QueueMetrics::default()
        }],
        ..DescribeMetricsResponse::default()
    };
    let frame = encode_response(3, &Response::DescribeMetrics(Box::new(quiet)));
    assert_eq!(frame.last(), Some(&0), "no tags");
}

/// Each array of a metrics answer filled with its smallest elements, one
/// array at a time: every element minimum is checked against a frame of
/// nothing else.
#[test]
fn the_smallest_metrics_decode() {
    let partition = PartitionMetrics::default();
    let queue = QueueMetrics::default();
    let group = GroupMetrics::default();
    let base = DescribeMetricsResponse::default();
    let cases = [
        DescribeMetricsResponse { commit_latency: vec![0; 32], ..base.clone() },
        DescribeMetricsResponse { partitions: vec![partition.clone(); 32], ..base.clone() },
        DescribeMetricsResponse {
            partitions: vec![PartitionMetrics {
                replicas: vec![ReplicaProgress { node_id: 0, log_end: 0 }; 32],
                ..partition
            }],
            ..base.clone()
        },
        DescribeMetricsResponse { queues: vec![queue.clone(); 32], ..base.clone() },
        DescribeMetricsResponse {
            queues: vec![QueueMetrics {
                consumers: vec![
                    ConsumerMetrics {
                        subscription_id: 0,
                        peer: String::new(),
                        in_flight: 0,
                        credit: 0,
                        state: ConsumerState::Shared,
                        in_flight_bytes: 0,
                    };
                    32
                ],
                ..queue.clone()
            }],
            ..base.clone()
        },
        // Tag 3 (ADR 0120): its queues, levels and states.
        DescribeMetricsResponse {
            queues: (0..32).map(|i| QueueMetrics { resource_id: i, ready_level_unread: 1, ..queue.clone() }).collect(),
            ..base.clone()
        },
        DescribeMetricsResponse {
            queues: vec![QueueMetrics { ready_by_level: vec![0; 32], ..queue.clone() }],
            ..base.clone()
        },
        DescribeMetricsResponse {
            queues: vec![QueueMetrics {
                consumers: (0..32)
                    .map(|i| ConsumerMetrics {
                        subscription_id: i,
                        peer: String::new(),
                        in_flight: 0,
                        credit: 0,
                        state: ConsumerState::Standby,
                        in_flight_bytes: 0,
                    })
                    .collect(),
                ..queue.clone()
            }],
            ..base.clone()
        },
        // Tags 4 and 5 (ADR 0122): partitions and consumers by their ids.
        DescribeMetricsResponse {
            partitions: (0..32)
                .map(|i| PartitionMetrics { group: i, open_transactions: 1, ..partition.clone() })
                .collect(),
            ..base.clone()
        },
        DescribeMetricsResponse {
            partitions: vec![PartitionMetrics { oldest_timestamp_ms: Some(0), ..partition.clone() }],
            ..base.clone()
        },
        DescribeMetricsResponse {
            queues: (0..32)
                .map(|i| QueueMetrics {
                    resource_id: i,
                    consumers: vec![ConsumerMetrics {
                        subscription_id: 0,
                        peer: String::new(),
                        in_flight: 0,
                        credit: 0,
                        state: ConsumerState::Shared,
                        in_flight_bytes: 1,
                    }],
                    ..queue.clone()
                })
                .collect(),
            ..base.clone()
        },
        DescribeMetricsResponse { disk: Some(DiskMetrics::default()), ..base.clone() },
        DescribeMetricsResponse { shares: vec![ShareMetrics::default(); 32], ..base.clone() },
        DescribeMetricsResponse { groups: vec![group.clone(); 32], ..base.clone() },
        DescribeMetricsResponse {
            groups: vec![GroupMetrics {
                members: vec![GroupMemberMetrics { member_id: String::new(), owned: vec![] }; 32],
                ..group.clone()
            }],
            ..base.clone()
        },
        DescribeMetricsResponse {
            groups: vec![GroupMetrics {
                offsets: vec![CommittedOffset { resource_id: 0, partition: 0, offset: 0 }; 32],
                ..group
            }],
            ..base
        },
    ];
    for case in cases {
        metrics_round_trip(case);
    }
}

/// The smallest users (empty names) and mechanism lists must decode too.
#[test]
fn the_smallest_users_and_mechanisms_decode() {
    let user = UserEntry { name: String::new(), mechanism: String::new(), iterations: 0, source: 0 };
    let resp = Response::DescribeUsers(DescribeUsersResponse {
        error: ErrorCode::NONE,
        leader_hint: None,
        users: vec![user; 5],
    });
    assert_eq!(decode_response(encode_response(1, &resp), ApiKey::DESCRIBE_USERS).unwrap().1, resp);
    let resp =
        Response::SaslHandshake(SaslHandshakeResponse { error: ErrorCode::NONE, mechanisms: vec![String::new(); 5] });
    assert_eq!(decode_response(encode_response(1, &resp), ApiKey::SASL_HANDSHAKE).unwrap().1, resp);
    let bad = {
        let mut w = codec::Writer::new();
        w.string("alice");
        w.u8(2);
        w.no_tags();
        w.finish()
    };
    let mut frame = BytesMut::new();
    frame.put_u16(ApiKey::ALTER_USER.0);
    frame.put_u16(0);
    frame.put_u32(1);
    frame.put_u16(0);
    frame.put_slice(&bad);
    assert!(decode_request(frame.freeze()).is_err(), "a credential flag of 2");
}

/// The smallest tenants and bindings (empty strings) must decode too.
#[test]
fn the_smallest_tenants_and_bindings_decode() {
    let t = TenantEntry { name: String::new(), source: 0, resources: 0 };
    let resp = Response::DescribeTenants(DescribeTenantsResponse {
        error: ErrorCode::NONE,
        leader_hint: None,
        tenants: vec![t; 6],
    });
    assert_eq!(decode_response(encode_response(1, &resp), ApiKey::DESCRIBE_TENANTS).unwrap().1, resp);
    let b = RoleBindingData {
        subject_kind: 0,
        subject: String::new(),
        role: 0,
        tenant: String::new(),
        prefix: String::new(),
    };
    let resp = Response::DescribeRoleBindings(DescribeRoleBindingsResponse {
        error: ErrorCode::NONE,
        leader_hint: None,
        bindings: vec![(b.clone(), 0); 6],
    });
    assert_eq!(decode_response(encode_response(1, &resp), ApiKey::DESCRIBE_ROLE_BINDINGS).unwrap().1, resp);
    let resp = Response::WhoAmI(WhoAmIResponse {
        kind: 0,
        name: String::new(),
        groups: vec![String::new(); 4],
        bindings: vec![b.clone(); 6],
    });
    assert_eq!(decode_response(encode_response(1, &resp), ApiKey::WHO_AM_I).unwrap().1, resp);
    let req = Request::AlterRoleBindings(AlterRoleBindingsRequest { add: vec![b.clone(); 5], remove: vec![b; 5] });
    assert_eq!(decode_request(encode_request(1, &req)).unwrap().1, req);
}

/// Many of the smallest resources (empty names, no partitions) decode.
#[test]
fn the_smallest_resources_decode() {
    let r = ResourceMetadata {
        error: ErrorCode::UNKNOWN_RESOURCE,
        name: String::new(),
        tenant: String::new(),
        resource_id: 0,
        kind: kind::STREAM,
        partitions: vec![],
        exchange: None,
    };
    let resp = Response::Metadata(MetadataResponse { brokers: vec![], resources: vec![r; 7] });
    assert_eq!(decode_response(encode_response(1, &resp), ApiKey::METADATA).unwrap().1, resp);
}

#[test]
fn token_messages_round_trip() {
    let create = Request::CreateToken(CreateTokenRequest {
        name: "ci".into(),
        owner: "alice".into(),
        lifetime: 2,
        secret_hash: Bytes::from(vec![0xab; 32]),
        kafka: None,
    });
    let cred = |n: u8| ScramCredentialData {
        iterations: 4096,
        salt: Bytes::from(vec![n; 16]),
        stored_key: Bytes::from(vec![n + 1; 32]),
        server_key: Bytes::from(vec![n + 2; 32]),
    };
    let kafka = Request::CreateToken(CreateTokenRequest {
        name: "kafka".into(),
        owner: "alice".into(),
        lifetime: 1,
        secret_hash: Bytes::from(vec![0xcd; 32]),
        kafka: Some(Box::new(KafkaTokenData { id: (1 << 63) | 7, sha256: cred(1), sha512: cred(9) })),
    });
    // Without the tag a request is written as before it existed.
    let Request::CreateToken(plain) = &create else { unreachable!() };
    let mut w = crate::codec::Writer::new();
    plain.put(&mut w);
    assert_eq!(w.finish().last(), Some(&0), "no tagged fields");
    let list_all = Request::DescribeTokens(DescribeTokensRequest { owner: None });
    let list_one = Request::DescribeTokens(DescribeTokensRequest { owner: Some("alice".into()) });
    let revoke = Request::RevokeToken(RevokeTokenRequest { id: u64::MAX - 1 });
    for (i, req) in [create, kafka, list_all, list_one, revoke].into_iter().enumerate() {
        let key = req.api_key();
        assert!([ApiKey::CREATE_TOKEN, ApiKey::DESCRIBE_TOKENS, ApiKey::REVOKE_TOKEN].contains(&key));
        let (header, back) = decode_request(encode_request(i as u32, &req)).unwrap();
        assert_eq!((back, header.api_key), (req, key));
    }
    assert_eq!((ApiKey::CREATE_TOKEN.0, ApiKey::DESCRIBE_TOKENS.0, ApiKey::REVOKE_TOKEN.0), (66, 67, 68));
    for key in [ApiKey::CREATE_TOKEN, ApiKey::DESCRIBE_TOKENS, ApiKey::REVOKE_TOKEN] {
        assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == key), "{key:?} is advertised");
    }

    let responses = [
        (
            ApiKey::CREATE_TOKEN,
            Response::CreateToken(CreateTokenResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                id: 41,
                expires_at_ms: 1_800_000_000_000,
            }),
        ),
        (
            ApiKey::CREATE_TOKEN,
            Response::CreateToken(CreateTokenResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: Some("ask the leader".into()),
                leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                id: 0,
                expires_at_ms: 0,
            }),
        ),
        (
            ApiKey::DESCRIBE_TOKENS,
            Response::DescribeTokens(DescribeTokensResponse {
                error: ErrorCode::NONE,
                leader_hint: Some(LeaderHint { leader: 1, term: 3 }),
                tokens: vec![
                    TokenEntry {
                        id: 41,
                        name: "ci".into(),
                        owner: "alice".into(),
                        created_at_ms: 1_790_000_000_000,
                        expires_at_ms: 1_800_000_000_000,
                        created_by: "admin".into(),
                    },
                    TokenEntry {
                        id: 42,
                        name: String::new(),
                        owner: "bob".into(),
                        created_at_ms: 0,
                        expires_at_ms: u64::MAX,
                        created_by: "bob".into(),
                    },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_TOKENS,
            Response::DescribeTokens(DescribeTokensResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                tokens: vec![],
            }),
        ),
        (
            ApiKey::REVOKE_TOKEN,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
    ];
    for (i, (key, resp)) in responses.into_iter().enumerate() {
        let frame = encode_response(i as u32, &resp);
        assert_eq!(decode_response(frame, key).unwrap(), (i as u32, resp));
    }
}

#[test]
fn a_session_names_its_token() {
    let entry = |mechanism, token_id| SessionEntry {
        principal_kind: session_principal::USER,
        name: "alice".into(),
        groups: vec![],
        mechanism,
        peer: "10.0.0.7:51234".into(),
        connected_ms: 1,
        credential_ms: 2,
        expires_ms: 3,
        token_id,
    };
    let answer = |e: SessionEntry| {
        Response::DescribeSessions(DescribeSessionsResponse {
            error: ErrorCode::NONE,
            node_id: 1,
            now_ms: 5,
            sessions: vec![e],
        })
    };
    assert_eq!(session_mechanism::TOKEN, 4);
    let plain = encode_response(1, &answer(entry(session_mechanism::SCRAM_SHA_512, None)));
    let token = encode_response(1, &answer(entry(session_mechanism::TOKEN, Some(41))));
    // Only the tag differs in size: its number, its length and a u64.
    assert_eq!(token.len(), plain.len() + 1 + 4 + 8);
    for (frame, e) in
        [(plain, entry(session_mechanism::SCRAM_SHA_512, None)), (token, entry(session_mechanism::TOKEN, Some(41)))]
    {
        assert_eq!(decode_response(frame, ApiKey::DESCRIBE_SESSIONS).unwrap().1, answer(e));
    }
}

#[test]
fn frame_tags_round_trip() {
    let indexes = vec![GroupIndex { group: 1, index: 7 }, GroupIndex { group: 2, index: u64::MAX }];
    let request = Request::DescribeNodes(DescribeNodesRequest::default());
    let tags = FrameTags { read_at_least: indexes, applied: vec![] };
    let (header, back, decoded) = decode_request_tagged(encode_request_tagged(9, &tags, &request)).unwrap();
    assert_eq!((header.correlation_id, back, decoded), (9, tags, request.clone()));

    let response = Response::Outcome(OutcomeResponse { error: ErrorCode::NONE, leader_hint: None });
    let tags = FrameTags { read_at_least: vec![], applied: vec![GroupIndex { group: 1, index: 9 }] };
    let frame = encode_response_tagged(4, &tags, &response);
    assert_eq!(decode_response_tagged(frame, ApiKey::BIND).unwrap(), (4, tags, response.clone()));

    // A frame without the tags decodes to the default, and the plain functions write exactly that.
    let plain = encode_request(3, &request);
    assert_eq!(plain, encode_request_tagged(3, &FrameTags::default(), &request));
    assert_eq!(decode_request_tagged(plain).unwrap().1, FrameTags::default());
    let plain = encode_response(3, &response);
    assert_eq!(decode_response_tagged(plain, ApiKey::BIND).unwrap().1, FrameTags::default());
}

#[test]
fn a_request_carries_only_read_at_least_and_a_response_only_applied() {
    let request = Request::ApiVersions;
    let tags = FrameTags {
        read_at_least: vec![GroupIndex { group: 1, index: 1 }],
        applied: vec![GroupIndex { group: 2, index: 2 }],
    };
    let back = decode_request_tagged(encode_request_tagged(1, &tags, &request)).unwrap().1;
    assert_eq!(back, FrameTags { read_at_least: tags.read_at_least.clone(), applied: vec![] });
    let response = Response::Error(ErrorCode::UNAUTHORIZED);
    let back = decode_response_tagged(encode_response_tagged(1, &tags, &response), ApiKey::BIND).unwrap().1;
    assert_eq!(back, FrameTags { read_at_least: vec![], applied: tags.applied });
}

#[test]
fn an_unknown_header_tag_is_skipped_and_a_lying_count_refused() {
    // Frame: api key, version, correlation id, flags, then two tags: 5 (unknown) and 0 (indexes).
    let build = |count: u32| {
        let mut w = Writer::new();
        w.u16(ApiKey::API_VERSIONS.0);
        w.u16(0);
        w.u32(1);
        w.u16(0);
        let mut v = Writer::new();
        v.u32(count);
        v.u64(1);
        v.u64(2);
        w.tags(&[(0, v.finish()), (5, Bytes::from_static(b"later"))]);
        w.no_tags();
        w.finish()
    };
    let (_, tags, _) = decode_request_tagged(build(1)).unwrap();
    assert_eq!(tags.read_at_least, vec![GroupIndex { group: 1, index: 2 }]);
    assert!(decode_request_tagged(build(u32::MAX)).is_err());
}

#[test]
fn fetch_zone_and_preferred_replica_round_trip() {
    let fetch = |zone: Option<&str>| {
        Request::Fetch(FetchRequest {
            max_wait_ms: 1,
            min_bytes: 1,
            max_bytes: 1024,
            isolation: isolation::COMMITTED,
            resources: vec![],
            allow_follower: true,
            zone: zone.map(str::to_string),
        })
    };
    let with = fetch(Some("eu-1"));
    assert_eq!(decode_request(encode_request(1, &with)).unwrap().1, with);
    // Without a zone the bytes are what they were before the tag existed: one tag, allow_follower.
    let without = encode_request(1, &fetch(None));
    let mut tail = Writer::new();
    tail.tags(&[(0, Bytes::from_static(&[1]))]);
    let tail = tail.finish();
    assert_eq!(&without[without.len() - tail.len()..], &tail[..], "only the allow_follower tag");
    assert_eq!(decode_request(without).unwrap().1, fetch(None));

    let partition = |hint: Option<LeaderHint>, preferred: Option<u32>| FetchPartitionResponse {
        partition: 0,
        error: ErrorCode::NONE,
        high_watermark: 0,
        last_stable_offset: 0,
        log_start_offset: 0,
        aborted_txns: vec![],
        records: Bytes::new(),
        leader_hint: hint,
        preferred_replica: preferred,
    };
    let answer = |p| {
        Response::Fetch(FetchResponse {
            throttle_ms: 0,
            resources: vec![FetchResourceResponse { resource_id: 1, partitions: vec![p] }],
        })
    };
    for p in [
        partition(None, Some(3)),
        partition(Some(LeaderHint { leader: 2, term: 4 }), Some(3)),
        partition(Some(LeaderHint { leader: 2, term: 4 }), None),
        partition(None, None),
    ] {
        let resp = answer(p);
        assert_eq!(decode_response(encode_response(1, &resp), ApiKey::FETCH).unwrap().1, resp);
    }
    let plain = encode_response(1, &answer(partition(None, None)));
    let placed = encode_response(1, &answer(partition(None, Some(3))));
    // One tag: its number (a varint), its value's length (4 bytes) and the u32 node id.
    assert_eq!(placed.len(), plain.len() + 1 + 4 + 4);
}

#[test]
fn find_coordinator_voters_round_trip() {
    let answer = |voters: Vec<u32>| {
        Response::FindCoordinator(FindCoordinatorResponse {
            error: ErrorCode::NONE,
            node_id: 2,
            host: "n2".into(),
            port: 9000,
            error_msg: None,
            voters,
        })
    };
    let with = answer(vec![1, 3, 5]);
    assert_eq!(decode_response(encode_response(1, &with), ApiKey::FIND_COORDINATOR).unwrap().1, with);
    let empty = encode_response(1, &answer(vec![]));
    assert_eq!(empty.last(), Some(&0), "empty is an empty tag block, as before");
    assert_eq!(decode_response(empty, ApiKey::FIND_COORDINATOR).unwrap().1, answer(vec![]));
}

#[test]
fn a_malformed_header_tag_on_an_unsupported_version_is_still_unsupported() {
    let mut w = Writer::new();
    w.u16(ApiKey::API_VERSIONS.0);
    w.u16(9);
    w.u32(5);
    w.u16(0);
    w.tags(&[(0, Bytes::from_static(&[1]))]); // a count that is not even whole
    w.no_tags();
    assert!(matches!(decode_request_tagged(w.finish()), Err(DecodeError::Unsupported(h)) if h.correlation_id == 5));
}

#[test]
fn quota_messages_round_trip() {
    let set = Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: "".into(), bytes: Some(1 << 30) });
    let set_prefix =
        Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: "orders.".into(), bytes: Some(1) });
    let remove =
        Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: "orders.".into(), bytes: None });
    let all = Request::DescribeQuotas(DescribeQuotasRequest { tenant: None });
    let one = Request::DescribeQuotas(DescribeQuotasRequest { tenant: Some("shop".into()) });
    for (i, req) in [set, set_prefix, remove, all, one].into_iter().enumerate() {
        let key = req.api_key();
        assert!([ApiKey::ALTER_QUOTA, ApiKey::DESCRIBE_QUOTAS].contains(&key));
        let (header, back) = decode_request(encode_request(i as u32, &req)).unwrap();
        assert_eq!((back, header.api_key), (req, key));
    }
    assert_eq!((ApiKey::ALTER_QUOTA.0, ApiKey::DESCRIBE_QUOTAS.0), (69, 70));
    for key in [ApiKey::ALTER_QUOTA, ApiKey::DESCRIBE_QUOTAS] {
        assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == key), "{key:?} is advertised");
    }
    let responses = [
        (
            ApiKey::ALTER_QUOTA,
            Response::Admin(AdminResponse {
                error: ErrorCode::INVALID_REQUEST,
                error_msg: Some("a tenant holds at most 100 prefix limits".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::DESCRIBE_QUOTAS,
            Response::DescribeQuotas(DescribeQuotasResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                counted_at_ms: Some(1_800_000_000_000),
                quotas: vec![
                    QuotaEntry {
                        tenant: "shop".into(),
                        prefix: "".into(),
                        bytes: Some(1 << 30),
                        set_by_cluster_admin: true,
                        full: false,
                        used_bytes: Some(4096),
                    },
                    QuotaEntry {
                        tenant: "shop".into(),
                        prefix: "orders.".into(),
                        bytes: Some(1024),
                        set_by_cluster_admin: false,
                        full: true,
                        used_bytes: Some(2048),
                    },
                    QuotaEntry {
                        tenant: "lab".into(),
                        prefix: "".into(),
                        bytes: None,
                        set_by_cluster_admin: false,
                        full: false,
                        used_bytes: None,
                    },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_QUOTAS,
            Response::DescribeQuotas(DescribeQuotasResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                counted_at_ms: None,
                quotas: vec![],
            }),
        ),
    ];
    for (key, resp) in responses {
        assert_eq!(decode_response(encode_response(9, &resp), key).unwrap().1, resp);
    }
}

fn acl(name: &str) -> AclBinding {
    AclBinding {
        resource_type: 2,
        resource_name: name.into(),
        pattern: 3,
        principal: "User:alice".into(),
        host: "*".into(),
        operation: 3,
        permission: 3,
    }
}

#[test]
fn acl_messages_round_trip() {
    let any = AclFilter::default();
    assert_eq!(
        (any.resource_type, any.pattern, any.operation, any.permission),
        (acl_code::ANY, acl_code::ANY, acl_code::ANY, acl_code::ANY),
        "the default filter matches everything"
    );
    let narrow = AclFilter {
        resource_type: 2,
        resource_name: Some("orders".into()),
        pattern: acl_code::MATCH,
        principal: Some("Group:ops".into()),
        host: Some("10.0.0.1".into()),
        operation: 8,
        permission: 2,
    };
    let requests = [
        Request::CreateAcls(CreateAclsRequest { tenant: "shop".into(), acls: vec![acl("orders"), acl("*")] }),
        Request::CreateAcls(CreateAclsRequest { tenant: "shop".into(), acls: vec![] }),
        Request::DescribeAcls(DescribeAclsRequest { tenant: "shop".into(), filter: any.clone() }),
        Request::DescribeAcls(DescribeAclsRequest { tenant: "lab".into(), filter: narrow.clone() }),
        Request::DeleteAcls(DeleteAclsRequest { tenant: "shop".into(), filters: vec![any, narrow] }),
    ];
    for (i, req) in requests.into_iter().enumerate() {
        let key = req.api_key();
        assert!([ApiKey::CREATE_ACLS, ApiKey::DESCRIBE_ACLS, ApiKey::DELETE_ACLS].contains(&key));
        let (header, back) = decode_request(encode_request(i as u32, &req)).unwrap();
        assert_eq!((back, header.api_key), (req, key));
    }
    assert_eq!((ApiKey::CREATE_ACLS.0, ApiKey::DESCRIBE_ACLS.0, ApiKey::DELETE_ACLS.0), (79, 80, 81));
    for key in [ApiKey::CREATE_ACLS, ApiKey::DESCRIBE_ACLS, ApiKey::DELETE_ACLS] {
        assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == key), "{key:?} is advertised");
    }
    let responses = [
        (
            ApiKey::CREATE_ACLS,
            Response::Admin(AdminResponse {
                error: ErrorCode::UNSUPPORTED_VERSION,
                error_msg: Some("ACLs need cluster version 0.5".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::DESCRIBE_ACLS,
            Response::DescribeAcls(DescribeAclsResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                acls: vec![acl("orders"), acl("*")],
            }),
        ),
        (
            ApiKey::DESCRIBE_ACLS,
            Response::DescribeAcls(DescribeAclsResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: None,
                leader_hint: Some(LeaderHint { leader: 3, term: 4 }),
                acls: vec![],
            }),
        ),
        (
            ApiKey::DELETE_ACLS,
            Response::DeleteAcls(DeleteAclsResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                results: vec![vec![acl("a"), acl("b")], vec![], vec![acl("c")]],
            }),
        ),
        (
            ApiKey::DELETE_ACLS,
            Response::DeleteAcls(DeleteAclsResponse {
                error: ErrorCode::INVALID_REQUEST,
                error_msg: Some("no such pattern type".into()),
                leader_hint: None,
                results: vec![],
            }),
        ),
    ];
    for (key, resp) in responses {
        assert_eq!(decode_response(encode_response(9, &resp), key).unwrap().1, resp);
    }
}

#[test]
fn quota_exceeded_is_not_retriable() {
    assert!(!ErrorCode::QUOTA_EXCEEDED.retriable());
    assert_eq!(ErrorCode::QUOTA_EXCEEDED.0, 10);
}

#[test]
fn connection_limit_is_retriable() {
    assert_eq!(ErrorCode::CONNECTION_LIMIT, ErrorCode(36));
    assert!(ErrorCode::CONNECTION_LIMIT.retriable());
    assert_eq!(ErrorCode::CONNECTION_LIMIT.name(), "CONNECTION_LIMIT");
}

/// `AlterRate`'s tag 0 `directions` (ADR 0158): absent, the request is
/// written exactly as before.
#[test]
fn an_alter_of_one_direction_is_tag_0() {
    let only = |directions| {
        Request::AlterRate(AlterRateRequest {
            tenant: "shop".into(),
            subject: None,
            in_bps: Some(7),
            out_bps: None,
            directions,
        })
    };
    let before = encode_request(1, &only(None));
    assert_eq!(before.last(), Some(&0), "no tags without it");
    let tagged = encode_request(1, &only(Some(1)));
    // One tag: count 1 and tag 0 as zigzag varints, its length (u32) and its byte.
    assert_eq!(&tagged[before.len() - 1..], &[2, 0, 1, 0, 0, 0, 1]);
    for req in [only(None), only(Some(1)), only(Some(2)), only(Some(3))] {
        assert_eq!(decode_request(encode_request(1, &req)).unwrap().1, req);
    }
}

/// Rates and connection limits (ADR 0148) round-trip; their samples join
/// the conformance vectors with the SDKs that decode them.
#[test]
fn limit_requests_and_answers_round_trip() {
    let ada = || Some(SubjectRef { group: false, name: "ada".into() });
    let ops = || Some(SubjectRef { group: true, name: "ops".into() });
    for req in [
        Request::AlterRate(AlterRateRequest {
            tenant: "shop".into(),
            subject: None,
            in_bps: Some(1 << 20),
            out_bps: None,
            directions: None,
        }),
        Request::AlterRate(AlterRateRequest {
            tenant: "shop".into(),
            subject: ops(),
            in_bps: None,
            out_bps: Some(5),
            directions: None,
        }),
        Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: None, max: Some(100) }),
        Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: ada(), max: None }),
        Request::DescribeLimits(DescribeLimitsRequest { tenant: None }),
        Request::DescribeLimits(DescribeLimitsRequest { tenant: Some("shop".into()) }),
    ] {
        assert_eq!(decode_request(encode_request(3, &req)).unwrap().1, req);
    }
    let resp = Response::DescribeLimits(DescribeLimitsResponse {
        error: ErrorCode::NONE,
        leader_hint: None,
        rates: vec![
            RateEntry {
                tenant: "shop".into(),
                subject: None,
                in_bps: Some(1),
                out_bps: None,
                set_by_cluster_admin: true,
            },
            RateEntry {
                tenant: "shop".into(),
                subject: ada(),
                in_bps: None,
                out_bps: Some(2),
                set_by_cluster_admin: false,
            },
        ],
        connection_limits: vec![
            ConnectionLimitEntry { subject: None, max: 100 },
            ConnectionLimitEntry { subject: ops(), max: 5 },
        ],
    });
    assert_eq!(decode_response(encode_response(4, &resp), ApiKey::DESCRIBE_LIMITS).unwrap(), (4, resp));
    let admin = Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None });
    for key in [ApiKey::ALTER_RATE, ApiKey::ALTER_CONNECTION_LIMIT] {
        assert_eq!(decode_response(encode_response(5, &admin), key).unwrap(), (5, admin.clone()));
    }
    assert_eq!((ApiKey::ALTER_RATE.0, ApiKey::ALTER_CONNECTION_LIMIT.0, ApiKey::DESCRIBE_LIMITS.0), (71, 72, 73));
}

#[test]
fn append_audit_round_trips() {
    let req = Request::AppendAudit(AppendAuditRequest {
        events: vec![Bytes::from_static(b"\x01event"), Bytes::from_static(b"\x01another")],
    });
    assert_eq!(req.api_key(), ApiKey::APPEND_AUDIT);
    assert_eq!(ApiKey::APPEND_AUDIT.0, 75);
    let (header, back) = decode_request(encode_request(7, &req)).unwrap();
    assert_eq!((back, header.api_key), (req, ApiKey::APPEND_AUDIT));
    assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == ApiKey::APPEND_AUDIT), "advertised");
    let answer = Response::Admin(AdminResponse { error: ErrorCode::NOT_LEADER, error_msg: None, leader_hint: None });
    let bytes = encode_response(7, &answer);
    assert_eq!(decode_response(bytes, ApiKey::APPEND_AUDIT).unwrap().1, answer);
}

#[test]
fn forward_round_trips_and_is_not_advertised() {
    let inner = encode_request(4, &Request::CreatePartitions(CreatePartitionsRequest { resource_id: 7, count: 3 }));
    let req = Request::Forward(ForwardRequest {
        principal: "ada".into(),
        mechanism: session_mechanism::SCRAM_SHA_512,
        idp_groups: vec!["ops".into()],
        peer: "10.0.0.7:5000".into(),
        request: inner.clone(),
        kafka_topic: None,
    });
    assert_eq!((req.api_key(), ApiKey::FORWARD.0), (ApiKey::FORWARD, 76));
    let (header, back) = decode_request(encode_request(3, &req)).unwrap();
    assert_eq!((back, header.api_key), (req.clone(), ApiKey::FORWARD));
    // With the Kafka topic the leader resolves (tag 0), opaque to the codec.
    let Request::Forward(plain) = req else { unreachable!() };
    let tagged = Request::Forward(ForwardRequest { kafka_topic: Some(Bytes::from_static(b"topic")), ..plain });
    assert_eq!(decode_request(encode_request(3, &tagged)).unwrap().1, tagged);
    // Internal: nodes decode it, clients are never told of it.
    assert!(!ApiKey::SUPPORTED.iter().any(|r| r.api_key == ApiKey::FORWARD), "not advertised");
    assert!(ApiKey::INTERNAL.iter().any(|r| r.api_key == ApiKey::FORWARD));
    let answer = Response::Forward(ForwardResponse { response: inner });
    let bytes = encode_response(3, &answer);
    assert_eq!(decode_response(bytes, ApiKey::FORWARD).unwrap().1, answer);
}

#[test]
fn describe_audit_round_trips() {
    let req = Request::DescribeAudit(DescribeAuditRequest {
        from: Some(10),
        limit: 500,
        tenant: Some("shop".into()),
        principal: None,
        kind: Some("change".into()),
        since_ms: Some(1),
        until_ms: None,
    });
    assert_eq!((req.api_key(), ApiKey::DESCRIBE_AUDIT.0), (ApiKey::DESCRIBE_AUDIT, 74));
    let (header, back) = decode_request(encode_request(3, &req)).unwrap();
    assert_eq!((back, header.api_key), (req, ApiKey::DESCRIBE_AUDIT));
    assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == ApiKey::DESCRIBE_AUDIT), "advertised");
    let answer = Response::DescribeAudit(DescribeAuditResponse {
        error: ErrorCode::NONE,
        leader_hint: None,
        records: vec![AuditRecord {
            offset: 7,
            time_ms: 1_000,
            node: 2,
            kind: "change".into(),
            principal: "user:alice".into(),
            mechanism: Some("scram".into()),
            group: None,
            tenant: "shop".into(),
            action: "create_queue".into(),
            resource: "jobs".into(),
            before: String::new(),
            after: "{}".into(),
            outcome: None,
            peer: String::new(),
            count: 1,
            meta_index: Some(42),
            prev_hash: Bytes::from(vec![1; 32]),
            hash: Bytes::from(vec![2; 32]),
        }],
        next: 8,
    });
    assert_eq!(decode_response(encode_response(3, &answer), ApiKey::DESCRIBE_AUDIT).unwrap().1, answer);
}

#[test]
fn group_admin_round_trips() {
    let delete = Request::DeleteGroups(DeleteGroupsRequest {
        group_ids: vec!["pipe".into(), "old".into()],
        tenant: "shop".into(),
    });
    assert_eq!((delete.api_key(), ApiKey::DELETE_GROUPS.0), (ApiKey::DELETE_GROUPS, 77));
    let (header, back) = decode_request(encode_request(3, &delete)).unwrap();
    assert_eq!((back, header.api_key), (delete, ApiKey::DELETE_GROUPS));
    // The default tenant is no tag, as for every request naming a group.
    let plain = Request::DeleteGroups(DeleteGroupsRequest { group_ids: vec![], tenant: DEFAULT_TENANT.into() });
    assert_eq!(encode_request(1, &plain).last(), Some(&0));
    assert_eq!(decode_request(encode_request(1, &plain)).unwrap().1, plain);
    let offsets = Request::DeleteOffsets(DeleteOffsetsRequest {
        group_id: "pipe".into(),
        tenant: DEFAULT_TENANT.into(),
        resources: vec![TxnResource { resource_id: 7, partitions: vec![0, 2] }],
    });
    assert_eq!((offsets.api_key(), ApiKey::DELETE_OFFSETS.0), (ApiKey::DELETE_OFFSETS, 78));
    assert_eq!(decode_request(encode_request(4, &offsets)).unwrap().1, offsets);
    for key in [ApiKey::DELETE_GROUPS, ApiKey::DELETE_OFFSETS] {
        assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == key), "{key:?} is advertised");
    }
    let answer = Response::DeleteGroups(DeleteGroupsResponse {
        results: vec![
            DeleteGroupResult { group_id: "pipe".into(), error: ErrorCode::NONE },
            DeleteGroupResult { group_id: "old".into(), error: ErrorCode::GROUP_NOT_EMPTY },
        ],
    });
    assert_eq!(decode_response(encode_response(3, &answer), ApiKey::DELETE_GROUPS).unwrap().1, answer);
    let answer = Response::DeleteOffsets(DeleteOffsetsResponse {
        error: ErrorCode::NONE,
        resources: vec![TxnResourceResult {
            resource_id: 7,
            partitions: vec![TxnPartitionResult { partition: 0, error: ErrorCode::GROUP_SUBSCRIBED_TO_TOPIC }],
        }],
    });
    assert_eq!(decode_response(encode_response(4, &answer), ApiKey::DELETE_OFFSETS).unwrap().1, answer);
    for (code, name) in [(40, "GROUP_NOT_EMPTY"), (41, "GROUP_NOT_FOUND"), (42, "GROUP_SUBSCRIBED_TO_TOPIC")] {
        assert_eq!(ErrorCode(code).name(), name);
        assert!(!ErrorCode(code).retriable(), "{name} is not retried");
    }
}

#[test]
fn delete_records_round_trips_at_key_82() {
    assert_eq!(ApiKey::DELETE_RECORDS.0, 82);
    assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == ApiKey::DELETE_RECORDS), "advertised");
    let req = Request::DeleteRecords(DeleteRecordsRequest {
        resources: vec![
            DeleteRecordsResource {
                resource_id: 1 << 40,
                partitions: vec![
                    DeleteRecordsPartition { partition: 0, offset: 0 },
                    DeleteRecordsPartition { partition: 9, offset: delete_records::HIGH_WATERMARK },
                ],
            },
            DeleteRecordsResource { resource_id: 3, partitions: vec![] },
        ],
        timeout_ms: 1,
    });
    let (header, back) = decode_request(encode_request(4, &req)).unwrap();
    assert_eq!((header.api_key, back), (ApiKey::DELETE_RECORDS, req));
    let resp = Response::DeleteRecords(DeleteRecordsResponse {
        resources: vec![DeleteRecordsResourceResponse {
            resource_id: 1 << 40,
            partitions: vec![
                DeleteRecordsPartitionResponse {
                    partition: 0,
                    error: ErrorCode::NONE,
                    low_watermark: u64::MAX,
                    leader_hint: None,
                },
                DeleteRecordsPartitionResponse {
                    partition: 9,
                    error: ErrorCode::NOT_LEADER,
                    low_watermark: 0,
                    leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                },
            ],
        }],
    });
    assert_eq!(decode_response(encode_response(4, &resp), ApiKey::DELETE_RECORDS).unwrap().1, resp);
}

#[test]
fn group_configs_round_trip_at_keys_83_and_84() {
    assert_eq!((ApiKey::ALTER_GROUP_CONFIGS.0, ApiKey::DESCRIBE_GROUP_CONFIGS.0), (83, 84));
    for key in [ApiKey::ALTER_GROUP_CONFIGS, ApiKey::DESCRIBE_GROUP_CONFIGS] {
        assert!(ApiKey::SUPPORTED.iter().any(|r| r.api_key == key), "{key:?} is advertised");
    }
    let alter = Request::AlterGroupConfigs(AlterGroupConfigsRequest {
        group: "pipe".into(),
        tenant: "shop".into(),
        set: vec![("share.delivery.count.limit".into(), "7".into())],
        delete: vec!["share.record.lock.duration.ms".into()],
        validate_only: true,
    });
    assert_eq!(alter.api_key(), ApiKey::ALTER_GROUP_CONFIGS);
    let (header, back) = decode_request(encode_request(3, &alter)).unwrap();
    assert_eq!((back, header.api_key), (alter, ApiKey::ALTER_GROUP_CONFIGS));
    // The default tenant is no tag, as for every request naming a group.
    let plain = Request::AlterGroupConfigs(AlterGroupConfigsRequest {
        group: "pipe".into(),
        tenant: DEFAULT_TENANT.into(),
        set: vec![],
        delete: vec![],
        validate_only: false,
    });
    assert_eq!(encode_request(1, &plain).last(), Some(&0));
    assert_eq!(decode_request(encode_request(1, &plain)).unwrap().1, plain);
    let answer = Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None });
    assert_eq!(decode_response(encode_response(3, &answer), ApiKey::ALTER_GROUP_CONFIGS).unwrap().1, answer);

    let describe = Request::DescribeGroupConfigs(DescribeGroupConfigsRequest {
        groups: vec!["pipe".into(), "".into()],
        tenant: "shop".into(),
    });
    assert_eq!(describe.api_key(), ApiKey::DESCRIBE_GROUP_CONFIGS);
    assert_eq!(decode_request(encode_request(4, &describe)).unwrap().1, describe);
    let answer = Response::DescribeGroupConfigs(DescribeGroupConfigsResponse {
        error: ErrorCode::NONE,
        error_msg: None,
        leader_hint: Some(LeaderHint { leader: 2, term: 9 }),
        groups: vec![
            GroupConfigsResult {
                group: "pipe".into(),
                error: ErrorCode::NONE,
                configs: vec![
                    GroupConfigEntry {
                        key: "share.delivery.count.limit".into(),
                        value: Some("7".into()),
                        source: group_config_source::GROUP,
                    },
                    GroupConfigEntry {
                        key: "share.record.lock.duration.ms".into(),
                        value: Some("15000".into()),
                        source: group_config_source::CLUSTER,
                    },
                    GroupConfigEntry {
                        key: "streams.assignor.name".into(),
                        value: None,
                        source: group_config_source::KAFKA,
                    },
                ],
            },
            GroupConfigsResult { group: "".into(), error: ErrorCode::INVALID_REQUEST, configs: vec![] },
        ],
    });
    assert_eq!(decode_response(encode_response(4, &answer), ApiKey::DESCRIBE_GROUP_CONFIGS).unwrap().1, answer);
}

#[test]
fn share_state_requests_round_trip_at_keys_85_and_86() {
    assert_eq!((ApiKey::READ_SHARE_STATE.0, ApiKey::WRITE_SHARE_STATE.0), (85, 86));
    let batches = vec![
        ShareStateBatch { first: 0, last: 9, delivery_count: 1, state: share_batch_state::ACKNOWLEDGED },
        ShareStateBatch { first: 10, last: 10, delivery_count: 3, state: share_batch_state::AVAILABLE },
    ];
    for req in [
        Request::ReadShareState(ReadShareStateRequest {
            group: "pipe".into(),
            tenant: "shop".into(),
            resource: 7,
            partition: 2,
            leader_epoch: 4,
        }),
        Request::WriteShareState(WriteShareStateRequest {
            group: "pipe".into(),
            tenant: DEFAULT_TENANT.into(),
            resource: 7,
            partition: 2,
            leader_epoch: 3,
            state_epoch: 1,
            write: 7,
            start_offset: -1,
            batches: batches.clone(),
        }),
    ] {
        let bytes = encode_request(9, &req);
        assert_eq!(decode_request(bytes.clone()).unwrap().1, req);
        for cut in 0..bytes.len() {
            assert!(decode_request(bytes.slice(..cut)).is_err(), "cut at {cut}");
        }
    }
    let answer = Response::ReadShareState(ReadShareStateResponse {
        error: ErrorCode::NONE,
        leader_hint: None,
        found: true,
        leader_epoch: 3,
        state_epoch: 1,
        write: 7,
        start_offset: 0,
        batches,
    });
    assert_eq!(decode_response(encode_response(4, &answer), ApiKey::READ_SHARE_STATE).unwrap().1, answer);
    let fenced = Response::Outcome(OutcomeResponse { error: ErrorCode::FENCED_STATE_EPOCH, leader_hint: None });
    assert_eq!(decode_response(encode_response(5, &fenced), ApiKey::WRITE_SHARE_STATE).unwrap().1, fenced);
    assert_eq!(ErrorCode(43).name(), "FENCED_STATE_EPOCH");
    assert!(!ErrorCode::FENCED_STATE_EPOCH.retriable(), "a fenced writer must reload, not retry");
}
