use bytes::{Bytes, BytesMut};

use crate::messages::produce_request::{PartitionProduceData, TopicProduceData};
use crate::messages::produce_response::{
    LeaderIdAndEpoch, NodeEndpoint, PartitionProduceResponse, TopicProduceResponse,
};
use crate::messages::{
    ApiVersionsRequest, MetadataRequest, ProduceRequest, ProduceResponse, metadata_request::MetadataRequestTopic,
};
use crate::wire::{self, Decode, Encode, WireError};

/// Writes with `put`, checks the bytes when given, reads back with `get` and checks that nothing is left.
fn round_trip<T: PartialEq + std::fmt::Debug>(
    value: T,
    put: impl Fn(&mut BytesMut, &T),
    get: impl Fn(&mut Bytes) -> Result<T, WireError>,
    expected: Option<&[u8]>,
) {
    let mut out = BytesMut::new();
    put(&mut out, &value);
    if let Some(expected) = expected {
        assert_eq!(&out[..], expected, "bytes of {value:?}");
    }
    let mut buf = out.freeze();
    assert_eq!(get(&mut buf).unwrap(), value);
    assert!(buf.is_empty(), "bytes left after {value:?}");
}

#[test]
fn primitives_round_trip() {
    round_trip(-2i8, |o, v| wire::put_i8(o, *v), wire::get_i8, Some(&[0xfe]));
    round_trip(-2i16, |o, v| wire::put_i16(o, *v), wire::get_i16, Some(&[0xff, 0xfe]));
    round_trip(0x0102_0304i32, |o, v| wire::put_i32(o, *v), wire::get_i32, Some(&[1, 2, 3, 4]));
    round_trip(i64::MIN, |o, v| wire::put_i64(o, *v), wire::get_i64, Some(&[0x80, 0, 0, 0, 0, 0, 0, 0]));
    round_trip(0xfffeu16, |o, v| wire::put_u16(o, *v), wire::get_u16, Some(&[0xff, 0xfe]));
    round_trip(1.5f64, |o, v| wire::put_f64(o, *v), wire::get_f64, Some(&[0x3f, 0xf8, 0, 0, 0, 0, 0, 0]));
    round_trip(true, |o, v| wire::put_bool(o, *v), wire::get_bool, Some(&[1]));
    round_trip(false, |o, v| wire::put_bool(o, *v), wire::get_bool, Some(&[0]));
    let uuid: [u8; 16] = std::array::from_fn(|i| i as u8);
    round_trip(uuid, wire::put_uuid, wire::get_uuid, Some(&uuid));

    // Varints are ZigZag-encoded, seven bits a byte, least significant first.
    round_trip(i32::MIN, |o, v| wire::put_varint(o, *v), wire::get_varint, Some(&[0xff, 0xff, 0xff, 0xff, 0x0f]));
    round_trip(-1i32, |o, v| wire::put_varint(o, *v), wire::get_varint, Some(&[0x01]));
    round_trip(0i32, |o, v| wire::put_varint(o, *v), wire::get_varint, Some(&[0x00]));
    round_trip(300i32, |o, v| wire::put_varint(o, *v), wire::get_varint, Some(&[0xd8, 0x04]));
    round_trip(i32::MAX, |o, v| wire::put_varint(o, *v), wire::get_varint, Some(&[0xfe, 0xff, 0xff, 0xff, 0x0f]));
    round_trip(i64::MIN, |o, v| wire::put_varlong(o, *v), wire::get_varlong, None);
    round_trip(-1i64, |o, v| wire::put_varlong(o, *v), wire::get_varlong, Some(&[0x01]));
    round_trip(i64::MAX, |o, v| wire::put_varlong(o, *v), wire::get_varlong, None);
    round_trip(300u32, |o, v| wire::put_uvarint(o, *v), wire::get_uvarint, Some(&[0xac, 0x02]));
    round_trip(u32::MAX, |o, v| wire::put_uvarint(o, *v), wire::get_uvarint, Some(&[0xff, 0xff, 0xff, 0xff, 0x0f]));

    // Strings: int16 length (-1 null) or, compact, the unsigned varint of the length plus one (0 null).
    round_trip("ab".to_string(), |o, v| wire::put_string(o, v), wire::get_string, Some(&[0, 2, b'a', b'b']));
    round_trip(None, |o, v| wire::put_nullable_string(o, v.as_deref()), wire::get_nullable_string, Some(&[0xff, 0xff]));
    round_trip(
        Some("a".to_string()),
        |o, v| wire::put_nullable_string(o, v.as_deref()),
        wire::get_nullable_string,
        Some(&[0, 1, b'a']),
    );
    round_trip(String::new(), |o, v| wire::put_compact_string(o, v), wire::get_compact_string, Some(&[0x01]));
    round_trip(
        "ab".to_string(),
        |o, v| wire::put_compact_string(o, v),
        wire::get_compact_string,
        Some(&[3, b'a', b'b']),
    );
    round_trip(
        None,
        |o, v| wire::put_compact_nullable_string(o, v.as_deref()),
        wire::get_compact_nullable_string,
        Some(&[0x00]),
    );
    round_trip(
        Some(String::new()),
        |o, v| wire::put_compact_nullable_string(o, v.as_deref()),
        wire::get_compact_nullable_string,
        Some(&[0x01]),
    );

    // Bytes: int32 length (-1 null) or compact.
    let ab = Bytes::from_static(b"ab");
    round_trip(ab.clone(), |o, v| wire::put_bytes(o, v), wire::get_bytes, Some(&[0, 0, 0, 2, b'a', b'b']));
    round_trip(None, |o, v| wire::put_nullable_bytes(o, v.as_deref()), wire::get_nullable_bytes, Some(&[0xff; 4]));
    round_trip(ab.clone(), |o, v| wire::put_compact_bytes(o, v), wire::get_compact_bytes, Some(&[3, b'a', b'b']));
    round_trip(
        None,
        |o, v| wire::put_compact_nullable_bytes(o, v.as_deref()),
        wire::get_compact_nullable_bytes,
        Some(&[0]),
    );
    // Records are nullable bytes, compact in flexible versions.
    round_trip(Some(ab.clone()), |o, v| wire::put_records(o, v.as_ref(), false), |b| wire::get_records(b, false), None);
    round_trip(Some(ab.clone()), |o, v| wire::put_records(o, v.as_ref(), true), |b| wire::get_records(b, true), None);
    round_trip(None, |o, v| wire::put_records(o, v.as_ref(), true), |b| wire::get_records(b, true), Some(&[0]));

    // Array lengths: int32 (-1 null) or compact.
    round_trip(
        Some(0),
        |o, v| wire::put_array_len(o, *v, false),
        |b| wire::get_array_len(b, false),
        Some(&[0, 0, 0, 0]),
    );
    round_trip(None, |o, v| wire::put_array_len(o, *v, false), |b| wire::get_array_len(b, false), Some(&[0xff; 4]));
    round_trip(Some(0), |o, v| wire::put_array_len(o, *v, true), |b| wire::get_array_len(b, true), Some(&[1]));
    // Read only with as many bytes left as elements.
    assert_eq!(wire::get_array_len(&mut Bytes::from_static(&[3, 0, 0]), true), Ok(Some(2)));
    assert_eq!(wire::get_array_len(&mut Bytes::from_static(&[0, 0, 0, 2, 0, 0]), false), Ok(Some(2)));
    round_trip(None, |o, v| wire::put_array_len(o, *v, true), |b| wire::get_array_len(b, true), Some(&[0]));

    // Tagged fields: their count, then each tag, its size and its bytes.
    let tags = vec![(1, Bytes::from_static(b"x")), (300, Bytes::new())];
    round_trip(tags, |o, v| wire::put_raw_tags(o, v), wire::get_raw_tags, Some(&[2, 1, 1, b'x', 0xac, 0x02, 0]));
}

#[test]
fn primitives_refuse_what_is_short_or_wrong() {
    assert_eq!(wire::get_i32(&mut Bytes::from_static(&[0, 0, 1])), Err(WireError::Truncated));
    assert_eq!(wire::get_string(&mut Bytes::from_static(&[0, 3, b'a'])), Err(WireError::Truncated));
    assert!(matches!(wire::get_string(&mut Bytes::from_static(&[0xff, 0xff])), Err(WireError::Invalid(_))));
    assert!(matches!(wire::get_compact_string(&mut Bytes::from_static(&[0])), Err(WireError::Invalid(_))));
    assert!(matches!(wire::get_string(&mut Bytes::from_static(&[0, 1, 0xff])), Err(WireError::Invalid(_))));
    // A sixth varint byte is more than 32 bits.
    assert!(matches!(
        wire::get_uvarint(&mut Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0xff, 0x01])),
        Err(WireError::Invalid(_))
    ));
    // An array cannot hold more elements than bytes remain.
    assert!(wire::get_array_len(&mut Bytes::from_static(&[0x7f, 0xff, 0xff, 0xff]), false).is_err());
}

fn encode<T: Encode>(value: &T, version: i16) -> Vec<u8> {
    let mut out = BytesMut::new();
    value.encode(&mut out, version);
    assert_eq!(out.len(), value.encoded_len(version));
    out.to_vec()
}

#[test]
fn api_versions_request_v3_matches_kafka() {
    let request = ApiVersionsRequest {
        client_software_name: "lotse".into(),
        client_software_version: "1".into(),
        ..Default::default()
    };
    let bytes = encode(&request, 3);
    assert_eq!(bytes, [0x06, b'l', b'o', b't', b's', b'e', 0x02, b'1', 0x00]);
    assert_eq!(ApiVersionsRequest::decode(&mut Bytes::from(bytes), 3).unwrap(), request);
    assert_eq!(ApiVersionsRequest::API_KEY, 18);
    assert_eq!(ApiVersionsRequest::VERSIONS, (0, 5));
    assert_eq!(ApiVersionsRequest::FLEXIBLE_FROM, 3);
    // Version 0 has none of the fields.
    assert!(encode(&request, 0).is_empty());
}

#[test]
fn metadata_request_v12_matches_kafka() {
    let request = MetadataRequest {
        topics: Some(vec![MetadataRequestTopic { topic_id: [0; 16], name: Some("t".into()), ..Default::default() }]),
        allow_auto_topic_creation: true,
        include_topic_authorized_operations: false,
        ..Default::default()
    };
    let mut expected = vec![0x02];
    expected.extend_from_slice(&[0; 16]);
    expected.extend_from_slice(&[0x02, b't', 0x00, 0x01, 0x00, 0x00]);
    let bytes = encode(&request, 12);
    assert_eq!(bytes, expected);
    assert_eq!(MetadataRequest::decode(&mut Bytes::from(bytes), 12).unwrap(), request);
}

/// A produce request of one partition with the records `01 02 03`, at the oldest version Lotse answers: written
/// field by field from Kafka's `ProduceRequest.json`, nothing flexible.
#[test]
fn produce_request_v3_matches_kafka() {
    let request = ProduceRequest {
        transactional_id: None,
        acks: -1,
        timeout_ms: 1000,
        topic_data: vec![TopicProduceData {
            name: "t".into(),
            partition_data: vec![PartitionProduceData {
                index: 0,
                records: Some(Bytes::from_static(&[1, 2, 3])),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let expected: &[u8] = &[
        0xff, 0xff, // transactional id: null string
        0xff, 0xff, // acks -1
        0x00, 0x00, 0x03, 0xe8, // timeout 1000 ms
        0x00, 0x00, 0x00, 0x01, // one topic
        0x00, 0x01, b't', // its name
        0x00, 0x00, 0x00, 0x01, // one partition
        0x00, 0x00, 0x00, 0x00, // index 0
        0x00, 0x00, 0x00, 0x03, 1, 2, 3, // records: int32 length, then the bytes
    ];
    let bytes = encode(&request, 3);
    assert_eq!(bytes, expected);
    assert_eq!(ProduceRequest::decode(&mut Bytes::from(bytes), 3).unwrap(), request);
}

/// The newest version: flexible, the topic by id, the transactional id a compact string.
#[test]
fn produce_request_v13_matches_kafka() {
    let request = ProduceRequest {
        transactional_id: Some("x".into()),
        acks: 1,
        timeout_ms: 1000,
        topic_data: vec![TopicProduceData {
            topic_id: [0x11; 16],
            partition_data: vec![PartitionProduceData {
                index: 2,
                records: Some(Bytes::from_static(&[1, 2, 3])),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut expected = vec![
        0x02, b'x', // transactional id: compact string, length + 1
        0x00, 0x01, // acks 1
        0x00, 0x00, 0x03, 0xe8, // timeout 1000 ms
        0x02, // one topic: compact array, length + 1
    ];
    expected.extend_from_slice(&[0x11; 16]); // its id; no name from version 13
    expected.extend_from_slice(&[
        0x02, // one partition
        0x00, 0x00, 0x00, 0x02, // index 2
        0x04, 1, 2, 3,    // records: compact bytes, length + 1
        0x00, // the partition's tagged fields
        0x00, // the topic's
        0x00, // the request's
    ]);
    let bytes = encode(&request, 13);
    assert_eq!(bytes, expected);
    assert_eq!(ProduceRequest::decode(&mut Bytes::from(bytes), 13).unwrap(), request);
}

/// The answer at the oldest version: no log start offset (from 5), no record errors or message (from 8).
#[test]
fn produce_response_v3_matches_kafka() {
    let response = ProduceResponse {
        responses: vec![TopicProduceResponse {
            name: "t".into(),
            partition_responses: vec![PartitionProduceResponse {
                index: 0,
                error_code: 0,
                base_offset: 5,
                log_append_time_ms: -1,
                ..Default::default()
            }],
            ..Default::default()
        }],
        throttle_time_ms: 0,
        ..Default::default()
    };
    let mut expected = vec![
        0x00, 0x00, 0x00, 0x01, // one topic
        0x00, 0x01, b't', // its name
        0x00, 0x00, 0x00, 0x01, // one partition
        0x00, 0x00, 0x00, 0x00, // index 0
        0x00, 0x00, // no error
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // base offset 5
    ];
    expected.extend_from_slice(&[0xff; 8]); // log append time -1: create time
    expected.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // throttle time 0 ms
    let bytes = encode(&response, 3);
    assert_eq!(bytes, expected);
    assert_eq!(ProduceResponse::decode(&mut Bytes::from(bytes), 3).unwrap(), response);
}

/// The newest version, refusing with NOT_LEADER_OR_FOLLOWER and naming the leader (KIP-951): the partition's
/// tag 0 `CurrentLeader`, and the answer's tag 0 `NodeEndpoints`.
#[test]
fn produce_response_v13_matches_kafka() {
    let response = ProduceResponse {
        responses: vec![TopicProduceResponse {
            topic_id: [0x22; 16],
            partition_responses: vec![PartitionProduceResponse {
                index: 0,
                error_code: 6,
                base_offset: -1,
                log_append_time_ms: -1,
                log_start_offset: -1,
                current_leader: LeaderIdAndEpoch { leader_id: 2, leader_epoch: 7, ..Default::default() },
                ..Default::default()
            }],
            ..Default::default()
        }],
        throttle_time_ms: 0,
        node_endpoints: vec![NodeEndpoint {
            node_id: 2,
            host: "n2".into(),
            port: 9092,
            rack: None,
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut expected = vec![0x02]; // one topic
    expected.extend_from_slice(&[0x22; 16]); // its id
    expected.extend_from_slice(&[0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06]); // one partition, index 0, error 6
    expected.extend_from_slice(&[0xff; 24]); // base offset, log append time and log start offset: -1
    expected.extend_from_slice(&[
        0x01, // no record errors: compact array, length + 1
        0x00, // error message: null compact string
        0x01, 0x00, 0x09, // one tagged field: tag 0, 9 bytes
        0x00, 0x00, 0x00, 0x02, // leader 2
        0x00, 0x00, 0x00, 0x07, // leader epoch 7
        0x00, // CurrentLeader's own tagged fields
        0x00, // the topic's tagged fields
        0x00, 0x00, 0x00, 0x00, // throttle time 0 ms
        0x01, 0x00, 0x0e, // one tagged field: tag 0, 14 bytes
        0x02, // one endpoint
        0x00, 0x00, 0x00, 0x02, // node 2
        0x03, b'n', b'2', // host
        0x00, 0x00, 0x23, 0x84, // port 9092
        0x00, // rack: null
        0x00, // the endpoint's tagged fields
    ]);
    let bytes = encode(&response, 13);
    assert_eq!(bytes, expected);
    assert_eq!(ProduceResponse::decode(&mut Bytes::from(bytes), 13).unwrap(), response);
}

/// The bytes kafka-python 3.0.13 writes (`FetchRequest(version=4, ...).encode()`), whose messages are generated from
/// Kafka's own definitions: read_committed, one partition from offset 5, no session fields before version 7.
const FETCH_REQUEST_V4: &str =
    "ffffffff000001f4000000010320000001000000010001740000000100000000000000000000000500100000";

/// The same writer at version 18: the topic by id, a current leader epoch, the client's rack, no replica id.
const FETCH_REQUEST_V18: &str = concat!(
    "000001f400000001032000000000000000ffffffff0211111111111111111111111111111111020000000200000007",
    "0000000000000005ffffffffffffffffffffffff00100000000001037a3100"
);

/// Its answer at version 4: one aborted transaction and the records `01 02 03`, no log start offset (from 5).
const FETCH_RESPONSE_V4: &str = concat!(
    "00000000000000010001740000000100000000000000000000000000090000000000000008000000010000000000000007",
    "000000000000000300000003010203"
);

/// At version 16, refusing with NOT_LEADER_OR_FOLLOWER and naming the leader: partition tag 1 `CurrentLeader` and
/// the answer's tag 0 `NodeEndpoints`.
const FETCH_RESPONSE_V16: &str = concat!(
    "00000000000000000000022222222222222222222222222222222202000000000006ffffffffffffffffffffffffffffffff",
    "ffffffffffffffff00ffffffff010101090000000200000007000001000e0200000002036e32000023840000"
);

fn hex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

#[test]
fn fetch_requests_match_a_kafka_client() {
    use crate::messages::FetchRequest;
    use crate::messages::fetch_request::{FetchPartition, FetchTopic};
    let partition =
        FetchPartition { partition: 0, fetch_offset: 5, partition_max_bytes: 1 << 20, ..Default::default() };
    let v4 = FetchRequest {
        replica_id: -1,
        max_wait_ms: 500,
        min_bytes: 1,
        max_bytes: 50 << 20,
        isolation_level: 1,
        topics: vec![FetchTopic { topic: "t".into(), partitions: vec![partition], ..Default::default() }],
        ..Default::default()
    };
    assert_eq!(encode(&v4, 4), hex(FETCH_REQUEST_V4));
    assert_eq!(FetchRequest::decode(&mut Bytes::from(hex(FETCH_REQUEST_V4)), 4).unwrap(), v4);

    let partition = FetchPartition {
        partition: 2,
        current_leader_epoch: 7,
        fetch_offset: 5,
        last_fetched_epoch: -1,
        log_start_offset: -1,
        partition_max_bytes: 1 << 20,
        ..Default::default()
    };
    let v18 = FetchRequest {
        max_wait_ms: 500,
        min_bytes: 1,
        max_bytes: 50 << 20,
        isolation_level: 0,
        session_id: 0,
        session_epoch: -1,
        topics: vec![FetchTopic { topic_id: [0x11; 16], partitions: vec![partition], ..Default::default() }],
        rack_id: "z1".into(),
        ..Default::default()
    };
    assert_eq!(encode(&v18, 18), hex(FETCH_REQUEST_V18));
    assert_eq!(FetchRequest::decode(&mut Bytes::from(hex(FETCH_REQUEST_V18)), 18).unwrap(), v18);
}

#[test]
fn fetch_responses_match_a_kafka_client() {
    use crate::messages::FetchResponse;
    use crate::messages::fetch_response::{self as f, AbortedTransaction, FetchableTopicResponse, PartitionData};
    let v4 = FetchResponse {
        responses: vec![FetchableTopicResponse {
            topic: "t".into(),
            partitions: vec![PartitionData {
                high_watermark: 9,
                last_stable_offset: 8,
                aborted_transactions: Some(vec![AbortedTransaction {
                    producer_id: 7,
                    first_offset: 3,
                    ..Default::default()
                }]),
                records: Some(Bytes::from_static(&[1, 2, 3])),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(encode(&v4, 4), hex(FETCH_RESPONSE_V4));
    assert_eq!(FetchResponse::decode(&mut Bytes::from(hex(FETCH_RESPONSE_V4)), 4).unwrap(), v4);

    let v16 = FetchResponse {
        responses: vec![FetchableTopicResponse {
            topic_id: [0x22; 16],
            partitions: vec![PartitionData {
                error_code: 6,
                high_watermark: -1,
                current_leader: f::LeaderIdAndEpoch { leader_id: 2, leader_epoch: 7, ..Default::default() },
                aborted_transactions: None,
                records: Some(Bytes::new()),
                ..Default::default()
            }],
            ..Default::default()
        }],
        node_endpoints: vec![f::NodeEndpoint { node_id: 2, host: "n2".into(), port: 9092, ..Default::default() }],
        ..Default::default()
    };
    assert_eq!(encode(&v16, 16), hex(FETCH_RESPONSE_V16));
    assert_eq!(FetchResponse::decode(&mut Bytes::from(hex(FETCH_RESPONSE_V16)), 16).unwrap(), v16);
}

#[test]
fn unknown_tags_survive() {
    // ApiVersionsRequest v3 with tag 7 (two bytes) in its tagged fields.
    let bytes: &[u8] = &[0x06, b'l', b'o', b't', b's', b'e', 0x02, b'1', 0x01, 0x07, 0x02, 0xab, 0xcd];
    let request = ApiVersionsRequest::decode(&mut Bytes::copy_from_slice(bytes), 3).unwrap();
    assert_eq!(request.unknown_tags, vec![(7, Bytes::from_static(&[0xab, 0xcd]))]);
    assert_eq!(encode(&request, 3), bytes);
}

#[test]
fn unknown_tags_merge_with_known_ones_in_tag_order() {
    use crate::messages::{ApiVersionsResponse, api_versions_response::SupportedFeatureKey};
    // Tags 0 (SupportedFeatures) and 1 (FinalizedFeaturesEpoch) are known; 5 and, before them, none.
    let response = ApiVersionsResponse {
        supported_features: vec![SupportedFeatureKey { name: "f".into(), ..Default::default() }],
        finalized_features_epoch: 7,
        unknown_tags: vec![(5, Bytes::from_static(b"z"))],
        ..Default::default()
    };
    let bytes = encode(&response, 3);
    let decoded = ApiVersionsResponse::decode(&mut Bytes::from(bytes.clone()), 3).unwrap();
    assert_eq!(decoded, response);
    // The tagged section is the last thing: count 3, then tag 0, then tag 1, then tag 5.
    let tail = [0x05, 0x01, b'z'];
    assert_eq!(&bytes[bytes.len() - tail.len()..], tail);
}

#[test]
fn a_version_outside_the_range_is_refused() {
    assert_eq!(
        ApiVersionsRequest::decode(&mut Bytes::new(), 6),
        Err(WireError::UnsupportedVersion { api_key: 18, version: 6 })
    );
}

#[test]
fn a_null_where_the_version_allows_none_is_refused() {
    // MetadataRequest v0 does not allow null topics (nullable from v1).
    assert!(matches!(MetadataRequest::decode(&mut Bytes::from_static(&[0xff; 4]), 0), Err(WireError::Invalid(_))));
    assert_eq!(MetadataRequest::decode(&mut Bytes::from_static(&[0xff; 4]), 1).unwrap().topics, None);
}

#[test]
fn an_ignorable_field_is_dropped_where_the_version_lacks_it() {
    // ClientSoftwareName is ignorable and starts at v3.
    let request = ApiVersionsRequest { client_software_name: "lotse".into(), ..Default::default() };
    assert!(encode(&request, 2).is_empty());
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "AllowAutoTopicCreation")]
fn a_field_that_is_not_ignorable_panics_where_the_version_lacks_it() {
    // AllowAutoTopicCreation is not ignorable and starts at v4; false is not its default.
    let request = MetadataRequest { allow_auto_topic_creation: false, ..Default::default() };
    encode(&request, 3);
}

#[test]
fn a_nullable_struct_is_marked_by_an_int8() {
    use crate::messages::{DescribeTopicPartitionsRequest, describe_topic_partitions_request::Cursor};
    // Empty compact array, ResponsePartitionLimit 2000 (its default), null cursor (-1), no tags.
    let request = DescribeTopicPartitionsRequest::default();
    let bytes = encode(&request, 0);
    assert_eq!(bytes, [0x01, 0x00, 0x00, 0x07, 0xd0, 0xff, 0x00]);
    assert_eq!(DescribeTopicPartitionsRequest::decode(&mut Bytes::from(bytes), 0).unwrap(), request);
    // A present cursor: 1, then the struct (topic "t", partition 0, no tags), then the request's tags.
    let request = DescribeTopicPartitionsRequest {
        cursor: Some(Cursor { topic_name: "t".into(), partition_index: 0, ..Default::default() }),
        ..request
    };
    let bytes = encode(&request, 0);
    assert_eq!(bytes[5..], [0x01, 0x02, b't', 0, 0, 0, 0, 0x00, 0x00]);
    assert_eq!(DescribeTopicPartitionsRequest::decode(&mut Bytes::from(bytes), 0).unwrap(), request);
}

#[test]
fn strings_are_cut_to_what_kafka_s_length_holds() {
    assert_eq!(wire::fit("short".to_string()), "short");
    let long = "x".repeat(40_000);
    assert_eq!(wire::fit(long).len(), wire::MAX_STRING);
    // Never inside a character: ä is two bytes, and the cut falls between them.
    let wide = format!("a{}", "ä".repeat(20_000));
    let cut = wire::fit(wide);
    assert!(cut.len() <= wire::MAX_STRING && cut.len() >= wire::MAX_STRING - 1, "{}", cut.len());
    assert!(cut.ends_with('ä'));
}

#[test]
fn an_array_reserves_no_more_memory_than_its_bytes() {
    // An element of 64 bytes in memory may take 2 bytes on the wire (an empty string): a count trusted for the
    // reservation would make a reader allocate 32 times what it was sent.
    assert_eq!(wire::reserve::<[u8; 64]>(1_000, 2_000), 31);
    assert_eq!(wire::reserve::<[u8; 64]>(10, 2_000), 10, "a count within the bytes is reserved whole");
    assert_eq!(wire::reserve::<u8>(1_000, 1_000), 1_000);
    assert_eq!(wire::reserve::<()>(1_000, 0), 1_000, "elements of no size cost nothing");
}
