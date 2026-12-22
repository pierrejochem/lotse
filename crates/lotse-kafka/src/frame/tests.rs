use bytes::{BufMut, Bytes, BytesMut};

use super::*;
use crate::messages::{
    ApiVersionsResponse, DescribeClusterRequest, FetchRequest, MetadataRequest, MetadataResponse, ProduceRequest,
    SaslAuthenticateRequest, SaslHandshakeRequest, metadata_request::MetadataRequestTopic,
};
use crate::wire::{Decode, Encode};

/// A request frame as a client writes it: the fixed header, the client id, tags when `tagged`, then the body.
fn frame(api_key: i16, version: i16, correlation_id: i32, client_id: Option<&str>, tagged: bool, body: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_i16(api_key);
    out.put_i16(version);
    out.put_i32(correlation_id);
    match client_id {
        Some(id) => {
            out.put_i16(id.len() as i16);
            out.put_slice(id.as_bytes());
        }
        None => out.put_i16(-1),
    }
    if tagged {
        out.put_u8(0);
    }
    out.put_slice(body);
    out.freeze()
}

fn body_of(request: &impl Encode, version: i16) -> BytesMut {
    let mut out = BytesMut::new();
    request.encode(&mut out, version);
    out
}

type Body = fn(i16) -> BytesMut;

fn metadata_request() -> MetadataRequest {
    MetadataRequest {
        topics: Some(vec![MetadataRequestTopic { name: Some("orders".into()), ..Default::default() }]),
        ..Default::default()
    }
}

#[test]
fn request_header_v2_for_flexible_versions() {
    let request = metadata_request();
    let v12 = frame(3, 12, 7, Some("client"), true, &body_of(&request, 12));
    let Decoded::Request(header, decoded) = decode_request(v12).unwrap() else { panic!("a request") };
    let KafkaRequest::Metadata(got) = *decoded else {
        panic!("not a metadata request");
    };
    assert_eq!(
        header,
        RequestHeader { api_key: 3, api_version: 12, correlation_id: 7, client_id: Some("client".into()) }
    );
    assert_eq!(got, request);

    let v8 = frame(3, 8, -2, None, false, &body_of(&request, 8));
    let Decoded::Request(header, decoded) = decode_request(v8).unwrap() else { panic!("a request") };
    let KafkaRequest::Metadata(_) = *decoded else {
        panic!("not a metadata request");
    };
    assert_eq!((header.api_version, header.correlation_id, header.client_id), (8, -2, None));
}

#[test]
fn every_present_api_decodes_at_its_lowest_and_highest_version() {
    let cases: [(i16, (i16, i16), Body); 29] = [
        (0, (3, 13), |v| body_of(&ProduceRequest::default(), v)),
        (1, (4, 18), |v| body_of(&FetchRequest::default(), v)),
        (2, (1, 11), |v| body_of(&crate::messages::ListOffsetsRequest::default(), v)),
        (23, (2, 4), |v| body_of(&crate::messages::OffsetForLeaderEpochRequest::default(), v)),
        (22, (0, 5), |v| body_of(&crate::messages::InitProducerIdRequest::default(), v)),
        (24, (0, 5), |v| body_of(&crate::messages::AddPartitionsToTxnRequest::default(), v)),
        (26, (0, 5), |v| body_of(&crate::messages::EndTxnRequest::default(), v)),
        (25, (0, 4), |v| body_of(&crate::messages::AddOffsetsToTxnRequest::default(), v)),
        (28, (0, 6), |v| body_of(&crate::messages::TxnOffsetCommitRequest::default(), v)),
        (18, (0, 5), |v| body_of(&crate::messages::ApiVersionsRequest::default(), v)),
        (17, (1, 1), |v| body_of(&SaslHandshakeRequest::default(), v)),
        (36, (0, 2), |v| body_of(&SaslAuthenticateRequest::default(), v)),
        (3, (0, 13), |v| body_of(&metadata_request(), v)),
        (60, (0, 2), |v| body_of(&DescribeClusterRequest::default(), v)),
        (19, (2, 7), |v| body_of(&crate::messages::CreateTopicsRequest::default(), v)),
        (20, (1, 6), |v| body_of(&crate::messages::DeleteTopicsRequest::default(), v)),
        (37, (0, 3), |v| body_of(&crate::messages::CreatePartitionsRequest::default(), v)),
        (32, (1, 4), |v| body_of(&crate::messages::DescribeConfigsRequest::default(), v)),
        (33, (0, 2), |v| body_of(&crate::messages::AlterConfigsRequest::default(), v)),
        (44, (0, 1), |v| body_of(&crate::messages::IncrementalAlterConfigsRequest::default(), v)),
        (29, (1, 3), |v| body_of(&crate::messages::DescribeAclsRequest::default(), v)),
        (30, (1, 3), |v| body_of(&crate::messages::CreateAclsRequest::default(), v)),
        (31, (1, 3), |v| body_of(&crate::messages::DeleteAclsRequest::default(), v)),
        (48, (0, 1), |v| body_of(&crate::messages::DescribeClientQuotasRequest::default(), v)),
        (49, (0, 1), |v| body_of(&crate::messages::AlterClientQuotasRequest::default(), v)),
        (43, (0, 2), |v| body_of(&crate::messages::ElectLeadersRequest::default(), v)),
        (45, (0, 1), |v| body_of(&crate::messages::AlterPartitionReassignmentsRequest::default(), v)),
        (46, (0, 0), |v| body_of(&crate::messages::ListPartitionReassignmentsRequest::default(), v)),
        (21, (0, 2), |v| body_of(&crate::messages::DeleteRecordsRequest::default(), v)),
    ];
    for (key, (lowest, highest), body) in cases {
        for version in [lowest, highest] {
            let flexible = match key {
                0 => version >= 9,
                1 => version >= 12,
                2 => version >= 6,
                23 => version >= 4,
                22 => version >= 2,
                24 | 25 | 26 | 28 => version >= 3,
                18 => version >= 3,
                17 => false,
                36 => version >= 2,
                3 => version >= 9,
                19 => version >= 5,
                20 => version >= 4,
                37 | 33 => version >= 2,
                32 => version >= 4,
                44 => version >= 1,
                29..=31 => version >= 2,
                48 | 49 => version >= 1,
                43 | 21 => version >= 2,
                _ => true,
            };
            let bytes = frame(key, version, 1, Some("c"), flexible, &body(version));
            match decode_request(bytes).unwrap() {
                Decoded::Request(header, _) => assert_eq!((header.api_key, header.api_version), (key, version)),
                other => panic!("key {key} v{version}: {other:?}"),
            }
        }
    }
}

#[test]
fn api_versions_answers_with_header_v0() {
    let header = RequestHeader { api_key: 18, api_version: 3, correlation_id: 9, client_id: None };
    let response = ApiVersionsResponse { api_keys: api_versions_table(), ..Default::default() };
    let mut expected = BytesMut::new();
    expected.put_i32(9);
    response.encode(&mut expected, 3);
    let got = encode_response(&header, &KafkaResponse::ApiVersions(response));
    assert_eq!(got, expected.freeze(), "no tag byte between the correlation id and the body");

    // Every other flexible response has a response header v1: the empty tags after the correlation id.
    let header = RequestHeader { api_key: 3, api_version: 12, correlation_id: 9, client_id: None };
    let response = MetadataResponse::default();
    let mut expected = BytesMut::new();
    expected.put_i32(9);
    expected.put_u8(0);
    response.encode(&mut expected, 12);
    assert_eq!(encode_response(&header, &KafkaResponse::Metadata(response.clone())), expected.freeze());

    // And a version that is not flexible has none.
    let header = RequestHeader { api_key: 3, api_version: 8, correlation_id: 9, client_id: None };
    let mut expected = BytesMut::new();
    expected.put_i32(9);
    response.encode(&mut expected, 8);
    assert_eq!(encode_response(&header, &KafkaResponse::Metadata(response)), expected.freeze());
}

#[test]
fn an_unknown_version_of_api_versions_gets_v0_and_the_table() {
    let bytes = frame(18, 9, 41, Some("old"), true, b"whatever a newer client adds");
    let Decoded::UnsupportedApiVersions(header) = decode_request(bytes).unwrap() else {
        panic!("not refused as unsupported ApiVersions");
    };
    assert_eq!((header.api_key, header.api_version, header.correlation_id), (18, 9, 41));

    let answer = unsupported_api_versions(&header);
    assert_eq!(&answer[..4], &41i32.to_be_bytes(), "correlation id, then a v0 body");
    let mut body = answer.slice(4..);
    let response = ApiVersionsResponse::decode(&mut body, 0).unwrap();
    assert!(body.is_empty());
    assert_eq!(response.error_code, 35);
    assert_eq!(response.api_keys, api_versions_table());
}

#[test]
fn an_unknown_api_key_or_version_is_unsupported() {
    for (key, version) in [(999, 0), (-1, 0), (3, 99), (3, -1), (0, 99), (0, 2), (17, 0), (18, -1)] {
        let bytes = frame(key, version, 5, Some("c"), false, b"");
        let decoded = decode_request(bytes).unwrap();
        match (key, decoded) {
            (18, Decoded::UnsupportedApiVersions(h)) | (_, Decoded::Unsupported(h)) => {
                assert_eq!((h.api_key, h.api_version, h.correlation_id), (key, version, 5));
            }
            (_, other) => panic!("key {key} v{version}: {other:?}"),
        }
    }
    // Known to Kafka and generated, but not answered: also unsupported, never decoded.
    let describe_quorum = frame(55, 0, 5, None, true, b"");
    assert!(matches!(decode_request(describe_quorum).unwrap(), Decoded::Unsupported(_)));
    // Fetch before version 4, which Kafka 4 dropped.
    let old_fetch = frame(1, 3, 5, None, false, b"");
    assert!(matches!(decode_request(old_fetch).unwrap(), Decoded::Unsupported(_)));
}

#[test]
fn the_table_lists_kafka_s_stable_ranges() {
    let table = api_versions_table();
    let range = |key: i16| table.iter().find(|a| a.api_key == key).map(|a| (a.min_version, a.max_version));
    assert_eq!(range(3), Some((0, 13)), "Metadata");
    assert_eq!(range(18), Some((0, 5)), "ApiVersions");
    assert_eq!(range(17), Some((1, 1)), "SaslHandshake");
    assert_eq!(range(36), Some(crate::messages::SaslAuthenticateRequest::VERSIONS), "SaslAuthenticate");
    assert_eq!(range(60), Some(crate::messages::DescribeClusterRequest::VERSIONS), "DescribeCluster");
    assert_eq!(range(0), Some((3, 13)), "Produce");
    assert_eq!(range(22), Some((0, 5)), "InitProducerId");
    assert_eq!(range(24), Some((0, 5)), "AddPartitionsToTxn");
    assert_eq!(range(26), Some((0, 5)), "EndTxn");
    assert_eq!(range(25), Some((0, 4)), "AddOffsetsToTxn");
    assert_eq!(range(28), Some((0, 6)), "TxnOffsetCommit");
    assert_eq!(range(1), Some((4, 18)), "Fetch");
    assert_eq!(range(10), Some(crate::messages::FindCoordinatorRequest::VERSIONS), "FindCoordinator");
    assert_eq!(range(11), Some((0, 9)), "JoinGroup");
    assert_eq!(range(12), Some((0, 4)), "Heartbeat");
    assert_eq!(range(13), Some((0, 5)), "LeaveGroup");
    assert_eq!(range(14), Some((0, 5)), "SyncGroup");
    assert_eq!(range(2), Some((1, 11)), "ListOffsets");
    assert_eq!(range(8), Some((2, 10)), "OffsetCommit");
    assert_eq!(range(9), Some((1, 10)), "OffsetFetch");
    assert_eq!(range(23), Some((2, 4)), "OffsetForLeaderEpoch");
    assert_eq!(range(19), Some((2, 7)), "CreateTopics");
    assert_eq!(range(20), Some((1, 6)), "DeleteTopics");
    assert_eq!(range(32), Some((1, 4)), "DescribeConfigs");
    assert_eq!(range(33), Some((0, 2)), "AlterConfigs");
    assert_eq!(range(37), Some((0, 3)), "CreatePartitions");
    assert_eq!(range(44), Some((0, 1)), "IncrementalAlterConfigs");
    assert_eq!(range(68), Some((0, 1)), "ConsumerGroupHeartbeat");
    assert_eq!(range(15), Some((0, 6)), "DescribeGroups");
    assert_eq!(range(16), Some((0, 5)), "ListGroups");
    assert_eq!(range(42), Some((0, 3)), "DeleteGroups");
    assert_eq!(range(47), Some((0, 0)), "OffsetDelete");
    assert_eq!(range(69), Some((0, 1)), "ConsumerGroupDescribe");
    assert_eq!(range(29), Some((1, 3)), "DescribeAcls");
    assert_eq!(range(30), Some((1, 3)), "CreateAcls");
    assert_eq!(range(31), Some((1, 3)), "DeleteAcls");
    assert_eq!(range(50), Some((0, 0)), "DescribeUserScramCredentials");
    assert_eq!(range(51), Some((0, 0)), "AlterUserScramCredentials");
    assert_eq!(range(48), Some((0, 1)), "DescribeClientQuotas");
    assert_eq!(range(49), Some((0, 1)), "AlterClientQuotas");
    assert_eq!(range(38), Some((1, 3)), "CreateDelegationToken");
    assert_eq!(range(39), Some((1, 2)), "RenewDelegationToken");
    assert_eq!(range(40), Some((1, 2)), "ExpireDelegationToken");
    assert_eq!(range(41), Some((1, 3)), "DescribeDelegationToken");
    assert_eq!(range(43), Some((0, 2)), "ElectLeaders");
    assert_eq!(range(45), Some((0, 1)), "AlterPartitionReassignments");
    assert_eq!(range(46), Some((0, 0)), "ListPartitionReassignments");
    assert_eq!(range(21), Some((0, 2)), "DeleteRecords");
    assert_eq!(range(61), Some((0, 0)), "DescribeProducers");
    assert_eq!(range(65), Some((0, 0)), "DescribeTransactions");
    assert_eq!(range(66), Some((0, 2)), "ListTransactions");
    assert_eq!(range(35), Some((1, 5)), "DescribeLogDirs");
    assert_eq!(range(75), Some((0, 0)), "DescribeTopicPartitions");
    // Answered, not advertised.
    assert_eq!(range(71), None, "GetTelemetrySubscriptions");
    assert_eq!(range(72), None, "PushTelemetry");
    assert!(matches!(decode_request(frame(71, 0, 5, None, true, &[0; 17])).unwrap(), Decoded::Request(..)));
    assert_eq!(range(74), Some((0, 1)), "ListConfigResources");
    assert_eq!(range(76), Some((1, 1)), "ShareGroupHeartbeat");
    assert_eq!(range(77), Some((1, 1)), "ShareGroupDescribe");
    assert_eq!(range(78), Some((1, 2)), "ShareFetch");
    assert_eq!(range(79), Some((1, 2)), "ShareAcknowledge");
    assert_eq!(range(90), Some((0, 1)), "DescribeShareGroupOffsets");
    assert_eq!(range(91), Some((0, 0)), "AlterShareGroupOffsets");
    assert_eq!(range(92), Some((0, 0)), "DeleteShareGroupOffsets");
    let keys: Vec<i16> = table.iter().map(|a| a.api_key).collect();
    assert_eq!(
        keys,
        [
            0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 28, 29, 30, 31, 32,
            33, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 60, 61, 65, 66, 68, 69, 74, 75, 76,
            77, 78, 79, 90, 91, 92
        ],
        "only what is answered, in key order"
    );
    assert!(table.iter().all(|a| a.unknown_tags.is_empty()));
}

#[test]
fn bytes_after_a_request_are_left_as_kafka_leaves_them_and_a_cut_header_is_an_error() {
    // A `Metadata` v13 for every topic exactly as librdkafka 2.12.1 sends it. After the header's tag byte, librdkafka
    // meant `00 00 00 00` as the topics (a 4-byte array count it never turns into the compact varint), `01` as
    // AllowAutoTopicCreation, `00` as IncludeTopicAuthorizedOperations and `00` as the tagged fields. Read by the
    // schema, as Kafka reads it too: `00` null topics (all of them), `00` AllowAutoTopicCreation false, `00` the
    // authorized operations, `00` no tagged fields, and `01 00 00` left over. Kafka answers it; so does Lotse. That
    // auto-creation reads as false is harmless here: null topics means all topics, so nothing is created.
    let librdkafka = Bytes::from_static(&[
        0x00, 0x03, 0x00, 0x0d, 0x00, 0x00, 0x00, 0x06, 0x00, 0x07, b'r', b'd', b'k', b'a', b'f', b'k', b'a', 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
    ]);
    let Ok(Decoded::Request(header, request)) = decode_request(librdkafka) else { panic!("a request") };
    let KafkaRequest::Metadata(m) = *request else { panic!("librdkafka's Metadata request is refused") };
    assert_eq!((header.api_version, header.correlation_id, header.client_id.as_deref()), (13, 6, Some("rdkafka")));
    assert_eq!((m.topics, m.allow_auto_topic_creation, m.include_topic_authorized_operations), (None, false, false));
    let whole = frame(3, 8, 1, Some("client"), false, &body_of(&metadata_request(), 8));
    for cut in [0, 3, 7, 9, whole.len() - 1] {
        assert!(decode_request(whole.slice(..cut)).is_err(), "cut at {cut}");
    }
}

#[test]
fn before_sign_in_only_api_versions_and_sasl_bodies_are_read() {
    // A Metadata body a reader would allocate for: an array count, then less than it promises.
    let mut body = BytesMut::new();
    body.put_i32(1_000_000);
    body.put_slice(&[0, 0, 0, 0]);
    let metadata = frame(3, 8, 12, Some("c"), false, &body);
    assert!(decode_request(metadata.clone()).is_err(), "signed in, the body is read");
    let Decoded::SignInFirst(header) = decode_request_before_sign_in(metadata).unwrap() else {
        panic!("before sign-in, Metadata is not read");
    };
    assert_eq!((header.api_key, header.api_version, header.correlation_id), (3, 8, 12));
    for key in [0, 1, 2, 19, 32, 60] {
        let (lowest, _) = advertised(key).unwrap();
        let other = frame(key, lowest, 1, None, false, b"");
        assert!(matches!(decode_request_before_sign_in(other).unwrap(), Decoded::SignInFirst(_)), "key {key}");
    }

    let handshake = SaslHandshakeRequest { mechanism: "SCRAM-SHA-512".into(), ..Default::default() };
    let bytes = frame(17, 1, 2, None, false, &body_of(&handshake, 1));
    assert!(matches!(
        decode_request_before_sign_in(bytes).unwrap(),
        Decoded::Request(_, r) if matches!(*r, KafkaRequest::SaslHandshake(_))
    ));
    let authenticate =
        SaslAuthenticateRequest { auth_bytes: Bytes::from_static(b"n,,n=alice,r=x"), ..Default::default() };
    let bytes = frame(36, 2, 3, None, true, &body_of(&authenticate, 2));
    assert!(matches!(
        decode_request_before_sign_in(bytes).unwrap(),
        Decoded::Request(_, r) if matches!(*r, KafkaRequest::SaslAuthenticate(_))
    ));
    let bytes = frame(18, 3, 4, None, true, &body_of(&crate::messages::ApiVersionsRequest::default(), 3));
    assert!(
        matches!(decode_request_before_sign_in(bytes).unwrap(), Decoded::Request(_, r) if matches!(*r, KafkaRequest::ApiVersions(_)))
    );
    // An ApiVersions of a version Lotse does not have is still answered with the table.
    let bytes = frame(18, 9, 5, None, true, b"");
    assert!(matches!(decode_request_before_sign_in(bytes).unwrap(), Decoded::UnsupportedApiVersions(_)));
}

#[test]
fn before_sign_in_a_frame_is_at_most_512_kib() {
    // ApiVersions v0 has no body, and bytes after a request are left unread: a frame of any length.
    let header_len = 2 + 2 + 4 + 2;
    let of_len = |len: usize| frame(18, 0, 1, None, false, &vec![0; len - header_len]);
    assert!(matches!(decode_request_before_sign_in(of_len(MAX_FRAME_BEFORE_SIGN_IN)).unwrap(), Decoded::Request(..)));
    assert!(decode_request_before_sign_in(of_len(MAX_FRAME_BEFORE_SIGN_IN + 1)).is_err());
    assert!(matches!(decode_request(of_len(MAX_FRAME_BEFORE_SIGN_IN + 1)).unwrap(), Decoded::Request(..)));
}
