//! Kafka request frames and their answers.
//!
//! A frame is what `Conn::recv` returns: the bytes after Kafka's four-byte size. A request starts with the
//! header (API key, version, correlation id, client id; from a flexible version on also tagged fields), then
//! the body. An answer starts with the correlation id, and a flexible version adds tagged fields, except for
//! `ApiVersions`, whose answer always has the short header, so a client that does not know the version the
//! broker chose can still read it.
//!
//! [`apis!`] is the one place that lists the APIs Lotse answers: it makes [`KafkaRequest`], [`KafkaResponse`],
//! the decoding and [`api_versions_table`] from the same lines, so the table cannot advertise an API the enums
//! lack. An API enters the list when its handler does: a client reads the table and sends what it finds there.

use bytes::{BufMut, Bytes, BytesMut};

use crate::messages::api_versions_response::{ApiVersion, FinalizedFeatureKey, SupportedFeatureKey};
use crate::messages::*;
use crate::wire::{self, Decode, Encode, WireError};

/// The error code of a version the broker does not have.
const UNSUPPORTED_VERSION: i16 = 35;

/// The fixed part of a request header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHeader {
    /// The API key.
    pub api_key: i16,
    /// The version of the API the body is written in.
    pub api_version: i16,
    /// Echoed in the answer.
    pub correlation_id: i32,
    /// The client's own name for itself, if it sent one.
    pub client_id: Option<String>,
}

/// What a frame holds.
#[derive(Debug, Clone, PartialEq)]
pub enum Decoded {
    /// A request Lotse answers; boxed, as the largest request is far larger than a header.
    Request(RequestHeader, Box<KafkaRequest>),
    /// An `ApiVersions` request of a version Lotse does not have: answer with [`unsupported_api_versions`].
    UnsupportedApiVersions(RequestHeader),
    /// Any other API key or version Lotse does not list: Kafka closes the connection.
    Unsupported(RequestHeader),
    /// A request read before sign-in that only a signed-in client may send; its body is not read. Kafka closes
    /// the connection.
    SignInFirst(RequestHeader),
}

/// The highest of Kafka's transaction versions Lotse serves, which it advertises as the finalized level of the feature
/// `transaction.version`: from 2 (KIP-890 part 2) a client adds no partitions itself, writes with `Produce` 12 and
/// ends with `EndTxn` 5, which raises the epoch.
pub const TRANSACTION_VERSION: i16 = 2;

/// The features an `ApiVersions` answer from version 3 names: the supported ones, the epoch of the finalized ones
/// (constant until a level changes: 1), and the finalized ones. Only `transaction.version`, supported from 0 to
/// [`TRANSACTION_VERSION`] and finalized at it, which Kafka's clients read to choose their transaction version.
pub fn features() -> (Vec<SupportedFeatureKey>, i64, Vec<FinalizedFeatureKey>) {
    let name = "transaction.version".to_string();
    let supported = SupportedFeatureKey {
        name: name.clone(),
        min_version: 0,
        max_version: TRANSACTION_VERSION,
        ..Default::default()
    };
    let finalized = FinalizedFeatureKey {
        name,
        min_version_level: TRANSACTION_VERSION,
        max_version_level: TRANSACTION_VERSION,
        ..Default::default()
    };
    (vec![supported], 1, vec![finalized])
}

/// The longest frame read before sign-in, as Kafka's `sasl.server.max.receive.size`: 512 KiB. A SASL message is
/// far shorter, so a longer frame closes the connection, as in Kafka.
pub const MAX_FRAME_BEFORE_SIGN_IN: usize = 512 * 1024;

/// The APIs whose bodies are read before sign-in, as Kafka's broker reads only these: `ApiVersions`,
/// `SaslHandshake` and `SaslAuthenticate`.
pub const BEFORE_SIGN_IN: [i16; 3] =
    [ApiVersionsRequest::API_KEY, SaslHandshakeRequest::API_KEY, SaslAuthenticateRequest::API_KEY];

/// APIs Lotse answers when a client sends them but leaves out of [`api_versions_table`]: `GetTelemetrySubscriptions` and
/// `PushTelemetry` (KIP-714). A Kafka broker lists them only with a client-telemetry reporter configured, and Lotse keeps
/// no client metrics, so a client is not invited to send any.
pub const NOT_ADVERTISED: [i16; 2] = [GetTelemetrySubscriptionsRequest::API_KEY, PushTelemetryRequest::API_KEY];

/// Lists the APIs Lotse answers: `Variant(Request, Response)`, with `lowest = n` where the table starts above
/// the generated range.
macro_rules! apis {
    ($($variant:ident($request:ident, $response:ident $(, lowest = $lowest:expr)?)),+ $(,)?) => {
        /// A request of an API Lotse answers.
        #[derive(Debug, Clone, PartialEq)]
        pub enum KafkaRequest {
            $(
                #[allow(missing_docs)]
                $variant($request),
            )+
        }

        /// The answer to a [`KafkaRequest`], the variant of the same name.
        #[derive(Debug, Clone, PartialEq)]
        pub enum KafkaResponse {
            $(
                #[allow(missing_docs)]
                $variant($response),
            )+
        }

        /// The versions of an API Lotse answers, lowest and highest.
        fn advertised(api_key: i16) -> Option<(i16, i16)> {
            match api_key {
                $(
                    $request::API_KEY => {
                        let lowest = [$($lowest)?].first().copied().unwrap_or($request::VERSIONS.0);
                        Some((lowest, $request::VERSIONS.1))
                    }
                )+
                _ => None,
            }
        }

        /// Whether `version` of the API has the flexible header and body.
        fn request_flexible(api_key: i16, version: i16) -> bool {
            match api_key {
                $($request::API_KEY => version >= $request::FLEXIBLE_FROM,)+
                _ => false,
            }
        }

        fn decode_body(api_key: i16, version: i16, body: &mut Bytes) -> Result<Option<KafkaRequest>, WireError> {
            Ok(match api_key {
                $($request::API_KEY => Some(KafkaRequest::$variant($request::decode(body, version)?)),)+
                _ => None,
            })
        }

        fn encode_body(response: &KafkaResponse, version: i16, out: &mut BytesMut) -> bool {
            match response {
                $(KafkaResponse::$variant(r) => {
                    // The answer's header is v1 (tagged) from the flexible version on, except for ApiVersions.
                    if version >= $response::FLEXIBLE_FROM && $response::API_KEY != ApiVersionsResponse::API_KEY {
                        out.put_u8(0);
                    }
                    r.encode(out, version);
                    true
                })+
            }
        }

        /// The APIs Lotse answers with the versions it takes, in API key order.
        pub fn api_versions_table() -> Vec<ApiVersion> {
            let mut table = vec![$(
                ApiVersion {
                    api_key: $request::API_KEY,
                    min_version: advertised($request::API_KEY).map_or(0, |v| v.0),
                    max_version: $request::VERSIONS.1,
                    ..Default::default()
                }
            ),+];
            table.retain(|a| !NOT_ADVERTISED.contains(&a.api_key));
            table.sort_by_key(|a| a.api_key);
            table
        }
    };
}

apis! {
    Produce(ProduceRequest, ProduceResponse),
    Fetch(FetchRequest, FetchResponse),
    ListOffsets(ListOffsetsRequest, ListOffsetsResponse),
    OffsetCommit(OffsetCommitRequest, OffsetCommitResponse),
    OffsetFetch(OffsetFetchRequest, OffsetFetchResponse),
    ApiVersions(ApiVersionsRequest, ApiVersionsResponse),
    // Kafka 4.4.0 still defines version 0, which clients have stopped sending: it is not offered.
    SaslHandshake(SaslHandshakeRequest, SaslHandshakeResponse, lowest = 1),
    SaslAuthenticate(SaslAuthenticateRequest, SaslAuthenticateResponse),
    Metadata(MetadataRequest, MetadataResponse),
    FindCoordinator(FindCoordinatorRequest, FindCoordinatorResponse),
    JoinGroup(JoinGroupRequest, JoinGroupResponse),
    Heartbeat(HeartbeatRequest, HeartbeatResponse),
    LeaveGroup(LeaveGroupRequest, LeaveGroupResponse),
    SyncGroup(SyncGroupRequest, SyncGroupResponse),
    InitProducerId(InitProducerIdRequest, InitProducerIdResponse),
    AddPartitionsToTxn(AddPartitionsToTxnRequest, AddPartitionsToTxnResponse),
    AddOffsetsToTxn(AddOffsetsToTxnRequest, AddOffsetsToTxnResponse),
    // Versions 5 and 6 are transaction version 2, which `features` advertises.
    TxnOffsetCommit(TxnOffsetCommitRequest, TxnOffsetCommitResponse),
    // Version 5 is transaction version 2, which `features` advertises.
    EndTxn(EndTxnRequest, EndTxnResponse),
    OffsetForLeaderEpoch(OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse),
    DescribeCluster(DescribeClusterRequest, DescribeClusterResponse),
    CreateTopics(CreateTopicsRequest, CreateTopicsResponse),
    DeleteTopics(DeleteTopicsRequest, DeleteTopicsResponse),
    CreatePartitions(CreatePartitionsRequest, CreatePartitionsResponse),
    DescribeConfigs(DescribeConfigsRequest, DescribeConfigsResponse),
    AlterConfigs(AlterConfigsRequest, AlterConfigsResponse),
    IncrementalAlterConfigs(IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse),
    ConsumerGroupHeartbeat(ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse),
    ListGroups(ListGroupsRequest, ListGroupsResponse),
    DescribeGroups(DescribeGroupsRequest, DescribeGroupsResponse),
    ConsumerGroupDescribe(ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse),
    ShareGroupHeartbeat(ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse),
    ShareGroupDescribe(ShareGroupDescribeRequest, ShareGroupDescribeResponse),
    ShareFetch(ShareFetchRequest, ShareFetchResponse),
    ShareAcknowledge(ShareAcknowledgeRequest, ShareAcknowledgeResponse),
    DescribeShareGroupOffsets(DescribeShareGroupOffsetsRequest, DescribeShareGroupOffsetsResponse),
    AlterShareGroupOffsets(AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsResponse),
    DeleteShareGroupOffsets(DeleteShareGroupOffsetsRequest, DeleteShareGroupOffsetsResponse),
    DeleteGroups(DeleteGroupsRequest, DeleteGroupsResponse),
    OffsetDelete(OffsetDeleteRequest, OffsetDeleteResponse),
    // Version 0 knows no pattern types and is no longer stable in Kafka 4.4.0: not offered.
    DescribeAcls(DescribeAclsRequest, DescribeAclsResponse),
    CreateAcls(CreateAclsRequest, CreateAclsResponse),
    DeleteAcls(DeleteAclsRequest, DeleteAclsResponse),
    DescribeUserScramCredentials(DescribeUserScramCredentialsRequest, DescribeUserScramCredentialsResponse),
    AlterUserScramCredentials(AlterUserScramCredentialsRequest, AlterUserScramCredentialsResponse),
    DescribeClientQuotas(DescribeClientQuotasRequest, DescribeClientQuotasResponse),
    AlterClientQuotas(AlterClientQuotasRequest, AlterClientQuotasResponse),
    CreateDelegationToken(CreateDelegationTokenRequest, CreateDelegationTokenResponse),
    RenewDelegationToken(RenewDelegationTokenRequest, RenewDelegationTokenResponse),
    ExpireDelegationToken(ExpireDelegationTokenRequest, ExpireDelegationTokenResponse),
    DescribeDelegationToken(DescribeDelegationTokenRequest, DescribeDelegationTokenResponse),
    ElectLeaders(ElectLeadersRequest, ElectLeadersResponse),
    AlterPartitionReassignments(AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse),
    ListPartitionReassignments(ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse),
    DeleteRecords(DeleteRecordsRequest, DeleteRecordsResponse),
    DescribeProducers(DescribeProducersRequest, DescribeProducersResponse),
    DescribeTransactions(DescribeTransactionsRequest, DescribeTransactionsResponse),
    ListTransactions(ListTransactionsRequest, ListTransactionsResponse),
    // Version 0 is no longer stable in Kafka 4.4.0: not generated, not offered.
    DescribeLogDirs(DescribeLogDirsRequest, DescribeLogDirsResponse),
    DescribeTopicPartitions(DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse),
    // Answered, not advertised: `NOT_ADVERTISED`.
    GetTelemetrySubscriptions(GetTelemetrySubscriptionsRequest, GetTelemetrySubscriptionsResponse),
    PushTelemetry(PushTelemetryRequest, PushTelemetryResponse),
    ListConfigResources(ListConfigResourcesRequest, ListConfigResourcesResponse),
}

/// Reads a request frame of a signed-in client.
///
/// The header is read as far as the client id, which every header version has, so a request of an API or
/// version Lotse does not list is still named; its body is not read. Bytes after the body are left unread, as
/// in Kafka.
pub fn decode_request(frame: Bytes) -> Result<Decoded, WireError> {
    decode(frame, true)
}

/// Reads a request frame before its client signed in: as [`decode_request`], but a frame over
/// [`MAX_FRAME_BEFORE_SIGN_IN`] is an error, only the bodies of [`BEFORE_SIGN_IN`] are read, and any other request
/// is [`Decoded::SignInFirst`], so a client that has not signed in cannot make the broker allocate for a body it
/// then refuses.
pub fn decode_request_before_sign_in(frame: Bytes) -> Result<Decoded, WireError> {
    if frame.len() > MAX_FRAME_BEFORE_SIGN_IN {
        return Err(WireError::Invalid("a frame before sign-in is longer than 512 KiB"));
    }
    decode(frame, false)
}

fn decode(frame: Bytes, signed_in: bool) -> Result<Decoded, WireError> {
    let mut buf = frame;
    let header = RequestHeader {
        api_key: wire::get_i16(&mut buf)?,
        api_version: wire::get_i16(&mut buf)?,
        correlation_id: wire::get_i32(&mut buf)?,
        client_id: wire::get_nullable_string(&mut buf)?,
    };
    let listed =
        advertised(header.api_key).is_some_and(|(lowest, highest)| (lowest..=highest).contains(&header.api_version));
    if !listed {
        return Ok(if header.api_key == ApiVersionsRequest::API_KEY {
            Decoded::UnsupportedApiVersions(header)
        } else {
            Decoded::Unsupported(header)
        });
    }
    if !signed_in && !BEFORE_SIGN_IN.contains(&header.api_key) {
        return Ok(Decoded::SignInFirst(header));
    }
    if request_flexible(header.api_key, header.api_version) {
        // Header v2: tagged fields no request defines yet.
        wire::get_raw_tags(&mut buf)?;
    }
    let Some(request) = decode_body(header.api_key, header.api_version, &mut buf)? else {
        return Ok(Decoded::Unsupported(header));
    };
    // Bytes left over are not checked, as a Kafka broker does not check them: librdkafka 2.12 writes the topics of a
    // `Metadata` for every topic at v9+ as a 4-byte array count it never turns into the compact varint, so a reader
    // of the schema takes its first byte as null topics, its next bytes as the request's last fields, and three bytes
    // remain. Kafka parses it so too and answers.
    Ok(Decoded::Request(header, Box::new(request)))
}

/// Writes the answer to the request `header` named, without Kafka's four-byte size.
pub fn encode_response(header: &RequestHeader, response: &KafkaResponse) -> Bytes {
    let mut out = BytesMut::new();
    out.put_i32(header.correlation_id);
    encode_body(response, header.api_version, &mut out);
    out.freeze()
}

/// The answer to an `ApiVersions` request of a version Lotse does not have: version 0, which every client
/// reads, with `UNSUPPORTED_VERSION` and the table, so the client can choose a version.
pub fn unsupported_api_versions(header: &RequestHeader) -> Bytes {
    let response =
        ApiVersionsResponse { error_code: UNSUPPORTED_VERSION, api_keys: api_versions_table(), ..Default::default() };
    let header = RequestHeader { api_version: 0, ..header.clone() };
    encode_response(&header, &KafkaResponse::ApiVersions(response))
}

#[cfg(test)]
mod tests;
