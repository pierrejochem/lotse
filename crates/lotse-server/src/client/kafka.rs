//! Kafka requests in the main loop: the seam where each is translated into what the native request of the same
//! meaning does, and its answer back into Kafka's.
//!
//! The connection task ([`crate::kafka`]) answers `ApiVersions` and SASL itself and hands the rest here. Until a
//! request is translated, it gets Kafka's `UNKNOWN_SERVER_ERROR` (-1) in its answer, so a client is never left
//! waiting and never told something that is not so: a `Metadata` answer names no broker and each topic asked for
//! with that error.

use std::collections::BTreeMap;
use std::sync::Arc;

use lotse_kafka::frame::{KafkaRequest, KafkaResponse};
use lotse_kafka::messages::metadata_response::MetadataResponseTopic;
use lotse_kafka::messages::{DescribeClusterResponse, MetadataResponse};

use super::{Clients, ClusterView, Outbox};
use crate::auth::Principal;
use crate::kafka::KafkaCall;
use crate::replica::{Replica, StateMachine};
use crate::wire::GroupId;

/// Kafka's error for anything the broker cannot say more about.
const UNKNOWN_SERVER_ERROR: i16 = -1;

impl Clients {
    /// Serves one Kafka request.
    pub(super) fn kafka<R: lotse_rt::Runtime, S: StateMachine>(
        &mut self,
        outbox: &Arc<Outbox>,
        call: KafkaCall,
        _principal: &Principal,
        _view: &ClusterView<'_>,
        _groups: &mut BTreeMap<GroupId, Replica<R, S>>,
    ) {
        let KafkaCall { header, request, listener } = call;
        let response = match request {
            KafkaRequest::Metadata(m) => KafkaResponse::Metadata(MetadataResponse {
                topics: m
                    .topics
                    .unwrap_or_default()
                    .into_iter()
                    .map(|t| MetadataResponseTopic {
                        error_code: UNKNOWN_SERVER_ERROR,
                        name: t.name,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }),
            KafkaRequest::DescribeCluster(_) => KafkaResponse::DescribeCluster(DescribeClusterResponse {
                error_code: UNKNOWN_SERVER_ERROR,
                error_message: Some("this request is not served yet".into()),
                ..Default::default()
            }),
            // The connection task answers these itself and never hands them on.
            KafkaRequest::ApiVersions(_) | KafkaRequest::SaslHandshake(_) | KafkaRequest::SaslAuthenticate(_) => {
                tracing::warn!(api_key = header.api_key, tenant = %listener.tenant, "a Kafka request reached the main loop that its connection answers");
                return;
            }
        };
        tracing::debug!(api_key = header.api_key, tenant = %listener.tenant, "a Kafka request answered UNKNOWN_SERVER_ERROR: not translated yet");
        outbox.push_frame(lotse_kafka::frame::encode_response(&header, &response));
    }
}
