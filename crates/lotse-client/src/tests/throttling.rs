//! Byte rates and connection limits (ADR 0148) as the client meets them:
//! it waits for `throttle_ms` before its next request that way, never
//! fails for it, and tries again after `CONNECTION_LIMIT`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lotse_proto::{
    AdminResponse, ErrorCode, FetchPartitionResponse, FetchResourceResponse, FetchResponse, MetadataResponse,
    PartitionMetadata, ProducePartitionResponse, ProduceResourceResponse, ProduceResponse, Request, Response,
};
use lotse_rt::{Clock as _, Instant};

use super::{brokers, resource, serve};

fn metadata() -> Response {
    Response::Metadata(MetadataResponse {
        brokers: brokers(&[(1, "a")]),
        resources: vec![lotse_proto::ResourceMetadata {
            partitions: vec![PartitionMetadata {
                partition: 0,
                leader: 1,
                leader_term: 1,
                voters: vec![1],
                pinned_leader: 0,
                placed: false,
            }],
            ..resource("s", 7)
        }],
    })
}

fn produced(throttle_ms: u32) -> Response {
    Response::Produce(ProduceResponse {
        throttle_ms,
        resources: vec![ProduceResourceResponse {
            resource_id: 7,
            partitions: vec![ProducePartitionResponse {
                partition: 0,
                error: ErrorCode::NONE,
                base_offset: 0,
                append_ts: -1,
                error_msg: None,
                leader_hint: None,
            }],
        }],
    })
}

fn fetched() -> Response {
    Response::Fetch(FetchResponse {
        throttle_ms: 0,
        resources: vec![FetchResourceResponse {
            resource_id: 7,
            partitions: vec![FetchPartitionResponse {
                partition: 0,
                error: ErrorCode::NONE,
                high_watermark: 0,
                last_stable_offset: 0,
                log_start_offset: 0,
                aborted_txns: Vec::new(),
                records: bytes::Bytes::new(),
                leader_hint: None,
                preferred_replica: None,
            }],
        }],
    })
}

fn batch() -> bytes::Bytes {
    let mut b = lotse_record::BatchBuilder::new(lotse_record::BatchOptions::default());
    b.push(0, None, Some(b"v"), &[]);
    b.finish().unwrap()
}

fn client(rt: &lotse_sim::SimRuntime) -> crate::Client<lotse_sim::SimRuntime> {
    crate::Client::new(
        rt.node("client"),
        crate::ClientConfig {
            retry_for: Duration::from_secs(30),
            idempotent: false,
            ..crate::ClientConfig::new(vec!["a:9000".into()])
        },
    )
}

#[test]
fn the_client_waits_for_throttle_ms_before_the_next_produce() {
    lotse_sim::Sim::new(1).run(|rt| async move {
        let arrived: Arc<Mutex<Vec<Instant>>> = Arc::default();
        let (log, clock) = (arrived.clone(), rt.clone());
        serve(&rt, "a", move |r| match r {
            Request::Produce(_) => {
                log.lock().unwrap().push(clock.now());
                produced(2_000)
            }
            _ => metadata(),
        });
        let client = client(&rt);
        client.produce("s", 0, batch()).await.expect("slowed, not refused");
        client.produce("s", 0, batch()).await.expect("slowed, not refused");
        let at = arrived.lock().unwrap().clone();
        assert_eq!(at.len(), 2);
        assert!(at[1].saturating_duration_since(at[0]) >= Duration::from_millis(2_000), "{at:?}");
        assert!(client.throttled_ms_total() >= 1_900, "{}", client.throttled_ms_total());
    });
}

#[test]
fn a_throttled_produce_does_not_delay_fetches() {
    lotse_sim::Sim::new(2).run(|rt| async move {
        let fetch_at: Arc<Mutex<Option<Instant>>> = Arc::default();
        let (log, clock) = (fetch_at.clone(), rt.clone());
        serve(&rt, "a", move |r| match r {
            Request::Produce(_) => produced(5_000),
            Request::Fetch(_) => {
                log.lock().unwrap().get_or_insert(clock.now());
                fetched()
            }
            _ => metadata(),
        });
        let client = client(&rt);
        client.produce("s", 0, batch()).await.unwrap();
        let answered = rt.now();
        client.fetch("s", 0, 0, Duration::ZERO).await.unwrap();
        let at = fetch_at.lock().unwrap().expect("fetched");
        assert!(at.saturating_duration_since(answered) < Duration::from_millis(1_000), "the out direction is free");
    });
}

#[test]
fn connection_limit_is_retried_until_it_clears() {
    lotse_sim::Sim::new(3).run(|rt| async move {
        let refused = Arc::new(AtomicUsize::new(0));
        let count = refused.clone();
        serve(&rt, "a", move |r| match r {
            // A certificate session over its limit: refused at its first
            // request, twice, then there is room.
            _ if count.load(Ordering::SeqCst) < 2 => {
                count.fetch_add(1, Ordering::SeqCst);
                Response::Error(ErrorCode::CONNECTION_LIMIT)
            }
            Request::Produce(_) => produced(0),
            _ => metadata(),
        });
        client(&rt).produce("s", 0, batch()).await.expect("tried again until there was room");
        assert_eq!(refused.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn a_sign_in_over_the_connection_limit_is_retriable() {
    let r = lotse_proto::SaslAuthenticateResponse {
        error: ErrorCode::CONNECTION_LIMIT,
        error_msg: Some("the principal holds as many connections".into()),
        auth_bytes: bytes::Bytes::new(),
        session_lifetime_ms: 0,
    };
    assert!(matches!(crate::auth::sasl_refusal(r), crate::CallError::NotSent(_)), "tried again");
    let r = lotse_proto::SaslAuthenticateResponse {
        error: ErrorCode::AUTHENTICATION_FAILED,
        error_msg: None,
        auth_bytes: bytes::Bytes::new(),
        session_lifetime_ms: 0,
    };
    assert!(matches!(crate::auth::sasl_refusal(r), crate::CallError::Denied(_)), "wrong credentials stay wrong");
}

#[test]
fn alter_and_describe_limits_reach_a_node() {
    lotse_sim::Sim::new(4).run(|rt| async move {
        let asked: Arc<Mutex<Vec<Request>>> = Arc::default();
        let log = asked.clone();
        serve(&rt, "a", move |r| match r {
            Request::AlterRate(_) | Request::AlterConnectionLimit(_) => {
                log.lock().unwrap().push(r.clone());
                Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None })
            }
            Request::DescribeLimits(_) => {
                log.lock().unwrap().push(r.clone());
                Response::DescribeLimits(lotse_proto::DescribeLimitsResponse {
                    error: ErrorCode::NONE,
                    leader_hint: None,
                    rates: Vec::new(),
                    connection_limits: vec![lotse_proto::ConnectionLimitEntry { subject: None, max: 100 }],
                })
            }
            _ => metadata(),
        });
        let client = crate::Client::new(rt.node("client"), crate::ClientConfig::new(vec!["a:9000".into()]));
        let ops = lotse_auth::roles::Subject::Group("ops".into());
        client.alter_rate("shop", Some(ops), Some(1_000), None).await.expect("set");
        client.alter_connection_limit(None, Some(100)).await.expect("set");
        let d = client.describe_limits(Some("shop")).await.expect("described");
        assert_eq!(d.connection_limits.len(), 1);
        let ops = Some(lotse_proto::SubjectRef { group: true, name: "ops".into() });
        assert_eq!(
            asked.lock().unwrap()[..],
            [
                Request::AlterRate(lotse_proto::AlterRateRequest {
                    tenant: "shop".into(),
                    subject: ops,
                    in_bps: Some(1_000),
                    out_bps: None,
                    directions: None
                }),
                Request::AlterConnectionLimit(lotse_proto::AlterConnectionLimitRequest {
                    subject: None,
                    max: Some(100)
                }),
                Request::DescribeLimits(lotse_proto::DescribeLimitsRequest { tenant: Some("shop".into()) }),
            ]
        );
    });
}
