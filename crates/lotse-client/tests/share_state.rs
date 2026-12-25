//! The share-state requests a share partition's leader sends (KIP-932)
//! against a coordinator that has not applied cluster version 0.5 yet. The
//! leader has, so `UNSUPPORTED_VERSION` is not for good (ADR 0164): the
//! request is sent again until the coordinator takes it. Against a scripted
//! broker on the simulated network.

use std::sync::{Arc, Mutex};

use lotse_client::{Client, ClientConfig, ClientError};
use lotse_proto::*;
use lotse_rt::{Conn, Listener, Net, Spawn};
use lotse_sim::{Sim, SimRuntime};

/// A coordinator that answers share-state requests with the codes of
/// `script`, the last one first, and `NONE` once it is empty.
async fn broker(rt: SimRuntime, script: Arc<Mutex<Vec<ErrorCode>>>) {
    let listener = rt.listen("b1:9000", lotse_rt::Link::Client).await.unwrap();
    loop {
        let Ok((conn, _)) = listener.accept().await else { return };
        let script = script.clone();
        drop(rt.spawn(async move {
            while let Ok(Some(frame)) = conn.recv().await {
                let (h, req) = decode_request(frame).unwrap();
                let next = || script.lock().unwrap().pop().unwrap_or(ErrorCode::NONE);
                let resp = match req {
                    Request::Metadata(_) => Response::Metadata(MetadataResponse {
                        brokers: vec![Broker { node_id: 1, host: "b1".into(), port: 9000, rack: String::new() }],
                        resources: Vec::new(),
                    }),
                    Request::FindCoordinator(_) => Response::FindCoordinator(FindCoordinatorResponse {
                        error: ErrorCode::NONE,
                        node_id: 1,
                        host: "b1".into(),
                        port: 9000,
                        error_msg: None,
                        voters: Vec::new(),
                    }),
                    Request::ReadShareState(_) => {
                        let error = next();
                        let found = error == ErrorCode::NONE;
                        Response::ReadShareState(ReadShareStateResponse { error, found, ..Default::default() })
                    }
                    Request::WriteShareState(_) => {
                        Response::Outcome(OutcomeResponse { error: next(), leader_hint: None })
                    }
                    other => panic!("unexpected {other:?}"),
                };
                conn.send(encode_response(h.correlation_id, &resp)).await.unwrap();
            }
        }));
    }
}

fn read() -> ReadShareStateRequest {
    ReadShareStateRequest {
        group: "g".into(),
        tenant: DEFAULT_TENANT.into(),
        resource: 7,
        partition: 0,
        leader_epoch: 3,
    }
}

fn write() -> WriteShareStateRequest {
    WriteShareStateRequest {
        group: "g".into(),
        tenant: DEFAULT_TENANT.into(),
        resource: 7,
        partition: 0,
        leader_epoch: 3,
        state_epoch: 0,
        write: 1,
        start_offset: 5,
        batches: Vec::new(),
    }
}

#[test]
fn a_coordinator_that_has_not_applied_the_version_is_asked_again() {
    Sim::new(1).run(|rt| async move {
        let script = Arc::new(Mutex::new(Vec::new()));
        drop(rt.spawn(broker(rt.node("b1"), script.clone())));
        let client = Client::new(rt.node("c1"), ClientConfig::new(vec!["b1:9000".into()]));
        *script.lock().unwrap() = vec![ErrorCode::UNSUPPORTED_VERSION; 2];
        assert!(client.read_share_state(read()).await.unwrap().found);
        *script.lock().unwrap() = vec![ErrorCode::UNSUPPORTED_VERSION; 2];
        client.write_share_state(write()).await.unwrap();
        assert!(script.lock().unwrap().is_empty(), "asked until it was taken");
        // What is refused for good still is.
        *script.lock().unwrap() = vec![ErrorCode::NONE, ErrorCode::FENCED_STATE_EPOCH];
        let refused = client.write_share_state(write()).await;
        assert!(matches!(refused, Err(ClientError::Broker { code: ErrorCode::FENCED_STATE_EPOCH, .. })), "{refused:?}");
        assert_eq!(script.lock().unwrap().len(), 1, "sent once");
    });
}
