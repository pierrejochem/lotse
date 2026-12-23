use std::time::Duration;

use lotse_proto::Request;
use lotse_rt::Instant;

use super::*;

fn at(ms: u64) -> Instant {
    Instant::ZERO + Duration::from_millis(ms)
}

/// `In` paused until 1,000 ms, `Out` not.
fn in_paused() -> Pauses {
    Pauses { until: [Some(at(1_000)), None] }
}

#[test]
fn a_produce_after_a_throttle_waits_for_the_pause() {
    let mut h = Hold::default();
    assert_eq!(h.offer(Some(Dir::In), "p1", in_paused(), at(10)), None, "held");
    assert_eq!(h.wake(in_paused()), Some(at(1_000)));
    assert!(h.due(in_paused(), at(999)).is_empty());
    assert_eq!(h.due(in_paused(), at(1_000)), ["p1"]);
    assert_eq!(h.wake(in_paused()), None);
}

#[test]
fn acks_and_heartbeats_pass_a_pause() {
    for req in [
        Request::Ack(lotse_proto::AckRequest::plain(7, vec![(0, 1)])),
        Request::ApiVersions,
        Request::DescribeQuotas(lotse_proto::DescribeQuotasRequest { tenant: None }),
    ] {
        assert_eq!(direction(&req), None, "{req:?}");
    }
    let mut h = Hold::default();
    let both = Pauses { until: [Some(at(1_000)), Some(at(1_000))] };
    assert_eq!(h.offer(None, "ack", both, at(10)), Some("ack"), "served at once");
}

#[test]
fn only_data_requests_have_a_direction() {
    let produce = Request::Produce(lotse_proto::ProduceRequest {
        tenant: String::new(),
        txn_id: None,
        timeout_ms: 1,
        resources: Vec::new(),
    });
    let publish = Request::Publish(lotse_proto::PublishRequest { txn_id: None, timeout_ms: 1, entries: Vec::new() });
    assert_eq!(direction(&produce), Some(Dir::In));
    assert_eq!(direction(&publish), Some(Dir::In));
}

#[test]
fn an_in_pause_does_not_hold_fetches() {
    let mut h = Hold::default();
    assert_eq!(h.offer(Some(Dir::In), "produce", in_paused(), at(10)), None);
    assert_eq!(h.offer(Some(Dir::Out), "fetch", in_paused(), at(10)), Some("fetch"));
}

#[test]
fn a_request_behind_held_ones_keeps_its_place() {
    let mut h = Hold::default();
    assert_eq!(h.offer(Some(Dir::In), "p1", in_paused(), at(10)), None);
    // The pause ends, but p1 is still held: p2 may not overtake it.
    let over = Pauses::default();
    assert_eq!(h.offer(Some(Dir::In), "p2", over, at(1_001)), None);
    assert_eq!(h.due(over, at(1_001)), ["p1", "p2"]);
}

#[test]
fn a_client_that_ignores_throttle_stops_being_read() {
    let mut h = Hold::default();
    for i in 0..MAX_HELD {
        assert!(!h.full());
        assert_eq!(h.offer(Some(Dir::In), i, in_paused(), at(10)), None);
    }
    assert!(h.full(), "the connection is not read until one is served");
    let served = h.due(in_paused(), at(1_000));
    assert_eq!(served, (0..MAX_HELD).collect::<Vec<_>>(), "in order");
    assert!(!h.full());
}

#[test]
fn a_pause_ends_after_its_limit_is_removed() {
    // The limit going away does not lengthen or forget a pause: it ends
    // when it was set to end, and nothing stays held.
    let mut h = Hold::default();
    assert_eq!(h.offer(Some(Dir::In), "p", in_paused(), at(10)), None);
    assert_eq!(h.due(in_paused(), at(1_000)), ["p"]);
    assert_eq!(h.wake(Pauses::default()), None);
}

#[test]
fn a_later_pause_extends_an_earlier_one() {
    let mut p = Pauses::default();
    p.pause(Dir::Out, at(500));
    p.pause(Dir::Out, at(300));
    assert_eq!(p.until, [None, Some(at(500))], "the later one wins");
    p.pause(Dir::Out, at(800));
    assert!(p.paused(Dir::Out, at(799)) && !p.paused(Dir::Out, at(800)));
}

#[test]
fn what_follows_passes_a_pause_but_no_request_held_before_it() {
    let paused = Pauses { until: [None, Some(at(1_000))] };
    let mut h = Hold::default();
    assert_eq!(h.follow(Dir::Out, "ack 1"), Some("ack 1"), "the pause alone does not hold it");
    assert_eq!(h.offer(Some(Dir::Out), "fetch 1", paused, at(10)), None);
    assert_eq!(h.follow(Dir::Out, "ack 2"), None, "its session's epoch comes after the fetch's");
    assert_eq!(h.follow(Dir::In, "other"), Some("other"));
    assert_eq!(h.offer(Some(Dir::Out), "fetch 2", paused, at(20)), None);
    assert!(h.due(paused, at(999)).is_empty());
    assert_eq!(h.due(paused, at(1_000)), ["fetch 1", "ack 2", "fetch 2"]);
    assert_eq!(h.follow(Dir::Out, "ack 3"), Some("ack 3"));
}
