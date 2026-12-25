use super::*;

#[test]
fn under_the_limit_no_delay() {
    let mut m = Meter::default();
    m.record(0, 500);
    assert_eq!(m.delay_ms(1_000, 1_000), 0);
}

#[test]
fn twice_the_limit_waits_one_window() {
    let mut m = Meter::default();
    for s in 0..11 {
        m.record(s * 1_000, 2_000);
    }
    assert_eq!(m.rate(11_000), 2_000);
    assert_eq!(m.delay_ms(11_000, 1_000), 10_000);
}

#[test]
fn a_burst_passes() {
    let mut m = Meter::default();
    for s in 0..10 {
        m.record(s * 1_000, 100);
    }
    m.record(10_000, 1_500);
    assert_eq!(m.delay_ms(10_500, 1_000), 0);
}

#[test]
fn old_samples_leave_the_window() {
    let mut m = Meter::default();
    m.record(0, 1_000_000);
    assert_eq!(m.delay_ms(12_000, 1_000), 0);
}

#[test]
fn the_delay_is_capped() {
    let mut m = Meter::default();
    m.record(0, u64::MAX / 4);
    assert_eq!(m.delay_ms(1, 1), MAX_THROTTLE_MS);
}

#[test]
fn half_again_the_limit_waits_half_the_window() {
    let mut m = Meter::default();
    for s in 0..4 {
        m.record(s * 1_000, 1_500);
    }
    // 6,000 bytes over 4 s is 1,500 bytes per second: half a limit too
    // much, so half the 4 s window.
    assert_eq!(m.delay_ms(4_000, 1_000), 2_000);
}

#[test]
fn no_limit_never_delays() {
    let mut m = Meter::default();
    m.record(0, 1_000_000);
    assert_eq!(m.delay_ms(1, 0), 0);
}

#[test]
fn a_meter_without_bytes_in_its_window_is_idle() {
    let mut m = Meter::default();
    assert!(m.idle(0));
    m.record(0, 1);
    assert!(!m.idle(10_999));
    assert!(m.idle(11_000));
}

mod limits {
    use super::super::*;
    use crate::auth::Principal;
    use crate::metadata::{MetadataState, Rate};
    use lotse_auth::roles::Subject;

    fn rate(in_bps: Option<u64>, out_bps: Option<u64>) -> Rate {
        Rate { in_bps, out_bps, by_cluster_admin: true }
    }

    fn ada(groups: &[&str]) -> Principal {
        Principal::User { name: "ada".into(), groups: groups.iter().map(|g| g.to_string()).collect() }
    }

    fn state() -> MetadataState {
        let mut s = MetadataState::default();
        s.rates.insert(("shop".into(), None), rate(Some(1_000), Some(2_000)));
        s.rates.insert(("shop".into(), Some(Subject::Group("ops".into()))), rate(Some(300), Some(30)));
        s.rates.insert(("shop".into(), Some(Subject::Group("dev".into()))), rate(Some(500), None));
        s.connection_limits.insert(None, 100);
        s.connection_limits.insert(Some(Subject::Group("ops".into())), 5);
        s.connection_limits.insert(Some(Subject::Group("dev".into())), 8);
        s
    }

    #[test]
    fn a_tenants_own_rate_resolves_per_direction() {
        let l = Limits::of(&state());
        assert_eq!(l.tenant_rate("shop", Dir::In), Some(1_000));
        assert_eq!(l.tenant_rate("shop", Dir::Out), Some(2_000));
        assert_eq!(l.tenant_rate("other", Dir::In), None);
    }

    #[test]
    fn a_users_own_rate_wins_over_their_groups() {
        let mut s = state();
        s.rates.insert(("shop".into(), Some(Subject::User("ada".into()))), rate(Some(10), Some(20)));
        let l = Limits::of(&s);
        assert_eq!(l.user_rate("shop", &ada(&["ops", "dev"]), Dir::In), Some(10));
        assert_eq!(l.user_rate("shop", &ada(&["ops", "dev"]), Dir::Out), Some(20));
    }

    #[test]
    fn the_most_generous_group_applies() {
        let l = Limits::of(&state());
        assert_eq!(l.user_rate("shop", &ada(&["ops", "dev"]), Dir::In), Some(500));
        assert_eq!(l.user_rate("shop", &ada(&["ops"]), Dir::In), Some(300));
        assert_eq!(l.user_rate("shop", &ada(&[]), Dir::In), None);
    }

    #[test]
    fn directions_resolve_on_their_own() {
        let mut s = state();
        s.rates.insert(("shop".into(), Some(Subject::User("ada".into()))), rate(Some(10), None));
        let l = Limits::of(&s);
        assert_eq!(l.user_rate("shop", &ada(&["ops"]), Dir::In), Some(10));
        assert_eq!(l.user_rate("shop", &ada(&["ops"]), Dir::Out), Some(30), "out falls back to the group");
        // Of ops (30) and dev (none), out stays limited by ops.
        assert_eq!(l.user_rate("shop", &ada(&["ops", "dev"]), Dir::Out), Some(30));
    }

    #[test]
    fn anonymous_and_nodes_have_no_limits() {
        let l = Limits::of(&state());
        for p in [Principal::Anonymous, Principal::Node(1)] {
            assert_eq!(l.user_rate("shop", &p, Dir::In), None);
            assert_eq!(l.connection_limit(&p), None);
        }
    }

    #[test]
    fn the_default_connection_limit_applies_without_an_override() {
        let mut s = state();
        let l = Limits::of(&s);
        assert_eq!(l.connection_limit(&ada(&[])), Some(100));
        assert_eq!(l.connection_limit(&ada(&["ops"])), Some(5));
        assert_eq!(l.connection_limit(&ada(&["ops", "dev"])), Some(8), "the most generous group");
        s.connection_limits.insert(Some(Subject::User("ada".into())), 2);
        assert_eq!(Limits::of(&s).connection_limit(&ada(&["dev"])), Some(2), "the user's own wins");
        s.connection_limits.clear();
        assert_eq!(Limits::of(&s).connection_limit(&ada(&["dev"])), None);
    }
}

mod addresses {
    use super::super::*;

    #[test]
    fn new_connections_over_the_ip_rate_wait_their_turn() {
        let mut r = AddressRate::new(2);
        assert_eq!(r.wait_ms("10.0.0.1:5000", 100), 0);
        assert_eq!(r.wait_ms("10.0.0.1:5001", 200), 0, "the port does not matter");
        assert_eq!(r.wait_ms("10.0.0.1:5002", 300), 700, "the third waits for the next second");
        assert_eq!(r.wait_ms("10.0.0.2:5000", 300), 0, "another address has its own count");
        assert_eq!(r.wait_ms("10.0.0.1:5002", 1_000), 0, "its turn");
    }

    #[test]
    fn as_many_wait_per_host_as_its_rate() {
        let mut r = AddressRate::new(2);
        assert!(r.may_wait("10.0.0.1:1") && r.may_wait("10.0.0.1:2"));
        assert!(!r.may_wait("10.0.0.1:3"), "a third closes at once");
        assert!(r.may_wait("10.0.0.2:1"), "another host waits on its own");
        r.done_waiting("10.0.0.1:1");
        assert!(r.may_wait("10.0.0.1:4"), "a place came free");
    }

    #[test]
    fn ipv6_addresses_lose_only_their_port() {
        let mut r = AddressRate::new(1);
        assert_eq!(r.wait_ms("[::1]:5000", 0), 0);
        assert_eq!(r.wait_ms("[::1]:5001", 0), 1_000);
        assert_eq!(r.wait_ms("[::2]:5001", 0), 0);
    }

    #[test]
    fn a_rate_of_zero_is_no_limit() {
        let mut r = AddressRate::new(0);
        for i in 0..1_000 {
            assert_eq!(r.wait_ms("10.0.0.1:1", i), 0);
        }
    }

    #[test]
    fn old_addresses_are_forgotten() {
        let mut r = AddressRate::new(1);
        for i in 0..100 {
            r.wait_ms(&format!("10.0.0.{i}:1"), 0);
        }
        r.wait_ms("10.0.1.1:1", 5_000);
        assert_eq!(r.tracked(), 1, "only this second's addresses are kept");
    }
}

#[test]
fn a_window_takes_the_tightest_rate_for_its_length() {
    let mut s = MetadataState::default();
    let rate = |out_bps| Rate { in_bps: None, out_bps, by_cluster_admin: true };
    let ann = Principal::User { name: "ann".into(), groups: Vec::new() };
    let of = |s: &MetadataState| Limits::of(s).window_bytes("t", &ann, Dir::Out);
    assert_eq!(of(&s), None, "no rate, no cap");
    s.rates.insert(("t".into(), None), rate(Some(500)));
    assert_eq!(of(&s), Some(5_000), "ten samples of a second");
    s.rates.insert(("t".into(), Some(Subject::User("ann".into()))), rate(Some(100)));
    assert_eq!(of(&s), Some(1_000));
    s.rates.insert(("t".into(), Some(Subject::User("ann".into()))), rate(Some(0)));
    assert_eq!(of(&s), Some(5_000), "0 is no limit");
    assert_eq!(Limits::of(&s).window_bytes("t", &ann, Dir::In), None);
}
