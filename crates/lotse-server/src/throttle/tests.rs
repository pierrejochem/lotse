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
