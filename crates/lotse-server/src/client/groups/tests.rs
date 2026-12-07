use std::time::Duration;

use lotse_rt::Instant;

use super::*;

fn at(ms: u64) -> Instant {
    Instant::ZERO + Duration::from_millis(ms)
}

fn tps(ps: &[u32]) -> BTreeSet<Tp> {
    ps.iter().map(|&p| (7, p)).collect()
}

/// What seed 724 of the Kafka groups simulation found: a member releases what was revoked at 1.8 s in the same record
/// that revokes another partition at 3.082 s, so it always has something to release. Its timer counts from 3.082 s,
/// not 1.8 s, or a rebalance timeout of 2 s would remove it at 3.8 s, inside the session of a heartbeat it sent at
/// 3.284 s, and give its partitions to others while it still reads them.
#[test]
fn a_revocation_after_a_release_counts_from_its_own_time() {
    let mut since = BTreeMap::new();
    assert_eq!(oldest_revocation(&mut since, &tps(&[3, 4, 5]), at(1_800)), at(1_800));
    assert_eq!(oldest_revocation(&mut since, &tps(&[3, 4, 5]), at(2_500)), at(1_800));
    // Released 3, 4 and 5; 2 revoked, seen by the leader in the same round.
    assert_eq!(oldest_revocation(&mut since, &tps(&[2]), at(3_082)), at(3_082));
    assert_eq!(oldest_revocation(&mut since, &tps(&[2]), at(3_800)), at(3_082));
}

/// A partition still unreleased keeps its own time when another is revoked beside it: the member is removed once the
/// oldest has waited the limit, however many come after.
#[test]
fn the_oldest_unreleased_revocation_counts() {
    let mut since = BTreeMap::new();
    oldest_revocation(&mut since, &tps(&[1]), at(1_000));
    assert_eq!(oldest_revocation(&mut since, &tps(&[1, 2]), at(2_000)), at(1_000));
    // 1 released: 2 counts from when it was revoked.
    assert_eq!(oldest_revocation(&mut since, &tps(&[2]), at(2_500)), at(2_000));
    // A partition revoked again after its release starts afresh.
    oldest_revocation(&mut since, &tps(&[]), at(2_600));
    assert_eq!(oldest_revocation(&mut since, &tps(&[2]), at(3_000)), at(3_000));
}
