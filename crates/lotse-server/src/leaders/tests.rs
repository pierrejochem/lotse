use std::time::Duration;

use lotse_rt::Instant;

use super::{LEADER_REPORT_INTERVAL, Leaders};

fn at(ms: u64) -> Instant {
    Instant::ZERO + Duration::from_millis(ms)
}

#[test]
fn the_highest_term_wins() {
    let mut l = Leaders::default();
    l.report(2, &[(10, 4)], at(0));
    assert_eq!(l.leader(10, at(0)), Some((2, 4)));
    // A newer term from another node replaces it at once, without waiting
    // for the old entry to age out.
    l.report(3, &[(10, 5)], at(100));
    assert_eq!(l.leader(10, at(100)), Some((3, 5)));
    assert_eq!(l.leader(11, at(100)), None, "a group nobody reported");
}

#[test]
fn a_stale_report_does_not_replace_a_newer_leader() {
    let mut l = Leaders::default();
    l.report(3, &[(10, 5)], at(0));
    // A deposed leader's report, sent before it heard of term 5, comes late.
    l.report(2, &[(10, 4)], at(50));
    assert_eq!(l.leader(10, at(50)), Some((3, 5)));
    // Nor does it keep the newer entry from ageing out on time: the stale
    // report refreshed nothing.
    let gone = at(0) + LEADER_REPORT_INTERVAL * 3;
    assert_eq!(l.leader(10, gone), None);
}

#[test]
fn an_entry_not_refreshed_is_forgotten() {
    let mut l = Leaders::default();
    l.report(2, &[(10, 4)], at(0));
    let edge = at(0) + LEADER_REPORT_INTERVAL * 3;
    assert_eq!(l.leader(10, at(5_999)), Some((2, 4)), "fresh within three intervals");
    assert_eq!(l.leader(10, edge), None, "forgotten after three intervals");
    // A report refreshes it.
    l.report(2, &[(10, 4)], edge);
    assert_eq!(l.leader(10, edge + LEADER_REPORT_INTERVAL * 2), Some((2, 4)));
    // Once forgotten, a lower term is taken again: nothing newer is known.
    let mut l = Leaders::default();
    l.report(3, &[(10, 5)], at(0));
    l.report(2, &[(10, 4)], at(0) + LEADER_REPORT_INTERVAL * 3);
    assert_eq!(l.leader(10, at(0) + LEADER_REPORT_INTERVAL * 3), Some((2, 4)));
}

#[test]
fn a_report_leaving_a_group_out_removes_it() {
    let mut l = Leaders::default();
    l.report(2, &[(10, 4), (11, 7)], at(0));
    l.report(3, &[(12, 1)], at(0));
    l.report(2, &[(11, 7)], at(100));
    assert_eq!(l.leader(10, at(100)), None, "node 2 no longer leads group 10");
    assert_eq!(l.leader(11, at(100)), Some((2, 7)));
    assert_eq!(l.leader(12, at(100)), Some((3, 1)), "another node's entries stay");
    // An empty report removes all of the node's entries.
    l.report(2, &[], at(200));
    assert_eq!(l.leader(11, at(200)), None);
    // A report leaving out a group another node leads leaves that entry.
    l.report(2, &[(12, 1)], at(300));
    l.report(2, &[], at(400));
    assert_eq!(l.leader(12, at(400)), None, "the entry was node 2's after its report at term 1");
    l.report(3, &[(12, 2)], at(500));
    l.report(2, &[], at(600));
    assert_eq!(l.leader(12, at(600)), Some((3, 2)), "node 2's report says nothing of node 3's entry");
}

#[test]
fn the_map_holds_only_entries_still_fresh() {
    let mut l = Leaders::default();
    l.report(2, &(0..100).map(|g| (g, 1)).collect::<Vec<_>>(), at(0));
    assert_eq!(l.len(), 100);
    // A node that stopped reporting leaves nothing behind once its entries age out.
    l.report(3, &[(500, 1)], at(0) + LEADER_REPORT_INTERVAL * 3);
    assert_eq!(l.len(), 1);
}
