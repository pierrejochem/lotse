use super::*;

fn ids(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("m{i}")).collect()
}

fn parts(n: u32) -> Vec<Tp> {
    (0..n).map(|p| (7, p)).collect()
}

/// How many members hold each partition.
fn holders(got: &BTreeMap<String, BTreeSet<Tp>>) -> BTreeMap<Tp, usize> {
    let mut n = BTreeMap::new();
    for tps in got.values() {
        for tp in tps {
            *n.entry(*tp).or_default() += 1;
        }
    }
    n
}

fn sizes(got: &BTreeMap<String, BTreeSet<Tp>>) -> Vec<usize> {
    got.values().map(BTreeSet::len).collect()
}

#[test]
fn one_member_takes_every_partition() {
    let got = assign(&parts(6), &ids(1), &BTreeMap::new());
    assert_eq!(got["m0"], parts(6).into_iter().collect::<BTreeSet<_>>());
}

#[test]
fn members_up_to_the_partitions_each_hold_partitions_alone_evenly() {
    for (m, p) in [(2, 6), (3, 6), (4, 6), (6, 6), (5, 7)] {
        let got = assign(&parts(p), &ids(m), &BTreeMap::new());
        let h = holders(&got);
        assert_eq!(h.len(), p as usize, "{m} members, {p} partitions: {got:?}");
        assert!(h.values().all(|&n| n == 1), "{m} members, {p} partitions: {got:?}");
        let s = sizes(&got);
        assert!(s.iter().max().unwrap() - s.iter().min().unwrap() <= 1, "{m} members, {p} partitions: {got:?}");
    }
}

#[test]
fn more_members_than_partitions_share_them() {
    // Kafka's numbers: sharing ⌈4/2⌉ = 2, each member's count ⌈1·(i+1)⌉ − ⌈1·i⌉ = 1.
    let got = assign(&parts(2), &ids(4), &BTreeMap::new());
    assert_eq!(sizes(&got), vec![1, 1, 1, 1], "{got:?}");
    assert!(holders(&got).values().all(|&n| n == 2), "{got:?}");
    // Five on two: sharing 3, six places, counts ⌈1.2·(i+1)⌉ − ⌈1.2·i⌉ = 2, 1, 1, 1, 1; every member holds one.
    let got = assign(&parts(2), &ids(5), &BTreeMap::new());
    assert_eq!(sizes(&got), vec![2, 1, 1, 1, 1], "{got:?}");
    assert!(holders(&got).values().all(|&n| n == 3), "{got:?}");
}

#[test]
fn a_topic_without_partitions_assigns_nothing() {
    let got = assign(&[], &ids(3), &BTreeMap::new());
    assert_eq!(got.len(), 3);
    assert!(got.values().all(BTreeSet::is_empty), "{got:?}");
    assert!(assign(&parts(3), &[], &BTreeMap::new()).is_empty());
}

#[test]
fn the_same_input_gives_the_same_output_and_an_assignment_is_kept() {
    for (m, p) in [(3, 6), (4, 2), (5, 2), (7, 3), (2, 9)] {
        let first = assign(&parts(p), &ids(m), &BTreeMap::new());
        assert_eq!(first, assign(&parts(p), &ids(m), &BTreeMap::new()));
        // Sticky: given what it computed, it changes nothing.
        assert_eq!(assign(&parts(p), &ids(m), &first), first, "{m} members, {p} partitions");
    }
}

#[test]
fn a_new_member_takes_only_its_share_from_the_others() {
    let before = assign(&parts(6), &ids(2), &BTreeMap::new());
    let after = assign(&parts(6), &ids(3), &before);
    assert_eq!(sizes(&after), vec![2, 2, 2], "{after:?}");
    // m0 and m1 keep two of their three each.
    for id in ["m0", "m1"] {
        assert!(after[id].is_subset(&before[id]), "{id} moved: {before:?} -> {after:?}");
    }
}

#[test]
fn partitions_no_longer_there_or_overshared_are_dropped() {
    // Held before: m0 and m1 both hold 0 (shared while there were more members), and m1 holds a partition gone.
    let old: BTreeMap<String, BTreeSet<Tp>> =
        [("m0".to_string(), [(7, 0), (7, 1)].into()), ("m1".to_string(), [(7, 0), (7, 9)].into())].into();
    let got = assign(&parts(4), &ids(2), &old);
    let h = holders(&got);
    assert_eq!(h.len(), 4, "{got:?}");
    assert!(h.values().all(|&n| n == 1), "{got:?}");
    assert!(!got["m1"].contains(&(7, 9)), "{got:?}");
}
