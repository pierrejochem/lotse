use super::*;

#[test]
fn the_release_and_the_cluster_version_agree() {
    let (major, minor) = (cluster_version::major(CLUSTER_VERSION), cluster_version::minor(CLUSTER_VERSION));
    assert!(RELEASE.starts_with(&format!("{major}.{minor}.")), "{RELEASE}");
    assert_eq!(parse(RELEASE), Some(CLUSTER_VERSION));
    assert_eq!(Versions::default().refuses(CLUSTER_VERSION), None);
    assert_eq!(Versions::default().refuses(OLDEST_CLUSTER_VERSION), None);
}

#[test]
fn versions_are_read_and_shown_as_major_and_minor() {
    assert_eq!(parse("0.5"), Some(cluster_version::of(0, 5)));
    assert_eq!(parse("1.12.3"), Some(cluster_version::of(1, 12)));
    assert_eq!(parse("1"), None);
    assert_eq!(parse("1.x"), None);
    assert_eq!(parse("1.2.x"), None);
    assert_eq!(display(cluster_version::of(2, 7)), "2.7");
    assert!(cluster_version::of(1, 0) > cluster_version::of(0, 65_535));
}

#[test]
fn a_node_refuses_a_cluster_outside_its_window() {
    let v = Versions { release: "0.5.1".into(), oldest: cluster_version::of(0, 4), newest: cluster_version::of(0, 5) };
    assert_eq!(v.refuses(cluster_version::of(0, 4)), None);
    assert_eq!(v.refuses(cluster_version::of(0, 5)), None);
    let newer = v.refuses(cluster_version::of(0, 6)).expect("too new a cluster");
    assert!(newer.contains("0.6") && newer.contains("0.5.1"), "{newer}");
    let older = v.refuses(cluster_version::of(0, 3)).expect("a skipped release");
    assert!(older.contains("skipped") && older.contains("0.4"), "{older}");
}

#[test]
fn the_token_format_waits_for_cluster_version_0_1() {
    use crate::metadata::MetadataState;
    let mut state = MetadataState::default();
    assert!(!state.writes(TOKENS_SINCE), "no cluster version yet");
    state.cluster_version = Some(cluster_version::of(0, 0));
    assert!(!state.writes(TOKENS_SINCE), "the previous release's version");
    state.cluster_version = Some(cluster_version::of(0, 1));
    assert!(state.writes(TOKENS_SINCE));
}

#[test]
fn release_0_5_runs_beside_0_4() {
    assert_eq!(OLDEST_CLUSTER_VERSION, cluster_version::of(0, 4));
    assert_eq!(CLUSTER_VERSION, cluster_version::of(0, 5));
}

#[test]
fn throttling_formats_wait_for_0_3() {
    use crate::metadata::MetadataState;
    let mut state = MetadataState { cluster_version: Some(cluster_version::of(0, 2)), ..Default::default() };
    assert!(!state.writes(THROTTLING_SINCE), "the previous release's version");
    state.cluster_version = Some(cluster_version::of(0, 3));
    assert!(state.writes(THROTTLING_SINCE));
}

#[test]
fn quota_formats_wait_for_0_2() {
    use crate::metadata::MetadataState;
    let mut state = MetadataState { cluster_version: Some(cluster_version::of(0, 1)), ..Default::default() };
    assert!(!state.writes(QUOTAS_SINCE), "the previous release's version");
    assert!(!state.writes(SEGMENT_AGE_SINCE), "the previous release's version");
    state.cluster_version = Some(cluster_version::of(0, 2));
    assert!(state.writes(QUOTAS_SINCE));
    assert!(state.writes(SEGMENT_AGE_SINCE));
}

#[test]
fn audit_formats_wait_for_0_4() {
    use crate::metadata::MetadataState;
    let mut state = MetadataState { cluster_version: Some(cluster_version::of(0, 3)), ..Default::default() };
    assert!(!state.writes(AUDIT_SINCE), "the previous release's version");
    state.cluster_version = Some(cluster_version::of(0, 4));
    assert!(state.writes(AUDIT_SINCE));
}

#[test]
fn kafka_formats_need_cluster_version_0_5() {
    assert_eq!(KAFKA_SINCE, cluster_version::of(0, 5));
    const { assert!(CLUSTER_VERSION >= KAFKA_SINCE) };
}

#[test]
fn the_record_format_names_the_same_cluster_version_for_its_new_codecs() {
    // `lotse-record` may not depend on this crate, so it holds the number itself.
    use lotse_record::Compression;
    for codec in [Compression::Gzip, Compression::Snappy] {
        assert_eq!(codec.needs_cluster_version(), KAFKA_SINCE, "{codec:?}");
    }
}

#[test]
fn the_batch_limit_is_the_file_s_from_0_5_and_1_mib_before() {
    let four = 4 << 20;
    assert_eq!(batch_limit(four, Some(cluster_version::of(0, 5))), four);
    assert_eq!(batch_limit(four, Some(cluster_version::of(0, 4))), 1 << 20);
    assert_eq!(batch_limit(four, None), 1 << 20, "a node that knows no cluster version yet keeps to 1 MiB");
    assert_eq!(batch_limit(lotse_record::DEFAULT_MAX_BATCH_LEN, Some(KAFKA_SINCE)), 1_048_592);
    assert_eq!(batch_limit(64 << 20, Some(KAFKA_SINCE)), 16_711_680, "never past a frame less its headroom");
    assert_eq!(*MAX_BATCH_BYTES_RANGE.end(), 16_711_680);
    assert!(*MAX_BATCH_BYTES_RANGE.end() < lotse_record::BATCH_LEN_CEILING, "readers take more than any limit");
}
