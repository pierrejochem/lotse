use super::*;

/// The abort of a next transaction that arrives while the decision before it is carried out: the one place
/// `EndTxn` version 5 leaves Kafka's table (ADR 0155). Only an abort, only at the current epoch.
#[test]
fn only_an_abort_at_the_current_epoch_waits_for_a_decision_being_carried_out() {
    for phase in [Phase::PrepareCommit, Phase::PrepareAbort] {
        let meta = TxnMeta {
            producer_id: 7,
            epoch: 3,
            phase,
            timeout_ms: 1000,
            partitions: BTreeSet::new(),
            offsets: Default::default(),
            same_epoch: false,
            decisions: 0,
            prev_producer_id: 7,
            last_epoch: Some(2),
            offset_groups: None,
        };
        let step = |epoch, commit| end_step_v2(Some(&meta), false, 7, epoch, commit);
        assert_eq!(step(3, false), EndStep::Refuse(TxnRefusal::Concurrent), "{phase:?}: an abort");
        assert_eq!(step(3, true), EndStep::Refuse(TxnRefusal::Fenced), "{phase:?}: a commit");
        assert_eq!(step(1, false), EndStep::Refuse(TxnRefusal::Fenced), "{phase:?}: an older epoch");
    }
}
