use bytes::{Bytes, BytesMut};
use lotse_log::{Log, LogConfig};
use lotse_record::{BatchBuilder, BatchOptions};
use lotse_sim::Sim;

use super::*;

/// A data batch at `offset` in term 1 with one record per timestamp.
fn batch(offset: u64, timestamps: &[i64]) -> Bytes {
    let mut b = BatchBuilder::new(BatchOptions::default());
    for ts in timestamps {
        b.push(*ts, None, Some(b"value"), &[]);
    }
    let mut owned = BytesMut::from(&b.finish().unwrap()[..]);
    lotse_record::stamp(&mut owned, offset, 1).unwrap();
    owned.freeze()
}

const INTERVAL: u64 = 256;

/// A log of three segments of about 16 KiB: batch timestamps rise to 50,000 in the middle of the second segment,
/// whose record 1 of 2 carries it, and stay below it after.
async fn log(rt: &lotse_sim::SimRuntime) -> (Log<lotse_sim::SimRuntime>, u64) {
    let config = LogConfig { segment_bytes: 16 * 1024, index_interval_bytes: INTERVAL };
    let mut log = Log::open(rt.clone(), "max", config).await.unwrap();
    let mut peak = 0;
    for i in 0..600u64 {
        let offset = log.next_offset();
        let ts = if i == 300 {
            peak = offset;
            log.append(batch(offset, &[40_000, 50_000, 45_000])).await.unwrap();
            continue;
        } else {
            i as i64 * 10
        };
        log.append(batch(offset, &[ts])).await.unwrap();
    }
    assert!(log.segment_count() >= 3, "{}", log.segment_count());
    (log, peak)
}

#[test]
fn the_largest_timestamp_is_found_within_one_index_interval() {
    Sim::new(80).run(|rt| async move {
        let (log, peak) = log(&rt).await;
        let end = log.next_offset();
        let (found, read) = max_time_scan(&log, log.start_offset(), end).await.unwrap();
        assert_eq!(found, Some((peak + 1, 50_000, 1)), "the record that carries it");
        let batch_len = batch(0, &[0]).len();
        assert!(
            read <= 2 * INTERVAL as usize + 3 * batch_len,
            "read {read} bytes of a {} byte log: more than an index interval",
            log.size_bytes()
        );
    });
}

#[test]
fn a_largest_timestamp_past_the_reader_s_end_is_none() {
    Sim::new(81).run(|rt| async move {
        let (log, peak) = log(&rt).await;
        // Kafka answers only below what the reader may fetch.
        assert_eq!(max_time_scan(&log, log.start_offset(), peak).await.unwrap().0, None);
        assert_eq!(max_time_scan(&log, log.start_offset(), peak + 1).await.unwrap().0.map(|f| f.0), Some(peak + 1));
    });
}

#[test]
fn a_time_finds_its_record_where_the_native_answer_finds_its_batch() {
    Sim::new(82).run(|rt| async move {
        let config = LogConfig { segment_bytes: 16 * 1024, index_interval_bytes: INTERVAL };
        let mut log = Log::open(rt.clone(), "time", config).await.unwrap();
        let a = log.next_offset();
        log.append(batch(a, &[1_000, 1_005, 1_010])).await.unwrap();
        let b = log.next_offset();
        log.append(batch(b, &[2_500, 3_000])).await.unwrap();
        let c = log.next_offset();
        log.append(batch(c, &[2_000])).await.unwrap();
        let end = log.next_offset();
        // The native answer: the batch, with its newest timestamp (ADR 0059).
        assert_eq!(by_time(&log, log.start_offset(), 1_003, end).await.unwrap(), Some((a, 1_010)));
        // Kafka's: the record (ADR 0150), with its batch's term.
        assert_eq!(record_by_time(&log, log.start_offset(), 1_003, end).await.unwrap(), Some((a + 1, 1_005, 1)));
        assert_eq!(record_by_time(&log, log.start_offset(), 1_000, end).await.unwrap(), Some((a, 1_000, 1)));
        assert_eq!(record_by_time(&log, log.start_offset(), 2_700, end).await.unwrap(), Some((b + 1, 3_000, 1)));
        assert_eq!(record_by_time(&log, log.start_offset(), 3_001, end).await.unwrap(), None);
        // Only below the reader's end.
        assert_eq!(record_by_time(&log, log.start_offset(), 2_700, b).await.unwrap(), None);
    });
}

#[test]
fn a_time_below_a_logical_start_finds_nothing_there() {
    Sim::new(83).run(|rt| async move {
        let config = LogConfig { segment_bytes: 16 * 1024, index_interval_bytes: INTERVAL };
        let mut log = Log::open(rt.clone(), "start", config).await.unwrap();
        let a = log.next_offset();
        log.append(batch(a, &[1_000, 1_005, 1_010])).await.unwrap();
        let b = log.next_offset();
        log.append(batch(b, &[2_500, 3_000])).await.unwrap();
        let end = log.next_offset();
        // A logical start inside the first batch (ADR 0161): its first two
        // records are gone for readers.
        let start = a + 2;
        assert_eq!(record_by_time(&log, start, 0, end).await.unwrap(), Some((a + 2, 1_010, 1)));
        assert_eq!(by_time(&log, start, 1_003, end).await.unwrap(), Some((start, 1_010)), "named by the start");
        // Past the start's batch, the second batch.
        let start = b + 1;
        assert_eq!(record_by_time(&log, start, 0, end).await.unwrap(), Some((b + 1, 3_000, 1)));
        assert_eq!(by_time(&log, start, 2_600, end).await.unwrap(), Some((start, 3_000)));
        assert_eq!(by_time(&log, start, 3_001, end).await.unwrap(), None);
        // The newest timestamp of all lies below the start: none, as no
        // reader can fetch it.
        let peak = b + 1;
        assert_eq!(max_time_scan(&log, peak + 1, end).await.unwrap().0, None);
        assert_eq!(max_time_scan(&log, peak, end).await.unwrap().0.map(|f| f.0), Some(peak));
    });
}
