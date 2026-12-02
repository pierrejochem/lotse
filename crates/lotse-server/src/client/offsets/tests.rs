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
        let (found, read) = max_time_scan(&log, end).await.unwrap();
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
        assert_eq!(max_time_scan(&log, peak).await.unwrap().0, None);
        assert_eq!(max_time_scan(&log, peak + 1).await.unwrap().0.map(|f| f.0), Some(peak + 1));
    });
}
