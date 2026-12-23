//! What a share group writes to its dead-letter topic: Kafka 4.4.0's
//! `ShareGroupDLQStateManager.topicProduceData` and
//! `ShareGroupDLQRecordFetcher` (KIP-1191), free of I/O.
//!
//! One record per offset, with headers that say where it comes from and why
//! it was given up, and without key and value unless the group copies
//! records (`errors.deadletterqueue.copy.record.enable`). The original
//! record's own headers and time are not copied, as in Kafka.

use std::collections::VecDeque;

use bytes::Bytes;
use lotse_record::{Batch, BatchBuilder, BatchOptions, Compression, Error, HEADER_LEN, Record};

use super::{Archive, ArchiveCause};

/// Kafka's `HEADER_DLQ_ERRORS_*`.
const TOPIC: &[u8] = b"__dlq.errors.topic";
const PARTITION: &[u8] = b"__dlq.errors.partition";
const OFFSET: &[u8] = b"__dlq.errors.offset";
const GROUP: &[u8] = b"__dlq.errors.group";
const DELIVERY_COUNT: &[u8] = b"__dlq.errors.delivery.count";
const MESSAGE: &[u8] = b"__dlq.errors.message";

impl ArchiveCause {
    /// What the message header says: Kafka's `CLIENT_REJECT` and
    /// `DELIVERY_COUNT_EXCEEDED`.
    fn message(self) -> &'static str {
        match self {
            ArchiveCause::Rejected => "Offset rejected by client.",
            ArchiveCause::DeliveryLimit => "Offset delivery count exceeded the threshold.",
        }
    }
}

/// The records to write for runs of offsets a share group gave up.
#[derive(Debug, Clone)]
pub(crate) struct Letters {
    /// The topic the records are of.
    pub(crate) topic: String,
    /// The partition they are of.
    pub(crate) partition: u32,
    /// The share group.
    pub(crate) group: String,
    /// Their offsets, how often they were delivered and why they are given up,
    /// in order; at least one run.
    pub(crate) archives: Vec<Archive>,
    /// The time of the write, which the records carry.
    pub(crate) timestamp_ms: i64,
    /// The longest batch the dead-letter topic takes.
    pub(crate) limit: usize,
    /// Where to copy key and value from; `None` for a group that does not
    /// copy.
    pub(crate) source: Option<Copied>,
}

/// What was read of the log to copy from.
#[derive(Debug, Clone)]
pub(crate) struct Copied {
    /// The log start: a batch may hold deleted records below it, which are
    /// not copied.
    pub(crate) log_start: u64,
    /// The log batches from the first offset on, empty where nothing is left
    /// to read.
    pub(crate) batches: Bytes,
}

impl Letters {
    /// The first offset to write.
    pub(crate) fn first(&self) -> i64 {
        self.archives.first().map_or(0, |a| a.first)
    }

    /// The next batch to write and the last offset it stands for: as many
    /// offsets as fit, and none past the end of what was read. An offset
    /// whose record is gone (compacted, deleted), or too long for the topic,
    /// is written without key and value.
    pub(crate) fn batch(&self) -> Result<(Bytes, i64), Error> {
        let mut through = self.first();
        let mut source = Source::new(self.source.as_ref(), through, self.limit);
        let end = source.end.unwrap_or(i64::MAX);
        let partition = self.partition.to_string();
        let mut b = BatchBuilder::new(BatchOptions::default());
        let offsets = self.archives.iter().flat_map(|a| (a.first..=a.last).map(move |o| (o, a)));
        for (offset, a) in offsets.take_while(|(o, _)| *o <= end) {
            let count = a.delivery_count.to_string();
            let at = offset.to_string();
            let headers: [(&[u8], Option<&[u8]>); 6] = [
                (TOPIC, Some(self.topic.as_bytes())),
                (PARTITION, Some(partition.as_bytes())),
                (OFFSET, Some(at.as_bytes())),
                (GROUP, Some(self.group.as_bytes())),
                (DELIVERY_COUNT, Some(count.as_bytes())),
                (MESSAGE, Some(a.cause.message().as_bytes())),
            ];
            let len = |key, value| {
                let mut alone = BatchBuilder::new(BatchOptions::default());
                alone.push(self.timestamp_ms, key, value, &headers);
                alone.encoded_len() - HEADER_LEN
            };
            let record = source.at(offset);
            let (mut key, mut value) = record.as_ref().map_or((None, None), |r| (r.key.as_deref(), r.value.as_deref()));
            let mut needs = len(key, value);
            if HEADER_LEN + needs > self.limit {
                (key, value) = (None, None);
                needs = len(key, value);
            }
            // Its place in the batch may take a few bytes more than alone.
            if !b.is_empty() && b.encoded_len() + needs + 4 > self.limit {
                break;
            }
            b.push(self.timestamp_ms, key, value, &headers);
            through = offset;
        }
        // One record alone may be over the limit: the topic's leader says so.
        let len = b.encoded_len();
        Ok((b.finish_within(len)?, through))
    }
}

/// The records of the log batches read, decoded one batch at a time as the
/// offsets reach it.
struct Source {
    batches: VecDeque<Batch>,
    records: VecDeque<Record>,
    /// The last offset the batches cover; `None` if they cover none of the
    /// offsets asked for, and nothing more is to be had.
    end: Option<i64>,
    log_start: u64,
    limit: usize,
}

impl Source {
    fn new(read: Option<&Copied>, first: i64, limit: usize) -> Source {
        let mut batches = VecDeque::new();
        let mut rest = read.map(|c| c.batches.clone()).unwrap_or_default();
        while !rest.is_empty() {
            // The log checked what it read.
            let Ok((b, next)) = Batch::parse(&rest) else { break };
            batches.push_back(b);
            rest = next;
        }
        let end = batches.back().map(|b| offset_of(b.last_offset())).filter(|end| *end >= first);
        let log_start = read.map_or(0, |c| c.log_start);
        Source { batches, records: VecDeque::new(), end, log_start, limit }
    }

    /// The record at `offset`; offsets are asked for in order.
    fn at(&mut self, offset: i64) -> Option<Record> {
        while self.batches.front().is_some_and(|b| offset_of(b.base_offset()) <= offset) {
            let b = self.batches.pop_front().expect("looked at");
            if offset_of(b.last_offset()) >= offset {
                self.records = records(&b, self.limit).into();
                self.records.retain(|r| r.offset >= self.log_start);
            }
        }
        while self.records.front().is_some_and(|r| offset_of(r.offset) < offset) {
            self.records.pop_front();
        }
        if self.records.front().is_some_and(|r| offset_of(r.offset) == offset) {
            self.records.pop_front()
        } else {
            None
        }
    }
}

/// The records of `b`, none where there is nothing to copy: a control batch,
/// one that does not decode, and a compressed one that holds more than a
/// batch of the dead-letter topic may, which Kafka leaves out too, whatever
/// the size of each record.
fn records(b: &Batch, limit: usize) -> Vec<Record> {
    let a = b.attributes();
    if a.control {
        return Vec::new();
    }
    match b.record_block() {
        Ok(block) if a.compression == Compression::None || block.len() <= limit => {
            b.records_in(block).unwrap_or_default()
        }
        _ => Vec::new(),
    }
}

fn offset_of(o: u64) -> i64 {
    i64::try_from(o).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
