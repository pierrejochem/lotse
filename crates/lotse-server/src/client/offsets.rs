//! `ListOffsets` (ADR 0059): where a partition starts, where a reader's view
//! of it ends, and where a point in time falls in it.
//!
//! The leader answers, as for `Fetch`, with the same bounds: the log start,
//! the high watermark and, for read_committed, the last stable offset. A
//! follower answers a request that allows it with its own, which may lag,
//! unless it lags too far (ADR 0116). A time is found through the segments' newest timestamps, which
//! the log keeps anyway, and a scan of batch headers from the first segment
//! that may hold it; there is no time index.

use std::collections::BTreeMap;
use std::sync::Arc;

use lotse_log::Log;
use lotse_proto::{
    ErrorCode, ListOffsetsPartitionResponse, ListOffsetsRequest, ListOffsetsResourceResponse, ListOffsetsResponse,
    Response, isolation, list_offsets,
};
use lotse_raft::Role;
use lotse_record::{BATCH_LEN_CEILING, Batch, BatchKind, HEADER_LEN};
use lotse_rt::{Disk, Runtime};

use super::{Clients, ClusterView, Outbox, hint};
use crate::replica::{Error, Replica, StateMachine};
use crate::wire::GroupId;

/// Bytes read from the log at a time while looking for a timestamp.
const SCAN_BYTES: usize = 1 << 20;

impl Clients {
    pub(super) async fn list_offsets<R: Runtime, S: StateMachine>(
        &mut self,
        outbox: Arc<Outbox>,
        id: u32,
        req: ListOffsetsRequest,
        view: &ClusterView<'_>,
        groups: &BTreeMap<GroupId, Replica<R, S>>,
    ) -> Result<(), Error> {
        let mut response = ListOffsetsResponse { resources: Vec::new() };
        for res in req.resources {
            let mut partitions = Vec::new();
            for p in res.partitions {
                let mut out = ListOffsetsPartitionResponse {
                    partition: p.partition,
                    error: ErrorCode::NONE,
                    offset: 0,
                    timestamp: -1,
                    leader_hint: None,
                };
                let group = view.stream_group_of(res.resource_id, p.partition);
                let follower_ok = req.allow_follower && group.is_some_and(|g| !view.lagging.contains(&g));
                match group.and_then(|g| groups.get(&g)) {
                    None => out.error = view.absent(res.resource_id, group),
                    Some(replica) if replica.raft_ref().role() != Role::Leader && !follower_ok => {
                        out.error = ErrorCode::NOT_LEADER;
                        out.leader_hint = hint(replica.raft_ref());
                    }
                    Some(_) if p.timestamp < list_offsets::EARLIEST => out.error = ErrorCode::INVALID_REQUEST,
                    Some(replica) => {
                        // The same bounds as `Fetch`.
                        let end = replica.readable_end(req.isolation == isolation::COMMITTED);
                        let start = replica.log_start();
                        match p.timestamp {
                            list_offsets::EARLIEST => out.offset = start,
                            list_offsets::LATEST => out.offset = end,
                            at => match by_time(replica.log(), start, at, end).await? {
                                Some((offset, timestamp)) => (out.offset, out.timestamp) = (offset, timestamp),
                                None => out.offset = end,
                            },
                        }
                    }
                }
                partitions.push(out);
            }
            response.resources.push(ListOffsetsResourceResponse { resource_id: res.resource_id, partitions });
        }
        outbox.push(id, &Response::ListOffsets(response));
        Ok(())
    }
}

/// The first data batch below `end` whose newest record is at or after `at`:
/// its first offset and that record's timestamp. Segments whose newest
/// record is older are skipped whole, and within a segment the search
/// starts where its index says every batch before is older (ADR 0094).
/// Nothing below `start`, the log start a reader sees, counts: a batch a
/// logical start cuts through (ADR 0161) counts by its records from
/// `start` on, and is named by `start`.
pub(crate) async fn by_time<D: Disk>(log: &Log<D>, start: u64, at: i64, end: u64) -> Result<Option<(u64, i64)>, Error> {
    let found = time_scan(log, start, at, end, |batch| {
        if batch.base_offset() >= start {
            return Ok(Some((batch.base_offset(), batch.max_timestamp())));
        }
        let newest = batch.records()?.into_iter().filter(|r| r.offset >= start).map(|r| r.timestamp).max();
        Ok(newest.filter(|t| *t >= at).map(|t| (start, t)))
    })
    .await?;
    Ok(found.map(|(offset, timestamp, _)| (offset, timestamp)))
}

/// Kafka's answer to a time (`LogSegment.findOffsetByTimestamp`): the first
/// record below `end` at or after `at`, its offset and timestamp and its
/// batch's term. The batch [`by_time`] finds may begin with older records,
/// which Kafka passes over; one whose newer records compaction removed
/// answers nothing, and the search goes on.
pub(crate) async fn record_by_time<D: Disk>(
    log: &Log<D>,
    start: u64,
    at: i64,
    end: u64,
) -> Result<Option<(u64, i64, u64)>, Error> {
    time_scan(log, start, at, end, |batch| {
        Ok(batch
            .records()?
            .into_iter()
            .find(|r| r.timestamp >= at && r.offset >= start)
            .map(|r| (r.offset, r.timestamp)))
    })
    .await
}

/// The first data batch below `end` whose newest record is at or after `at`
/// and for which `pick` gives an offset and timestamp, with the batch's term.
async fn time_scan<D: Disk>(
    log: &Log<D>,
    start: u64,
    at: i64,
    end: u64,
    pick: impl Fn(&Batch) -> Result<Option<(u64, i64)>, Error>,
) -> Result<Option<(u64, i64, u64)>, Error> {
    let candidates: Vec<_> =
        log.segments().filter(|s| s.max_timestamp >= at && s.next_offset > start && s.base_offset < end).collect();
    for seg in candidates {
        let from = log.time_search_start(seg.base_offset, at).unwrap_or(seg.base_offset);
        let mut offset = from.max(start);
        while offset < seg.next_offset.min(end) {
            let mut bytes = log.read(offset, SCAN_BYTES).await?;
            if bytes.is_empty() {
                break;
            }
            while !bytes.is_empty() {
                let (batch, rest) = Batch::parse(&bytes)?;
                let first = batch.base_offset();
                if first >= end {
                    return Ok(None);
                }
                let readable = !batch.attributes().control
                    && matches!(batch.attributes().kind, BatchKind::Data | BatchKind::DeadLetter);
                if readable
                    && batch.next_offset() > start
                    && batch.max_timestamp() >= at
                    && let Some((offset, timestamp)) = pick(&batch)?
                {
                    return Ok(Some((offset, timestamp, batch.term())));
                }
                offset = batch.next_offset();
                bytes = rest;
            }
        }
    }
    Ok(None)
}

/// Kafka's `ListOffsets` with `MAX_TIMESTAMP` (KIP-734), answered by
/// Kafka's own rule: the batch that set the newest timestamp of the
/// segment whose newest timestamp is the largest (the first such segment),
/// and in it the first record with that timestamp: its offset, the
/// timestamp and the batch's term. Kafka keeps that segment's
/// `maxTimestampSoFar` and its offset; Lotse finds the batch through the
/// segment's sparse index, whose entries carry the newest timestamp before
/// them (ADR 0094), so the search reads at most one index interval and one
/// batch, however large the log. As in Kafka a transaction marker can set
/// the timestamp, and is then the answer (a consumer passes over it); a
/// batch at or past `end`, which the reader may not fetch yet, or one whose
/// record compaction removed, gives none, as Kafka answers.
pub(crate) async fn by_max_time<D: Disk>(log: &Log<D>, start: u64, end: u64) -> Result<Option<(u64, i64, u64)>, Error> {
    Ok(max_time_scan(log, start, end).await?.0)
}

/// [`by_max_time`], and the bytes it read from the log.
async fn max_time_scan<D: Disk>(log: &Log<D>, start: u64, end: u64) -> Result<(Option<(u64, i64, u64)>, usize), Error> {
    let newest = log
        .segments()
        .filter(|s| s.next_offset > start && s.base_offset < end && s.max_timestamp != i64::MIN)
        .max_by_key(|s| (s.max_timestamp, std::cmp::Reverse(s.base_offset)));
    let Some(seg) = newest else { return Ok((None, 0)) };
    let at = seg.max_timestamp;
    let interval = usize::try_from(log.index_interval_bytes()).unwrap_or(usize::MAX).max(HEADER_LEN);
    // The batch lies before the index entry after the one the search starts
    // at: within an interval and a batch. A start the log's start cut
    // past may have dropped it; the bound holds then too.
    let limit = interval.saturating_add(BATCH_LEN_CEILING);
    let mut offset = log.time_search_start(seg.base_offset, at).unwrap_or(seg.base_offset).max(start);
    let (mut read, mut scanned) = (0usize, 0usize);
    while offset < seg.next_offset && scanned <= limit {
        let mut bytes = log.read(offset, interval).await?;
        read += bytes.len();
        if bytes.is_empty() {
            break;
        }
        while !bytes.is_empty() {
            let (batch, rest) = Batch::parse(&bytes)?;
            if batch.base_offset() >= seg.next_offset {
                return Ok((None, read));
            }
            if batch.max_timestamp() >= at {
                return Ok((found(&batch, start, at, end)?, read));
            }
            scanned += batch.len();
            offset = batch.next_offset();
            bytes = rest;
        }
    }
    Ok((None, read))
}

/// The answer from the batch that set the timestamp `at`; none when that
/// lies below `start`, which a reader no longer sees (ADR 0161).
fn found(batch: &Batch, start: u64, at: i64, end: u64) -> Result<Option<(u64, i64, u64)>, Error> {
    if batch.base_offset() >= end || batch.next_offset() <= start {
        return Ok(None);
    }
    let data =
        !batch.attributes().control && matches!(batch.attributes().kind, BatchKind::Data | BatchKind::DeadLetter);
    if !data {
        return Ok(Some((batch.base_offset(), at, batch.term())));
    }
    let first = batch.records()?.into_iter().find(|r| r.timestamp == at);
    Ok(first.filter(|r| r.offset >= start).map(|r| (r.offset, at, batch.term())))
}

#[cfg(test)]
mod tests;
