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
use lotse_record::{Batch, BatchKind};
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
                        let hw = replica.raft_ref().commit();
                        let lso = replica.txns().last_stable_offset(replica.applied()).min(hw);
                        let end = if req.isolation == isolation::COMMITTED { lso } else { hw };
                        let start = replica.log().start_offset();
                        match p.timestamp {
                            list_offsets::EARLIEST => out.offset = start,
                            list_offsets::LATEST => out.offset = end,
                            at => match by_time(replica.log(), at, end).await? {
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
pub(crate) async fn by_time<D: Disk>(log: &Log<D>, at: i64, end: u64) -> Result<Option<(u64, i64)>, Error> {
    let start = log.start_offset();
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
                if readable && first >= start && batch.max_timestamp() >= at {
                    return Ok(Some((first, batch.max_timestamp())));
                }
                offset = batch.next_offset();
                bytes = rest;
            }
        }
    }
    Ok(None)
}

/// The record with the largest timestamp among the data batches from the
/// log's start up to `end`, the first of them where several share it: its
/// offset, its timestamp and its batch's term. For Kafka's `ListOffsets`
/// with `MAX_TIMESTAMP` (KIP-734), which Kafka answers by record. Segments
/// are read from the one with the newest timestamp on, and one whose newest
/// timestamp is not above what was found is not read.
pub(crate) async fn by_max_time<D: Disk>(log: &Log<D>, end: u64) -> Result<Option<(u64, i64, u64)>, Error> {
    let start = log.start_offset();
    let mut candidates: Vec<_> = log.segments().filter(|s| s.next_offset > start && s.base_offset < end).collect();
    // Newest first; of equal ones the earlier, whose records come first.
    candidates.sort_by_key(|s| (std::cmp::Reverse(s.max_timestamp), s.base_offset));
    let mut best: Option<Batch> = None;
    for seg in candidates {
        // Every segment after this one is older, or as new and later.
        if best.as_ref().is_some_and(|b| (b.max_timestamp(), seg.base_offset) > (seg.max_timestamp, b.base_offset())) {
            break;
        }
        let mut offset = seg.base_offset.max(start);
        'segment: while offset < seg.next_offset.min(end) {
            let mut bytes = log.read(offset, SCAN_BYTES).await?;
            if bytes.is_empty() {
                break;
            }
            while !bytes.is_empty() {
                let (batch, rest) = Batch::parse(&bytes)?;
                if batch.base_offset() >= end || batch.base_offset() >= seg.next_offset {
                    break 'segment;
                }
                let readable = !batch.attributes().control
                    && matches!(batch.attributes().kind, BatchKind::Data | BatchKind::DeadLetter);
                let newer = |b: &Batch| {
                    batch.max_timestamp() > b.max_timestamp()
                        || (batch.max_timestamp() == b.max_timestamp() && batch.base_offset() < b.base_offset())
                };
                if readable && batch.record_count() > 0 && best.as_ref().is_none_or(newer) {
                    best = Some(batch.clone());
                }
                offset = batch.next_offset();
                bytes = rest;
            }
        }
    }
    let Some(batch) = best else { return Ok(None) };
    let max = batch.max_timestamp();
    let at = batch.records()?.into_iter().find(|r| r.timestamp == max).map_or(batch.base_offset(), |r| r.offset);
    Ok(Some((at, max, batch.term())))
}
