//! Kafka's v2 record batch and Lotse's batch, translated into each other by rewriting the header alone.
//!
//! Lotse's records are encoded exactly as Kafka v2 records are; only the header around them differs:
//!
//! ```text
//! Kafka (61 bytes, big-endian)            Lotse (65 bytes, little-endian)
//!  0  8  base offset                       0  8  base offset
//!  8  4  batch length                      8  4  batch length
//! 12  4  partition leader epoch (i32)     12  8  term (u64)
//! 16  1  magic = 2                        20  1  magic = 1
//! 17  4  CRC32C over 21..end              21  4  CRC32C over 25..end
//! 21 40  attributes, last offset delta,   25 40  the same fields, in the same order and widths
//!        base and max timestamp, producer
//!        id, epoch, base sequence, count
//! 61     records                          65     records
//! ```
//!
//! Both CRCs cover the same 40 header bytes followed by the record block, so the CRC under the other
//! header follows from the old CRC, the two headers and the block's length ([`crc_with_header`]): a
//! fetch answers without reading, decompressing or decoding a record.
//!
//! The 40 bytes differ in byte order and in a few values: Lotse's producer id 0 (no producer) is Kafka's
//! −1, and so are the epoch and base sequence of a batch without one; attributes keep the codec (under
//! Kafka's codes), the transactional and control flags and the compacted flag, which is Kafka's delete
//! horizon flag, and the timestamp type is always create time. A Lotse batch that is not plain data (a
//! queue's acks, a Raft entry, a producer expiration) becomes a Kafka batch without records that spans the
//! same offsets, so a Kafka consumer moves past it. A transaction marker becomes Kafka's control batch with
//! Kafka's control record, which Lotse writes in its own byte order ([`marker_record`]).

use bytes::{BufMut, Bytes, BytesMut};
use lotse_record::{Attributes, Batch, BatchKind, Compression, HEADER_LEN, LEN_PREFIX, MAGIC};

/// Length of Kafka's v2 batch header: everything before the first record.
pub const KAFKA_HEADER_LEN: usize = 61;

/// Kafka's batch format version this module reads and writes.
const KAFKA_MAGIC: i8 = 2;
/// Where Kafka's CRC sits; the bytes it covers start right after it.
const KAFKA_CRC_AT: usize = 17;
const KAFKA_COVERED_AT: usize = KAFKA_CRC_AT + 4;
/// Where Lotse's CRC sits; the bytes it covers start right after it.
const LOTSE_CRC_AT: usize = 21;
const LOTSE_COVERED_AT: usize = LOTSE_CRC_AT + 4;
/// The header bytes both CRCs cover: attributes to record count.
const COVERED: usize = 40;

// Kafka's attribute bits beside the codec.
const KAFKA_LOG_APPEND_TIME: u16 = 1 << 3;
const KAFKA_TRANSACTIONAL: u16 = 1 << 4;
const KAFKA_CONTROL: u16 = 1 << 5;
const KAFKA_DELETE_HORIZON: u16 = 1 << 6;

/// Why a Kafka batch cannot become a Lotse batch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BatchError {
    /// Fewer bytes than a header, or than the batch length says.
    #[error("the batch is truncated")]
    Truncated,
    /// Not a v2 batch; Kafka clients since 0.11 write v2.
    #[error("batch format {0} is not supported; only format 2 is")]
    Magic(i8),
    /// The stored CRC does not match the bytes.
    #[error("the batch's CRC does not match its bytes")]
    Checksum,
    /// Producer id 0, which Lotse never hands out: a client that is not idempotent sends −1.
    #[error("producer id 0 is not a producer Lotse handed out")]
    ProducerIdZero,
    /// A Kafka compression code Lotse does not store.
    #[error("compression code {0} is not supported")]
    Compression(u8),
    /// The header holds a value a producer's batch cannot have.
    #[error("malformed batch: {0}")]
    Malformed(&'static str),
}

/// Kafka's compression code for each Lotse codec: the one place the mapping lives ([`lotse_codec`] reads it
/// backwards). A new codec in `lotse_record` fails to compile here until it has its code.
fn kafka_codec(compression: Compression) -> u8 {
    match compression {
        Compression::None => 0,
        Compression::Gzip => 1,
        Compression::Snappy => 2,
        Compression::Lz4 => 3,
        Compression::Zstd => 4,
    }
}

/// Every codec Lotse stores. Kept beside [`kafka_codec`], whose exhaustive match fails to compile for a codec
/// without a code; a test checks that this list names every codec that has one.
const ALL_CODECS: [Compression; 5] =
    [Compression::None, Compression::Gzip, Compression::Snappy, Compression::Lz4, Compression::Zstd];

/// The Lotse codec for a Kafka compression code, if Lotse stores it.
fn lotse_codec(code: u8) -> Option<Compression> {
    ALL_CODECS.into_iter().find(|&c| kafka_codec(c) == code)
}

/// Writes `batch` as a Kafka v2 batch to `out`: the header rewritten, the record block appended as stored.
///
/// The leader epoch is the term, at most `i32::MAX`. A batch that is not plain data becomes a Kafka batch
/// with no records that keeps its base offset, last offset delta, timestamps and term. A transaction marker
/// keeps its producer and its transactional and control flags and holds Kafka's control record
/// ([`marker_record`]); a marker whose record cannot be read is an error, and nothing is written.
pub fn to_kafka(batch: &Batch, out: &mut BytesMut) -> Result<(), BatchError> {
    let bytes = batch.as_bytes();
    let attributes = batch.attributes();
    let data = attributes.kind == BatchKind::Data && !attributes.control;
    let marker = attributes.kind == BatchKind::Data && attributes.control && attributes.transactional;

    let kafka_attributes = if data {
        let mut bits = u16::from(kafka_codec(attributes.compression));
        if attributes.transactional {
            bits |= KAFKA_TRANSACTIONAL;
        }
        if batch.is_compacted() {
            bits |= KAFKA_DELETE_HORIZON;
        }
        bits
    } else if marker {
        KAFKA_TRANSACTIONAL | KAFKA_CONTROL
    } else {
        0
    };
    let producer = (data || marker) && batch.producer_id() != 0;
    let (producer_id, epoch, sequence) = if producer {
        (
            i64::try_from(batch.producer_id()).unwrap_or(i64::MAX),
            i16::try_from(batch.producer_epoch()).unwrap_or(i16::MAX),
            batch.base_sequence(),
        )
    } else {
        (-1, -1, -1)
    };
    let marker_block = if marker { Some(marker_record(batch)?) } else { None };
    let count = match (data, &marker_block) {
        (true, _) => batch.record_count(),
        (false, Some(_)) => 1,
        (false, None) => 0,
    };

    let mut header = [0u8; COVERED];
    header[0..2].copy_from_slice(&kafka_attributes.to_be_bytes());
    header[2..6].copy_from_slice(&batch.last_offset_delta().to_be_bytes());
    header[6..14].copy_from_slice(&batch.base_timestamp().to_be_bytes());
    header[14..22].copy_from_slice(&batch.max_timestamp().to_be_bytes());
    header[22..30].copy_from_slice(&producer_id.to_be_bytes());
    header[30..32].copy_from_slice(&epoch.to_be_bytes());
    header[32..36].copy_from_slice(&sequence.to_be_bytes());
    header[36..40].copy_from_slice(&count.to_be_bytes());

    let block: &[u8] = match &marker_block {
        Some(record) => record,
        None if data => &bytes[HEADER_LEN..],
        None => &[],
    };
    let crc = if data {
        let old: &[u8; COVERED] = bytes[LOTSE_COVERED_AT..HEADER_LEN].try_into().expect("a parsed batch has a header");
        crc_with_header(batch.crc(), old, &header, block.len())
    } else {
        // A new block, or none: computed over what is written.
        crc32c::crc32c_append(crc32c::crc32c(&header), block)
    };

    out.reserve(KAFKA_HEADER_LEN + block.len());
    out.put_i64(i64::try_from(batch.base_offset()).unwrap_or(i64::MAX));
    // A Lotse batch is at most 16 MiB (`BATCH_LEN_CEILING`), so its Kafka length fits an i32.
    out.put_i32((KAFKA_HEADER_LEN - LEN_PREFIX + block.len()) as i32);
    out.put_i32(i32::try_from(batch.term()).unwrap_or(i32::MAX));
    out.put_i8(KAFKA_MAGIC);
    out.put_u32(crc);
    out.put_slice(&header);
    out.put_slice(block);
    Ok(())
}

/// Length of Kafka's control record of a transaction marker: a 1-byte length, then 16 bytes.
const MARKER_RECORD_LEN: usize = 17;

/// Kafka's control record for the transaction marker `batch`, as Kafka's broker writes it: a v2 record at offset
/// and timestamp delta 0 without headers, its key Kafka's `ControlRecordType` (version 0 and type, 0 abort and
/// 1 commit, each an int16) and its value Kafka's `EndTransactionMarker` (version 0, an int16, and the
/// coordinator epoch, an int32, here 0: consumers do not read it), all big-endian; varints zigzag-encoded.
/// Either marker record version is read; version 1's decision (ADR 0155) is Lotse's alone and stays out.
fn marker_record(batch: &Batch) -> Result<[u8; MARKER_RECORD_LEN], BatchError> {
    let (marker, _) = lotse_record::control_marker(batch)
        .map_err(|_| BatchError::Malformed("a transaction marker without its record"))?;
    let ty = match marker {
        lotse_record::ControlType::Abort => 0,
        lotse_record::ControlType::Commit => 1,
    };
    Ok([
        16 << 1, // the record's length after this byte, 16
        0,       // attributes
        0,       // timestamp delta
        0,       // offset delta
        4 << 1,  // key length 4
        0,
        0,
        0,
        ty,
        6 << 1, // value length 6
        0,
        0,
        0,
        0,
        0,
        0,
        0, // no headers
    ])
}

/// One Kafka v2 batch, exactly, to one Lotse batch with the same records.
///
/// Base offset and term are left 0: the leader stamps them when it appends, so Kafka's base offset and
/// leader epoch are ignored. The CRC is checked, and Lotse's follows from it.
pub fn from_kafka(batch: Bytes) -> Result<Bytes, BatchError> {
    let b = &batch[..];
    if b.len() < KAFKA_HEADER_LEN {
        return Err(BatchError::Truncated);
    }
    let length = be_i32(b, 8);
    let total = usize::try_from(length).ok().and_then(|l| l.checked_add(LEN_PREFIX));
    let total = match total {
        Some(total) if total >= KAFKA_HEADER_LEN => total,
        _ => return Err(BatchError::Malformed("batch shorter than its header")),
    };
    if b.len() < total {
        return Err(BatchError::Truncated);
    }
    if b.len() > total {
        return Err(BatchError::Malformed("bytes after the batch"));
    }
    let magic = b[16] as i8;
    if magic != KAFKA_MAGIC {
        return Err(BatchError::Magic(magic));
    }
    let kafka_crc = be_u32(b, KAFKA_CRC_AT);
    if crc32c::crc32c(&b[KAFKA_COVERED_AT..]) != kafka_crc {
        return Err(BatchError::Checksum);
    }

    let bits = be_i16(b, 21) as u16;
    let code = (bits & 0b111) as u8;
    if bits & !(0b111 | KAFKA_LOG_APPEND_TIME | KAFKA_TRANSACTIONAL | KAFKA_CONTROL | KAFKA_DELETE_HORIZON) != 0 {
        return Err(BatchError::Malformed("reserved attribute bits set"));
    }
    // Only Kafka's log cleaner sets a delete horizon. Taken from a producer it would become Lotse's
    // compacted flag, which lets a batch span offsets it holds no records for.
    if bits & KAFKA_DELETE_HORIZON != 0 {
        return Err(BatchError::Malformed("a producer's batch has a delete horizon"));
    }
    let compression = lotse_codec(code).ok_or(BatchError::Compression(code))?;
    let attributes = Attributes {
        compression,
        transactional: bits & KAFKA_TRANSACTIONAL != 0,
        control: bits & KAFKA_CONTROL != 0,
        kind: BatchKind::Data,
    };

    let last_offset_delta =
        u32::try_from(be_i32(b, 23)).map_err(|_| BatchError::Malformed("negative last offset delta"))?;
    let (producer_id, epoch, sequence) = match be_i64(b, 43) {
        -1 => (0, 0, -1),
        0 => return Err(BatchError::ProducerIdZero),
        id if id < 0 => return Err(BatchError::Malformed("negative producer id")),
        id => {
            let epoch = u16::try_from(be_i16(b, 51)).map_err(|_| BatchError::Malformed("negative producer epoch"))?;
            (id as u64, epoch, be_i32(b, 53))
        }
    };
    let count = u32::try_from(be_i32(b, 57)).map_err(|_| BatchError::Malformed("negative record count"))?;

    let mut header = [0u8; COVERED];
    header[0..2].copy_from_slice(&attributes.to_bits().to_le_bytes());
    header[2..6].copy_from_slice(&last_offset_delta.to_le_bytes());
    header[6..14].copy_from_slice(&be_i64(b, 27).to_le_bytes());
    header[14..22].copy_from_slice(&be_i64(b, 35).to_le_bytes());
    header[22..30].copy_from_slice(&producer_id.to_le_bytes());
    header[30..32].copy_from_slice(&epoch.to_le_bytes());
    header[32..36].copy_from_slice(&sequence.to_le_bytes());
    header[36..40].copy_from_slice(&count.to_le_bytes());

    let block = &b[KAFKA_HEADER_LEN..];
    let old: &[u8; COVERED] = b[KAFKA_COVERED_AT..KAFKA_HEADER_LEN].try_into().expect("length checked above");
    let crc = crc_with_header(kafka_crc, old, &header, block.len());

    let mut out = BytesMut::with_capacity(HEADER_LEN + block.len());
    out.put_u64_le(0);
    out.put_u32_le((HEADER_LEN - LEN_PREFIX + block.len()) as u32);
    out.put_u64_le(0);
    out.put_u8(MAGIC);
    out.put_u32_le(crc);
    out.put_slice(&header);
    out.put_slice(block);
    Ok(out.freeze())
}

/// The CRC32C of `new ‖ R`, given the CRC32C of `old ‖ R` and `R`'s length, without reading `R`.
///
/// CRC32C is affine over inputs of equal length: `crc(a ⊕ b ⊕ c) = crc(a) ⊕ crc(b) ⊕ crc(c)`. With
/// `d = old ⊕ new`, `crc(new ‖ R) = crc(old ‖ R) ⊕ crc(d ‖ 0ⁿ) ⊕ crc(0⁴⁰ ‖ 0ⁿ)`. Appending `n` zero bytes
/// is a linear map `Mₙ` on a CRC plus `crc(0ⁿ)`, which the two terms share, so their sum is
/// `Mₙ(crc(d) ⊕ crc(0⁴⁰))`, which `crc32c_combine` computes in about `log n` steps.
pub(crate) fn crc_with_header(old_crc: u32, old: &[u8; 40], new: &[u8; 40], block_len: usize) -> u32 {
    let mut diff = [0u8; COVERED];
    for (d, (o, n)) in diff.iter_mut().zip(old.iter().zip(new)) {
        *d = o ^ n;
    }
    let header_delta = crc32c::crc32c(&diff) ^ crc32c::crc32c(&[0u8; COVERED]);
    old_crc ^ crc32c::crc32c_combine(header_delta, 0, block_len)
}

fn be_i16(b: &[u8], at: usize) -> i16 {
    i16::from_be_bytes([b[at], b[at + 1]])
}

fn be_i32(b: &[u8], at: usize) -> i32 {
    i32::from_be_bytes(b[at..at + 4].try_into().expect("four bytes"))
}

fn be_u32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().expect("four bytes"))
}

fn be_i64(b: &[u8], at: usize) -> i64 {
    i64::from_be_bytes(b[at..at + 8].try_into().expect("eight bytes"))
}

#[cfg(test)]
mod tests;
