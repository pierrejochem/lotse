//! Kafka's primitive types: readers, writers and the traits every message implements.
//!
//! Integers and floats are big-endian. Varints are ZigZag-encoded, seven bits a byte, least significant group
//! first; unsigned varints are the same without ZigZag. A version of a message is *flexible* when it is at or
//! above the message's `flexibleVersions`: strings, bytes and arrays then carry their length as an unsigned
//! varint of the length plus one (0 meaning null), and every struct ends with its tagged fields.

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// A message or struct that Kafka's wire format can carry.
pub trait Encode {
    /// Appends the value as `version` writes it.
    fn encode(&self, out: &mut BytesMut, version: i16);
    /// The number of bytes [`Encode::encode`] appends at `version`.
    fn encoded_len(&self, version: i16) -> usize;
}

/// A message or struct read from Kafka's wire format.
pub trait Decode: Sized {
    /// Reads a value as `version` writes it, consuming exactly its bytes from `buf`.
    fn decode(buf: &mut Bytes, version: i16) -> Result<Self, WireError>;
}

/// Why bytes could not be read as a Kafka message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    /// The bytes end before the value does.
    #[error("the message ends before its last field")]
    Truncated,
    /// The bytes do not form a valid value; the text says which.
    #[error("invalid message: {0}")]
    Invalid(&'static str),
    /// The message has no such version.
    #[error("API key {api_key} has no version {version}")]
    UnsupportedVersion {
        /// The message's API key.
        api_key: i16,
        /// The version asked for.
        version: i16,
    },
}

/// The longest string, in bytes, that every version can carry: a version that is not flexible writes a string's
/// length as an int16.
pub const MAX_STRING: usize = i16::MAX as usize;

/// `s`, cut at a character boundary to at most [`MAX_STRING`] bytes. Strings a broker puts into an answer (error
/// messages, names it did not take from the request) go through it: a longer one would be written with a wrong
/// length by a version that is not flexible.
pub fn fit(mut s: String) -> String {
    if s.len() > MAX_STRING {
        let mut at = MAX_STRING;
        while !s.is_char_boundary(at) {
            at -= 1;
        }
        s.truncate(at);
    }
    s
}

fn need(buf: &Bytes, n: usize) -> Result<(), WireError> {
    if buf.remaining() < n { Err(WireError::Truncated) } else { Ok(()) }
}

/// Writes an int8.
pub fn put_i8(out: &mut BytesMut, v: i8) {
    out.put_i8(v);
}
/// Reads an int8.
pub fn get_i8(buf: &mut Bytes) -> Result<i8, WireError> {
    need(buf, 1)?;
    Ok(buf.get_i8())
}
/// Writes an int16.
pub fn put_i16(out: &mut BytesMut, v: i16) {
    out.put_i16(v);
}
/// Reads an int16.
pub fn get_i16(buf: &mut Bytes) -> Result<i16, WireError> {
    need(buf, 2)?;
    Ok(buf.get_i16())
}
/// Writes an int32.
pub fn put_i32(out: &mut BytesMut, v: i32) {
    out.put_i32(v);
}
/// Reads an int32.
pub fn get_i32(buf: &mut Bytes) -> Result<i32, WireError> {
    need(buf, 4)?;
    Ok(buf.get_i32())
}
/// Writes an int64.
pub fn put_i64(out: &mut BytesMut, v: i64) {
    out.put_i64(v);
}
/// Reads an int64.
pub fn get_i64(buf: &mut Bytes) -> Result<i64, WireError> {
    need(buf, 8)?;
    Ok(buf.get_i64())
}
/// Writes a uint16.
pub fn put_u16(out: &mut BytesMut, v: u16) {
    out.put_u16(v);
}
/// Reads a uint16.
pub fn get_u16(buf: &mut Bytes) -> Result<u16, WireError> {
    need(buf, 2)?;
    Ok(buf.get_u16())
}
/// Writes a float64.
pub fn put_f64(out: &mut BytesMut, v: f64) {
    out.put_f64(v);
}
/// Reads a float64.
pub fn get_f64(buf: &mut Bytes) -> Result<f64, WireError> {
    need(buf, 8)?;
    Ok(buf.get_f64())
}
/// Writes a bool as one byte, 1 or 0.
pub fn put_bool(out: &mut BytesMut, v: bool) {
    out.put_u8(u8::from(v));
}
/// Reads a bool; any byte but 0 is true, as in Kafka.
pub fn get_bool(buf: &mut Bytes) -> Result<bool, WireError> {
    need(buf, 1)?;
    Ok(buf.get_u8() != 0)
}
/// Writes a UUID: its 16 bytes, most significant first.
pub fn put_uuid(out: &mut BytesMut, v: &[u8; 16]) {
    out.put_slice(v);
}
/// Reads a UUID.
pub fn get_uuid(buf: &mut Bytes) -> Result<[u8; 16], WireError> {
    need(buf, 16)?;
    let mut v = [0; 16];
    buf.copy_to_slice(&mut v);
    Ok(v)
}

/// Writes an unsigned varint.
pub fn put_uvarint(out: &mut BytesMut, mut v: u32) {
    while v >= 0x80 {
        out.put_u8((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.put_u8(v as u8);
}
/// Reads an unsigned varint of at most 32 bits.
pub fn get_uvarint(buf: &mut Bytes) -> Result<u32, WireError> {
    let mut v = 0u32;
    for i in 0..5 {
        need(buf, 1)?;
        let b = buf.get_u8();
        if i == 4 && b > 0x0f {
            return Err(WireError::Invalid("varint longer than 32 bits"));
        }
        v |= u32::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            return Ok(v);
        }
    }
    unreachable!("the fifth byte either ends the varint or is refused")
}
/// The bytes of `v` as an unsigned varint.
pub fn uvarint_len(v: u32) -> usize {
    match v {
        0..0x80 => 1,
        0x80..0x4000 => 2,
        0x4000..0x20_0000 => 3,
        0x20_0000..0x1000_0000 => 4,
        _ => 5,
    }
}
fn put_uvarlong(out: &mut BytesMut, mut v: u64) {
    while v >= 0x80 {
        out.put_u8((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.put_u8(v as u8);
}
fn get_uvarlong(buf: &mut Bytes) -> Result<u64, WireError> {
    let mut v = 0u64;
    for i in 0..10 {
        need(buf, 1)?;
        let b = buf.get_u8();
        if i == 9 && b > 0x01 {
            return Err(WireError::Invalid("varlong longer than 64 bits"));
        }
        v |= u64::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            return Ok(v);
        }
    }
    unreachable!("the tenth byte either ends the varlong or is refused")
}
/// Writes a varint (ZigZag).
pub fn put_varint(out: &mut BytesMut, v: i32) {
    put_uvarint(out, ((v << 1) ^ (v >> 31)) as u32);
}
/// Reads a varint (ZigZag).
pub fn get_varint(buf: &mut Bytes) -> Result<i32, WireError> {
    let u = get_uvarint(buf)?;
    Ok((u >> 1) as i32 ^ -((u & 1) as i32))
}
/// Writes a varlong (ZigZag).
pub fn put_varlong(out: &mut BytesMut, v: i64) {
    put_uvarlong(out, ((v << 1) ^ (v >> 63)) as u64);
}
/// Reads a varlong (ZigZag).
pub fn get_varlong(buf: &mut Bytes) -> Result<i64, WireError> {
    let u = get_uvarlong(buf)?;
    Ok((u >> 1) as i64 ^ -((u & 1) as i64))
}

/// Writes an array's length, or null: int32 (-1 null), or compact in flexible versions.
pub fn put_array_len(out: &mut BytesMut, len: Option<usize>, flexible: bool) {
    put_len(out, len, flexible, true);
}
/// Reads an array's length, or null. A length larger than the bytes that remain is refused before anything is
/// allocated for it, as Kafka refuses it.
pub fn get_array_len(buf: &mut Bytes, flexible: bool) -> Result<Option<usize>, WireError> {
    let len = get_len(buf, flexible, true)?;
    match len {
        Some(n) if n > buf.remaining() => Err(WireError::Invalid("array longer than the message")),
        _ => Ok(len),
    }
}
/// The bytes of an array's length.
pub fn array_len_len(len: Option<usize>, flexible: bool) -> usize {
    len_len(len, flexible, true)
}

/// Writes a length prefix: int16 for strings and int32 otherwise, or the unsigned varint of the length plus one.
fn put_len(out: &mut BytesMut, len: Option<usize>, flexible: bool, wide: bool) {
    match (flexible, wide, len) {
        (true, _, None) => out.put_u8(0),
        (true, _, Some(n)) => put_uvarint(out, n as u32 + 1),
        (false, false, None) => out.put_i16(-1),
        (false, false, Some(n)) => {
            debug_assert!(n <= i16::MAX as usize, "a string of {n} bytes is longer than Kafka allows");
            out.put_i16(n as i16)
        }
        (false, true, None) => out.put_i32(-1),
        (false, true, Some(n)) => out.put_i32(n as i32),
    }
}
fn get_len(buf: &mut Bytes, flexible: bool, wide: bool) -> Result<Option<usize>, WireError> {
    let n = match (flexible, wide) {
        (true, _) => i64::from(get_uvarint(buf)?) - 1,
        (false, false) => i64::from(get_i16(buf)?),
        (false, true) => i64::from(get_i32(buf)?),
    };
    match n {
        -1 => Ok(None),
        n if n < 0 => Err(WireError::Invalid("negative length")),
        n => Ok(Some(n as usize)),
    }
}
fn len_len(len: Option<usize>, flexible: bool, wide: bool) -> usize {
    match (flexible, wide) {
        (true, _) => uvarint_len(len.map_or(0, |n| n as u32 + 1)),
        (false, false) => 2,
        (false, true) => 4,
    }
}
fn take(buf: &mut Bytes, len: Option<usize>) -> Result<Option<Bytes>, WireError> {
    match len {
        None => Ok(None),
        Some(n) => {
            need(buf, n)?;
            Ok(Some(buf.split_to(n)))
        }
    }
}
fn utf8(b: Option<Bytes>) -> Result<Option<String>, WireError> {
    b.map(|b| String::from_utf8(b.to_vec()).map_err(|_| WireError::Invalid("string is not UTF-8"))).transpose()
}
fn non_null<T>(v: Option<T>) -> Result<T, WireError> {
    v.ok_or(WireError::Invalid("null where the field is not nullable"))
}

fn put_str(out: &mut BytesMut, v: Option<&str>, flexible: bool) {
    put_len(out, v.map(str::len), flexible, false);
    if let Some(v) = v {
        out.put_slice(v.as_bytes());
    }
}
fn get_str(buf: &mut Bytes, flexible: bool) -> Result<Option<String>, WireError> {
    let len = get_len(buf, flexible, false)?;
    utf8(take(buf, len)?)
}
fn str_len(v: Option<&str>, flexible: bool) -> usize {
    len_len(v.map(str::len), flexible, false) + v.map_or(0, str::len)
}
fn put_raw(out: &mut BytesMut, v: Option<&[u8]>, flexible: bool) {
    put_len(out, v.map(<[u8]>::len), flexible, true);
    if let Some(v) = v {
        out.put_slice(v);
    }
}
fn get_raw(buf: &mut Bytes, flexible: bool) -> Result<Option<Bytes>, WireError> {
    let len = get_len(buf, flexible, true)?;
    take(buf, len)
}
fn raw_len(v: Option<&[u8]>, flexible: bool) -> usize {
    len_len(v.map(<[u8]>::len), flexible, true) + v.map_or(0, <[u8]>::len)
}

/// Writes a string with an int16 length.
pub fn put_string(out: &mut BytesMut, v: &str) {
    put_str(out, Some(v), false);
}
/// Reads a string with an int16 length; null is refused.
pub fn get_string(buf: &mut Bytes) -> Result<String, WireError> {
    non_null(get_str(buf, false)?)
}
/// Writes a nullable string with an int16 length (-1 null).
pub fn put_nullable_string(out: &mut BytesMut, v: Option<&str>) {
    put_str(out, v, false);
}
/// Reads a nullable string with an int16 length.
pub fn get_nullable_string(buf: &mut Bytes) -> Result<Option<String>, WireError> {
    get_str(buf, false)
}
/// Writes a compact string.
pub fn put_compact_string(out: &mut BytesMut, v: &str) {
    put_str(out, Some(v), true);
}
/// Reads a compact string; null is refused.
pub fn get_compact_string(buf: &mut Bytes) -> Result<String, WireError> {
    non_null(get_str(buf, true)?)
}
/// Writes a compact nullable string (0 null).
pub fn put_compact_nullable_string(out: &mut BytesMut, v: Option<&str>) {
    put_str(out, v, true);
}
/// Reads a compact nullable string.
pub fn get_compact_nullable_string(buf: &mut Bytes) -> Result<Option<String>, WireError> {
    get_str(buf, true)
}
/// Writes bytes with an int32 length.
pub fn put_bytes(out: &mut BytesMut, v: &[u8]) {
    put_raw(out, Some(v), false);
}
/// Reads bytes with an int32 length; null is refused.
pub fn get_bytes(buf: &mut Bytes) -> Result<Bytes, WireError> {
    non_null(get_raw(buf, false)?)
}
/// Writes nullable bytes with an int32 length (-1 null).
pub fn put_nullable_bytes(out: &mut BytesMut, v: Option<&[u8]>) {
    put_raw(out, v, false);
}
/// Reads nullable bytes with an int32 length.
pub fn get_nullable_bytes(buf: &mut Bytes) -> Result<Option<Bytes>, WireError> {
    get_raw(buf, false)
}
/// Writes compact bytes.
pub fn put_compact_bytes(out: &mut BytesMut, v: &[u8]) {
    put_raw(out, Some(v), true);
}
/// Reads compact bytes; null is refused.
pub fn get_compact_bytes(buf: &mut Bytes) -> Result<Bytes, WireError> {
    non_null(get_raw(buf, true)?)
}
/// Writes compact nullable bytes (0 null).
pub fn put_compact_nullable_bytes(out: &mut BytesMut, v: Option<&[u8]>) {
    put_raw(out, v, true);
}
/// Reads compact nullable bytes.
pub fn get_compact_nullable_bytes(buf: &mut Bytes) -> Result<Option<Bytes>, WireError> {
    get_raw(buf, true)
}
/// Writes a records field: nullable bytes, compact in flexible versions. The bytes are record batches, which
/// this crate leaves as they are.
pub fn put_records(out: &mut BytesMut, v: Option<&Bytes>, flexible: bool) {
    put_raw(out, v.map(|b| &b[..]), flexible);
}
/// Reads a records field.
pub fn get_records(buf: &mut Bytes, flexible: bool) -> Result<Option<Bytes>, WireError> {
    get_raw(buf, flexible)
}

/// Writes tagged fields that are already encoded: their count, then each tag, its size and its bytes.
pub fn put_raw_tags(out: &mut BytesMut, tags: &[(u32, Bytes)]) {
    put_tags(out, &[], tags, 0);
}
/// Reads tagged fields, keeping each one's bytes as they are.
pub fn get_raw_tags(buf: &mut Bytes) -> Result<Vec<(u32, Bytes)>, WireError> {
    get_tags(buf, true, |_, _| Ok(false))
}

/// How a field's type is written inside a message at a version. The generated messages are built from it.
pub trait Field {
    /// Appends the value; `flexible` says whether the version is flexible.
    fn put(&self, out: &mut BytesMut, flexible: bool, version: i16);
    /// The bytes [`Field::put`] appends.
    fn size(&self, flexible: bool, version: i16) -> usize;
    /// Reads a value.
    fn get(buf: &mut Bytes, flexible: bool, version: i16) -> Result<Self, WireError>
    where
        Self: Sized;
}

macro_rules! fixed {
    ($t:ty, $n:expr, $put:ident, $get:ident) => {
        impl Field for $t {
            fn put(&self, out: &mut BytesMut, _: bool, _: i16) {
                $put(out, *self);
            }
            fn size(&self, _: bool, _: i16) -> usize {
                $n
            }
            fn get(buf: &mut Bytes, _: bool, _: i16) -> Result<Self, WireError> {
                $get(buf)
            }
        }
    };
}
fixed!(i8, 1, put_i8, get_i8);
fixed!(i16, 2, put_i16, get_i16);
fixed!(i32, 4, put_i32, get_i32);
fixed!(i64, 8, put_i64, get_i64);
fixed!(u16, 2, put_u16, get_u16);
fixed!(f64, 8, put_f64, get_f64);
fixed!(bool, 1, put_bool, get_bool);

impl Field for [u8; 16] {
    fn put(&self, out: &mut BytesMut, _: bool, _: i16) {
        put_uuid(out, self);
    }
    fn size(&self, _: bool, _: i16) -> usize {
        16
    }
    fn get(buf: &mut Bytes, _: bool, _: i16) -> Result<Self, WireError> {
        get_uuid(buf)
    }
}

impl Field for String {
    fn put(&self, out: &mut BytesMut, flexible: bool, _: i16) {
        put_str(out, Some(self), flexible);
    }
    fn size(&self, flexible: bool, _: i16) -> usize {
        str_len(Some(self), flexible)
    }
    fn get(buf: &mut Bytes, flexible: bool, _: i16) -> Result<Self, WireError> {
        non_null(get_str(buf, flexible)?)
    }
}

impl Field for Option<String> {
    fn put(&self, out: &mut BytesMut, flexible: bool, _: i16) {
        put_str(out, self.as_deref(), flexible);
    }
    fn size(&self, flexible: bool, _: i16) -> usize {
        str_len(self.as_deref(), flexible)
    }
    fn get(buf: &mut Bytes, flexible: bool, _: i16) -> Result<Self, WireError> {
        get_str(buf, flexible)
    }
}

impl Field for Bytes {
    fn put(&self, out: &mut BytesMut, flexible: bool, _: i16) {
        put_raw(out, Some(self), flexible);
    }
    fn size(&self, flexible: bool, _: i16) -> usize {
        raw_len(Some(self), flexible)
    }
    fn get(buf: &mut Bytes, flexible: bool, _: i16) -> Result<Self, WireError> {
        non_null(get_raw(buf, flexible)?)
    }
}

/// Nullable bytes and records, which Kafka writes the same way.
impl Field for Option<Bytes> {
    fn put(&self, out: &mut BytesMut, flexible: bool, _: i16) {
        put_raw(out, self.as_deref(), flexible);
    }
    fn size(&self, flexible: bool, _: i16) -> usize {
        raw_len(self.as_deref(), flexible)
    }
    fn get(buf: &mut Bytes, flexible: bool, _: i16) -> Result<Self, WireError> {
        get_raw(buf, flexible)
    }
}

impl<T: Field> Field for Vec<T> {
    fn put(&self, out: &mut BytesMut, flexible: bool, version: i16) {
        put_array_len(out, Some(self.len()), flexible);
        for v in self {
            v.put(out, flexible, version);
        }
    }
    fn size(&self, flexible: bool, version: i16) -> usize {
        array_len_len(Some(self.len()), flexible) + self.iter().map(|v| v.size(flexible, version)).sum::<usize>()
    }
    fn get(buf: &mut Bytes, flexible: bool, version: i16) -> Result<Self, WireError> {
        let n = non_null(get_array_len(buf, flexible)?)?;
        get_elements(buf, n, flexible, version)
    }
}

impl<T: Field> Field for Option<Vec<T>> {
    fn put(&self, out: &mut BytesMut, flexible: bool, version: i16) {
        match self {
            Some(v) => v.put(out, flexible, version),
            None => put_array_len(out, None, flexible),
        }
    }
    fn size(&self, flexible: bool, version: i16) -> usize {
        match self {
            Some(v) => v.size(flexible, version),
            None => array_len_len(None, flexible),
        }
    }
    fn get(buf: &mut Bytes, flexible: bool, version: i16) -> Result<Self, WireError> {
        get_array_len(buf, flexible)?.map(|n| get_elements(buf, n, flexible, version)).transpose()
    }
}

fn get_elements<T: Field>(buf: &mut Bytes, n: usize, flexible: bool, version: i16) -> Result<Vec<T>, WireError> {
    let mut v = Vec::with_capacity(reserve::<T>(n, buf.remaining()));
    for _ in 0..n {
        v.push(T::get(buf, flexible, version)?);
    }
    Ok(v)
}

/// How many elements of an array of `n` to reserve room for up front, with `remaining` bytes left to read: no
/// more memory than those bytes. An element may take far more memory than its bytes on the wire (an empty
/// string of 2 bytes in a struct of 64), so trusting the count would let a client make the reader allocate many
/// times what it sent; the vector still grows to `n` as elements are read.
#[doc(hidden)]
pub fn reserve<T>(n: usize, remaining: usize) -> usize {
    match std::mem::size_of::<T>() {
        0 => n,
        size => n.min(remaining / size),
    }
}

/// Implements [`Encode`] and [`Field`] for generated structs, and [`Field`] for their nullable form, which Kafka
/// writes as an int8 (-1 null, 1 present) before the struct. The module has `fn flexible(version) -> bool`;
/// each struct has the inherent methods `fields`
/// (the fields written in place, in order, each with whether the version has it), `tags` (the known tagged
/// fields to write, in tag order) and `check` (debug checks of what the version cannot carry).
#[macro_export]
#[doc(hidden)]
macro_rules! kafka_structs {
    ($($t:ty),* $(,)?) => {$(
        impl $crate::wire::Encode for $t {
            fn encode(&self, out: &mut ::bytes::BytesMut, version: i16) {
                self.check(version);
                let flexible = flexible(version);
                $crate::wire::put_fields(out, flexible, version, &self.fields(version));
                if flexible {
                    $crate::wire::put_tags(out, &self.tags(version), &self.unknown_tags, version);
                }
            }
            fn encoded_len(&self, version: i16) -> usize {
                let flexible = flexible(version);
                let tags = if flexible {
                    $crate::wire::tags_len(&self.tags(version), &self.unknown_tags, version)
                } else {
                    0
                };
                $crate::wire::fields_len(flexible, version, &self.fields(version)) + tags
            }
        }
        impl $crate::wire::Field for $t {
            fn put(&self, out: &mut ::bytes::BytesMut, _: bool, version: i16) {
                $crate::wire::Encode::encode(self, out, version);
            }
            fn size(&self, _: bool, version: i16) -> usize {
                $crate::wire::Encode::encoded_len(self, version)
            }
            fn get(buf: &mut ::bytes::Bytes, _: bool, version: i16) -> Result<Self, $crate::wire::WireError> {
                $crate::wire::Decode::decode(buf, version)
            }
        }
        impl $crate::wire::Field for Option<$t> {
            fn put(&self, out: &mut ::bytes::BytesMut, _: bool, version: i16) {
                $crate::wire::put_i8(out, if self.is_some() { 1 } else { -1 });
                if let Some(v) = self {
                    $crate::wire::Encode::encode(v, out, version);
                }
            }
            fn size(&self, _: bool, version: i16) -> usize {
                1 + self.as_ref().map_or(0, |v| $crate::wire::Encode::encoded_len(v, version))
            }
            fn get(buf: &mut ::bytes::Bytes, _: bool, version: i16) -> Result<Self, $crate::wire::WireError> {
                if $crate::wire::get_i8(buf)? < 0 {
                    Ok(None)
                } else {
                    $crate::wire::Decode::decode(buf, version).map(Some)
                }
            }
        }
    )*};
}

/// Writes the fields a version has, in order.
pub fn put_fields(out: &mut BytesMut, flexible: bool, version: i16, fields: &[(bool, &dyn Field)]) {
    for (_, f) in fields.iter().filter(|(on, _)| *on) {
        f.put(out, flexible, version);
    }
}

/// The bytes [`put_fields`] appends.
pub fn fields_len(flexible: bool, version: i16, fields: &[(bool, &dyn Field)]) -> usize {
    fields.iter().filter(|(on, _)| *on).map(|(_, f)| f.size(flexible, version)).sum()
}

/// Reads a field when the version has it, else gives its default.
pub fn get_or<T: Field>(
    buf: &mut Bytes,
    flexible: bool,
    version: i16,
    present: bool,
    default: T,
) -> Result<T, WireError> {
    if present { T::get(buf, flexible, version) } else { Ok(default) }
}

/// Refuses a null the version does not allow.
pub fn check_null(ok: bool, what: &'static str) -> Result<(), WireError> {
    if ok { Ok(()) } else { Err(WireError::Invalid(what)) }
}

/// Panics in debug builds when a message is written at a version it does not have.
#[track_caller]
pub fn check_encode_version(version: i16, api_key: i16, versions: (i16, i16)) {
    debug_assert!(check_version(version, api_key, versions).is_ok(), "API key {api_key} has no version {version}");
}

/// Panics in debug builds when a field that is not ignorable holds a value other than its default and the
/// version does not have it: the receiver would never see the value. Kafka refuses this too.
#[track_caller]
pub fn check_ignorable(ok: bool, field: &str, version: i16) {
    debug_assert!(ok, "{field} is not ignorable and version {version} does not have it");
}

/// Panics in debug builds when a field is null and the version does not allow null there.
#[track_caller]
pub fn check_nullable(ok: bool, field: &str, version: i16) {
    debug_assert!(ok, "{field} is null and version {version} does not allow it");
}

/// Writes a struct's tagged fields: the known ones that differ from their defaults and the unknown ones kept
/// from decoding, merged in ascending tag order. Each known field is written as in a flexible version.
pub fn put_tags(out: &mut BytesMut, known: &[(u32, &dyn Field)], unknown: &[(u32, Bytes)], version: i16) {
    put_uvarint(out, (known.len() + unknown.len()) as u32);
    let (mut k, mut u) = (known.iter().peekable(), unknown.iter().peekable());
    loop {
        let known_next = match (k.peek(), u.peek()) {
            (None, None) => return,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some((a, _)), Some((b, _))) => a < b,
        };
        if known_next {
            let (tag, field) = k.next().expect("peeked");
            put_uvarint(out, *tag);
            put_uvarint(out, field.size(true, version) as u32);
            field.put(out, true, version);
        } else {
            let (tag, bytes) = u.next().expect("peeked");
            put_uvarint(out, *tag);
            put_uvarint(out, bytes.len() as u32);
            out.put_slice(bytes);
        }
    }
}

/// The bytes [`put_tags`] appends.
pub fn tags_len(known: &[(u32, &dyn Field)], unknown: &[(u32, Bytes)], version: i16) -> usize {
    let entry = |tag: u32, size: usize| uvarint_len(tag) + uvarint_len(size as u32) + size;
    uvarint_len((known.len() + unknown.len()) as u32)
        + known.iter().map(|(tag, f)| entry(*tag, f.size(true, version))).sum::<usize>()
        + unknown.iter().map(|(tag, b)| entry(*tag, b.len())).sum::<usize>()
}

/// Reads a struct's tagged fields when `flexible`. `known` is offered each tag with exactly its bytes and says
/// whether it took it; the tags it did not take are returned with their bytes, to be written back.
pub fn get_tags(
    buf: &mut Bytes,
    flexible: bool,
    mut known: impl FnMut(u32, &mut Bytes) -> Result<bool, WireError>,
) -> Result<Vec<(u32, Bytes)>, WireError> {
    let mut unknown = Vec::new();
    if !flexible {
        return Ok(unknown);
    }
    let count = get_uvarint(buf)?;
    for _ in 0..count {
        let tag = get_uvarint(buf)?;
        let size = get_uvarint(buf)? as usize;
        need(buf, size)?;
        let mut field = buf.split_to(size);
        if known(tag, &mut field)? {
            if !field.is_empty() {
                return Err(WireError::Invalid("tagged field longer than its value"));
            }
        } else {
            unknown.push((tag, field));
        }
    }
    Ok(unknown)
}

/// Refuses a version outside a message's range.
pub fn check_version(version: i16, api_key: i16, versions: (i16, i16)) -> Result<(), WireError> {
    if (versions.0..=versions.1).contains(&version) {
        Ok(())
    } else {
        Err(WireError::UnsupportedVersion { api_key, version })
    }
}
