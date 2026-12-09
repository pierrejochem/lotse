//! Kafka's consumer protocol as far as a broker reads it: the topics a classic group member's subscription names.
//!
//! A classic group's coordinator holds each member's metadata as opaque bytes and reads them only for what Kafka's
//! own coordinator reads them for: whether a member subscribes to a topic (`OffsetDelete`). A member of protocol type
//! `consumer` writes `ConsumerProtocolSubscription`: a version (`int16`), then in every version the topics as an
//! array of strings (`int32` count, `int16` lengths); what follows them is not read.

use bytes::Bytes;

use crate::wire::{self, WireError};

/// The topics of a consumer protocol subscription of any version.
pub fn subscribed_topics(metadata: &[u8]) -> Result<Vec<String>, WireError> {
    let mut b = Bytes::copy_from_slice(metadata);
    let _version = wire::get_i16(&mut b)?;
    let n = wire::get_i32(&mut b)?;
    // A null array names no topic; a count cannot be larger than the strings it needs (2 bytes each) allow.
    let n = usize::try_from(n).unwrap_or(0);
    if n > b.len() / 2 {
        return Err(WireError::Truncated);
    }
    (0..n).map(|_| wire::get_string(&mut b)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_topics_of_every_version_are_read() {
        // Version 0: topics and user data; version 3 adds owned partitions, generation and rack after them.
        let mut v0 = vec![0, 0, 0, 0, 0, 2, 0, 1, b'a', 0, 2, b'b', b'c', 0xff, 0xff, 0xff, 0xff];
        assert_eq!(subscribed_topics(&v0).unwrap(), ["a", "bc"]);
        v0[1] = 3;
        v0.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff]);
        assert_eq!(subscribed_topics(&v0).unwrap(), ["a", "bc"], "what follows the topics is not read");
        assert_eq!(subscribed_topics(&[0, 0, 0xff, 0xff, 0xff, 0xff]).unwrap(), Vec::<String>::new(), "null");
    }

    #[test]
    fn bytes_that_are_no_subscription_are_refused() {
        assert!(subscribed_topics(&[]).is_err());
        assert!(subscribed_topics(&[0, 0, 0, 0, 0, 2, 0, 1, b'a']).is_err(), "a topic missing");
        assert!(subscribed_topics(&[0, 0, 0x7f, 0xff, 0xff, 0xff]).is_err(), "a count the bytes cannot hold");
    }
}
