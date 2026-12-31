// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The receipt sidecar of a segment: one entry per accepted batch, naming the request, the
//! producer attempt and the BLAKE3 digest of the request body the batch came from.
//!
//! The sidecar is advisory to its segment. The segment and its records never read it, and a
//! missing, short or torn sidecar leaves the segment fully readable. At open, the store reads the
//! newest one to know the producer batches that can be sent again. Its layout is an 8-byte
//! magic and a 4-byte little-endian version, then one entry per batch. Each entry is a 4-byte
//! little-endian body length, the body, and an 8-byte check: the first eight bytes of the
//! body's BLAKE3 hash. A torn or corrupt entry ends the readable prefix.

use std::ops::Range;

use thin_rust_blake3 as blake3;

use super::types::{Ordinal, SegmentSequence};

/// The magic that opens every receipt sidecar.
pub(crate) const MAGIC: &[u8; 8] = b"SPRRCPT1";
/// The version of the sidecar layout this build writes and reads.
pub(crate) const VERSION: u32 = 1;
/// The bytes of the magic and the version that open a sidecar.
const HEADER_BYTES: usize = 12;
/// The bytes of the check that closes an entry.
const CHECK_BYTES: usize = 8;
/// The longest request identifier an entry holds, in bytes.
pub(crate) const REQUEST_ID_BYTES_MAX: usize = u16::MAX as usize;

/// The producer attempt a batch came from: the producer instance and the sequence range of
/// the batch. Present only where the producer-stream path supplied it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempt {
    /// The producer instance.
    pub instance: [u8; 16],
    /// The first producer sequence of the batch.
    pub first: u64,
    /// The last producer sequence of the batch.
    pub last: u64,
}

/// One accepted batch: where its records sit and the identity of the request it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The segment that holds the batch.
    pub sequence: SegmentSequence,
    /// The receipt time of the batch in Unix milliseconds.
    pub received_at_ms: u64,
    /// The ordinals the batch received.
    pub ordinals: Range<Ordinal>,
    /// The request identifier.
    pub request_id: String,
    /// The producer attempt, `None` when the intake path recorded none.
    pub attempt: Option<Attempt>,
    /// The BLAKE3 digest of the batch's record bytes.
    pub digest: [u8; 32],
}

impl Entry {
    /// The payload identifier of the batch: `blake3:` and the hexadecimal digest.
    #[must_use]
    pub fn payload_id(&self) -> String {
        format!("blake3:{}", thin_rust_hex::encode(&self.digest))
    }
}

/// The identity a batch was accepted under: what its sidecar entry records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) request_id: String,
    pub(crate) attempt: Option<Attempt>,
    pub(crate) digest: [u8; 32],
}

/// The readable prefix of a sidecar and whether its end was torn.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Read {
    pub(crate) entries: Vec<Entry>,
    pub(crate) torn: bool,
}

/// The sidecar header: the magic and the version.
pub(crate) fn header() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes
}

/// The bytes of one entry, ready to append.
///
/// # Errors
/// Refuses a request identifier longer than [`REQUEST_ID_BYTES_MAX`]; the entry is not
/// written and the caller records the batch without a sidecar entry.
pub(crate) fn encode(entry: &Entry) -> Result<Vec<u8>, &'static str> {
    let id = entry.request_id.as_bytes();
    if id.len() > REQUEST_ID_BYTES_MAX {
        return Err("the request identifier is longer than the sidecar holds");
    }
    let mut body = Vec::with_capacity(96 + id.len());
    body.extend_from_slice(&entry.sequence.get().to_le_bytes());
    body.extend_from_slice(&entry.received_at_ms.to_le_bytes());
    body.extend_from_slice(&entry.ordinals.start.get().to_le_bytes());
    body.extend_from_slice(&entry.ordinals.end.get().to_le_bytes());
    match &entry.attempt {
        None => body.push(0),
        Some(attempt) => {
            body.push(1);
            body.extend_from_slice(&attempt.instance);
            body.extend_from_slice(&attempt.first.to_le_bytes());
            body.extend_from_slice(&attempt.last.to_le_bytes());
        }
    }
    body.extend_from_slice(&(id.len() as u16).to_le_bytes());
    body.extend_from_slice(id);
    body.extend_from_slice(&entry.digest);
    let length = u32::try_from(body.len()).map_err(|_| "the entry is too long")?;
    let mut bytes = Vec::with_capacity(4 + body.len() + CHECK_BYTES);
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&body);
    bytes.extend_from_slice(&check(&body));
    Ok(bytes)
}

/// Read a sidecar's readable prefix. `None` when the header is missing or names another
/// version: the segment then answers "identity not recorded" for its range.
pub(crate) fn decode(bytes: &[u8]) -> Option<Read> {
    if bytes.len() < HEADER_BYTES || &bytes[..8] != MAGIC {
        return None;
    }
    let version = u32::from_le_bytes(bytes[8..12].try_into().ok()?);
    if version != VERSION {
        return None;
    }
    let mut entries = Vec::new();
    let mut position = HEADER_BYTES;
    while position < bytes.len() {
        match entry_at(bytes, position) {
            Some((entry, next)) => {
                entries.push(entry);
                position = next;
            }
            None => {
                return Some(Read {
                    entries,
                    torn: true,
                });
            }
        }
    }
    Some(Read {
        entries,
        torn: false,
    })
}

/// The entry that starts at `position` and the position after it, or `None` when the bytes
/// there are short, fail the check or do not parse.
fn entry_at(bytes: &[u8], position: usize) -> Option<(Entry, usize)> {
    let length_end = position.checked_add(4)?;
    let length = u32::from_le_bytes(bytes.get(position..length_end)?.try_into().ok()?) as usize;
    let body_end = length_end.checked_add(length)?;
    let end = body_end.checked_add(CHECK_BYTES)?;
    let body = bytes.get(length_end..body_end)?;
    if bytes.get(body_end..end)? != check(body) {
        return None;
    }
    Some((parse_body(body)?, end))
}

/// The fields of one entry body, in the order [`encode`] writes them.
fn parse_body(body: &[u8]) -> Option<Entry> {
    let mut cursor = Cursor { bytes: body };
    let sequence = SegmentSequence::new(cursor.u64()?);
    let received_at_ms = cursor.u64()?;
    let start = Ordinal::new(cursor.u64()?);
    let end = Ordinal::new(cursor.u64()?);
    let attempt = match cursor.u8()? {
        0 => None,
        1 => Some(Attempt {
            instance: cursor.array::<16>()?,
            first: cursor.u64()?,
            last: cursor.u64()?,
        }),
        _ => return None,
    };
    let id_length = usize::from(cursor.u16()?);
    let request_id = String::from_utf8(cursor.take(id_length)?.to_vec()).ok()?;
    let digest = cursor.array::<32>()?;
    if !cursor.bytes.is_empty() {
        return None;
    }
    Some(Entry {
        sequence,
        received_at_ms,
        ordinals: start..end,
        request_id,
        attempt,
        digest,
    })
}

/// The first eight bytes of the BLAKE3 hash of `body`.
fn check(body: &[u8]) -> [u8; CHECK_BYTES] {
    let hash = blake3::hash(body);
    let mut out = [0u8; CHECK_BYTES];
    out.copy_from_slice(&hash.as_bytes()[..CHECK_BYTES]);
    out
}

/// A reader over an entry body that yields `None` at the first missing byte.
struct Cursor<'a> {
    bytes: &'a [u8],
}

impl Cursor<'_> {
    fn take(&mut self, count: usize) -> Option<&[u8]> {
        let (head, rest) = self.bytes.split_at_checked(count)?;
        self.bytes = rest;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|bytes| bytes[0])
    }

    fn u16(&mut self) -> Option<u16> {
        self.array::<2>().map(u16::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.array::<8>().map(u64::from_le_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(sequence: u64, id: &str, attempt: Option<Attempt>) -> Entry {
        Entry {
            sequence: SegmentSequence::new(sequence),
            received_at_ms: 1_700_000_000_000,
            ordinals: Ordinal::new(10)..Ordinal::new(14),
            request_id: id.to_owned(),
            attempt,
            digest: [7; 32],
        }
    }

    fn sidecar(entries: &[Entry]) -> Vec<u8> {
        let mut bytes = header();
        for entry in entries {
            bytes.extend(encode(entry).expect("the entry encodes"));
        }
        bytes
    }

    /// A lookup finds a batch by its request identifier and attempt, with the digest it was
    /// accepted under: the fields it matches on survive the round trip.
    #[test]
    fn every_identity_field_survives_a_round_trip() {
        let attempt = Attempt {
            instance: [3; 16],
            first: 100,
            last: 107,
        };
        let written = [
            entry(4, "request-a", Some(attempt)),
            entry(4, "request-b", None),
        ];
        let read = decode(&sidecar(&written)).expect("the header is ours");
        assert!(!read.torn);
        assert_eq!(read.entries, written);
    }

    /// A torn tail ends the readable prefix: the entries before it are still found, and the
    /// reader reports that the end was torn rather than returning a fragment.
    #[test]
    fn a_torn_entry_keeps_the_entries_before_it() {
        let first = entry(9, "kept", None);
        let mut bytes = sidecar(std::slice::from_ref(&first));
        let second = encode(&entry(9, "torn", None)).expect("encodes");
        bytes.extend_from_slice(&second[..second.len() - 5]);
        let read = decode(&bytes).expect("the header is ours");
        assert!(read.torn);
        assert_eq!(read.entries, vec![first]);
    }

    /// A sidecar with another magic or version is not read: the caller reports the range as
    /// not recorded, never as absent.
    #[test]
    fn a_foreign_header_is_not_read() {
        let mut bytes = sidecar(&[entry(1, "x", None)]);
        bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(decode(&bytes), None);
        assert_eq!(decode(b"short"), None);
    }
}
