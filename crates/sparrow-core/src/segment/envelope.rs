// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The envelope vocabulary: the predicates, the page subject, the format IRI and
//! the encoding of record lengths.

use purrdf_core::ir::pack::bits::{read_varint, write_varint};

use super::{error::FramingFault, types::SegmentSequence};
use crate::{RDF_VOCABULARY_NAMESPACE, format::Format};

const SUBJECT_PREFIX: &str = "urn:sparrow:page:";
const FORMAT_PREFIX: &str = "format:";
const PAGE_DIGITS: usize = 10;
const SEQUENCE_DIGITS: usize = 20;

/// The predicates of a page's envelope rows, named under the vocabulary
/// namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Predicate {
    Digest,
    Source,
    Format,
    ReceivedFrom,
    ReceivedTo,
    EventFrom,
    EventTo,
    First,
    Records,
    Lengths,
    SourceTimes,
}

impl Predicate {
    pub(super) const ALL: [Self; 11] = [
        Self::Digest,
        Self::Source,
        Self::Format,
        Self::ReceivedFrom,
        Self::ReceivedTo,
        Self::EventFrom,
        Self::EventTo,
        Self::First,
        Self::Records,
        Self::Lengths,
        Self::SourceTimes,
    ];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Digest => "digest",
            Self::Source => "source",
            Self::Format => "format",
            Self::ReceivedFrom => "receivedFrom",
            Self::ReceivedTo => "receivedTo",
            Self::EventFrom => "eventFrom",
            Self::EventTo => "eventTo",
            Self::First => "first",
            Self::Records => "records",
            Self::Lengths => "lengths",
            Self::SourceTimes => "sourceTimes",
        }
    }

    /// The predicate an IRI names, if it is one of the vocabulary's.
    pub(super) fn from_iri(iri: &str) -> Option<Self> {
        let name = iri.strip_prefix(RDF_VOCABULARY_NAMESPACE)?;
        Self::ALL.into_iter().find(|known| known.name() == name)
    }

    pub(super) fn iri(self) -> String {
        format!("{RDF_VOCABULARY_NAMESPACE}{}", self.name())
    }
}

/// The subject of a page: `urn:sparrow:page:<sequence>:<page>`, with the sequence
/// as 20 and the page as 10 decimal digits.
pub(super) fn page_subject(sequence: SegmentSequence, page: u64) -> String {
    format!(
        "{SUBJECT_PREFIX}{sequence}:{page:0width$}",
        width = PAGE_DIGITS
    )
}

/// The sequence and page a subject names, when it has exactly the written form.
pub(super) fn parse_subject(iri: &str) -> Option<(u64, u64)> {
    let rest = iri.strip_prefix(SUBJECT_PREFIX)?;
    let (sequence, page) = rest.split_once(':')?;
    Some((
        digits(sequence, SEQUENCE_DIGITS)?,
        digits(page, PAGE_DIGITS)?,
    ))
}

fn digits(text: &str, width: usize) -> Option<u64> {
    if text.len() == width && text.bytes().all(|byte| byte.is_ascii_digit()) {
        text.parse().ok()
    } else {
        None
    }
}

/// The IRI that names a format: `urn:sparrow:vocab:format:<label>`.
pub(super) fn format_iri(format: Format) -> String {
    format!("{RDF_VOCABULARY_NAMESPACE}{FORMAT_PREFIX}{format}")
}

/// The format an IRI names, when it is one of the closed set.
pub(super) fn parse_format_iri(iri: &str) -> Option<Format> {
    iri.strip_prefix(RDF_VOCABULARY_NAMESPACE)?
        .strip_prefix(FORMAT_PREFIX)?
        .parse()
        .ok()
}

/// The `lengths` value for records of these lengths: each as an unsigned
/// little-endian base-128 integer.
pub(super) fn encode_lengths(lengths: impl Iterator<Item = usize>) -> Vec<u8> {
    let mut value = Vec::new();
    for length in lengths {
        // A `usize` is at most 64 bits on every supported target, so the conversion is exact.
        write_varint(&mut value, u64::try_from(length).unwrap_or(u64::MAX));
    }
    value
}

/// The bytes of the shortest base-128 form of `value`.
fn shortest_len(value: u64) -> usize {
    let bits = (u64::BITS - value.leading_zeros()).max(1);
    usize::try_from(bits.div_ceil(7)).unwrap_or(usize::MAX)
}

/// Decode a `lengths` value into the end offset of each of `records` records,
/// whose lengths must sum to `blob`.
///
/// # Errors
/// Returns the rule the value breaks: not exactly `records` integers, an integer
/// not in shortest form, bytes after the last integer, or a sum other than `blob`.
pub(super) fn decode_lengths(
    value: &[u8],
    records: u64,
    blob: usize,
) -> Result<Vec<usize>, FramingFault> {
    // Each integer takes a byte, so a value shorter than `records` has too few
    // before anything is reserved.
    if usize::try_from(records).map_or(true, |records| records > value.len()) {
        return Err(FramingFault::LengthsCount);
    }
    let mut ends = Vec::new();
    let (mut at, mut sum) = (0_usize, 0_u64);
    for _ in 0..records {
        let before = at;
        let length = read_varint(value, &mut at).map_err(|_| FramingFault::LengthsCount)?;
        if at - before != shortest_len(length) {
            return Err(FramingFault::LengthsNotShortest);
        }
        sum = sum.saturating_add(length);
        ends.push(usize::try_from(sum).unwrap_or(usize::MAX));
    }
    if at != value.len() {
        return Err(FramingFault::LengthsTrailing);
    }
    let blob = u64::try_from(blob).unwrap_or(u64::MAX);
    if sum != blob {
        return Err(FramingFault::LengthsSum { sum, blob });
    }
    Ok(ends)
}

/// The `sourceTimes` value for these source times: each as eight bytes, little-endian.
pub(super) fn encode_source_times(times: impl Iterator<Item = i64>) -> Vec<u8> {
    times.flat_map(i64::to_le_bytes).collect()
}

/// The source times of a `sourceTimes` value of `records` records.
///
/// Returns `None` when the value is not exactly eight bytes per record.
pub(super) fn decode_source_times(value: &[u8], records: u64) -> Option<Vec<i64>> {
    if u64::try_from(value.len()).ok()? != records.checked_mul(8)? {
        return None;
    }
    Some(
        value
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(i64::from_le_bytes)
            .collect(),
    )
}
