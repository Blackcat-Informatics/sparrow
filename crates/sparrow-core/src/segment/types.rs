// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Values the segment API takes and returns, parsed at its boundary.

use std::fmt;

use super::error::SegmentError;
use crate::format::Format;

/// The most bytes a source label holds.
const SOURCE_MAX_BYTES: usize = 512;

/// The identity of one segment file: a `u64` the caller supplies.
///
/// It is written as 20 decimal digits in the file name and in every page
/// subject. The segment module requires only that no file of that name exists;
/// uniqueness across segments and their order are the caller's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SegmentSequence(u64);

impl SegmentSequence {
    /// The sequence with this value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The name of the segment file, `<sequence>.gts`, with the sequence as 20
    /// decimal digits.
    #[must_use]
    pub fn file_name(self) -> String {
        format!("{self}.gts")
    }

    /// The extension of a segment's receipt sidecar, which shares the segment's life.
    pub(crate) const RECEIPTS_EXTENSION: &'static str = ".receipts";

    /// The name of the segment's receipt sidecar, `<sequence>.receipts`.
    #[must_use]
    pub(crate) fn receipts_name(self) -> String {
        format!("{self}{}", Self::RECEIPTS_EXTENSION)
    }
}

impl fmt::Display for SegmentSequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:020}", self.0)
    }
}

/// The position of a record in its segment: records are numbered from zero in
/// the order the writer laid them out.
///
/// A record is identified by its segment's sequence and its ordinal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Ordinal(u64);

impl Ordinal {
    /// The ordinal with this value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Ordinal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A source label: 1 to 512 bytes of UTF-8.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SegmentSource(Box<str>);

impl SegmentSource {
    /// Parse a source label.
    ///
    /// # Errors
    /// Returns [`SegmentError::SourceBound`] when the label is empty or longer
    /// than 512 bytes.
    pub fn new(label: &str) -> Result<Self, SegmentError> {
        if label.is_empty() || label.len() > SOURCE_MAX_BYTES {
            return Err(SegmentError::SourceBound {
                length: label.len(),
            });
        }
        Ok(Self(label.into()))
    }

    /// The label.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SegmentSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The source time of a record whose time is unknown: `i64::MIN`.
pub const NO_SOURCE_TIME_NS: i64 = i64::MIN;

/// Complete records of one source and one format received at one instant,
/// handed to [`SegmentWriter::append`](super::SegmentWriter::append).
///
/// `bytes` holds the records back to back. `ends` holds the end offset of each
/// record in `bytes`: non-decreasing, and the last equals `bytes.len()`. A batch
/// with no bytes and no ends holds no record. The writer checks these rules when
/// it appends and refuses the whole flush before it writes anything.
#[derive(Clone, Copy, Debug)]
pub struct SegmentBatch<'a> {
    pub(super) source: &'a SegmentSource,
    pub(super) format: Format,
    pub(super) received_at_ms: u64,
    pub(super) bytes: &'a [u8],
    pub(super) ends: &'a [usize],
    pub(super) source_times_ns: &'a [i64],
}

impl<'a> SegmentBatch<'a> {
    /// A batch of records.
    ///
    /// `received_at_ms` is the receipt time in Unix milliseconds. The
    /// constructor checks nothing; the writer refuses an inconsistent batch and a
    /// receipt time after 9999-12-31T23:59:59.999Z.
    #[must_use]
    pub const fn new(
        source: &'a SegmentSource,
        format: Format,
        received_at_ms: u64,
        bytes: &'a [u8],
        ends: &'a [usize],
    ) -> Self {
        Self {
            source,
            format,
            received_at_ms,
            bytes,
            ends,
            source_times_ns: &[],
        }
    }

    /// The source time of each record: UTC nanoseconds since the Unix epoch, or
    /// [`NO_SOURCE_TIME_NS`] for a record whose time is unknown. The slice holds one
    /// entry per record. A batch without this call has no source times.
    ///
    /// The writer refuses a slice of another length and a time before the epoch
    /// other than [`NO_SOURCE_TIME_NS`].
    #[must_use]
    pub const fn with_source_times(mut self, source_times_ns: &'a [i64]) -> Self {
        self.source_times_ns = source_times_ns;
        self
    }
}

/// A file length and the number of records that length holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SegmentPosition {
    /// The file length in bytes, header included.
    pub bytes: u64,
    /// The records stored in those bytes.
    pub records: u64,
}
