// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The failures of the segment writer and reader, and their mapping to the
//! crate's [`Error`].

use std::{error::Error as StdError, fmt, io, path::PathBuf, sync::Arc};

use purrdf::gts::v2::FileEnd;

use super::types::SegmentPosition;
use crate::Error;

/// A cause shared between the failure a call returns and the failure the writer
/// keeps for later calls.
pub(super) type Cause = Arc<dyn StdError + Send + Sync + 'static>;

/// What the writer knows about the durability of its records after a failed
/// sync.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncReport {
    /// The file length and record count the last successful sync covered.
    pub covered: SegmentPosition,
    /// The records acknowledged to callers since that sync. Their durability is
    /// unknown, and a later successful sync does not change that.
    pub unknown_records: u64,
}

/// The outcome of cutting a failed flush back out of the file.
#[derive(Clone, Debug)]
pub enum CutBack {
    /// The file length is the length after the last complete flush.
    Restored,
    /// The file could not be shortened and may hold part or all of the failed
    /// flush, which a later read can return.
    Failed(Arc<io::Error>),
}

/// How a record end list is inconsistent with the bytes it describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndsFault {
    /// The end of this record precedes the end of the record before it.
    Decreasing {
        /// The index of the record in its batch.
        record: usize,
    },
    /// The last end is not the length of the bytes.
    NotCovering {
        /// The last end, or zero when the list is empty.
        last_end: usize,
        /// The length of the bytes.
        length: usize,
    },
}

/// A fact about one page that a reader found false.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FramingFault {
    /// The page has a `lengths` row and holds fewer than two records.
    LengthsOnShortPage,
    /// The `lengths` value does not decode to exactly `records` integers.
    LengthsCount,
    /// A length is not in shortest form.
    LengthsNotShortest,
    /// Bytes follow the last length.
    LengthsTrailing,
    /// The lengths do not sum to the length of the blob.
    LengthsSum {
        /// The sum of the lengths.
        sum: u64,
        /// The length of the blob.
        blob: u64,
    },
    /// A page with no `lengths` row and several records does not end in a line
    /// feed.
    LinesUnterminated,
    /// A page with no `lengths` row holds another number of line feeds than
    /// `records`.
    LinesCount {
        /// The line feeds in the blob.
        found: u64,
        /// The `records` value.
        records: u64,
    },
}

/// A fact about one page that a reader found false.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageFault {
    /// The subject names another segment.
    OtherSequence {
        /// The sequence the subject carries.
        found: u64,
    },
    /// The page has no row for this predicate.
    MissingRow(&'static str),
    /// The page has more than one row for this predicate.
    RepeatedRow(&'static str),
    /// The object of the row for this predicate is of the wrong kind or value.
    WrongObject(&'static str),
    /// The `records` value is zero.
    NoRecords,
    /// The digest names no blob in the file.
    NoBlob,
    /// The page's `first` is not the number of records before it.
    Ordinal {
        /// The ordinal the page must start at.
        expected: u64,
        /// The `first` value.
        found: u64,
    },
    /// The page's rows and blob do not frame its records.
    Framing(FramingFault),
}

/// A fact about a row outside any page that a reader found false.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowFault {
    /// The row is not a quad of the default graph.
    NotDefaultGraphQuad,
    /// The predicate is outside the vocabulary.
    UnknownPredicate,
    /// The subject is not a page subject.
    SubjectNotPage,
}

/// What a reader found wrong with a segment file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentDamage {
    /// The file is shorter than the segment header and is not a prefix of it.
    ShortFile {
        /// The length of the file.
        length: usize,
    },
    /// The file does not read as generation 2.
    NotGenerationTwo,
    /// The file does not hold exactly one segment.
    Segments {
        /// The segments read.
        count: usize,
    },
    /// The read ended in a state a segment this module writes cannot end in.
    EndState {
        /// The state PurRDF reported.
        state: FileEnd,
    },
    /// PurRDF stopped at its item limit.
    ItemRefusal,
    /// PurRDF refused a recovery candidate.
    RecoveryRefusal,
    /// PurRDF resynchronized past damage.
    Resynchronized {
        /// The resynchronizations.
        count: usize,
    },
    /// PurRDF recovered a damaged region from parity.
    ParityRecovered {
        /// The recoveries.
        count: usize,
    },
    /// PurRDF left out another number of items than a torn tail explains.
    LeftOut {
        /// The items left out.
        found: u64,
        /// The items a file with this tail leaves out.
        expected: u64,
    },
    /// A recipe or value rebuild was not verified.
    RebuildNotVerified,
    /// A frame failed.
    FrameFailures {
        /// The failures.
        count: usize,
    },
    /// A whole frame that links to the one before it follows the place where the file seems cut,
    /// so the frame there is damaged.
    FrameAfterCut {
        /// The byte at which the file seems cut.
        at: u64,
    },
    /// An item could not be classified.
    OpaqueItems {
        /// The items.
        count: usize,
    },
    /// The stream profile check failed.
    ProfileViolations {
        /// The violations.
        count: usize,
    },
    /// A commit did not verify the frames before it.
    InvalidCommits {
        /// The commits.
        count: usize,
    },
    /// A row is outside the envelope.
    Row(RowFault),
    /// The page numbers are not contiguous from zero.
    PageNumbers {
        /// The number the next page must carry.
        expected: u64,
        /// The number found.
        found: u64,
    },
    /// A page is wrong.
    Page {
        /// The page number.
        page: u64,
        /// The false fact.
        fact: PageFault,
    },
}

/// A failure of the segment writer or reader.
///
/// Every failure keeps its cause, reachable through [`std::error::Error::source`].
/// A failed writer keeps its first failure and returns a copy of it from every
/// later call, so the type is [`Clone`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SegmentError {
    /// The segment file could not be created. A file this attempt created is removed
    /// again; a file that already existed is left as it was.
    Create {
        /// The file that was to be created.
        path: PathBuf,
        /// The cause. [`io::ErrorKind::AlreadyExists`] when the file exists.
        source: Arc<io::Error>,
    },
    /// The descriptor of a segment file could not be duplicated for a sync handle.
    Duplicate {
        /// The cause.
        source: Arc<io::Error>,
    },
    /// A source label is empty or longer than 512 bytes.
    SourceBound {
        /// The length of the label.
        length: usize,
    },
    /// A batch's record ends are inconsistent with its bytes.
    RecordEnds {
        /// The index of the batch in the flush.
        batch: usize,
        /// What is inconsistent.
        fault: EndsFault,
    },
    /// A record is longer than the record bound.
    RecordTooLong {
        /// The index of the batch in the flush.
        batch: usize,
        /// The index of the record in its batch.
        record: usize,
        /// The length of the record.
        length: usize,
    },
    /// A batch gives source times for some number of records other than its own.
    SourceTimeCount {
        /// The index of the batch in the flush.
        batch: usize,
        /// The source times the batch gives.
        found: usize,
        /// The records the batch holds.
        records: usize,
    },
    /// A record's source time is before the Unix epoch.
    SourceTime {
        /// The index of the batch in the flush.
        batch: usize,
        /// The index of the record in the batch.
        record: usize,
        /// The source time in Unix nanoseconds.
        source_at_ns: i64,
    },
    /// A batch's receipt time is past the last instant a time value holds.
    ReceiptTime {
        /// The index of the batch in the flush.
        batch: usize,
        /// The receipt time in Unix milliseconds.
        received_at_ms: u64,
    },
    /// A segment counter would pass its range.
    Exhausted {
        /// The counter.
        counter: &'static str,
    },
    /// PurRDF could not encode the flush. The writer is failed and the file is
    /// unchanged.
    Encode {
        /// The cause.
        source: Cause,
    },
    /// The flush could not be written. The writer is failed.
    Write {
        /// The cause.
        source: Arc<io::Error>,
        /// Whether the flush was cut back out of the file.
        cut: CutBack,
    },
    /// A sync failed. The writer is failed, and records written since the last
    /// successful sync have unknown durability.
    Sync {
        /// The cause.
        source: Arc<io::Error>,
        /// The covered and unknown counts.
        report: SyncReport,
    },
    /// The file is damaged.
    Damaged(SegmentDamage),
    /// PurRDF could not read the file.
    Unreadable {
        /// The cause.
        source: Cause,
    },
}

impl fmt::Display for SegmentDamage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortFile { length } => {
                write!(
                    f,
                    "{length} bytes are shorter than a segment header and not a prefix of it"
                )
            }
            Self::NotGenerationTwo => f.write_str("the file does not read as GTS generation 2"),
            Self::Segments { count } => write!(f, "the file holds {count} segments, not one"),
            Self::EndState { state } => write!(f, "the read ended in state {state:?}"),
            Self::ItemRefusal => f.write_str("the read stopped at its item limit"),
            Self::RecoveryRefusal => f.write_str("the read refused a recovery candidate"),
            Self::Resynchronized { count } => {
                write!(f, "the read resynchronized past damage {count} times")
            }
            Self::ParityRecovered { count } => {
                write!(f, "the read recovered {count} damaged regions from parity")
            }
            Self::LeftOut { found, expected } => {
                write!(f, "the read left out {found} items, expected {expected}")
            }
            Self::RebuildNotVerified => f.write_str("a blob rebuild was not verified"),
            Self::FrameFailures { count } => write!(f, "{count} frames failed"),
            Self::FrameAfterCut { at } => {
                write!(
                    f,
                    "the frame at byte {at} is damaged and whole frames follow it"
                )
            }
            Self::OpaqueItems { count } => write!(f, "{count} items are opaque"),
            Self::ProfileViolations { count } => {
                write!(f, "{count} stream profile checks failed")
            }
            Self::InvalidCommits { count } => write!(f, "{count} commits are invalid"),
            Self::Row(fault) => write!(f, "a row is outside the envelope: {fault:?}"),
            Self::PageNumbers { expected, found } => {
                write!(
                    f,
                    "page numbers are not contiguous: expected {expected}, found {found}"
                )
            }
            Self::Page { page, fact } => write!(f, "page {page}: {fact:?}"),
        }
    }
}

impl fmt::Display for SegmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create { path, .. } => {
                write!(f, "could not create segment file {}", path.display())
            }
            Self::Duplicate { .. } => {
                f.write_str("the segment file descriptor could not be duplicated for a sync handle")
            }
            Self::SourceBound { length } => {
                write!(f, "a source label of {length} bytes is not 1 to 512 bytes")
            }
            Self::RecordEnds { batch, fault } => {
                write!(f, "batch {batch} has inconsistent record ends: {fault:?}")
            }
            Self::RecordTooLong {
                batch,
                record,
                length,
            } => write!(
                f,
                "record {record} of batch {batch} is {length} bytes, over the {} byte record bound",
                super::layout::RECORD_BYTES_MAX
            ),
            Self::SourceTimeCount {
                batch,
                found,
                records,
            } => write!(
                f,
                "batch {batch} gives {found} source times for {records} records"
            ),
            Self::SourceTime {
                batch,
                record,
                source_at_ns,
            } => write!(
                f,
                "record {record} of batch {batch} has source time {source_at_ns} ns, before the Unix epoch"
            ),
            Self::ReceiptTime {
                batch,
                received_at_ms,
            } => write!(
                f,
                "batch {batch} has receipt time {received_at_ms} ms, over the last admitted instant of {} ms",
                super::layout::RECEIVED_AT_MS_MAX
            ),
            Self::Exhausted { counter } => write!(f, "the segment's {counter} count is exhausted"),
            Self::Encode { .. } => {
                f.write_str("the flush could not be encoded; the writer is failed and the file is unchanged")
            }
            Self::Write { cut, .. } => match cut {
                CutBack::Restored => f.write_str(
                    "the flush could not be written; it was cut back out of the file and the writer is failed",
                ),
                CutBack::Failed(_) => f.write_str(
                    "the flush could not be written and could not be cut back out of the file; \
                     a later read may return it",
                ),
            },
            Self::Sync { report, .. } => write!(
                f,
                "the sync failed; {} bytes and {} records are covered by an earlier sync and {} acknowledged \
                 records have unknown durability",
                report.covered.bytes, report.covered.records, report.unknown_records
            ),
            Self::Damaged(damage) => write!(f, "the segment is damaged: {damage}"),
            Self::Unreadable { .. } => f.write_str("the segment could not be read"),
        }
    }
}

impl StdError for SegmentError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Create { source, .. }
            | Self::Duplicate { source }
            | Self::Sync { source, .. } => Some(&**source),
            Self::Write { source, .. } => Some(&**source),
            Self::Encode { source } | Self::Unreadable { source } => Some(&**source),
            Self::SourceBound { .. }
            | Self::RecordEnds { .. }
            | Self::RecordTooLong { .. }
            | Self::SourceTimeCount { .. }
            | Self::SourceTime { .. }
            | Self::ReceiptTime { .. }
            | Self::Exhausted { .. }
            | Self::Damaged(_) => None,
        }
    }
}

impl SegmentError {
    /// The unsynced records of a failed sync: acknowledged and of unknown
    /// durability. `None` for any other failure.
    #[must_use]
    pub fn unknown_records(&self) -> Option<u64> {
        match self {
            Self::Sync { report, .. } => Some(report.unknown_records),
            _ => None,
        }
    }
}

/// The message of an error and of each cause below it.
pub(super) fn chain(error: &SegmentError) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        message.push_str(": ");
        message.push_str(&next.to_string());
        cause = next.source();
    }
    if let SegmentError::Write {
        cut: CutBack::Failed(cut),
        ..
    } = error
    {
        message.push_str("; the cut failed: ");
        message.push_str(&cut.to_string());
    }
    message
}

impl From<SegmentError> for Error {
    /// Map a segment failure to the crate's error, keeping its retry class.
    ///
    /// A failed write, sync or encoding is `STORAGE_PRESSURE`, which is
    /// retryable: the caller rolls to a new segment and the same request can
    /// succeed. A failed create is `STORAGE_FAILURE`. A refused input is
    /// `INVALID_ARGUMENT`, or the input bound for a record over the bound. A
    /// damaged or unreadable file is `EVIDENCE_UNAVAILABLE`. The message names
    /// the failure and each cause.
    fn from(error: SegmentError) -> Self {
        let message = chain(&error);
        match error {
            SegmentError::Create { .. } | SegmentError::Duplicate { .. } => {
                Self::new("STORAGE_FAILURE", message)
            }
            SegmentError::SourceBound { .. }
            | SegmentError::RecordEnds { .. }
            | SegmentError::SourceTimeCount { .. }
            | SegmentError::SourceTime { .. }
            | SegmentError::ReceiptTime { .. } => Self::new("INVALID_ARGUMENT", message),
            SegmentError::RecordTooLong { .. } => Self::input_bound(message),
            SegmentError::Exhausted { .. }
            | SegmentError::Encode { .. }
            | SegmentError::Write { .. }
            | SegmentError::Sync { .. } => Self::new("STORAGE_PRESSURE", message),
            SegmentError::Damaged(_) | SegmentError::Unreadable { .. } => {
                Self::new("EVIDENCE_UNAVAILABLE", message)
            }
        }
    }
}
