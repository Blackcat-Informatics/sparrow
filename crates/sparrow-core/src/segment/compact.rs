// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Compaction of one closed segment to PurRDF's canonical form.

use std::{error::Error as StdError, fmt, sync::Arc};

use purrdf::gts::v2::{
    CompactionOutcome, CompactionStop, ReadCapacity, ReadGraph, compact_segment, read as read_gts,
};
use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};

use super::{SegmentEndState, SegmentError, SegmentSequence, error::Cause, read};

/// The labelling lines one record of a closed segment may take, as a bound.
///
/// Canonical labelling counts terms, rows, references and blob declarations
/// together, and its size grows per page, not per record. A page costs 11 lines
/// (six quads, four values and one blob). Measured on segments in which every
/// record is its own page at a distinct receipt time (1, 2, 4, 8, 16, 64, 256 and
/// 1024 records and pages): 11, 21, 43, 87, 175, 703, 2815 and 11263 lines, at
/// most 11 per record. Pages of several records cost less per record. 16 covers
/// that worst case with headroom.
const LABELLING_LINES_PER_RECORD: u64 = 16;

/// The bound on the summed weight of one compaction's labelling inputs.
///
/// This is a placeholder, not a measured limit: the first measured run on the
/// archive worker's memory limit sets it. Until then it is the largest weight the
/// labelling can account, so the line bound alone limits a compaction.
const COMPACTION_BYTES: u64 = u64::MAX;

/// The bounds one compaction runs under.
///
/// Canonical labelling holds an expanded copy of the segment's rows, so these
/// bounds are the memory the service gives one compaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionBudget {
    /// The bound on the size of PurRDF's canonical labelling in lines. The
    /// labelling counts terms, rows, references and blob declarations together.
    pub rows: u64,
    /// The bound on the summed weight of the labelling's inputs.
    pub bytes: u64,
}

impl CompactionBudget {
    /// The budget for a segment the store rolls.
    ///
    /// The line bound is `(segment_records + flush_records)` times the labelling
    /// lines one record may take. `segment_records` is a roll threshold: the store
    /// checks it after a whole flush is written, so a closed segment holds at most
    /// the threshold plus one flush of `flush_records` records. A single request
    /// larger than `flush_records` forms a flush of its own and can exceed this
    /// bound; the store's request-size limit is an open contract item and a
    /// segment so produced can be refused by size. The factor of 16 lines per
    /// record covers the measured worst case of 11, one record per page. The weight
    /// bound is a placeholder that admits any weight until a measured run sets it.
    #[must_use]
    pub fn for_segment_roll(segment_records: u64, flush_records: usize) -> Self {
        let flush_records = u64::try_from(flush_records).unwrap_or(u64::MAX);
        Self {
            rows: segment_records
                .saturating_add(flush_records)
                .saturating_mul(LABELLING_LINES_PER_RECORD),
            bytes: COMPACTION_BYTES,
        }
    }
}

/// Why a segment was not compacted. The segment is unchanged in every case.
#[derive(Debug)]
pub enum CompactError {
    /// The strict segment reader refused the file as damaged or unreadable.
    Read {
        /// The reader's refusal.
        source: SegmentError,
    },
    /// The file does not end at a valid commit: it is torn, carries a zero tail,
    /// or holds frames after its last commit. Only a closed segment is compacted.
    NotClosed {
        /// How the file ends.
        state: SegmentEndState,
    },
    /// PurRDF declined to write a canonical file. The sink received no bytes.
    Stopped {
        /// The first condition that prevented compaction.
        stop: CompactionStop,
    },
    /// PurRDF failed while reading or writing the canonical form.
    Purrdf {
        /// The cause.
        source: Cause,
    },
}

impl fmt::Display for CompactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { .. } => f.write_str("the segment was refused by the reader"),
            Self::NotClosed { state } => {
                write!(f, "the segment does not end at a valid commit: {state:?}")
            }
            Self::Stopped { stop } => write!(f, "the segment cannot be compacted: {stop:?}"),
            Self::Purrdf { .. } => f.write_str("PurRDF failed to compact the segment"),
        }
    }
}

impl StdError for CompactError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Read { source } => Some(source),
            Self::Purrdf { source } => Some(&**source),
            Self::NotClosed { .. } | Self::Stopped { .. } => None,
        }
    }
}

/// Compact the closed segment `sequence` held in `bytes` to canonical bytes.
///
/// The bytes are first read by the strict segment reader, so every file the store
/// would refuse at open is refused here too. The output holds the same records in
/// PurRDF's canonical form, with a sorted dictionary, packs, parity, a closing index
/// and a content digest. It is a new file: the caller owns the copy, its
/// verification and the decision to keep or delete the original.
///
/// # Errors
/// Returns [`CompactError::Read`] when the reader refuses the bytes,
/// [`CompactError::NotClosed`] when they do not end at a valid commit,
/// [`CompactError::Stopped`] when PurRDF refuses the canonical form (including a
/// segment over `budget`), and [`CompactError::Purrdf`] when PurRDF fails.
pub fn compact(
    bytes: &[u8],
    sequence: SegmentSequence,
    budget: CompactionBudget,
) -> Result<Vec<u8>, CompactError> {
    let segment = read(bytes, sequence).map_err(|source| CompactError::Read { source })?;
    if segment.end.state != SegmentEndState::AtValidCommit || segment.end.trailing_bytes != 0 {
        return Err(CompactError::NotClosed {
            state: segment.end.state,
        });
    }
    let graph = match read_gts(bytes, ReadCapacity::default()) {
        Ok(ReadGraph::Second(graph)) => graph,
        Ok(_) => {
            return Err(CompactError::Purrdf {
                source: Arc::new(NotGenerationTwo),
            });
        }
        Err(error) => {
            return Err(CompactError::Purrdf {
                source: Arc::new(error),
            });
        }
    };
    let [durability] = &graph.segment_durability[..] else {
        return Err(CompactError::Purrdf {
            source: Arc::new(NotOneSegment),
        });
    };
    let mut capacity = LabellingCapacity::new(budget.rows, budget.bytes);
    let compaction = compact_segment(
        &graph,
        durability.segment,
        None,
        Limit::ENGINE,
        &mut capacity,
        Vec::new(),
    )
    .map_err(|error| CompactError::Purrdf {
        source: Arc::new(error),
    })?
    .ok_or(CompactError::Purrdf {
        source: Arc::new(NotOneSegment),
    })?;
    match compaction.outcome {
        CompactionOutcome::Written(canonical) => Ok(canonical),
        CompactionOutcome::Stopped(stop) => Err(CompactError::Stopped { stop }),
        _ => Err(CompactError::Purrdf {
            source: Arc::new(UnknownOutcome),
        }),
    }
}

/// PurRDF read the file as something other than a generation-two file.
#[derive(Debug)]
struct NotGenerationTwo;

impl fmt::Display for NotGenerationTwo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the file is not generation two")
    }
}

impl StdError for NotGenerationTwo {}

/// The file's read does not hold exactly one segment with its own fold.
#[derive(Debug)]
struct NotOneSegment;

impl fmt::Display for NotOneSegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the file does not hold exactly one segment")
    }
}

impl StdError for NotOneSegment {}

/// PurRDF returned a compaction outcome this crate does not know.
#[derive(Debug)]
struct UnknownOutcome;

impl fmt::Display for UnknownOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PurRDF returned an unknown compaction outcome")
    }
}

impl StdError for UnknownOutcome {}
