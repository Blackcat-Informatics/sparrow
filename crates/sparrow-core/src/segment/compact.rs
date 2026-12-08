// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Compaction of one closed segment to PurRDF's canonical form.

use std::{error::Error as StdError, fmt};

use purrdf::gts::v2::{
    CompactionOutcome, CompactionStop, ReadCapacity, ReadGraph, compact_segment, read as read_gts,
};
use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};

use super::error::Cause;

/// The bounds one compaction runs under.
///
/// Canonical labelling holds an expanded copy of every row of the segment, so
/// the bounds are the memory the service gives one compaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionBudget {
    /// The most rows the segment may hold. A segment is bounded by its roll at
    /// this many records.
    pub rows: u64,
    /// The most bytes of labelling weight the segment may sum to.
    pub bytes: u64,
}

/// Why a segment was not compacted.
#[derive(Debug)]
pub enum CompactError {
    /// PurRDF could not read the segment.
    Unreadable {
        /// The cause.
        source: Cause,
    },
    /// The file is not a generation-two file with exactly one segment, whole to
    /// its end.
    NotWhole {
        /// The segments the read found.
        segments: usize,
        /// The regions the read left out.
        left_out: u64,
    },
    /// PurRDF declined to write a canonical file, for the named reason. The
    /// segment is unchanged and still the only copy.
    Stopped {
        /// The first condition that prevented compaction.
        reason: String,
    },
    /// PurRDF failed while compacting.
    Write {
        /// The cause.
        source: Cause,
    },
}

impl fmt::Display for CompactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable { .. } => f.write_str("the segment could not be read"),
            Self::NotWhole { segments, left_out } => write!(
                f,
                "the file is not one whole segment: {segments} segments, {left_out} regions left out"
            ),
            Self::Stopped { reason } => write!(f, "the segment cannot be compacted: {reason}"),
            Self::Write { .. } => f.write_str("the segment could not be compacted"),
        }
    }
}

impl StdError for CompactError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Unreadable { source } | Self::Write { source } => Some(&**source),
            Self::NotWhole { .. } | Self::Stopped { .. } => None,
        }
    }
}

/// Compact the closed segment in `bytes` to canonical bytes.
///
/// The output holds the same records, with a sorted dictionary, packs, parity, a
/// closing index and a content digest. It is a new file: the caller owns the
/// copy, the verification and the decision to keep or delete the original.
///
/// # Errors
/// Returns [`CompactError::Unreadable`] when PurRDF cannot read the bytes,
/// [`CompactError::NotWhole`] when the file is a torn or multi-segment file,
/// [`CompactError::Stopped`] when PurRDF refuses the canonical form (including a
/// segment over `budget`), and [`CompactError::Write`] when PurRDF fails while
/// writing.
pub fn compact(bytes: &[u8], budget: CompactionBudget) -> Result<Vec<u8>, CompactError> {
    let graph = match read_gts(bytes, ReadCapacity::default()) {
        Ok(ReadGraph::Second(graph)) => graph,
        Ok(_) => {
            return Err(CompactError::NotWhole {
                segments: 0,
                left_out: 0,
            });
        }
        Err(error) => {
            return Err(CompactError::Unreadable {
                source: std::sync::Arc::new(ReadFailure(format!("{error:?}"))),
            });
        }
    };
    let ordinals: Vec<u64> = graph
        .segment_durability
        .iter()
        .map(|segment| segment.segment)
        .collect();
    let [ordinal] = ordinals[..] else {
        return Err(CompactError::NotWhole {
            segments: ordinals.len(),
            left_out: graph.left_out,
        });
    };
    let mut capacity = LabellingCapacity::new(budget.rows, budget.bytes);
    let compaction = compact_segment(
        &graph,
        ordinal,
        None,
        Limit::ENGINE,
        &mut capacity,
        Vec::new(),
    )
    .map_err(|error| CompactError::Write {
        source: std::sync::Arc::new(ReadFailure(format!("{error:?}"))),
    })?
    .ok_or(CompactError::NotWhole {
        segments: ordinals.len(),
        left_out: graph.left_out,
    })?;
    if compaction.left_out != 0 {
        return Err(CompactError::NotWhole {
            segments: ordinals.len(),
            left_out: compaction.left_out,
        });
    }
    match compaction.outcome {
        CompactionOutcome::Written(sink) => Ok(sink),
        CompactionOutcome::Stopped(stop) => Err(CompactError::Stopped {
            reason: stop_reason(&stop),
        }),
        _ => Err(CompactError::Stopped {
            reason: "an outcome this reader does not know".to_owned(),
        }),
    }
}

fn stop_reason(stop: &CompactionStop) -> String {
    format!("{stop:?}")
}

/// A PurRDF error kept as text, because the library's errors are debug values.
#[derive(Debug)]
struct ReadFailure(String);

impl fmt::Display for ReadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for ReadFailure {}
