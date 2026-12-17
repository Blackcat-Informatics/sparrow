// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The records adjacent to one record in receipt order, across every source.
//!
//! Receipt order is the store's own order: segments by sequence, records by ordinal. The walk
//! reads whole segment files, one at a time, outward from the anchor's segment, so it needs no
//! index. Each direction is bounded by a segment budget, and a walk that reaches the retention
//! floor stops there: records before the floor were retired to the archive and are not read.

use super::directory;
use super::{Error, SegmentSequence, SegmentStore};
use crate::segment::Ordinal;
use std::ops::Range;

/// One record next to the anchor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Neighbor {
    /// The segment that holds the record.
    pub sequence: SegmentSequence,
    /// The record's ordinal within its segment.
    pub ordinal: Ordinal,
    /// The record's source label.
    pub source: String,
    /// The receipt time of the record's page in Unix milliseconds.
    pub received_at_ms: u64,
    /// The record's source time in UTC nanoseconds, or `None` when it has none.
    pub source_time_ns: Option<i64>,
    /// The record's bytes, exactly as appended.
    pub bytes: Vec<u8>,
}

/// Why a directional walk stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NeighborFrontier {
    /// The requested number of neighbors was found.
    RequestedCount,
    /// No segment remains in that direction.
    ScopeBoundary,
    /// The segment budget or the retention floor ended the walk, so nearer records may be
    /// missing from this answer.
    Limited,
}

/// The neighbors of one record in one direction, oldest first in receipt order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NeighborSide {
    /// The retained neighbors, oldest first.
    pub records: Vec<Neighbor>,
    /// The segment files read in this direction.
    pub segments_read: u64,
    /// Why the walk stopped.
    pub frontier: NeighborFrontier,
}

/// The limits of one walk: the receipt interval a record must fall in, the retention floor
/// and the most segment files one direction may read.
#[derive(Clone, Debug)]
pub struct NeighborBounds {
    /// Receipt times in Unix milliseconds; a record outside it is neither returned nor counted.
    pub received: Range<u64>,
    /// The receipt time before which records were retired to the archive.
    pub floor_ms: u64,
    /// The segment files one direction may read.
    pub max_segments: usize,
}

impl SegmentStore {
    /// The `before` records earlier than `anchor` and the `after` records later than it, in
    /// receipt order across every source, each side oldest first. A record `keep` rejects is
    /// neither returned nor counted.
    ///
    /// # Errors
    /// `NOT_FOUND` when the anchor's segment is not held or the anchor is not a record of it,
    /// and the store's error when a segment cannot be read or parsed.
    pub fn neighbors(
        &self,
        anchor: (SegmentSequence, Ordinal),
        (before, after): (usize, usize),
        bounds: &NeighborBounds,
        keep: &dyn Fn(&Neighbor) -> bool,
    ) -> Result<(NeighborSide, NeighborSide), Error> {
        let sequences = directory::segment_sequences(&self.dir)?;
        let at = sequences.binary_search(&anchor.0).map_err(|_| {
            Error::new(
                "NOT_FOUND",
                format!("no segment {} in this store", anchor.0),
            )
        })?;
        // The anchor's own segment is read by both walks; each keeps only its side of the anchor.
        let earlier = self.walk(
            sequences[..=at].iter().rev().copied(),
            Walk {
                anchor,
                side: Side::Earlier,
                wanted: before,
                bounds,
                keep,
            },
        )?;
        let later = self.walk(
            sequences[at..].iter().copied(),
            Walk {
                anchor,
                side: Side::Later,
                wanted: after,
                bounds,
                keep,
            },
        )?;
        Ok((earlier, later))
    }

    /// The one record `ordinal` of segment `sequence`, with its page's receipt time and source.
    ///
    /// # Errors
    /// `NOT_FOUND` when the segment is not held or holds no record at `ordinal`, and the
    /// store's error when the segment cannot be read or parsed.
    pub fn neighbor(&self, sequence: SegmentSequence, ordinal: Ordinal) -> Result<Neighbor, Error> {
        self.read_segment_neighbors(sequence)?
            .into_iter()
            .find(|neighbor| neighbor.ordinal == ordinal)
            .ok_or_else(|| {
                Error::new(
                    "NOT_FOUND",
                    format!("segment {sequence} holds no record {}", ordinal.get()),
                )
            })
    }

    fn walk(
        &self,
        order: impl Iterator<Item = SegmentSequence>,
        walk: Walk<'_>,
    ) -> Result<NeighborSide, Error> {
        let mut records = Vec::new();
        let mut segments_read = 0_u64;
        let frontier = 'segments: {
            if walk.wanted == 0 {
                break 'segments NeighborFrontier::RequestedCount;
            }
            for sequence in order {
                if segments_read as usize >= walk.bounds.max_segments {
                    break 'segments NeighborFrontier::Limited;
                }
                segments_read += 1;
                let mut segment = self.read_segment_neighbors(sequence)?;
                if walk.side == Side::Earlier {
                    segment.reverse();
                }
                for neighbor in segment {
                    if sequence == walk.anchor.0 && !walk.side.holds(&neighbor, walk.anchor.1) {
                        continue;
                    }
                    if !walk.bounds.received.contains(&neighbor.received_at_ms)
                        || !(walk.keep)(&neighbor)
                    {
                        continue;
                    }
                    if neighbor.received_at_ms < walk.bounds.floor_ms {
                        break 'segments NeighborFrontier::Limited;
                    }
                    records.push(neighbor);
                    if records.len() == walk.wanted {
                        break 'segments NeighborFrontier::RequestedCount;
                    }
                }
            }
            NeighborFrontier::ScopeBoundary
        };
        if walk.side == Side::Earlier {
            records.reverse();
        }
        Ok(NeighborSide {
            records,
            segments_read,
            frontier,
        })
    }

    /// Every record of one segment, in ordinal order, with its page's receipt time and source.
    fn read_segment_neighbors(&self, sequence: SegmentSequence) -> Result<Vec<Neighbor>, Error> {
        let path = self.dir.join(sequence.file_name());
        let bytes = std::fs::read(&path).map_err(|source| {
            Error::new(
                "STORAGE_FAILURE",
                format!("could not read segment {sequence}: {source}"),
            )
        })?;
        let read = crate::segment::read(&bytes, sequence).map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("segment {sequence} does not parse: {error}"),
            )
        })?;
        let mut out = Vec::new();
        for page in &read.pages {
            for (index, record) in page.records().enumerate() {
                out.push(Neighbor {
                    sequence,
                    ordinal: Ordinal::new(page.first.get() + index as u64),
                    source: page.source.as_str().to_owned(),
                    received_at_ms: page.received_from_ms,
                    source_time_ns: page.source_time_ns(index),
                    bytes: record.to_vec(),
                });
            }
        }
        Ok(out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Earlier,
    Later,
}

impl Side {
    /// Whether a record of the anchor's own segment lies on this side of the anchor.
    fn holds(self, neighbor: &Neighbor, anchor: Ordinal) -> bool {
        match self {
            Self::Earlier => neighbor.ordinal < anchor,
            Self::Later => neighbor.ordinal > anchor,
        }
    }
}

struct Walk<'a> {
    anchor: (SegmentSequence, Ordinal),
    side: Side,
    wanted: usize,
    bounds: &'a NeighborBounds,
    keep: &'a dyn Fn(&Neighbor) -> bool,
}
