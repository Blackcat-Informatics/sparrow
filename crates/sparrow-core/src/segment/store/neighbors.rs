// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The records adjacent to one record in receipt order, across every source.
//!
//! Receipt order is the store's own order: segments by sequence, records by ordinal. The walk
//! reads whole segment files, one at a time, outward from the anchor's segment, so it needs no
//! index. Every record of a page shares the page's source and receipt time, so the selection
//! is decided per page and only the records kept are copied. A closed segment whose catalogued
//! receipt range misses the requested interval is not read. Each direction is bounded by a
//! segment budget, and a walk that reaches the retention floor stops there: records before the
//! floor were retired to the archive and are not read.

use super::directory;
use super::{Error, SegmentSequence, SegmentStore};
use crate::segment::{Ordinal, SegmentPage, SegmentRead};
use std::ops::Range;

/// One record of a neighborhood.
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
    /// The segment budget or the retention floor ended the walk, or a segment was retired
    /// while the walk ran, so nearer records may be missing from this answer.
    Limited,
}

/// The neighbors of one record in one direction, oldest first in receipt order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NeighborSide {
    /// The retained neighbors, oldest first.
    pub records: Vec<Neighbor>,
    /// The segment files read in this direction, the anchor's included.
    pub segments_read: u64,
    /// Why the walk stopped.
    pub frontier: NeighborFrontier,
}

/// An anchor record with its neighbors on each side.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Neighborhood {
    /// The anchor record.
    pub anchor: Neighbor,
    /// The records before the anchor, oldest first.
    pub earlier: NeighborSide,
    /// The records after the anchor, oldest first.
    pub later: NeighborSide,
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
    /// The record `anchor` with the `before` records earlier than it and the `after` records
    /// later than it, in receipt order across every source, each side oldest first. A record
    /// whose source `keep` rejects, or whose receipt time lies outside `bounds.received`, is
    /// neither returned nor counted. The earlier side reports [`NeighborFrontier::Limited`]
    /// when `bounds.received` starts before the retention floor and the walk did not find its
    /// count, because the retired records were not read.
    ///
    /// # Errors
    /// `NOT_FOUND` when the store holds no segment `anchor.0`, when the anchor is not a record
    /// of it, and when `bounds.received` or `keep` rejects the anchor; `CANCELLED` when
    /// `cancellation` ends the walk; `STORAGE_FAILURE` when a segment cannot be read or parsed.
    pub fn neighbors(
        &self,
        anchor: (SegmentSequence, Ordinal),
        (before, after): (usize, usize),
        bounds: &NeighborBounds,
        keep: &dyn Fn(&str) -> bool,
        cancellation: &crate::QueryCancellation,
    ) -> Result<Neighborhood, Error> {
        let missing = || {
            Error::new(
                "NOT_FOUND",
                format!("segment {} holds no record {}", anchor.0, anchor.1.get()),
            )
        };
        let sequences = directory::segment_sequences(&self.dir)?;
        let at = sequences.binary_search(&anchor.0).map_err(|_| missing())?;
        let bytes = self.segment_bytes(anchor.0)?.ok_or_else(missing)?;
        let read = parse(&bytes, anchor.0)?;
        let found = read
            .pages
            .iter()
            .find_map(|page| {
                let index = anchor.1.get().checked_sub(page.first.get())?;
                if index >= page.record_count() {
                    return None;
                }
                let index = usize::try_from(index).ok()?;
                Some(neighbor(anchor.0, page, index, page.records().nth(index)?))
            })
            .ok_or_else(missing)?;
        if !bounds.received.contains(&found.received_at_ms) || !keep(&found.source) {
            return Err(Error::new(
                "NOT_FOUND",
                format!(
                    "segment {} record {} lies outside the requested receipt interval or sources",
                    anchor.0,
                    anchor.1.get()
                ),
            ));
        }
        let mut earlier = self.walk(
            &read,
            sequences[..at].iter().rev().copied(),
            &Walk {
                anchor,
                side: Side::Earlier,
                wanted: before,
                bounds,
                keep,
                cancellation,
            },
        )?;
        let later = self.walk(
            &read,
            sequences[at + 1..].iter().copied(),
            &Walk {
                anchor,
                side: Side::Later,
                wanted: after,
                bounds,
                keep,
                cancellation,
            },
        )?;
        // Records received before the floor were retired with their segments, so an earlier
        // walk that ran out of segments has not seen them when the interval reaches below it.
        if bounds.received.start < bounds.floor_ms
            && earlier.frontier == NeighborFrontier::ScopeBoundary
        {
            earlier.frontier = NeighborFrontier::Limited;
        }
        Ok(Neighborhood {
            anchor: found,
            earlier,
            later,
        })
    }

    /// One direction: the anchor's own segment `own`, then `order` outward from it.
    fn walk(
        &self,
        own: &SegmentRead<'_>,
        order: impl Iterator<Item = SegmentSequence>,
        walk: &Walk<'_>,
    ) -> Result<NeighborSide, Error> {
        let mut records = Vec::new();
        let mut segments_read = 0_u64;
        let frontier = 'segments: {
            if walk.wanted == 0 {
                break 'segments NeighborFrontier::RequestedCount;
            }
            segments_read = 1;
            if let Some(frontier) = walk.collect(own, walk.anchor.0, &mut records) {
                break 'segments frontier;
            }
            for sequence in order {
                if self.misses(sequence, &walk.bounds.received) {
                    continue;
                }
                if segments_read as usize >= walk.bounds.max_segments {
                    break 'segments NeighborFrontier::Limited;
                }
                walk.cancellation.checkpoint()?;
                segments_read += 1;
                // A segment the retention pass deleted while the walk ran held records that
                // are now in the archive only.
                let Some(bytes) = self.segment_bytes(sequence)? else {
                    break 'segments NeighborFrontier::Limited;
                };
                let read = parse(&bytes, sequence)?;
                if let Some(frontier) = walk.collect(&read, sequence, &mut records) {
                    break 'segments frontier;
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

    /// Whether the published range of the closed segment `sequence` shows that it holds no
    /// record received within `received`. The open segment has no published range and is
    /// always read. The ranges lock is never held across I/O, so a reader never waits on a
    /// writer.
    pub(super) fn misses(&self, sequence: SegmentSequence, received: &Range<u64>) -> bool {
        let ranges = self
            .ranges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match ranges.get(&sequence) {
            None => false,
            Some(None) => true,
            Some(Some((least, greatest))) => *greatest < received.start || *least >= received.end,
        }
    }

    /// The bytes of segment `sequence`, or `None` when its file is gone.
    fn segment_bytes(&self, sequence: SegmentSequence) -> Result<Option<Vec<u8>>, Error> {
        match std::fs::read(self.dir.join(sequence.file_name())) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(Error::new(
                "STORAGE_FAILURE",
                format!("could not read segment {sequence}: {source}"),
            )),
        }
    }
}

fn parse(bytes: &[u8], sequence: SegmentSequence) -> Result<SegmentRead<'_>, Error> {
    crate::segment::read(bytes, sequence).map_err(|error| {
        Error::new(
            "STORAGE_FAILURE",
            format!("segment {sequence} does not parse: {error}"),
        )
    })
}

/// The record at `index` of `page`, copied out.
fn neighbor(
    sequence: SegmentSequence,
    page: &SegmentPage<'_>,
    index: usize,
    bytes: &[u8],
) -> Neighbor {
    Neighbor {
        sequence,
        ordinal: Ordinal::new(page.first.get() + index as u64),
        source: page.source.as_str().to_owned(),
        received_at_ms: page.received_from_ms,
        source_time_ns: page.source_time_ns(index),
        bytes: bytes.to_vec(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Earlier,
    Later,
}

impl Side {
    /// Whether the record `ordinal` of the anchor's own segment lies on this side of the anchor.
    fn holds(self, ordinal: u64, anchor: Ordinal) -> bool {
        match self {
            Self::Earlier => ordinal < anchor.get(),
            Self::Later => ordinal > anchor.get(),
        }
    }
}

struct Walk<'a> {
    anchor: (SegmentSequence, Ordinal),
    side: Side,
    wanted: usize,
    bounds: &'a NeighborBounds,
    keep: &'a dyn Fn(&str) -> bool,
    /// Checked before each further segment is read.
    cancellation: &'a crate::QueryCancellation,
}

impl Walk<'_> {
    /// Append the selected records of one segment to `records` in walk order, and return the
    /// frontier when the walk ends inside it.
    fn collect(
        &self,
        read: &SegmentRead<'_>,
        sequence: SegmentSequence,
        records: &mut Vec<Neighbor>,
    ) -> Option<NeighborFrontier> {
        let mut pages: Vec<&SegmentPage<'_>> = read.pages.iter().collect();
        if self.side == Side::Earlier {
            pages.reverse();
        }
        for page in pages {
            if !self.bounds.received.contains(&page.received_from_ms)
                || !(self.keep)(page.source.as_str())
            {
                continue;
            }
            let mut held: Vec<(usize, &[u8])> = page
                .records()
                .enumerate()
                .filter(|(index, _)| {
                    sequence != self.anchor.0
                        || self
                            .side
                            .holds(page.first.get() + *index as u64, self.anchor.1)
                })
                .collect();
            // Only a page on this side of the anchor can end the walk at the floor.
            if held.is_empty() {
                continue;
            }
            if page.received_from_ms < self.bounds.floor_ms {
                return Some(NeighborFrontier::Limited);
            }
            if self.side == Side::Earlier {
                held.reverse();
            }
            for (index, bytes) in held {
                records.push(neighbor(sequence, page, index, bytes));
                if records.len() == self.wanted {
                    return Some(NeighborFrontier::RequestedCount);
                }
            }
        }
        None
    }
}
