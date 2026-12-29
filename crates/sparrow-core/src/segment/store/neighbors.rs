// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The records adjacent to one record in receipt order, across every source.
//!
//! Receipt order is the store's own order: segments by sequence, records by ordinal. The walk
//! reads one segment file at a time, outward from the anchor's segment. It opens the segments a
//! search of the same receipt interval opens, and reads one that retention deleted from its
//! archived copy, at its place in the order. Every record of a page shares the page's source and
//! receipt time, so the selection is decided per page and only the pages selected are decoded.
//! Each direction is bounded by a segment budget.

use super::{
    ArchiveAccess, ArchiveCoverage, Error, PageOf, SegmentSequence, SegmentStore, Window, unparsed,
};
use crate::segment::{Ordinal, SegmentPage, reader::Envelope};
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
    /// The segment budget ended the walk, so further records may be missing from this answer.
    ScanBudget,
}

/// The neighbors of one record in one direction, oldest first in receipt order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NeighborSide {
    /// The neighbors found, oldest first.
    pub records: Vec<Neighbor>,
    /// The segment files read in this direction, the anchor's included.
    pub segments_read: u64,
    /// Why the walk stopped.
    pub frontier: NeighborFrontier,
    /// The receipt times, in Unix milliseconds, that this side answers for beyond the anchor's
    /// own segment. A record received in them that the walk could not read may belong to this
    /// side. Empty when the anchor's segment held every record requested.
    pub reach: Range<u64>,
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
    /// How far the walk covered the segments that retention deleted.
    pub coverage: ArchiveCoverage,
}

/// The limits of one walk: the receipt interval a record must fall in and the most segment
/// files one direction may read.
#[derive(Clone, Debug)]
pub struct NeighborBounds {
    /// Receipt times in Unix milliseconds; a record outside it is neither returned nor counted.
    pub received: Range<u64>,
    /// The segment files one direction may read.
    pub max_segments: usize,
}

impl SegmentStore {
    /// The record `anchor` with the `before` records earlier than it and the `after` records
    /// later than it, in receipt order across every source, each side oldest first. A record
    /// whose source `keep` rejects, or whose receipt time lies outside `bounds.received`, is
    /// neither returned nor counted.
    ///
    /// Segments that retention deleted, the anchor's included, are read from the copies that
    /// `archive` gives. When it gives none, the walk goes on over the local segments, and
    /// [`Neighborhood::coverage`] with the `reach` of each side states what can be missing.
    ///
    /// # Errors
    /// `NOT_FOUND` when neither the store nor the archive holds segment `anchor.0`, when the
    /// anchor is not a record of it, and when `bounds.received` or `keep` rejects the anchor;
    /// `CANCELLED` when `cancellation` ends the walk; `STORAGE_FAILURE` when a segment cannot be
    /// read or parsed, when a listed archived copy is gone, and when the anchor's segment is not
    /// local and the archive cannot be read.
    pub fn neighbors(
        &self,
        anchor: (SegmentSequence, Ordinal),
        (before, after): (usize, usize),
        bounds: &NeighborBounds,
        archive: &ArchiveAccess,
        keep: &dyn Fn(&str) -> bool,
        cancellation: &crate::QueryCancellation,
    ) -> Result<Neighborhood, Error> {
        let missing = || {
            Error::new(
                "NOT_FOUND",
                format!("segment {} holds no record {}", anchor.0, anchor.1.get()),
            )
        };
        let window = Window {
            received: Some(&bounds.received),
            events: None,
        };
        let selection = self.selected(None, window, archive, &mut || cancellation.checkpoint())?;
        let mut earlier = Walk::new(Side::Earlier, before, anchor, bounds, keep);
        let mut later = Walk::new(Side::Later, after, anchor, bounds, keep);
        let found = self
            .with_held(anchor.0, None, true, || archive.clone(), |envelopes, page_of| {
                let found = record_at(anchor, envelopes, page_of)?.ok_or_else(missing)?;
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
                earlier.collect(anchor.0, envelopes, page_of)?;
                later.collect(anchor.0, envelopes, page_of)?;
                Ok(found)
            })?
            .ok_or_else(missing)??;
        let segments = &selection.segments;
        let at = segments.partition_point(|(sequence, _)| *sequence < anchor.0);
        let past = segments.partition_point(|(sequence, _)| *sequence <= anchor.0);
        let read = |walk: &mut Walk<'_>, order: &mut dyn Iterator<Item = &Listed>| {
            self.walk(walk, order, archive, cancellation)
        };
        let lost_earlier = read(&mut earlier, &mut segments[..at].iter().rev())?;
        let lost_later = read(&mut later, &mut segments[past..].iter())?;
        let mut coverage = selection.coverage;
        if (lost_earlier || lost_later) && coverage == ArchiveCoverage::NotConfigured {
            coverage = ArchiveCoverage::Unread {
                before_ms: segments
                    .last()
                    .map_or(u64::MAX, |(newest, _)| newest.get().saturating_add(1)),
                reason: "a segment was deleted during the read, and no archive is configured"
                    .to_owned(),
            };
        }
        let unread = match &coverage {
            ArchiveCoverage::Unread { before_ms, .. } => Some(*before_ms),
            ArchiveCoverage::Read | ArchiveCoverage::NotConfigured => None,
        };
        Ok(Neighborhood {
            earlier: earlier.finish(anchor, found.received_at_ms, unread),
            later: later.finish(anchor, found.received_at_ms, unread),
            anchor: found,
            coverage,
        })
    }

    /// Read the segments of `order`, outward from the anchor's, until `walk` ends. Returns whether
    /// a segment was gone and `archive` gives no copy to read in its place.
    fn walk(
        &self,
        walk: &mut Walk<'_>,
        order: &mut dyn Iterator<Item = &Listed>,
        archive: &ArchiveAccess,
        cancellation: &crate::QueryCancellation,
    ) -> Result<bool, Error> {
        // An archive that cannot be read is reported in the coverage and does not end the walk.
        let copies = match archive {
            ArchiveAccess::Directory(_) => archive,
            ArchiveAccess::NotConfigured | ArchiveAccess::Unreadable(_) => {
                &ArchiveAccess::NotConfigured
            }
        };
        let mut lost = false;
        for (sequence, length) in order {
            if walk.frontier.is_some() {
                break;
            }
            if walk.segments_read as usize >= walk.bounds.max_segments {
                walk.frontier = Some(NeighborFrontier::ScanBudget);
                break;
            }
            cancellation.checkpoint()?;
            walk.segments_read += 1;
            let access = || copies.clone();
            match self.with_held(*sequence, *length, true, access, |envelopes, page_of| {
                walk.collect(*sequence, envelopes, page_of)
            })? {
                Some(read) => read?,
                None if *copies == ArchiveAccess::NotConfigured => lost = true,
                None => {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        format!("segment {sequence} is not local, and its archived copy is gone"),
                    ));
                }
            }
        }
        Ok(lost)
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
}

/// A segment to read, and its length when it is local.
type Listed = (SegmentSequence, Option<u64>);

/// The record `at` names, from the page that holds it.
fn record_at(
    (sequence, ordinal): (SegmentSequence, Ordinal),
    envelopes: &[Envelope],
    page_of: &PageOf<'_>,
) -> Result<Option<Neighbor>, Error> {
    let wanted = ordinal.get()..ordinal.get().saturating_add(1);
    for (number, envelope) in (0_u64..).zip(envelopes) {
        if !envelope.holds_any_of(&wanted) {
            continue;
        }
        let page = page_of(number, envelope.clone()).map_err(|error| unparsed(sequence, &error))?;
        let index = (ordinal.get() - page.first.get()) as usize;
        let found = page.records().nth(index);
        return Ok(found.map(|bytes| neighbor(sequence, &page, index, bytes)));
    }
    Ok(None)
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

/// One direction of a walk and what it has found, in walk order.
struct Walk<'a> {
    side: Side,
    wanted: usize,
    anchor: (SegmentSequence, Ordinal),
    bounds: &'a NeighborBounds,
    keep: &'a dyn Fn(&str) -> bool,
    records: Vec<Neighbor>,
    segments_read: u64,
    frontier: Option<NeighborFrontier>,
}

impl<'a> Walk<'a> {
    fn new(
        side: Side,
        wanted: usize,
        anchor: (SegmentSequence, Ordinal),
        bounds: &'a NeighborBounds,
        keep: &'a dyn Fn(&str) -> bool,
    ) -> Self {
        Self {
            side,
            wanted,
            anchor,
            bounds,
            keep,
            records: Vec::new(),
            segments_read: u64::from(wanted > 0),
            frontier: (wanted == 0).then_some(NeighborFrontier::RequestedCount),
        }
    }

    /// Whether the record `ordinal` of segment `sequence` lies on this side of the anchor.
    fn holds(&self, sequence: SegmentSequence, ordinal: u64) -> bool {
        let at = (sequence, Ordinal::new(ordinal));
        match self.side {
            Side::Earlier => at < self.anchor,
            Side::Later => at > self.anchor,
        }
    }

    /// Append the selected records of one segment in walk order, up to the count wanted.
    fn collect(
        &mut self,
        sequence: SegmentSequence,
        envelopes: &[Envelope],
        page_of: &PageOf<'_>,
    ) -> Result<(), Error> {
        let mut pages: Vec<(u64, &Envelope)> = (0_u64..).zip(envelopes).collect();
        if self.side == Side::Earlier {
            pages.reverse();
        }
        let own = self.anchor.1.get();
        let beside = match self.side {
            _ if sequence != self.anchor.0 => 0..u64::MAX,
            Side::Earlier => 0..own,
            Side::Later => own.saturating_add(1)..u64::MAX,
        };
        for (number, envelope) in pages {
            if self.frontier.is_some() {
                break;
            }
            if !self.bounds.received.contains(&envelope.received_ms.0)
                || !envelope.holds_any_of(&beside)
                || !(self.keep)(envelope.source.as_str())
            {
                continue;
            }
            let page =
                page_of(number, envelope.clone()).map_err(|error| unparsed(sequence, &error))?;
            let mut held: Vec<(usize, &[u8])> = page
                .records()
                .enumerate()
                .filter(|(index, _)| self.holds(sequence, page.first.get() + *index as u64))
                .collect();
            if self.side == Side::Earlier {
                held.reverse();
            }
            held.truncate(self.wanted - self.records.len());
            self.records.extend(
                held.into_iter()
                    .map(|(index, bytes)| neighbor(sequence, &page, index, bytes)),
            );
            if self.records.len() == self.wanted {
                self.frontier = Some(NeighborFrontier::RequestedCount);
            }
        }
        Ok(())
    }

    /// The side of an anchor received at `anchor_ms`, once no segment is left to read.
    ///
    /// `unread` is the `before_ms` of an unread archive. Retention deleted only segments older
    /// than the newest local one, so an unread side can miss records wherever a deleted segment
    /// lies on it: the earlier side always, the later side only when the anchor is older than the
    /// newest local segment. Receipt times are not ordered along the walk, so such a side keeps
    /// the whole window, not the span to its furthest record.
    fn finish(
        mut self,
        anchor: (SegmentSequence, Ordinal),
        anchor_ms: u64,
        unread: Option<u64>,
    ) -> NeighborSide {
        let frontier = self.frontier.unwrap_or(NeighborFrontier::ScopeBoundary);
        let full = frontier == NeighborFrontier::RequestedCount;
        let furthest = self.records.last().filter(|_| full);
        let within_anchor = full && self.segments_read == 1;
        let may_miss = unread.is_some_and(|before| match self.side {
            Side::Earlier => true,
            Side::Later => anchor.0.get().saturating_add(1) < before,
        }) && !within_anchor;
        let reach = match (furthest, self.side) {
            _ if self.wanted == 0 => 0..0,
            _ if unread.is_some() && !may_miss => 0..0,
            _ if may_miss => self.bounds.received.clone(),
            (Some(found), _) if found.sequence == self.anchor.0 => 0..0,
            (Some(found), Side::Earlier) => found.received_at_ms..anchor_ms.saturating_add(1),
            (Some(found), Side::Later) => anchor_ms..found.received_at_ms.saturating_add(1),
            (None, Side::Earlier) => self.bounds.received.start..anchor_ms.saturating_add(1),
            (None, Side::Later) => anchor_ms..self.bounds.received.end,
        };
        if self.side == Side::Earlier {
            self.records.reverse();
        }
        NeighborSide {
            records: self.records,
            segments_read: self.segments_read,
            frontier,
            reach,
        }
    }
}
