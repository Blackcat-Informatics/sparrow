// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! How a flush is cut into pages: which records share a page, which page and
//! ordinal each record takes, and how a page frames its records.

use std::{collections::HashMap, ops::Range};

use super::{
    error::{EndsFault, SegmentError},
    types::{NO_SOURCE_TIME_NS, Ordinal, SegmentBatch},
};
use crate::format::Format;

/// The most bytes a page holds, unless it is one record that is longer.
pub(super) const PAGE_BYTES_MAX: usize = 1 << 20;
/// The most records a page holds.
pub(super) const PAGE_RECORDS_MAX: usize = 16_384;
/// The most pages in one row group. A page has at most 11 rows, so a group's fold
/// holds at most 372 x 11 = 4,092 rows, under the 4,095 rows at which PurRDF starts a
/// second `Quads` frame, and is written as one.
pub(super) const GROUP_PAGES_MAX: usize = 372;
/// The longest record the writer accepts: PurRDF's default reader admits this
/// many stored bytes in one frame.
pub(crate) const RECORD_BYTES_MAX: usize = 1 << 26;
/// The last receipt time a time value holds, in Unix milliseconds: 9999-12-31T23:59:59.999Z,
/// the last instant PurRDF's `xsd:dateTime` writer formats.
pub(super) const RECEIVED_AT_MS_MAX: u64 = 253_402_300_799_999;
/// The page number space: page numbers are written as 10 decimal digits.
pub(super) const PAGES_MAX: u64 = 10_000_000_000;

/// One record in layout order: the batch that holds it and its byte range there.
#[derive(Clone, Debug)]
pub(super) struct Placed {
    pub(super) batch: usize,
    /// The record's index in its batch.
    pub(super) record: usize,
    pub(super) bytes: Range<usize>,
}

/// One page of a flush.
#[derive(Clone, Debug)]
pub(super) struct PagePlan {
    /// The page's records, as indexes into [`Layout::records`].
    pub(super) records: Range<usize>,
    /// The batch of the page's first record, which names its source and format.
    pub(super) batch: usize,
    /// The least and greatest receipt time of the page's records in Unix
    /// milliseconds.
    pub(super) received_ms: (u64, u64),
    /// The least and greatest source time of the page's records in Unix
    /// milliseconds, rounded down, or `None` when no record has one.
    pub(super) event_ms: Option<(u64, u64)>,
}

/// A flush laid out in pages. The record at index `i` of `records` has the
/// ordinal `first_ordinal + i`, and the page at index `i` of `pages` has the page
/// number `first_page + i`.
#[derive(Debug)]
pub(super) struct Layout {
    pub(super) first_ordinal: u64,
    pub(super) records: Vec<Placed>,
    pub(super) pages: Vec<PagePlan>,
    /// The ordinals each batch of the flush received, in input order.
    pub(super) ranges: Vec<Range<Ordinal>>,
}

/// Records of one page key: records sharing it are laid out together.
#[derive(Hash, PartialEq, Eq)]
struct PageKey<'a> {
    source: &'a str,
    format: Format,
}

/// Check one batch against the rules of the writer's input.
pub(super) fn check_batch(index: usize, batch: &SegmentBatch<'_>) -> Result<(), SegmentError> {
    if batch.received_at_ms > RECEIVED_AT_MS_MAX {
        return Err(SegmentError::ReceiptTime {
            batch: index,
            received_at_ms: batch.received_at_ms,
        });
    }
    if !batch.source_times_ns.is_empty() && batch.source_times_ns.len() != batch.ends.len() {
        return Err(SegmentError::SourceTimeCount {
            batch: index,
            found: batch.source_times_ns.len(),
            records: batch.ends.len(),
        });
    }
    for (record, source_at_ns) in batch.source_times_ns.iter().copied().enumerate() {
        if source_at_ns < 0 && source_at_ns != NO_SOURCE_TIME_NS {
            return Err(SegmentError::SourceTime {
                batch: index,
                record,
                source_at_ns,
            });
        }
    }
    let mut previous = 0;
    for (record, end) in batch.ends.iter().enumerate() {
        if *end < previous {
            return Err(SegmentError::RecordEnds {
                batch: index,
                fault: EndsFault::Decreasing { record },
            });
        }
        previous = *end;
    }
    if previous != batch.bytes.len() {
        return Err(SegmentError::RecordEnds {
            batch: index,
            fault: EndsFault::NotCovering {
                last_end: previous,
                length: batch.bytes.len(),
            },
        });
    }
    let mut start = 0;
    for (record, end) in batch.ends.iter().enumerate() {
        let length = *end - start;
        if length > RECORD_BYTES_MAX {
            return Err(SegmentError::RecordTooLong {
                batch: index,
                record,
                length,
            });
        }
        start = *end;
    }
    Ok(())
}

/// The batches of a flush grouped by page key, the keys in order of first
/// appearance and each key's batches in input order. A batch with no records
/// joins no group.
fn group_by_key(flush: &[SegmentBatch<'_>]) -> Vec<Vec<usize>> {
    let mut group_of = HashMap::<PageKey<'_>, usize>::new();
    let mut groups = Vec::<Vec<usize>>::new();
    for (index, batch) in flush.iter().enumerate() {
        if batch.ends.is_empty() {
            continue;
        }
        let key = PageKey {
            source: batch.source.as_str(),
            format: batch.format,
        };
        let group = *group_of.entry(key).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        if let Some(members) = groups.get_mut(group) {
            members.push(index);
        }
    }
    groups
}

/// Cut the records of one group into pages: a page holds at most
/// `page_bytes_max` bytes and [`PAGE_RECORDS_MAX`] records, and a record
/// longer than the byte limit is a page of its own.
fn cut_pages(
    flush: &[SegmentBatch<'_>],
    records: &[Placed],
    group: Range<usize>,
    page_bytes_max: usize,
    pages: &mut Vec<PagePlan>,
) {
    let mut open: Option<(usize, usize)> = None;
    for at in group.clone() {
        let Some(record) = records.get(at) else {
            continue;
        };
        let length = record.bytes.len();
        if let Some((start, bytes)) = open {
            let fits = bytes + length <= page_bytes_max && at - start < PAGE_RECORDS_MAX;
            if fits {
                open = Some((start, bytes + length));
                continue;
            }
            push_page(flush, records, pages, start..at);
            open = None;
        }
        if length > page_bytes_max {
            push_page(flush, records, pages, at..at + 1);
        } else {
            open = Some((at, length));
        }
    }
    if let Some((start, _)) = open {
        push_page(flush, records, pages, start..group.end);
    }
}

/// The source time of record `record` of `batch` in Unix milliseconds, rounded down, or
/// `None` when the record has no source time.
pub(super) fn source_time_ms(batch: &SegmentBatch<'_>, record: usize) -> Option<u64> {
    let at = batch.source_times_ns.get(record).copied()?;
    // A time before the epoch is refused by `check_batch`; only the absent value is negative.
    u64::try_from(at).ok().map(|ns| ns / 1_000_000)
}

/// The source time of record `record` of `batch` in Unix nanoseconds, or
/// [`NO_SOURCE_TIME_NS`] when the record has none.
pub(super) fn source_time_ns(batch: &SegmentBatch<'_>, record: usize) -> i64 {
    batch
        .source_times_ns
        .get(record)
        .copied()
        .unwrap_or(NO_SOURCE_TIME_NS)
}

/// Add the page of `range`, with the extrema of its records' receipt and event
/// times.
fn push_page(
    flush: &[SegmentBatch<'_>],
    records: &[Placed],
    pages: &mut Vec<PagePlan>,
    range: Range<usize>,
) {
    let batch = records.get(range.start).map_or(0, |record| record.batch);
    let mut received: Option<(u64, u64)> = None;
    let mut events: Option<(u64, u64)> = None;
    for placed in records.get(range.clone()).unwrap_or_default() {
        let Some(owner) = flush.get(placed.batch) else {
            continue;
        };
        let at = owner.received_at_ms;
        received = Some(received.map_or((at, at), |(least, greatest)| {
            (least.min(at), greatest.max(at))
        }));
        if let Some(at) = source_time_ms(owner, placed.record) {
            events = Some(events.map_or((at, at), |(least, greatest)| {
                (least.min(at), greatest.max(at))
            }));
        }
    }
    pages.push(PagePlan {
        records: range,
        batch,
        received_ms: received.unwrap_or_default(),
        event_ms: events,
    });
}

/// Lay a flush out in pages.
///
/// Every batch is checked first; the first inconsistent batch refuses the whole
/// flush. Records that share a page key are laid out together, the keys in order
/// of first appearance, each batch's records contiguous and in order. A page
/// holds at most `page_bytes_max` bytes unless it is one longer record. Ordinals
/// continue from `first_ordinal` and page numbers from `first_page`.
///
/// # Errors
/// Returns the refusal of the first inconsistent batch, or
/// [`SegmentError::Exhausted`] when a counter would pass its range.
pub(super) fn plan(
    flush: &[SegmentBatch<'_>],
    first_page: u64,
    first_ordinal: u64,
    page_bytes_max: usize,
) -> Result<Layout, SegmentError> {
    for (index, batch) in flush.iter().enumerate() {
        check_batch(index, batch)?;
    }
    let groups = group_by_key(flush);
    let mut layout = Layout {
        first_ordinal,
        records: Vec::new(),
        pages: Vec::new(),
        ranges: vec![Ordinal::new(first_ordinal)..Ordinal::new(first_ordinal); flush.len()],
    };
    let mut group_ends = Vec::with_capacity(groups.len());
    for members in &groups {
        for &index in members {
            let Some(batch) = flush.get(index) else {
                continue;
            };
            let began = layout.records.len();
            let mut start = 0;
            for (record, end) in batch.ends.iter().enumerate() {
                layout.records.push(Placed {
                    batch: index,
                    record,
                    bytes: start..*end,
                });
                start = *end;
            }
            if let Some(range) = layout.ranges.get_mut(index) {
                *range = ordinal_at(first_ordinal, began)?
                    ..ordinal_at(first_ordinal, layout.records.len())?;
            }
        }
        group_ends.push(layout.records.len());
    }
    let mut group_start = 0;
    for end in group_ends {
        cut_pages(
            flush,
            &layout.records,
            group_start..end,
            page_bytes_max,
            &mut layout.pages,
        );
        group_start = end;
    }
    let pages = u64::try_from(layout.pages.len())
        .map_err(|_| SegmentError::Exhausted { counter: "page" })?;
    if first_page
        .checked_add(pages)
        .is_none_or(|next| next > PAGES_MAX)
    {
        return Err(SegmentError::Exhausted { counter: "page" });
    }
    Ok(layout)
}

impl Layout {
    /// The ordinal of the record at `index` of the layout.
    pub(super) fn ordinal(&self, index: usize) -> Result<u64, SegmentError> {
        ordinal_at(self.first_ordinal, index).map(Ordinal::get)
    }
}

/// The ordinal of the record at `index` of a flush that starts at `first`.
fn ordinal_at(first: u64, index: usize) -> Result<Ordinal, SegmentError> {
    u64::try_from(index)
        .ok()
        .and_then(|index| first.checked_add(index))
        .map(Ordinal::new)
        .ok_or(SegmentError::Exhausted { counter: "record" })
}

/// Whether a page of two or more records is framed by its line feeds alone: every
/// record ends in a line feed and holds no other.
pub(super) fn line_framed<'a>(mut records: impl Iterator<Item = &'a [u8]>) -> bool {
    records.all(|record| match record.split_last() {
        Some((b'\n', body)) => !body.contains(&b'\n'),
        _ => false,
    })
}
