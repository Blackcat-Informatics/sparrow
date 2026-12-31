// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment route's record search: a scan of the segments that meet the receipt interval,
//! with the live tail's per-record filter and an exact byte literal, and no content index.
//!
//! The query's text is a byte literal verified as a substring within each record. The field
//! constraints are applied through [`TailFilter`]. Every other part of a record query that the
//! scan cannot answer is refused, so a result is never narrower than asked.

use std::ops::{ControlFlow, Range};

use super::Store;
use crate::{
    Error, JsonPredicate, QueryScope, QuerySelection, RecordQuery, TailFilter,
    segment::{
        ArchiveCoverage, DamagedSegment, Ordinal, Position, Scanned, SegmentSequence, digest_of,
        find,
    },
};

/// The receipt interval, within `wanted`, that holds `gap` and every record that the segments of
/// `damaged` can lack. A segment with no published receipt range can lack any of them.
fn gap_with<'a>(
    gap: Option<(u64, u64)>,
    damaged: impl IntoIterator<Item = &'a DamagedSegment>,
    wanted: &Range<u64>,
) -> Option<(u64, u64)> {
    damaged.into_iter().fold(gap, |gap, segment| {
        let (from, before) = segment
            .received
            .map(|(least, greatest)| {
                (
                    least.max(wanted.start),
                    greatest.saturating_add(1).min(wanted.end),
                )
            })
            .filter(|(from, before)| from < before)
            .unwrap_or((wanted.start, wanted.end));
        Some(gap.map_or((from, before), |(low, high)| {
            (low.min(from), high.max(before))
        }))
    })
}

/// The record identity of a segment record: `segment:<sequence>:<ordinal>`, the sequence as
/// the 20 decimal digits of its file name and the ordinal in decimal.
#[must_use]
pub fn segment_record_id(sequence: SegmentSequence, ordinal: Ordinal) -> String {
    format!("segment:{:020}:{}", sequence.get(), ordinal.get())
}

/// The segment and ordinal a record identity names, or `None` when `id` is not a
/// [`segment_record_id`] of exactly 20 digits for the sequence and decimal digits for the
/// ordinal.
#[must_use]
pub fn parse_segment_record_id(id: &str) -> Option<(SegmentSequence, Ordinal)> {
    let (sequence, ordinal) = id.strip_prefix("segment:")?.split_once(':')?;
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    if sequence.len() != 20 || !digits(sequence) || !digits(ordinal) {
        return None;
    }
    Some((
        SegmentSequence::new(sequence.parse().ok()?),
        Ordinal::new(ordinal.parse().ok()?),
    ))
}

/// Where a truncated segment search goes on, and the request and records it belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SegmentCursor {
    /// From the first record over the limit, at which the next page starts, to the end of the store
    /// at the first page.
    span: Range<Position>,
    /// The [`request_digest`] of the search.
    request: String,
}

impl SegmentCursor {
    fn encode(&self) -> String {
        let Range {
            start: (from, first),
            end: (end, next),
        } = self.span;
        format!(
            "cursor:{}:{}:{}:{}:{}",
            from.get(),
            first.get(),
            end.get(),
            next.get(),
            self.request
        )
    }

    /// The cursor that `text` encodes, or `None` when it is not exactly what
    /// [`SegmentCursor::encode`] writes.
    fn parse(text: &str) -> Option<Self> {
        let mut parts = text.strip_prefix("cursor:")?.splitn(5, ':');
        let mut position = || {
            let sequence = SegmentSequence::new(parts.next()?.parse().ok()?);
            Some((sequence, Ordinal::new(parts.next()?.parse().ok()?)))
        };
        let span = position()?..position()?;
        let cursor = Self {
            span,
            request: parts.next()?.to_owned(),
        };
        (cursor.encode() == text).then_some(cursor)
    }
}

/// The digest of what a search asks for: its scope and query. The limit and the scan budget are
/// left out, because they size a page and select no record.
fn request_digest(scope: &QueryScope, query: &RecordQuery) -> String {
    let selection = QueryScope {
        limit: 0,
        scan_budget: 0,
        ..scope.clone()
    };
    digest_of(format!("{selection:?}{query:?}").as_bytes())
}

/// One record the scan selected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentMatch {
    /// The identity of the record, see [`segment_record_id`].
    pub id: String,
    /// The logical source of the record.
    pub source: String,
    /// The receipt time of the record's page in Unix milliseconds.
    pub received_at_ms: u64,
    /// The record's length in bytes.
    pub length: u64,
    /// The byte range of the first occurrence of the literal in the record, when the query
    /// has one.
    pub literal_span: Option<(u64, u64)>,
    /// The record's source time in Unix milliseconds and the identity of the time profile
    /// that read it, when the record has a source time.
    pub source_time: Option<(u64, String)>,
}

/// The records in the receipt and source scope of a query with an event interval, by how
/// their source time compares with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EventWindow {
    /// The records in scope.
    pub evaluated: u64,
    /// The records with no source time. They never match and are never placed by receipt
    /// time.
    pub unknown: u64,
    /// The records with a source time outside the half-open interval.
    pub outside: u64,
}

/// The answer of one scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentSearch {
    /// The selected records in scan order, at most the scope's limit.
    pub matches: Vec<SegmentMatch>,
    /// More records matched than the limit admits; the rest are not returned or counted.
    pub truncated: bool,
    /// The cursor of the next page, when `truncated`: an opaque text bound to this scope and query
    /// and to the records the store held at the first page.
    pub next: Option<String>,
    /// The records the scan examined. A truncated scan stops at the first record over the
    /// limit.
    pub visited: u64,
    /// The literal the scan matched, as the query gave it.
    pub literal: Option<String>,
    /// How the records in the receipt and source scope fared against the event interval, when
    /// the query has one.
    pub event: Option<EventWindow>,
    /// The configured retention floor in Unix milliseconds: without an archive to read, the
    /// receipt time before which segment records are not searched.
    pub floor_ms: u64,
    /// Whether the segments that retention deleted locally were searched in the archive.
    pub archive_read: bool,
    /// The receipt interval, half-open in Unix milliseconds, that the request asked for and
    /// the scan may not have covered: before the floor without an archive, and before the newest
    /// local segment with an archive that could not be read. It covers the receipt times of the
    /// segments in `damaged` too.
    pub gap: Option<(u64, u64)>,
    /// The segments this page opened and could not read in full, in sequence order. The matches hold
    /// what could be read of them.
    pub damaged: Vec<SegmentSequence>,
}

impl Store {
    /// Search the segment store of this instance by a scan of every segment that can hold a record
    /// received in the scope's interval. A segment that retention deleted is read from its
    /// archived copy, in its place in the order.
    ///
    /// The scope's receipt interval, exact source and source alternatives select records;
    /// the query's text is an exact byte literal within one record, and every field
    /// constraint must hold on the same record. A constraint without a path holds when any
    /// JSON value of the record equals it, so an identifier is found wherever a producer
    /// writes it, and a longer text that contains it is not. At most the
    /// scope's limit of records is returned; the scan stops at the first match over it and
    /// reports the truncation.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when no segment store is open on this instance, when the scope or
    /// query is invalid, and for each part the scan does not answer: a selection other than
    /// the live store, diagnostic scope dimensions, `require_complete_index`, a parent
    /// binding or path, and an empty text. Otherwise the segment store's error when a segment cannot be read.
    pub fn segment_search(
        &self,
        scope: &QueryScope,
        query: &RecordQuery,
    ) -> Result<SegmentSearch, Error> {
        self.segment_search_after(scope, query, None, &crate::QueryCancellation::default())
    }

    /// As [`Store::segment_search`], resuming at the record `cursor` names: the `next` of a
    /// truncated answer. The scan reads no segment below the cursor's, and the records it
    /// selects follow the earlier answer's without repeating or skipping one. The caller
    /// repeats the scope and the query; only the limit and the scan budget can differ. No page
    /// holds a record that was appended after the first page was answered.
    ///
    /// The scan checks `cancellation` before each segment it reads and before each page.
    ///
    /// # Errors
    /// As [`Store::segment_search`], `INVALID_ARGUMENT` when `cursor` is not the `next` of a search
    /// with this scope and query, `RESULT_EXPIRED` when the record it starts at is no longer
    /// held, `STORAGE_FAILURE` when its segment is not local and the archive cannot be read, and
    /// `CANCELLED` when `cancellation` ends the scan.
    pub fn segment_search_after(
        &self,
        scope: &QueryScope,
        query: &RecordQuery,
        cursor: Option<&str>,
        cancellation: &crate::QueryCancellation,
    ) -> Result<SegmentSearch, Error> {
        let segments = self.segments.as_ref().ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "no segment store is open on this instance",
            )
        })?;
        scope.validate()?;
        query.validate()?;
        let refuse = |part: &str| {
            Err(Error::new(
                "INVALID_ARGUMENT",
                format!("the segment route does not answer {part}; use the database route"),
            ))
        };
        if !matches!(scope.selection, QuerySelection::Live) {
            return refuse("an evidence or pin selection");
        }
        if !scope.diagnostics.is_empty() {
            return refuse("a diagnostic scope filter");
        }
        if scope.require_complete_index || query.require_complete_index {
            return refuse("require_complete_index");
        }
        if query
            .fields
            .iter()
            .any(|field| field.parent_binding.is_some() || field.parent_path.is_some())
        {
            return refuse("a parent binding");
        }
        if query.text.as_deref().is_some_and(str::is_empty) {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a literal search needs at least one byte",
            ));
        }
        let request = request_digest(scope, query);
        let archive = segments.archive_access();
        let resumed = cursor
            .map(|cursor| {
                SegmentCursor::parse(cursor).ok_or_else(|| {
                    Error::new(
                        "INVALID_ARGUMENT",
                        "the cursor is not the next cursor of a segment search",
                    )
                })
            })
            .transpose()?;
        let expired = || {
            Error::new(
                "RESULT_EXPIRED",
                "the record at which the next page starts is no longer held; \
                 repeat the search without a cursor",
            )
        };
        if let Some(resumed) = &resumed {
            if resumed.request != request {
                return Err(Error::new(
                    "INVALID_ARGUMENT",
                    "the cursor belongs to a search with another scope or query",
                ));
            }
            let (sequence, _) = resumed.span.start;
            if !segments.holds(sequence, &archive)? {
                return Err(expired());
            }
        }
        let fields: Vec<JsonPredicate> = query
            .fields
            .iter()
            .map(|field| field.predicate.clone())
            .collect();
        let mut matcher = (!fields.is_empty())
            .then(|| {
                self.tail_matcher(TailFilter {
                    fields,
                    ..TailFilter::default()
                })
            })
            .transpose()?;
        let literal = query.text.as_deref().map(str::as_bytes);
        let mut search = SegmentSearch {
            matches: Vec::new(),
            truncated: false,
            next: None,
            event: query.event_interval.map(|_| EventWindow::default()),
            visited: 0,
            literal: query.text.clone(),
            floor_ms: self.segment_floor_ms,
            archive_read: false,
            gap: None,
            damaged: Vec::new(),
        };
        let mut failure = None;
        let mut gone = false;
        let mut over = None;
        let mut profiles: std::collections::HashMap<String, Option<String>> =
            std::collections::HashMap::new();
        let received = scope.received_from..scope.received_before;
        // A segment left out by its source times holds no record without one, so `unknown` still
        // counts every such record in scope.
        let events = query
            .event_interval
            .map(|window| window.from..window.before);
        let selects = |source: &str| scope.matches_source(source);
        let Scanned {
            coverage,
            archived,
            damaged,
        } = segments.scan_located(
            resumed.as_ref().map(|resumed| &resumed.span),
            (&received, events.as_ref()),
            &archive,
            selects,
            || cancellation.checkpoint(),
            |sequence, record, source_time_ns| {
                if let (Some(window), Some(counts)) = (query.event_interval, search.event.as_mut())
                {
                    counts.evaluated += 1;
                    // The interval is half-open in source milliseconds. A record with no source
                    // time is counted and never matches; its receipt time is not substituted.
                    match source_time_ns.and_then(|ns| u64::try_from(ns / 1_000_000).ok()) {
                        None => {
                            counts.unknown += 1;
                            return ControlFlow::Continue(());
                        }
                        Some(ms) if !(window.from..window.before).contains(&ms) => {
                            counts.outside += 1;
                            return ControlFlow::Continue(());
                        }
                        Some(_) => {}
                    }
                }
                search.visited += 1;
                let span = match literal {
                    Some(literal) => match find(&record.bytes, literal) {
                        Some(start) => Some((start as u64, (start + literal.len()) as u64)),
                        None => return ControlFlow::Continue(()),
                    },
                    None => None,
                };
                if let Some(matcher) = matcher.as_mut() {
                    match matcher.matches(record) {
                        Ok(true) => {}
                        Ok(false) => return ControlFlow::Continue(()),
                        Err(error) => {
                            failure = Some(error);
                            return ControlFlow::Break(());
                        }
                    }
                }
                // The record at the start matched when the cursor was issued. Another first match
                // means that it is gone, and the page would pass over it.
                if search.matches.is_empty()
                    && resumed
                        .as_ref()
                        .is_some_and(|resumed| resumed.span.start != (sequence, record.ordinal))
                {
                    // Whether damage took the record is known only when the scan ends.
                    gone = true;
                }
                if search.matches.len() == scope.limit {
                    search.truncated = true;
                    over = Some((sequence, record.ordinal));
                    return ControlFlow::Break(());
                }
                let source_time =
                    match source_time_ns.and_then(|ns| u64::try_from(ns / 1_000_000).ok()) {
                        None => None,
                        Some(millis) => {
                            let source = record.source.as_str();
                            if !profiles.contains_key(source) {
                                match self.segment_time_profile_id(source) {
                                    Ok(id) => {
                                        profiles.insert(source.to_owned(), id);
                                    }
                                    Err(error) => {
                                        failure = Some(error);
                                        return ControlFlow::Break(());
                                    }
                                }
                            }
                            profiles
                                .get(source)
                                .cloned()
                                .flatten()
                                .map(|id| (millis, id))
                        }
                    };
                search.matches.push(SegmentMatch {
                    id: segment_record_id(sequence, record.ordinal),
                    source: record.source.as_str().to_owned(),
                    received_at_ms: record.received_at_ms,
                    length: record.bytes.len() as u64,
                    literal_span: span,
                    source_time,
                });
                ControlFlow::Continue(())
            },
        )?;
        if let Some(error) = failure {
            return Err(error);
        }
        // A damaged segment can have lost the record the cursor starts at. The gap says so.
        let lost = resumed.as_ref().is_some_and(|resumed| {
            damaged
                .iter()
                .any(|segment| segment.sequence == resumed.span.start.0)
        });
        if !lost && (gone || (resumed.is_some() && search.matches.is_empty())) {
            // The archive can become unreadable after the check above, with the record still in it.
            return Err(match coverage {
                ArchiveCoverage::Unread { reason, .. } => Error::new(
                    "STORAGE_FAILURE",
                    format!("the archive that can hold the next page was not read: {reason}"),
                ),
                ArchiveCoverage::Read | ArchiveCoverage::NotConfigured => expired(),
            });
        }
        if let Some(start) = over {
            let end = resumed.map_or_else(
                || {
                    // A first page beside the writer can stop at a record that the published end
                    // does not count yet, and the archive can hold a segment above the local ones.
                    let past = (start.0, Ordinal::new(start.1.get().saturating_add(1)));
                    let archived = archived.map(|sequence| (sequence, Ordinal::new(u64::MAX)));
                    past.max(segments.end().max(archived).unwrap_or(past))
                },
                |resumed| resumed.span.end,
            );
            let span = start..end;
            search.next = Some(SegmentCursor { span, request }.encode());
        }
        search.archive_read = coverage == ArchiveCoverage::Read;
        if let ArchiveCoverage::Unread { reason, .. } = &coverage {
            tracing::warn!(%reason, "a segment search did not read the archive");
        }
        let unread_before = coverage.unread_before_ms(self.segment_floor_ms);
        let end = scope.received_before.min(unread_before);
        let unread = (scope.received_from < end).then_some((scope.received_from, end));
        search.gap = gap_with(unread, &damaged, &received);
        search.damaged = damaged
            .into_iter()
            .map(|segment| segment.sequence)
            .collect();
        Ok(search)
    }

    /// Read `length` bytes of the segment record `id` names, from `offset` within the record.
    ///
    /// This is the object lookup by the artifact identity a segment search returns.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when no segment store is open on this instance, when `id` is not a
    /// [`segment_record_id`] and when the range is outside the record; `NOT_FOUND` when the
    /// store and its archive hold no such segment or the segment holds no such record; otherwise the
    /// segment store's error when the segment cannot be read.
    pub fn segment_bytes(&self, id: &str, offset: u64, length: usize) -> Result<Vec<u8>, Error> {
        let segments = self.segments.as_ref().ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "no segment store is open on this instance",
            )
        })?;
        let (sequence, ordinal) = parse_segment_record_id(id)
            .ok_or_else(|| Error::new("INVALID_ARGUMENT", "not a segment record identity"))?;
        let (_, record) = segments
            .records_between(sequence, ordinal.get(), ordinal.get().saturating_add(1))?
            .into_iter()
            .next()
            .ok_or_else(|| Error::new("NOT_FOUND", format!("unknown evidence {id}")))?;
        let start = usize::try_from(offset)
            .ok()
            .filter(|start| *start <= record.len());
        match start.and_then(|start| Some(start..start.checked_add(length)?)) {
            Some(range) if range.end <= record.len() => Ok(record[range].to_vec()),
            _ => Err(Error::new(
                "INVALID_ARGUMENT",
                "byte range is outside evidence",
            )),
        }
    }
}

/// One record of a segment context with its source time read as the source's bound time
/// profile reads it: the instant in Unix milliseconds and the profile's identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextRow {
    /// The record, with its segment, ordinal, receipt time and bytes.
    pub neighbor: crate::segment::Neighbor,
    /// The source time in Unix milliseconds and the identity of the profile that read it, when
    /// the record has one.
    pub event: Option<(u64, String)>,
}

/// One direction of a segment context, nearest record last.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentContextSide {
    /// The neighbors, oldest first.
    pub rows: Vec<ContextRow>,
    /// The segment files read in this direction.
    pub segments_read: u64,
    /// Why the walk stopped.
    pub frontier: crate::segment::NeighborFrontier,
    /// Whether a record of this side can be missing because its segment was not read in full.
    pub gap: bool,
}

/// The answer of one segment context: the anchor and its receipt-order neighbors on both sides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentContext {
    /// The anchor record.
    pub anchor: ContextRow,
    /// The records received before the anchor.
    pub before: SegmentContextSide,
    /// The records received after the anchor.
    pub after: SegmentContextSide,
    /// The configured retention floor in Unix milliseconds: records received before it were
    /// retired to the archive.
    pub floor_ms: u64,
    /// Whether the archive was read for the segments that retention deleted.
    pub archive_read: bool,
    /// The receipt interval in Unix milliseconds, half-open, in which a neighbor can be missing
    /// because its segment was not read in full, or `None` when there is none.
    pub gap: Option<(u64, u64)>,
    /// The segments that can hold neighbors and could not be read in full, in sequence order.
    pub damaged: Vec<SegmentSequence>,
    /// The frozen receipt of the scope that selected the anchor and its neighbors.
    pub scope: super::Value,
    /// The identity of this read.
    pub snapshot_id: String,
    /// The limits the read ran under: `direction_visits` is the most segment files one
    /// direction may read, and the catalog, reply and membership allowances are zero because
    /// the walk reads no catalog and admits no selection.
    pub limits: crate::ContextLimits,
}

impl Store {
    /// Read the records adjacent to the segment record `id` in receipt order across every
    /// source. A segment that retention deleted is read from its archived copy, in its place in
    /// the order; [`SegmentContext::gap`] names what an unread archive can hold. The scope's receipt interval, exact source and source alternatives select the
    /// anchor and its neighbors, `scope.limit` must exceed the requested neighbors, and
    /// `scope.scan_budget` is the most segment files one direction may read.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when no segment store is open on this instance, when `id` is not a
    /// segment record identity, when the scope is invalid or holds a part the walk does not
    /// answer (a selection other than the live store, diagnostic scope dimensions,
    /// `require_complete_index`), or when the requested neighbors do not fit the scope's limit;
    /// `NOT_FOUND` when the anchor is not held or the scope does not select it; `CANCELLED` when
    /// `cancellation` ends the walk, which checks it before each further segment; and the segment
    /// store's error when a segment cannot be read.
    pub fn segment_context(
        &self,
        id: &str,
        scope: &QueryScope,
        (before, after): (usize, usize),
        cancellation: &crate::QueryCancellation,
    ) -> Result<SegmentContext, Error> {
        let segments = self.segments.as_ref().ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "no segment store is open on this instance",
            )
        })?;
        let (sequence, ordinal) = parse_segment_record_id(id).ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "a segment context anchor is a segment record identity",
            )
        })?;
        scope.validate()?;
        let refuse = |part: &str| {
            Err(Error::new(
                "INVALID_ARGUMENT",
                format!("the segment route does not answer {part}; use the database route"),
            ))
        };
        if !matches!(scope.selection, QuerySelection::Live) {
            return refuse("an evidence or pin selection");
        }
        if !scope.diagnostics.is_empty() {
            return refuse("a diagnostic scope filter");
        }
        if scope.require_complete_index {
            return refuse("require_complete_index");
        }
        if before.saturating_add(after) >= scope.limit {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "the requested neighbors and the anchor exceed the scope's limit",
            ));
        }
        let scope_receipt = super::scope_receipt::capture(&self.store_id()?, scope, None)?;
        let bounds = crate::segment::NeighborBounds {
            received: scope.received_from..scope.received_before,
            max_segments: scope.scan_budget,
        };
        let crate::segment::Neighborhood {
            anchor,
            earlier,
            later,
            coverage,
        } = segments.neighbors(
            (sequence, ordinal),
            (before, after),
            &bounds,
            &segments.archive_access(),
            &|source| scope.matches_source(source),
            cancellation,
        )?;
        if let ArchiveCoverage::Unread { reason, .. } = &coverage {
            tracing::warn!(%reason, "a segment context did not read the archive");
        }
        let unread_before = coverage.unread_before_ms(self.segment_floor_ms);
        // What a side answers for before `unread_before` can hold records it did not read.
        let unread = |side: &crate::segment::NeighborSide| {
            let end = side.reach.end.min(unread_before);
            (side.reach.start < end).then_some((side.reach.start, end))
        };
        let gap = match (unread(&earlier), unread(&later)) {
            (Some((from, _)), Some((_, before))) => Some((from, before)),
            (one, other) => one.or(other),
        };
        let both = || earlier.damaged.iter().chain(&later.damaged);
        let gap = gap_with(gap, both(), &bounds.received);
        let mut damaged: Vec<_> = both().map(|segment| segment.sequence).collect();
        damaged.sort_unstable();
        damaged.dedup();
        let mut profiles = std::collections::HashMap::new();
        let anchor_event = self.context_event(&mut profiles, &anchor)?;
        let mut rows = |side: crate::segment::NeighborSide| -> Result<SegmentContextSide, Error> {
            let gap = unread(&side).is_some() || !side.damaged.is_empty();
            let mut out = Vec::with_capacity(side.records.len());
            for neighbor in side.records {
                let event = self.context_event(&mut profiles, &neighbor)?;
                out.push(ContextRow { neighbor, event });
            }
            Ok(SegmentContextSide {
                rows: out,
                segments_read: side.segments_read,
                frontier: side.frontier,
                gap,
            })
        };
        Ok(SegmentContext {
            anchor: ContextRow {
                neighbor: anchor,
                event: anchor_event,
            },
            before: rows(earlier)?,
            after: rows(later)?,
            floor_ms: self.segment_floor_ms,
            archive_read: coverage == ArchiveCoverage::Read,
            gap,
            damaged,
            scope: scope_receipt,
            snapshot_id: super::random_id("context-read")?,
            limits: crate::ContextLimits {
                direction_visits: scope.scan_budget as u64,
                catalog_bytes: 0,
                response_bytes: 0,
                output_records: scope.limit as u32,
                requested_before: before as u32,
                requested_after: after as u32,
                membership_member_visits: 0,
                membership_record_visits: 0,
                scope_receipt_bytes: super::QUERY_SCOPE_WORKSPACE_BYTES as u64,
            },
        })
    }

    /// The source time of `neighbor` in milliseconds with the identity of the profile bound to
    /// its source, or `None` when the record has no source time.
    fn context_event(
        &self,
        profiles: &mut std::collections::HashMap<String, Option<String>>,
        neighbor: &crate::segment::Neighbor,
    ) -> Result<Option<(u64, String)>, Error> {
        let Some(millis) = neighbor
            .source_time_ns
            .and_then(|ns| u64::try_from(ns / 1_000_000).ok())
        else {
            return Ok(None);
        };
        if !profiles.contains_key(&neighbor.source) {
            let id = self.segment_time_profile_id(&neighbor.source)?;
            profiles.insert(neighbor.source.clone(), id);
        }
        Ok(profiles
            .get(&neighbor.source)
            .and_then(Clone::clone)
            .map(|profile| (millis, profile)))
    }
}

#[cfg(test)]
pub(super) mod roll_tests {
    use super::{SegmentCursor, SegmentSearch, segment_record_id};
    use crate::query::{QueryScope, QuerySelection, RecordQuery};
    use crate::segment::{ArchiveScope, SearchQuery, StoreConfig};
    use crate::{Config, InstanceRole, QueryCancellation, Store};

    /// A store whose segments hold seven records, so that each batch closes one.
    pub(in crate::storage) fn open() -> (tempfile::TempDir, tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().expect("a directory");
        let segments = tempfile::tempdir().expect("a directory");
        let store = open_at(dir.path(), segments.path());
        (dir, segments, store)
    }

    pub(in crate::storage) fn open_at(dir: &std::path::Path, segments: &std::path::Path) -> Store {
        let mut store = Store::open(
            dir,
            Config {
                instance_role: Some(InstanceRole::Scratch),
                ..sparrow_test_support::storage_config!(Config)
            },
        )
        .expect("the store opens");
        store
            .open_segment_store(
                segments,
                StoreConfig {
                    segment_records: 7,
                    ..StoreConfig::default()
                },
            )
            .expect("the segment store opens");
        store
    }

    fn scope(limit: usize) -> QueryScope {
        QueryScope {
            selection: QuerySelection::Live,
            source: None,
            sources: None,
            diagnostics: Default::default(),
            require_complete_index: false,
            received_from: 0,
            received_before: u64::MAX,
            limit,
            scan_budget: 100_000,
        }
    }

    fn literal(text: &str) -> RecordQuery {
        RecordQuery {
            text: Some(text.into()),
            ..RecordQuery::default()
        }
    }

    /// Ingest one batch of 40 lines, every third of which holds the phrase.
    pub(in crate::storage) fn ingest(store: &Store, round: u64) {
        let body: String = (0..40_u64)
            .map(|line| {
                if (line + round) % 3 == 0 {
                    format!("round {round} line {line} disk error on sda\n")
                } else {
                    format!("round {round} line {line} ok\n")
                }
            })
            .collect();
        store
            .ingest(
                &format!("paging-{round}"),
                "host-a",
                "log",
                body.as_bytes(),
                round + 1,
            )
            .expect("the batch is ingested");
    }

    /// The identity and receipt time of every record that holds the phrase, by the exhaustive reader.
    fn exhaustive(store: &Store) -> Vec<(String, u64)> {
        let query = SearchQuery {
            literal: Some(b"disk error".to_vec()),
            ..SearchQuery::default()
        };
        let segments = store.segments.as_ref().expect("an open segment store");
        let answer = segments
            .search(&query, ArchiveScope::NotConfigured)
            .expect("the exhaustive read runs");
        answer
            .hits
            .iter()
            .map(|hit| {
                (
                    segment_record_id(hit.sequence, hit.ordinal),
                    hit.received_at_ms,
                )
            })
            .collect()
    }

    fn page(
        store: &Store,
        scope: &QueryScope,
        query: &RecordQuery,
        cursor: Option<&str>,
    ) -> Result<SegmentSearch, crate::Error> {
        store.segment_search_after(scope, query, cursor, &QueryCancellation::default())
    }

    /// INVARIANT: the pages of a search concatenate to the exhaustive answer at the first page,
    /// across segment rolls and inside a tied receipt time, with another limit on each page. A
    /// record appended between two pages is in neither, and a new search finds it.
    #[test]
    fn pages_across_rolls_and_writes_equal_the_exhaustive_answer_at_the_first_page() {
        let (_dir, _segments, store) = open();
        for round in 0..3 {
            ingest(&store, round);
        }
        let expected = exhaustive(&store);
        let segments: std::collections::BTreeSet<_> = expected
            .iter()
            .map(|(id, _)| id.split(':').nth(1))
            .collect();
        assert_eq!(segments.len(), 3, "each batch rolls the segment");
        assert_eq!(
            expected[3].1, expected[4].1,
            "the first cut is inside a tie"
        );

        let query = literal("disk error");
        let mut answer = page(&store, &scope(4), &query, None).expect("the first page");
        let mut paged = answer.matches;
        for round in 3.. {
            let Some(cursor) = answer.next else { break };
            ingest(&store, round);
            let limit = 4 + usize::try_from(round).expect("a small round");
            answer = page(&store, &scope(limit), &query, Some(&cursor)).expect("a later page");
            paged.extend(answer.matches);
        }
        let paged: Vec<_> = paged
            .into_iter()
            .map(|found| (found.id, found.received_at_ms))
            .collect();
        assert_eq!(paged, expected);

        let fresh = page(&store, &scope(1000), &query, None).expect("a new search");
        assert_eq!(fresh.matches.len(), exhaustive(&store).len());
        assert!(fresh.matches.len() > paged.len());
    }

    /// INVARIANT: a cursor answers only the search it was issued for, and is refused as expired,
    /// not passed over, once the segment it starts in is gone.
    #[test]
    fn a_cursor_is_refused_for_another_search_and_after_its_segment_is_gone() {
        let (_dir, segments, store) = open();
        ingest(&store, 0);
        ingest(&store, 1);
        let query = literal("disk error");
        let first = page(&store, &scope(4), &query, None).expect("the first page");
        let cursor = first.next.expect("a next page");

        let refused = |scope: &QueryScope, query: &RecordQuery, cursor: &str| {
            page(&store, scope, query, Some(cursor))
                .expect_err("refused")
                .code
        };
        let later = QueryScope {
            received_from: 1,
            ..scope(4)
        };
        let one_source = QueryScope {
            source: Some("host-a".into()),
            ..scope(4)
        };
        assert_eq!(
            refused(&scope(4), &literal("disk"), &cursor),
            "INVALID_ARGUMENT"
        );
        assert_eq!(refused(&later, &query, &cursor), "INVALID_ARGUMENT");
        assert_eq!(refused(&one_source, &query, &cursor), "INVALID_ARGUMENT");
        let identity = &first.matches[0].id;
        assert_eq!(refused(&scope(4), &query, identity), "INVALID_ARGUMENT");

        let (sequence, _) = SegmentCursor::parse(&cursor).expect("a cursor").span.start;
        std::fs::remove_file(segments.path().join(sequence.file_name())).expect("removed");
        assert_eq!(refused(&scope(4), &query, &cursor), "RESULT_EXPIRED");
    }

    /// INVARIANT: a search and a context read name a catalogued segment whose file is in neither
    /// place, and have a gap, so an answer without its records does not read as complete. The
    /// retention account, which cannot name it, is refused.
    #[test]
    fn a_catalogued_segment_that_is_in_neither_place_is_named_with_a_gap() {
        let (dir, segments, store) = open();
        ingest(&store, 0);
        ingest(&store, 1);
        drop(store);
        let beside = tempfile::tempdir().expect("a directory");
        let reopen = || {
            let store = open_at(dir.path(), segments.path());
            let held = store.segments.as_ref().expect("an open segment store");
            held.read_archive(beside.path().to_owned(), || Ok(()))
                .expect("an archive");
            held.keep_catalogue(beside.path().join("catalogue"))
                .expect("a catalogue");
            held.catalogue_pass().expect("the pass runs");
            store
        };
        let store = reopen();
        let query = literal("disk error");
        let whole = page(&store, &scope(1000), &query, None).expect("a search");
        assert!(whole.damaged.is_empty() && whole.gap.is_none());
        let place = |id: &str| super::parse_segment_record_id(id).expect("an identity").0;
        let lost = place(&whole.matches[0].id);
        let anchor = &whole.matches.last().expect("a match").id;
        assert_ne!(place(anchor), lost);
        std::fs::remove_file(segments.path().join(lost.file_name())).expect("removed");
        let held = store.segments.as_ref().expect("an open segment store");
        let (_, unread) = held.count_sources(None, 10, || Ok(())).expect("counted");
        assert_eq!(
            unread.len(),
            1,
            "the state file lists the segment: {unread:?}"
        );
        assert_eq!(unread[0].sequence, lost);
        let account = store.retention_metrics(1, crate::RetentionReadLimits::default());
        assert_eq!(
            account.expect_err("a partial account").code,
            "STORAGE_FAILURE"
        );
        drop(store);

        // The state file drops the entry at open, so only the roll-set catalogue lists the segment.
        let store = reopen();
        let found = page(&store, &scope(1000), &query, None).expect("the search goes on");
        assert_eq!(found.damaged, [lost]);
        assert!(found.gap.is_some());
        let mut healthy = whole.matches.iter().filter(|hit| place(&hit.id) != lost);
        assert!(found.matches.iter().eq(healthy.by_ref()));
        let context = store
            .segment_context(anchor, &scope(100), (50, 0), &QueryCancellation::default())
            .expect("the walk goes on");
        assert_eq!(context.damaged, [lost]);
        assert!(context.gap.is_some());
    }

    /// INVARIANT: the pages of a search hold every record of the archive also when no segment is
    /// local, and a cursor whose segment is in an archive that is not there is kept for a retry.
    #[test]
    fn a_cursor_pages_through_segments_that_moved_to_the_archive() {
        let (dir, segments, store) = open();
        for round in 0..3 {
            ingest(&store, round);
        }
        let expected = exhaustive(&store);
        drop(store);
        let archive = tempfile::tempdir().expect("a directory");
        let copies = archive.path().join("copies");
        std::fs::create_dir(&copies).expect("created");
        for entry in std::fs::read_dir(segments.path()).expect("listed") {
            let path = entry.expect("an entry").path();
            if path
                .extension()
                .is_some_and(|kind| kind == "gts" || kind == "receipts")
            {
                let name = path.file_name().expect("a name");
                std::fs::copy(&path, copies.join(name)).expect("copied");
                std::fs::remove_file(&path).expect("removed");
            }
        }
        let store = open_at(dir.path(), segments.path());
        let opened = store.segments.as_ref().expect("an open segment store");
        opened
            .read_archive(copies.clone(), || Ok(()))
            .expect("an archive");

        let query = literal("disk error");
        let mut answer = page(&store, &scope(4), &query, None).expect("the first page");
        let mut paged = answer.matches;
        let away = archive.path().join("away");
        std::fs::rename(&copies, &away).expect("unmounted");
        let error = page(&store, &scope(4), &query, answer.next.as_deref()).expect_err("unread");
        assert_eq!(error.code, "STORAGE_FAILURE");
        std::fs::rename(&away, &copies).expect("mounted");
        while let Some(cursor) = answer.next {
            answer = page(&store, &scope(4), &query, Some(&cursor)).expect("a later page");
            paged.extend(answer.matches);
        }
        let paged: Vec<_> = paged
            .into_iter()
            .map(|found| (found.id, found.received_at_ms))
            .collect();
        assert_eq!(paged, expected);
    }
}
