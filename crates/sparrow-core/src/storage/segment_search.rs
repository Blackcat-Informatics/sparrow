// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment route's record search: a scan of the segments that meet the receipt interval,
//! with the live tail's per-record filter and an exact byte literal, and no content index.
//!
//! The query's text is a byte literal verified as a substring within each record. The field
//! constraints are applied through [`TailFilter`]. Every other part of a record query that the
//! scan cannot answer is refused, so a result is never narrower than asked.

use std::ops::ControlFlow;

use super::Store;
use crate::{
    Error, JsonPredicate, QueryScope, QuerySelection, RecordQuery, TailFilter,
    segment::{ArchiveCoverage, Ordinal, SegmentSequence, find},
};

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
    /// The identity of the first record over the limit, from which a continuation resumes,
    /// when `truncated`.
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
    /// local segment with an archive that could not be read.
    pub gap: Option<(u64, u64)>,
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
    /// selects follow the earlier answer's without repeating or skipping one. The cursor
    /// does not bind the query: the caller repeats the scope and the query it truncated.
    ///
    /// The scan checks `cancellation` before each segment it reads and before each page.
    ///
    /// # Errors
    /// As [`Store::segment_search`], `INVALID_ARGUMENT` when `cursor` is not a
    /// [`segment_record_id`], and `CANCELLED` when `cancellation` ends the scan.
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
        let resume = cursor
            .map(|cursor| {
                parse_segment_record_id(cursor).ok_or_else(|| {
                    Error::new(
                        "INVALID_ARGUMENT",
                        "the cursor is not a segment record identity",
                    )
                })
            })
            .transpose()?;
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
        };
        let mut failure = None;
        let mut profiles: std::collections::HashMap<String, Option<String>> =
            std::collections::HashMap::new();
        let received = scope.received_from..scope.received_before;
        // A segment left out by its source times holds no record without one, so `unknown` still
        // counts every such record in scope.
        let events = query
            .event_interval
            .map(|window| window.from..window.before);
        let selects = |source: &str| scope.matches_source(source);
        let coverage = segments.scan_located(
            resume,
            (&received, events.as_ref()),
            &segments.archive_access(),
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
                if search.matches.len() == scope.limit {
                    search.truncated = true;
                    search.next = Some(segment_record_id(sequence, record.ordinal));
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
        search.archive_read = coverage == ArchiveCoverage::Read;
        if let ArchiveCoverage::Unread { before_ms, reason } = &coverage {
            tracing::warn!(%reason, before_ms, "a segment search did not read the archive");
        }
        let unread_before = coverage.unread_before_ms(self.segment_floor_ms);
        let end = scope.received_before.min(unread_before);
        search.gap = (scope.received_from < end).then_some((scope.received_from, end));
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
    /// Whether a record of this side can be missing because its segment was not read.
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
    /// because its segment was not read, or `None` when there is none.
    pub gap: Option<(u64, u64)>,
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
        if let ArchiveCoverage::Unread { before_ms, reason } = &coverage {
            tracing::warn!(%reason, before_ms, "a segment context did not read the archive");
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
        let mut profiles = std::collections::HashMap::new();
        let anchor_event = self.context_event(&mut profiles, &anchor)?;
        let mut rows = |side: crate::segment::NeighborSide| -> Result<SegmentContextSide, Error> {
            let gap = unread(&side).is_some();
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
mod roll_tests {
    use crate::query::{QueryScope, QuerySelection, RecordQuery};
    use crate::segment::{ArchiveScope, SearchQuery, StoreConfig};
    use crate::{Config, InstanceRole, QueryCancellation, Store};

    use super::segment_record_id;

    /// INVARIANT: pages of a segment search that cross segment rolls, with records written between
    /// the pages, concatenate to the exhaustive reader's answer over the same segments: each record
    /// appears once, in order, and no record is skipped at a roll or at a page boundary.
    #[test]
    fn a_paged_search_across_rolls_and_writes_equals_the_exhaustive_reader() {
        let dir = tempfile::tempdir().expect("a directory");
        let segments = tempfile::tempdir().expect("a directory");
        let mut store = Store::open(
            dir.path(),
            Config {
                instance_role: Some(InstanceRole::Scratch),
                ..sparrow_test_support::storage_config!(Config)
            },
        )
        .expect("the store opens");
        store
            .open_segment_store(
                segments.path(),
                StoreConfig {
                    segment_records: 7,
                    ..StoreConfig::default()
                },
            )
            .expect("the segment store opens");
        let scope = QueryScope {
            selection: QuerySelection::Live,
            source: None,
            sources: None,
            diagnostics: Default::default(),
            require_complete_index: false,
            received_from: 0,
            received_before: u64::MAX,
            limit: 4,
            scan_budget: 100_000,
        };
        let query = RecordQuery {
            text: Some("disk error".into()),
            ..RecordQuery::default()
        };
        let ingest = |round: u64| {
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
        };

        ingest(0);
        let mut paged = Vec::new();
        let mut cursor: Option<String> = None;
        let mut pages = 0;
        loop {
            let page = store
                .segment_search_after(
                    &scope,
                    &query,
                    cursor.as_deref(),
                    &QueryCancellation::default(),
                )
                .expect("the page is read");
            paged.extend(page.matches.iter().map(|found| found.id.clone()));
            pages += 1;
            if pages == 2 {
                ingest(1);
            }
            if pages == 4 {
                ingest(2);
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }

        let exhaustive = store
            .segments
            .as_ref()
            .expect("the segment store is open")
            .search(
                &SearchQuery {
                    received_ms: None,
                    event_ns: None,
                    literal: Some(b"disk error".to_vec()),
                    fields: Vec::new(),
                    after: None,
                    limit: None,
                },
                ArchiveScope::NotConfigured,
            )
            .expect("the exhaustive read runs");
        let expected: Vec<String> = exhaustive
            .hits
            .iter()
            .map(|hit| segment_record_id(hit.sequence, hit.ordinal))
            .collect();
        let sequences: std::collections::BTreeSet<_> =
            exhaustive.hits.iter().map(|hit| hit.sequence).collect();
        assert!(
            sequences.len() > 2,
            "the hits span several segments: {sequences:?}"
        );
        assert!(pages > 3, "the walk takes several pages: {pages}");
        assert_eq!(paged, expected);
    }
}
