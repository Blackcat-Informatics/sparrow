// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment route's record search: an exhaustive scan of the segment store with the live
//! tail's per-record filter and an exact byte literal, and no index.
//!
//! The query's text is a byte literal verified as a substring within each record. At most
//! one field constraint is applied, through [`TailFilter`]. Every other part of a record
//! query that the scan cannot answer is refused, so a result is never narrower than asked.

use std::ops::ControlFlow;

use super::Store;
use crate::{
    Error, JsonPredicate, QueryScope, QuerySelection, RecordQuery, TailFilter,
    segment::{Ordinal, SegmentSequence, find},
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
    /// The configured retention floor in Unix milliseconds: the receipt time before which
    /// segment records were retired to the archive and are not searched.
    pub floor_ms: u64,
    /// The receipt interval, half-open in Unix milliseconds, that the request asked for and
    /// the scan did not cover because it lies before the floor.
    pub gap: Option<(u64, u64)>,
}

impl Store {
    /// Search the segment store of this scratch instance by exhaustive scan.
    ///
    /// The scope's receipt interval, exact source and source alternatives select records;
    /// the query's text is an exact byte literal within one record, and at most one field
    /// constraint without a parent binding must hold on the same record. At most the
    /// scope's limit of records is returned; the scan stops at the first match over it and
    /// reports the truncation.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when no segment store is open on this instance, when the scope or
    /// query is invalid, and for each part the scan does not answer: a selection other than
    /// the live store, diagnostic scope dimensions, `require_complete_index`, more than one
    /// field constraint, a parent binding or path, and an empty text. Otherwise the segment store's error when a segment cannot be read.
    pub fn segment_search(
        &self,
        scope: &QueryScope,
        query: &RecordQuery,
    ) -> Result<SegmentSearch, Error> {
        self.segment_search_after(scope, query, None)
    }

    /// As [`Store::segment_search`], resuming at the record `cursor` names: the `next` of a
    /// truncated answer. The scan reads no segment below the cursor's, and the records it
    /// selects follow the earlier answer's without repeating or skipping one. The cursor
    /// does not bind the query: the caller repeats the scope and the query it truncated.
    ///
    /// # Errors
    /// As [`Store::segment_search`], and `INVALID_ARGUMENT` when `cursor` is not a
    /// [`segment_record_id`].
    pub fn segment_search_after(
        &self,
        scope: &QueryScope,
        query: &RecordQuery,
        cursor: Option<&str>,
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
        if query.fields.len() > 1 {
            return refuse("more than one field constraint");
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
        let predicate: Option<JsonPredicate> =
            query.fields.first().map(|field| field.predicate.clone());
        let mut matcher = predicate
            .map(|field| {
                self.tail_matcher(TailFilter {
                    field: Some(field),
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
            gap: {
                let end = scope.received_before.min(self.segment_floor_ms);
                (scope.received_from < end).then_some((scope.received_from, end))
            },
        };
        let mut failure = None;
        let mut profiles: std::collections::HashMap<String, Option<String>> =
            std::collections::HashMap::new();
        segments.scan_located(resume, |sequence, record, source_time_ns| {
            if !(scope.received_from..scope.received_before).contains(&record.received_at_ms)
                || !scope.matches_source(record.source.as_str())
            {
                return ControlFlow::Continue(());
            }
            if let (Some(window), Some(counts)) = (query.event_interval, search.event.as_mut()) {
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
            let source_time = match source_time_ns.and_then(|ns| u64::try_from(ns / 1_000_000).ok())
            {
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
        })?;
        match failure {
            Some(error) => Err(error),
            None => Ok(search),
        }
    }

    /// Read `length` bytes of the segment record `id` names, from `offset` within the record.
    ///
    /// This is the object lookup by the artifact identity a segment search returns.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when no segment store is open on this instance, when `id` is not a
    /// [`segment_record_id`] and when the range is outside the record; `NOT_FOUND` when the
    /// store holds no such segment or the segment holds no such record; otherwise the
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
