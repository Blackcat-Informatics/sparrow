// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Finding records by what they say: the exhaustive scan over local and archived segments.
//!
//! The scan reads every segment in scope, applies the receipt window, the event window, the
//! literal and the structured predicates to each record, and names every part of the scope it
//! could not read. It consults no index, so its answer is the reference that any narrower
//! search is checked against.

use super::{ArchiveScope, SegmentStore, directory, find, prefix_of};
use crate::{
    Error,
    format::Format,
    segment::{Ordinal, SegmentEndState, SegmentSequence, SegmentSource},
};
use purrdf::json::{Kind, Profile, SourceDocument, analyze};
use std::{
    fs,
    ops::Range,
    path::{Path, PathBuf},
    str::Chars,
};

/// The identifier a record is analyzed under; it names no stored document.
const RECORD_DOCUMENT_ID: &str = "urn:sparrow:search:record";

/// Where a record was read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A segment in the store's own directory.
    Local,
    /// A segment retired locally and read from its archived copy.
    Archive,
}

/// The value a structured predicate requires at a JSON pointer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FieldValue {
    /// A string, compared after its escapes are decoded.
    String(String),
    /// A number, compared by its exact spelling in the record.
    Number(String),
    /// A boolean.
    Bool(bool),
    /// The literal `null`.
    Null,
}

/// A structured predicate: the record is a JSON document that holds `value` at `pointer`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FieldPredicate {
    /// An RFC 6901 pointer: empty for the whole document, otherwise starting with `/`.
    pub(crate) pointer: String,
    /// The value required there. When a document repeats a member name, one occurrence
    /// with the value is enough.
    pub(crate) value: FieldValue,
}

/// What the scan selects and where it starts.
///
/// Every predicate that is set must hold. A query with none selects every record in scope.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SearchQuery {
    /// Receipt times in Unix milliseconds, half-open. A record's receipt time is its page's
    /// least receipt time.
    pub(crate) received_ms: Option<Range<u64>>,
    /// Source times in UTC nanoseconds, half-open. A record with no source time is not
    /// selected, and the answer counts it in [`Search::unplaced`].
    pub(crate) event_ns: Option<Range<i64>>,
    /// A byte string that the record contains. A match never spans two records.
    pub(crate) literal: Option<Vec<u8>>,
    /// Structured predicates over the record decoded as one JSON document. A record that is
    /// not JSON is not selected, and the answer counts it in [`Search::not_json`].
    pub(crate) fields: Vec<FieldPredicate>,
    /// Resume after this position, as returned in [`Search::next`].
    pub(crate) after: Option<(SegmentSequence, Ordinal)>,
    /// Stop after this many hits.
    pub(crate) limit: Option<usize>,
}

impl SearchQuery {
    fn validate(&self) -> Result<(), Error> {
        if self.literal.as_ref().is_some_and(Vec::is_empty) {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a literal search needs at least one byte",
            ));
        }
        if self.limit == Some(0) {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a search limit is at least one hit",
            ));
        }
        for field in &self.fields {
            if !field.pointer.is_empty() && !field.pointer.starts_with('/') {
                return Err(Error::new(
                    "INVALID_ARGUMENT",
                    "a JSON pointer is empty or starts with `/`",
                ));
            }
        }
        Ok(())
    }
}

/// One record the scan selected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SearchHit {
    /// The segment that holds the record.
    pub(crate) sequence: SegmentSequence,
    /// The record's ordinal in its segment.
    pub(crate) ordinal: Ordinal,
    /// Whether the record came from the local segment or its archived copy.
    pub(crate) origin: Origin,
    /// The source the record was received from.
    pub(crate) source: SegmentSource,
    /// The format of the record.
    pub(crate) format: Format,
    /// The receipt time in Unix milliseconds.
    pub(crate) received_at_ms: u64,
    /// The source time in UTC nanoseconds, when the record has one.
    pub(crate) event_ns: Option<i64>,
    /// The record's bytes, exactly as accepted.
    pub(crate) bytes: Vec<u8>,
}

/// A segment in scope that was not read in full.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SearchGap {
    /// The segment.
    pub(crate) sequence: SegmentSequence,
    /// Where the scan looked for it.
    pub(crate) origin: Origin,
    /// Why it was not read in full.
    pub(crate) reason: String,
}

/// The answer of a scan and what it read to give it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Search {
    /// The selected records, in segment and then ordinal order.
    pub(crate) hits: Vec<SearchHit>,
    /// Set when the limit ended the scan: the position of the last hit. Pass it as
    /// [`SearchQuery::after`] to read on.
    pub(crate) next: Option<(SegmentSequence, Ordinal)>,
    /// Segments read.
    pub(crate) segments_read: u64,
    /// Records inside the receipt window that the other predicates were applied to.
    pub(crate) records_examined: u64,
    /// Records skipped because they have no source time and the query has an event window.
    pub(crate) unplaced: u64,
    /// Records skipped because the query has structured predicates and the record is not
    /// one JSON document.
    pub(crate) not_json: u64,
    /// Segments in scope that were not read in full. An empty `hits` says nothing about them.
    pub(crate) gaps: Vec<SearchGap>,
    /// Whether the archived scope was read: true when no archive is configured or its
    /// directory was listed.
    pub(crate) archive_read: bool,
    /// Why the archive was not read, when it is configured and not read.
    pub(crate) archive_note: Option<String>,
}

impl Search {
    /// Whether every segment in scope was read in full, so that the hits are every record
    /// the query selects. Records counted in `unplaced` and `not_json` are named exclusions,
    /// not unread scope.
    #[must_use]
    pub(crate) fn is_complete(&self) -> bool {
        self.archive_read && self.gaps.is_empty()
    }
}

/// One segment to read.
struct Unit {
    sequence: SegmentSequence,
    origin: Origin,
    path: PathBuf,
    /// The length a local segment had when the scan began; the scan reads no further.
    length: Option<u64>,
    /// Where a segment retired after the listing is read instead.
    fallback: Option<PathBuf>,
}

/// The query with its JSON profile, built once per scan.
struct Matcher<'a> {
    query: &'a SearchQuery,
    profile: Option<Profile>,
}

impl SegmentStore {
    /// Select the records that satisfy `query`, from every local segment and, per `archive`,
    /// every segment retired locally, reading each one in full.
    ///
    /// A segment held both locally and in the archive is read once, from the local copy. The
    /// open segment is read up to its last complete page, as of the start of the scan. A
    /// segment that cannot be read in full is named in [`Search::gaps`] and the scan goes on.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` for an empty literal, a zero limit or a malformed pointer, and
    /// `STORAGE_FAILURE` when the segment directory or the archive directory cannot be listed,
    /// or when the JSON profile cannot be built.
    pub(crate) fn search(
        &self,
        query: &SearchQuery,
        archive: ArchiveScope<'_>,
    ) -> Result<Search, Error> {
        query.validate()?;
        let matcher = Matcher::new(query)?;
        let mut answer = Search::default();
        let mut units = self.local_units(archive)?;
        let held: Vec<SegmentSequence> = units.iter().map(|unit| unit.sequence).collect();
        match archive {
            ArchiveScope::NotConfigured => answer.archive_read = true,
            ArchiveScope::Unreadable(cause) => answer.archive_note = Some(cause.to_owned()),
            ArchiveScope::Directory(root) => match archived_units(root, &held)? {
                Some(archived) => {
                    answer.archive_read = true;
                    units.extend(archived);
                }
                None => {
                    answer.archive_note = Some(format!("{} does not exist", root.display()));
                }
            },
        }
        units.sort_by_key(|unit| unit.sequence);
        for unit in units {
            if query
                .after
                .is_some_and(|(sequence, _)| unit.sequence < sequence)
            {
                continue;
            }
            if matcher.read_unit(&unit, &mut answer).is_break() {
                break;
            }
        }
        Ok(answer)
    }

    /// The local segments, each with the length it has now. A segment that retention deleted
    /// after the listing is not listed.
    fn local_units(&self, archive: ArchiveScope<'_>) -> Result<Vec<Unit>, Error> {
        let mut units = Vec::new();
        for sequence in directory::segment_sequences(&self.dir)? {
            let path = self.dir.join(sequence.file_name());
            match fs::metadata(&path) {
                Ok(meta) => units.push(Unit {
                    sequence,
                    origin: Origin::Local,
                    path,
                    length: Some(meta.len()),
                    fallback: match archive {
                        ArchiveScope::Directory(root) => Some(root.join(sequence.file_name())),
                        _ => None,
                    },
                }),
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        format!("could not stat segment {sequence}: {source}"),
                    ));
                }
            }
        }
        Ok(units)
    }
}

/// The segments of the archive directory that are not held locally, or `None` when the
/// directory does not exist yet.
fn archived_units(root: &Path, held: &[SegmentSequence]) -> Result<Option<Vec<Unit>>, Error> {
    let names = match fs::read_dir(root) {
        Ok(names) => names,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(Error::new(
                "STORAGE_FAILURE",
                format!("archive directory {}: {error}", root.display()),
            ));
        }
    };
    let mut units = Vec::new();
    for item in names {
        let item = item.map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("archive directory {}: {error}", root.display()),
            )
        })?;
        let Some(sequence) = directory::sequence_of(&item.file_name()) else {
            continue;
        };
        if !held.contains(&sequence) {
            units.push(Unit {
                sequence,
                origin: Origin::Archive,
                path: item.path(),
                length: None,
                fallback: None,
            });
        }
    }
    Ok(Some(units))
}

impl<'a> Matcher<'a> {
    fn new(query: &'a SearchQuery) -> Result<Self, Error> {
        let profile = if query.fields.is_empty() {
            None
        } else {
            Some(Profile::standard().map_err(|error| {
                Error::new(
                    "STORAGE_FAILURE",
                    format!("the JSON profile is not available: {error}"),
                )
            })?)
        };
        Ok(Self { query, profile })
    }

    /// Read one segment into `answer`. Breaks when the limit ended the scan.
    fn read_unit(&self, unit: &Unit, answer: &mut Search) -> std::ops::ControlFlow<()> {
        let mut origin = unit.origin;
        let bytes = match read_bytes(&unit.path, unit.length) {
            Ok(bytes) => bytes,
            Err(source) => match (source.kind(), unit.fallback.as_deref()) {
                // Retention deleted the segment after the listing; its archived copy is the
                // same file.
                (std::io::ErrorKind::NotFound, Some(copy)) => match read_bytes(copy, None) {
                    Ok(bytes) => {
                        origin = Origin::Archive;
                        bytes
                    }
                    Err(error) => {
                        gap(
                            answer,
                            unit,
                            Origin::Archive,
                            format!("could not read: {error}"),
                        );
                        return std::ops::ControlFlow::Continue(());
                    }
                },
                _ => {
                    gap(answer, unit, origin, format!("could not read: {source}"));
                    return std::ops::ControlFlow::Continue(());
                }
            },
        };
        let read = match crate::segment::read(&bytes, unit.sequence) {
            Ok(read) => read,
            Err(error) => {
                gap(answer, unit, origin, format!("does not parse: {error}"));
                return std::ops::ControlFlow::Continue(());
            }
        };
        answer.segments_read += 1;
        // The open segment ends where the scan began, and a live file may end mid-flush.
        // An archived copy is a closed segment, so an unfinished end is damage.
        if origin == Origin::Archive
            && matches!(
                read.end.state,
                SegmentEndState::NoCommit | SegmentEndState::Torn | SegmentEndState::AfterCommit
            )
        {
            gap(
                answer,
                unit,
                origin,
                format!(
                    "ends without a valid commit: {} trailing bytes",
                    read.end.trailing_bytes
                ),
            );
        }
        for page in &read.pages {
            if !self
                .query
                .received_ms
                .as_ref()
                .is_none_or(|window| window.contains(&page.received_from_ms))
            {
                continue;
            }
            for (index, record) in page.records().enumerate() {
                let ordinal = Ordinal::new(page.first.get() + index as u64);
                if self
                    .query
                    .after
                    .is_some_and(|after| (unit.sequence, ordinal) <= after)
                {
                    continue;
                }
                answer.records_examined += 1;
                let event_ns = page.source_time_ns(index);
                if let Some(window) = &self.query.event_ns {
                    match event_ns {
                        Some(at) if window.contains(&at) => {}
                        Some(_) => continue,
                        None => {
                            answer.unplaced += 1;
                            continue;
                        }
                    }
                }
                if !self.says(record, answer) {
                    continue;
                }
                answer.hits.push(SearchHit {
                    sequence: unit.sequence,
                    ordinal,
                    origin,
                    source: page.source.clone(),
                    format: page.format,
                    received_at_ms: page.received_from_ms,
                    event_ns,
                    bytes: record.to_vec(),
                });
                if self
                    .query
                    .limit
                    .is_some_and(|limit| answer.hits.len() >= limit)
                {
                    answer.next = Some((unit.sequence, ordinal));
                    return std::ops::ControlFlow::Break(());
                }
            }
        }
        std::ops::ControlFlow::Continue(())
    }

    /// Whether the record holds the literal and satisfies every structured predicate.
    fn says(&self, record: &[u8], answer: &mut Search) -> bool {
        if let Some(literal) = &self.query.literal
            && find(record, literal).is_none()
        {
            return false;
        }
        let Some(profile) = &self.profile else {
            return true;
        };
        let source = SourceDocument {
            id: RECORD_DOCUMENT_ID,
            bytes: record,
        };
        let Ok(document) = analyze(source, profile) else {
            answer.not_json += 1;
            return false;
        };
        self.query.fields.iter().all(|field| {
            document.values().iter().any(|value| {
                value.path() == field.pointer
                    && field
                        .value
                        .holds(value.kind(), &document.text()[value.span()])
            })
        })
    }
}

fn gap(answer: &mut Search, unit: &Unit, origin: Origin, reason: String) {
    answer.gaps.push(SearchGap {
        sequence: unit.sequence,
        origin,
        reason,
    });
}

/// A local segment up to the length it had when the scan began, or an archived file whole.
fn read_bytes(path: &Path, length: Option<u64>) -> std::io::Result<Vec<u8>> {
    match length {
        Some(length) => prefix_of(&fs::File::open(path)?, length),
        None => fs::read(path),
    }
}

impl FieldValue {
    /// Whether a value of `kind` whose lexical text is `raw` is this value. A string's text
    /// excludes its quotes and still carries its escapes.
    fn holds(&self, kind: Kind, raw: &str) -> bool {
        match (self, kind) {
            (Self::String(want), Kind::String) => unescape(raw).is_some_and(|got| &got == want),
            (Self::Number(want), Kind::Number) => raw == want,
            (Self::Bool(true), Kind::True) | (Self::Bool(false), Kind::False) => true,
            (Self::Null, Kind::Null) => true,
            _ => false,
        }
    }
}

/// The characters a JSON string's escapes stand for, or `None` for an escape that names no
/// character: an unknown escape or an unpaired surrogate.
fn unescape(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next()? {
            '"' => out.push('"'),
            '\\' => out.push('\\'),
            '/' => out.push('/'),
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{c}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'u' => {
                let unit = hex4(&mut chars)?;
                let code = if (0xD800..0xDC00).contains(&unit) {
                    if chars.next()? != '\\' || chars.next()? != 'u' {
                        return None;
                    }
                    let low = hex4(&mut chars)?;
                    if !(0xDC00..0xE000).contains(&low) {
                        return None;
                    }
                    0x1_0000 + ((unit - 0xD800) << 10) + (low - 0xDC00)
                } else {
                    unit
                };
                out.push(char::from_u32(code)?);
            }
            _ => return None,
        }
    }
    Some(out)
}

fn hex4(chars: &mut Chars<'_>) -> Option<u32> {
    let mut value = 0;
    for _ in 0..4 {
        value = value * 16 + chars.next()?.to_digit(16)?;
    }
    Some(value)
}
