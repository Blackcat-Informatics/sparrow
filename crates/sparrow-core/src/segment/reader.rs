// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The strict reader of one live segment file.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
};

use purrdf::{
    gts::v2::{
        FileEnd, FramingDamage, Line, LiteralValue, RdfFold, RdfGraph, ReadCapacity, ReadGraph,
        RebuildState, Term, TermId, read as read_gts,
    },
    xsd::datatype::XSD_STRING,
};

use super::{
    envelope::{Predicate, decode_lengths, decode_source_times, parse_format_iri, parse_subject},
    error::{FramingFault, PageFault, RowFault, SegmentDamage, SegmentError},
    types::{NO_SOURCE_TIME_NS, Ordinal, SegmentSequence, SegmentSource},
};
use crate::format::Format;

pub(super) type Digest = [u8; 32];

/// How a page's blob divides into records.
#[derive(Clone, Debug)]
enum Framing {
    /// The whole blob is the one record.
    Whole,
    /// Each record ends at a line feed.
    Lines,
    /// The end offset of each record, from the page's `lengths` row.
    Lengths(Vec<usize>),
}

/// One page of a segment: whole records of one source and one format.
#[derive(Clone, Debug)]
pub struct SegmentPage<'a> {
    /// The source of every record in the page.
    pub source: SegmentSource,
    /// The format of every record in the page.
    pub format: Format,
    /// The least receipt time of any record in the page, in Unix milliseconds.
    pub received_from_ms: u64,
    /// The greatest receipt time of any record in the page, in Unix milliseconds.
    pub received_to_ms: u64,
    /// The least and greatest source time of the page's records in Unix
    /// milliseconds, rounded down, or `None` when no record has one.
    pub event_ms: Option<(u64, u64)>,
    /// The ordinal of the page's first record. The records have consecutive
    /// ordinals from it.
    pub first: Ordinal,
    records: u64,
    bytes: Cow<'a, [u8]>,
    framing: Framing,
    source_times: Option<Vec<i64>>,
}

impl SegmentPage<'_> {
    /// The number of records in the page, at least one.
    #[must_use]
    pub const fn record_count(&self) -> u64 {
        self.records
    }

    /// The bytes of every record, back to back.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Whether the bytes are borrowed from the supplied file bytes. They are owned
    /// where PurRDF rebuilt or decompressed them.
    #[must_use]
    pub const fn is_borrowed(&self) -> bool {
        matches!(self.bytes, Cow::Borrowed(_))
    }

    /// The source time of the record at `record` in the page: UTC nanoseconds since the
    /// Unix epoch, or `None` when the record has none. A page without a `sourceTimes`
    /// row, such as one written before the row existed, has no source time for any
    /// record, and `None` is also returned for an index past the page's records.
    #[must_use]
    pub fn source_time_ns(&self, record: usize) -> Option<i64> {
        self.source_times
            .as_ref()?
            .get(record)
            .copied()
            .filter(|at| *at != NO_SOURCE_TIME_NS)
    }

    /// The records in order, each exactly as it was appended.
    #[must_use]
    pub fn records(&self) -> SegmentRecords<'_> {
        SegmentRecords {
            bytes: &self.bytes,
            framing: &self.framing,
            index: 0,
            offset: 0,
        }
    }
}

/// The records of a page, in order.
#[derive(Clone, Debug)]
pub struct SegmentRecords<'p> {
    bytes: &'p [u8],
    framing: &'p Framing,
    index: usize,
    offset: usize,
}

impl<'p> Iterator for SegmentRecords<'p> {
    type Item = &'p [u8];

    fn next(&mut self) -> Option<Self::Item> {
        let end = match self.framing {
            Framing::Whole => (self.index == 0).then_some(self.bytes.len())?,
            Framing::Lines => {
                let rest = self.bytes.get(self.offset..)?;
                if rest.is_empty() {
                    return None;
                }
                self.offset + rest.iter().position(|byte| *byte == b'\n')? + 1
            }
            Framing::Lengths(ends) => *ends.get(self.index)?,
        };
        let record = self.bytes.get(self.offset..end)?;
        self.index += 1;
        self.offset = end;
        Some(record)
    }
}

/// How a segment file ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentEndState {
    /// The file holds no valid commit: it is empty, or holds the header or frames
    /// before the first commit.
    NoCommit,
    /// The file ends inside an item.
    Torn,
    /// Frames follow the last valid commit.
    AfterCommit,
    /// The file ends at a valid commit.
    AtValidCommit,
}

/// The end of a segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentEnd {
    /// How the file ends.
    pub state: SegmentEndState,
    /// The bytes after the last complete item. They are the whole file when
    /// creation was cut inside the header.
    pub trailing_bytes: usize,
    /// The distinct blobs, by digest, that no returned page names: the blobs of a
    /// row group whose rows were cut off.
    pub unnamed_blobs: u64,
}

/// The pages of one segment file and how it ends.
#[derive(Clone, Debug)]
pub struct SegmentRead<'a> {
    /// The pages in page-number order. Their records have consecutive ordinals
    /// from zero.
    pub pages: Vec<SegmentPage<'a>>,
    /// The least receipt time of any page in Unix milliseconds, or `None` when
    /// there is no page.
    pub least_received_ms: Option<u64>,
    /// The greatest receipt time of any page in Unix milliseconds, or `None` when
    /// there is no page.
    pub greatest_received_ms: Option<u64>,
    /// How the file ends.
    pub end: SegmentEnd,
}

impl SegmentRead<'_> {
    /// The records in all pages.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.pages.iter().map(SegmentPage::record_count).sum()
    }
}

/// The headers of the segment files that Sparrow reads, oldest first. They differ in the registry
/// version, the fourth byte. PurRDF writes version 1 up to 5.1.2 and version 3 from 5.1.3, and the
/// last header here is the one the writer emits.
///
/// The usage line of `sparrowd` names these versions for the deploy scripts, which refuse an image
/// that does not name the version of a segment in the store.
pub(super) const HEADERS: [[u8; 12]; 2] = [
    [
        0x87, 0x01, 0x02, 0x01, 0x01, 0x82, 0x02, 0x03, 0x81, 0x01, 0x81, 0x01,
    ],
    [
        0x87, 0x01, 0x02, 0x03, 0x01, 0x82, 0x02, 0x03, 0x81, 0x01, 0x81, 0x01,
    ],
];

/// What the first bytes of a file are.
pub(super) enum Opening {
    /// The header of a segment writer, with its length.
    Header(usize),
    /// The start of such a header, and the file ends there.
    CutHeader,
    /// Other bytes, and fewer than a header has.
    ShortFile,
    /// Other bytes.
    Foreign,
}

/// Compare the first bytes of a file with the headers that Sparrow reads.
pub(super) fn opening(bytes: &[u8]) -> Opening {
    let [first, _] = &HEADERS;
    if let Some(header) = HEADERS.iter().find(|header| bytes.starts_with(*header)) {
        Opening::Header(header.len())
    } else if HEADERS.iter().any(|header| header.starts_with(bytes)) {
        Opening::CutHeader
    } else if bytes.len() < first.len() {
        Opening::ShortFile
    } else {
        Opening::Foreign
    }
}

fn damaged(damage: SegmentDamage) -> SegmentError {
    SegmentError::Damaged(damage)
}

fn page_damaged(page: u64, fact: PageFault) -> SegmentError {
    damaged(SegmentDamage::Page { page, fact })
}

/// Read the bytes of one segment file.
///
/// The pages come back in page-number order, each with its records, and the least
/// and greatest receipt time and the end of the file are reported. A page's bytes
/// are found by the digest its envelope names and never by blob position, so a
/// segment compacted by PurRDF reads to the same pages and records. The reader
/// returns every row group whose `Quads` frame is complete, committed or not; a
/// file cut inside a flush returns the leading row groups of that flush and not
/// the rest. Every returned page is whole.
///
/// A file that is a proper prefix of the header the writer emits, the empty file
/// included, is a segment whose creation was cut: it reads as no pages with all
/// its bytes trailing.
///
/// Zero bytes at the end of the file are stripped before PurRDF reads it and are
/// reported as trailing bytes together with any torn bytes before them, so a torn
/// frame that ends in a zero byte reads as torn.
///
/// # Errors
/// Returns [`SegmentError::Damaged`], naming the page and the fact where there is
/// one, when the file is not a segment of `sequence` that the writer could have
/// written, then cut: a row outside the envelope, a page with a missing or
/// repeated row, an object of the wrong kind, a zero record count, a digest with
/// no blob, a framing rule that does not hold, page numbers or ordinals that are
/// not contiguous from zero, a page of another sequence, or a PurRDF finding of
/// damage, recovery, an unverified rebuild, a failed profile check or an invalid
/// commit. Returns [`SegmentError::Unreadable`]
/// when PurRDF cannot read the file.
pub fn read(bytes: &[u8], sequence: SegmentSequence) -> Result<SegmentRead<'_>, SegmentError> {
    let Whole {
        envelopes,
        mut blobs,
        state,
        trailing_bytes,
    } = whole(bytes, sequence)?;
    // The pages that still need each blob. Pages with the same bytes share one.
    let mut uses = HashMap::<Digest, usize>::with_capacity(envelopes.len());
    for envelope in &envelopes {
        *uses.entry(envelope.digest).or_default() += 1;
    }
    let unnamed_blobs = blobs
        .keys()
        .filter(|digest| !uses.contains_key(*digest))
        .count();
    let mut pages = Vec::with_capacity(envelopes.len());
    for (number, envelope) in (0_u64..).zip(envelopes) {
        let left = uses.entry(envelope.digest).or_default();
        *left = left.saturating_sub(1);
        // The last page of a blob takes it, so a decoded page is held once.
        let page = if *left == 0 {
            blobs.remove(&envelope.digest)
        } else {
            blobs.get(&envelope.digest).cloned()
        };
        let page = page.ok_or_else(|| page_damaged(number, PageFault::NoBlob))?;
        pages.push(envelope.page(number, page)?);
    }
    Ok(SegmentRead {
        least_received_ms: pages.iter().map(|page| page.received_from_ms).min(),
        greatest_received_ms: pages.iter().map(|page| page.received_to_ms).max(),
        end: SegmentEnd {
            state,
            trailing_bytes,
            unnamed_blobs: u64::try_from(unnamed_blobs).unwrap_or(u64::MAX),
        },
        pages,
    })
}

/// What a whole read of a segment file finds, before pages are paired with their bytes.
pub(super) struct Whole<'a> {
    /// The envelope of each page, in page-number order.
    pub(super) envelopes: Vec<Envelope>,
    /// The decoded blobs, by digest.
    pub(super) blobs: HashMap<Digest, Cow<'a, [u8]>>,
    pub(super) state: SegmentEndState,
    trailing_bytes: usize,
}

/// The file bytes without the zero bytes at their end. A file grown before its data reached
/// disk ends in zero bytes that are no frame.
pub(super) fn without_zero_tail(bytes: &[u8]) -> &[u8] {
    let zero_tail = bytes.iter().rev().take_while(|byte| **byte == 0).count();
    &bytes[..bytes.len() - zero_tail]
}

/// Read and verify every frame of the file, as [`read`] does.
pub(super) fn whole(bytes: &[u8], sequence: SegmentSequence) -> Result<Whole<'_>, SegmentError> {
    match opening(bytes) {
        Opening::ShortFile => {
            return Err(damaged(SegmentDamage::ShortFile {
                length: bytes.len(),
            }));
        }
        Opening::CutHeader => {
            return Ok(Whole {
                envelopes: Vec::new(),
                blobs: HashMap::new(),
                state: if bytes.is_empty() {
                    SegmentEndState::NoCommit
                } else {
                    SegmentEndState::Torn
                },
                trailing_bytes: bytes.len(),
            });
        }
        // PurRDF names what is wrong with foreign bytes.
        Opening::Header(_) | Opening::Foreign => {}
    }
    // The zero bytes are stripped here, so PurRDF never counts them, and the rest must read
    // whole.
    let body = without_zero_tail(bytes);
    let mut graph = match read_gts(body, ReadCapacity::default()) {
        Ok(ReadGraph::Second(graph)) => graph,
        Ok(_) => return Err(damaged(SegmentDamage::NotGenerationTwo)),
        Err(error) => {
            return Err(SegmentError::Unreadable {
                source: std::sync::Arc::new(ReadFailure(format!("{error:?}"))),
            });
        }
    };
    let (state, trailing) = check_graph(&graph)?;
    let blobs = std::mem::take(&mut graph.blobs)
        .into_iter()
        .map(|mut blob| (blob.name.digest, std::mem::take(&mut blob.bytes)))
        .collect();
    Ok(Whole {
        envelopes: envelopes_of(&graph.rdf, sequence)?,
        blobs,
        state,
        trailing_bytes: trailing + bytes.len() - body.len(),
    })
}

/// A PurRDF read error, kept as text because the library's error is a plain
/// debug value.
#[derive(Debug)]
pub(super) struct ReadFailure(pub(super) String);

impl std::fmt::Display for ReadFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReadFailure {}

/// Require what PurRDF reports about the file to be what a cut or whole segment of
/// this module's writer reports. Returns the end state and the trailing bytes.
fn check_graph(graph: &RdfGraph<'_>) -> Result<(SegmentEndState, usize), SegmentError> {
    if graph.item_refusal.is_some() {
        return Err(damaged(SegmentDamage::ItemRefusal));
    }
    if graph.recovery_refusal.is_some() {
        return Err(damaged(SegmentDamage::RecoveryRefusal));
    }
    if !graph.resynchronizations.is_empty() {
        return Err(damaged(SegmentDamage::Resynchronized {
            count: graph.resynchronizations.len(),
        }));
    }
    if !graph.parity_recoveries.is_empty() {
        return Err(damaged(SegmentDamage::ParityRecovered {
            count: graph.parity_recoveries.len(),
        }));
    }
    let state = match graph.end {
        FileEnd::Torn => SegmentEndState::Torn,
        FileEnd::NoCommit => SegmentEndState::NoCommit,
        FileEnd::AfterCommit => SegmentEndState::AfterCommit,
        FileEnd::AtValidCommit => SegmentEndState::AtValidCommit,
        state => return Err(damaged(SegmentDamage::EndState { state })),
    };
    let (trailing, expected_left_out) = match graph.framing_tail {
        None => (0, 0),
        Some(FramingDamage::TornTail { length, .. }) => (length, 1),
        Some(_) => {
            return Err(damaged(SegmentDamage::EndState {
                state: FileEnd::Undelimitable,
            }));
        }
    };
    if graph.left_out != expected_left_out {
        return Err(damaged(SegmentDamage::LeftOut {
            found: graph.left_out,
            expected: expected_left_out,
        }));
    }
    if graph.segment_durability.len() != 1 {
        return Err(damaged(SegmentDamage::Segments {
            count: graph.segment_durability.len(),
        }));
    }
    if graph
        .rebuilds
        .iter()
        .any(|rebuild| rebuild.state != RebuildState::Verified)
    {
        return Err(damaged(SegmentDamage::RebuildNotVerified));
    }
    if !graph.frame_failures.is_empty() {
        return Err(damaged(SegmentDamage::FrameFailures {
            count: graph.frame_failures.len(),
        }));
    }
    if !graph.opaque_items.is_empty() {
        return Err(damaged(SegmentDamage::OpaqueItems {
            count: graph.opaque_items.len(),
        }));
    }
    if !graph.profile_violations.is_empty() {
        return Err(damaged(SegmentDamage::ProfileViolations {
            count: graph.profile_violations.len(),
        }));
    }
    if !graph.invalid_commits.is_empty() {
        return Err(damaged(SegmentDamage::InvalidCommits {
            count: graph.invalid_commits.len(),
        }));
    }
    Ok((state, trailing))
}

/// The objects of one page's rows, by predicate.
#[derive(Default)]
struct PageRows {
    objects: [Option<TermId>; Predicate::ALL.len()],
}

fn slot(predicate: Predicate) -> usize {
    Predicate::ALL
        .iter()
        .position(|known| *known == predicate)
        .unwrap_or(0)
}

/// The rows of the graph grouped by page number.
fn collect_rows(
    rdf: &RdfFold,
    sequence: SegmentSequence,
) -> Result<BTreeMap<u64, PageRows>, SegmentError> {
    let mut pages = BTreeMap::<u64, PageRows>::new();
    for line in rdf.lines() {
        let Line::Quad([subject, predicate, object], None) = line else {
            return Err(damaged(SegmentDamage::Row(RowFault::NotDefaultGraphQuad)));
        };
        let Some(Term::Iri(predicate)) = rdf.term(predicate) else {
            return Err(damaged(SegmentDamage::Row(RowFault::UnknownPredicate)));
        };
        let predicate = Predicate::from_iri(predicate)
            .ok_or_else(|| damaged(SegmentDamage::Row(RowFault::UnknownPredicate)))?;
        let (found, page) = match rdf.term(subject) {
            Some(Term::Iri(text)) => parse_subject(text),
            _ => None,
        }
        .ok_or_else(|| damaged(SegmentDamage::Row(RowFault::SubjectNotPage)))?;
        if found != sequence.get() {
            return Err(page_damaged(page, PageFault::OtherSequence { found }));
        }
        let entry = pages.entry(page).or_default();
        let Some(place) = entry.objects.get_mut(slot(predicate)) else {
            continue;
        };
        if place.replace(object).is_some() {
            return Err(page_damaged(page, PageFault::RepeatedRow(predicate.name())));
        }
    }
    Ok(pages)
}

/// The decoded rows of one page.
#[derive(Clone)]
pub(super) struct Envelope {
    /// The digest of the blob that holds the page's bytes.
    pub(super) digest: Digest,
    /// The source of every record in the page.
    pub(super) source: SegmentSource,
    format: Format,
    /// The least and greatest receipt time of the page's records in Unix milliseconds.
    pub(super) received_ms: (u64, u64),
    event_ms: Option<(u64, u64)>,
    first: u64,
    pub(super) records: u64,
    lengths: Option<Vec<u8>>,
    source_times: Option<Vec<i64>>,
}

impl Envelope {
    /// The least and greatest source time of the page in Unix milliseconds, when every one of its
    /// records is known to have a source time.
    pub(super) fn all_event_ms(&self) -> Option<(u64, u64)> {
        let every = self
            .source_times
            .as_ref()
            .is_some_and(|times| !times.contains(&NO_SOURCE_TIME_NS));
        self.event_ms.filter(|_| every)
    }

    /// The memory the envelope holds, about.
    pub(super) fn held_bytes(&self) -> usize {
        size_of::<Self>()
            + self.source.as_str().len()
            + self.lengths.as_ref().map_or(0, Vec::len)
            + self
                .source_times
                .as_ref()
                .map_or(0, |times| size_of_val(times.as_slice()))
    }

    /// Whether the page holds a record whose ordinal lies in `ordinals`.
    pub(super) fn holds_any_of(&self, ordinals: &std::ops::Range<u64>) -> bool {
        self.first.max(ordinals.start) < self.end().min(ordinals.end)
    }

    /// The ordinal after the last record of the page.
    pub(super) fn end(&self) -> u64 {
        self.first.saturating_add(self.records)
    }

    /// The page `number` with this envelope and the bytes of its blob.
    pub(super) fn page(
        self,
        number: u64,
        bytes: Cow<'_, [u8]>,
    ) -> Result<SegmentPage<'_>, SegmentError> {
        let framing = frame(self.lengths.as_deref(), self.records, &bytes)
            .map_err(|fault| page_damaged(number, PageFault::Framing(fault)))?;
        Ok(SegmentPage {
            source: self.source,
            format: self.format,
            received_from_ms: self.received_ms.0,
            received_to_ms: self.received_ms.1,
            event_ms: self.event_ms,
            first: Ordinal::new(self.first),
            records: self.records,
            bytes,
            framing,
            source_times: self.source_times,
        })
    }
}

/// What the graph says an object is.
struct Objects<'g> {
    rdf: &'g RdfFold,
    values: HashMap<TermId, &'g LiteralValue>,
}

impl<'g> Objects<'g> {
    fn value(&self, object: Option<TermId>) -> Option<&'g LiteralValue> {
        self.values.get(&object?).copied()
    }

    fn unsigned(&self, object: Option<TermId>) -> Option<u64> {
        match self.value(object)? {
            LiteralValue::Unsigned(value) => Some(*value),
            _ => None,
        }
    }

    fn octets(&self, object: Option<TermId>) -> Option<&'g [u8]> {
        match self.value(object)? {
            LiteralValue::Octets(value) => Some(value),
            _ => None,
        }
    }

    fn source(&self, object: Option<TermId>) -> Option<SegmentSource> {
        let Term::Typed { lexical, datatype } = self.rdf.term(object?)? else {
            return None;
        };
        match self.rdf.term(*datatype)? {
            Term::Iri(iri) if iri == XSD_STRING => SegmentSource::new(lexical).ok(),
            _ => None,
        }
    }

    fn format(&self, object: Option<TermId>) -> Option<Format> {
        match self.rdf.term(object?)? {
            Term::Iri(iri) => parse_format_iri(iri),
            _ => None,
        }
    }

    fn time_ms(&self, object: Option<TermId>) -> Option<u64> {
        let LiteralValue::Time(seconds, nanoseconds) = self.value(object)? else {
            return None;
        };
        if *nanoseconds % 1_000_000 != 0 {
            return None;
        }
        u64::try_from(*seconds)
            .ok()?
            .checked_mul(1000)?
            .checked_add(u64::from(*nanoseconds / 1_000_000))
    }

    /// The decoded rows of a page, naming the first fact that is false.
    fn envelope(&self, rows: &PageRows) -> Result<Envelope, PageFault> {
        let object = |predicate: Predicate| rows.objects.get(slot(predicate)).copied().flatten();
        let required = |predicate: Predicate| {
            object(predicate)
                .map(Some)
                .ok_or(PageFault::MissingRow(predicate.name()))
        };
        let wrong = |predicate: Predicate| PageFault::WrongObject(predicate.name());
        let digest = self
            .octets(required(Predicate::Digest)?)
            .and_then(|octets| Digest::try_from(octets).ok())
            .ok_or_else(|| wrong(Predicate::Digest))?;
        let source = self
            .source(required(Predicate::Source)?)
            .ok_or_else(|| wrong(Predicate::Source))?;
        let format = self
            .format(required(Predicate::Format)?)
            .ok_or_else(|| wrong(Predicate::Format))?;
        let received_from = self
            .time_ms(required(Predicate::ReceivedFrom)?)
            .ok_or_else(|| wrong(Predicate::ReceivedFrom))?;
        let received_to = self
            .time_ms(required(Predicate::ReceivedTo)?)
            .filter(|to| *to >= received_from)
            .ok_or_else(|| wrong(Predicate::ReceivedTo))?;
        let event_ms = match (object(Predicate::EventFrom), object(Predicate::EventTo)) {
            (None, None) => None,
            (Some(_), None) => return Err(PageFault::MissingRow(Predicate::EventTo.name())),
            (None, Some(_)) => return Err(PageFault::MissingRow(Predicate::EventFrom.name())),
            (from, to) => {
                let from = self
                    .time_ms(from)
                    .ok_or_else(|| wrong(Predicate::EventFrom))?;
                let to = self
                    .time_ms(to)
                    .filter(|to| *to >= from)
                    .ok_or_else(|| wrong(Predicate::EventTo))?;
                Some((from, to))
            }
        };
        let first = self
            .unsigned(required(Predicate::First)?)
            .ok_or_else(|| wrong(Predicate::First))?;
        let records = self
            .unsigned(required(Predicate::Records)?)
            .ok_or_else(|| wrong(Predicate::Records))?;
        if records == 0 {
            return Err(PageFault::NoRecords);
        }
        let source_times = match object(Predicate::SourceTimes) {
            None => None,
            Some(id) => {
                let times = self
                    .octets(Some(id))
                    .and_then(|value| decode_source_times(value, records))
                    .ok_or_else(|| wrong(Predicate::SourceTimes))?;
                let Some(extrema) = event_ms else {
                    return Err(PageFault::MissingRow(Predicate::EventFrom.name()));
                };
                // Every present time is at or after the epoch, and the page's event
                // extrema are the least and greatest of them rounded down.
                let present = times.iter().filter(|at| **at != NO_SOURCE_TIME_NS);
                let mut least_greatest: Option<(u64, u64)> = None;
                for at in present {
                    let ms =
                        u64::try_from(*at).map_err(|_| wrong(Predicate::SourceTimes))? / 1_000_000;
                    least_greatest = Some(least_greatest.map_or((ms, ms), |(least, greatest)| {
                        (least.min(ms), greatest.max(ms))
                    }));
                }
                if least_greatest != Some(extrema) {
                    return Err(wrong(Predicate::SourceTimes));
                }
                Some(times)
            }
        };
        let lengths = match object(Predicate::Lengths) {
            None => None,
            Some(id) => Some(
                self.octets(Some(id))
                    .ok_or_else(|| wrong(Predicate::Lengths))?
                    .to_vec(),
            ),
        };
        Ok(Envelope {
            digest,
            source,
            format,
            received_ms: (received_from, received_to),
            event_ms,
            first,
            records,
            lengths,
            source_times,
        })
    }
}

/// How a blob divides into `records` records, by the rules of the format in the
/// order the format states them.
fn frame(lengths: Option<&[u8]>, records: u64, blob: &[u8]) -> Result<Framing, FramingFault> {
    if let Some(lengths) = lengths {
        if records < 2 {
            return Err(FramingFault::LengthsOnShortPage);
        }
        return decode_lengths(lengths, records, blob.len()).map(Framing::Lengths);
    }
    if records == 1 {
        return Ok(Framing::Whole);
    }
    if blob.last() != Some(&b'\n') {
        return Err(FramingFault::LinesUnterminated);
    }
    let found =
        u64::try_from(blob.iter().filter(|byte| **byte == b'\n').count()).unwrap_or(u64::MAX);
    if found != records {
        return Err(FramingFault::LinesCount { found, records });
    }
    Ok(Framing::Lines)
}

/// The envelopes of the graph in page-number order. The numbers are contiguous from zero, and
/// the ordinals are too.
pub(super) fn envelopes_of(
    rdf: &RdfFold,
    sequence: SegmentSequence,
) -> Result<Vec<Envelope>, SegmentError> {
    let mut envelopes = Vec::new();
    for_each_envelope(rdf, sequence, |_, envelope| {
        envelopes.push(envelope);
        Ok::<_, SegmentError>(())
    })?;
    Ok(envelopes)
}

/// Give `each` the number and the envelope of each page, in the order and under the rules of
/// [`envelopes_of`], with one envelope held at a time.
pub(super) fn for_each_envelope<E: From<SegmentError>>(
    rdf: &RdfFold,
    sequence: SegmentSequence,
    mut each: impl FnMut(u64, Envelope) -> Result<(), E>,
) -> Result<(), E> {
    let rows = collect_rows(rdf, sequence)?;
    let objects = Objects {
        rdf,
        values: rdf
            .values()
            .iter()
            .map(|(id, value)| (*id, value))
            .collect(),
    };
    let mut next_ordinal = 0_u64;
    for (expected, (number, rows)) in (0_u64..).zip(rows) {
        if number != expected {
            return Err(damaged(SegmentDamage::PageNumbers {
                expected,
                found: number,
            })
            .into());
        }
        let envelope = objects
            .envelope(&rows)
            .map_err(|fact| page_damaged(number, fact))?;
        if envelope.first != next_ordinal {
            return Err(page_damaged(
                number,
                PageFault::Ordinal {
                    expected: next_ordinal,
                    found: envelope.first,
                },
            )
            .into());
        }
        next_ordinal = next_ordinal
            .checked_add(envelope.records)
            .ok_or_else(|| page_damaged(number, PageFault::WrongObject("records")))?;
        each(number, envelope)?;
    }
    Ok(())
}
