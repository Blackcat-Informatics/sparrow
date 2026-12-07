// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Measures `PurRDF`'s GTS generation 2 segment format on a real log sample.
//!
//! ```text
//! cargo build --locked --release -p sparrow-core --example segment_bench
//! target/release/examples/segment_bench --input PATH \
//!     [--records N] [--page-bytes 16384] [--source LABEL] \
//!     [--envelope record|lean|page]
//! ```
//!
//! The input is a file of newline-delimited records (syslog lines or JSONL). A
//! record is the bytes of one line without its `\n`; an empty line is a record.
//! `--records N` keeps the first N records, which is the segment size under test.
//! A page is a run of whole records, each stored with its `\n`, of at most
//! `--page-bytes` bytes; one record longer than that forms a page of its own. The
//! pages concatenate to the consumed input prefix byte for byte.
//!
//! `--page-bytes` is at most 16,384. The canonical form stores a blob longer than
//! that as content-defined chunks, and a range read by the digest of the whole
//! blob then finds no unit. A single record longer than 16,384 bytes still forms
//! a page of its own; `oversize_pages` counts the pages longer than 16,384 bytes.
//! Point reads probe only pages of at most 16,384 bytes and fail when none exists.
//!
//! A final line with no `\n` is not a complete record. It is not consumed, is not
//! stored and is reported as `unterminated_tail_bytes`; the consumed prefix
//! (`raw_bytes`) ends at the last `\n`. Input that has no complete record fails.
//!
//! Each page is one blob. One RDF fold in the default graph carries the envelope
//! rows, with predicates under `urn:sparrow:vocab:`. `--envelope` selects them;
//! every envelope writes one `digest` row per page naming the digest `add_blob`
//! returned, and `rows` reports the rows written. R is the record count and P the
//! page count.
//!
//! - `record` (default): five rows per record (`receivedAt`, `source`, `page`,
//!   `offset`, `length`) and the digest row per page: `5R + P` rows. A record is
//!   found by its stored offset and length in the page it names.
//! - `lean`: two rows per record (`receivedAt`, `page`) and, per page, the digest
//!   row and a `source` row: `2R + 2P` rows. No offset or length is stored. The
//!   records naming a page, in ascending record ordinal, are the newline-delimited
//!   records of that page in order.
//! - `page`: no record subjects. Five rows per page: `digest`, `source`,
//!   `receivedAt` (of the page's first record), `first` (the ordinal of the page's
//!   first record, unsigned) and `records` (the number of records in the page,
//!   unsigned): `5P` rows. A record is identified by its page and its index in the
//!   page; its ordinal is `first` plus the index.
//!
//! `lean` and `page` rely on newline framing inside a page: every record is stored
//! with its `\n` and the record text holds no other newline, so splitting a page
//! blob after each `\n` yields its records. A page holding one record longer than
//! the page size is still one page and its record still ends with `\n`.
//!
//! All segments are `Vec<u8>`; nothing touches the disk after the input is read.
//! Phases, each timed around only the measured call:
//!
//! 0. `read_and_cut_input_seconds` covers reading the input file and cutting the
//!    consumed prefix into records and pages. It is outside every phase.
//! 1. `plain`: everything a writer does for one segment once the pages exist:
//!    interning the vocabulary and the source, one `add_blob` per page, building
//!    every envelope row from the digest `add_blob` returns, `add_rdf` and
//!    `add_commit` on a `SegmentWriter` over an empty `Vec`. The sink grows inside
//!    the window.
//! 2. `read`: whole read of the plain segment.
//! 3. `compact`: compaction of that graph to canonical form. A stopped
//!    compaction is a failure: the program prints the phases measured so far
//!    with a `failure` member and exits nonzero.
//! 4. `canonical_read`: whole read of the canonical segment.
//! 5. `point`: `read_range` of one page by unit digest (first, middle and last
//!    eligible page, five repetitions each) over an in-memory slice.
//!    `point_median_seconds` is the median of the fifteen reads and
//!    `point_read_bytes` is the number of bytes the reader was asked for by one
//!    read of the middle probe.
//!
//! The round trip is not timed. After each whole read, every input record is
//! resolved through the rows its envelope stores and its bytes are compared with
//! the input. Every stored value is compared with a value derived from the input;
//! page digests are compared with the digests `add_blob` returned. Every page
//! resolves through its `digest` row to the read blob, which must equal its input
//! page. Every input record is resolved exactly once, no other subject may exist
//! and the graph must hold exactly the rows the envelope writes. Any mismatch
//! fails the program; messages carry counts and ordinals, never record contents.
//!
//! - `record`: the record subject's receipt time, source, page, offset and length
//!   rows equal the input's, and the bytes at the stored offset and length in the
//!   page blob equal the record.
//! - `lean`: record subjects are grouped by the page they name and ordered by
//!   ordinal. Each page's blob is split after each `\n`; the count must equal the
//!   group size, and each record's bytes and receipt time must equal the input.
//!   Every page has its `source` row.
//! - `page`: every page subject's `source`, `receivedAt`, `first` and `records`
//!   rows equal the input's. The blob must hold exactly `records` records, record
//!   `first + index` must equal the input, and the pages must cover every record
//!   ordinal exactly once.
//!
//! `plain_stored` and `canonical_stored` give the stored length of each frame type
//! in the segment, envelope included, found with the public forward walk of
//! `purrdf::gts::v2` after all phases. Together with `header_bytes` the parts sum
//! to `segment_bytes`: the walk fails on an item it cannot classify, a frame of
//! unknown type or bytes left after the last item.
//!
//! Peak memory is the process high-water mark (`VmHWM`) after writing `5` to
//! `/proc/self/clear_refs` at the start of each phase, so it includes everything
//! the process still holds: the consumed input, the page layout and the segments
//! and graphs of earlier phases. The writer's fold is released before the `read`
//! phase begins. `start_rss_kb` is the resident size when the
//! phase began, so `peak_rss_kb - start_rss_kb` is the growth during the phase.
//! When the reset fails, `peak_rss_kb` is `null` and `peak_reset_error` says why.
//! `mb_per_second` is consumed input bytes over the phase time,
//! `records_per_second` is consumed records over the phase time and `bytes` is the
//! stored segment size read or written.

use purrdf::gts::v2::{
    CompactionOutcome, Header, Item, ItemKind, Line, LiteralValue, PayloadBudget, RangeAnswer,
    RangeContent, RangeQuery, RangeReadError, RangeTarget, RdfFold, RdfGraph, ReadCapacity,
    ReadGraph, SegmentVerifier, SegmentWriter, Term, TermId, TypedValue, compact, read, read_range,
};
use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};
use purrdf_lex::json::{Object, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    fmt,
    io::{self, Write},
    num::ParseIntError,
    ops::Range,
    path::PathBuf,
    time::Instant,
};

type BoxError = Box<dyn std::error::Error>;

/// A unit digest, the identity `add_blob` returns and `RangeTarget::Unit` takes.
type Digest = [u8; 32];

const USAGE: &str = "usage: segment_bench --input PATH [--records N] [--page-bytes 16384] [--source LABEL] \
     [--envelope record|lean|page]";
const VOCAB: &str = "urn:sparrow:vocab:";
const RECORD_PREFIX: &str = "urn:sparrow:record:";
const PAGE_PREFIX: &str = "urn:sparrow:page:";
const SOURCE_PREFIX: &str = "urn:sparrow:source:";
const RECORD_DIGITS: usize = 20;
const PAGE_DIGITS: usize = 10;
const BASE_SECONDS: i64 = 1_700_000_000;
const POINT_REPEATS: usize = 5;
/// The longest blob the canonical form stores as one unit.
const UNIT_BYTES: usize = 16_384;

/// A numeric flag value that is not a non-negative integer.
#[derive(Debug)]
struct BadNumber {
    flag: String,
    source: ParseIntError,
}

impl fmt::Display for BadNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} needs a non-negative integer", self.flag)
    }
}

impl std::error::Error for BadNumber {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn number(flag: &str, text: &str) -> Result<usize, BadNumber> {
    text.parse().map_err(|source| BadNumber {
        flag: flag.to_owned(),
        source,
    })
}

/// The parsed command line.
struct Args {
    input: PathBuf,
    records: Option<usize>,
    page_bytes: usize,
    source: String,
    envelope: Envelope,
}

impl Args {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, BoxError> {
        let mut input = None;
        let mut records = None;
        let mut page_bytes = UNIT_BYTES;
        let mut source = String::from("bench");
        let mut envelope = Envelope::Record;
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))
            };
            match flag.as_str() {
                "--input" => input = Some(PathBuf::from(value()?)),
                "--records" => records = Some(number(&flag, &value()?)?),
                "--page-bytes" => page_bytes = number(&flag, &value()?)?,
                "--source" => source = value()?,
                "--envelope" => envelope = Envelope::parse(&value()?)?,
                _ => return Err(format!("unknown argument {flag}\n{USAGE}").into()),
            }
        }
        let input = input.ok_or(USAGE)?;
        if page_bytes == 0 || records == Some(0) {
            return Err("--page-bytes and --records must be positive".into());
        }
        if page_bytes > UNIT_BYTES {
            return Err(format!(
                "--page-bytes {page_bytes} exceeds {UNIT_BYTES}: the canonical form stores a blob \
                 longer than {UNIT_BYTES} bytes as chunks, so a range read by the digest of the \
                 whole page finds no unit"
            )
            .into());
        }
        let label_ok = !source.is_empty()
            && source
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b));
        if !label_ok {
            return Err("--source may hold only ASCII letters, digits and . _ ~ -".into());
        }
        Ok(Self {
            input,
            records,
            page_bytes,
            source,
            envelope,
        })
    }
}

/// Where one record sits: its page, its offset in the page and its length
/// without the newline.
struct Record {
    page: usize,
    offset: usize,
    length: usize,
}

/// The consumed input prefix cut into records and pages.
struct Corpus {
    data: Vec<u8>,
    input_bytes: usize,
    unterminated_tail_bytes: usize,
    records: Vec<Record>,
    pages: Vec<Range<usize>>,
    /// The ordinals of the records of each page, ascending.
    page_records: Vec<Range<usize>>,
}

impl Corpus {
    fn page(&self, index: usize) -> Result<&[u8], BoxError> {
        let range = self.pages.get(index).ok_or("page index out of range")?;
        Ok(self
            .data
            .get(range.clone())
            .ok_or("page outside the prefix")?)
    }

    /// The bytes of a record, without its newline.
    fn record_bytes(&self, record: &Record) -> Result<&[u8], BoxError> {
        let page = self
            .pages
            .get(record.page)
            .ok_or("record names a missing page")?;
        let start = page.start + record.offset;
        Ok(self
            .data
            .get(start..start + record.length)
            .ok_or("record outside the prefix")?)
    }

    fn oversize_pages(&self) -> usize {
        self.pages
            .iter()
            .filter(|page| page.len() > UNIT_BYTES)
            .count()
    }

    /// Keep the first `limit` complete records of `data`, cut into pages of at
    /// most `page_bytes` bytes. The unconsumed rest is dropped.
    fn cut(mut data: Vec<u8>, limit: Option<usize>, page_bytes: usize) -> Result<Self, BoxError> {
        let input_bytes = data.len();
        let (mut records, mut pages) = (Vec::new(), Vec::new());
        let mut page_records = Vec::new();
        let (mut start, mut page_start, mut first_record, mut tail) = (0, 0, 0, 0);
        for line in data.split_inclusive(|b| *b == b'\n') {
            if limit == Some(records.len()) {
                break;
            }
            if line.last() != Some(&b'\n') {
                tail = line.len();
                break;
            }
            let end = start + line.len();
            if end - page_start > page_bytes && start > page_start {
                pages.push(page_start..start);
                page_records.push(first_record..records.len());
                page_start = start;
                first_record = records.len();
            }
            records.push(Record {
                page: pages.len(),
                offset: start - page_start,
                length: line.len() - 1,
            });
            start = end;
        }
        if start == 0 {
            return Err("the input holds no complete record".into());
        }
        pages.push(page_start..start);
        page_records.push(first_record..records.len());
        data.truncate(start);
        Ok(Self {
            data,
            input_bytes,
            unterminated_tail_bytes: tail,
            records,
            pages,
            page_records,
        })
    }

    /// Read the input file and cut it; the second value is the time taken.
    fn load(args: &Args) -> Result<(Self, f64), BoxError> {
        let started = Instant::now();
        let data = std::fs::read(&args.input)
            .map_err(|error| format!("reading {}: {error}", args.input.display()))?;
        let corpus = Self::cut(data, args.records, args.page_bytes)?;
        Ok((corpus, started.elapsed().as_secs_f64()))
    }
}

/// Which RDF rows the writer stores beside the record pages.
#[derive(Clone, Copy)]
enum Envelope {
    /// Five rows per record and a digest row per page.
    Record,
    /// Two rows per record, a digest row and a source row per page.
    Lean,
    /// Five rows per page and none per record.
    Page,
}

impl Envelope {
    const NAMES: &'static str = "record, lean, page";

    fn parse(text: &str) -> Result<Self, BoxError> {
        match text {
            "record" => Ok(Self::Record),
            "lean" => Ok(Self::Lean),
            "page" => Ok(Self::Page),
            _ => Err(format!("--envelope {text} is not one of {}", Self::NAMES).into()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::Lean => "lean",
            Self::Page => "page",
        }
    }

    /// The number of rows the envelope writes for `records` records in `pages` pages.
    fn row_count(self, records: usize, pages: usize) -> usize {
        match self {
            Self::Record => 5 * records + pages,
            Self::Lean => 2 * records + 2 * pages,
            Self::Page => 5 * pages,
        }
    }
}

/// The predicates of the envelope vocabulary, named under `VOCAB`.
#[derive(Clone, Copy)]
enum Predicate {
    ReceivedAt,
    Source,
    Page,
    Offset,
    Length,
    Digest,
    First,
    Records,
}

impl Predicate {
    const ALL: [Self; 8] = [
        Self::ReceivedAt,
        Self::Source,
        Self::Page,
        Self::Offset,
        Self::Length,
        Self::Digest,
        Self::First,
        Self::Records,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::ReceivedAt => "receivedAt",
            Self::Source => "source",
            Self::Page => "page",
            Self::Offset => "offset",
            Self::Length => "length",
            Self::Digest => "digest",
            Self::First => "first",
            Self::Records => "records",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|predicate| predicate.name() == name)
    }
}

fn intern_iri(fold: &mut RdfFold, text: &str) -> Result<TermId, BoxError> {
    Ok(fold.intern_term(Term::Iri(Cow::Borrowed(text)))?)
}

fn intern_unsigned(fold: &mut RdfFold, value: usize) -> Result<TermId, BoxError> {
    let value = TypedValue::Unsigned(u64::try_from(value)?);
    Ok(fold.intern_literal_value(value)?)
}

fn intern_time(fold: &mut RdfFold, ordinal: usize) -> Result<TermId, BoxError> {
    let (seconds, nanoseconds) = received_time(ordinal)?;
    Ok(fold.intern_literal_value(TypedValue::Time {
        seconds,
        nanoseconds,
    })?)
}

fn add_row(
    fold: &mut RdfFold,
    subject: TermId,
    predicate: TermId,
    object: TermId,
) -> Result<(), BoxError> {
    Ok(fold.add_line(Line::Quad([subject, predicate, object], None))?)
}

/// The predicates of the `record` envelope.
struct RecordVocabulary {
    received_at: TermId,
    source: TermId,
    page: TermId,
    offset: TermId,
    length: TermId,
    digest: TermId,
}

/// The predicates of the `lean` envelope.
struct LeanVocabulary {
    received_at: TermId,
    source: TermId,
    page: TermId,
    digest: TermId,
}

/// The predicates of the `page` envelope.
struct PageVocabulary {
    digest: TermId,
    source: TermId,
    received_at: TermId,
    first: TermId,
    records: TermId,
}

/// The predicate terms of the selected envelope.
enum Vocabulary {
    Record(RecordVocabulary),
    Lean(LeanVocabulary),
    Page(PageVocabulary),
}

impl Vocabulary {
    fn intern(fold: &mut RdfFold, envelope: Envelope) -> Result<Self, BoxError> {
        let mut term =
            |predicate: Predicate| intern_iri(fold, &format!("{VOCAB}{}", predicate.name()));
        Ok(match envelope {
            Envelope::Record => Self::Record(RecordVocabulary {
                received_at: term(Predicate::ReceivedAt)?,
                source: term(Predicate::Source)?,
                page: term(Predicate::Page)?,
                offset: term(Predicate::Offset)?,
                length: term(Predicate::Length)?,
                digest: term(Predicate::Digest)?,
            }),
            Envelope::Lean => Self::Lean(LeanVocabulary {
                received_at: term(Predicate::ReceivedAt)?,
                source: term(Predicate::Source)?,
                page: term(Predicate::Page)?,
                digest: term(Predicate::Digest)?,
            }),
            Envelope::Page => Self::Page(PageVocabulary {
                digest: term(Predicate::Digest)?,
                source: term(Predicate::Source)?,
                received_at: term(Predicate::ReceivedAt)?,
                first: term(Predicate::First)?,
                records: term(Predicate::Records)?,
            }),
        })
    }

    /// The predicate of the digest row every envelope writes per page.
    fn digest(&self) -> TermId {
        match self {
            Self::Record(vocab) => vocab.digest,
            Self::Lean(vocab) => vocab.digest,
            Self::Page(vocab) => vocab.digest,
        }
    }

    /// Add every row of the envelope except the per-page digest rows.
    fn add_rows(
        &self,
        fold: &mut RdfFold,
        corpus: &Corpus,
        pages: &[TermId],
        source: TermId,
    ) -> Result<(), BoxError> {
        match self {
            Self::Record(vocab) => add_record_rows(fold, vocab, corpus, pages, source),
            Self::Lean(vocab) => add_lean_rows(fold, vocab, corpus, pages, source),
            Self::Page(vocab) => add_page_rows(fold, vocab, corpus, pages, source),
        }
    }
}

/// The synthetic receipt time of a record: a fixed base plus one millisecond per
/// ordinal, as epoch seconds and nanoseconds.
fn received_time(ordinal: usize) -> Result<(i64, u32), BoxError> {
    let millis = u64::try_from(ordinal)?;
    Ok((
        BASE_SECONDS + i64::try_from(millis / 1000)?,
        u32::try_from(millis % 1000 * 1_000_000)?,
    ))
}

fn page_term(pages: &[TermId], index: usize) -> Result<TermId, BoxError> {
    Ok(*pages.get(index).ok_or("record names a missing page")?)
}

fn record_subject(fold: &mut RdfFold, ordinal: usize) -> Result<TermId, BoxError> {
    intern_iri(fold, &format!("{RECORD_PREFIX}{ordinal:020}"))
}

/// Five rows per record: receipt time, source, page, offset and length.
fn add_record_rows(
    fold: &mut RdfFold,
    vocab: &RecordVocabulary,
    corpus: &Corpus,
    pages: &[TermId],
    source: TermId,
) -> Result<(), BoxError> {
    for (ordinal, record) in corpus.records.iter().enumerate() {
        let subject = record_subject(fold, ordinal)?;
        let at = intern_time(fold, ordinal)?;
        let page = page_term(pages, record.page)?;
        let offset = intern_unsigned(fold, record.offset)?;
        let length = intern_unsigned(fold, record.length)?;
        for (predicate, object) in [
            (vocab.received_at, at),
            (vocab.source, source),
            (vocab.page, page),
            (vocab.offset, offset),
            (vocab.length, length),
        ] {
            add_row(fold, subject, predicate, object)?;
        }
    }
    Ok(())
}

/// Two rows per record (receipt time and page) and a source row per page.
fn add_lean_rows(
    fold: &mut RdfFold,
    vocab: &LeanVocabulary,
    corpus: &Corpus,
    pages: &[TermId],
    source: TermId,
) -> Result<(), BoxError> {
    for page in pages {
        add_row(fold, *page, vocab.source, source)?;
    }
    for (ordinal, record) in corpus.records.iter().enumerate() {
        let subject = record_subject(fold, ordinal)?;
        let at = intern_time(fold, ordinal)?;
        let page = page_term(pages, record.page)?;
        add_row(fold, subject, vocab.received_at, at)?;
        add_row(fold, subject, vocab.page, page)?;
    }
    Ok(())
}

/// Four rows per page: source, receipt time of its first record, the ordinal of
/// its first record and its record count.
fn add_page_rows(
    fold: &mut RdfFold,
    vocab: &PageVocabulary,
    corpus: &Corpus,
    pages: &[TermId],
    source: TermId,
) -> Result<(), BoxError> {
    for (page, records) in pages.iter().zip(&corpus.page_records) {
        let at = intern_time(fold, records.start)?;
        let first = intern_unsigned(fold, records.start)?;
        let count = intern_unsigned(fold, records.len())?;
        for (predicate, object) in [
            (vocab.source, source),
            (vocab.received_at, at),
            (vocab.first, first),
            (vocab.records, count),
        ] {
            add_row(fold, *page, predicate, object)?;
        }
    }
    Ok(())
}

/// The plain segment and what its writer produced besides the bytes.
struct Written {
    segment: Vec<u8>,
    digests: Vec<Digest>,
    fold: RdfFold,
}

/// Everything a writer does for one segment once the pages exist.
fn write_segment(corpus: &Corpus, label: &str, envelope: Envelope) -> Result<Written, BoxError> {
    let mut writer = SegmentWriter::new(Vec::new())?;
    let mut fold = RdfFold::default();
    let vocab = Vocabulary::intern(&mut fold, envelope)?;
    let source = intern_iri(&mut fold, &format!("{SOURCE_PREFIX}{label}"))?;
    let mut pages = Vec::with_capacity(corpus.pages.len());
    let mut digests = Vec::with_capacity(corpus.pages.len());
    for index in 0..corpus.pages.len() {
        let digest = writer.add_blob(corpus.page(index)?, Some("text/plain"))?;
        let page = intern_iri(&mut fold, &format!("{PAGE_PREFIX}{index:010}"))?;
        let octets = fold.intern_literal_value(TypedValue::Octets(&digest))?;
        add_row(&mut fold, page, vocab.digest(), octets)?;
        pages.push(page);
        digests.push(digest);
    }
    vocab.add_rows(&mut fold, corpus, &pages, source)?;
    writer.add_rdf(&fold)?;
    writer.add_commit()?;
    Ok(Written {
        segment: writer.into_inner(),
        digests,
        fold,
    })
}

/// Reads and resets the process peak resident size.
#[derive(Default)]
struct Meter {
    reset_error: Option<String>,
}

/// The state captured when a measurement window opens.
struct Window {
    start_kb: u64,
    reset_ok: bool,
}

/// Resident memory observed across one phase.
struct Rss {
    start_kb: u64,
    peak_kb: Option<u64>,
}

/// One timed phase and its memory.
struct Phase {
    seconds: f64,
    rss: Rss,
}

fn status_kb(field: &str) -> Result<u64, BoxError> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let value = status
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .ok_or_else(|| format!("{field} is missing from /proc/self/status"))?;
    let kb = value
        .trim()
        .strip_suffix("kB")
        .ok_or_else(|| format!("{field} is not reported in kB"))?;
    Ok(kb.trim().parse()?)
}

fn timed<T>(run: impl FnOnce() -> T) -> (T, f64) {
    let started = Instant::now();
    let value = run();
    (value, started.elapsed().as_secs_f64())
}

impl Meter {
    fn begin(&mut self) -> Result<Window, BoxError> {
        let reset = std::fs::OpenOptions::new()
            .write(true)
            .open("/proc/self/clear_refs")
            .and_then(|mut file| file.write_all(b"5"));
        if let Err(error) = &reset {
            let message = format!("writing 5 to /proc/self/clear_refs failed: {error}");
            self.reset_error.get_or_insert(message);
        }
        Ok(Window {
            start_kb: status_kb("VmRSS")?,
            reset_ok: reset.is_ok(),
        })
    }

    fn finish(&self, window: &Window) -> Result<Rss, BoxError> {
        let peak_kb = if window.reset_ok {
            Some(status_kb("VmHWM")?)
        } else {
            None
        };
        Ok(Rss {
            start_kb: window.start_kb,
            peak_kb,
        })
    }

    /// Time `run` alone, with the peak reset before it and read after it.
    fn measure<T>(&mut self, run: impl FnOnce() -> T) -> Result<(T, Phase), BoxError> {
        let window = self.begin()?;
        let (value, seconds) = timed(run);
        let rss = self.finish(&window)?;
        Ok((value, Phase { seconds, rss }))
    }
}

fn rss_json(object: Object, rss: &Rss) -> Object {
    object
        .with("start_rss_kb", rss.start_kb)
        .with("peak_rss_kb", rss.peak_kb)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a throughput figure does not need exact counts"
)]
fn per_second(count: usize, seconds: f64) -> f64 {
    count as f64 / seconds
}

fn phase_json(phase: &Phase, raw_bytes: usize, records: usize, stored_bytes: usize) -> Object {
    let object = Object::new()
        .with("bytes", stored_bytes)
        .with("seconds", phase.seconds)
        .with("mb_per_second", per_second(raw_bytes, phase.seconds) / 1e6)
        .with("records_per_second", per_second(records, phase.seconds));
    rss_json(object, &phase.rss)
}

/// Whole read of a segment; the generation 2 graph borrows `bytes`.
fn read_whole<'a>(meter: &mut Meter, bytes: &'a [u8]) -> Result<(RdfGraph<'a>, Phase), BoxError> {
    let (graph, phase) =
        meter.measure(|| read(bytes, ReadCapacity::default()).map_err(Box::new))?;
    match graph? {
        ReadGraph::Second(graph) => Ok((graph, phase)),
        _ => Err("the segment was not read as generation 2".into()),
    }
}

/// Compact a plain graph to canonical form; `Err(reason)` inside is a stop.
fn compact_graph(
    meter: &mut Meter,
    graph: &RdfGraph<'_>,
) -> Result<(Result<Vec<u8>, String>, Phase), BoxError> {
    let mut capacity = LabellingCapacity::new(u64::MAX, u64::MAX);
    let (compaction, phase) =
        meter.measure(|| compact(graph, None, Limit::ENGINE, &mut capacity, Vec::new()))?;
    let outcome = match compaction?.outcome {
        CompactionOutcome::Written(bytes) => Ok(bytes),
        CompactionOutcome::Stopped(stop) => Err(format!("{stop:?}")),
        _ => Err(String::from("unrecognized compaction outcome")),
    };
    Ok((outcome, phase))
}

/// One row of a read graph with its predicate resolved against the vocabulary.
struct Row<'g> {
    subject: TermId,
    predicate: Predicate,
    object: TermId,
    value: Option<&'g LiteralValue>,
}

/// The values read for one record subject of the `record` envelope.
#[derive(Default)]
struct RecordRows {
    received_at: Option<(i64, u32)>,
    source: Option<TermId>,
    page: Option<TermId>,
    offset: Option<u64>,
    length: Option<u64>,
}

/// The values read for one page subject of the `page` envelope.
#[derive(Default)]
struct PageRows {
    source: Option<TermId>,
    received_at: Option<(i64, u32)>,
    first: Option<u64>,
    records: Option<u64>,
}

fn set<T>(slot: &mut Option<T>, value: T, what: &str) -> Result<(), BoxError> {
    match slot.replace(value) {
        None => Ok(()),
        Some(_) => Err(format!("a subject holds two {what} rows").into()),
    }
}

/// The slot of `index`, which the caller has already bounded.
fn slot<T>(slots: &mut [T], index: usize) -> Result<&mut T, BoxError> {
    slots
        .get_mut(index)
        .ok_or_else(|| format!("index {index} is outside the written range").into())
}

/// The number in `text` after `prefix` when it is exactly `digits` ASCII digits.
fn ordinal(text: &str, prefix: &str, digits: usize) -> Option<usize> {
    let number = text.strip_prefix(prefix)?;
    if number.len() == digits && number.bytes().all(|b| b.is_ascii_digit()) {
        number.parse().ok()
    } else {
        None
    }
}

fn iri_text<'g>(graph: &'g RdfGraph<'_>, id: TermId) -> Option<&'g str> {
    match graph.rdf.term(id)? {
        Term::Iri(text) => Some(text),
        _ => None,
    }
}

/// The rows of a read graph; each must be a default graph quad under the vocabulary.
fn read_rows<'g>(graph: &'g RdfGraph<'_>, label: &str) -> Result<Vec<Row<'g>>, BoxError> {
    let values: HashMap<TermId, &LiteralValue> = graph
        .rdf
        .values()
        .iter()
        .map(|(id, value)| (*id, value))
        .collect();
    let mut rows = Vec::new();
    for line in graph.rdf.lines() {
        let Line::Quad([subject, predicate, object], None) = line else {
            return Err(format!("{label}: a row is not a default graph quad").into());
        };
        let predicate = iri_text(graph, predicate)
            .and_then(|text| text.strip_prefix(VOCAB))
            .and_then(Predicate::parse)
            .ok_or_else(|| format!("{label}: a row has a predicate outside the vocabulary"))?;
        rows.push(Row {
            subject,
            predicate,
            object,
            value: values.get(&object).copied(),
        });
    }
    Ok(rows)
}

/// The digest each page subject names.
fn digest_rows(rows: &[Row<'_>], label: &str) -> Result<HashMap<TermId, Digest>, BoxError> {
    let mut digests = HashMap::new();
    for row in rows {
        if !matches!(row.predicate, Predicate::Digest) {
            continue;
        }
        let Some(LiteralValue::Octets(octets)) = row.value else {
            return Err(format!("{label}: a digest row has an unexpected object").into());
        };
        let digest = Digest::try_from(octets.as_slice())
            .map_err(|_| format!("{label}: a digest row is not 32 bytes"))?;
        if digests.insert(row.subject, digest).is_some() {
            return Err(format!("{label}: a page subject holds two digest rows").into());
        }
    }
    Ok(digests)
}

/// The pages of a read graph: the page index each page subject names and the
/// blob read for each page index.
struct Pages<'g> {
    indexes: HashMap<TermId, usize>,
    blobs: Vec<&'g [u8]>,
}

/// What every envelope's check reads from: the input and the read pages.
struct Check<'g, 'a> {
    graph: &'g RdfGraph<'a>,
    corpus: &'g Corpus,
    source_iri: String,
    label: &'g str,
    pages: Pages<'g>,
}

impl Check<'_, '_> {
    fn fail(&self, message: &str) -> BoxError {
        format!("{}: {message}", self.label).into()
    }

    /// The index of the page a subject names, or an error naming the row kind.
    fn page_index(&self, subject: TermId, row: Predicate) -> Result<usize, BoxError> {
        self.pages.indexes.get(&subject).copied().ok_or_else(|| {
            self.fail(&format!(
                "a {} row names a subject that is not a page",
                row.name()
            ))
        })
    }

    /// The ordinal of the record a subject names; it must be a written record.
    fn record_ordinal(&self, subject: TermId) -> Result<usize, BoxError> {
        let ordinal = iri_text(self.graph, subject)
            .and_then(|text| ordinal(text, RECORD_PREFIX, RECORD_DIGITS))
            .ok_or_else(|| self.fail("a subject is neither a record nor a page"))?;
        if ordinal >= self.corpus.records.len() {
            return Err(self.fail(&format!("record {ordinal} was never written")));
        }
        Ok(ordinal)
    }

    fn is_source(&self, term: TermId) -> bool {
        iri_text(self.graph, term) == Some(self.source_iri.as_str())
    }

    fn expect_source(&self, term: Option<TermId>, what: &str) -> Result<(), BoxError> {
        let term = term.ok_or_else(|| self.fail(&format!("{what} has no source row")))?;
        if self.is_source(term) {
            Ok(())
        } else {
            Err(self.fail(&format!("{what} has another source")))
        }
    }

    fn expect_received(
        &self,
        stored: Option<(i64, u32)>,
        ordinal: usize,
        what: &str,
    ) -> Result<(), BoxError> {
        let stored = stored.ok_or_else(|| self.fail(&format!("{what} has no receivedAt row")))?;
        if stored == received_time(ordinal)? {
            Ok(())
        } else {
            Err(self.fail(&format!("{what} has another receipt time")))
        }
    }

    /// Require a line of a page blob to be the input record `ordinal` and its newline.
    fn expect_line(&self, line: &[u8], ordinal: usize) -> Result<(), BoxError> {
        let record = self
            .corpus
            .records
            .get(ordinal)
            .ok_or_else(|| self.fail(&format!("record {ordinal} was never written")))?;
        if line.strip_suffix(b"\n") == Some(self.corpus.record_bytes(record)?) {
            Ok(())
        } else {
            Err(self.fail(&format!(
                "the bytes stored for record {ordinal} differ from the input"
            )))
        }
    }
}

/// The newline-terminated records of a page blob, in order.
fn page_lines(blob: &[u8]) -> Vec<&[u8]> {
    blob.split_inclusive(|b| *b == b'\n').collect()
}

/// Check that a read graph returns every page and, through the rows of its
/// envelope, every record.
fn verify_graph(
    graph: &RdfGraph<'_>,
    corpus: &Corpus,
    written: &[Digest],
    source: &str,
    envelope: Envelope,
    label: &str,
) -> Result<(), BoxError> {
    if graph.left_out != 0 || !graph.frame_failures.is_empty() || !graph.opaque_items.is_empty() {
        return Err(format!(
            "{label}: the read left out {} items and reported {} frame failures and {} opaque items",
            graph.left_out,
            graph.frame_failures.len(),
            graph.opaque_items.len()
        )
        .into());
    }
    let rows = read_rows(graph, label)?;
    let expected_rows = envelope.row_count(corpus.records.len(), corpus.pages.len());
    if rows.len() != expected_rows {
        return Err(format!("{label}: {} rows read, {expected_rows} written", rows.len()).into());
    }
    let digests = digest_rows(&rows, label)?;
    let blobs: HashMap<Digest, &[u8]> = graph
        .blobs
        .iter()
        .map(|blob| (blob.name.digest, &*blob.bytes))
        .collect();
    let pages = verify_pages(graph, corpus, written, &digests, &blobs, label)?;
    let check = Check {
        graph,
        corpus,
        source_iri: format!("{SOURCE_PREFIX}{source}"),
        label,
        pages,
    };
    match envelope {
        Envelope::Record => verify_record_envelope(&check, &rows),
        Envelope::Lean => verify_lean_envelope(&check, &rows),
        Envelope::Page => verify_page_envelope(&check, &rows),
    }
}

/// Check each page's digest row and blob against the written digest and the input.
fn verify_pages<'g>(
    graph: &RdfGraph<'_>,
    corpus: &Corpus,
    written: &[Digest],
    digests: &HashMap<TermId, Digest>,
    blobs: &HashMap<Digest, &'g [u8]>,
    label: &str,
) -> Result<Pages<'g>, BoxError> {
    let mut by_index: Vec<Option<&'g [u8]>> = vec![None; corpus.pages.len()];
    let mut indexes = HashMap::new();
    for (subject, digest) in digests {
        let index = iri_text(graph, *subject)
            .and_then(|text| ordinal(text, PAGE_PREFIX, PAGE_DIGITS))
            .ok_or_else(|| format!("{label}: a digest row names a subject that is not a page"))?;
        let entry = by_index.get_mut(index).ok_or_else(|| {
            format!("{label}: a digest row names page {index}, which is not a written page")
        })?;
        if entry.is_some() {
            return Err(format!("{label}: page {index} appears under two subjects").into());
        }
        if written.get(index) != Some(digest) {
            return Err(format!(
                "{label}: the digest row of page {index} differs from the written digest"
            )
            .into());
        }
        let bytes = *blobs
            .get(digest)
            .ok_or_else(|| format!("{label}: page {index} is not among the read blobs"))?;
        if bytes != corpus.page(index)? {
            return Err(format!("{label}: page {index} differs from the input bytes").into());
        }
        *entry = Some(bytes);
        indexes.insert(*subject, index);
    }
    let mut page_blobs = Vec::with_capacity(by_index.len());
    for (index, blob) in by_index.into_iter().enumerate() {
        page_blobs.push(
            blob.ok_or_else(|| format!("{label}: the digest row of page {index} is missing"))?,
        );
    }
    Ok(Pages {
        indexes,
        blobs: page_blobs,
    })
}

/// Resolve every record through its five rows: the stored offset and length
/// locate its bytes in the blob of the page it names.
fn verify_record_envelope(check: &Check<'_, '_>, rows: &[Row<'_>]) -> Result<(), BoxError> {
    let mut subjects = HashMap::<TermId, RecordRows>::new();
    for row in rows {
        if matches!(row.predicate, Predicate::Digest) {
            continue;
        }
        let record = subjects.entry(row.subject).or_default();
        let name = row.predicate.name();
        let found = match (row.predicate, row.value) {
            (Predicate::ReceivedAt, Some(LiteralValue::Time(seconds, nanoseconds))) => {
                set(&mut record.received_at, (*seconds, *nanoseconds), name)
            }
            (Predicate::Offset, Some(LiteralValue::Unsigned(offset))) => {
                set(&mut record.offset, *offset, name)
            }
            (Predicate::Length, Some(LiteralValue::Unsigned(length))) => {
                set(&mut record.length, *length, name)
            }
            (Predicate::Source, _) => set(&mut record.source, row.object, name),
            (Predicate::Page, _) => set(&mut record.page, row.object, name),
            _ => Err(format!("a {name} row has an unexpected object").into()),
        };
        found.map_err(|error: BoxError| check.fail(&error.to_string()))?;
    }
    let mut seen = vec![false; check.corpus.records.len()];
    for (subject, row) in &subjects {
        let ordinal = check.record_ordinal(*subject)?;
        let record = check
            .corpus
            .records
            .get(ordinal)
            .ok_or_else(|| check.fail(&format!("record {ordinal} was never written")))?;
        if std::mem::replace(slot(&mut seen, ordinal)?, true) {
            return Err(check.fail(&format!("record {ordinal} appears under two subjects")));
        }
        let what = format!("record {ordinal}");
        let missing = |kind: &str| check.fail(&format!("{what} has no {kind} row"));
        check.expect_received(row.received_at, ordinal, &what)?;
        check.expect_source(row.source, &what)?;
        let page = row.page.ok_or_else(|| missing("page"))?;
        let index = check
            .pages
            .indexes
            .get(&page)
            .copied()
            .ok_or_else(|| check.fail(&format!("{what} names a subject that is not a page")))?;
        if index != record.page {
            return Err(check.fail(&format!(
                "{what} names page {index}, written {}",
                record.page
            )));
        }
        let offset = row.offset.ok_or_else(|| missing("offset"))?;
        if offset != u64::try_from(record.offset)? {
            return Err(check.fail(&format!(
                "{what} has offset {offset}, written {}",
                record.offset
            )));
        }
        let length = row.length.ok_or_else(|| missing("length"))?;
        if length != u64::try_from(record.length)? {
            return Err(check.fail(&format!(
                "{what} has length {length}, written {}",
                record.length
            )));
        }
        let blob = check
            .pages
            .blobs
            .get(index)
            .ok_or_else(|| check.fail(&format!("the blob of {what}'s page was not read")))?;
        let start = usize::try_from(offset)?;
        let end = start.checked_add(usize::try_from(length)?);
        let stored = end.and_then(|end| blob.get(start..end));
        if stored != Some(check.corpus.record_bytes(record)?) {
            return Err(check.fail(&format!(
                "the bytes stored for {what} differ from the input"
            )));
        }
    }
    if let Some(ordinal) = seen.iter().position(|seen| !seen) {
        return Err(check.fail(&format!("record {ordinal} was not found")));
    }
    Ok(())
}

/// Resolve every record by position: the records naming a page, in ascending
/// ordinal, are the newline-terminated records of that page's blob in order.
fn verify_lean_envelope(check: &Check<'_, '_>, rows: &[Row<'_>]) -> Result<(), BoxError> {
    let records = check.corpus.records.len();
    let mut received: Vec<Option<(i64, u32)>> = vec![None; records];
    let mut named: Vec<Option<usize>> = vec![None; records];
    let mut sources: Vec<Option<TermId>> = vec![None; check.corpus.pages.len()];
    for row in rows {
        let name = row.predicate.name();
        let found = match (row.predicate, row.value) {
            (Predicate::Digest, _) => continue,
            (Predicate::ReceivedAt, Some(LiteralValue::Time(seconds, nanoseconds))) => {
                let ordinal = check.record_ordinal(row.subject)?;
                set(
                    slot(&mut received, ordinal)?,
                    (*seconds, *nanoseconds),
                    name,
                )
            }
            (Predicate::Page, _) => {
                let ordinal = check.record_ordinal(row.subject)?;
                let index = check.page_index(row.object, Predicate::Page)?;
                set(slot(&mut named, ordinal)?, index, name)
            }
            (Predicate::Source, _) => {
                let index = check.page_index(row.subject, Predicate::Source)?;
                set(slot(&mut sources, index)?, row.object, name)
            }
            _ => Err(format!("a {name} row has an unexpected object").into()),
        };
        found.map_err(|error: BoxError| check.fail(&error.to_string()))?;
    }
    let mut groups: Vec<Vec<usize>> = vec![Vec::new(); check.corpus.pages.len()];
    for (ordinal, (received, page)) in received.iter().zip(&named).enumerate() {
        let what = format!("record {ordinal}");
        check.expect_received(*received, ordinal, &what)?;
        let index = page.ok_or_else(|| check.fail(&format!("{what} has no page row")))?;
        slot(&mut groups, index)?.push(ordinal);
    }
    for (index, (group, source)) in groups.iter().zip(&sources).enumerate() {
        check.expect_source(*source, &format!("page {index}"))?;
        let blob = check
            .pages
            .blobs
            .get(index)
            .ok_or_else(|| check.fail(&format!("the blob of page {index} was not read")))?;
        let lines = page_lines(blob);
        if lines.len() != group.len() {
            return Err(check.fail(&format!(
                "page {index} holds {} records, {} name it",
                lines.len(),
                group.len()
            )));
        }
        for (line, ordinal) in lines.into_iter().zip(group) {
            check.expect_line(line, *ordinal)?;
        }
    }
    Ok(())
}

/// Resolve every record as its page's `first` ordinal plus its index in the
/// page's blob, and require the pages to cover every ordinal exactly once.
fn verify_page_envelope(check: &Check<'_, '_>, rows: &[Row<'_>]) -> Result<(), BoxError> {
    let mut stored: Vec<PageRows> = std::iter::repeat_with(PageRows::default)
        .take(check.corpus.pages.len())
        .collect();
    for row in rows {
        let name = row.predicate.name();
        if matches!(row.predicate, Predicate::Digest) {
            continue;
        }
        let index = check.page_index(row.subject, row.predicate)?;
        let page = slot(&mut stored, index)?;
        let found = match (row.predicate, row.value) {
            (Predicate::ReceivedAt, Some(LiteralValue::Time(seconds, nanoseconds))) => {
                set(&mut page.received_at, (*seconds, *nanoseconds), name)
            }
            (Predicate::First, Some(LiteralValue::Unsigned(first))) => {
                set(&mut page.first, *first, name)
            }
            (Predicate::Records, Some(LiteralValue::Unsigned(count))) => {
                set(&mut page.records, *count, name)
            }
            (Predicate::Source, _) => set(&mut page.source, row.object, name),
            _ => Err(format!("a {name} row has an unexpected object").into()),
        };
        found.map_err(|error: BoxError| check.fail(&error.to_string()))?;
    }
    let mut covered = vec![false; check.corpus.records.len()];
    for (index, (page, expected)) in stored.iter().zip(&check.corpus.page_records).enumerate() {
        let what = format!("page {index}");
        check.expect_source(page.source, &what)?;
        check.expect_received(page.received_at, expected.start, &what)?;
        let first = page
            .first
            .ok_or_else(|| check.fail(&format!("{what} has no first row")))?;
        if first != u64::try_from(expected.start)? {
            return Err(check.fail(&format!(
                "{what} has first {first}, written {}",
                expected.start
            )));
        }
        let count = page
            .records
            .ok_or_else(|| check.fail(&format!("{what} has no records row")))?;
        if count != u64::try_from(expected.len())? {
            return Err(check.fail(&format!(
                "{what} has records {count}, written {}",
                expected.len()
            )));
        }
        let blob = check
            .pages
            .blobs
            .get(index)
            .ok_or_else(|| check.fail(&format!("the blob of {what} was not read")))?;
        let lines = page_lines(blob);
        if u64::try_from(lines.len())? != count {
            return Err(check.fail(&format!(
                "{what} holds {} records, its records row holds {count}",
                lines.len()
            )));
        }
        let first = usize::try_from(first)?;
        for (position, line) in lines.into_iter().enumerate() {
            let ordinal = first
                .checked_add(position)
                .ok_or_else(|| check.fail(&format!("{what} has an ordinal past the range")))?;
            check.expect_line(line, ordinal)?;
            if std::mem::replace(slot(&mut covered, ordinal)?, true) {
                return Err(check.fail(&format!("record {ordinal} is covered twice")));
            }
        }
    }
    if let Some(ordinal) = covered.iter().position(|covered| !covered) {
        return Err(check.fail(&format!("record {ordinal} is covered by no page")));
    }
    Ok(())
}

/// One `read_range` by unit digest over an in-memory slice. `asked` receives the
/// total length of the buffers the reader was asked to fill.
fn read_unit<'a>(
    canonical: &[u8],
    digest: &'a [u8],
    asked: &mut u64,
) -> Result<RangeAnswer<'a>, RangeReadError> {
    let length = canonical.len() as u64;
    let query = RangeQuery {
        segment_end: length,
        target: RangeTarget::Unit(digest),
        suppression: false,
    };
    read_range(length, query, ReadCapacity::default(), |offset, buffer| {
        *asked += buffer.len() as u64;
        let start = usize::try_from(offset).map_err(io::Error::other)?;
        let source = start
            .checked_add(buffer.len())
            .and_then(|end| canonical.get(start..end))
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        buffer.copy_from_slice(source);
        Ok(())
    })
}

/// Require the answer to hold the page's bytes, and nothing else.
fn check_unit(answer: RangeAnswer<'_>, page: &[u8], index: usize) -> Result<(), BoxError> {
    if let Some(error) = answer.read_error {
        return Err(format!("point read of page {index}: the reader failed: {error}").into());
    }
    match answer.outcome {
        Ok(RangeContent::Units(units)) if units.is_empty() => {
            Err(format!("point read of page {index}: the unit was not found").into())
        }
        Ok(RangeContent::Units(units)) if units.iter().all(|unit| unit.bytes == page) => Ok(()),
        Ok(_) => Err(format!("point read of page {index} returned other bytes").into()),
        Err(reason) => Err(format!("point read of page {index} refused: {reason:?}").into()),
    }
}

/// The first, middle and last page of at most one unit; they are the pages the
/// canonical form stores as a single unit.
fn probe_pages(corpus: &Corpus) -> Result<[usize; 3], BoxError> {
    let eligible: Vec<usize> = corpus
        .pages
        .iter()
        .enumerate()
        .filter(|(_, page)| page.len() <= UNIT_BYTES)
        .map(|(index, _)| index)
        .collect();
    let (Some(first), Some(middle), Some(last)) = (
        eligible.first(),
        eligible.get(eligible.len() / 2),
        eligible.last(),
    ) else {
        return Err(format!(
            "no page holds at most {UNIT_BYTES} bytes, so no page is stored as one unit and no \
             point read can be measured"
        )
        .into());
    };
    Ok([*first, *middle, *last])
}

/// The measured point reads.
struct Point {
    median_seconds: f64,
    read_bytes: u64,
    samples: usize,
    rss: Rss,
}

fn median(samples: &mut [f64]) -> Option<f64> {
    samples.sort_by(f64::total_cmp);
    let upper = *samples.get(samples.len() / 2)?;
    let lower = *samples.get(samples.len().saturating_sub(1) / 2)?;
    Some((lower + upper) / 2.0)
}

fn point_reads(
    meter: &mut Meter,
    canonical: &[u8],
    corpus: &Corpus,
    digests: &[Digest],
) -> Result<Point, BoxError> {
    let probes = probe_pages(corpus)?;
    let window = meter.begin()?;
    let (mut samples, mut read_bytes) = (Vec::new(), 0);
    for (position, index) in probes.into_iter().enumerate() {
        let digest = digests.get(index).ok_or("page index out of range")?;
        for repeat in 0..POINT_REPEATS {
            let mut asked = 0;
            let (answer, seconds) = timed(|| read_unit(canonical, digest, &mut asked));
            check_unit(answer?, corpus.page(index)?, index)?;
            samples.push(seconds);
            if position == 1 && repeat == 0 {
                read_bytes = asked;
            }
        }
    }
    Ok(Point {
        median_seconds: median(&mut samples).ok_or("no point read was timed")?,
        read_bytes,
        samples: samples.len(),
        rss: meter.finish(&window)?,
    })
}

/// Stored frames and bytes of one frame type.
#[derive(Default)]
struct Stored {
    frames: usize,
    bytes: usize,
}

/// The stored length of each frame type of a segment, found with the public
/// forward walk. The walk covers the whole segment: an item it cannot classify,
/// a frame of unknown type or bytes left after the last item is an error.
fn stored_by_type(segment: &[u8]) -> Result<Object, BoxError> {
    let first = Item::first(segment)?.ok_or("the segment is empty")?;
    let header = Header::decode(first)?;
    let registry = header.registry_version();
    let opener = header
        .identifier()
        .ok_or("the header names an unavailable hash algorithm")?;
    let mut verifier = SegmentVerifier::new(opener, registry);
    let mut budget = PayloadBudget::new(ReadCapacity::default().payload);
    let header_bytes = first.bytes().len();
    let mut offset = header_bytes;
    let mut types = BTreeMap::<String, Stored>::new();
    while let Some(item) = Item::first(segment.get(offset..).ok_or("walk past the segment")?)? {
        let name = match item.classify(registry) {
            Ok(ItemKind::Frame) => {
                let envelope = item.frame()?.ok_or("a classified frame has no envelope")?;
                let checked = verifier.check(&envelope, None, &mut budget)?;
                let kind = checked
                    .frame
                    .kind
                    .ok_or_else(|| format!("the frame at offset {offset} has no known type"))?;
                format!("{kind:?}")
            }
            Ok(kind) => format!("{kind:?}"),
            Err(error) => {
                return Err(
                    format!("the item at offset {offset} is not classified: {error:?}").into(),
                );
            }
        };
        let stored = types.entry(name).or_default();
        stored.frames += 1;
        stored.bytes += item.bytes().len();
        offset += item.bytes().len();
    }
    if offset != segment.len() {
        return Err(format!(
            "the walk ended at offset {offset} of a {} byte segment",
            segment.len()
        )
        .into());
    }
    let mut frame_types = Object::new();
    for (name, stored) in &types {
        let entry = Object::new()
            .with("frames", stored.frames)
            .with("bytes", stored.bytes);
        frame_types = frame_types.with(name.as_str(), entry);
    }
    Ok(Object::new()
        .with("segment_bytes", segment.len())
        .with("header_bytes", header_bytes)
        .with("frame_types", frame_types))
}

/// The members shared by every outcome.
fn describe(args: &Args, corpus: &Corpus, load_seconds: f64) -> Result<Object, BoxError> {
    let input = args
        .input
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("the input path has no UTF-8 file name")?;
    Ok(Object::new()
        .with("input", input)
        .with("source", args.source.as_str())
        .with("records", corpus.records.len())
        .with("input_bytes", corpus.input_bytes)
        .with("raw_bytes", corpus.data.len())
        .with("unterminated_tail_bytes", corpus.unterminated_tail_bytes)
        .with("pages", corpus.pages.len())
        .with("oversize_pages", corpus.oversize_pages())
        .with("page_bytes", args.page_bytes)
        .with("envelope", args.envelope.name())
        .with("read_and_cut_input_seconds", load_seconds))
}

/// The outcome of a run: the measurements and, if a phase failed, why.
struct Report {
    object: Object,
    failure: Option<String>,
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a per-record figure does not need exact byte counts"
)]
fn per_record(bytes: usize, records: usize) -> f64 {
    bytes as f64 / records as f64
}

fn run(args: &Args) -> Result<Report, BoxError> {
    let mut meter = Meter::default();
    let (corpus, load_seconds) = Corpus::load(args)?;
    let raw = corpus.data.len();
    let records = corpus.records.len();
    let mut object = describe(args, &corpus, load_seconds)?;

    let (written, phase) = meter.measure(|| write_segment(&corpus, &args.source, args.envelope))?;
    let Written {
        segment,
        digests,
        fold,
    } = written?;
    let rows = fold.lines().count();
    if rows != args.envelope.row_count(records, corpus.pages.len()) {
        return Err("the fold merged rows that were meant to be distinct".into());
    }
    // The fold belongs to the writer; later phases run without it.
    drop(fold);
    let plain = segment.as_slice();
    object.insert("rows", rows);
    object.insert("plain", phase_json(&phase, raw, records, plain.len()));
    object.insert("plain_bytes_per_record", per_record(plain.len(), records));
    let (graph, phase) = read_whole(&mut meter, plain)?;
    object.insert("read", phase_json(&phase, raw, records, plain.len()));
    verify_graph(
        &graph,
        &corpus,
        &digests,
        &args.source,
        args.envelope,
        "plain segment",
    )?;

    let (outcome, phase) = compact_graph(&mut meter, &graph)?;
    drop(graph);
    let canonical = match outcome {
        Ok(bytes) => bytes,
        Err(reason) => {
            object.insert("plain_stored", stored_by_type(plain)?);
            return Ok(finish(&meter, object, Some(reason)));
        }
    };
    object.insert("compact", phase_json(&phase, raw, records, canonical.len()));
    object.insert(
        "canonical_bytes_per_record",
        per_record(canonical.len(), records),
    );
    let (graph, phase) = read_whole(&mut meter, &canonical)?;
    object.insert(
        "canonical_read",
        phase_json(&phase, raw, records, canonical.len()),
    );
    verify_graph(
        &graph,
        &corpus,
        &digests,
        &args.source,
        args.envelope,
        "canonical segment",
    )?;
    drop(graph);

    let point = point_reads(&mut meter, &canonical, &corpus, &digests)?;
    let detail = Object::new().with("samples", point.samples);
    object.insert("point", rss_json(detail, &point.rss));
    object.insert("point_median_seconds", point.median_seconds);
    object.insert("point_read_bytes", point.read_bytes);
    object.insert("plain_stored", stored_by_type(plain)?);
    object.insert("canonical_stored", stored_by_type(&canonical)?);
    object.insert("round_trip", true);
    Ok(finish(&meter, object, None))
}

/// Attach the peak-reset diagnosis and, for a stopped phase, the failure.
fn finish(meter: &Meter, mut object: Object, stopped: Option<String>) -> Report {
    if let Some(error) = &meter.reset_error {
        object.insert("peak_reset_error", error.as_str());
    }
    let failure = stopped.map(|reason| format!("compaction stopped: {reason}"));
    if let Some(message) = &failure {
        object.insert("round_trip", false);
        object.insert(
            "failure",
            Object::new()
                .with("phase", "compact")
                .with("reason", message.as_str()),
        );
    }
    Report { object, failure }
}

fn main() -> Result<(), BoxError> {
    let args = Args::parse(std::env::args().skip(1))?;
    let report = run(&args)?;
    println!(
        "{}",
        purrdf_lex::json::write_compact(&Value::from(report.object))
    );
    report.failure.map_or(Ok(()), |message| Err(message.into()))
}
