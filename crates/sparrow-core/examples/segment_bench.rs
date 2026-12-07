// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Measures `PurRDF`'s GTS generation 2 segment format on a real log sample.
//!
//! ```text
//! cargo build --locked --release -p sparrow-core --example segment_bench
//! target/release/examples/segment_bench --input PATH \
//!     [--records N] [--page-bytes 16384] [--source LABEL] \
//!     [--envelope record|lean|page]
//! target/release/examples/segment_bench --input PATH --live \
//!     --flush-records N --out DIR [--sync-millis M] [--keep] \
//!     [--records N] [--page-bytes 16384] [--source LABEL]
//! ```
//!
//! The default is the batch mode, which writes one segment in memory. `--live`
//! selects the live mode, described after the batch mode's phases. Every output
//! has a `mode` member, `"batch"` or `"live"`.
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
//! In the batch mode all segments are `Vec<u8>`; nothing touches the disk after
//! the input is read. Phases, each timed around only the measured call:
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
//! # Live mode
//!
//! `--live` measures what the released stream-profile writer, `SegmentWriter::new_live`,
//! costs when a log intake writer uses it: records arrive in flushes of
//! `--flush-records` records, each flush is made durable in the file, and a
//! reader can recover a file cut at any byte. It uses the `page` envelope only;
//! `--envelope record` and `--envelope lean` are refused, so that the figures
//! compare across flush sizes. `--out DIR` names an existing directory that
//! receives the segment file, which `--keep` leaves in place after a passing run;
//! a failed check always leaves it and names its path. `--sync-millis M`
//! (default 2000) is the time after which a flush is followed by a sync. The
//! options `--flush-records`, `--out`, `--sync-millis` and `--keep` are refused
//! without `--live`. `--records`, `--page-bytes`, `--source` and `--input` keep
//! their meaning. The input is cut into batches of `--flush-records` records
//! and, inside each batch, into pages as above, so a page never spans two
//! batches; the page ordinals and the record ordinals are numbered across the
//! whole segment. The cut is made once, before the write window, and counts in
//! `read_and_cut_input_seconds`.
//!
//! 1. `live` is one timed and metered window: create the file (it must not
//!    exist) and open the writer over it; then for each batch, `add_blob` for
//!    each page, one new `RdfFold` holding only that batch's rows (the page
//!    digest, source, receipt time of the page's first record, first ordinal and
//!    record count of each page), `add_rdf`, `add_commit` and a flush of the
//!    sink; after the flush, `sync_data` when `--sync-millis` has passed since
//!    the last sync ended (the first interval starts when the writer opens);
//!    after the last batch one more `sync_data`. The sink is a `BufWriter` of
//!    64 KiB over the file. The writer owns a shared reference to it, so the
//!    batch loop flushes the buffer at the end of every batch: the file holds
//!    every byte of a batch before the next batch begins, and its length after
//!    each flush is kept in memory. Every `add_rdf` call writes the whole
//!    dictionary of its fold, with term identifiers based after the previous
//!    call's, so each flush repeats the predicate and source terms.
//!    `sync` reports `syncs`, `seconds` (the time in `sync_data`) and
//!    `max_seconds`; `flushes` and `rows` count the flushes and the rows written.
//!    The sync figures depend on the filesystem under `--out`.
//! 2. `read` is the whole read of the file, with the same strict check as the
//!    `page` envelope above: every stored value equals a value derived from the
//!    input, every record is resolved exactly once and no other subject exists.
//!    The graph presents one dictionary, so identifiers written by different
//!    folds resolve alike. The read must end at a valid commit with no frame
//!    after it, no failed profile check and no invalid commit.
//! 3. `crash` cuts a copy of the file in memory at five offsets and reads each.
//!    F is the file length after the second-to-last flush and L the full
//!    length. The cuts are `last_flush_start` (F), `last_flush_start_plus_1`
//!    (F+1), `last_flush_middle` (the midpoint of F and L), `file_end_minus_1`
//!    (L-1) and `earlier_flush_middle` (the middle of the byte range of flush
//!    `(flushes - 1) / 2`, which is never the last flush). One flush leaves
//!    nothing to cut and fails with a request for a smaller `--flush-records`.
//!    The reader's contract for a cut file is the checked prefix: it returns
//!    every complete frame and reports the bytes after the last complete item
//!    as `framing_tail` (`TornTail`, counted once in `left_out`). A commit
//!    marks the committed prefix, which `segment_durability` reports as
//!    `committed_frames` and `uncommitted_tail`; the end of the file is
//!    `AtValidCommit`, `AfterCommit` or `Torn`. The graph, however, holds
//!    the rows and terms of every complete frame, committed or not: a frame
//!    after the last valid commit is in the graph. So a batch is recovered
//!    when its row frame is complete, whether or not its own commit is, and
//!    the check compares the read with exactly that set. A cut after a batch's
//!    row frame and before its commit recovers the batch; a cut inside its row
//!    frame or before it recovers none of it. The expected set, trailing
//!    bytes, end of file and commit counts are derived from a forward walk of
//!    the whole file (the same walk as the census), and the records of the
//!    recovered batches are compared with the input as strictly as the whole
//!    read, with the rows of no later batch present. A cut that makes the
//!    reader return an error instead of a prefix fails the run. Each cut
//!    reports `offset`, `batches_recovered`, `batches_committed` (the batches
//!    whose last commit is complete), `records_recovered`, `trailing_bytes`,
//!    `end`, `committed_frames`, `uncommitted_frames` and `blobs_without_rows`
//!    (complete blobs that no recovered row names). A flush that holds more
//!    than one row frame (over 4,096 rows) is refused by the crash check.
//! 4. `compact`, `canonical_read`, `point`, `point_median_seconds` and
//!    `point_read_bytes` are the phases above, applied to the graph of the
//!    whole live file, with the same round-trip check of the canonical segment.
//! 5. `live_stored` and `canonical_stored` are the census of stored bytes by
//!    frame type, and `live_bytes_per_record` and `canonical_bytes_per_record`
//!    the sizes per record. `per_flush` gives the cost of a flush in the live
//!    file: `terms_bytes` and `rows_bytes` (the `Terms` and `Quads` frames) in
//!    total and per flush, `parity_bytes`, `commit_bytes` in total and per
//!    flush, and `blob_bytes`.
//!
//! The memory figures of the live mode include the file's bytes, the walk of
//! its items and the graphs of earlier phases held by the process.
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
    CompactionOutcome, FileEnd, FrameType, FramingDamage, Header, Item, ItemKind, Line,
    LiteralValue, PayloadBudget, RangeAnswer, RangeContent, RangeQuery, RangeReadError,
    RangeTarget, RdfFold, RdfGraph, ReadCapacity, ReadGraph, SegmentVerifier, SegmentWriter, Term,
    TermId, TypedValue, compact, read, read_range,
};
use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};
use purrdf_lex::json::{Object, Value};
use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    fmt,
    fs::File,
    io::{self, BufWriter, Write},
    num::ParseIntError,
    ops::Range,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

type BoxError = Box<dyn std::error::Error>;

/// A unit digest, the identity `add_blob` returns and `RangeTarget::Unit` takes.
type Digest = [u8; 32];

const USAGE: &str = "usage: segment_bench --input PATH [--records N] [--page-bytes 16384] [--source LABEL] \
     [--envelope record|lean|page | --live --flush-records N --out DIR [--sync-millis M] [--keep]]";
const DEFAULT_SYNC_MILLIS: usize = 2000;
/// The capacity of the buffer between the live writer and its file.
const SINK_BUFFER: usize = 64 * 1024;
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

/// The settings only the live mode has.
struct Live {
    /// Records per flush.
    flush_records: usize,
    /// The existing directory that receives the segment file.
    out: PathBuf,
    /// The time after which a flush is followed by a sync.
    sync_after: Duration,
    /// Keep the segment file after a passing run.
    keep: bool,
}

/// How the segment is written and checked.
enum Mode {
    /// One segment in memory with the selected envelope.
    Batch(Envelope),
    /// A file written in flushes by a live writer, with the page envelope.
    Live(Live),
}

/// The mode flags as read from the command line, before they are checked
/// against each other.
#[derive(Default)]
struct ModeFlags {
    live: bool,
    envelope: Option<Envelope>,
    flush_records: Option<usize>,
    out: Option<PathBuf>,
    sync_millis: Option<usize>,
    keep: bool,
}

impl ModeFlags {
    fn into_mode(self) -> Result<Mode, BoxError> {
        if !self.live {
            let live_only = [
                ("--flush-records", self.flush_records.is_some()),
                ("--out", self.out.is_some()),
                ("--sync-millis", self.sync_millis.is_some()),
                ("--keep", self.keep),
            ];
            if let Some((flag, _)) = live_only.into_iter().find(|(_, given)| *given) {
                return Err(format!("{flag} needs --live\n{USAGE}").into());
            }
            return Ok(Mode::Batch(self.envelope.unwrap_or(Envelope::Record)));
        }
        if let Some(envelope) = self.envelope.filter(|e| !matches!(e, Envelope::Page)) {
            return Err(format!(
                "--envelope {} is refused with --live: the live mode writes the page envelope \
                 only, so that its figures compare across flush sizes; the batch mode measures \
                 the record and lean envelopes",
                envelope.name()
            )
            .into());
        }
        let flush_records = self
            .flush_records
            .ok_or_else(|| format!("--live needs --flush-records\n{USAGE}"))?;
        if flush_records == 0 {
            return Err("--flush-records must be positive".into());
        }
        let out = self
            .out
            .ok_or_else(|| format!("--live needs --out\n{USAGE}"))?;
        if !out.is_dir() {
            return Err(format!("--out {} is not an existing directory", out.display()).into());
        }
        let sync_millis = self.sync_millis.unwrap_or(DEFAULT_SYNC_MILLIS);
        Ok(Mode::Live(Live {
            flush_records,
            out,
            sync_after: Duration::from_millis(u64::try_from(sync_millis)?),
            keep: self.keep,
        }))
    }
}

impl Mode {
    fn name(&self) -> &'static str {
        match self {
            Self::Batch(_) => "batch",
            Self::Live(_) => "live",
        }
    }

    /// The name of the write window and of the members that describe its segment.
    fn window(&self) -> &'static str {
        match self {
            Self::Batch(_) => "plain",
            Self::Live(_) => "live",
        }
    }

    fn envelope(&self) -> Envelope {
        match self {
            Self::Batch(envelope) => *envelope,
            Self::Live(_) => Envelope::Page,
        }
    }

    /// The records per batch the input is cut into; the batch mode has one batch.
    fn flush_records(&self) -> Option<usize> {
        match self {
            Self::Batch(_) => None,
            Self::Live(live) => Some(live.flush_records),
        }
    }
}

/// The parsed command line.
struct Args {
    input: PathBuf,
    records: Option<usize>,
    page_bytes: usize,
    source: String,
    mode: Mode,
}

impl Args {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, BoxError> {
        let mut input = None;
        let mut records = None;
        let mut page_bytes = UNIT_BYTES;
        let mut source = String::from("bench");
        let mut flags = ModeFlags::default();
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
                "--envelope" => flags.envelope = Some(Envelope::parse(&value()?)?),
                "--live" => flags.live = true,
                "--flush-records" => flags.flush_records = Some(number(&flag, &value()?)?),
                "--out" => flags.out = Some(PathBuf::from(value()?)),
                "--sync-millis" => flags.sync_millis = Some(number(&flag, &value()?)?),
                "--keep" => flags.keep = true,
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
            mode: flags.into_mode()?,
        })
    }
}

/// Where one record sits: its page, its offset in the page and its length
/// without the newline.
#[derive(Clone)]
struct Record {
    page: usize,
    offset: usize,
    length: usize,
}

/// The records and pages one flush appends. A page never spans two batches.
#[derive(Clone)]
struct Batch {
    /// The indexes of the batch's pages.
    pages: Range<usize>,
    /// The ordinals of the batch's records.
    records: Range<usize>,
}

/// The first `count` items of `items`.
fn head<T: Clone>(items: &[T], count: usize) -> Result<Vec<T>, BoxError> {
    Ok(items
        .get(..count)
        .ok_or("a prefix reaches past what was written")?
        .to_vec())
}

/// The batches of `size` consecutive records, each with the pages its records
/// name.
fn batches_of(records: &[Record], size: usize) -> Result<Vec<Batch>, BoxError> {
    let mut batches = Vec::new();
    for first in (0..records.len()).step_by(size) {
        let end = (first + size).min(records.len());
        let (Some(opening), Some(closing)) = (records.get(first), records.get(end - 1)) else {
            return Err("a batch names a record that was never cut".into());
        };
        batches.push(Batch {
            pages: opening.page..closing.page + 1,
            records: first..end,
        });
    }
    Ok(batches)
}

/// The consumed input prefix cut into records, pages and batches.
struct Corpus {
    data: Vec<u8>,
    input_bytes: usize,
    unterminated_tail_bytes: usize,
    records: Vec<Record>,
    pages: Vec<Range<usize>>,
    /// The ordinals of the records of each page, ascending.
    page_records: Vec<Range<usize>>,
    /// The consecutive batches that cover every page and record.
    batches: Vec<Batch>,
}

impl Corpus {
    /// The first `count` batches as a corpus of their own: the input a reader
    /// that recovers only those batches is compared with.
    fn prefix(&self, count: usize) -> Result<Self, BoxError> {
        let batches = self
            .batches
            .get(..count)
            .ok_or("prefix names a batch that was never written")?;
        let (pages, records) = batches
            .last()
            .map_or((0, 0), |last| (last.pages.end, last.records.end));
        let end = match pages.checked_sub(1) {
            None => 0,
            Some(last) => {
                self.pages
                    .get(last)
                    .ok_or("prefix names a page that was never written")?
                    .end
            }
        };
        Ok(Self {
            data: head(&self.data, end)?,
            input_bytes: end,
            unterminated_tail_bytes: 0,
            records: head(&self.records, records)?,
            pages: head(&self.pages, pages)?,
            page_records: head(&self.page_records, pages)?,
            batches: batches.to_vec(),
        })
    }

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
    /// most `page_bytes` bytes and into batches of `flush_records` records, or
    /// one batch when it is `None`. A page never spans two batches. The
    /// unconsumed rest is dropped.
    fn cut(
        mut data: Vec<u8>,
        limit: Option<usize>,
        page_bytes: usize,
        flush_records: Option<usize>,
    ) -> Result<Self, BoxError> {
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
            let batch_starts = flush_records.is_some_and(|size| records.len() % size == 0);
            if (end - page_start > page_bytes || batch_starts) && start > page_start {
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
        let batches = batches_of(&records, flush_records.unwrap_or(records.len()))?;
        Ok(Self {
            data,
            input_bytes,
            unterminated_tail_bytes: tail,
            records,
            pages,
            page_records,
            batches,
        })
    }

    /// Read the input file and cut it; the second value is the time taken.
    fn load(args: &Args) -> Result<(Self, f64), BoxError> {
        let started = Instant::now();
        let data = std::fs::read(&args.input)
            .map_err(|error| format!("reading {}: {error}", args.input.display()))?;
        let corpus = Self::cut(
            data,
            args.records,
            args.page_bytes,
            args.mode.flush_records(),
        )?;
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

    /// Add every row of the envelope for one batch except the per-page digest
    /// rows. `pages` holds the terms of the batch's pages in order.
    fn add_rows(
        &self,
        fold: &mut RdfFold,
        corpus: &Corpus,
        batch: &Batch,
        pages: &[TermId],
        source: TermId,
    ) -> Result<(), BoxError> {
        match self {
            Self::Record(vocab) => add_record_rows(fold, vocab, corpus, batch, pages, source),
            Self::Lean(vocab) => add_lean_rows(fold, vocab, corpus, batch, pages, source),
            Self::Page(vocab) => add_page_rows(fold, vocab, corpus, batch, pages, source),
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

/// The term of the page with the corpus-wide `index`, one of the batch's `pages`.
fn page_term(pages: &[TermId], batch: &Batch, index: usize) -> Result<TermId, BoxError> {
    let position = index.checked_sub(batch.pages.start);
    Ok(*position
        .and_then(|position| pages.get(position))
        .ok_or("record names a page outside its batch")?)
}

/// The record `ordinal` of the corpus.
fn record_at(corpus: &Corpus, ordinal: usize) -> Result<&Record, BoxError> {
    Ok(corpus
        .records
        .get(ordinal)
        .ok_or("batch names a missing record")?)
}

fn record_subject(fold: &mut RdfFold, ordinal: usize) -> Result<TermId, BoxError> {
    intern_iri(fold, &format!("{RECORD_PREFIX}{ordinal:020}"))
}

/// Five rows per record of the batch: receipt time, source, page, offset and length.
fn add_record_rows(
    fold: &mut RdfFold,
    vocab: &RecordVocabulary,
    corpus: &Corpus,
    batch: &Batch,
    pages: &[TermId],
    source: TermId,
) -> Result<(), BoxError> {
    for ordinal in batch.records.clone() {
        let record = record_at(corpus, ordinal)?;
        let subject = record_subject(fold, ordinal)?;
        let at = intern_time(fold, ordinal)?;
        let page = page_term(pages, batch, record.page)?;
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
    batch: &Batch,
    pages: &[TermId],
    source: TermId,
) -> Result<(), BoxError> {
    for page in pages {
        add_row(fold, *page, vocab.source, source)?;
    }
    for ordinal in batch.records.clone() {
        let record = record_at(corpus, ordinal)?;
        let subject = record_subject(fold, ordinal)?;
        let at = intern_time(fold, ordinal)?;
        let page = page_term(pages, batch, record.page)?;
        add_row(fold, subject, vocab.received_at, at)?;
        add_row(fold, subject, vocab.page, page)?;
    }
    Ok(())
}

/// Four rows per page of the batch: source, receipt time of its first record,
/// the ordinal of its first record and its record count.
fn add_page_rows(
    fold: &mut RdfFold,
    vocab: &PageVocabulary,
    corpus: &Corpus,
    batch: &Batch,
    pages: &[TermId],
    source: TermId,
) -> Result<(), BoxError> {
    let page_records = corpus
        .page_records
        .get(batch.pages.clone())
        .ok_or("batch names a missing page")?;
    for (page, records) in pages.iter().zip(page_records) {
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

/// Append one batch to a writer: a blob per page, then one fold holding the
/// envelope rows of the batch's pages and records. The digests of the batch's
/// pages are appended to `digests` in page order. Returns the fold.
fn write_batch<W: Write>(
    writer: &mut SegmentWriter<W>,
    corpus: &Corpus,
    batch: &Batch,
    label: &str,
    envelope: Envelope,
    digests: &mut Vec<Digest>,
) -> Result<RdfFold, BoxError> {
    let mut fold = RdfFold::default();
    let vocab = Vocabulary::intern(&mut fold, envelope)?;
    let source = intern_iri(&mut fold, &format!("{SOURCE_PREFIX}{label}"))?;
    let mut pages = Vec::with_capacity(batch.pages.len());
    for index in batch.pages.clone() {
        let digest = writer.add_blob(corpus.page(index)?, Some("text/plain"))?;
        let page = intern_iri(&mut fold, &format!("{PAGE_PREFIX}{index:010}"))?;
        let octets = fold.intern_literal_value(TypedValue::Octets(&digest))?;
        add_row(&mut fold, page, vocab.digest(), octets)?;
        pages.push(page);
        digests.push(digest);
    }
    vocab.add_rows(&mut fold, corpus, batch, &pages, source)?;
    writer.add_rdf(&fold)?;
    Ok(fold)
}

/// Everything a writer does for one segment once the pages exist.
fn write_segment(corpus: &Corpus, label: &str, envelope: Envelope) -> Result<Written, BoxError> {
    let [batch] = corpus.batches.as_slice() else {
        return Err("the batch mode writes exactly one batch".into());
    };
    let mut writer = SegmentWriter::new(Vec::new())?;
    let mut digests = Vec::with_capacity(corpus.pages.len());
    let fold = write_batch(&mut writer, corpus, batch, label, envelope, &mut digests)?;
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
            .and_then(|name| {
                Predicate::ALL
                    .into_iter()
                    .find(|known| known.name() == name)
            })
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

/// Require a read of a whole segment to have left nothing out.
fn require_whole(graph: &RdfGraph<'_>, label: &str) -> Result<(), BoxError> {
    if graph.left_out != 0 || !graph.frame_failures.is_empty() || !graph.opaque_items.is_empty() {
        return Err(format!(
            "{label}: the read left out {} items and reported {} frame failures and {} opaque items",
            graph.left_out,
            graph.frame_failures.len(),
            graph.opaque_items.len()
        )
        .into());
    }
    Ok(())
}

/// Check that a read graph returns every page of `corpus` and, through the
/// rows of its envelope, every record of it, and nothing else. Term identifiers
/// are resolved through the graph's one dictionary, whatever folds wrote them.
fn verify_graph(
    graph: &RdfGraph<'_>,
    corpus: &Corpus,
    written: &[Digest],
    source: &str,
    envelope: Envelope,
    label: &str,
) -> Result<(), BoxError> {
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

/// One item of a segment found by the forward walk.
struct Span {
    /// The frame type or the structural class of the item.
    name: String,
    /// The frame type, for an item that is a frame.
    frame: Option<FrameType>,
    start: usize,
    end: usize,
}

/// The items of a segment, in file order.
struct Walk {
    header_bytes: usize,
    spans: Vec<Span>,
}

impl Walk {
    /// Walk a whole segment with the public forward walk. An item it cannot
    /// classify, a frame of unknown type or bytes left after the last item is
    /// an error.
    fn of(segment: &[u8]) -> Result<Self, BoxError> {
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
        let mut spans = Vec::new();
        while let Some(item) = Item::first(segment.get(offset..).ok_or("walk past the segment")?)? {
            let (name, frame) = match item.classify(registry) {
                Ok(ItemKind::Frame) => {
                    let envelope = item.frame()?.ok_or("a classified frame has no envelope")?;
                    let checked = verifier.check(&envelope, None, &mut budget)?;
                    let kind = checked
                        .frame
                        .kind
                        .ok_or_else(|| format!("the frame at offset {offset} has no known type"))?;
                    (format!("{kind:?}"), Some(kind))
                }
                Ok(kind) => (format!("{kind:?}"), None),
                Err(error) => {
                    return Err(format!(
                        "the item at offset {offset} is not classified: {error:?}"
                    )
                    .into());
                }
            };
            let end = offset + item.bytes().len();
            spans.push(Span {
                name,
                frame,
                start: offset,
                end,
            });
            offset = end;
        }
        if offset != segment.len() {
            return Err(format!(
                "the walk ended at offset {offset} of a {} byte segment",
                segment.len()
            )
            .into());
        }
        Ok(Self {
            header_bytes,
            spans,
        })
    }

    fn segment_bytes(&self) -> usize {
        self.spans.last().map_or(self.header_bytes, |span| span.end)
    }

    /// The stored frames and bytes of each item name.
    fn by_name(&self) -> BTreeMap<&str, Stored> {
        let mut types = BTreeMap::<&str, Stored>::new();
        for span in &self.spans {
            let stored = types.entry(span.name.as_str()).or_default();
            stored.frames += 1;
            stored.bytes += span.end - span.start;
        }
        types
    }

    /// The stored bytes of the frames of one type.
    fn bytes_of(&self, kind: FrameType) -> usize {
        self.spans
            .iter()
            .filter(|span| span.frame == Some(kind))
            .map(|span| span.end - span.start)
            .sum()
    }

    /// The stored length of each frame type, with the header and the segment
    /// length; together they sum to the segment length.
    fn census(&self) -> Object {
        let mut frame_types = Object::new();
        for (name, stored) in &self.by_name() {
            let entry = Object::new()
                .with("frames", stored.frames)
                .with("bytes", stored.bytes);
            frame_types = frame_types.with(*name, entry);
        }
        Object::new()
            .with("segment_bytes", self.segment_bytes())
            .with("header_bytes", self.header_bytes)
            .with("frame_types", frame_types)
    }

    /// The end of the last item that lies wholly within the first `length`
    /// bytes; the header's end when none does.
    fn complete_end(&self, length: usize) -> usize {
        let complete = self.spans.partition_point(|span| span.end <= length);
        complete
            .checked_sub(1)
            .and_then(|last| self.spans.get(last))
            .map_or(self.header_bytes, |span| span.end)
    }

    /// The frames that count toward durability and lie wholly within the first
    /// `length` bytes: every frame except parity and indexes. The first value
    /// is the count through the last commit, including it; the second is the
    /// count after it.
    fn ordinary_frames(&self, length: usize) -> (u64, u64) {
        let (mut committed, mut after) = (0, 0);
        for span in self.spans.iter().take_while(|span| span.end <= length) {
            match span.frame {
                None | Some(FrameType::Parity | FrameType::Index) => {}
                Some(FrameType::Commit) => {
                    committed += after + 1;
                    after = 0;
                }
                Some(_) => after += 1,
            }
        }
        (committed, after)
    }
}

/// The stored length of each frame type of a segment, found with the public
/// forward walk.
fn stored_by_type(segment: &[u8]) -> Result<Object, BoxError> {
    Ok(Walk::of(segment)?.census())
}

/// The members shared by every outcome.
fn describe(args: &Args, corpus: &Corpus, load_seconds: f64) -> Result<Object, BoxError> {
    let input = args
        .input
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("the input path has no UTF-8 file name")?;
    Ok(Object::new()
        .with("mode", args.mode.name())
        .with("input", input)
        .with("source", args.source.as_str())
        .with("records", corpus.records.len())
        .with("input_bytes", corpus.input_bytes)
        .with("raw_bytes", corpus.data.len())
        .with("unterminated_tail_bytes", corpus.unterminated_tail_bytes)
        .with("pages", corpus.pages.len())
        .with("oversize_pages", corpus.oversize_pages())
        .with("page_bytes", args.page_bytes)
        .with("envelope", args.mode.envelope().name())
        .with("read_and_cut_input_seconds", load_seconds))
}

/// The outcome of a run: the measurements and, if a phase failed, why.
struct Report {
    object: Object,
    failure: Option<String>,
}

#[expect(
    clippy::cast_precision_loss,
    reason = "an average does not need exact counts"
)]
fn average(total: usize, count: usize) -> f64 {
    total as f64 / count as f64
}

/// What every mode has measured when the shared phases begin.
struct Measured<'a> {
    args: &'a Args,
    corpus: &'a Corpus,
    /// The digests `add_blob` returned, in page order.
    digests: &'a [Digest],
}

/// Compact the read graph of the uncompacted segment, read and check the
/// canonical segment, run the point reads and add the stored census.
/// `stored` yields the census of the uncompacted segment.
fn compact_and_point(
    meter: &mut Meter,
    mut object: Object,
    graph: RdfGraph<'_>,
    measured: &Measured<'_>,
    stored: impl Fn() -> Result<Object, BoxError>,
) -> Result<Report, BoxError> {
    let Measured {
        args,
        corpus,
        digests,
    } = measured;
    let raw = corpus.data.len();
    let records = corpus.records.len();
    let stored_key = format!("{}_stored", args.mode.window());
    let (outcome, phase) = compact_graph(meter, &graph)?;
    drop(graph);
    let canonical = match outcome {
        Ok(bytes) => bytes,
        Err(reason) => {
            object.insert(stored_key, stored()?);
            return Ok(finish(meter, object, Some(reason)));
        }
    };
    object.insert("compact", phase_json(&phase, raw, records, canonical.len()));
    object.insert(
        "canonical_bytes_per_record",
        average(canonical.len(), records),
    );
    let (graph, phase) = read_whole(meter, &canonical)?;
    object.insert(
        "canonical_read",
        phase_json(&phase, raw, records, canonical.len()),
    );
    require_whole(&graph, "canonical segment")?;
    verify_graph(
        &graph,
        corpus,
        digests,
        &args.source,
        args.mode.envelope(),
        "canonical segment",
    )?;
    drop(graph);

    let point = point_reads(meter, &canonical, corpus, digests)?;
    let detail = Object::new().with("samples", point.samples);
    object.insert("point", rss_json(detail, &point.rss));
    object.insert("point_median_seconds", point.median_seconds);
    object.insert("point_read_bytes", point.read_bytes);
    object.insert(stored_key, stored()?);
    object.insert("canonical_stored", stored_by_type(&canonical)?);
    object.insert("round_trip", true);
    Ok(finish(meter, object, None))
}

fn run_batch(
    args: &Args,
    envelope: Envelope,
    corpus: &Corpus,
    meter: &mut Meter,
    mut object: Object,
) -> Result<Report, BoxError> {
    let raw = corpus.data.len();
    let records = corpus.records.len();
    let (written, phase) = meter.measure(|| write_segment(corpus, &args.source, envelope))?;
    let Written {
        segment,
        digests,
        fold,
    } = written?;
    let rows = fold.lines().count();
    if rows != envelope.row_count(records, corpus.pages.len()) {
        return Err("the fold merged rows that were meant to be distinct".into());
    }
    // The fold belongs to the writer; later phases run without it.
    drop(fold);
    let plain = segment.as_slice();
    object.insert("rows", rows);
    object.insert("plain", phase_json(&phase, raw, records, plain.len()));
    object.insert("plain_bytes_per_record", average(plain.len(), records));
    let (graph, phase) = read_whole(meter, plain)?;
    object.insert("read", phase_json(&phase, raw, records, plain.len()));
    require_whole(&graph, "plain segment")?;
    verify_graph(
        &graph,
        corpus,
        &digests,
        &args.source,
        envelope,
        "plain segment",
    )?;
    let measured = Measured {
        args,
        corpus,
        digests: &digests,
    };
    compact_and_point(meter, object, graph, &measured, || stored_by_type(plain))
}

/// An error in a live run after its file was created: the file stays where it
/// is, and the cause says what failed.
#[derive(Debug)]
struct KeptFile {
    path: PathBuf,
    source: BoxError,
}

impl fmt::Display for KeptFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the live segment is kept at {}", self.path.display())
    }
}

impl std::error::Error for KeptFile {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// The file a live writer appends to: a buffer over a file that counts the
/// bytes reaching it. The writer owns a shared reference, so the batch loop can
/// flush and sync between the writer's appends.
struct LiveFile {
    buffered: RefCell<BufWriter<Counted>>,
}

/// A file and the number of bytes written to it.
struct Counted {
    file: File,
    length: u64,
}

impl Write for Counted {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.file.write(buf)?;
        self.length += u64::try_from(written).map_err(io::Error::other)?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl LiveFile {
    /// Create a new file; fail when it exists.
    fn create(path: &Path) -> io::Result<Self> {
        let file = File::options().write(true).create_new(true).open(path)?;
        Ok(Self {
            buffered: RefCell::new(BufWriter::with_capacity(
                SINK_BUFFER,
                Counted { file, length: 0 },
            )),
        })
    }

    fn with<T>(&self, run: impl FnOnce(&mut BufWriter<Counted>) -> io::Result<T>) -> io::Result<T> {
        let mut buffered = self.buffered.try_borrow_mut().map_err(io::Error::other)?;
        run(&mut buffered)
    }

    /// Hand every buffered byte to the file and return the file's length.
    fn flush_batch(&self) -> io::Result<u64> {
        self.with(|buffered| {
            buffered.flush()?;
            Ok(buffered.get_ref().length)
        })
    }

    fn sync_data(&self) -> io::Result<()> {
        self.with(|buffered| buffered.get_ref().file.sync_data())
    }
}

impl Write for &LiveFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.with(|buffered| buffered.write(buf))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.with(|buffered| buffered.flush())
    }
}

/// The `sync_data` calls of a live write.
#[derive(Default)]
struct Syncs {
    count: usize,
    total_seconds: f64,
    max_seconds: f64,
}

impl Syncs {
    fn run(&mut self, file: &LiveFile) -> io::Result<()> {
        let (result, seconds) = timed(|| file.sync_data());
        result?;
        self.count += 1;
        self.total_seconds += seconds;
        self.max_seconds = self.max_seconds.max(seconds);
        Ok(())
    }

    fn json(&self) -> Object {
        Object::new()
            .with("syncs", self.count)
            .with("seconds", self.total_seconds)
            .with("max_seconds", self.max_seconds)
    }
}

/// What the live write produced besides the file.
struct LiveWritten {
    digests: Vec<Digest>,
    /// The file length after each flush.
    flushed: Vec<u64>,
    rows: usize,
    syncs: Syncs,
}

/// Everything a live writer does for the file: create it, then per batch append
/// the pages' blobs, one fold of the batch's rows and a commit, flush the
/// buffer into the file, and sync when `sync_after` has passed since the last
/// sync; one sync ends the write.
fn write_live(
    corpus: &Corpus,
    label: &str,
    live: &Live,
    path: &Path,
) -> Result<LiveWritten, BoxError> {
    let file =
        LiveFile::create(path).map_err(|error| format!("creating {}: {error}", path.display()))?;
    let mut writer = SegmentWriter::new_live(&file)?;
    let mut digests = Vec::with_capacity(corpus.pages.len());
    let mut flushed = Vec::with_capacity(corpus.batches.len());
    let mut syncs = Syncs::default();
    let mut rows = 0;
    let mut last_sync = Instant::now();
    for batch in &corpus.batches {
        let fold = write_batch(
            &mut writer,
            corpus,
            batch,
            label,
            Envelope::Page,
            &mut digests,
        )?;
        let expected = Envelope::Page.row_count(batch.records.len(), batch.pages.len());
        if fold.lines().count() != expected {
            return Err("a fold merged rows that were meant to be distinct".into());
        }
        rows += expected;
        writer.add_commit()?;
        flushed.push(file.flush_batch()?);
        if last_sync.elapsed() >= live.sync_after {
            syncs.run(&file)?;
            last_sync = Instant::now();
        }
    }
    syncs.run(&file)?;
    Ok(LiveWritten {
        digests,
        flushed,
        rows,
        syncs,
    })
}

/// Where the frames of one flush end in the file.
struct BatchEnds {
    /// The end of the batch's only row frame.
    rows: usize,
    /// The end of the batch's last commit.
    commit: usize,
}

/// The ends of each flush's row frame and commit, found by the walk of the
/// whole file. A flush must end at an item boundary and hold exactly one row
/// frame; one frame holds at most 4,096 rows, so a larger flush is refused.
fn batch_ends(walk: &Walk, flushed: &[usize]) -> Result<Vec<BatchEnds>, BoxError> {
    let mut spans = walk.spans.iter().peekable();
    let mut ends = Vec::with_capacity(flushed.len());
    for (index, flush_end) in flushed.iter().enumerate() {
        let (mut rows, mut commit, mut row_frames) = (None, None, 0);
        while let Some(span) = spans.next_if(|span| span.end <= *flush_end) {
            match span.frame {
                Some(FrameType::Quads) => {
                    rows = Some(span.end);
                    row_frames += 1;
                }
                Some(FrameType::Commit) => commit = Some(span.end),
                _ => {}
            }
        }
        if walk.complete_end(*flush_end) != *flush_end {
            return Err(format!("flush {index} ends inside an item").into());
        }
        let (Some(rows), Some(commit), 1) = (rows, commit, row_frames) else {
            return Err(format!(
                "flush {index} holds {row_frames} row frames; the crash check needs exactly one, \
                 so use a smaller --flush-records"
            )
            .into());
        };
        ends.push(BatchEnds { rows, commit });
    }
    if spans.next().is_some() {
        return Err("items follow the last flush".into());
    }
    Ok(ends)
}

/// A named offset at which the live file is cut.
struct Cut {
    label: &'static str,
    offset: usize,
}

/// The cut offsets: the end of the second-to-last flush, one byte after it, the
/// middle of the last flush, one byte before the end and the middle of an
/// earlier flush.
fn cuts(walk: &Walk, flushed: &[usize]) -> Result<[Cut; 5], BoxError> {
    let [.., before, last] = flushed else {
        return Err(
            "the input yields one flush, so no flush is left to cut; ask for a smaller \
             --flush-records"
                .into(),
        );
    };
    let (before, last) = (*before, *last);
    let earlier = (flushed.len() - 1) / 2;
    let start = match earlier.checked_sub(1) {
        None => walk.header_bytes,
        Some(previous) => *flushed.get(previous).ok_or("flush index out of range")?,
    };
    let end = *flushed.get(earlier).ok_or("flush index out of range")?;
    let inside = start + (end - start) / 2;
    if inside <= start || inside >= end {
        return Err(format!("flush {earlier} is too short to cut inside").into());
    }
    Ok([
        Cut {
            label: "last_flush_start",
            offset: before,
        },
        Cut {
            label: "last_flush_start_plus_1",
            offset: before + 1,
        },
        Cut {
            label: "last_flush_middle",
            offset: before + (last - before) / 2,
        },
        Cut {
            label: "file_end_minus_1",
            offset: last - 1,
        },
        Cut {
            label: "earlier_flush_middle",
            offset: inside,
        },
    ])
}

/// What a reader must report for a file cut at `offset`, derived from the walk
/// of the whole file.
struct Expected {
    /// The bytes after the last complete item.
    trailing: usize,
    /// The flushes whose row frame is complete: the reader's graph holds the
    /// rows and terms of every complete frame, committed or not.
    recovered: usize,
    /// The flushes whose last commit is complete.
    committed: usize,
    /// Ordinary frames through the last complete commit.
    committed_frames: u64,
    /// Complete ordinary frames after it.
    uncommitted_frames: u64,
}

impl Expected {
    fn of(walk: &Walk, ends: &[BatchEnds], offset: usize) -> Self {
        let (committed_frames, uncommitted_frames) = walk.ordinary_frames(offset);
        Self {
            trailing: offset - walk.complete_end(offset),
            recovered: ends.iter().filter(|end| end.rows <= offset).count(),
            committed: ends.iter().filter(|end| end.commit <= offset).count(),
            committed_frames,
            uncommitted_frames,
        }
    }

    /// The end of the file the reader reports for these bytes.
    fn file_end(&self) -> FileEnd {
        if self.trailing > 0 {
            FileEnd::Torn
        } else if self.uncommitted_frames > 0 {
            FileEnd::AfterCommit
        } else {
            FileEnd::AtValidCommit
        }
    }

    /// Require the graph's trailing damage, left-out count, findings, end of
    /// file and commit counts to be the ones the walk predicts for a file cut
    /// at `offset`. Returns the trailing bytes the reader reported.
    fn require(&self, graph: &RdfGraph<'_>, offset: usize) -> Result<usize, String> {
        let reported = match graph.framing_tail {
            None => 0,
            Some(FramingDamage::TornTail {
                offset: start,
                length,
                ..
            }) if start + length == offset => length,
            Some(other) => return Err(format!("unexpected trailing damage {other:?}")),
        };
        let torn = u64::from(self.trailing > 0);
        if reported != self.trailing
            || graph.left_out != torn
            || !graph.frame_failures.is_empty()
            || !graph.opaque_items.is_empty()
        {
            return Err(format!(
                "the read reported {reported} trailing bytes, left out {} items and reported {} \
                 frame failures and {} opaque items; {} trailing bytes were expected",
                graph.left_out,
                graph.frame_failures.len(),
                graph.opaque_items.len(),
                self.trailing
            ));
        }
        if graph.end != self.file_end() {
            return Err(format!(
                "the read ended at {:?}, expected {:?}",
                graph.end,
                self.file_end()
            ));
        }
        let [durability] = graph.segment_durability.as_slice() else {
            return Err("the read reports no single segment".into());
        };
        let after = durability.uncommitted_tail.map_or(0, |tail| tail.count);
        if durability.committed_frames != self.committed_frames || after != self.uncommitted_frames
        {
            return Err(format!(
                "the read committed {} frames and left {after} after the commit; {} and {} were \
                 expected",
                durability.committed_frames, self.committed_frames, self.uncommitted_frames
            ));
        }
        Ok(reported)
    }
}

/// The inputs every crash read is compared with.
struct Crash<'a> {
    bytes: &'a [u8],
    walk: &'a Walk,
    ends: &'a [BatchEnds],
    corpus: &'a Corpus,
    digests: &'a [Digest],
    source: &'a str,
}

impl Crash<'_> {
    /// Read the file cut at one offset and require exactly the expected prefix:
    /// the records of the flushes whose row frames are complete, each equal to
    /// the input, and no record of a later flush; the trailing bytes, the
    /// commit counts and the end of file the reader reports must match the
    /// walk. An error instead of a prefix fails.
    fn read_cut(&self, cut: &Cut) -> Result<Object, BoxError> {
        let label = format!("crash read at offset {} ({})", cut.offset, cut.label);
        let fail = |message: String| -> BoxError { format!("{label}: {message}").into() };
        let bytes = self
            .bytes
            .get(..cut.offset)
            .ok_or_else(|| fail("the offset is past the file".into()))?;
        let graph = match read(bytes, ReadCapacity::default()) {
            Ok(ReadGraph::Second(graph)) => graph,
            Ok(_) => return Err(fail("the segment was not read as generation 2".into())),
            Err(error) => {
                return Err(fail(format!(
                    "the read returned an error instead of a prefix: {error:?}"
                )));
            }
        };
        let expected = Expected::of(self.walk, self.ends, cut.offset);
        let reported = expected.require(&graph, cut.offset).map_err(fail)?;
        let prefix = self.corpus.prefix(expected.recovered)?;
        verify_graph(
            &graph,
            &prefix,
            self.digests,
            self.source,
            Envelope::Page,
            &label,
        )?;
        let orphans = graph
            .blobs
            .len()
            .checked_sub(prefix.pages.len())
            .ok_or_else(|| fail("the read holds fewer blobs than pages".into()))?;
        Ok(Object::new()
            .with("cut", cut.label)
            .with("offset", cut.offset)
            .with("batches_recovered", expected.recovered)
            .with("batches_committed", expected.committed)
            .with("records_recovered", prefix.records.len())
            .with("trailing_bytes", reported)
            .with("end", format!("{:?}", graph.end))
            .with("committed_frames", expected.committed_frames)
            .with("uncommitted_frames", expected.uncommitted_frames)
            .with("blobs_without_rows", orphans))
    }
}

/// The cost of one flush, from the stored bytes of the live file.
fn per_flush(walk: &Walk, flushes: usize) -> Object {
    let (terms, rows) = (
        walk.bytes_of(FrameType::Terms),
        walk.bytes_of(FrameType::Quads),
    );
    let commit = walk.bytes_of(FrameType::Commit);
    Object::new()
        .with("flushes", flushes)
        .with("terms_bytes", terms)
        .with("terms_bytes_per_flush", average(terms, flushes))
        .with("rows_bytes", rows)
        .with("rows_bytes_per_flush", average(rows, flushes))
        .with("parity_bytes", walk.bytes_of(FrameType::Parity))
        .with("commit_bytes", commit)
        .with("commit_bytes_per_flush", average(commit, flushes))
        .with("blob_bytes", walk.bytes_of(FrameType::Blob))
}

/// The checks and phases that follow a live write; the file at `path` exists.
fn measure_live(
    args: &Args,
    live: &Live,
    corpus: &Corpus,
    meter: &mut Meter,
    mut object: Object,
    path: &Path,
    window: (LiveWritten, Phase),
) -> Result<Report, BoxError> {
    let (written, phase) = window;
    let raw = corpus.data.len();
    let records = corpus.records.len();
    let bytes = std::fs::read(path).map_err(|error| format!("reading the live file: {error}"))?;
    let flushed = written
        .flushed
        .iter()
        .map(|length| usize::try_from(*length))
        .collect::<Result<Vec<_>, _>>()?;
    if flushed.last() != Some(&bytes.len()) {
        return Err("the file length differs from the length after the last flush".into());
    }
    object.insert("flush_records", live.flush_records);
    object.insert("sync_millis", u64::try_from(live.sync_after.as_millis())?);
    object.insert("flushes", flushed.len());
    object.insert("rows", written.rows);
    object.insert("sync", written.syncs.json());
    object.insert("live", phase_json(&phase, raw, records, bytes.len()));
    object.insert("live_bytes_per_record", average(bytes.len(), records));

    let (graph, phase) = read_whole(meter, &bytes)?;
    object.insert("read", phase_json(&phase, raw, records, bytes.len()));
    require_whole(&graph, "live segment")?;
    let end_ok = graph.end == FileEnd::AtValidCommit
        && graph.profile_violations.is_empty()
        && graph.invalid_commits.is_empty()
        && graph
            .segment_durability
            .iter()
            .all(|durability| durability.uncommitted_tail.is_none());
    if !end_ok {
        return Err(format!(
            "live segment: the whole file ends at {:?} with {} failed profile checks and {} \
             invalid commits; a valid commit and none of either are required",
            graph.end,
            graph.profile_violations.len(),
            graph.invalid_commits.len()
        )
        .into());
    }
    verify_graph(
        &graph,
        corpus,
        &written.digests,
        &args.source,
        Envelope::Page,
        "live segment",
    )?;

    let walk = Walk::of(&bytes)?;
    let ends = batch_ends(&walk, &flushed)?;
    let crash = Crash {
        bytes: &bytes,
        walk: &walk,
        ends: &ends,
        corpus,
        digests: &written.digests,
        source: &args.source,
    };
    let mut reads = Vec::new();
    for cut in &cuts(&walk, &flushed)? {
        reads.push(crash.read_cut(cut)?);
    }
    object.insert("crash", reads);
    object.insert("per_flush", per_flush(&walk, flushed.len()));
    let measured = Measured {
        args,
        corpus,
        digests: &written.digests,
    };
    compact_and_point(meter, object, graph, &measured, || Ok(walk.census()))
}

fn run_live(
    args: &Args,
    live: &Live,
    corpus: &Corpus,
    meter: &mut Meter,
    object: Object,
) -> Result<Report, BoxError> {
    let path = live
        .out
        .join(format!("live-{}-{}.gts", args.source, live.flush_records));
    if path.try_exists()? {
        return Err(format!("{} already exists", path.display()).into());
    }
    let window = meter
        .measure(|| write_live(corpus, &args.source, live, &path))
        .and_then(|(written, phase)| Ok((written?, phase)));
    let outcome =
        window.and_then(|window| measure_live(args, live, corpus, meter, object, &path, window));
    let kept = |source: BoxError| -> BoxError {
        if path.exists() {
            Box::new(KeptFile {
                path: path.clone(),
                source,
            })
        } else {
            source
        }
    };
    let mut report = outcome.map_err(kept)?;
    if report.failure.is_some() || live.keep {
        report.object.insert("kept", path.display().to_string());
    } else {
        std::fs::remove_file(&path)
            .map_err(|error| format!("removing {}: {error}", path.display()))?;
    }
    Ok(report)
}

fn run(args: &Args) -> Result<Report, BoxError> {
    let mut meter = Meter::default();
    let (corpus, load_seconds) = Corpus::load(args)?;
    let object = describe(args, &corpus, load_seconds)?;
    match &args.mode {
        Mode::Batch(envelope) => run_batch(args, *envelope, &corpus, &mut meter, object),
        Mode::Live(live) => run_live(args, live, &corpus, &mut meter, object),
    }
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
