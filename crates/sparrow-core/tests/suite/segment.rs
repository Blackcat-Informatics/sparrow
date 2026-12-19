// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The live segment file through its public entry points: what the writer lays
//! out, what the reader returns, what it refuses and how a cut file reads.

use std::{fs, ops::Range, path::Path};

use purrdf::gts::v2::{
    CompactionOutcome, FrameType, Header, Item, ItemKind, PayloadBudget, ReadCapacity, ReadGraph,
    SegmentVerifier, compact, read as read_gts,
};
use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};
use purrdf_hash::mix::splitmix64_next;
use sparrow_core::format::Format;
use sparrow_core::{
    Config, Error, NO_SOURCE_TIME_NS, Ordinal, SegmentBatch, SegmentEndState, SegmentError,
    SegmentRead, SegmentSequence, SegmentSource, SegmentWriter, Store, read_segment,
};

const SEQUENCE: SegmentSequence = SegmentSequence::new(1_700_000_000_123);

/// A batch that owns its bytes.
struct Owned {
    source: SegmentSource,
    format: Format,
    at: u64,
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Owned {
    fn new(source: &str, format: Format, at: u64, records: &[&[u8]]) -> Self {
        let mut bytes = Vec::new();
        let mut ends = Vec::new();
        for record in records {
            bytes.extend_from_slice(record);
            ends.push(bytes.len());
        }
        Self {
            source: SegmentSource::new(source).expect("a valid source"),
            format,
            at,
            bytes,
            ends,
        }
    }

    fn view(&self) -> SegmentBatch<'_> {
        SegmentBatch::new(&self.source, self.format, self.at, &self.bytes, &self.ends)
    }

    fn records(&self) -> Vec<&[u8]> {
        let mut start = 0;
        self.ends
            .iter()
            .map(|end| {
                let record = &self.bytes[start..*end];
                start = *end;
                record
            })
            .collect()
    }
}

/// One record as the reader returns it.
#[derive(Debug, PartialEq, Eq)]
struct Found {
    source: String,
    format: Format,
    bytes: Vec<u8>,
}

/// Every record of a read, indexed by ordinal; fails unless ordinals are dense from
/// zero.
fn found_records(read: &SegmentRead<'_>) -> Vec<Found> {
    let mut found = Vec::new();
    for page in &read.pages {
        assert_eq!(page.first.get(), found.len() as u64, "ordinals are dense");
        let records: Vec<_> = page.records().collect();
        assert_eq!(records.len() as u64, page.record_count());
        for record in records {
            found.push(Found {
                source: page.source.to_string(),
                format: page.format,
                bytes: record.to_vec(),
            });
        }
    }
    found
}

/// Require the ordinals `append` returned for each batch to name that batch's
/// records in the read.
fn assert_ranges(found: &[Found], flush: &[Owned], ranges: &[Range<Ordinal>]) {
    assert_eq!(flush.len(), ranges.len());
    for (batch, range) in flush.iter().zip(ranges) {
        let (start, end) = (range.start.get() as usize, range.end.get() as usize);
        let expected: Vec<Found> = batch
            .records()
            .into_iter()
            .map(|bytes| Found {
                source: batch.source.to_string(),
                format: batch.format,
                bytes: bytes.to_vec(),
            })
            .collect();
        assert_eq!(&found[start..end], expected.as_slice());
    }
}

fn segment_path(dir: &Path) -> std::path::PathBuf {
    dir.join(SEQUENCE.file_name())
}

fn views(flush: &[Owned]) -> Vec<SegmentBatch<'_>> {
    flush.iter().map(Owned::view).collect()
}

/// One frame of a segment found by the forward walk.
struct Span {
    kind: Option<FrameType>,
    end: usize,
}

/// The items of a whole segment in file order, with the frame type of each frame.
fn walk(segment: &[u8]) -> (usize, Vec<Span>) {
    let first = Item::first(segment).unwrap().expect("a header");
    let header = Header::decode(first).unwrap();
    let registry = header.registry_version();
    let mut verifier = SegmentVerifier::new(header.identifier().unwrap(), registry);
    let mut budget = PayloadBudget::new(ReadCapacity::default().payload);
    let header_end = first.bytes().len();
    let (mut at, mut spans) = (header_end, Vec::new());
    while let Some(item) = Item::first(&segment[at..]).unwrap() {
        at += item.bytes().len();
        let kind = (item.classify(registry) == Ok(ItemKind::Frame)).then(|| {
            let envelope = item.frame().unwrap().expect("a frame");
            verifier
                .check(&envelope, None, &mut budget)
                .unwrap()
                .frame
                .kind
                .expect("a known frame type")
        });
        spans.push(Span { kind, end: at });
    }
    assert_eq!(at, segment.len(), "the walk covers the file");
    (header_end, spans)
}

/// The shapes a record can take, in several sources, formats and receipt times.
fn shapes() -> Vec<Owned> {
    let arbitrary: Vec<u8> = (0..=255).chain([10, 10, 0, 13, 10]).collect();
    let big = vec![b'z'; 40_000];
    vec![
        Owned::new(
            "alpha",
            Format::Log,
            1000,
            &[b"one\n", b"two\n", b"three\n"],
        ),
        Owned::new("alpha", Format::Jsonl, 1000, &[b"{\"a\":1}\n"]),
        Owned::new(
            "beta",
            Format::Syslog,
            1000,
            &[b"<13>no newline", b"<14>none either"],
        ),
        Owned::new("beta", Format::Log, 2000, &[b"multi\nline\nrecord\n"]),
        Owned::new(
            "gamma",
            Format::Opaque,
            1000,
            &[&arbitrary, b"\n\n", &arbitrary[3..9]],
        ),
        Owned::new("delta", Format::Opaque, 1000, &[b""]),
        Owned::new("epsilon", Format::Log, 1000, &[b"x\n", b"", b"y\n"]),
        Owned::new("zeta", Format::Log, 3000, &[b"small\n", &big, b"after\n"]),
        Owned::new("alpha", Format::Log, 1000, &[b"four\n"]),
        Owned::new("alpha", Format::Log, 5000, &[b"same\n"]),
        Owned::new("alpha", Format::Log, 6000, &[b"same\n"]),
    ]
}

/// Records that read back exactly across record shapes, keys, flushes and pages
/// with identical bytes, and the ordinals `append` returns naming them.
#[test]
fn every_record_reads_back_exactly_and_ranges_name_the_records() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let first = shapes();
    let ranges_one = writer.append(&views(&first)).unwrap();
    let second = vec![
        Owned::new(
            "alpha",
            Format::Log,
            7000,
            &[b"one\n", b"two\n", b"three\n"],
        ),
        Owned::new("beta", Format::Log, 7000, &[b"later\n"]),
        Owned::new("alpha", Format::Log, 7000, &[b"merged\n"]),
    ];
    let ranges_two = writer.append(&views(&second)).unwrap();
    let third = vec![Owned::new(
        "alpha",
        Format::Log,
        8000,
        &[b"one\n", b"two\n", b"three\n"],
    )];
    let ranges_three = writer.append(&views(&third)).unwrap();
    let closed = writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();

    let read = read_segment(&bytes, SEQUENCE).unwrap();
    let found = found_records(&read);
    assert_ranges(&found, &first, &ranges_one);
    assert_ranges(&found, &second, &ranges_two);
    assert_ranges(&found, &third, &ranges_three);
    assert_eq!(read.records(), closed.records);
    assert_eq!(found.len() as u64, closed.records);
    assert_eq!(read.end.state, SegmentEndState::AtValidCommit);
    assert_eq!(read.end.trailing_bytes, 0);
    assert_eq!(read.end.unnamed_blobs, 0);
    // A payload under 64 bytes is stored plain, so its page borrows the file bytes.
    assert!(
        read.pages
            .iter()
            .filter(|page| page.bytes().len() < 64)
            .all(|page| page.is_borrowed())
    );
    // Records of one key are laid out together in flush order, whatever the input
    // order: the late alpha/log/1000 batch follows the first one.
    assert_eq!(ranges_one[0].end, ranges_one[8].start);
    // The merged batch of the second flush follows the first alpha batch of it.
    assert_eq!(ranges_two[0].end, ranges_two[2].start);
}

/// A page takes the records of one source and format whatever their receipt
/// times, cut at the byte bound, an oversize record alone. Its envelope states the
/// least and greatest receipt time and event time of its own records, and no event
/// time when none of them has one. The record bytes read back exactly.
#[test]
fn a_page_states_the_receipt_and_event_extrema_of_its_own_records() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    // `long` is over the page bound, so it stands alone between its neighbours.
    let (small, long, tail) = (vec![b'a'; 8_000], vec![b'b'; 1_048_577], vec![b'c'; 100]);
    let other = SegmentSource::new("other").unwrap();
    let batches = [
        Owned::new("host", Format::Opaque, 300, &[&small]),
        Owned::new("host", Format::Opaque, 100, &[&small, &long]),
        Owned::new("host", Format::Opaque, 200, &[&tail]),
    ];
    // The least and greatest event times are the source times rounded down to a
    // millisecond.
    let first = [5_999_999];
    let second = [1_000_000, 7_000_000];
    let third = [NO_SOURCE_TIME_NS];
    let flush = [
        batches[0].view().with_source_times(&first),
        batches[1].view().with_source_times(&second),
        batches[2].view().with_source_times(&third),
        SegmentBatch::new(&other, Format::Opaque, 50, b"z", &[1]),
    ];
    let ranges = writer.append(&flush).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    let found = found_records(&read);
    for (batch, range) in batches.iter().zip(&ranges) {
        let (start, end) = (range.start.get() as usize, range.end.get() as usize);
        let stored: Vec<&[u8]> = found[start..end]
            .iter()
            .map(|f| f.bytes.as_slice())
            .collect();
        assert_eq!(stored, batch.records());
    }
    let pages: Vec<_> = read
        .pages
        .iter()
        .map(|page| {
            (
                page.source.to_string(),
                page.record_count(),
                (page.received_from_ms, page.received_to_ms),
                page.event_ms,
            )
        })
        .collect();
    assert_eq!(
        pages,
        [
            ("host".to_owned(), 2, (100, 300), Some((1, 5))),
            ("host".to_owned(), 1, (100, 100), Some((7, 7))),
            ("host".to_owned(), 1, (200, 200), None),
            ("other".to_owned(), 1, (50, 50), None),
        ]
    );
    assert_eq!(
        (read.least_received_ms, read.greatest_received_ms),
        (Some(50), Some(300))
    );
    // Each record keeps its own source time in nanoseconds, absent as `None`.
    let times: Vec<Vec<Option<i64>>> = read
        .pages
        .iter()
        .map(|page| {
            (0..page.record_count() as usize)
                .map(|record| page.source_time_ns(record))
                .collect()
        })
        .collect();
    assert_eq!(
        times,
        [
            vec![Some(5_999_999), Some(1_000_000)],
            vec![Some(7_000_000)],
            vec![None],
            vec![None],
        ]
    );
}

/// Source times are refused before any write when they do not match the records or
/// precede the epoch, and the writer stays usable.
#[test]
fn bad_event_times_are_refused_before_any_write() {
    const LAST_NS: i64 = i64::MAX;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let batch = Owned::new("a", Format::Log, 1, &[b"x\n", b"y\n"]);
    let short = [1];
    let early = [1, -1];
    let fine = [NO_SOURCE_TIME_NS, LAST_NS];
    let error = writer
        .append(&[batch.view().with_source_times(&short)])
        .unwrap_err();
    assert!(
        matches!(
            error,
            SegmentError::SourceTimeCount {
                batch: 0,
                found: 1,
                records: 2
            }
        ),
        "{error:?}"
    );
    let error = writer
        .append(&[batch.view().with_source_times(&early)])
        .unwrap_err();
    assert!(
        matches!(
            error,
            SegmentError::SourceTime {
                batch: 0,
                record: 1,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(Error::from(error).code, "INVALID_ARGUMENT");
    assert_eq!(writer.records(), 0);
    writer
        .append(&[batch.view().with_source_times(&fine)])
        .unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    let last_ms = u64::try_from(LAST_NS).unwrap() / 1_000_000;
    assert_eq!(read.pages[0].event_ms, Some((last_ms, last_ms)));
    assert_eq!(read.pages[0].source_time_ns(0), None);
    assert_eq!(read.pages[0].source_time_ns(1), Some(LAST_NS));
}

/// A page holds at most 1,048,576 bytes and 16,384 records; a longer record is a
/// page of its own.
#[test]
fn pages_hold_at_most_the_byte_and_record_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let line = [vec![b'k'; 399], vec![b'\n']].concat();
    let lines: Vec<&[u8]> = (0..3_000).map(|_| line.as_slice()).collect();
    let flush = vec![
        Owned::new("bytes", Format::Log, 1, &lines),
        Owned::new("count", Format::Opaque, 1, &vec![&b""[..]; 20_000]),
    ];
    let ranges = writer.append(&views(&flush)).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_ranges(&found_records(&read), &flush, &ranges);
    for page in &read.pages {
        assert!(
            page.bytes().len() <= 1_048_576,
            "a page is at most 1,048,576 bytes"
        );
        assert!(
            page.record_count() <= 16_384,
            "a page is at most 16,384 records"
        );
    }
    let byte_pages: Vec<_> = read
        .pages
        .iter()
        .filter(|page| page.source.as_str() == "bytes")
        .map(|page| page.record_count())
        .collect();
    assert_eq!(byte_pages, [2_621, 379]);
    let count_pages: Vec<_> = read
        .pages
        .iter()
        .filter(|page| page.source.as_str() == "count")
        .map(|page| page.record_count())
        .collect();
    assert_eq!(count_pages, [16_384, 3_616]);
}

/// A flush of more than 372 pages is written as row groups of at most 372 pages,
/// one `Quads` frame each, and reads back exactly.
#[test]
fn a_flush_of_more_than_372_pages_reads_back_in_row_groups() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let texts: Vec<Vec<u8>> = (0..1_500_u64)
        .map(|n| format!("record {n}\n").into_bytes())
        .collect();
    let flush: Vec<Owned> = texts
        .iter()
        .enumerate()
        .map(|(n, text)| Owned::new(&format!("many{n}"), Format::Log, n as u64, &[text]))
        .collect();
    let ranges = writer.append(&views(&flush)).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(read.pages.len(), 1_500);
    assert_ranges(&found_records(&read), &flush, &ranges);
    let (_, spans) = walk(&bytes);
    let quads = spans
        .iter()
        .filter(|span| span.kind == Some(FrameType::Quads))
        .count();
    assert_eq!(
        quads, 5,
        "four groups of 372 pages and one of 12 make five row groups"
    );
    assert_eq!(read.end.state, SegmentEndState::AtValidCommit);
}

/// An empty flush writes nothing, and a refused input writes nothing, assigns no
/// ordinal and leaves the writer usable.
#[test]
fn empty_and_refused_flushes_leave_the_file_and_the_ordinals_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let length = || fs::metadata(segment_path(dir.path())).unwrap().len();
    let header = length();
    assert!(writer.append(&[]).unwrap().is_empty());
    let nothing = Owned::new("a", Format::Log, 1, &[]);
    let ranges = writer.append(&[nothing.view()]).unwrap();
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0].start, ranges[0].end);
    assert_eq!(
        (length(), writer.bytes(), writer.records()),
        (header, header, 0)
    );

    let source = SegmentSource::new("a").unwrap();
    let decreasing = [4_usize, 2];
    let short = [1_usize];
    let refused = [
        SegmentBatch::new(&source, Format::Log, 1, b"abcd", &decreasing),
        SegmentBatch::new(&source, Format::Log, 1, b"abcd", &short),
        SegmentBatch::new(&source, Format::Log, 1, b"abcd", &[]),
    ];
    let good = Owned::new("a", Format::Log, 1, &[b"fine\n"]);
    for batch in refused {
        let error = writer.append(&[good.view(), batch]).unwrap_err();
        assert!(
            matches!(error, SegmentError::RecordEnds { batch: 1, .. }),
            "{error:?}"
        );
        assert_eq!(Error::from(error).code, "INVALID_ARGUMENT");
        assert_eq!((length(), writer.records()), (header, 0));
    }
    let ranges = writer.append(&[good.view()]).unwrap();
    assert_eq!((ranges[0].start.get(), ranges[0].end.get()), (0, 1));
}

/// A record over 64 MiB is refused before any write and is not retryable; a record
/// of exactly 64 MiB is stored and read back.
#[test]
fn the_record_bound_is_refused_before_any_write_and_met_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let header = writer.bytes();
    let bound = 64 * 1024 * 1024;
    let record = vec![b'r'; bound + 1];
    let over = Owned {
        source: SegmentSource::new("big").unwrap(),
        format: Format::Opaque,
        at: 1,
        ends: vec![record.len()],
        bytes: record,
    };
    let error = writer.append(&[over.view()]).unwrap_err();
    assert!(
        matches!(error, SegmentError::RecordTooLong { batch: 0, record: 0, length } if length == bound + 1)
    );
    let error = Error::from(error);
    assert_eq!(error.code, "RESOURCE_LIMIT");
    assert!(!error.is_retryable());
    assert_eq!(writer.bytes(), header);
    assert_eq!(
        fs::metadata(segment_path(dir.path())).unwrap().len(),
        header
    );

    let exact = Owned {
        bytes: vec![b'e'; bound],
        ends: vec![bound],
        ..over
    };
    writer.append(&[exact.view()]).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(read.pages.len(), 1);
    assert!(read.pages[0].records().next().unwrap() == exact.bytes.as_slice());
}

/// `create` refuses an existing file and leaves it as it was; a created segment is
/// the header alone, never an empty file, and reads as no pages.
#[test]
fn create_refuses_an_existing_file_and_a_new_segment_is_its_header() {
    let dir = tempfile::tempdir().unwrap();
    let writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let path = segment_path(dir.path());
    assert!(path.file_name().unwrap().to_str().unwrap() == "00000001700000000123.gts");
    let header = fs::read(&path).unwrap();
    assert!(!header.is_empty());
    let error = SegmentWriter::create(dir.path(), SEQUENCE).unwrap_err();
    let SegmentError::Create { source, .. } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(source.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(Error::from(error).code, "STORAGE_FAILURE");
    assert_eq!(
        fs::read(&path).unwrap(),
        header,
        "the existing file is untouched"
    );

    let closed = writer.close().unwrap();
    assert_eq!(
        (closed.records, closed.pages, closed.bytes),
        (0, 0, header.len() as u64)
    );
    assert_eq!(
        (closed.least_received_ms, closed.greatest_received_ms),
        (None, None)
    );
    let read = read_segment(&header, SEQUENCE).unwrap();
    assert!(read.pages.is_empty());
    assert_eq!(read.end.state, SegmentEndState::NoCommit);
    assert_eq!(read.end.trailing_bytes, 0);
}

/// `close` returns the counts the reader finds and the file ends at a valid commit;
/// a successful sync returns the written counts as covered.
#[test]
fn close_returns_the_counts_the_reader_finds() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let handle = writer.sync_handle().unwrap();
    let flush = vec![
        Owned::new("a", Format::Log, 4000, &[b"x\n", b"y\n"]),
        Owned::new("b", Format::Log, 2500, &[b"z\n"]),
    ];
    writer.append(&views(&flush)).unwrap();
    let synced = handle.sync().unwrap();
    assert_eq!(
        (synced.bytes, synced.records),
        (writer.bytes(), writer.records())
    );
    writer.append(&views(&flush)).unwrap();
    let closed = writer.close().unwrap();
    drop(handle);
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(closed.sequence, SEQUENCE);
    assert_eq!(closed.bytes, bytes.len() as u64);
    assert_eq!(closed.records, read.records());
    assert_eq!(closed.pages, read.pages.len() as u64);
    assert_eq!(closed.least_received_ms, read.least_received_ms);
    assert_eq!(closed.greatest_received_ms, read.greatest_received_ms);
    assert_eq!(
        (closed.least_received_ms, closed.greatest_received_ms),
        (Some(2500), Some(4000))
    );
    assert_eq!(read.end.state, SegmentEndState::AtValidCommit);
    let (_, spans) = walk(&bytes);
    assert_eq!(spans.last().unwrap().kind, Some(FrameType::Commit));
}

/// A written segment compacted with PurRDF reads back to the same pages and
/// records, including a page over 16,384 bytes, an empty page and identical pages.
#[test]
fn a_compacted_segment_reads_to_the_same_pages_and_records() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    writer.append(&views(&shapes())).unwrap();
    writer.append(&views(&shapes())).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let live = read_segment(&bytes, SEQUENCE).unwrap();
    assert!(live.pages.iter().any(|page| page.bytes().len() > 16_384));
    assert!(live.pages.iter().any(|page| page.bytes().is_empty()));

    let Ok(ReadGraph::Second(graph)) = read_gts(&bytes, ReadCapacity::default()) else {
        panic!("a generation 2 graph");
    };
    let mut capacity = LabellingCapacity::new(u64::MAX, u64::MAX);
    let compaction = compact(&graph, None, Limit::ENGINE, &mut capacity, Vec::new()).unwrap();
    let CompactionOutcome::Written(canonical) = compaction.outcome else {
        panic!("the compaction stopped");
    };
    let archived = read_segment(&canonical, SEQUENCE).unwrap();
    assert_eq!(found_records(&archived), found_records(&live));
    assert_eq!(archived.pages.len(), live.pages.len());
    for (a, l) in archived.pages.iter().zip(&live.pages) {
        assert_eq!(
            (a.first, a.record_count(), a.bytes()),
            (l.first, l.record_count(), l.bytes())
        );
    }
}

/// A file cut at any byte reads without error as exactly the row groups whose
/// `Quads` frame ends at or before the cut, with the trailing bytes and the unnamed
/// blobs reported. The expectations come from the file lengths the writer reported
/// and a forward walk, never from the read under test.
#[test]
fn every_prefix_reads_as_the_row_groups_whose_quads_frame_is_complete() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let header_len = writer.bytes();
    let small = vec![
        Owned::new("a", Format::Log, 10, &[b"one\n", b"two\n"]),
        Owned::new("b", Format::Syslog, 10, &[b"<1>x", b"<2>y"]),
    ];
    let many: Vec<Owned> = (0..590_u64)
        .map(|n| {
            Owned::new(
                &format!("m{n}"),
                Format::Opaque,
                100 + n,
                &[format!("{n}").as_bytes()],
            )
        })
        .collect();
    let last = vec![Owned::new("c", Format::Log, 900, &[b"tail\n"])];
    let mut lengths = vec![header_len];
    let mut groups: Vec<u64> = Vec::new();
    for (flush, row_groups) in [
        (&small, vec![2_u64]),
        (&many, vec![372, 218]),
        (&last, vec![1]),
    ] {
        writer.append(&views(flush)).unwrap();
        lengths.push(writer.bytes());
        groups.extend(row_groups);
    }
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    assert_eq!(lengths.last().copied(), Some(bytes.len() as u64));
    let expected_records: Vec<Vec<u8>> = [&small, &many, &last]
        .into_iter()
        .flat_map(|flush| {
            flush
                .iter()
                .flat_map(|batch| batch.records().into_iter().map(<[u8]>::to_vec))
        })
        .collect();

    let (_, spans) = walk(&bytes);
    let ends_of = |kind: FrameType| -> Vec<usize> {
        spans
            .iter()
            .filter(|s| s.kind == Some(kind))
            .map(|s| s.end)
            .collect()
    };
    let (quads, blobs, commits) = (
        ends_of(FrameType::Quads),
        ends_of(FrameType::Blob),
        ends_of(FrameType::Commit),
    );
    assert_eq!(quads.len(), groups.len(), "one Quads frame per row group");
    let item_ends: Vec<usize> = spans.iter().map(|span| span.end).collect();
    let header_len = header_len as usize;
    // Pages per row group: the small flush holds two pages in one group.
    let pages_in_group: Vec<usize> = vec![2, 372, 218, 1];

    let workers = std::thread::available_parallelism().map_or(4, usize::from);
    let cuts = cut_offsets(&lengths, &item_ends);
    std::thread::scope(|scope| {
        for chunk in cuts.chunks(cuts.len().div_ceil(workers)) {
            let (bytes, expected_records, quads, blobs, commits, item_ends, pages_in_group) = (
                &bytes,
                &expected_records,
                &quads,
                &blobs,
                &commits,
                &item_ends,
                &pages_in_group,
            );
            scope.spawn(move || {
                for &cut in chunk {
                    check_cut(
                        &bytes[..cut],
                        &Expectation {
                            header_len,
                            expected_records,
                            quads,
                            blobs,
                            commits,
                            item_ends,
                            pages_in_group,
                            records_in_group: &[4, 372, 218, 1],
                        },
                    );
                }
            });
        }
    });
}

/// The cut offsets: every byte of the file outside the long flush, and for each
/// item of the long flush its first two bytes, its middle and its last two bytes and
/// the byte after. A cut inside an item reads alike wherever it falls, so the long
/// flush's tens of thousands of bytes need not each be read.
fn cut_offsets(lengths: &[u64], item_ends: &[usize]) -> Vec<usize> {
    let (long_start, long_end) = (lengths[1] as usize, lengths[2] as usize);
    let total = *lengths.last().unwrap() as usize;
    let mut cuts: Vec<usize> = (0..=long_start).chain(long_end..=total).collect();
    let mut start = long_start;
    for end in item_ends
        .iter()
        .copied()
        .filter(|end| (long_start + 1..=long_end).contains(end))
    {
        cuts.extend([
            start + 1,
            start + 2,
            start + (end - start) / 2,
            end - 2,
            end - 1,
            end,
        ]);
        start = end;
    }
    cuts.sort_unstable();
    cuts.dedup();
    cuts
}

/// What the walk of the whole file says a cut must read as.
struct Expectation<'a> {
    header_len: usize,
    expected_records: &'a [Vec<u8>],
    quads: &'a [usize],
    blobs: &'a [usize],
    commits: &'a [usize],
    item_ends: &'a [usize],
    pages_in_group: &'a [usize],
    records_in_group: &'a [usize],
}

fn check_cut(cut: &[u8], expected: &Expectation<'_>) {
    let at = cut.len();
    let read = read_segment(cut, SEQUENCE).unwrap_or_else(|error| panic!("cut at {at}: {error:?}"));
    let recovered_groups = expected.quads.iter().filter(|end| **end <= at).count();
    let pages: usize = expected.pages_in_group.iter().take(recovered_groups).sum();
    let complete_end = expected
        .item_ends
        .iter()
        .copied()
        .filter(|end| *end <= at)
        .max()
        .unwrap_or(if at >= expected.header_len {
            expected.header_len
        } else {
            0
        });
    let trailing = at - complete_end;
    assert_eq!(read.end.trailing_bytes, trailing, "trailing bytes at {at}");
    assert_eq!(read.pages.len(), pages, "pages at {at}");
    assert!(
        read.pages.iter().all(|page| page.is_borrowed()),
        "a cut file's pages borrow the input, so no cut copies more than it holds, at {at}"
    );
    let found = found_records(&read);
    let records: usize = expected
        .records_in_group
        .iter()
        .take(recovered_groups)
        .sum();
    assert_eq!(found.len(), records, "records at {at}");
    for (record, expected_bytes) in found.iter().zip(expected.expected_records) {
        assert_eq!(&record.bytes, expected_bytes, "record bytes at {at}");
    }
    let complete_blobs = expected.blobs.iter().filter(|end| **end <= at).count();
    assert_eq!(
        read.end.unnamed_blobs,
        (complete_blobs - pages) as u64,
        "unnamed blobs at {at}"
    );
    let last_commit = expected
        .commits
        .iter()
        .copied()
        .filter(|end| *end <= at)
        .max();
    let state = match last_commit {
        _ if at == 0 => SegmentEndState::NoCommit,
        _ if trailing > 0 => SegmentEndState::Torn,
        None => SegmentEndState::NoCommit,
        Some(commit) if complete_end > commit => SegmentEndState::AfterCommit,
        Some(_) => SegmentEndState::AtValidCommit,
    };
    assert_eq!(read.end.state, state, "end state at {at}");
}

/// PurRDF commits after every 200 non-commit frames. A flush of 198 one-record
/// pages is 198 Blob frames, one Terms frame and one Quads frame, so the cadence commit lands
/// directly before the flush's own commit. The file reads whole and closes at a
/// valid commit.
#[test]
fn a_cadence_commit_directly_before_the_flush_commit_reads_whole() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let flush: Vec<Owned> = (0..198_u32)
        .map(|index| {
            let record = format!("record {index}\n");
            Owned::new(
                &format!("s{index}"),
                Format::Log,
                1000,
                &[record.as_bytes()],
            )
        })
        .collect();
    writer.append(&views(&flush)).unwrap();
    let closed = writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let (_, spans) = walk(&bytes);
    let kinds: Vec<Option<FrameType>> = spans.iter().map(|span| span.kind).collect();
    let commits = kinds
        .iter()
        .filter(|kind| **kind == Some(FrameType::Commit))
        .count();
    let (head, tail) = kinds.split_at(kinds.len() - 2);
    assert_eq!(
        tail,
        [Some(FrameType::Commit), Some(FrameType::Commit)],
        "two commits in a row end the file"
    );
    assert_eq!(commits, 2, "the cadence commit and the flush commit");
    assert_eq!(head.len(), 200, "200 non-commit frames precede them");
    assert!(
        head.iter().all(|kind| *kind != Some(FrameType::Commit)),
        "no commit before the cadence commit"
    );
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(read.end.state, SegmentEndState::AtValidCommit);
    assert_eq!(read.pages.len(), 198);
    assert_eq!(read.records(), 198);
    assert_eq!(read.end.unnamed_blobs, 0);
    assert_eq!(closed.bytes, bytes.len() as u64);
    assert_eq!(closed.pages, 198);
    assert_eq!(closed.records, 198);
}

/// `unnamed_blobs` counts distinct digests that no returned page names. A cut
/// after the Blob frames of a row group and before its Quads frame leaves two
/// pages of identical bytes and one other page unnamed: three Blob frames, two
/// digests.
#[test]
fn unnamed_blobs_counts_distinct_digests_when_pages_of_identical_bytes_are_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let flush = vec![
        Owned::new("a", Format::Log, 1000, &[b"same\n"]),
        Owned::new("b", Format::Log, 1000, &[b"same\n"]),
        Owned::new("c", Format::Log, 1000, &[b"other\n"]),
    ];
    writer.append(&views(&flush)).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let (_, spans) = walk(&bytes);
    let quads = spans
        .iter()
        .position(|span| span.kind == Some(FrameType::Quads))
        .expect("a Quads frame");
    let blobs = spans[..quads]
        .iter()
        .filter(|span| span.kind == Some(FrameType::Blob))
        .count();
    assert_eq!(
        blobs, 3,
        "one Blob frame per page, identical pages included"
    );
    let cut = &bytes[..spans[quads - 1].end];
    let read = read_segment(cut, SEQUENCE).unwrap();
    assert!(read.pages.is_empty());
    assert_eq!(read.end.unnamed_blobs, 2);
    assert_eq!(read.end.trailing_bytes, 0);
    assert_eq!(read.end.state, SegmentEndState::NoCommit);
}

/// A file holding parity frames, cut at the bytes around each parity frame and at
/// the end of the frame before it, reads as the row groups complete before the cut.
/// The stream profile owes parity only once a later ordinary frame follows a due
/// span, so a cut file is never refused for a parity frame it does not reach.
#[test]
fn a_file_holding_parity_cut_near_each_parity_frame_reads_as_its_prefix() {
    const FLUSHES: u64 = 200;
    const PAGES_PER_FLUSH: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let mut state = 7_u64;
    let mut expected: Vec<Vec<u8>> = Vec::new();
    for flush in 0..FLUSHES {
        let records: Vec<Vec<u8>> = (0..PAGES_PER_FLUSH)
            .map(|_| {
                (0..12_000)
                    .map(|_| splitmix64_next(&mut state).to_le_bytes()[0])
                    .collect()
            })
            .collect();
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let batch = Owned::new("p", Format::Opaque, 1000 + flush, &slices);
        writer.append(&views(std::slice::from_ref(&batch))).unwrap();
        expected.extend(records);
    }
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let (header_end, spans) = walk(&bytes);
    let mut cuts = Vec::new();
    let mut start = header_end;
    let mut parity_frames = 0;
    for span in &spans {
        if span.kind == Some(FrameType::Parity) {
            parity_frames += 1;
            let (first, last) = (start, span.end);
            cuts.extend([
                first - 1,
                first,
                first + 1,
                first + 2,
                first + (last - first) / 2,
                last - 2,
                last - 1,
                last,
                last + 1,
            ]);
        }
        start = span.end;
    }
    assert!(parity_frames >= 1, "the file holds a parity frame");
    assert!(
        spans
            .iter()
            .skip_while(|span| span.kind != Some(FrameType::Parity))
            .skip(1)
            .count()
            > 10,
        "many items follow the first parity frame"
    );
    let quads: Vec<usize> = spans
        .iter()
        .filter(|span| span.kind == Some(FrameType::Quads))
        .map(|span| span.end)
        .collect();
    cuts.sort_unstable();
    cuts.dedup();
    for at in cuts {
        let cut = &bytes[..at];
        let read =
            read_segment(cut, SEQUENCE).unwrap_or_else(|error| panic!("cut at {at}: {error:?}"));
        let groups = quads.iter().filter(|end| **end <= at).count();
        assert!(
            read.pages.iter().all(|page| page.is_borrowed()),
            "borrowed at {at}"
        );
        let found = found_records(&read);
        assert_eq!(found.len(), groups * PAGES_PER_FLUSH, "records at {at}");
        for (record, bytes) in found.iter().zip(&expected) {
            assert_eq!(&record.bytes, bytes, "record bytes at {at}");
        }
    }
}

/// The receipt time is admitted up to the last instant PurRDF's time value holds,
/// 9999-12-31T23:59:59.999Z, and refused above it as `INVALID_ARGUMENT` before any
/// write: the writer stays usable and the ordinals are unchanged.
#[test]
fn a_receipt_time_past_year_9999_is_refused_and_the_writer_stays_usable() {
    const LAST_MS: u64 = 253_402_300_799_999;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let last = vec![Owned::new("a", Format::Log, LAST_MS, &[b"last\n"])];
    writer.append(&views(&last)).unwrap();
    let (bytes, records) = (writer.bytes(), writer.records());
    for at in [LAST_MS + 1, u64::MAX] {
        let flush = vec![
            Owned::new("a", Format::Log, 1000, &[b"fine\n"]),
            Owned::new("a", Format::Log, at, &[b"late\n"]),
        ];
        let error = writer.append(&views(&flush)).unwrap_err();
        assert!(
            matches!(
                error,
                SegmentError::ReceiptTime {
                    batch: 1,
                    received_at_ms
                } if received_at_ms == at
            ),
            "{error:?}"
        );
        assert_eq!(Error::from(error).code, "INVALID_ARGUMENT");
        assert_eq!((writer.bytes(), writer.records()), (bytes, records));
    }
    let next = vec![Owned::new("a", Format::Log, 1000, &[b"next\n"])];
    let ranges = writer.append(&views(&next)).unwrap();
    assert_eq!(ranges, [Ordinal::new(1)..Ordinal::new(2)]);
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(read.greatest_received_ms, Some(LAST_MS));
    assert_eq!(read.records(), 2);
}

/// Source labels of any characters within the length bound encode and read back:
/// the receipt time is the one input that reaches an encoding failure.
#[test]
fn source_labels_of_any_characters_read_back() {
    let labels = [
        "\0".to_owned(),
        "line\nfeed \r\t\u{7f}\u{85}".to_owned(),
        "\"quoted\" <angle> \\ back".to_owned(),
        "\u{10ffff}\u{fffd}\u{200b}\u{202e}".to_owned(),
        "x".repeat(512),
        "\u{10ffff}".repeat(128),
    ];
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let flush: Vec<Owned> = labels
        .iter()
        .map(|label| Owned::new(label, Format::Log, 1000, &[b"x\n"]))
        .collect();
    writer.append(&views(&flush)).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    let mut found: Vec<&str> = read.pages.iter().map(|page| page.source.as_str()).collect();
    let mut expected: Vec<&str> = labels.iter().map(String::as_str).collect();
    found.sort_unstable();
    expected.sort_unstable();
    assert_eq!(found, expected);
}

/// The ingestion path parses a format label through `Format` and keeps its error:
/// each of the six labels is accepted and any other text is `INVALID_ARGUMENT` with
/// the established message.
#[test]
fn ingestion_accepts_the_six_labels_and_refuses_any_other_with_the_same_error() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), sparrow_test_support::storage_config!(Config)).unwrap();
    for format in Format::ALL {
        let request = format!("request-{format}");
        store
            .ingest(&request, "source", format.label(), b"{}\n", 1)
            .unwrap();
    }
    for label in ["binary", "JSON", ""] {
        let error = store
            .ingest("request-bad", "source", label, b"{}\n", 1)
            .unwrap_err();
        assert_eq!(error.code, "INVALID_ARGUMENT", "{label:?}");
        assert_eq!(
            error.message,
            "format must be jsonl, log, json, markdown, opaque, or syslog"
        );
    }
}

/// Write `flush` and return the closed file's bytes with the ordinals `append`
/// returned.
fn write_flushes(flushes: &[&[Owned]]) -> (Vec<u8>, Vec<Vec<Range<Ordinal>>>) {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let ranges = flushes
        .iter()
        .map(|flush| writer.append(&views(flush)).unwrap())
        .collect();
    writer.close().unwrap();
    (fs::read(segment_path(dir.path())).unwrap(), ranges)
}

/// A record over the page bound is a page of its own between pages of its
/// neighbours, a record of exactly the bound shares a page, and every record reads
/// back byte for byte.
#[test]
fn a_record_over_the_page_bound_is_a_page_alone_and_reads_back_exactly() {
    let (before, over, exact, after) = (
        vec![b'b'; 100],
        vec![b'o'; 1_048_577],
        vec![b'e'; 1_048_576],
        vec![b'a'; 100],
    );
    let flush = [
        Owned::new("big", Format::Opaque, 1, &[&before, &over, &after]),
        Owned::new("exact", Format::Opaque, 1, &[&exact, &after]),
    ];
    let (bytes, ranges) = write_flushes(&[&flush]);
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_ranges(&found_records(&read), &flush, &ranges[0]);
    let shapes: Vec<(String, u64, usize)> = read
        .pages
        .iter()
        .map(|page| {
            (
                page.source.to_string(),
                page.record_count(),
                page.bytes().len(),
            )
        })
        .collect();
    assert_eq!(
        shapes,
        [
            ("big".to_owned(), 1, 100),
            ("big".to_owned(), 1, 1_048_577),
            ("big".to_owned(), 1, 100),
            ("exact".to_owned(), 1, 1_048_576),
            ("exact".to_owned(), 1, 100),
        ],
        "a record that fills or passes the bound leaves no room for another"
    );
}

/// Identical records keep one occurrence each: within a batch, across batches of
/// one page, across sources and across flushes. Every occurrence has its own
/// ordinal and is read back, and each page keeps its own bytes.
#[test]
fn identical_records_keep_every_occurrence() {
    let first = [
        Owned::new("dup", Format::Log, 1, &[b"same\n", b"same\n", b"same\n"]),
        Owned::new("dup", Format::Log, 2, &[b"same\n"]),
        Owned::new("other", Format::Log, 1, &[b"same\n", b"same\n"]),
    ];
    let second = [Owned::new("dup", Format::Log, 3, &[b"same\n", b"same\n"])];
    let (bytes, ranges) = write_flushes(&[&first, &second]);
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    let found = found_records(&read);
    assert_eq!(found.len(), 8, "no occurrence is dropped");
    assert!(found.iter().all(|record| record.bytes == b"same\n"));
    assert_ranges(&found, &first, &ranges[0]);
    assert_ranges(&found, &second, &ranges[1]);
    let counts: Vec<(String, u64)> = read
        .pages
        .iter()
        .map(|page| (page.source.to_string(), page.record_count()))
        .collect();
    assert_eq!(
        counts,
        [
            ("dup".to_owned(), 4),
            ("other".to_owned(), 2),
            ("dup".to_owned(), 2)
        ]
    );
}

/// A record received earlier than the records already stored, in a later flush,
/// is a page of its own with its own receipt range and the ordinals that follow;
/// the earlier pages keep their ranges.
#[test]
fn a_late_record_in_a_later_flush_keeps_its_own_page_and_ranges() {
    let first = [Owned::new("host", Format::Log, 5_000, &[b"on time\n"])];
    let late = [Owned::new("host", Format::Log, 1_000, &[b"late\n"])];
    let later = [Owned::new("host", Format::Log, 6_000, &[b"after\n"])];
    let events = [900_000_000];
    let late = [late[0].view().with_source_times(&events)];
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    writer.append(&views(&first)).unwrap();
    let late_ranges = writer.append(&late).unwrap();
    writer.append(&views(&later)).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(segment_path(dir.path())).unwrap();
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(
        (late_ranges[0].start.get(), late_ranges[0].end.get()),
        (1, 2)
    );
    let pages: Vec<_> = read
        .pages
        .iter()
        .map(|page| {
            (
                page.first.get(),
                page.record_count(),
                (page.received_from_ms, page.received_to_ms),
                page.event_ms,
            )
        })
        .collect();
    assert_eq!(
        pages,
        [
            (0, 1, (5_000, 5_000), None),
            (1, 1, (1_000, 1_000), Some((900, 900))),
            (2, 1, (6_000, 6_000), None),
        ]
    );
    assert_eq!(
        (read.least_received_ms, read.greatest_received_ms),
        (Some(1_000), Some(6_000))
    );
    let found = found_records(&read);
    assert_eq!(found[1].bytes, b"late\n");
}

/// The shard write path emits envelope rows per page and no row per record: the
/// graph's statement count depends on the pages alone, however many records the
/// pages hold, and a row group is one `Quads` frame.
#[test]
fn pages_are_written_as_frames_with_no_rdf_statement_per_record() {
    // Each line is padded to 300 bytes, so the 5,000 lines exceed one page's bound.
    let lines: Vec<Vec<u8>> = (0..5_000_u32)
        .map(|n| format!("line {n:0>290}\n").into_bytes())
        .collect();
    let slices: Vec<&[u8]> = lines.iter().map(Vec::as_slice).collect();
    let few = [Owned::new("rows", Format::Log, 1, &slices[..10])];
    let many = [Owned::new("rows", Format::Log, 1, &slices)];
    let statements = |flush: &[Owned]| {
        let (bytes, _) = write_flushes(&[flush]);
        let read = read_segment(&bytes, SEQUENCE).unwrap();
        let Ok(ReadGraph::Second(graph)) = read_gts(&bytes, ReadCapacity::default()) else {
            panic!("a generation 2 graph");
        };
        (graph.rdf.lines().count(), read.pages.len(), read.records())
    };
    let (rows_few, pages_few, records_few) = statements(&few);
    let (rows_many, pages_many, records_many) = statements(&many);
    assert_eq!((records_few, records_many), (10, 5_000));
    assert!(pages_many > pages_few, "the larger flush needs more pages");
    // A line-framed page states seven rows: digest, source, format, two receipt
    // times, first ordinal and record count.
    assert_eq!(rows_few, 7 * pages_few);
    assert_eq!(rows_many, 7 * pages_many);
}
