// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The strict reader: each envelope rule has a failing input written with PurRDF's
//! writer, and a damaged file is refused or reads as a prefix, never as other
//! records.

use std::borrow::Cow;

use purrdf::gts::v2::{Line, RdfFold, SegmentWriter as Encoder, Term, TypedValue};
use sparrow_core::format::Format;
use sparrow_core::{
    Error, FramingFault, PageFault, RowFault, SegmentBatch, SegmentDamage, SegmentError,
    SegmentSequence, SegmentSource, SegmentStore, SegmentWriter, StoreConfig, SystemClock,
    read_segment,
};
use thin_rust_mix::splitmix64_next;

const SEQUENCE: SegmentSequence = SegmentSequence::new(42);
const STRING: &str = "http://www.w3.org/2001/XMLSchema#string";
const INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";
const VOCAB: &str = "urn:sparrow:vocab:";

/// The object of a forged row.
#[derive(Clone, Debug)]
enum Obj {
    /// The digest of the page's own blob.
    Digest,
    Octets(Vec<u8>),
    Unsigned(u64),
    Integer(i128),
    Time(i64, u32),
    Iri(String),
    Typed(String, String),
}

#[derive(Clone, Debug)]
struct Row {
    predicate: String,
    object: Obj,
    graph: Option<String>,
}

/// A page as the forged file states it: its subject, its blob if any, its rows.
#[derive(Clone, Debug)]
struct Page {
    subject: String,
    blob: Option<Vec<u8>>,
    rows: Vec<Row>,
}

/// A `sourceTimes` value: each time as eight bytes, little-endian.
fn times(values: &[i64]) -> Vec<u8> {
    values
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect()
}

fn subject(sequence: u64, number: u64) -> String {
    format!("urn:sparrow:page:{sequence:020}:{number:010}")
}

impl Page {
    /// A page that reads: one `log` page of source `src` received at ten seconds.
    fn standard(number: u64, first: u64, records: u64, blob: &[u8]) -> Self {
        let row = |predicate: &str, object: Obj| Row {
            predicate: format!("{VOCAB}{predicate}"),
            object,
            graph: None,
        };
        Self {
            subject: subject(SEQUENCE.get(), number),
            blob: Some(blob.to_vec()),
            rows: vec![
                row("digest", Obj::Digest),
                row("source", Obj::Typed("src".into(), STRING.into())),
                row("format", Obj::Iri(format!("{VOCAB}format:log"))),
                row("receivedFrom", Obj::Time(10, 0)),
                row("receivedTo", Obj::Time(10, 0)),
                row("first", Obj::Unsigned(first)),
                row("records", Obj::Unsigned(records)),
            ],
        }
    }

    fn lengths(self, lengths: &[u8]) -> Self {
        self.also("lengths", Obj::Octets(lengths.to_vec()))
    }

    fn without(mut self, predicate: &str) -> Self {
        let full = format!("{VOCAB}{predicate}");
        self.rows.retain(|row| row.predicate != full);
        self
    }

    fn with(self, predicate: &str, object: Obj) -> Self {
        self.without(predicate).also(predicate, object)
    }

    fn also(mut self, predicate: &str, object: Obj) -> Self {
        let predicate = if predicate.contains(':') {
            predicate.to_owned()
        } else {
            format!("{VOCAB}{predicate}")
        };
        self.rows.push(Row {
            predicate,
            object,
            graph: None,
        });
        self
    }
}

/// A segment file that PurRDF's stream writer produces for these pages: every
/// blob, one fold of the rows and a commit.
fn forge(pages: &[Page]) -> Vec<u8> {
    let mut writer = Encoder::new_live(Vec::new()).unwrap();
    let mut digests = Vec::new();
    for page in pages {
        digests.push(
            page.blob
                .as_ref()
                .map_or([0xAA; 32], |blob| writer.add_blob(blob, None).unwrap()),
        );
    }
    let mut fold = RdfFold::default();
    for (page, digest) in pages.iter().zip(digests) {
        let subject = fold
            .intern_term(Term::Iri(Cow::Borrowed(&page.subject)))
            .unwrap();
        for row in &page.rows {
            let predicate = fold
                .intern_term(Term::Iri(Cow::Borrowed(&row.predicate)))
                .unwrap();
            let object = match &row.object {
                Obj::Digest => fold.intern_literal_value(TypedValue::Octets(&digest)),
                Obj::Octets(bytes) => fold.intern_literal_value(TypedValue::Octets(bytes)),
                Obj::Unsigned(value) => fold.intern_literal_value(TypedValue::Unsigned(*value)),
                Obj::Integer(value) => fold.intern_literal_value(TypedValue::Integer(*value)),
                Obj::Time(seconds, nanoseconds) => fold.intern_literal_value(TypedValue::Time {
                    seconds: *seconds,
                    nanoseconds: *nanoseconds,
                }),
                Obj::Iri(iri) => fold.intern_term(Term::Iri(Cow::Borrowed(iri))),
                Obj::Typed(lexical, datatype) => {
                    let datatype = fold
                        .intern_term(Term::Iri(Cow::Borrowed(datatype)))
                        .unwrap();
                    fold.intern_term(Term::Typed {
                        lexical: Cow::Borrowed(lexical),
                        datatype,
                    })
                }
            }
            .unwrap();
            let graph = row
                .graph
                .as_ref()
                .map(|graph| fold.intern_term(Term::Iri(Cow::Borrowed(graph))).unwrap());
            fold.add_line(Line::Quad([subject, predicate, object], graph))
                .unwrap();
        }
    }
    writer.add_rdf(&fold).unwrap();
    writer.add_commit().unwrap();
    writer.into_inner()
}

fn damage_of(bytes: &[u8]) -> SegmentDamage {
    match read_segment(bytes, SEQUENCE) {
        Err(SegmentError::Damaged(damage)) => damage,
        Err(other) => panic!("not damage: {other:?}"),
        Ok(read) => panic!("read {} pages", read.pages.len()),
    }
}

fn two_pages() -> Vec<Page> {
    vec![
        Page::standard(0, 0, 2, b"a\nb\n"),
        Page::standard(1, 2, 1, b"c"),
    ]
}

fn page_fault(page: u64, fact: PageFault) -> SegmentDamage {
    SegmentDamage::Page { page, fact }
}

/// The file the cases below damage one rule at a time reads cleanly.
#[test]
fn the_forged_baseline_reads() {
    let bytes = forge(&two_pages());
    let read = read_segment(&bytes, SEQUENCE).unwrap();
    assert_eq!(read.records(), 3);
    assert_eq!(read.pages[0].source.as_str(), "src");
    assert_eq!(read.pages[0].format, Format::Log);
    assert_eq!(read.pages[0].received_from_ms, 10_000);
}

/// The reader names the page and the fact for each row outside the envelope, each
/// missing or repeated row, each object of the wrong kind and each page number or
/// ordinal that is not contiguous.
#[test]
fn each_envelope_rule_refuses_its_failing_input() {
    let first = || Page::standard(0, 0, 2, b"a\nb\n");
    let mut quad_in_graph = first();
    quad_in_graph.rows[0].graph = Some("urn:graph".into());
    let mut cases: Vec<(String, Vec<Page>, SegmentDamage)> = vec![
        (
            "a row in a named graph".into(),
            vec![quad_in_graph],
            SegmentDamage::Row(RowFault::NotDefaultGraphQuad),
        ),
        (
            "a predicate under the vocabulary that is unknown".into(),
            vec![first().also("extra", Obj::Unsigned(1))],
            SegmentDamage::Row(RowFault::UnknownPredicate),
        ),
        (
            "a predicate outside the vocabulary".into(),
            vec![first().also("urn:other:digest", Obj::Unsigned(1))],
            SegmentDamage::Row(RowFault::UnknownPredicate),
        ),
        (
            "a subject that is not a page".into(),
            vec![Page {
                subject: "urn:sparrow:page:nonsense".into(),
                ..first()
            }],
            SegmentDamage::Row(RowFault::SubjectNotPage),
        ),
        (
            "a page number written with too few digits".into(),
            vec![Page {
                subject: "urn:sparrow:page:00000000000000000042:0".into(),
                ..first()
            }],
            SegmentDamage::Row(RowFault::SubjectNotPage),
        ),
        (
            "a page of another sequence".into(),
            vec![Page {
                subject: subject(43, 0),
                ..first()
            }],
            page_fault(0, PageFault::OtherSequence { found: 43 }),
        ),
        (
            "a repeated records row".into(),
            vec![first().also("records", Obj::Unsigned(3))],
            page_fault(0, PageFault::RepeatedRow("records")),
        ),
        (
            "a repeated lengths row".into(),
            vec![
                first()
                    .lengths(&[2, 2])
                    .also("lengths", Obj::Octets(vec![1, 3])),
            ],
            page_fault(0, PageFault::RepeatedRow("lengths")),
        ),
        (
            "a page that is not numbered from zero".into(),
            vec![Page::standard(1, 0, 2, b"a\nb\n")],
            SegmentDamage::PageNumbers {
                expected: 0,
                found: 1,
            },
        ),
        (
            "a gap between page numbers".into(),
            vec![
                Page::standard(0, 0, 2, b"a\nb\n"),
                Page::standard(2, 2, 1, b"c"),
            ],
            SegmentDamage::PageNumbers {
                expected: 1,
                found: 2,
            },
        ),
        (
            "an ordinal that does not follow the page before".into(),
            vec![
                Page::standard(0, 0, 2, b"a\nb\n"),
                Page::standard(1, 5, 1, b"c"),
            ],
            page_fault(
                1,
                PageFault::Ordinal {
                    expected: 2,
                    found: 5,
                },
            ),
        ),
        (
            "an event range with no end".into(),
            vec![first().also("eventFrom", Obj::Time(5, 0))],
            page_fault(0, PageFault::MissingRow("eventTo")),
        ),
        (
            "an event range with no start".into(),
            vec![first().also("eventTo", Obj::Time(5, 0))],
            page_fault(0, PageFault::MissingRow("eventFrom")),
        ),
        (
            "an event range that ends before it starts".into(),
            vec![
                first()
                    .also("eventFrom", Obj::Time(5, 0))
                    .also("eventTo", Obj::Time(4, 0)),
            ],
            page_fault(0, PageFault::WrongObject("eventTo")),
        ),
        (
            "source times with no event range".into(),
            vec![first().also("sourceTimes", Obj::Octets(times(&[5_000_000, i64::MIN])))],
            page_fault(0, PageFault::MissingRow("eventFrom")),
        ),
        (
            "source times of the wrong length".into(),
            vec![
                first()
                    .also("eventFrom", Obj::Time(0, 5_000_000))
                    .also("eventTo", Obj::Time(0, 5_000_000))
                    .also("sourceTimes", Obj::Octets(vec![0; 7])),
            ],
            page_fault(0, PageFault::WrongObject("sourceTimes")),
        ),
        (
            "source times that disagree with the event range".into(),
            vec![
                first()
                    .also("eventFrom", Obj::Time(0, 6_000_000))
                    .also("eventTo", Obj::Time(0, 6_000_000))
                    .also("sourceTimes", Obj::Octets(times(&[5_999_999, i64::MIN]))),
            ],
            page_fault(0, PageFault::WrongObject("sourceTimes")),
        ),
        (
            "a source time before the epoch".into(),
            vec![
                first()
                    .also("eventFrom", Obj::Time(0, 0))
                    .also("eventTo", Obj::Time(0, 0))
                    .also("sourceTimes", Obj::Octets(times(&[-1, i64::MIN]))),
            ],
            page_fault(0, PageFault::WrongObject("sourceTimes")),
        ),
        (
            "a records count of zero".into(),
            vec![first().with("records", Obj::Unsigned(0))],
            page_fault(0, PageFault::NoRecords),
        ),
    ];
    for predicate in [
        "digest",
        "source",
        "format",
        "receivedFrom",
        "receivedTo",
        "first",
        "records",
    ] {
        let missing = page_fault(0, PageFault::MissingRow(predicate));
        cases.push((
            format!("a page with no {predicate} row"),
            vec![first().without(predicate)],
            missing,
        ));
    }
    let mut no_blob = first();
    no_blob.blob = None;
    cases.push((
        "a digest with no blob".into(),
        vec![no_blob],
        page_fault(0, PageFault::NoBlob),
    ));
    for (name, pages, expected) in cases {
        assert_eq!(damage_of(&forge(&pages)), expected, "{name}");
    }
}

/// An object of the wrong kind or value is refused for every predicate that takes
/// one.
#[test]
fn an_object_of_the_wrong_kind_is_refused_for_each_predicate() {
    let wrong = |predicate: &'static str, object: Obj| {
        (
            predicate,
            Page::standard(0, 0, 2, b"a\nb\n").with(predicate, object),
        )
    };
    let long_source = "s".repeat(513);
    let cases = [
        wrong("digest", Obj::Octets(vec![1; 31])),
        wrong("digest", Obj::Unsigned(7)),
        wrong("digest", Obj::Iri("urn:digest".into())),
        wrong("source", Obj::Iri("urn:source:src".into())),
        wrong("source", Obj::Typed("src".into(), INTEGER.into())),
        wrong("source", Obj::Typed(String::new(), STRING.into())),
        wrong("source", Obj::Typed(long_source, STRING.into())),
        wrong("format", Obj::Iri(format!("{VOCAB}format:binary"))),
        wrong("format", Obj::Iri(format!("{VOCAB}log"))),
        wrong("format", Obj::Typed("log".into(), STRING.into())),
        wrong("receivedFrom", Obj::Time(-1, 0)),
        wrong("receivedFrom", Obj::Time(10, 1)),
        wrong("receivedFrom", Obj::Time(10, 1_500_000)),
        wrong("receivedFrom", Obj::Unsigned(10)),
        wrong("receivedTo", Obj::Time(9, 0)),
        wrong("receivedTo", Obj::Unsigned(10)),
        wrong("first", Obj::Integer(0)),
        wrong("first", Obj::Octets(vec![0])),
        wrong("records", Obj::Integer(2)),
        wrong("records", Obj::Time(2, 0)),
    ];
    for (predicate, page) in cases {
        assert_eq!(
            damage_of(&forge(std::slice::from_ref(&page))),
            page_fault(0, PageFault::WrongObject(predicate)),
            "{predicate}: {:?}",
            page.rows.last().map(|row| &row.object)
        );
    }
    let lengths = Page::standard(0, 0, 2, b"ab").with("lengths", Obj::Unsigned(1));
    assert_eq!(
        damage_of(&forge(&[lengths])),
        page_fault(0, PageFault::WrongObject("lengths"))
    );
}

/// Every framing rule refuses its failing input and admits its passing form.
#[test]
fn each_framing_rule_refuses_its_failing_input_and_admits_its_form() {
    use FramingFault::{
        LengthsCount, LengthsNotShortest, LengthsOnShortPage, LengthsSum, LengthsTrailing,
        LinesCount, LinesUnterminated,
    };
    let refused = [
        (
            Page::standard(0, 0, 1, b"ab").lengths(&[2]),
            LengthsOnShortPage,
        ),
        (
            Page::standard(0, 0, 3, b"abc").lengths(&[1, 2]),
            LengthsCount,
        ),
        (
            Page::standard(0, 0, 2, b"ab").lengths(&[0x81, 0x00, 1]),
            LengthsNotShortest,
        ),
        (
            Page::standard(0, 0, 2, b"ab").lengths(&[1, 1, 9]),
            LengthsTrailing,
        ),
        (
            Page::standard(0, 0, 2, b"ab").lengths(&[1, 2]),
            LengthsSum { sum: 3, blob: 2 },
        ),
        (Page::standard(0, 0, 2, b"a\nb"), LinesUnterminated),
        (Page::standard(0, 0, 2, b""), LinesUnterminated),
        (
            Page::standard(0, 0, 2, b"a\nb\nc\n"),
            LinesCount {
                found: 3,
                records: 2,
            },
        ),
        (
            Page::standard(0, 0, 3, b"a\nb\n"),
            LinesCount {
                found: 2,
                records: 3,
            },
        ),
    ];
    for (page, fault) in refused {
        assert_eq!(
            damage_of(&forge(&[page])),
            page_fault(0, PageFault::Framing(fault)),
            "{fault:?}"
        );
    }
    let admitted: [(Page, Vec<&[u8]>); 5] = [
        (Page::standard(0, 0, 1, b"a\nb\nc"), vec![b"a\nb\nc"]),
        (Page::standard(0, 0, 1, b""), vec![b""]),
        (Page::standard(0, 0, 2, b"a\nb\n"), vec![b"a\n", b"b\n"]),
        (
            Page::standard(0, 0, 2, b"ab").lengths(&[1, 1]),
            vec![b"a", b"b"],
        ),
        (
            Page::standard(0, 0, 3, b"abc").lengths(&[0, 3, 0]),
            vec![b"", b"abc", b""],
        ),
    ];
    for (page, records) in admitted {
        let bytes = forge(&[page]);
        let read = read_segment(&bytes, SEQUENCE).unwrap();
        let found: Vec<&[u8]> = read.pages[0].records().collect();
        assert_eq!(found, records);
    }
}

/// Two segments in one file are refused: a file holds one segment.
#[test]
fn a_file_of_two_segments_is_refused() {
    let one = forge(&two_pages());
    let both = [one.clone(), one].concat();
    assert_eq!(damage_of(&both), SegmentDamage::Segments { count: 2 });
}

/// A file that is not a prefix of the header and shorter than it is damaged.
#[test]
fn short_content_that_is_not_a_header_prefix_is_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    writer.close().unwrap();
    let header = std::fs::read(dir.path().join(SEQUENCE.file_name())).unwrap();
    let mut wrong = header[..header.len() - 1].to_vec();
    wrong[0] ^= 0xFF;
    assert_eq!(
        damage_of(&wrong),
        SegmentDamage::ShortFile {
            length: header.len() - 1
        }
    );
    assert_eq!(
        Error::from(read_segment(&wrong, SEQUENCE).unwrap_err()).code,
        "EVIDENCE_UNAVAILABLE"
    );
    for cut in 0..header.len() {
        let read = read_segment(&header[..cut], SEQUENCE).unwrap();
        assert!(read.pages.is_empty());
        assert_eq!(
            read.end.trailing_bytes, cut,
            "a cut header is all trailing bytes"
        );
    }
}

/// A changed byte anywhere in a written file either fails the read or reads as a
/// prefix of the records written, with the loss reported: it never reads as other
/// records.
#[test]
fn a_changed_byte_never_reads_as_other_records() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SegmentWriter::create(dir.path(), SEQUENCE).unwrap();
    let source = SegmentSource::new("s").unwrap();
    let records: Vec<Vec<u8>> = (0..6)
        .map(|n| format!("record {n}\n").into_bytes())
        .collect();
    let (bytes_a, ends_a) = (records[..3].concat(), [9, 18, 27]);
    let (bytes_b, ends_b) = (records[3..].concat(), [9, 18, 27]);
    for (at, bytes, ends) in [(1, &bytes_a, &ends_a), (2, &bytes_b, &ends_b)] {
        let batch = SegmentBatch::new(&source, Format::Log, at, bytes, ends);
        writer.append(&[batch]).unwrap();
    }
    writer.close().unwrap();
    let original = std::fs::read(dir.path().join(SEQUENCE.file_name())).unwrap();
    let (mut failed, mut left_out, mut undelimitable, mut unreadable) = (0_usize, 0, 0, 0);
    for position in 0..original.len() {
        let mut changed = original.clone();
        changed[position] ^= 0x01;
        match read_segment(&changed, SEQUENCE) {
            Err(error) => {
                failed += 1;
                match error {
                    SegmentError::Damaged(SegmentDamage::LeftOut { .. }) => left_out += 1,
                    SegmentError::Damaged(SegmentDamage::EndState { .. }) => undelimitable += 1,
                    SegmentError::Unreadable { .. } => unreadable += 1,
                    other => panic!("byte {position}: {other:?}"),
                }
            }
            Ok(read) => {
                let found: Vec<Vec<u8>> = read
                    .pages
                    .iter()
                    .flat_map(|page| page.records().map(<[u8]>::to_vec))
                    .collect();
                assert_eq!(found, records[..found.len()], "byte {position}");
                if found.len() < records.len() {
                    assert!(
                        read.end.trailing_bytes > 0 || read.end.unnamed_blobs > 0,
                        "byte {position}"
                    );
                }
            }
        }
    }
    assert!(
        failed > original.len() / 2,
        "{failed} of {} changes failed",
        original.len()
    );
    // The changes reach the reader's findings of left-out items, an undelimitable
    // end and a file PurRDF cannot open.
    assert!(left_out > 0 && undelimitable > 0 && unreadable > 0);
}

/// A changed byte in a parity frame fails the stream profile check, and the reader
/// refuses the file although every record is intact. So do a search and a start.
#[test]
fn a_changed_byte_in_a_parity_frame_fails_the_profile_check() {
    let dir = tempfile::tempdir().unwrap();
    write_a_record_and_its_parity(dir.path());
    let path = dir.path().join(SEQUENCE.file_name());
    let mut bytes = std::fs::read(&path).unwrap();
    assert!(read_segment(&bytes, SEQUENCE).is_ok());
    let store = SegmentStore::open(
        dir.path(),
        StoreConfig::default(),
        std::sync::Arc::new(SystemClock),
    )
    .unwrap();
    let search = || {
        store.scan_located(
            None,
            (&(0..u64::MAX), None),
            &sparrow_core::ArchiveAccess::NotConfigured,
            |_| false,
            || Ok(()),
            |_, _, _| std::ops::ControlFlow::Continue(()),
        )
    };
    assert!(search().unwrap().damaged.is_empty());
    // A record over 4 MiB makes the writer emit parity after it; the file's last
    // 100 kB lie inside that parity.
    let position = bytes.len() - 100_000;
    bytes[position] ^= 0x01;
    assert_eq!(
        damage_of(&bytes),
        SegmentDamage::ProfileViolations { count: 1 }
    );
    // A search that selects no page refuses the file too.
    std::fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        search().unwrap().damaged[..],
        [sparrow_core::DamagedSegment {
            fault: sparrow_core::SegmentFault::Failed(_),
            ..
        }]
    ));
    drop(store);
    refused_start(dir.path(), &bytes, "profile");
}

/// A frame whose damaged length claims the bytes after it reads as a cut file until the parity
/// frame behind it is found. A start refuses the file and leaves it as it is; a recovery of a
/// torn tail would drop the record.
#[test]
fn a_damaged_length_before_a_parity_frame_refuses_the_start() {
    let dir = tempfile::tempdir().unwrap();
    write_a_record_and_its_parity(dir.path());
    let path = dir.path().join(SEQUENCE.file_name());
    let mut bytes = std::fs::read(&path).unwrap();
    // The head of the byte string that holds the record's 5,000,000 bytes.
    let head = [0x5a, 0x00, 0x4c, 0x4b, 0x40];
    let at = bytes.windows(5).position(|window| window == head).unwrap();
    bytes[at + 1] = 0x01;
    assert_eq!(
        damage_of(&bytes),
        SegmentDamage::ParityRecovered { count: 1 }
    );
    std::fs::write(&path, &bytes).unwrap();
    refused_start(dir.path(), &bytes, "parity");
}

/// Write a segment of one record over 4 MiB, after which the writer emits parity.
fn write_a_record_and_its_parity(dir: &std::path::Path) {
    let mut writer = SegmentWriter::create(dir, SEQUENCE).unwrap();
    let source = SegmentSource::new("s").unwrap();
    // Bytes that compression does not shrink, so the record's frame and the parity
    // after it keep their size.
    let mut state = 1_u64;
    let record: Vec<u8> = std::iter::repeat_with(|| splitmix64_next(&mut state).to_le_bytes())
        .flatten()
        .take(5_000_000)
        .collect();
    let ends = [record.len()];
    let batch = SegmentBatch::new(&source, Format::Opaque, 1, &record, &ends);
    writer.append(&[batch]).unwrap();
    writer.close().unwrap();
}

/// Require that a store does not open on its newest segment `bytes`, for a reason that names
/// `cause`, and leaves the file as it is.
fn refused_start(dir: &std::path::Path, bytes: &[u8], cause: &str) {
    let refused = SegmentStore::open(
        dir,
        StoreConfig::default(),
        std::sync::Arc::new(SystemClock),
    )
    .expect_err("the store does not open");
    assert_eq!(refused.code, "EVIDENCE_UNAVAILABLE");
    assert!(refused.message.contains(cause), "{}", refused.message);
    let kept = std::fs::read(dir.join(SEQUENCE.file_name())).unwrap();
    assert!(kept == bytes, "the file is unchanged");
}
