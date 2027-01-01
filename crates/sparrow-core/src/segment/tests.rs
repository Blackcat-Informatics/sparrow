// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The writer over a sink whose write or sync fails on request: a write error
//! fails the writer and cuts the flush back, a sync error fails it without cutting
//! anything back and names what is of unknown durability.

use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
};

use super::{
    CutBack, SegmentBatch, SegmentDamage, SegmentEndState, SegmentError, SegmentPosition,
    SegmentSequence, SegmentSource, SegmentWriter,
    fault::{Faults, WRITE_ALL_THEN_ERROR, WRITE_HALF, WRITE_OK, WRITE_REFUSED, faulty_writer},
    read,
};
use crate::{Error, format::Format};

const SEQUENCE: SegmentSequence = SegmentSequence::new(9);

/// A writer over a faulty sink and the file it writes.
fn writer_in(dir: &Path) -> (SegmentWriter, Arc<Faults>) {
    faulty_writer(dir, SEQUENCE).expect("a writer over a new file")
}

/// Append one batch of line records received at `at`.
fn append(writer: &mut SegmentWriter, at: u64, lines: &[&str]) -> Result<(), SegmentError> {
    let source = SegmentSource::new("unit").expect("a valid source");
    let mut bytes = Vec::new();
    let mut ends = Vec::new();
    for line in lines {
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        ends.push(bytes.len());
    }
    writer
        .append(&[SegmentBatch::new(&source, Format::Log, at, &bytes, &ends)])
        .map(drop)
}

fn file_bytes(dir: &Path) -> Vec<u8> {
    std::fs::read(dir.join(SEQUENCE.file_name())).expect("the file")
}

/// The records a read of the file returns, as text.
fn records_in(dir: &Path) -> Vec<String> {
    let bytes = file_bytes(dir);
    let read = read(&bytes, SEQUENCE).expect("the file reads");
    read.pages
        .iter()
        .flat_map(|page| page.records())
        .map(|record| String::from_utf8_lossy(record).trim_end().to_owned())
        .collect()
}

/// INVARIANT: after a sink error the writer is failed, the flush is cut back out of
/// the file, later appends write nothing and return the first failure's class, and
/// the file reads back as the flushes before the failure.
#[test]
fn a_write_error_fails_the_writer_and_the_file_reads_as_the_flushes_before_it() {
    for fault in [WRITE_REFUSED, WRITE_HALF] {
        let dir = tempfile::tempdir().expect("a directory");
        let (mut writer, faults) = writer_in(dir.path());
        append(&mut writer, 1, &["alpha", "beta"]).expect("a healthy flush");
        let good = writer.bytes();
        faults.write.store(fault, Ordering::SeqCst);
        let error = append(&mut writer, 2, &["gamma", "delta"]).expect_err("the write fails");
        assert!(
            matches!(
                &error,
                SegmentError::Write {
                    cut: CutBack::Restored,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            file_bytes(dir.path()).len() as u64,
            good,
            "the flush is cut back"
        );
        assert_eq!(records_in(dir.path()), ["alpha", "beta"]);
        let mapped = Error::from(error);
        assert_eq!(mapped.code, "STORAGE_PRESSURE");
        assert!(mapped.is_retryable());

        faults.write.store(WRITE_OK, Ordering::SeqCst);
        let writes = faults.writes.load(Ordering::SeqCst);
        for _ in 0..2 {
            let again = append(&mut writer, 3, &["epsilon"]).expect_err("the writer stays failed");
            assert!(matches!(again, SegmentError::Write { .. }));
        }
        assert_eq!(
            faults.writes.load(Ordering::SeqCst),
            writes,
            "a failed writer writes nothing"
        );
        assert_eq!((writer.bytes(), writer.records()), (good, 2));
        assert!(writer.sync_handle().expect("a handle").sync().is_err());

        let failure = writer
            .close()
            .expect_err("a failed writer closes with its failure");
        assert!(matches!(failure.error, SegmentError::Write { .. }));
        assert_eq!(
            (
                failure.written.records,
                failure.written.pages,
                failure.written.bytes
            ),
            (2, 1, good)
        );
        assert_eq!(
            failure.covered,
            SegmentPosition {
                bytes: good,
                records: 2
            }
        );
        assert_eq!(records_in(dir.path()), ["alpha", "beta"]);
    }
}

/// INVARIANT: a write that cannot be cut back says so in its error, and the file
/// may then hold the failed flush, which a later read returns.
#[test]
fn a_write_that_cannot_be_cut_back_says_so() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha"]).expect("a healthy flush");
    faults.write.store(WRITE_ALL_THEN_ERROR, Ordering::SeqCst);
    faults.set_len.store(true, Ordering::SeqCst);
    let error = append(&mut writer, 2, &["beta"]).expect_err("the write fails");
    assert!(
        matches!(
            &error,
            SegmentError::Write {
                cut: CutBack::Failed(_),
                ..
            }
        ),
        "{error:?}"
    );
    let mapped = Error::from(error);
    assert_eq!(mapped.code, "STORAGE_PRESSURE");
    assert!(
        mapped.message.contains("could not be cut back"),
        "{}",
        mapped.message
    );
    assert!(
        mapped.message.contains("set_len refused"),
        "{}",
        mapped.message
    );
    assert_eq!(records_in(dir.path()), ["alpha", "beta"]);
}

/// INVARIANT: a successful sync covers the written counts, a failed sync cuts
/// nothing back, fails the next append and reports the covered count and the count
/// written since, and a later successful sync does not change that.
#[test]
fn a_failed_sync_fails_the_next_append_and_counts_the_unknown_records() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, faults) = writer_in(dir.path());
    let handle = writer.sync_handle().expect("a handle");
    append(&mut writer, 1, &["alpha", "beta"]).expect("a healthy flush");
    let covered = handle.sync().expect("a healthy sync");
    assert_eq!(
        covered,
        SegmentPosition {
            bytes: writer.bytes(),
            records: 2
        }
    );
    append(&mut writer, 2, &["gamma", "delta", "epsilon"]).expect("a healthy flush");
    let written = writer.bytes();

    faults.sync_data.store(true, Ordering::SeqCst);
    let error = handle.sync().expect_err("the sync fails");
    let SegmentError::Sync { report, .. } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(report.covered, covered);
    assert_eq!(report.unknown_records, 3);
    assert_eq!(error.unknown_records(), Some(3));
    assert_eq!(
        file_bytes(dir.path()).len() as u64,
        written,
        "nothing is cut back"
    );
    let mapped = Error::from(error);
    assert_eq!(mapped.code, "STORAGE_PRESSURE");
    assert!(mapped.is_retryable());

    faults.sync_data.store(false, Ordering::SeqCst);
    let writes = faults.writes.load(Ordering::SeqCst);
    let next = append(&mut writer, 3, &["zeta"]).expect_err("the next append fails");
    assert_eq!(next.unknown_records(), Some(3));
    assert_eq!(
        faults.writes.load(Ordering::SeqCst),
        writes,
        "the failed writer writes nothing"
    );
    let again = handle
        .sync()
        .expect_err("a later sync does not clear the failure");
    assert_eq!(
        again.unknown_records(),
        Some(3),
        "a later sync counts the unknown records too"
    );

    let failure = writer.close().expect_err("close reports the sync failure");
    assert_eq!(failure.error.unknown_records(), Some(3));
    assert_eq!(
        (failure.written.records, failure.written.bytes),
        (5, written)
    );
    assert_eq!(
        failure.covered, covered,
        "the difference is not claimed durable"
    );
    drop(handle);
    assert_eq!(records_in(dir.path()).len(), 5);
}

/// INVARIANT: a `sync_all` that fails inside `close` on a healthy writer is a failed
/// sync with the same report.
#[test]
fn a_sync_all_that_fails_in_close_is_a_failed_sync() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, faults) = writer_in(dir.path());
    let header = SegmentPosition {
        bytes: writer.bytes(),
        records: 0,
    };
    append(&mut writer, 1, &["alpha", "beta"]).expect("a healthy flush");
    faults.sync_all.store(true, Ordering::SeqCst);
    let failure = writer.close().expect_err("the sync_all fails");
    let SegmentError::Sync { report, .. } = &failure.error else {
        panic!("{:?}", failure.error)
    };
    assert_eq!((report.covered, report.unknown_records), (header, 2));
    assert_eq!(failure.written.records, 2);
    assert_eq!(failure.covered, header);
}

/// INVARIANT: the records of unknown durability are the written records past the
/// covered ones when the failure is handed out, so a flush that completes after a
/// sync failed is counted in what the next append and `close` return.
#[test]
fn a_flush_completing_after_a_failed_sync_is_counted_as_unknown() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, faults) = writer_in(dir.path());
    let handle = writer.sync_handle().expect("a handle");
    append(&mut writer, 1, &["a", "b"]).expect("a healthy flush");
    let covered = handle.sync().expect("a healthy sync");
    append(&mut writer, 2, &["c", "d", "e"]).expect("a healthy flush");

    let during = Arc::clone(&faults);
    faults.on_write.set(move || {
        during.sync_data.store(true, Ordering::SeqCst);
        let error = handle.sync().expect_err("the sync fails inside the write");
        assert_eq!(error.unknown_records(), Some(3));
    });
    append(&mut writer, 3, &["f", "g", "h", "i"]).expect("the in-flight flush completes");
    assert_eq!(writer.records(), 9);

    let next = append(&mut writer, 4, &["j"]).expect_err("the next append fails");
    assert_eq!(next.unknown_records(), Some(7));
    let failure = writer.close().expect_err("close reports the failure");
    assert_eq!(failure.error.unknown_records(), Some(7));
    assert_eq!(failure.written.records, 9);
    assert_eq!(failure.covered, covered);
}

/// INVARIANT: a sync that fails while a write failure already stands is not the
/// failure handed out, and `close` still does not claim the records past the last
/// successful sync durable, although its own sync succeeds.
#[test]
fn close_claims_nothing_past_a_failed_sync_hidden_by_a_write_failure() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, faults) = writer_in(dir.path());
    let handle = writer.sync_handle().expect("a handle");
    append(&mut writer, 1, &["a", "b"]).expect("a healthy flush");
    let covered = handle.sync().expect("a healthy sync");
    append(&mut writer, 2, &["c", "d", "e"]).expect("a healthy flush");

    // The write fails while the handle's sync is in flight, then the sync fails. The
    // sync runs on its own thread: the writer stays on this one.
    let (in_flight, flying) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    faults.write.store(WRITE_REFUSED, Ordering::SeqCst);
    faults.sync_data.store(true, Ordering::SeqCst);
    faults.on_sync_data.set(move || {
        in_flight.send(()).expect("the test listens");
        released.recv().expect("the test releases the sync");
    });
    let syncing = thread::spawn(move || handle.sync());
    flying.recv().expect("the sync is in flight");
    let error = append(&mut writer, 3, &["f"]).expect_err("the write fails");
    assert!(matches!(error, SegmentError::Write { .. }));
    release.send(()).expect("the sync waits");
    let error = syncing
        .join()
        .expect("the sync thread")
        .expect_err("the sync fails");
    assert!(
        matches!(error, SegmentError::Write { .. }),
        "the first failure stands: {error:?}"
    );

    faults.sync_data.store(false, Ordering::SeqCst);
    let failure = writer.close().expect_err("close reports the write failure");
    assert!(matches!(failure.error, SegmentError::Write { .. }));
    assert_eq!(failure.written.records, 5);
    assert_eq!(
        failure.covered, covered,
        "the difference is not claimed durable"
    );
}

/// INVARIANT: the syncs of one segment take turns. `close` waits for the handle's
/// sync in flight, so it sees that sync fail and does not claim the records past
/// the last successful sync durable.
#[test]
fn close_waits_for_the_sync_in_flight_and_reports_its_failure() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, faults) = writer_in(dir.path());
    let handle = writer.sync_handle().expect("a handle");
    append(&mut writer, 1, &["a", "b"]).expect("a healthy flush");
    let covered = handle.sync().expect("a healthy sync");
    append(&mut writer, 2, &["c", "d", "e"]).expect("a healthy flush");

    // The handle's sync stops inside `sync_data` until the test releases it.
    let (in_flight, flying) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    faults.sync_data.store(true, Ordering::SeqCst);
    faults.on_sync_data.set(move || {
        in_flight.send(()).expect("the test listens");
        released.recv().expect("the test releases the sync");
    });
    let syncing = thread::spawn(move || handle.sync());
    flying.recv().expect("the sync is in flight");

    // The releaser frees the sync only once told that `close` is about to run, and
    // records that it did so first. `close`, on this thread, can return only after the
    // release, so it must see the flag set.
    let (go, going) = mpsc::channel::<()>();
    let freed = Arc::new(AtomicBool::new(false));
    let releaser = thread::spawn({
        let freed = Arc::clone(&freed);
        move || {
            going.recv().expect("the test starts the close");
            freed.store(true, Ordering::SeqCst);
            release.send(()).expect("the sync waits");
        }
    });
    go.send(()).expect("the releaser listens");
    let failure = writer.close().expect_err("close reports the sync failure");
    assert!(
        freed.load(Ordering::SeqCst),
        "close returned before the sync in flight was released"
    );
    releaser.join().expect("the release thread");
    let error = syncing
        .join()
        .expect("the sync thread")
        .expect_err("the sync fails");
    assert_eq!(error.unknown_records(), Some(3));
    assert!(matches!(failure.error, SegmentError::Sync { .. }));
    assert_eq!(failure.error.unknown_records(), Some(3));
    assert_eq!(failure.written.records, 5);
    assert_eq!(
        failure.covered, covered,
        "the difference is not claimed durable"
    );
}

/// INVARIANT: a page's blob is stored compressed, and the segment reads back to the
/// records that were appended.
#[test]
fn a_page_of_repeating_records_is_stored_compressed_and_reads_back() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    let line = "2026-12-17T00:00:00Z level=info msg=\"request served\" path=/health status=200";
    let lines = vec![line; 100];
    append(&mut writer, 1, &lines).expect("a flush");
    writer.close().expect("the segment closes");
    let bytes = file_bytes(dir.path());
    let raw = (line.len() + 1) * lines.len();
    assert!(
        bytes.len() < raw / 2,
        "{} stored bytes for {raw} record bytes",
        bytes.len()
    );
    assert_eq!(records_of(&bytes), vec![line.to_owned(); 100]);
}

/// INVARIANT: pages with the same bytes have the same digest, and each of them reads back whole,
/// whichever is read last.
#[test]
fn pages_that_share_a_blob_each_read_back() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    for (at, lines) in [(1, ["same"]), (2, ["other"]), (3, ["same"])] {
        append(&mut writer, at, &lines).expect("a healthy flush");
    }
    writer.close().expect("a clean close");
    let bytes = file_bytes(dir.path());
    let read = read(&bytes, SEQUENCE).expect("the file reads");
    assert_eq!(read.pages.len(), 3);
    assert_eq!(read.end.unnamed_blobs, 0);
    assert_eq!(records_in(dir.path()), ["same", "other", "same"]);
}

/// INVARIANT: a scan that selects every page answers as the whole read does for a segment with any
/// one byte changed and for a segment cut at any byte: the same pages, or a refusal by both.
#[test]
fn a_scan_of_every_page_agrees_with_the_whole_read_on_any_damage() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["first", "second"]).expect("a healthy flush");
    append(&mut writer, 2, &["third"]).expect("a healthy flush");
    writer.close().expect("a clean close");
    let bytes = file_bytes(dir.path());

    let scanned = |bytes: &[u8]| -> Option<Vec<(u64, Vec<u8>)>> {
        let (envelopes, blobs) = super::scan::open(bytes, SEQUENCE).ok()?;
        (0_u64..)
            .zip(envelopes)
            .map(|(number, envelope)| {
                let page = blobs.page(number, envelope).ok()?;
                Some((page.first.get(), page.bytes().to_vec()))
            })
            .collect()
    };
    let whole = |bytes: &[u8]| -> Option<Vec<(u64, Vec<u8>)>> {
        let read = read(bytes, SEQUENCE).ok()?;
        let pages = read.pages.iter();
        Some(
            pages
                .map(|page| (page.first.get(), page.bytes().to_vec()))
                .collect(),
        )
    };
    assert_eq!(scanned(&bytes).expect("the segment scans").len(), 2);
    for at in 0..bytes.len() {
        assert_eq!(scanned(&bytes[..at]), whole(&bytes[..at]), "cut at {at}");
        for change in [0x01, 0x80, 0xff] {
            let mut changed = bytes.clone();
            changed[at] ^= change;
            assert_eq!(
                scanned(&changed),
                whole(&changed),
                "byte {at} changed by {change:#x}"
            );
        }
    }
}

/// INVARIANT: the check of a segment gives what the whole read gives for a segment with any one
/// byte changed and for a segment cut at any byte: the same pages, records, trailing bytes and
/// unnamed blobs, or the same refusal. A whole or cut segment is checked page by page, without the
/// whole read.
#[test]
fn the_paged_check_agrees_with_the_whole_read_on_any_damage() {
    check_agrees_on_any_damage(&[&["first", "second"], &["third"]], 3);
}

/// INVARIANT: damage in one of two copies of a page is refused, although rows can be read from the
/// other copy.
#[test]
fn the_paged_check_refuses_damage_in_a_repeated_page() {
    check_agrees_on_any_damage(&[&["same"], &["same"]], 2);
}

/// Compare the check with the whole read for every cut and every changed byte of a segment of
/// `flushes`, which holds `records` records.
fn check_agrees_on_any_damage(flushes: &[&[&str]], records: u64) {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    for (at, lines) in (1..).zip(flushes) {
        append(&mut writer, at, lines).expect("a healthy flush");
    }
    writer.close().expect("a clean close");
    let bytes = file_bytes(dir.path());

    let header = super::reader::HEADERS[1].len();
    assert_eq!(
        checked(&bytes).expect("the segment is sound").records,
        records
    );
    for at in 0..=bytes.len() {
        let cut = &bytes[..at];
        assert_eq!(checked(cut), read_whole(cut), "cut at {at}");
        let mut grown = cut.to_vec();
        grown.resize(at + 64, 0);
        assert_eq!(checked(&grown), read_whole(&grown), "zero bytes from {at}");
        if at >= header {
            assert!(
                super::scan::is_paged(cut, SEQUENCE),
                "cut at {at} needs the whole read"
            );
        }
    }
    for at in 0..bytes.len() {
        for change in [0x01, 0x02, 0x80, 0xff] {
            let mut changed = bytes.clone();
            changed[at] ^= change;
            if at < header {
                let header = &changed[..header];
                assert_eq!(checked(header), read_whole(header), "header byte {at}");
            }
            assert_eq!(
                checked(&changed),
                read_whole(&changed),
                "byte {at} changed by {change:#x}"
            );
        }
    }
}

/// INVARIANT: a segment long enough to hold a parity frame is checked page by page, whole and cut,
/// and a changed byte of the parity frame gives what the whole read gives.
#[test]
fn a_segment_with_a_parity_frame_is_checked_page_by_page() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    // Text that compression cannot bring below the 4 MiB after which the writer emits parity.
    let mut state = 1_u64;
    let text = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        format!("{state:016x}")
    })
    .take(600_000)
    .collect::<String>();
    append(&mut writer, 1, &[&text]).expect("a healthy flush");
    append(&mut writer, 2, &["last"]).expect("a healthy flush");
    writer.close().expect("a clean close");
    let bytes = file_bytes(dir.path());
    assert!(bytes.len() > 4 << 20, "{} bytes", bytes.len());
    for part in [&bytes[..], &bytes[..bytes.len() - 5]] {
        assert!(
            super::scan::is_paged(part, SEQUENCE),
            "{} bytes",
            part.len()
        );
        assert_eq!(checked(part), read_whole(part), "{} bytes", part.len());
    }
    let mut parity = None;
    let length = u64::try_from(bytes.len()).expect("a length");
    super::scan::frames(
        &mut std::io::Cursor::new(&bytes),
        length,
        |kind, range, _| {
            if kind == purrdf::gts::v2::FrameType::Parity {
                parity.get_or_insert(range);
            }
        },
    )
    .expect("a slice reads")
    .expect("the segment is sound");
    let parity = parity.expect("a parity frame");
    // The fields before the payload, a few bytes of the payload, and the fields behind it.
    let fields = (parity.start..parity.start + 60).step_by(3);
    let payload = parity.clone().step_by(parity.len() / 8);
    let behind = (parity.end - 40..parity.end).step_by(3);
    let mut changed = bytes;
    for at in fields.chain(payload).chain(behind) {
        changed[at] ^= 0x01;
        assert_eq!(checked(&changed), read_whole(&changed), "parity byte {at}");
        changed[at] ^= 0x01;
    }
}

/// What the whole read of `bytes` gives, in the form of the paged check.
fn read_whole(bytes: &[u8]) -> Result<super::scan::Checked, String> {
    read(bytes, SEQUENCE)
        .map(|segment| super::scan::Checked {
            file_bytes: u64::try_from(bytes.len()).expect("a length"),
            pages: segment.pages.len(),
            records: segment.records(),
            least_received_ms: segment.least_received_ms,
            greatest_received_ms: segment.greatest_received_ms,
            trailing_bytes: segment.end.trailing_bytes,
            unnamed_blobs: segment.end.unnamed_blobs,
        })
        .map_err(|error| error.to_string())
}

/// What the paged check of `bytes` gives.
fn checked(bytes: &[u8]) -> Result<super::scan::Checked, String> {
    super::scan::check(&mut std::io::Cursor::new(bytes), SEQUENCE).map_err(|error| match error {
        super::scan::CheckError::Refused(error) => error.to_string(),
        super::scan::CheckError::Read(error) => panic!("a slice reads: {error}"),
    })
}

/// What the recovery of a file that holds `bytes` keeps and drops. INVARIANT: where the recovery
/// that holds one frame at a time decides, the recovery that holds the file decides the same.
fn inspect(bytes: &[u8]) -> Result<super::SegmentRecovery, super::RecoverError> {
    let whole = super::recover::inspect(bytes);
    let by_frame =
        super::recover::inspect_by_frame(&mut std::io::Cursor::new(bytes)).expect("a slice reads");
    if let Some(by_frame) = by_frame {
        assert_eq!(
            whole.as_ref().ok(),
            Some(&by_frame),
            "a file of {} bytes: {whole:?}",
            bytes.len()
        );
    }
    whole
}

/// Whether the recovery of a file that holds `bytes` holds one frame at a time.
fn is_inspected_by_frame(bytes: &[u8]) -> bool {
    super::recover::inspect_by_frame(&mut std::io::Cursor::new(bytes))
        .expect("a slice reads")
        .is_some()
}

/// The records of the file bytes, as text.
fn records_of(bytes: &[u8]) -> Vec<String> {
    let read = read(bytes, SEQUENCE).expect("the file reads");
    read.pages
        .iter()
        .flat_map(|page| page.records())
        .map(|record| String::from_utf8_lossy(record).trim_end().to_owned())
        .collect()
}

/// INVARIANT: a torn tail whose last bytes are zero reads as torn, with the zero bytes
/// trailing together with the rest of the torn tail.
#[test]
fn a_torn_tail_ending_in_zeros_reads_as_torn() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha", "beta"]).expect("a flush");
    writer.close().expect("the segment closes");
    let mut torn = file_bytes(dir.path());
    torn.truncate(torn.len() - 5);
    let plain = read(&torn, SEQUENCE).expect("the torn segment reads");
    assert_eq!(plain.end.state, SegmentEndState::Torn);
    let mut zeroed = torn.clone();
    zeroed.resize(zeroed.len() + 16, 0);
    let segment = read(&zeroed, SEQUENCE).expect("the zeroed torn segment reads");
    assert_eq!(segment.end.state, SegmentEndState::Torn);
    assert_eq!(segment.end.trailing_bytes, plain.end.trailing_bytes + 16);
    assert_eq!(records_of(&zeroed), records_of(&torn));
}

/// INVARIANT: a zero-filled tail longer than PurRDF's per-read item limit reads as
/// the segment with the zero bytes trailing, with the same records.
#[test]
fn a_large_zero_tail_reads_as_the_segment_with_trailing_bytes() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha", "beta"]).expect("a flush");
    writer.close().expect("the segment closes");
    let whole = file_bytes(dir.path());
    let zeros = (1 << 26) + 1;
    let mut bytes = whole.clone();
    bytes.resize(bytes.len() + zeros, 0);
    let segment = read(&bytes, SEQUENCE).expect("the segment reads");
    assert_eq!(segment.end.trailing_bytes, zeros);
    assert_eq!(records_of(&bytes), records_of(&whole));
}

/// INVARIANT: a complete item that is not a frame stays damage when zero bytes follow
/// it: the stripping never hides an opaque item.
#[test]
fn a_non_frame_item_followed_by_zeros_is_refused() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha", "beta"]).expect("a flush");
    writer.close().expect("the segment closes");
    let mut bytes = file_bytes(dir.path());
    bytes.push(0x01);
    bytes.resize(bytes.len() + 16, 0);
    let error = read(&bytes, SEQUENCE).expect_err("the segment is refused");
    assert!(
        matches!(
            error,
            SegmentError::Damaged(
                SegmentDamage::OpaqueItems { .. } | SegmentDamage::LeftOut { .. }
            )
        ),
        "{error:?}"
    );
}

/// INVARIANT: a closed segment compacts to canonical bytes that the segment reader
/// accepts with the same records in the same order; a segment over the budget is
/// refused with the original bytes untouched, and a file that does not end at a
/// valid commit is refused as not closed.
#[test]
fn a_closed_segment_compacts_to_canonical_bytes_with_the_same_records() {
    use super::{CompactError, CompactionBudget, compact};
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha", "beta", "gamma"]).expect("a flush");
    append(&mut writer, 2, &["delta", "alpha"]).expect("a flush");
    writer.close().expect("the segment closes");
    let original = file_bytes(dir.path());
    let budget = roll_budget(5);
    let canonical = compact(&original, SEQUENCE, budget).expect("the segment compacts");
    assert_ne!(canonical, original);
    assert_eq!(records_of(&canonical), records_of(&original));

    let refused = compact(&original, SEQUENCE, CompactionBudget { rows: 1, bytes: 1 });
    assert!(
        matches!(refused, Err(CompactError::Stopped { .. })),
        "{refused:?}"
    );

    let torn = &original[..original.len() - 5];
    assert!(
        matches!(
            compact(torn, SEQUENCE, budget),
            Err(CompactError::NotClosed { .. } | CompactError::Read { .. })
        ),
        "a torn segment is refused"
    );
    let mut zero_tail = original.clone();
    zero_tail.resize(zero_tail.len() + 16, 0);
    let zero_result = compact(&zero_tail, SEQUENCE, budget);
    assert!(
        matches!(
            zero_result,
            Err(CompactError::NotClosed { .. } | CompactError::Read { .. })
        ),
        "a zero tail is refused: {zero_result:?}"
    );
}

/// The budget for a store that rolls at `segment_records`, with the flush limit
/// taken from the store's configuration.
fn roll_budget(segment_records: u64) -> super::CompactionBudget {
    let config = super::StoreConfig {
        segment_records,
        ..super::StoreConfig::default()
    };
    super::CompactionBudget::for_segment_roll(config.segment_records, config.flush_records)
}

/// The content digest of the single segment in `bytes`, from its own fold.
fn segment_content_digest(bytes: &[u8], budget: super::CompactionBudget) -> [u8; 32] {
    use purrdf::gts::v2::{ReadCapacity, ReadGraph, read as read_gts};
    use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};

    let ReadGraph::Second(graph) = read_gts(bytes, ReadCapacity::default()).expect("a read") else {
        panic!("a generation-two file");
    };
    let labelling = graph
        .label_read(
            Limit::ENGINE,
            &mut LabellingCapacity::new(budget.rows, budget.bytes),
        )
        .expect("the fold labels");
    let [segment] = &labelling.segments[..] else {
        panic!("one segment");
    };
    segment
        .content_digest
        .as_ref()
        .expect("the fold is admitted")
        .expect("the fold has a digest")
}

/// Asserts the closing index the canonical file carries is present and that its
/// own statistics and content digest match the fold.
fn assert_closing_index_matches(bytes: &[u8], budget: super::CompactionBudget) {
    use purrdf::gts::v2::{ReadCapacity, ReadGraph, read as read_gts};
    use purrdf_core::canonical_labelling::{LabellingCapacity, Limit};

    let ReadGraph::Second(graph) = read_gts(bytes, ReadCapacity::default()).expect("a read") else {
        panic!("a generation-two file");
    };
    let labelling = graph
        .label_read(
            Limit::ENGINE,
            &mut LabellingCapacity::new(budget.rows, budget.bytes),
        )
        .expect("the fold labels");
    let [segment] = &labelling.segments[..] else {
        panic!("one segment");
    };
    let index = segment
        .closing_index
        .as_ref()
        .expect("the canonical file carries a closing index");
    assert!(
        index.content_digest_matches,
        "the carried digest is the fold's"
    );
    assert!(
        index.statistics_match,
        "the carried statistics are the fold's"
    );
}

/// INVARIANT: a closed segment holding exactly the roll's record count compacts
/// under the roll's budget, reads back at the same record count, and its content
/// digest equals the live segment's fold. A different segment digests differently.
#[test]
fn a_closed_segment_at_the_roll_record_count_compacts_with_the_live_content_digest() {
    use super::compact;
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha", "beta", "gamma"]).expect("a flush");
    append(&mut writer, 2, &["delta", "alpha"]).expect("a flush");
    writer.close().expect("the segment closes");
    let original = file_bytes(dir.path());
    let roll_records = records_of(&original).len() as u64;
    assert_eq!(roll_records, 5, "the fixture is at the roll's record count");
    let budget = roll_budget(roll_records);

    let canonical = compact(&original, SEQUENCE, budget).expect("the segment compacts");
    assert_eq!(records_of(&canonical).len() as u64, roll_records);
    let live = segment_content_digest(&original, budget);
    assert_eq!(
        segment_content_digest(&canonical, budget),
        live,
        "the content digest is the live fold's"
    );
    assert_closing_index_matches(&canonical, budget);

    let other_dir = tempfile::tempdir().expect("a directory");
    let (mut other, _faults) = writer_in(other_dir.path());
    append(&mut other, 1, &["alpha", "beta", "omega"]).expect("a flush");
    other.close().expect("the segment closes");
    assert_ne!(
        segment_content_digest(&file_bytes(other_dir.path()), budget),
        live,
        "a different segment has a different digest"
    );
}

/// INVARIANT: a closed segment holds at most the roll threshold plus one flush,
/// because the store checks the threshold only after a whole flush is written. One
/// flush of five records at five receipt times lays out as five pages, 50
/// lines. A store that rolls at 2 records is refused that segment at the
/// threshold alone with the size reason, and it compacts under
/// `for_segment_roll(2, 5)`, reads back at 5 records and carries the live fold's
/// content digest.
#[test]
fn a_segment_closed_past_the_roll_threshold_by_one_flush_compacts() {
    use super::{CompactError, CompactionBudget, compact};
    use purrdf::gts::v2::{CompactionStop, ContentLabellingRefusal};
    use purrdf_core::canonical_labelling::LoweringRefusal;

    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    let sources: Vec<SegmentSource> = (0..5)
        .map(|index| SegmentSource::new(&format!("unit{index}")).expect("a valid source"))
        .collect();
    let words = ["alpha\n", "beta\n", "gamma\n", "delta\n", "omega\n"];
    let ends: Vec<[usize; 1]> = words.iter().map(|word| [word.len()]).collect();
    let batches: Vec<SegmentBatch<'_>> = words
        .iter()
        .zip(&ends)
        .zip(&sources)
        .zip(1..)
        .map(|(((word, end), source), at)| {
            SegmentBatch::new(source, Format::Log, at, word.as_bytes(), end)
        })
        .collect();
    writer.append(&batches).expect("one flush");
    writer.close().expect("the segment closes");
    let original = file_bytes(dir.path());
    assert_eq!(records_of(&original).len(), 5, "one flush of five records");
    let pages = read(&original, SEQUENCE)
        .expect("the file reads")
        .pages
        .len();
    assert_eq!(pages, 5, "five sources are five pages");

    let threshold_only = compact(
        &original,
        SEQUENCE,
        CompactionBudget::for_segment_roll(2, 0),
    );
    assert!(
        matches!(
            threshold_only,
            Err(CompactError::Stopped {
                stop: CompactionStop::Labelling(ContentLabellingRefusal::Lowering(
                    LoweringRefusal::Size { .. }
                ))
            })
        ),
        "{threshold_only:?}"
    );

    let budget = CompactionBudget::for_segment_roll(2, 5);
    let canonical = compact(&original, SEQUENCE, budget).expect("the segment compacts");
    assert_eq!(records_of(&canonical).len(), 5);
    assert_eq!(
        segment_content_digest(&canonical, budget),
        segment_content_digest(&original, budget),
        "the content digest is the live fold's"
    );
}

/// INVARIANT: labelling size grows per page, and a segment of one-record pages at
/// distinct receipt times is the largest per record (11 lines a page, measured
/// from 1 to 1024 pages). 16 such records, the roll threshold of 8 plus a flush of
/// 8, compact under the roll's budget.
#[test]
fn a_segment_of_one_record_pages_at_the_roll_bound_compacts() {
    use super::compact;
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    for at in 1..=16 {
        append(&mut writer, at, &["alpha"]).expect("a flush");
    }
    writer.close().expect("the segment closes");
    let original = file_bytes(dir.path());
    let pages = read(&original, SEQUENCE)
        .expect("the file reads")
        .pages
        .len();
    assert_eq!(pages, 16, "each record is its own page");

    let config = super::StoreConfig {
        segment_records: 8,
        flush_records: 8,
        ..super::StoreConfig::default()
    };
    let budget =
        super::CompactionBudget::for_segment_roll(config.segment_records, config.flush_records);
    let canonical = compact(&original, SEQUENCE, budget).expect("the segment compacts");
    assert_eq!(records_of(&canonical).len(), 16);
}

/// INVARIANT: a line bound below the segment's labelling size (22 lines for this
/// 5-record segment) is refused with the labelling size reason, not a generic
/// failure.
#[test]
fn a_line_bound_below_the_segments_labelling_size_is_refused_for_labelling_size() {
    use super::{CompactError, CompactionBudget, compact};
    use purrdf::gts::v2::{CompactionStop, ContentLabellingRefusal};
    use purrdf_core::canonical_labelling::LoweringRefusal;

    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append(&mut writer, 1, &["alpha", "beta", "gamma"]).expect("a flush");
    append(&mut writer, 2, &["delta", "alpha"]).expect("a flush");
    writer.close().expect("the segment closes");
    let original = file_bytes(dir.path());

    let refused = compact(
        &original,
        SEQUENCE,
        CompactionBudget {
            rows: 8,
            bytes: u64::MAX,
        },
    );
    assert!(
        matches!(
            refused,
            Err(CompactError::Stopped {
                stop: CompactionStop::Labelling(ContentLabellingRefusal::Lowering(
                    LoweringRefusal::Size { .. }
                ))
            })
        ),
        "{refused:?}"
    );
}

/// Recovery of a file cut at an arbitrary byte keeps the whole pages, drops the
/// rest and names the loss.
mod recovery {
    use std::path::PathBuf;

    use super::{
        super::{RecoverError, SegmentRecovery, recover_pages},
        Format, SEQUENCE, SegmentBatch, SegmentSource, append, file_bytes, inspect,
        is_inspected_by_frame, read, writer_in,
    };

    /// A file of two flushes, and the length after the first.
    fn two_flushes() -> (Vec<u8>, usize) {
        let dir = tempfile::tempdir().expect("a directory");
        let (mut writer, _faults) = writer_in(dir.path());
        append(&mut writer, 1, &["alpha", "beta"]).expect("the first flush");
        let first = usize::try_from(writer.bytes()).expect("a length");
        append(&mut writer, 2, &["gamma", "delta"]).expect("the second flush");
        (file_bytes(dir.path()), first)
    }

    /// Recover a file holding `bytes`; return the outcome and the file afterwards.
    fn recover(bytes: &[u8]) -> (Result<SegmentRecovery, RecoverError>, Vec<u8>) {
        let dir = tempfile::tempdir().expect("a directory");
        let path: PathBuf = dir.path().join(SEQUENCE.file_name());
        std::fs::write(&path, bytes).expect("the cut file");
        let outcome = recover_pages(&path);
        (outcome, std::fs::read(&path).expect("the recovered file"))
    }

    fn records_of(bytes: &[u8]) -> u64 {
        let segment = read(bytes, SEQUENCE).expect("the recovered file reads");
        assert_eq!(
            segment.end.trailing_bytes, 0,
            "no byte follows the last frame"
        );
        segment.records()
    }

    /// INVARIANT: a file that ends at a flush boundary, and a whole file, lose
    /// nothing and are not rewritten.
    #[test]
    fn a_file_cut_at_a_flush_boundary_or_whole_loses_nothing() {
        let (full, first) = two_flushes();
        for (cut, records) in [(first, 2), (full.len(), 4)] {
            let (outcome, after) = recover(&full[..cut]);
            let recovery = outcome.expect("a whole file recovers");
            assert!(recovery.is_whole(), "{recovery:?}");
            assert_eq!(recovery.kept_bytes, u64::try_from(cut).expect("a length"));
            assert_eq!((recovery.units_lost, recovery.torn_bytes), (0, 0));
            assert_eq!(after, &full[..cut]);
            assert_eq!(records_of(&after), records);
        }
    }

    /// INVARIANT: a cut at any byte of a flush leaves a file that reads whole. The
    /// pages whose envelope frame is whole stay, every byte after them goes, and the
    /// bytes kept and dropped add to the length cut. The units written without their
    /// envelope are counted as the loss.
    #[test]
    fn a_cut_inside_a_flush_keeps_only_pages_with_a_whole_envelope_and_counts_the_loss() {
        let (full, first) = two_flushes();
        // The envelope frame ends where the second page first reads back: the least
        // cut that keeps four records, found by bisection because a kept count only
        // grows with the cut.
        let keeps_page = |cut: usize| records_of(&recover(&full[..cut]).1) == 4;
        let (mut low, mut high) = (first, full.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if keeps_page(middle) {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        for cut in (first..full.len()).step_by(7).chain([low]) {
            let (outcome, after) = recover(&full[..cut]);
            let recovery = outcome.expect("a cut file recovers");
            assert_eq!(
                recovery.kept_bytes + recovery.dropped_bytes,
                u64::try_from(cut).expect("a length")
            );
            assert_eq!(after.len() as u64, recovery.kept_bytes);
            assert!(recovery.units_lost <= 1, "{cut}: {recovery:?}");
            let records = records_of(&after);
            assert_eq!(records, if cut >= low { 4 } else { 2 }, "{cut}");
            assert_eq!(recovery.records_lost_at_least(), recovery.units_lost);
        }
        // Cut one byte short of the second page's envelope frame: its unit is whole,
        // so one page is lost, and the cut frame's bytes are reported.
        let envelope_end = low;
        let (outcome, after) = recover(&full[..envelope_end - 1]);
        let recovery = outcome.expect("a cut file recovers");
        assert_eq!(after.len(), first);
        assert_eq!(recovery.units_lost, 1);
        assert!(recovery.torn_bytes > 0, "{recovery:?}");
        // A cut inside the first unit's frame drops only that frame's bytes.
        let (outcome, after) = recover(&full[..first + 5]);
        let recovery = outcome.expect("a cut file recovers");
        assert_eq!(
            (after.len(), recovery.dropped_bytes, recovery.torn_bytes),
            (first, 5, 5)
        );
        assert_eq!(recovery.units_lost, 0);
    }

    /// INVARIANT: a linked frame whose page does not have the digest it is named by refuses the
    /// recovery, which would drop that frame with the tail.
    #[test]
    fn a_page_under_a_wrong_digest_refuses_the_recovery() {
        use purrdf::gts::v2::{FrameField, FrameType, Header, Item};
        fn item(bytes: &[u8]) -> Item<'_> {
            Item::first(bytes).expect("an item").expect("an item")
        }

        let (full, first) = two_flushes();
        let length = u64::try_from(full.len()).expect("a length");
        let mut page = None;
        super::super::scan::frames(
            &mut std::io::Cursor::new(&full),
            length,
            |kind, range, _| {
                if kind == FrameType::Blob {
                    page = Some(range);
                }
            },
        )
        .expect("a slice reads")
        .expect("the file is sound");
        let page = page.expect("the page of the second flush");
        // The file ends behind the page, so no row names it.
        let mut changed = full[..page.end].to_vec();
        let registry = Header::decode(item(&full))
            .expect("a header")
            .registry_version();
        // An identifier is the last 32 bytes of its frame but one.
        let before = *full[..page.start - 1].last_chunk().expect("an identifier");
        let frame = item(&full[page.clone()])
            .frame()
            .expect("a frame")
            .expect("a frame");
        let content = frame.field(FrameField::Content);
        let at = full[page.clone()]
            .windows(content.len())
            .position(|window| window == content)
            .expect("the content");
        changed[page.start + at + 5] ^= 1;
        let identifier = item(&changed[page.clone()])
            .frame()
            .expect("a frame")
            .expect("a frame")
            .check_link(&before, None, registry)
            .computed_identifier
            .expect("an identifier");
        changed[page.end - 33..page.end - 1].copy_from_slice(&identifier);
        assert!(page.start >= first);
        inspect(&changed).expect_err("the page is not the one its digest names");
        assert!(!is_inspected_by_frame(&changed));
    }

    /// INVARIANT: no change of one byte before the last frame drops anything. A changed length can
    /// claim the bytes that follow, which looks like a cut end; the file is refused then.
    #[test]
    fn a_changed_byte_before_the_last_frame_never_drops_anything() {
        let (full, _) = two_flushes();
        // The last frame is the commit of the second flush.
        let last = full
            .windows(2)
            .rposition(|window| window == [0x8b, 0x02])
            .expect("a frame");
        for at in 0..last {
            for change in [0x01, 0x80, 0xff] {
                let mut changed = full.clone();
                changed[at] ^= change;
                if let Ok(recovery) = inspect(&changed) {
                    assert!(
                        recovery.is_whole(),
                        "byte {at} by {change:#x}: {recovery:?}"
                    );
                }
            }
        }
    }

    /// INVARIANT: a file cut at any byte after its header recovers, also with zero bytes after
    /// the cut and when a record holds a whole frame. What it keeps does not depend on the zero
    /// bytes.
    #[test]
    fn a_cut_at_any_byte_with_any_zero_tail_recovers() {
        let (full, _) = two_flushes();
        let header = super::super::reader::HEADERS[1].len();
        // A record of one frame between bytes that compression does not shrink.
        let frame = full.get(header..).expect("a flush");
        let frame = purrdf::gts::v2::Item::first(frame)
            .expect("a frame")
            .expect("a frame")
            .bytes();
        let mut state = 1_u64;
        let noise =
            std::iter::repeat_with(|| thin_rust_mix::splitmix64_next(&mut state).to_le_bytes())
                .flatten()
                .take(600)
                .collect::<Vec<u8>>();
        let (before, after) = noise.split_at(300);
        let record = [before, frame, after].concat();
        let dir = tempfile::tempdir().expect("a directory");
        let (mut writer, _faults) = writer_in(dir.path());
        let source = SegmentSource::new("unit").expect("a valid source");
        let ends = [record.len()];
        writer
            .append(&[SegmentBatch::new(
                &source,
                Format::Opaque,
                1,
                &record,
                &ends,
            )])
            .expect("a flush");
        writer.close().expect("the segment closes");
        let framed = file_bytes(dir.path());
        assert!(
            framed.windows(frame.len()).any(|window| window == frame),
            "the record is stored as it is"
        );
        for cut in header..=full.len() {
            assert!(is_inspected_by_frame(&full[..cut]), "cut at {cut}");
        }
        // The cut record of `framed` holds a frame, so the whole read decides about that file.
        for file in [&full, &framed] {
            for cut in header..=file.len() {
                let kept = inspect(&file[..cut]).expect("a cut file recovers");
                for zeros in [1, 16, 1024, 8192] {
                    let mut grown = file[..cut].to_vec();
                    grown.resize(cut + zeros, 0);
                    let recovery = inspect(&grown).expect("a cut file with zero bytes recovers");
                    let zeros = zeros as u64;
                    assert_eq!(
                        (
                            recovery.kept_bytes,
                            recovery.units_lost,
                            recovery.torn_bytes
                        ),
                        (kept.kept_bytes, kept.units_lost, kept.torn_bytes + zeros),
                        "cut at {cut}, {zeros} zero bytes"
                    );
                }
            }
        }
    }

    /// INVARIANT: an empty file is a segment whose creation was cut and loses
    /// nothing; a prefix of the header is dropped whole, and bytes that are not
    /// the header are refused and left in place.
    #[test]
    fn a_file_cut_inside_or_before_its_header_recovers_to_nothing() {
        let (full, _) = two_flushes();
        let (outcome, after) = recover(&[]);
        let recovery = outcome.expect("an empty file recovers");
        assert!(recovery.is_whole() && after.is_empty(), "{recovery:?}");
        let (outcome, after) = recover(&full[..5]);
        let recovery = outcome.expect("a header prefix recovers");
        assert_eq!((recovery.kept_bytes, recovery.dropped_bytes), (0, 5));
        assert!(after.is_empty());
        let foreign = b"not a segment, but long enough to pass the header length";
        let (outcome, after) = recover(foreign);
        assert!(
            matches!(outcome, Err(RecoverError::Damaged(_))),
            "{outcome:?}"
        );
        assert_eq!(after, foreign);
    }
}

/// INVARIANT: the header the writer emits is the last one the reader knows. A PurRDF release with
/// another header needs an entry of its own, and the usage line of `sparrowd` names its version.
#[test]
fn the_writer_emits_the_newest_header_the_reader_knows() {
    let mut header = Vec::new();
    purrdf::gts::v2::SegmentWriter::new_live(&mut header).expect("a header");
    assert_eq!(
        Some(header.as_slice()),
        super::reader::HEADERS.last().map(<[u8; 12]>::as_slice)
    );
}

/// INVARIANT: a file written by an earlier PurRDF release reads to the pages and
/// records it was written with, and recovery leaves it whole. The fixture
/// `fixtures/written_5_1_1.gts` was written by this module's writer over purrdf-gts
/// 5.1.1 from the two flushes below.
#[test]
fn a_file_written_by_an_earlier_purrdf_release_reads_and_recovers_whole() {
    let bytes = include_bytes!("fixtures/written_5_1_1.gts");
    let segment = read(bytes, SEQUENCE).expect("the fixture reads");
    assert_eq!(segment.end.state, SegmentEndState::AtValidCommit);
    assert_eq!(segment.end.trailing_bytes, 0);
    let pages: Vec<(Format, Vec<&[u8]>)> = segment
        .pages
        .iter()
        .map(|page| (page.format, page.records().collect()))
        .collect();
    let expected: Vec<(Format, Vec<&[u8]>)> = vec![
        (Format::Log, vec![&b"one\n"[..], b"two\n", b"three\n"]),
        (Format::Opaque, vec![&b"a\nb"[..], b"\0c\n", b"last"]),
        (Format::Log, vec![&b"four\n"[..]]),
    ];
    assert_eq!(pages, expected);
    assert_eq!(segment.pages[0].event_ms, Some((5, 9)));
    // The file has no `sourceTimes` row, so every source time reads as absent.
    assert!(segment.pages.iter().all(|page| {
        (0..page.record_count())
            .all(|record| usize::try_from(record).is_ok_and(|at| page.source_time_ns(at).is_none()))
    }));
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join(SEQUENCE.file_name());
    std::fs::write(&path, bytes).expect("the fixture is copied");
    let recovery = super::recover_pages(&path).expect("the fixture recovers");
    assert!(recovery.is_whole(), "{recovery:?}");

    // A cut file of the earlier header is checked page by page, and recovery keeps its whole
    // flushes. A flush whose link does not hold is not taken for a cut.
    let ends = quads_frame_ends(bytes);
    for at in 0..bytes.len() {
        let cut = &bytes[..at];
        assert_eq!(checked(cut), read_whole(cut), "cut at {at}");
        let recovery = inspect(cut).expect("a cut file recovers");
        assert_eq!(
            recovery.kept_bytes + recovery.dropped_bytes,
            u64::try_from(at).expect("a length"),
            "cut at {at}"
        );
    }
    assert!(super::scan::is_paged(bytes, SEQUENCE));
    let first = usize::try_from(ends[0]).expect("an offset");
    let mut damaged = bytes.to_vec();
    damaged[first - 40] ^= 0xff;
    std::fs::write(&path, &damaged).expect("the damaged file is written");
    super::recover_pages(&path).expect_err("damage in the middle is refused");
    assert_eq!(
        std::fs::read(&path).expect("the file stays"),
        damaged,
        "a refused file is not changed"
    );
}

/// The end offset of each `Quads` frame of the file bytes.
fn quads_frame_ends(bytes: &[u8]) -> Vec<u64> {
    use purrdf::gts::v2::{
        ReadCapacity,
        forward::{Event, Stream},
    };
    let mut ends = Vec::new();
    Stream::new(ReadCapacity::default())
        .feed(bytes, |event| {
            if let Event::Frame {
                frame_type: Some(2),
                offset,
                length,
                ..
            } = event
            {
                ends.push(offset + length);
            }
        })
        .expect("the file walks");
    ends
}

/// Append one flush of `pages` pages of the most rows a page has: two records that are
/// not line framed, a source time and its own source, which gives 11 rows.
fn append_pages_of_eleven_rows(writer: &mut SegmentWriter, pages: usize) {
    let sources: Vec<SegmentSource> = (0..pages)
        .map(|n| SegmentSource::new(&format!("s{n}")).expect("a source"))
        .collect();
    let times = [5_000_000_i64, 9_000_000];
    let batches: Vec<SegmentBatch<'_>> = sources
        .iter()
        .map(|source| {
            SegmentBatch::new(source, Format::Opaque, 7, b"abcde", &[2, 5])
                .with_source_times(&times)
        })
        .collect();
    writer.append(&batches).expect("one flush");
}

/// INVARIANT: the pages of one row group, at the most 11 rows each, are written as
/// exactly one `Quads` frame. PurRDF starts a second frame past 4,095 rows, as observed
/// on purrdf-gts 5.1.1 and confirmed here on the locked release: a group of one more
/// page than the bound holds 373 x 11 = 4,103 rows and is written as two.
#[test]
fn the_most_pages_of_a_row_group_fit_one_quads_frame() {
    use super::layout::GROUP_PAGES_MAX;
    assert_eq!(GROUP_PAGES_MAX, 372);
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    append_pages_of_eleven_rows(&mut writer, GROUP_PAGES_MAX);
    let bytes = file_bytes(dir.path());
    assert_eq!(quads_frame_ends(&bytes).len(), 1, "one frame at the bound");
    let read = read(&bytes, SEQUENCE).expect("the file reads");
    assert_eq!(read.pages.len(), GROUP_PAGES_MAX);

    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    writer.set_group_pages_max(GROUP_PAGES_MAX + 1);
    append_pages_of_eleven_rows(&mut writer, GROUP_PAGES_MAX + 1);
    assert_eq!(
        quads_frame_ends(&file_bytes(dir.path())).len(),
        2,
        "two frames one page past the bound"
    );
}

/// INVARIANT: a cut that ends after the first of two `Quads` frames of one row group
/// ends inside a page's rows. Recovery drops that frame and leaves a file that reads,
/// where it used to report the cut whole.
#[test]
fn a_cut_between_the_quads_frames_of_one_row_group_recovers_to_a_file_that_reads() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut writer, _faults) = writer_in(dir.path());
    // The writer's own bound keeps a group under one frame; raise it to write the
    // group PurRDF splits.
    writer.set_group_pages_max(585);
    let sources: Vec<SegmentSource> = (0..585)
        .map(|n| SegmentSource::new(&format!("s{n}")).expect("a source"))
        .collect();
    let events = [5_000_000_i64, 9_000_000];
    let batches: Vec<SegmentBatch<'_>> = sources
        .iter()
        .map(|source| {
            SegmentBatch::new(source, Format::Opaque, 7, b"abcde", &[2, 5])
                .with_source_times(&events)
        })
        .collect();
    writer
        .append(&batches)
        .expect("one flush of pages of eleven rows");
    let bytes = file_bytes(dir.path());
    let ends = quads_frame_ends(&bytes);
    assert_eq!(ends.len(), 2, "PurRDF splits the group in two frames");
    let first = usize::try_from(ends[0]).expect("an offset");
    assert!(
        read(&bytes[..first], SEQUENCE).is_err(),
        "the cut splits a page"
    );

    let path = dir.path().join("cut.gts");
    std::fs::write(&path, &bytes[..first]).expect("the cut file");
    let recovery = super::recover_pages(&path).expect("the cut recovers");
    let after = std::fs::read(&path).expect("the recovered file");
    assert_eq!(
        recovery.kept_bytes,
        u64::try_from(after.len()).expect("a length")
    );
    assert!(recovery.dropped_bytes > 0, "{recovery:?}");
    assert_eq!(
        read(&after, SEQUENCE)
            .expect("the recovered file reads")
            .pages
            .len(),
        0
    );
}
