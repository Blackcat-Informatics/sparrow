// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment store through its public entry points, under a process kill.
//!
//! The test runs itself as a child process that appends from several threads and
//! prints each receipt after `append` returns, kills the child with SIGKILL, opens
//! the store again and reads every segment. A SIGKILL ends a process and not the
//! machine: the page cache survives it, so this proves that acknowledged records
//! are in the files, not that they are durable after a power loss.

use std::{
    collections::HashMap,
    fs,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use sparrow_core::{
    Clock, SegmentSequence, SegmentSource, SegmentStore, StoreBatch, StoreConfig, format::Format,
    read_segment,
};
use sparrow_test_support::{clock::wall_millis, deadline::try_run_within};

const TEST: &str = "acknowledged_records_survive_a_sigkill_under_load";
const CHILD_DIR: &str = "SPARROW_TEST_STORE_KILL_DIR";
const THREADS: u64 = 4;
const REQUEST_RECORDS: u64 = 20;
/// The child's segments hold about 20 requests each, so the receipts span rolls.
const SEGMENT_RECORDS: u64 = 400;
const KILL_AFTER_RECEIPTS: usize = 300;
/// A hang detector for the wait on the child's receipts, not an expected duration.
const HANG_DEADLINE: Duration = Duration::from_secs(120);

struct WallClock;

impl Clock for WallClock {
    fn now_ms(&self) -> u64 {
        wall_millis()
    }
}

fn config() -> StoreConfig {
    StoreConfig {
        segment_records: SEGMENT_RECORDS,
        ..StoreConfig::default()
    }
}

/// Record `index` of the request `request` of `thread`: the bytes the child
/// appends and the parent expects, a function of the three numbers alone.
fn record(thread: u64, request: u64, index: u64) -> Vec<u8> {
    let padding = usize::try_from((index * 7 + request) % 40).expect("a small number");
    format!("t{thread}-n{request}-r{index}-{}\n", "x".repeat(padding)).into_bytes()
}

fn batch(thread: u64, request: u64) -> StoreBatch {
    let mut bytes = Vec::new();
    let mut ends = Vec::new();
    for index in 0..REQUEST_RECORDS {
        bytes.extend_from_slice(&record(thread, request, index));
        ends.push(bytes.len());
    }
    let source = SegmentSource::new("kill").expect("a valid source");
    StoreBatch::new(source, Format::Log, bytes, ends)
}

/// The child: append for ever and print each receipt after it returns.
fn run_child(dir: &Path) {
    let store = SegmentStore::open(dir, config(), Arc::new(WallClock)).expect("the child opens");
    thread::scope(|scope| {
        for thread in 0..THREADS {
            let appender = store.appender();
            scope.spawn(move || {
                for request in 0..u64::MAX {
                    let receipt = appender
                        .append(vec![batch(thread, request)])
                        .expect("the child appends");
                    let first = receipt.ranges[0].start.get();
                    let mut out = std::io::stdout().lock();
                    writeln!(
                        out,
                        "RECEIPT {thread} {request} {} {first}",
                        receipt.sequence.expect("a receipt of records").get()
                    )
                    .expect("the parent reads the receipt");
                    out.flush().expect("the parent reads the receipt");
                }
            });
        }
    });
}

/// One receipt the child printed.
#[derive(Debug)]
struct Receipt {
    thread: u64,
    request: u64,
    sequence: u64,
    first: u64,
}

fn parse(line: &str) -> Option<Receipt> {
    let mut fields = line.strip_prefix("RECEIPT ")?.split_whitespace();
    let mut next = || fields.next()?.parse::<u64>().ok();
    Some(Receipt {
        thread: next()?,
        request: next()?,
        sequence: next()?,
        first: next()?,
    })
}

/// The records of every segment file in `dir`, by sequence, in ordinal order.
fn read_all(dir: &Path) -> HashMap<u64, Vec<Vec<u8>>> {
    let mut segments = HashMap::new();
    for entry in fs::read_dir(dir).expect("the directory lists") {
        let path = entry.expect("an entry").path();
        let Some(sequence) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".gts"))
            .and_then(|digits| digits.parse::<u64>().ok())
        else {
            continue;
        };
        let bytes = fs::read(&path).expect("the segment file");
        let read = read_segment(&bytes, SegmentSequence::new(sequence))
            .expect("every segment reads, the one the kill cut included");
        let records = read
            .pages
            .iter()
            .flat_map(|page| page.records())
            .map(<[u8]>::to_vec)
            .collect();
        segments.insert(sequence, records);
    }
    segments
}

/// INVARIANT: every receipt the child printed names records that read back from the
/// segment files byte for byte at the ordinals it returned, across rolls and after a
/// SIGKILL; the store opens again with no repair and its next segment has a higher
/// sequence than any on disk. Records of the flush in progress at the kill may be
/// absent, and none was acknowledged.
#[test]
fn acknowledged_records_survive_a_sigkill_under_load() {
    if let Some(dir) = std::env::var_os(CHILD_DIR) {
        run_child(&PathBuf::from(dir));
        return;
    }
    let dir = tempfile::tempdir().expect("a directory");
    // The suite target names each test by its module path.
    let filter = format!("segment_store::{TEST}");
    let mut child = Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", filter.as_str(), "--nocapture"])
        .env(CHILD_DIR, dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("the child starts");
    let stdout = child.stdout.take().expect("the child's stdout");
    let (sender, receiver) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut lines = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            // A line the kill cut has no newline and was never a receipt.
            match lines.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) if !line.ends_with('\n') => break,
                Ok(_) => {
                    if let Some(receipt) = parse(&line)
                        && sender.send(receipt).is_err()
                    {
                        break;
                    }
                }
            }
        }
    });
    // Wait on the child's output, not a timer: the receipts arrive as the child
    // appends, or the channel closes because the child died.
    let collected = try_run_within(
        TEST,
        "the child to print receipts that span a roll",
        HANG_DEADLINE,
        move || {
            let mut seen: Vec<Receipt> = Vec::new();
            while let Ok(receipt) = receiver.recv() {
                seen.push(receipt);
                let rolled = seen
                    .iter()
                    .any(|seen_one| seen_one.sequence != seen[0].sequence);
                if seen.len() >= KILL_AFTER_RECEIPTS && rolled {
                    break;
                }
            }
            (seen, receiver)
        },
    );
    let (mut receipts, receiver) = collected.unwrap_or_else(|hang| {
        let _ = child.kill();
        let _ = child.wait();
        panic!("{hang}");
    });
    // Kill and reap only this owned child before any assertion.
    let killed = child.kill();
    let exit = child.wait().expect("the child is reaped");
    receipts.extend(receiver);
    reader.join().expect("the reader thread");
    killed.expect("the child was killed");
    assert!(!exit.success());
    assert!(receipts.len() >= KILL_AFTER_RECEIPTS);

    let store = SegmentStore::open(dir.path(), config(), Arc::new(WallClock))
        .expect("the store opens after the kill with no repair");
    let segments = read_all(dir.path());
    for receipt in &receipts {
        let stored = segments
            .get(&receipt.sequence)
            .unwrap_or_else(|| panic!("segment {} is missing", receipt.sequence));
        for index in 0..REQUEST_RECORDS {
            let ordinal = usize::try_from(receipt.first + index).expect("a small ordinal");
            assert_eq!(
                stored.get(ordinal),
                Some(&record(receipt.thread, receipt.request, index)),
                "record {index} of receipt {receipt:?}"
            );
        }
    }
    let highest = segments.keys().max().copied().expect("segments exist");
    let next = store
        .appender()
        .append(vec![batch(0, 0)])
        .expect("the reopened store appends");
    assert!(next.sequence.expect("a receipt of records").get() > highest);
    store.shutdown().expect("the store shuts down");
}
