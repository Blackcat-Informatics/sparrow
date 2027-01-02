// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The store over a test clock and, where a test needs a failure, over the failing
//! sink. No test sleeps for the clock: the writer thread's wake path and the sync
//! thread's timed sync are driven by `tick` and `sync_now`, which run the code the
//! timer and the age deadline run.

use std::{
    fs, io,
    ops::ControlFlow,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use tempfile::TempDir;
use thin_rust_mix::splitmix64_next;

use super::{
    AppendReceipt, ArchiveCopy, ArchivePass, Clock, RecordTotals, SegmentStore, StoreBatch,
    StoreConfig,
    catalog::Catalog,
    flush::{Core, Create, Wiring},
    queue::{Queue, Request},
    stats::SharedStats,
    syncer::SyncCommand,
};
use crate::{
    Error,
    format::Format,
    segment::{
        SegmentError, SegmentSequence, SegmentSource, SegmentWriter,
        fault::{Faults, WRITE_REFUSED, faulty_writer},
        layout::RECEIVED_AT_MS_MAX,
        read,
    },
};

/// A clock the test sets.
#[derive(Debug)]
struct TestClock(AtomicU64);

impl TestClock {
    fn at(ms: u64) -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(ms)))
    }

    fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// The time the tests start at: Unix milliseconds, well inside the format's range.
const T0: u64 = 1_700_000_000_000;

/// The bounds of a test store: nothing rolls or syncs unless the test makes it.
fn config() -> StoreConfig {
    StoreConfig {
        segment_records: u64::MAX,
        segment_bytes: u64::MAX,
        segment_pages: u64::MAX,
        segment_age: Duration::from_secs(60),
        sync_interval: Duration::from_secs(3600),
        ..StoreConfig::default()
    }
}

/// The segments the failing create function made and the creates it refused.
#[derive(Default)]
struct Plan {
    /// Creates still to refuse.
    refuse: AtomicUsize,
    /// The sequence of every create attempt, refused or not.
    attempts: Mutex<Vec<SegmentSequence>>,
    /// The sink of every segment made, in creation order.
    made: Mutex<Vec<Arc<Faults>>>,
    /// Whether a create panics, which ends the writer thread.
    panic_creates: AtomicBool,
}

impl Plan {
    fn faults(&self, index: usize) -> Arc<Faults> {
        Arc::clone(
            self.made
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(index)
                .expect("the segment was created"),
        )
    }

    fn attempts(&self) -> Vec<SegmentSequence> {
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// A create function over the failing sink that refuses the creates `plan` names.
fn faulty_create(plan: &Arc<Plan>) -> Create {
    let plan = Arc::clone(plan);
    Box::new(move |dir, sequence| {
        plan.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(sequence);
        if plan.panic_creates.load(Ordering::SeqCst) {
            panic!("the writer thread panics in a test");
        }
        let create = |source: io::Error| SegmentError::Create {
            path: dir.join(sequence.file_name()),
            source: Arc::new(source),
        };
        if plan
            .refuse
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(create(io::Error::other("create refused")));
        }
        let (writer, faults) = faulty_writer(dir, sequence).map_err(create)?;
        plan.made
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(faults);
        Ok(writer)
    })
}

/// A store over a new directory, the test clock and the failing create function.
struct Fixture {
    dir: TempDir,
    clock: Arc<TestClock>,
    plan: Arc<Plan>,
    store: SegmentStore,
}

impl Fixture {
    fn new(config: StoreConfig) -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let clock = TestClock::at(T0);
        let plan = Arc::new(Plan::default());
        let store =
            SegmentStore::open_with(dir.path(), config, clock.clone(), faulty_create(&plan))
                .expect("the store opens");
        Self {
            dir,
            clock,
            plan,
            store,
        }
    }

    fn append(&self, lines: &[&str]) -> Result<AppendReceipt, Error> {
        self.store.appender().append(request(lines))
    }

    fn stored(&self, sequence: SegmentSequence) -> Vec<String> {
        stored(self.dir.path(), sequence)
    }
}

fn source() -> SegmentSource {
    SegmentSource::new("unit").expect("a valid source")
}

/// The sequence of a receipt of records. A test that reads it holds a request with
/// a record, which always has one.
fn seq(receipt: &super::AppendReceipt) -> SegmentSequence {
    receipt.sequence.expect("a receipt of records")
}

/// One batch of line records.
fn batch(lines: &[&str]) -> StoreBatch {
    let mut bytes = Vec::new();
    let mut ends = Vec::new();
    for line in lines {
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        ends.push(bytes.len());
    }
    StoreBatch::new(source(), Format::Log, bytes, ends)
}

fn request(lines: &[&str]) -> Vec<StoreBatch> {
    vec![batch(lines)]
}

/// One batch holding a single record of `length` bytes.
fn sized(length: usize) -> Vec<StoreBatch> {
    let mut bytes = vec![b'x'; length];
    bytes.push(b'\n');
    let ends = vec![bytes.len()];
    vec![StoreBatch::new(source(), Format::Log, bytes, ends)]
}

/// One batch holding a single record of `length` bytes that compression does not shrink,
/// so a segment's file length follows the record bytes.
fn incompressible(length: usize) -> Vec<StoreBatch> {
    let mut state = 1_u64;
    let mut bytes: Vec<u8> = std::iter::repeat_with(|| splitmix64_next(&mut state).to_le_bytes())
        .flatten()
        .take(length)
        .collect();
    bytes.push(b'\n');
    let ends = vec![bytes.len()];
    vec![StoreBatch::new(source(), Format::Log, bytes, ends)]
}

/// The records of one segment file, read back as text.
fn stored(dir: &Path, sequence: SegmentSequence) -> Vec<String> {
    let bytes = fs::read(dir.join(sequence.file_name())).expect("the segment file");
    let segment = read(&bytes, sequence).expect("the segment reads");
    segment
        .pages
        .iter()
        .flat_map(|page| page.records())
        .map(|record| String::from_utf8_lossy(record).trim_end().to_owned())
        .collect()
}

/// Wait until `ready` holds. The wait is for a logical state; the limit only turns
/// a hang into a failure.
fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    let limit = Instant::now() + Duration::from_secs(60);
    while !ready() {
        assert!(
            Instant::now() < limit,
            "no progress while waiting for {what}"
        );
        thread::yield_now();
    }
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("the directory lists")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

/// The writer thread's core over `dir`, for a test that hands it whole flushes, with the
/// commands it sends to the sync thread and its counters.
fn bare_core(
    dir: &Path,
    plan: &Arc<Plan>,
) -> (Core, mpsc::Receiver<SyncCommand>, Arc<SharedStats>) {
    let clock = TestClock::at(T0);
    let stats = Arc::new(SharedStats::default());
    let config = config();
    let queue = Arc::new(Queue::new(&config));
    let (sync, commands) = mpsc::channel();
    let catalog = Arc::new(Mutex::new(
        Catalog::load(dir, &[]).expect("an empty catalogue loads"),
    ));
    let counts = catalog
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .counts();
    let wiring = Wiring {
        queue,
        sync,
        stats: Arc::clone(&stats),
        catalog: Arc::clone(&catalog),
        counts,
        held: Arc::default(),
        tail: Arc::new(super::tail::Tail::default()),
    };
    let core = Core::new(
        dir.to_path_buf(),
        &config,
        None,
        None,
        clock,
        faulty_create(plan),
        wiring,
        crate::SpaceFloor::new(dir, config.min_free),
    );
    (core, commands, stats)
}

/// INVARIANT: a segment closes when its record count reaches the bound, and not
/// before; the next request opens a new segment of a higher sequence; both segments
/// read back whole.
#[test]
fn a_segment_rolls_when_it_reaches_the_record_bound() {
    let fixture = Fixture::new(StoreConfig {
        segment_records: 5,
        ..config()
    });
    let first = fixture.append(&["a", "b", "c"]).expect("appended");
    fixture.store.tick();
    assert_eq!(fixture.store.stats().rolls.records, 0, "below the bound");
    let second = fixture.append(&["d", "e"]).expect("appended");
    assert_eq!(seq(&second), seq(&first));
    fixture.store.tick();
    let stats = fixture.store.stats();
    assert_eq!(stats.rolls.records, 1);
    assert_eq!(stats.rolls.bytes + stats.rolls.age, 0);

    let third = fixture.append(&["f"]).expect("appended");
    assert!(seq(&third) > seq(&first));
    assert_eq!(fixture.stored(seq(&first)), ["a", "b", "c", "d", "e"]);
    assert_eq!(fixture.stored(seq(&third)), ["f"]);
}

/// INVARIANT: a segment closes when its page count reaches the bound, and not before, whatever
/// number of records the pages hold.
#[test]
fn a_segment_rolls_when_it_reaches_the_page_bound() {
    let fixture = Fixture::new(StoreConfig {
        segment_pages: 2,
        ..config()
    });
    let first = fixture.append(&["a", "b", "c"]).expect("appended");
    fixture.store.tick();
    assert_eq!(fixture.store.stats().rolls.pages, 0, "below the bound");
    let second = fixture.append(&["d"]).expect("appended");
    assert_eq!(seq(&second), seq(&first));
    fixture.store.tick();
    let stats = fixture.store.stats();
    assert_eq!(stats.rolls.pages, 1);
    assert_eq!(stats.rolls.records + stats.rolls.bytes + stats.rolls.age, 0);
    let third = fixture.append(&["e"]).expect("appended");
    assert!(seq(&third) > seq(&first));
    assert_eq!(fixture.stored(seq(&first)), ["a", "b", "c", "d"]);
}

/// INVARIANT: a segment closes when its file length reaches the byte bound, and not
/// before.
#[test]
fn a_segment_rolls_when_it_reaches_the_byte_bound() {
    let fixture = Fixture::new(StoreConfig {
        segment_bytes: 50_000,
        ..config()
    });
    let first = fixture.append_incompressible(10_000);
    fixture.store.tick();
    assert_eq!(fixture.store.stats().rolls.bytes, 0, "below the bound");
    let second = fixture.append_incompressible(60_000);
    assert_eq!(seq(&second), seq(&first));
    fixture.store.tick();
    let stats = fixture.store.stats();
    assert_eq!(stats.rolls.bytes, 1);
    assert_eq!(stats.rolls.records + stats.rolls.age, 0);
    let third = fixture.append_incompressible(100);
    assert!(seq(&third) > seq(&first));
}

impl Fixture {
    fn append_incompressible(&self, length: usize) -> AppendReceipt {
        self.store
            .appender()
            .append(incompressible(length))
            .expect("appended")
    }
}

/// INVARIANT: a segment closes when the clock reaches the age bound counted from
/// its first flush's receipt time, with no request to wake the writer thread; a
/// clock that reads earlier than the first flush is an age of zero.
#[test]
fn a_segment_rolls_when_the_clock_reaches_its_age_bound() {
    let fixture = Fixture::new(config());
    let first = fixture.append(&["a"]).expect("appended");
    assert_eq!(first.received_at_ms, T0);

    fixture.clock.set(T0 - 1_000);
    fixture.store.tick();
    fixture.clock.set(T0 + 59_999);
    fixture.store.tick();
    assert_eq!(fixture.store.stats().rolls.age, 0, "one millisecond short");

    fixture.clock.set(T0 + 60_000);
    fixture.store.tick();
    assert_eq!(fixture.store.stats().rolls.age, 1);
    let second = fixture.append(&["b"]).expect("appended");
    assert!(seq(&second) > seq(&first));
    assert_eq!(fixture.stored(seq(&first)), ["a"]);
}

/// INVARIANT: whatever closes a segment, the next segment starts its own page and
/// ordinal numbering at zero, and each segment's pages hold exactly the records it
/// was given, in order.
#[test]
fn a_roll_by_records_bytes_or_age_starts_the_next_segment_at_ordinal_zero() {
    type Roll = fn(&Fixture);
    let rolls: [(StoreConfig, Roll); 3] = [
        (
            StoreConfig {
                segment_records: 2,
                ..config()
            },
            |_| {},
        ),
        (
            StoreConfig {
                segment_bytes: 1,
                ..config()
            },
            |_| {},
        ),
        (config(), |fixture| {
            fixture.clock.set(T0 + 60_000);
        }),
    ];
    for (config, advance) in rolls {
        let fixture = Fixture::new(config);
        let first = fixture.append(&["a", "b"]).expect("appended");
        advance(&fixture);
        fixture.store.tick();
        let second = fixture.append(&["c", "d", "e"]).expect("appended");
        assert!(seq(&second) > seq(&first), "the segment rolled");
        for (sequence, records) in [(seq(&first), 2_u64), (seq(&second), 3)] {
            let bytes = fs::read(fixture.dir.path().join(sequence.file_name())).expect("a file");
            let segment = read(&bytes, sequence).expect("the segment reads");
            assert_eq!(segment.records(), records);
            assert_eq!(segment.pages[0].first.get(), 0, "ordinals restart at zero");
        }
        assert_eq!(fixture.stored(seq(&first)), ["a", "b"]);
        assert_eq!(fixture.stored(seq(&second)), ["c", "d", "e"]);
        assert_eq!(second.ranges[0].start.get(), 0);
    }
}

/// INVARIANT: a store that has received no record creates no segment file, however
/// long it idles and whether it is ticked or shut down.
#[test]
fn an_idle_store_creates_no_segment_file() {
    let fixture = Fixture::new(config());
    fixture.clock.set(T0 + 10 * 60_000);
    fixture.store.tick();
    let dir = fixture.dir;
    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    assert_eq!(entries(dir.path()), ["lock"]);
    assert!(matches!(shutdown.closed, Ok(None)));
    assert_eq!(shutdown.stats.rolls, super::RollCounts::default());
}

/// INVARIANT: a record over the record bound refuses its whole request with a
/// non-retryable `RESOURCE_LIMIT`, counts the refusal once, stores none of the
/// request's records and leaves the open segment and later requests unaffected; a
/// record of exactly the bound is stored.
#[test]
fn a_record_over_the_record_bound_is_refused_counted_and_writes_nothing() {
    use crate::segment::layout::RECORD_BYTES_MAX;
    let fixture = Fixture::new(config());
    let before = fixture.append(&["kept"]).expect("appended");
    let length = |sequence: SegmentSequence| {
        fs::metadata(fixture.dir.path().join(sequence.file_name()))
            .expect("the segment file")
            .len()
    };
    let size = length(seq(&before));

    // `sized` adds the newline, so this record is one byte over the bound.
    let mut over = request(&["innocent"]);
    over.extend(sized(RECORD_BYTES_MAX));
    let error = fixture.store.appender().append(over).unwrap_err();
    assert_eq!(error.code, "RESOURCE_LIMIT");
    assert!(!error.is_retryable());
    let stats = fixture.store.stats();
    assert_eq!((stats.refused_over_limit, stats.requests), (1, 1));
    assert_eq!(length(seq(&before)), size, "nothing was written");
    assert_eq!(fixture.stored(seq(&before)), ["kept"]);

    let exact = sized(RECORD_BYTES_MAX - 1);
    let receipt = fixture.store.appender().append(exact).expect("appended");
    assert_eq!(seq(&receipt), seq(&before));
    assert_eq!(fixture.store.stats().refused_over_limit, 1);
    fixture.append(&["after"]).expect("the store still appends");
    let stored = fixture.stored(seq(&before));
    assert_eq!(stored.len(), 3);
    assert_eq!((stored[0].as_str(), stored[2].as_str()), ("kept", "after"));
}

/// INVARIANT: a request that holds no record writes nothing and creates no segment:
/// its receipt has no sequence and empty ranges, and the store's file set is unchanged.
#[test]
fn a_request_with_no_record_creates_no_segment() {
    let fixture = Fixture::new(config());
    let appender = fixture.store.appender();
    let receipt = appender
        .append(vec![batch(&[]), batch(&[])])
        .expect("a request with no record gets its receipt");
    assert_eq!(receipt.sequence, None);
    assert!(receipt.ranges.iter().all(|range| range.is_empty()));
    assert_eq!(receipt.ranges.len(), 2);
    let dir = fixture.dir;
    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    assert_eq!(entries(dir.path()), ["lock"]);
    assert!(matches!(shutdown.closed, Ok(None)));
}

/// INVARIANT: a failed write fails its flush's requests as retryable
/// `STORAGE_PRESSURE`, cuts the flush out of the segment and closes it; the next
/// request succeeds in a new segment; both segments read back whole.
#[test]
fn a_failed_write_fails_its_requests_and_the_next_request_uses_a_new_segment() {
    let fixture = Fixture::new(config());
    let first = fixture.append(&["alpha", "beta"]).expect("appended");
    fixture
        .plan
        .faults(0)
        .write
        .store(WRITE_REFUSED, Ordering::SeqCst);

    let error = fixture.append(&["gamma"]).expect_err("the write fails");
    assert_eq!(error.code, "STORAGE_PRESSURE");
    assert!(error.is_retryable());

    let next = fixture.append(&["delta"]).expect("appended");
    assert!(seq(&next) > seq(&first));
    let dir = fixture.dir.path().to_path_buf();
    // The failed segment closes on the writer thread; shutdown waits for that close
    // before it returns the counters.
    let stats = fixture
        .store
        .shutdown()
        .expect("the store shuts down")
        .stats;
    assert_eq!(stored(&dir, seq(&first)), ["alpha", "beta"]);
    assert_eq!(stored(&dir, seq(&next)), ["delta"]);
    assert_eq!(stats.failed_writes, 1);
    assert_eq!(stats.rolls.failure, 1);
    assert_eq!(
        stats.unknown_durability_records, 0,
        "the closing sync covers it"
    );
}

/// INVARIANT: a sync that fails on the sync thread fails no request. The segment
/// closes, its records past the last successful sync are counted once as of unknown
/// durability, it reads back whole, and the next request succeeds in a new segment.
#[test]
fn a_failed_sync_fails_no_request_and_counts_the_records_since_the_last_sync() {
    let fixture = Fixture::new(config());
    let first = fixture.append(&["a", "b", "c"]).expect("appended");
    fixture.store.sync_now();
    fixture.append(&["d", "e"]).expect("appended");
    fixture
        .plan
        .faults(0)
        .sync_data
        .store(true, Ordering::SeqCst);
    fixture.store.sync_now();
    fixture.store.tick();

    let stats = fixture.store.stats();
    assert_eq!((stats.syncs, stats.failed_syncs), (2, 1));
    assert_eq!(stats.unknown_durability_records, 2);
    assert_eq!((stats.failed_writes, stats.rolls.failure), (0, 1));
    assert_eq!(fixture.stored(seq(&first)), ["a", "b", "c", "d", "e"]);

    let next = fixture.append(&["f"]).expect("appended");
    assert!(seq(&next) > seq(&first));
    assert_eq!(fixture.stored(seq(&next)), ["f"]);
}

/// INVARIANT: a flush that a segment refuses because a sync failure stands wrote
/// nothing, so it moves once to the next segment and its request succeeds.
#[test]
fn a_flush_refused_for_a_standing_sync_failure_moves_to_the_next_segment() {
    let dir = tempfile::tempdir().expect("a directory");
    let plan = Arc::new(Plan::default());
    let (mut core, commands, stats) = bare_core(dir.path(), &plan);
    let flush = |core: &mut Core, lines: &[&str]| {
        let (reply, answer) = mpsc::channel();
        core.flush(vec![Request::new(request(lines), reply)], T0);
        answer.recv().expect("the flush gets a result")
    };

    let first = flush(&mut core, &["a", "b"]).expect("appended");
    let SyncCommand::Replace(_, handle) = commands.recv().expect("a handle") else {
        panic!("the first command hands over the segment's handle")
    };
    plan.faults(0).sync_data.store(true, Ordering::SeqCst);
    handle.sync().expect_err("the sync fails");

    let second = flush(&mut core, &["c"]).expect("the moved flush succeeds");
    assert!(seq(&second) > seq(&first));
    assert_eq!(stored(dir.path(), seq(&first)), ["a", "b"]);
    assert_eq!(stored(dir.path(), seq(&second)), ["c"]);
    drop(core);
    let counted = stats.snapshot();
    assert_eq!(counted.failed_syncs, 1);
    assert_eq!(counted.unknown_durability_records, 2);
    assert_eq!(counted.requests, 2);
}

/// INVARIANT: a write failure followed by a failed closing sync counts every record
/// past the last successful sync as of unknown durability.
#[test]
fn a_failed_write_and_a_failed_closing_sync_count_the_records_past_the_last_sync() {
    let fixture = Fixture::new(config());
    let first = fixture.append(&["a", "b"]).expect("appended");
    fixture.store.sync_now();
    fixture.append(&["c", "d", "e"]).expect("appended");
    let faults = fixture.plan.faults(0);
    faults.write.store(WRITE_REFUSED, Ordering::SeqCst);
    faults.sync_all.store(true, Ordering::SeqCst);

    let error = fixture.append(&["f"]).expect_err("the write fails");
    assert_eq!(error.code, "STORAGE_PRESSURE");
    // The failed segment is closed on the writer thread; shutdown waits for that close
    // before it returns the counters.
    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    let stats = shutdown.stats;
    assert_eq!(stats.failed_writes, 1);
    assert_eq!(stats.failed_syncs, 1);
    assert_eq!(stats.unknown_durability_records, 3);
    assert_eq!(
        stored(fixture.dir.path(), seq(&first)),
        ["a", "b", "c", "d", "e"]
    );
}

/// INVARIANT: a segment that cannot be created answers its request as retryable
/// `STORAGE_PRESSURE`, and the failed attempt consumes its sequence: the next
/// request succeeds in a segment of a higher sequence.
#[test]
fn a_failed_create_fails_its_request_and_consumes_its_sequence() {
    let fixture = Fixture::new(config());
    fixture.plan.refuse.store(1, Ordering::SeqCst);

    let error = fixture.append(&["a"]).expect_err("the create fails");
    assert_eq!(error.code, "STORAGE_PRESSURE");
    assert!(error.is_retryable());

    let next = fixture.append(&["b"]).expect("appended");
    let attempts = fixture.plan.attempts();
    assert_eq!(attempts.len(), 2);
    assert!(seq(&next) > attempts[0], "the failed sequence is spent");
    assert_eq!(fixture.stored(seq(&next)), ["b"]);
}

/// INVARIANT: a directory holding any entry that is not a segment file or the lock
/// file is refused with the entry named, before the store creates anything in it.
#[test]
fn a_directory_with_an_unknown_entry_is_refused() {
    for name in ["notes.txt", "1.gts", "00000000000000000001.gts.tmp"] {
        let dir = tempfile::tempdir().expect("a directory");
        fs::write(dir.path().join(name), b"x").expect("the entry");
        let error = SegmentStore::open(dir.path(), config(), TestClock::at(T0))
            .expect_err("the directory is refused");
        assert!(error.message.contains(name), "{}", error.message);
        assert_eq!(entries(dir.path()), [name], "nothing is created in it");
    }
}

/// INVARIANT: one store owns a directory at a time, and shutdown releases it.
#[test]
fn a_second_store_on_one_directory_is_refused_until_the_first_shuts_down() {
    let dir = tempfile::tempdir().expect("a directory");
    let first = SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("opens");
    let error = SegmentStore::open(dir.path(), config(), TestClock::at(T0))
        .expect_err("the directory is in use");
    assert!(
        error.message.contains(&dir.path().display().to_string()),
        "{}",
        error.message
    );
    first.shutdown().expect("the store shuts down");
    SegmentStore::open(dir.path(), config(), TestClock::at(T0))
        .expect("the lock is released")
        .shutdown()
        .expect("the store shuts down");
}

/// A valid segment file of `sequence` holding one flush, closed.
fn written_segment(dir: &Path, sequence: SegmentSequence) -> PathBuf {
    let mut writer = SegmentWriter::create(dir, sequence).expect("a segment");
    let source = source();
    let (bytes, ends) = (b"one\ntwo\n".to_vec(), vec![4, 8]);
    writer
        .append(&[crate::segment::SegmentBatch::new(
            &source,
            Format::Log,
            T0,
            &bytes,
            &ends,
        )])
        .expect("a flush");
    writer.close().expect("closes");
    dir.join(sequence.file_name())
}

/// INVARIANT: a highest segment that ends in a torn frame, a header prefix or a zero
/// tail opens, and its recovery truncates it to its whole pages: the file reads back
/// the records it held before the cut, no byte follows its last frame, and nothing is
/// written beside the segments.
#[test]
fn a_highest_segment_with_a_torn_or_zero_tail_is_truncated_to_its_whole_pages() {
    for (cut, expected) in [
        (Cut::Header(10), 0),
        (Cut::Torn(3), 1),
        (Cut::Zeros(7), 1),
        (Cut::Zeros(4096), 1),
    ] {
        let dir = tempfile::tempdir().expect("a directory");
        let sequence = SegmentSequence::new(T0 - 5);
        let path = written_segment(dir.path(), sequence);
        let whole = fs::read(&path).expect("the file");
        let damaged = match cut {
            Cut::Header(kept) => whole[..kept].to_vec(),
            Cut::Torn(lost) => whole[..whole.len() - lost].to_vec(),
            Cut::Zeros(count) => [whole.clone(), vec![0; count]].concat(),
        };
        fs::write(&path, &damaged).expect("the damaged file");

        let store = SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("opens");
        let receipt = store.appender().append(request(&["a"])).expect("appended");
        assert!(seq(&receipt) > sequence);
        store.shutdown().expect("the store shuts down");
        let segment = fs::read(&path).expect("the segment");
        let read = read(&segment, sequence).expect("the kept prefix reads back");
        assert_eq!(read.end.trailing_bytes, 0, "{cut:?}");
        assert_eq!(read.pages.len(), expected, "{cut:?}");
        assert!(whole.starts_with(&segment), "{cut:?}");
        let names = entries(dir.path());
        assert!(
            names.iter().all(|name| {
                name.ends_with(".gts")
                    || name.ends_with(".receipts")
                    || name == "lock"
                    || name == "state"
            }),
            "{names:?}"
        );
    }
}

/// How a segment is damaged in a test.
#[derive(Clone, Copy, Debug)]
enum Cut {
    /// The file is cut to this many bytes.
    Header(usize),
    /// This many bytes are cut off the end.
    Torn(usize),
    /// This many zero bytes follow the end.
    Zeros(usize),
}

/// INVARIANT: a damaged frame before the cut refuses the open, names the file and
/// leaves the file unchanged, so a torn tail is never truncated off a segment that
/// holds damage.
#[test]
fn a_damaged_frame_before_a_torn_tail_refuses_the_open_and_leaves_the_file_unchanged() {
    let dir = tempfile::tempdir().expect("a directory");
    let sequence = SegmentSequence::new(T0 - 5);
    let path = written_segment(dir.path(), sequence);
    let mut damaged = fs::read(&path).expect("the file");
    damaged[40] ^= 0xFF;
    damaged.resize(damaged.len() + 16, 0);
    fs::write(&path, &damaged).expect("the damaged file");

    let error = SegmentStore::open(dir.path(), config(), TestClock::at(T0))
        .expect_err("the open refuses the damage");
    assert!(
        error.message.contains(&path.display().to_string()),
        "{}",
        error.message
    );
    assert_eq!(fs::read(&path).expect("the segment"), damaged);
}

/// INVARIANT: a damaged length that claims the flushes after it refuses the open and leaves the
/// file unchanged.
#[test]
fn a_damaged_length_before_whole_flushes_refuses_the_open_and_leaves_the_file_unchanged() {
    let dir = tempfile::tempdir().expect("a directory");
    let sequence = SegmentSequence::new(T0 - 5);
    let mut writer = SegmentWriter::create(dir.path(), sequence).expect("a segment");
    let source = source();
    // Bytes that compression does not shrink, so the first page is stored as it is.
    let mut state = 1_u64;
    let first = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    })
    .take(125)
    .flatten()
    .collect::<Vec<u8>>();
    for bytes in [&first[..], b"second", b"third"] {
        let ends = [bytes.len()];
        let batch = crate::segment::SegmentBatch::new(&source, Format::Opaque, T0, bytes, &ends);
        writer.append(&[batch]).expect("a flush");
    }
    writer.close().expect("closes");
    let path = dir.path().join(sequence.file_name());
    let mut damaged = fs::read(&path).expect("the file");
    // The head of the byte string that holds the first record's 1,000 bytes.
    let head = [0x59, 0x03, 0xe8];
    let at = damaged
        .windows(head.len())
        .position(|window| window == head)
        .expect("the first record is stored as it is");
    damaged[at + 1] = 0x7f;
    fs::write(&path, &damaged).expect("the damaged file");

    let opened = SegmentStore::open(dir.path(), config(), TestClock::at(T0));
    assert!(
        fs::read(&path).expect("the segment") == damaged,
        "the open dropped bytes"
    );
    let error = opened.expect_err("the open refuses the damage");
    assert!(
        error.message.contains(&path.display().to_string())
            && error.message.contains("whole frames follow"),
        "{}",
        error.message
    );
}

/// INVARIANT: a segment the state file does not describe is read at open with the same
/// tail recovery as the highest segment, and its catalogued size is its size after the
/// truncate.
#[test]
fn a_segment_the_state_file_does_not_describe_recovers_its_tail_at_open() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let lower = seq(&store.appender().append(request(&["a"])).expect("appended"));
    let highest = seq(&store.appender().append(request(&["b"])).expect("appended"));
    store.shutdown().expect("the store shuts down");
    let lower_path = dir.path().join(lower.file_name());
    let whole = fs::read(&lower_path).expect("the lower segment");
    let mut padded = whole.clone();
    padded.resize(padded.len() + 8, 0);
    fs::write(&lower_path, &padded).expect("the padded lower segment");
    let bytes = u64::try_from(whole.len()).expect("a length") + file_len(dir.path(), highest);

    fs::remove_file(dir.path().join("state")).expect("the state file is removed");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    assert_eq!(store.catalog_bytes(), bytes);
    store.shutdown().expect("the store shuts down");
    assert_eq!(fs::read(&lower_path).expect("the lower segment"), whole);
}

/// INVARIANT: a highest segment the reader refuses fails the open, with the file
/// named, and the store neither removes nor rewrites it.
#[test]
fn a_refused_highest_segment_fails_the_open_and_is_not_modified() {
    let dir = tempfile::tempdir().expect("a directory");
    let sequence = SegmentSequence::new(T0);
    let path = dir.path().join(sequence.file_name());
    let garbage = vec![0xAB; 4096];
    fs::write(&path, &garbage).expect("the file");

    let error = SegmentStore::open(dir.path(), config(), TestClock::at(T0))
        .expect_err("the segment is refused");
    assert_eq!(error.code, "EVIDENCE_UNAVAILABLE");
    assert!(
        error.message.contains(&path.display().to_string()),
        "{}",
        error.message
    );
    assert_eq!(fs::read(&path).expect("the file"), garbage);
}

/// INVARIANT: a clock that reads behind the highest sequence on disk still yields a
/// higher sequence.
#[test]
fn a_clock_behind_the_highest_sequence_still_yields_a_higher_sequence() {
    let dir = tempfile::tempdir().expect("a directory");
    let highest = SegmentSequence::new(T0 + 1_000_000);
    written_segment(dir.path(), highest);
    let store = SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("opens");
    let receipt = store.appender().append(request(&["a"])).expect("appended");
    assert_eq!(seq(&receipt).get(), highest.get() + 1);
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: shutdown appends every queued request before it closes the segment,
/// and a request that arrives after it starts returns `SHUTTING_DOWN`.
#[test]
fn shutdown_appends_what_is_queued_and_then_refuses_requests() {
    let fixture = Fixture::new(config());
    let appender = fixture.store.appender();
    let first = fixture.append(&["w"]).expect("appended");
    let (entered, held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    fixture.plan.faults(0).on_write.set(move || {
        entered.send(()).expect("the test listens");
        released.recv().expect("the test releases the write");
    });
    let queue = Arc::clone(&appender.queue);
    let (dir, store) = (fixture.dir, fixture.store);
    let receipts = thread::scope(|scope| {
        let held_flush = {
            let appender = appender.clone();
            scope.spawn(move || appender.append(request(&["a"])))
        };
        held.recv().expect("the first flush is held in its write");
        let queued: Vec<_> = ["b", "c"]
            .into_iter()
            .map(|line| {
                let appender = appender.clone();
                scope.spawn(move || appender.append(request(&[line])))
            })
            .collect();
        wait_for("both requests to queue", || queue.queued() == 2);
        let stopping = scope.spawn(move || store.shutdown());
        wait_for("admission to stop", || !queue.admitting());
        release.send(()).expect("the write waits");
        let receipts: Vec<_> = std::iter::once(held_flush)
            .chain(queued)
            .map(|handle| handle.join().expect("an appender").expect("appended"))
            .collect();
        (receipts, stopping.join().expect("shutdown"))
    });
    let (receipts, shutdown) = receipts;
    let shutdown = shutdown.expect("the store shuts down");
    assert!(receipts.iter().all(|receipt| seq(receipt) == seq(&first)));
    let closed = shutdown
        .closed
        .expect("closes")
        .expect("a segment was open");
    assert_eq!(closed.records, 4);
    assert_eq!(stored(dir.path(), seq(&first)).len(), 4);

    let error = appender
        .append(request(&["late"]))
        .expect_err("the store is shut down");
    assert_eq!(error.code, "SHUTTING_DOWN");
}

/// INVARIANT: a request that finds the queue full for the whole admission wait is
/// refused with a retryable `RESOURCE_LIMIT` and counted, none of its records is
/// stored, and the requests behind and after it are still admitted.
#[test]
fn a_request_waiting_past_the_admission_wait_is_refused_as_retryable_overload() {
    let fixture = Fixture::new(StoreConfig {
        queue_requests: 1,
        admit_wait: Duration::from_millis(100),
        ..config()
    });
    let appender = fixture.store.appender();
    fixture.append(&["w"]).expect("appended");
    let (entered, held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    fixture.plan.faults(0).on_write.set(move || {
        entered.send(()).expect("the test listens");
        released.recv().expect("the test releases the write");
    });
    let queue = Arc::clone(&appender.queue);
    let receipts = thread::scope(|scope| {
        let held_flush = {
            let appender = appender.clone();
            scope.spawn(move || appender.append(request(&["a"])))
        };
        held.recv().expect("the first flush is held in its write");
        let queued = {
            let appender = appender.clone();
            scope.spawn(move || appender.append(request(&["b"])))
        };
        wait_for("the request to queue", || queue.queued() == 1);
        let refused = appender
            .append(request(&["c"]))
            .expect_err("the queue stays full");
        assert_eq!(refused.code, "RESOURCE_LIMIT");
        assert!(refused.is_retryable(), "{refused}");
        release.send(()).expect("the write waits");
        [held_flush, queued].map(|handle| handle.join().expect("an appender").expect("appended"))
    });
    let late = fixture.append(&["d"]).expect("admitted after a refusal");
    assert_eq!(fixture.store.stats().refused_overloaded, 1);
    assert_eq!(seq(&receipts[0]), seq(&late));
    let mut texts = fixture.stored(seq(&late));
    texts.sort();
    assert_eq!(
        texts,
        ["a", "b", "d", "w"],
        "the refused request stored nothing"
    );
}

/// INVARIANT: the scan yields every record of the store, the live prefix included, with its
/// source, format and receipt time, and a rare exact literal selects exactly the records that
/// hold it.
#[test]
fn a_scan_finds_a_rare_exact_literal_among_many_records() {
    let fixture = Fixture::new(config());
    let lines: Vec<String> = (0..300).map(|index| format!("event {index} ok")).collect();
    let mut texts: Vec<&str> = lines.iter().map(String::as_str).collect();
    texts.insert(137, "event rare-token-7f3a failed");
    let receipt = fixture.append(&texts).expect("appended");
    let found = fixture
        .store
        .scan_literal(b"rare-token-7f3a")
        .expect("the scan runs");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].bytes, b"event rare-token-7f3a failed\n");
    assert_eq!(found[0].ordinal.get(), 137);
    assert_eq!(found[0].source, source());
    assert_eq!(found[0].format, Format::Log);
    assert_eq!(found[0].received_at_ms, receipt.received_at_ms);
    let mut all = 0;
    fixture
        .store
        .scan(|_| {
            all += 1;
            std::ops::ControlFlow::Continue(())
        })
        .expect("the scan runs");
    assert_eq!(all, texts.len());
    assert!(
        fixture
            .store
            .scan_literal(b"")
            .expect_err("an empty literal")
            .code
            == "INVALID_ARGUMENT"
    );
}

/// INVARIANT: the records a common phrase selects, across several flushes, are exactly the
/// records an independent exhaustive pass over the same records selects.
#[test]
fn a_common_phrase_selects_what_an_exhaustive_pass_selects() {
    let fixture = Fixture::new(config());
    let phrase = "disk error";
    let mut expected = Vec::new();
    for flush in 0..4 {
        let lines: Vec<String> = (0..120)
            .map(|index| match (flush + index) % 3 {
                0 => format!("{flush}:{index} disk error on sda"),
                1 => format!("{flush}:{index} disk errors"),
                _ => format!("{flush}:{index} diskerror disk  error"),
            })
            .collect();
        let texts: Vec<&str> = lines.iter().map(String::as_str).collect();
        fixture.append(&texts).expect("appended");
        expected.extend(lines.iter().filter(|line| line.contains(phrase)).cloned());
    }
    let found: Vec<String> = fixture
        .store
        .scan_literal(phrase.as_bytes())
        .expect("the scan runs")
        .iter()
        .map(|record| String::from_utf8_lossy(&record.bytes).trim_end().to_owned())
        .collect();
    let exhaustive: Vec<String> = fixture
        .store
        .records_received_between(0, u64::MAX)
        .expect("the exhaustive read")
        .iter()
        .map(|record| String::from_utf8_lossy(&record.bytes).trim_end().to_owned())
        .filter(|line| line.contains(phrase))
        .collect();
    assert!(found.len() > 100, "the phrase is common: {}", found.len());
    assert_eq!(found, exhaustive);
    assert_eq!(found, expected);
}

/// INVARIANT: a literal never matches across two records, nor in the page framing: a
/// literal that spans the end of one record and the start of the next selects neither.
#[test]
fn a_literal_spanning_two_records_is_not_matched() {
    let fixture = Fixture::new(config());
    fixture
        .append(&["xx need", "le yy", "plain"])
        .expect("appended");
    let spans = fixture
        .store
        .scan_literal(b"need\nle")
        .expect("the scan runs");
    assert!(spans.is_empty());
    assert!(
        fixture
            .store
            .scan_literal(b"needle")
            .expect("the scan runs")
            .is_empty()
    );
    let inside = fixture.store.scan_literal(b"need").expect("the scan runs");
    assert_eq!(inside.len(), 1);
    assert_eq!(inside[0].ordinal.get(), 0);
}

/// INVARIANT: a request that is queued when the writer thread stops receives an
/// error instead of waiting for ever, and admission is closed afterwards with that same
/// failure.
#[test]
fn a_request_queued_when_the_writer_stops_receives_an_error() {
    let queue = Queue::new(&config());
    let (reply, answer) = mpsc::channel();
    queue
        .admit(Request::new(request(&["a"]), reply))
        .expect("admitted");
    queue.fail_pending(&Error::new("STORAGE_FAILURE", "the writer stopped"));
    let error = answer
        .recv()
        .expect("the request gets a result")
        .expect_err("with an error");
    assert_eq!(error.code, "STORAGE_FAILURE");
    let (reply, _answer) = mpsc::channel();
    let late = queue
        .admit(Request::new(request(&["b"]), reply))
        .expect_err("admission is closed");
    assert_eq!(late.code, "STORAGE_FAILURE");
}

/// INVARIANT: a refused batch fails only its own request; requests queued around it
/// are appended, together in one flush.
#[test]
fn a_refused_request_does_not_fail_the_requests_queued_around_it() {
    let fixture = Fixture::new(config());
    let appender = fixture.store.appender();
    fixture.append(&["w"]).expect("appended");
    let (entered, held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    fixture.plan.faults(0).on_write.set(move || {
        entered.send(()).expect("the test listens");
        released.recv().expect("the test releases the write");
    });
    let queue = Arc::clone(&appender.queue);
    let refused = StoreBatch::new(source(), Format::Log, b"abc\n".to_vec(), vec![9]);
    let receipts = thread::scope(|scope| {
        let held_flush = {
            let appender = appender.clone();
            scope.spawn(move || appender.append(request(&["held"])))
        };
        held.recv().expect("the flush is held in its write");
        let beside: Vec<_> = ["left", "right"]
            .into_iter()
            .map(|line| {
                let appender = appender.clone();
                scope.spawn(move || appender.append(request(&[line])))
            })
            .collect();
        wait_for("both requests to queue", || queue.queued() == 2);
        let error = appender
            .append(vec![refused])
            .expect_err("the batch is refused");
        assert_eq!(error.code, "INVALID_ARGUMENT");
        release.send(()).expect("the write waits");
        let mut receipts = vec![held_flush.join().expect("an appender").expect("appended")];
        receipts.extend(
            beside
                .into_iter()
                .map(|handle| handle.join().expect("an appender").expect("appended")),
        );
        receipts
    });
    let stats = fixture.store.stats();
    assert_eq!(stats.flushes, 3, "the two queued requests share one flush");
    assert_eq!(stats.records, 4);
    let sequence = seq(&receipts[0]);
    let mut texts = fixture.stored(sequence);
    texts.sort();
    assert_eq!(texts, ["held", "left", "right", "w"]);
}

/// INVARIANT: a clock that reads past the format's last receipt time fails only the
/// requests of that flush, as `STORAGE_FAILURE`; the segment stays open and the
/// next flush after the clock is corrected succeeds in it.
#[test]
fn a_clock_past_the_receipt_time_limit_fails_only_that_flush() {
    let fixture = Fixture::new(config());
    let first = fixture.append(&["a"]).expect("appended");
    fixture.clock.set(RECEIVED_AT_MS_MAX + 1);

    let error = fixture
        .append(&["b"])
        .expect_err("the clock is past the limit");
    assert_eq!(error.code, "STORAGE_FAILURE");
    assert!(error.message.contains("past"), "{}", error.message);

    fixture.clock.set(T0 + 1);
    let next = fixture.append(&["c"]).expect("appended");
    assert_eq!(seq(&next), seq(&first));
    assert_eq!(fixture.stored(seq(&first)), ["a", "c"]);
}

/// INVARIANT: a clock past the format's last receipt time refuses a request that
/// holds no record too, so no receipt carries an unrepresentable receipt time.
#[test]
fn a_clock_past_the_receipt_time_limit_refuses_a_request_with_no_record() {
    let fixture = Fixture::new(config());
    fixture.clock.set(RECEIVED_AT_MS_MAX + 1);

    let error = fixture
        .store
        .appender()
        .append(vec![batch(&[])])
        .expect_err("the clock is past the limit");
    assert_eq!(error.code, "STORAGE_FAILURE");
    let dir = fixture.dir;
    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    assert_eq!(entries(dir.path()), ["lock"]);
    assert!(matches!(shutdown.closed, Ok(None)));
}

/// INVARIANT: the writer thread closes a rolled segment itself, so a roll is
/// acknowledged before its fsync, the next append waits for the fsync, and the roll is
/// counted once the fsync completes.
#[test]
fn a_rolled_segments_fsync_runs_on_the_writer_thread_after_the_roll_is_acknowledged() {
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..config()
    });
    let first = fixture.append(&["a"]).expect("appended");
    let faults = fixture.plan.faults(0);
    let syncs = Arc::new(AtomicUsize::new(0));
    let (held, wait_held) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    {
        let syncs = Arc::clone(&syncs);
        faults.on_sync_all.set(move || {
            // The first sync after the hook is set is the roll's fsync.
            if syncs.fetch_add(1, Ordering::SeqCst) == 0 {
                held.send(()).expect("the test waits for the fsync");
                gate.recv().expect("the test releases the fsync");
            }
        });
    }

    let second = fixture.append(&["b"]).expect("the roll is acknowledged");
    assert_eq!(seq(&second), seq(&first));
    wait_held.recv().expect("the roll's fsync is held");
    assert_eq!(
        fixture.store.stats().rolls.records,
        0,
        "a roll whose fsync is pending is not counted"
    );
    let appender = fixture.store.appender();
    let queue = Arc::clone(&appender.queue);
    let third = thread::scope(|scope| {
        let next = scope.spawn(move || appender.append(request(&["c"])));
        wait_for("the next request to queue behind the fsync", || {
            queue.queued() == 1
        });
        assert_eq!(
            fixture.store.stats().requests,
            2,
            "the writer takes no request"
        );
        release.send(()).expect("the fsync resumes");
        next.join().expect("the append thread ends")
    })
    .expect("appended once the fsync completed");
    assert!(seq(&third) > seq(&second));

    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    assert_eq!(shutdown.stats.rolls.records, 1);
    assert_eq!(stored(fixture.dir.path(), seq(&first)), ["a", "b"]);
    assert_eq!(stored(fixture.dir.path(), seq(&third)), ["c"]);
}

/// INVARIANT: a deferred fsync that fails is counted as a failed sync with its
/// records of unknown durability, is not retried, and the next segment takes the
/// appends.
#[test]
fn a_failed_deferred_fsync_is_counted_and_the_next_segment_takes_the_appends() {
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..config()
    });
    let first = fixture.append(&["a"]).expect("appended");
    fixture
        .plan
        .faults(0)
        .sync_all
        .store(true, Ordering::SeqCst);

    let second = fixture
        .append(&["b"])
        .expect("the roll's fsync is deferred, so the append is acknowledged");
    assert_eq!(seq(&second), seq(&first));
    let third = fixture
        .append(&["c"])
        .expect("appended into the next segment");
    assert!(seq(&third) > seq(&second));

    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    assert_eq!(shutdown.stats.failed_syncs, 1);
    assert_eq!(shutdown.stats.unknown_durability_records, 2);
    assert_eq!(shutdown.stats.rolls.records, 1);
    assert_eq!(stored(fixture.dir.path(), seq(&first)), ["a", "b"]);
    assert_eq!(stored(fixture.dir.path(), seq(&third)), ["c"]);
}

/// INVARIANT: a close that panics does not stop the writer thread. The panicking
/// segment is counted as a failed sync with all its records of unknown durability, and
/// the segments after it are still closed.
#[test]
fn a_close_that_panics_is_counted_and_later_segments_still_close() {
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..config()
    });
    fixture.append(&["a"]).expect("appended");
    fixture
        .plan
        .faults(0)
        .on_sync_all
        .set(|| panic!("the close panics"));
    let first = fixture
        .append(&["b"])
        .expect("the roll is acknowledged before its close");
    let second = fixture
        .append(&["c"])
        .expect("appended into the next segment");
    let third = fixture
        .append(&["d"])
        .expect("the next segment rolls and its seal runs after the panic");
    assert_eq!(seq(&third), seq(&second));

    let shutdown = fixture.store.shutdown().expect("the store shuts down");
    assert_eq!(shutdown.stats.failed_syncs, 1);
    assert_eq!(shutdown.stats.unknown_durability_records, 2);
    assert_eq!(shutdown.stats.rolls.records, 2);
    assert_eq!(stored(fixture.dir.path(), seq(&first)), ["a", "b"]);
    assert_eq!(stored(fixture.dir.path(), seq(&second)), ["c", "d"]);
}
/// The bounds for retention tests: a segment closes after one record, and a closed
/// segment is expired one minute after its receipt time.
fn retention_config() -> StoreConfig {
    StoreConfig {
        segment_records: 1,
        retention: Duration::from_secs(60),
        ..config()
    }
}

/// Run retention against an archive that holds a copy of every segment file in `dir`.
fn retain(store: &SegmentStore, dir: &Path) -> Result<Vec<SegmentSequence>, Error> {
    let archive = tempfile::tempdir().expect("an archive");
    for name in entries(dir) {
        if dir.join(&name).is_file() {
            fs::copy(dir.join(&name), archive.path().join(&name)).expect("a copy");
        }
    }
    let mut pass = ArchivePass::default();
    store.retain(archive.path(), &mut pass)?;
    assert_eq!(pass.failures, []);
    Ok(pass.retired)
}

/// The length of a segment file in `dir`.
fn file_len(dir: &Path, sequence: SegmentSequence) -> u64 {
    fs::metadata(dir.join(sequence.file_name()))
        .expect("the segment file")
        .len()
}

/// The archive copy of the local segment `sequence` in `dir`: its length and digest as the archive
/// verifies them. Retention checks the digest, so a placeholder is not a copy.
fn copy_of(dir: impl AsRef<std::path::Path>, sequence: SegmentSequence) -> ArchiveCopy {
    let bytes = fs::read(dir.as_ref().join(sequence.file_name())).expect("the segment");
    ArchiveCopy {
        bytes: bytes.len() as u64,
        digest: crate::segment::archive::digest_of(&bytes),
    }
}

/// Wait until the catalogue holds `bytes` of closed segments. The writer thread records a
/// close after the writer has handed the segment over, so a test reads the catalogue
/// only once it has that segment's entry.
fn wait_for_catalog(store: &SegmentStore, bytes: u64) {
    wait_for("the writer thread to record its close", || {
        store.catalog_bytes() == bytes
    });
}

/// The records that the read of the retention account counts, or its refusal.
fn accounted(store: &SegmentStore) -> Result<u64, Error> {
    store.record_totals(|| Ok(())).map(|totals| totals.records)
}

/// The sums of `store` from a scan that keeps nothing. `chunk` is the payload chunk size.
fn scanned_totals(store: &SegmentStore, chunk: usize) -> RecordTotals {
    let mut totals = RecordTotals::default();
    store
        .scan(|record| {
            totals.segments += u64::from(record.ordinal.get() == 0);
            totals.records += 1;
            totals.payload_bytes += record.bytes.len() as u64;
            totals.payload_chunks += record.bytes.len().div_ceil(chunk) as u64;
            let at = record.received_at_ms;
            let (least, greatest) = totals.received.unwrap_or((at, at));
            totals.received = Some((least.min(at), greatest.max(at)));
            ControlFlow::Continue(())
        })
        .expect("scanned");
    totals
}

/// INVARIANT: the sums of an account equal a scan of every record, also after a segment was retired
/// and with a segment that is still open, and a source count and an account share one read of a
/// closed segment. Each closed file is made unreadable after the source count, so a second read of
/// one would refuse the account.
#[test]
fn an_account_equals_a_scan_and_uses_the_segments_that_a_source_count_read() {
    let mut config = retention_config();
    config.segment_records = 2;
    let fixture = Fixture::new(config);
    let dir = fixture.dir.path();
    let store = &fixture.store;
    let long = "x".repeat(70_000);
    let first = seq(&fixture.append(&["a", "bc"]).expect("appended"));
    fixture.clock.set(T0 + 10);
    let second = seq(&fixture.append(&["def", &long]).expect("appended"));
    wait_for_catalog(store, file_len(dir, first) + file_len(dir, second));
    fixture.clock.set(T0 + 20);
    let open = seq(&fixture.append(&["g"]).expect("appended"));
    assert!(open > second, "the third segment is open");
    let whole = scanned_totals(store, 65_536);
    assert_eq!(
        (whole.segments, whole.records, whole.payload_chunks),
        (3, 5, 6)
    );

    store.count_sources(None, 8, || Ok(())).expect("counted");
    assert_eq!(store.summarised(), (2, 2));
    for sequence in [first, second] {
        let length = usize::try_from(file_len(dir, sequence)).expect("a length");
        let path = dir.join(sequence.file_name());
        let kept = fs::read(&path).expect("read");
        fs::write(&path, vec![0; length]).expect("overwritten");
        assert_eq!(store.record_totals(|| Ok(())).expect("an account"), whole);
        fs::write(&path, kept).expect("restored");
    }

    store
        .record_archive_copy(first, copy_of(dir, first))
        .expect("marked");
    fixture.clock.set(T0 + 60_000);
    assert_eq!(retain(store, dir).expect("retains"), vec![first]);
    let left = store.record_totals(|| Ok(())).expect("an account");
    assert_eq!(left, scanned_totals(store, 65_536));
    assert_eq!((left.segments, left.records), (2, 3));
}

/// INVARIANT: the retention account is refused when a catalogued segment is not local and no
/// archive can be read to confirm it, so no partial account is published. The source count, which
/// is a listing, names no segment then.
#[test]
fn a_retention_account_without_an_archive_to_confirm_an_absent_segment_is_refused() {
    for configured in [false, true] {
        let fixture = Fixture::new(retention_config());
        if configured {
            fixture
                .store
                .read_archive(fixture.dir.path().to_owned(), || {
                    Err("not mounted".to_owned())
                })
                .expect("an archive");
        }
        let first = seq(&fixture.append(&["a"]).expect("appended"));
        let second = seq(&fixture.append(&["b"]).expect("appended"));
        let dir = fixture.dir.path();
        wait_for_catalog(&fixture.store, file_len(dir, first) + file_len(dir, second));
        assert_eq!(accounted(&fixture.store).expect("a whole account"), 2);

        fs::remove_file(dir.join(first.file_name())).expect("removed");
        let refused = accounted(&fixture.store).expect_err("a partial account");
        assert_eq!(refused.code, "STORAGE_FAILURE", "{configured}");
        let (_, unread) = fixture
            .store
            .count_sources(None, 8, || Ok(()))
            .expect("counted");
        assert!(unread.is_empty(), "{configured}: {unread:?}");
    }
}

/// INVARIANT: a count that is stopped keeps the closed segments it read, and the next one reads only
/// the others. The first segment is made unreadable after its count, so a second read would name it.
#[test]
fn a_stopped_source_count_goes_on_from_the_closed_segments_it_read() {
    let fixture = Fixture::new(retention_config());
    let first = seq(&fixture.append(&["a", "bc"]).expect("appended"));
    let second = seq(&fixture.append(&["d"]).expect("appended"));
    let dir = fixture.dir.path();
    let store = &fixture.store;
    wait_for_catalog(store, file_len(dir, first) + file_len(dir, second));

    let stopped = store.count_sources(None, 8, || {
        if store.counted().is_empty() {
            Ok(())
        } else {
            Err(Error::new("RESULT_EXPIRED", "the lease ended"))
        }
    });
    assert_eq!(stopped.expect_err("stopped").code, "RESULT_EXPIRED");

    let length = usize::try_from(file_len(dir, first)).expect("a length");
    fs::write(dir.join(first.file_name()), vec![0; length]).expect("overwritten");
    let (sources, damaged) = store.count_sources(None, 8, || Ok(())).expect("counted");
    assert!(damaged.is_empty(), "{damaged:?}");
    assert_eq!(sources.values().map(|held| held.records).sum::<u64>(), 3);

    fs::write(dir.join(first.file_name()), b"short").expect("overwritten");
    let (_, damaged) = store.count_sources(None, 8, || Ok(())).expect("counted");
    assert_eq!(damaged.len(), 1, "a file of another length is read again");
}

/// INVARIANT: retention deletes a closed segment whole once it is expired, unpinned
/// and archived at its current length, and the catalogue's bytes are the file lengths.
/// The highest closed segment is never deleted, so the older of two is the one deleted.
#[test]
fn retention_deletes_an_expired_archived_unpinned_segment_whole() {
    let fixture = Fixture::new(retention_config());
    let older = seq(&fixture.append(&["a"]).expect("appended"));
    let newer = seq(&fixture.append(&["b"]).expect("appended"));
    let dir = fixture.dir.path();
    let older_bytes = file_len(dir, older);
    wait_for_catalog(&fixture.store, older_bytes + file_len(dir, newer));
    let path = dir.join(older.file_name());
    fixture
        .store
        .record_archive_copy(
            older,
            ArchiveCopy {
                bytes: older_bytes,
                digest: copy_of(dir, older).digest,
            },
        )
        .expect("marked");

    fixture.clock.set(T0 + 59_999);
    assert!(
        retain(&fixture.store, fixture.dir.path())
            .expect("retains")
            .is_empty()
    );
    assert!(path.exists());

    fixture.clock.set(T0 + 60_000);
    assert_eq!(
        retain(&fixture.store, fixture.dir.path()).expect("retains"),
        vec![older]
    );
    assert!(!path.exists());
    assert_eq!(fixture.store.catalog_bytes(), file_len(dir, newer));
}

/// INVARIANT: over the byte budget, retention deletes the oldest archived, unpinned segments
/// whatever their age, and never an unarchived one. The store is held to its budget by size, the
/// local limit of the shard policy, and no unarchived segment is lost to make room.
#[test]
fn retention_over_the_byte_budget_deletes_the_oldest_archived_segment_and_keeps_an_unarchived_one()
{
    let mut config = retention_config();
    config.byte_budget = u64::MAX;
    let fixture = Fixture::new(config);
    let oldest = seq(&fixture.append(&["a"]).expect("appended"));
    let unarchived = seq(&fixture.append(&["b"]).expect("appended"));
    let highest = seq(&fixture.append(&["c"]).expect("appended"));
    let dir = fixture.dir.path();
    let oldest_bytes = file_len(dir, oldest);
    let unarchived_bytes = file_len(dir, unarchived);
    let highest_bytes = file_len(dir, highest);
    wait_for_catalog(
        &fixture.store,
        oldest_bytes + unarchived_bytes + highest_bytes,
    );
    fixture
        .store
        .record_archive_copy(
            oldest,
            ArchiveCopy {
                bytes: oldest_bytes,
                digest: copy_of(dir, oldest).digest,
            },
        )
        .expect("marked");

    // Not expired: only the size pass can delete anything. Over budget by the oldest alone.
    fixture.clock.set(T0 + 1);
    let budget = unarchived_bytes + highest_bytes;
    let Fixture {
        dir: tmp,
        clock,
        plan,
        store,
    } = fixture;
    drop(store);
    let mut store_config = retention_config();
    store_config.byte_budget = budget;
    let store = SegmentStore::open_with(
        tmp.path(),
        store_config,
        clock.clone(),
        faulty_create(&plan),
    )
    .expect("the store reopens under the budget");
    assert_eq!(retain(&store, tmp.path()).expect("retains"), vec![oldest]);
    assert!(!tmp.path().join(oldest.file_name()).exists());
    assert!(tmp.path().join(unarchived.file_name()).exists());
    assert!(tmp.path().join(highest.file_name()).exists());
    assert_eq!(store.catalog_bytes(), unarchived_bytes + highest_bytes);
}

/// INVARIANT: a segment directory keeps the store identity and role it was first given. The
/// same identity is accepted again; another store or role is refused with `STORE_MISMATCH`
/// and the file is left as it was.
#[test]
fn a_segment_directory_keeps_the_identity_it_was_first_given() {
    let fixture = Fixture::new(config());
    let dir = fixture.dir.path();
    fixture
        .store
        .adopt_identity("store:first", "production")
        .expect("the first identity is written");
    assert!(entries(dir).iter().any(|name| name == "identity"));
    fixture
        .store
        .adopt_identity("store:first", "production")
        .expect("the same identity is accepted");
    let other = fixture
        .store
        .adopt_identity("store:other", "production")
        .expect_err("another store is refused");
    assert_eq!(other.code, "STORE_MISMATCH");
    let role = fixture
        .store
        .adopt_identity("store:first", "scratch")
        .expect_err("another role is refused");
    assert_eq!(role.code, "STORE_MISMATCH");
    assert_eq!(
        fs::read_to_string(dir.join("identity")).expect("the identity file"),
        "store store:first\nrole production\n"
    );
}

/// INVARIANT: a store whose segments have their archive copies never stops intake at its byte
/// budget. Retention makes room before a flush is refused, whatever the age of the segments.
#[test]
fn intake_goes_on_past_the_byte_budget_while_segments_are_archived() {
    let budget = 400_000;
    let fixture = Fixture::new(StoreConfig {
        byte_budget: budget,
        ..retention_config()
    });
    let mut stored = 0;
    for _ in 0..20 {
        let sequence = seq(&fixture.append_incompressible(60_000));
        let bytes = file_len(fixture.dir.path(), sequence);
        stored += bytes;
        wait_for("the segment to close", || {
            let candidates = fixture.store.archive_candidates();
            candidates.iter().any(|(closed, _)| *closed == sequence)
        });
        let copy = ArchiveCopy {
            bytes,
            digest: copy_of(fixture.dir.path(), sequence).digest,
        };
        fixture
            .store
            .record_archive_copy(sequence, copy)
            .expect("marked");
        retain(&fixture.store, fixture.dir.path()).expect("retains");
        assert!(fixture.store.catalog_bytes() <= budget);
    }
    assert!(stored > 2 * budget, "the test did not pass the budget");
}

/// INVARIANT: a flush that would take the closed and open segments past the byte budget is
/// refused as retryable pressure and writes nothing; reads still answer; and once retention
/// returns an archived segment's bytes, the same flush is accepted.
#[test]
fn a_flush_past_the_byte_budget_is_refused_as_pressure_until_retention_returns_bytes() {
    let fixture = Fixture::new(StoreConfig {
        byte_budget: 100_000,
        ..retention_config()
    });
    let dir = fixture.dir.path();
    let older = seq(&fixture.append_incompressible(60_000));
    let older_bytes = file_len(dir, older);
    let newer = seq(&fixture.append(&["b"]).expect("appended"));
    wait_for_catalog(&fixture.store, older_bytes + file_len(dir, newer));
    let entries_before = entries(dir);

    let refused = fixture
        .store
        .appender()
        .append(incompressible(60_000))
        .expect_err("a flush past the budget is refused");
    assert_eq!(refused.code, "STORAGE_PRESSURE");
    assert_eq!(
        entries(dir),
        entries_before,
        "a refused flush writes nothing"
    );
    assert_eq!(fixture.store.stats().refused_pressure, 1);
    assert_eq!(fixture.stored(older).len(), 1, "reads still answer");

    let copy = ArchiveCopy {
        bytes: older_bytes,
        digest: copy_of(fixture.dir.path(), older).digest,
    };
    fixture
        .store
        .record_archive_copy(older, copy)
        .expect("marked");
    fixture.clock.set(T0 + 60_000);
    assert_eq!(
        retain(&fixture.store, fixture.dir.path()).expect("retains"),
        vec![older]
    );
    fixture
        .store
        .appender()
        .append(incompressible(60_000))
        .expect("accepted once retention has returned the bytes");
}

/// INVARIANT: retention keeps a closed segment that is pinned, unarchived, archived at
/// another length or not yet expired, and a pin of a sequence with no closed segment
/// is refused.
#[test]
fn retention_keeps_a_segment_that_is_pinned_unarchived_mismatched_or_unexpired() {
    let fixture = Fixture::new(retention_config());
    let sequence = seq(&fixture.append(&["a"]).expect("appended"));
    let newer = seq(&fixture.append(&["b"]).expect("appended"));
    let dir = fixture.dir.path();
    let bytes = file_len(dir, sequence);
    wait_for_catalog(&fixture.store, bytes + file_len(dir, newer));
    let path = dir.join(sequence.file_name());
    fixture.clock.set(T0 + 60_000);

    assert!(
        retain(&fixture.store, fixture.dir.path())
            .expect("retains")
            .is_empty()
    );

    let copy = |length| ArchiveCopy {
        bytes: length,
        digest: copy_of(dir, sequence).digest,
    };
    fixture
        .store
        .record_archive_copy(sequence, copy(bytes + 1))
        .expect("marked");
    assert!(
        retain(&fixture.store, fixture.dir.path())
            .expect("retains")
            .is_empty()
    );

    fixture
        .store
        .record_archive_copy(sequence, copy(bytes))
        .expect("marked");
    fixture.store.pin(sequence).expect("pinned");
    assert!(
        retain(&fixture.store, fixture.dir.path())
            .expect("retains")
            .is_empty()
    );
    assert!(path.exists());

    fixture.store.unpin(sequence).expect("unpinned");
    fixture.clock.set(T0 + 59_999);
    assert!(
        retain(&fixture.store, fixture.dir.path())
            .expect("retains")
            .is_empty()
    );
    assert!(path.exists());

    let error = fixture
        .store
        .pin(SegmentSequence::new(T0 + 999))
        .expect_err("no closed segment has that sequence");
    assert_eq!(error.code, "INVALID_ARGUMENT");
}

/// INVARIANT: the archive mark, the pin and the receipt range survive a restart in the
/// state file, so retention after a reopen deletes what it would have deleted before.
#[test]
fn the_catalogue_survives_a_restart_with_its_marks_and_receipt_range() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let sequence = seq(&store.appender().append(request(&["a"])).expect("appended"));
    let newer = seq(&store.appender().append(request(&["b"])).expect("appended"));
    let bytes = file_len(dir.path(), sequence);
    wait_for_catalog(&store, bytes + file_len(dir.path(), newer));
    store
        .record_archive_copy(
            sequence,
            ArchiveCopy {
                bytes,
                digest: copy_of(dir.path(), sequence).digest,
            },
        )
        .expect("marked");
    store.pin(sequence).expect("pinned");
    store.shutdown().expect("the store shuts down");

    let store = SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0 + 60_000))
        .expect("reopens");
    assert_eq!(store.catalog_bytes(), bytes + file_len(dir.path(), newer));
    assert!(retain(&store, dir.path()).expect("retains").is_empty());
    store.unpin(sequence).expect("unpinned");
    assert_eq!(retain(&store, dir.path()).expect("retains"), vec![sequence]);
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: the open segment has no catalogue entry, so retention never deletes it
/// and an archive mark or pin of its sequence is refused. The record count covers it and the
/// closed segments of an earlier run, and drops a segment that retention deletes.
#[test]
fn retention_never_deletes_or_marks_the_open_segment() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let older = seq(&store.appender().append(request(&["a"])).expect("appended"));
    let newer = seq(&store.appender().append(request(&["b"])).expect("appended"));
    store.shutdown().expect("the store shuts down");

    let config = StoreConfig {
        segment_records: 100,
        ..retention_config()
    };
    let store =
        SegmentStore::open(dir.path(), config, TestClock::at(T0 + 60_000)).expect("reopens");
    let open = seq(&store.appender().append(request(&["c"])).expect("appended"));
    // Two closed segments recorded before the restart, and the open one.
    assert_eq!(store.record_count(), 3);
    let copy = ArchiveCopy {
        bytes: file_len(dir.path(), older),
        digest: copy_of(dir.path(), older).digest,
    };
    store
        .record_archive_copy(older, copy.clone())
        .expect("marked");
    assert_eq!(retain(&store, dir.path()).expect("retains"), vec![older]);
    assert_eq!(store.record_count(), 2, "a deleted segment is not counted");
    assert!(dir.path().join(newer.file_name()).exists());
    assert!(dir.path().join(open.file_name()).exists());
    let error = store
        .record_archive_copy(open, copy)
        .expect_err("the open segment has no entry");
    assert_eq!(error.code, "INVALID_ARGUMENT");
    let error = store.pin(open).expect_err("the open segment has no entry");
    assert_eq!(error.code, "INVALID_ARGUMENT");
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a closed segment the state file does not describe is read at open and
/// catalogued, so a lost state file loses no segment from the catalogue, below the
/// highest segment as well as the highest.
#[test]
fn a_segment_the_state_file_does_not_describe_is_catalogued_at_open() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let lower = seq(&store.appender().append(request(&["a"])).expect("appended"));
    let highest = seq(&store.appender().append(request(&["b"])).expect("appended"));
    store.shutdown().expect("the store shuts down");
    let bytes = file_len(dir.path(), lower) + file_len(dir.path(), highest);

    fs::remove_file(dir.path().join("state")).expect("the state file is removed");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    assert_eq!(store.catalog_bytes(), bytes);
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a close that fails is recorded from its segment file when it closes, so
/// the catalogue holds the segment before the next open reads it.
#[test]
fn a_failed_close_is_recorded_from_its_file_when_it_closes() {
    let fixture = Fixture::new(config());
    let failed = seq(&fixture.append(&["alpha", "beta"]).expect("appended"));
    fixture
        .plan
        .faults(0)
        .write
        .store(WRITE_REFUSED, Ordering::SeqCst);
    fixture.append(&["gamma"]).expect_err("the write fails");
    let dir = fixture.dir.path().to_path_buf();
    fixture.store.shutdown().expect("the store shuts down");

    let state = fs::read_to_string(dir.join("state")).expect("the state file");
    let prefix = format!("segment {} ", failed.get());
    assert!(
        state.lines().any(|line| line.starts_with(&prefix)),
        "the failed close is in the state file:\n{state}"
    );
}

/// INVARIANT: a close whose own sync fails is recorded with unknown durability. The
/// segment counts in the catalogue and keeps that mark across a restart, and it is
/// refused for archive, so retention never deletes it.
#[test]
fn a_close_whose_sync_fails_is_counted_with_unknown_durability_and_never_archived() {
    let fixture = Fixture::new(config());
    let failed = seq(&fixture.append(&["alpha", "beta"]).expect("appended"));
    fixture
        .plan
        .faults(0)
        .sync_all
        .store(true, Ordering::SeqCst);
    let dir = fixture.dir.path().to_path_buf();
    fixture.store.shutdown().expect("the store shuts down");
    let bytes = file_len(&dir, failed);

    let state = fs::read_to_string(dir.join("state")).expect("the state file");
    let prefix = format!("segment {} ", failed.get());
    let line = state
        .lines()
        .find(|line| line.starts_with(&prefix))
        .expect("the failed close is recorded");
    assert_eq!(
        line.split_whitespace().nth(7),
        Some("0"),
        "the durability field is 0: {line}"
    );

    let store = SegmentStore::open(&dir, config(), TestClock::at(T0)).expect("reopens");
    assert_eq!(store.catalog_bytes(), bytes);
    let error = store
        .record_archive_copy(
            failed,
            ArchiveCopy {
                bytes,
                digest: "sha256-test".to_owned(),
            },
        )
        .expect_err("a segment of unknown durability is not archived");
    assert_eq!(error.code, "INVALID_ARGUMENT");
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: the highest closed segment is never deleted, even when it is expired and
/// archived at its current length, because its sequence is the floor against reuse
/// after a restart.
#[test]
fn the_highest_closed_segment_is_kept_when_it_is_expired_and_archived() {
    let fixture = Fixture::new(retention_config());
    let older = seq(&fixture.append(&["a"]).expect("appended"));
    let newer = seq(&fixture.append(&["b"]).expect("appended"));
    let dir = fixture.dir.path();
    wait_for_catalog(&fixture.store, file_len(dir, older) + file_len(dir, newer));
    for sequence in [older, newer] {
        fixture
            .store
            .record_archive_copy(
                sequence,
                ArchiveCopy {
                    bytes: file_len(dir, sequence),
                    digest: copy_of(dir, sequence).digest,
                },
            )
            .expect("marked");
    }

    fixture.clock.set(T0 + 60_000);
    assert_eq!(
        retain(&fixture.store, fixture.dir.path()).expect("retains"),
        vec![older]
    );
    assert!(dir.join(newer.file_name()).exists());
    assert_eq!(fixture.store.catalog_bytes(), file_len(dir, newer));
}

/// INVARIANT: a state save that fails is logged and fails no append; the segment stays
/// uncatalogued until the next open reads it, and that open catalogues it.
#[test]
fn a_state_save_that_fails_leaves_the_segment_for_the_next_open() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    // A directory where the save writes its temporary file makes every save fail.
    fs::create_dir(dir.path().join("state.tmp")).expect("the blocking directory");
    let sequence = seq(&store.appender().append(request(&["a"])).expect("appended"));
    store
        .shutdown()
        .expect("a failed save does not fail the shutdown");
    fs::remove_dir(dir.path().join("state.tmp")).expect("the blocking directory is removed");

    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    assert_eq!(store.catalog_bytes(), file_len(dir.path(), sequence));
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a catalogued segment whose file is gone is dropped at open, so the
/// catalogue never counts bytes that are not on disk.
#[test]
fn a_catalogued_segment_whose_file_is_gone_is_dropped_at_open() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let sequence = seq(&store.appender().append(request(&["a"])).expect("appended"));
    store.shutdown().expect("the store shuts down");
    fs::remove_file(dir.path().join(sequence.file_name())).expect("the segment is removed");

    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    assert_eq!(store.catalog_bytes(), 0);
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a temporary state file a crash left is removed at open and the state file
/// it would have replaced is read as before.
#[test]
fn a_leftover_temporary_state_file_is_removed_at_open() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let sequence = seq(&store.appender().append(request(&["a"])).expect("appended"));
    store.shutdown().expect("the store shuts down");
    fs::write(dir.path().join("state.tmp"), "torn").expect("the leftover file");

    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    assert!(!dir.path().join("state.tmp").exists());
    assert_eq!(store.catalog_bytes(), file_len(dir.path(), sequence));
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: an archive digest is one non-empty ASCII token without whitespace and is
/// not the absent placeholder; a refused digest changes nothing, so the state file still
/// opens.
#[test]
fn an_archive_digest_that_is_not_a_token_is_refused_and_the_state_still_opens() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let sequence = seq(&store.appender().append(request(&["a"])).expect("appended"));
    store.shutdown().expect("the store shuts down");
    let bytes = file_len(dir.path(), sequence);

    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    for digest in ["-", "", "a b", "sha\t256"] {
        let error = store
            .record_archive_copy(
                sequence,
                ArchiveCopy {
                    bytes,
                    digest: digest.to_owned(),
                },
            )
            .expect_err("the digest is refused");
        assert_eq!(error.code, "INVALID_ARGUMENT", "digest {digest:?}");
    }
    store.shutdown().expect("the store shuts down");

    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("reopens");
    assert_eq!(store.catalog_bytes(), bytes);
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a state file the store cannot parse fails the open, and the error names
/// the file and the line, so the store never starts from a guessed catalogue.
#[test]
fn a_malformed_state_file_fails_the_open_and_names_the_file() {
    let dir = tempfile::tempdir().expect("a directory");
    fs::write(
        dir.path().join("state"),
        "sparrow-segment-state 2\nsegment nonsense\n",
    )
    .expect("the state file");

    let error = SegmentStore::open(dir.path(), config(), TestClock::at(T0))
        .expect_err("the state file is malformed");
    assert_eq!(error.code, "STORAGE_FAILURE");
    assert!(error.message.contains("state"), "{}", error.message);
    assert!(error.message.contains("line 2"), "{}", error.message);
}

/// INVARIANT: a subscriber receives every record of every flush appended after it
/// subscribed, in ordinal order, with the bytes accepted, and ends after shutdown.
#[test]
fn a_subscriber_receives_each_appended_record_with_its_ordinal_and_bytes() {
    let fixture = Fixture::new(config());
    let subscription = fixture.store.subscribe(64).expect("subscribes");
    fixture.append(&["alpha", "beta"]).expect("appended");
    fixture.append(&["gamma"]).expect("appended");
    let store = fixture.store;
    store.shutdown().expect("the store shuts down");

    let mut seen = Vec::new();
    while let Some(delivery) = subscription.recv() {
        let super::Delivery::Flush(flush) = delivery else {
            panic!("no gap while the subscriber keeps up");
        };
        for record in &flush.records {
            seen.push((record.ordinal.get(), record.bytes.clone()));
        }
    }
    assert_eq!(
        seen,
        vec![
            (0, b"alpha\n".to_vec()),
            (1, b"beta\n".to_vec()),
            (2, b"gamma\n".to_vec()),
        ]
    );
}

/// INVARIANT: a subscriber that falls behind never delays the writer; it loses its
/// oldest flushes, and the records it lost are reported before the flushes it kept.
#[test]
fn a_subscriber_that_falls_behind_is_told_how_many_records_it_lost() {
    let fixture = Fixture::new(config());
    let subscription = fixture.store.subscribe(2).expect("subscribes");
    for line in ["one", "two", "three"] {
        fixture
            .append(&[line])
            .expect("the writer is not blocked by the subscriber");
    }
    let store = fixture.store;
    store.shutdown().expect("the store shuts down");

    let Some(super::Delivery::Gap { dropped }) = subscription.recv() else {
        panic!("the lost records are reported first");
    };
    assert_eq!(dropped, 1);
    let mut ordinals = Vec::new();
    while let Some(super::Delivery::Flush(flush)) = subscription.recv() {
        ordinals.extend(flush.records.iter().map(|record| record.ordinal.get()));
    }
    assert_eq!(ordinals, vec![1, 2]);
}

/// INVARIANT: a subscription holds room for at least one record.
#[test]
fn a_subscription_with_no_room_is_refused() {
    let fixture = Fixture::new(config());
    let error = fixture.store.subscribe(0).expect_err("refused");
    assert_eq!(error.code, "INVALID_ARGUMENT");
}

/// INVARIANT: the records of a flush are delivered in ordinal order even when the
/// batches arrive in request order, which differs from the order of their ordinals
/// when producers share a flush; an empty batch contributes no record.
#[test]
fn a_flush_from_mixed_sources_is_delivered_in_ordinal_order() {
    let source_a = SegmentSource::new("a").expect("a valid source");
    let source_b = SegmentSource::new("b").expect("a valid source");
    let mixed_a = StoreBatch::new(
        source_a.clone(),
        Format::Log,
        b"x\ny\n".to_vec(),
        vec![2, 4],
    );
    let lone_b = StoreBatch::new(source_b, Format::Log, b"z\n".to_vec(), vec![2]);
    let later_a = StoreBatch::new(source_a, Format::Log, b"w\n".to_vec(), vec![2]);
    let empty = StoreBatch::new(
        SegmentSource::new("c").expect("a valid source"),
        Format::Log,
        Vec::new(),
        Vec::new(),
    );
    let batches = [(&lone_b, 2), (&mixed_a, 0), (&empty, 9), (&later_a, 3)];
    let records = super::tail::records_in_order(&batches, T0);
    let seen: Vec<(u64, String, Vec<u8>)> = records
        .iter()
        .map(|record| {
            (
                record.ordinal.get(),
                record.source.as_str().to_owned(),
                record.bytes.clone(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        vec![
            (0, "a".to_owned(), b"x\n".to_vec()),
            (1, "a".to_owned(), b"y\n".to_vec()),
            (2, "b".to_owned(), b"z\n".to_vec()),
            (3, "a".to_owned(), b"w\n".to_vec()),
        ]
    );
}

/// INVARIANT: a subscriber waiting for a flush is woken by one larger than its room,
/// and receives the gap while the store is still running.
///
/// The waiter may reach `recv` before or after the publish; both orders must deliver
/// the gap. The channel receive is a hang guard, not a timing assertion.
#[test]
fn a_waiting_subscriber_is_woken_by_a_flush_larger_than_its_room() {
    let tail = Arc::new(super::tail::Tail::default());
    let subscription = tail.subscribe(1).expect("subscribes");
    let (delivered, received) = mpsc::channel();
    let waiter = thread::spawn(move || {
        let _ = delivered.send(subscription.recv());
    });
    let record = |ordinal: u64| super::TailRecord {
        ordinal: crate::segment::Ordinal::new(ordinal),
        source: source(),
        format: Format::Log,
        received_at_ms: T0,
        bytes: b"r\n".to_vec(),
    };
    tail.publish(super::TailFlush {
        sequence: SegmentSequence::new(1),
        records: vec![record(0), record(1)],
    });
    let delivery = received
        .recv_timeout(Duration::from_secs(60))
        .expect("the waiter is woken");
    assert_eq!(delivery, Some(super::Delivery::Gap { dropped: 2 }));
    waiter.join().expect("the waiter ends");
}

/// INVARIANT: closing a subscription from another thread ends a waiting `recv` with
/// `None` and discards what the subscription holds, so a forwarder blocked on an idle
/// store is released when its follow ends. The waiter may reach `recv` before or after
/// the close; both orders end it. The channel receive is a hang guard, not a timing
/// assertion.
#[test]
fn closing_a_subscription_releases_a_waiting_receiver() {
    let tail = Arc::new(super::tail::Tail::default());
    let subscription = Arc::new(tail.subscribe(4).expect("subscribes"));
    let (delivered, received) = mpsc::channel();
    let waiter = thread::spawn({
        let subscription = Arc::clone(&subscription);
        move || {
            let _ = delivered.send(subscription.recv());
        }
    });
    subscription.close();
    let delivery = received
        .recv_timeout(Duration::from_secs(60))
        .expect("the waiter is released");
    assert_eq!(delivery, None);
    waiter.join().expect("the waiter ends");
    tail.publish(super::TailFlush {
        sequence: SegmentSequence::new(1),
        records: vec![super::TailRecord {
            ordinal: crate::segment::Ordinal::new(0),
            source: source(),
            format: Format::Log,
            received_at_ms: T0,
            bytes: b"r\n".to_vec(),
        }],
    });
    assert_eq!(
        subscription.recv(),
        None,
        "a closed subscription is offered nothing"
    );
}

/// INVARIANT: a subscriber is bounded in record bytes as well as records, so one that
/// has stopped reading cannot hold more than `SUBSCRIBER_HELD_BYTES`: it loses its oldest
/// flush when the next would pass the bound, and is told how many records that was.
#[test]
fn a_subscriber_that_holds_too_many_bytes_loses_its_oldest_flush() {
    let tail = super::tail::Tail::default();
    let subscription = tail.subscribe(1000).expect("subscribes");
    let flush = |ordinal: u64| super::TailFlush {
        sequence: SegmentSequence::new(1),
        records: vec![super::TailRecord {
            ordinal: crate::segment::Ordinal::new(ordinal),
            source: source(),
            format: Format::Log,
            received_at_ms: T0,
            bytes: vec![0; super::SUBSCRIBER_HELD_BYTES / 2 - 1],
        }],
    };
    // Two flushes fit; the third passes the bound and displaces the first.
    for ordinal in 0..3 {
        tail.publish(flush(ordinal));
    }
    tail.close();
    assert_eq!(
        subscription.recv(),
        Some(super::Delivery::Gap { dropped: 1 })
    );
    let mut ordinals = Vec::new();
    while let Some(super::Delivery::Flush(flush)) = subscription.recv() {
        ordinals.extend(flush.records.iter().map(|record| record.ordinal.get()));
    }
    assert_eq!(ordinals, vec![1, 2]);
}

/// INVARIANT: a counted subscription adds each record it drops to the caller's counter
/// as it is dropped, so records still pending as a gap when the subscription is closed
/// are in the count. The count is read after the close, which discards the gap.
#[test]
fn a_counted_subscription_keeps_the_records_it_dropped_after_it_is_closed() {
    let tail = super::tail::Tail::default();
    let lost = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let subscription = tail
        .subscribe_counting(1, Arc::clone(&lost))
        .expect("subscribes");
    let record = |ordinal: u64| super::TailRecord {
        ordinal: crate::segment::Ordinal::new(ordinal),
        source: source(),
        format: Format::Log,
        received_at_ms: T0,
        bytes: b"r\n".to_vec(),
    };
    tail.publish(super::TailFlush {
        sequence: SegmentSequence::new(1),
        records: vec![record(0), record(1)],
    });
    tail.publish(super::TailFlush {
        sequence: SegmentSequence::new(1),
        records: vec![record(2)],
    });
    tail.publish(super::TailFlush {
        sequence: SegmentSequence::new(1),
        records: vec![record(3)],
    });
    // The first flush dropped itself (2) and the third displaced the second (1).
    assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 3);
    subscription.close();
    assert_eq!(subscription.recv(), None, "the pending gap is discarded");
    assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 3);
}

/// INVARIANT: the highest segment of unknown durability, whose close failed and whose
/// state entry records its file length, is truncated to its last whole page at
/// open, and its catalogued size becomes its size after the truncate, which is
/// smaller than the recorded size.
#[test]
fn a_highest_segment_of_unknown_durability_recovers_its_tail_at_open() {
    let fixture = Fixture::new(config());
    let failed = seq(&fixture.append(&["alpha", "beta"]).expect("appended"));
    fixture
        .plan
        .faults(0)
        .sync_all
        .store(true, Ordering::SeqCst);
    let dir = fixture.dir.path().to_path_buf();
    fixture.store.shutdown().expect("the store shuts down");
    let path = dir.join(failed.file_name());
    let recorded = fs::read(&path).expect("the segment");
    let mut zeroed = recorded.clone();
    let end = zeroed.len();
    zeroed[end - 9..].fill(0);
    fs::write(&path, &zeroed).expect("the segment with a zeroed end");

    let store = SegmentStore::open(&dir, config(), TestClock::at(T0)).expect("reopens");
    store.shutdown().expect("the store shuts down");
    let segment = fs::read(&path).expect("the segment");
    assert!(zeroed.starts_with(&segment));
    assert!(segment.len() < recorded.len());
    let kept = read(&segment, failed).expect("the recovered segment");
    let reopened = SegmentStore::open(&dir, config(), TestClock::at(T0)).expect("reopens again");
    assert_eq!(reopened.record_count(), kept.records());
    assert_eq!(
        reopened.catalog_bytes(),
        u64::try_from(segment.len()).expect("a length")
    );
    reopened.shutdown().expect("the store shuts down");
}

/// Value: an accepted request is one flush, several flushes share one sync, and a read over a
/// receipt-time range returns exactly the records received in it. Protects: the sync count
/// does not grow with the flushes it covers, a record's bytes read back exactly, and a
/// record received after the range's end is absent from it.
#[test]
fn flushes_share_one_sync_and_read_back_by_receipt_time() {
    let fixture = Fixture::new(config());
    let first = fixture.append(&["a", "b"]).expect("appended");
    fixture.clock.set(T0 + 1_000);
    let second = fixture.append(&["c"]).expect("appended");
    fixture.store.sync_now();

    let stats = fixture.store.stats();
    assert_eq!((stats.flushes, stats.syncs), (2, 1));

    let early = fixture
        .store
        .records_received_between(T0, T0 + 500)
        .expect("the early range reads");
    let early_text: Vec<&[u8]> = early.iter().map(|record| record.bytes.as_slice()).collect();
    assert_eq!(early_text, [b"a\n".as_slice(), b"b\n".as_slice()]);
    assert_eq!(early[0].ordinal, first.ranges[0].start);
    assert!(early.iter().all(|record| record.received_at_ms == T0));

    let late = fixture
        .store
        .records_received_between(T0 + 500, T0 + 2_000)
        .expect("the late range reads");
    assert_eq!(late.len(), 1);
    assert_eq!(late[0].bytes, b"c\n");
    assert_eq!(late[0].ordinal, second.ranges[0].start);
    assert_eq!(late[0].received_at_ms, T0 + 1_000);

    let all = fixture
        .store
        .records_received_between(0, u64::MAX)
        .expect("the whole range reads");
    assert_eq!(all.len(), 3);
    assert!(all.iter().all(|record| record.sequence == seq(&first)));
}

/// Two closed segments of a retention fixture, the older of which the archive copies first.
fn two_closed_segments(fixture: &Fixture) -> (SegmentSequence, SegmentSequence) {
    let older = seq(&fixture.append(&["a"]).expect("appended"));
    let newer = seq(&fixture.append(&["b"]).expect("appended"));
    let dir = fixture.dir.path();
    wait_for_catalog(&fixture.store, file_len(dir, older) + file_len(dir, newer));
    (older, newer)
}

/// INVARIANT: an archive pass copies each closed segment byte for byte and records the copy,
/// and retention deletes the local segment only once the record exists and it has expired.
#[test]
fn an_archive_pass_copies_a_closed_segment_and_retires_it_once_expired() {
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let dir = fixture.dir.path();
    let archive = tempfile::tempdir().expect("archive dir");
    let pass = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert_eq!(pass.copied, 2);
    assert!(pass.failures.is_empty(), "{:?}", pass.failures);
    assert_eq!(
        fs::read(archive.path().join(older.file_name())).expect("the copy"),
        fs::read(dir.join(older.file_name())).expect("the segment"),
    );
    assert!(pass.retired.is_empty(), "nothing has expired yet");
    assert!(dir.join(older.file_name()).exists());

    fixture.clock.set(T0 + 60_000);
    let expired = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert_eq!(expired.retired, vec![older]);
    assert!(!dir.join(older.file_name()).exists());
}

/// INVARIANT: the held figures follow the files. A segment that rolls while they are read is counted
/// once, and after the rolls, the copies and the deletions they equal the files that are left.
#[test]
fn the_held_figures_equal_the_files_across_rolls_copies_and_deletions() {
    const ROLLS: u64 = 48;
    let fixture = Fixture::new(retention_config());
    let (store, dir) = (&fixture.store, fixture.dir.path());
    let files = || -> Vec<u64> {
        let names = entries(dir).into_iter();
        let segments = names.filter(|name| name.ends_with(".gts"));
        segments
            .map(|name| fs::metadata(dir.join(name)).expect("a segment").len())
            .collect()
    };
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut before = 0;
            while !done.load(Ordering::Acquire) {
                let held = store.held_bytes();
                let sum = held.closed + held.open;
                assert!(sum >= before, "a roll loses no bytes: {before} then {sum}");
                assert!(sum <= files().iter().sum(), "a roll counts no bytes twice");
                assert_eq!(held.unarchived, held.closed);
                before = sum;
            }
        });
        for _ in 0..ROLLS {
            fixture.append(&["a"]).expect("appended");
        }
        done.store(true, Ordering::Release);
        reader.join().expect("the reader");
    });
    wait_for("the last roll", || {
        store.held_bytes().closed_segments == ROLLS
    });
    let held = store.held_bytes();
    assert_eq!((held.closed, held.open), (files().iter().sum(), 0));
    assert_eq!(held.oldest_unarchived_ms, Some(T0));

    fixture.clock.set(T0 + 60_000);
    let archive = tempfile::tempdir().expect("archive dir");
    let pass = store.archive_pass(archive.path()).expect("the pass runs");
    assert_eq!(pass.retired.len() as u64, ROLLS - 1);
    let (held, left) = (store.held_bytes(), files());
    assert_eq!((held.closed, held.closed_segments), (left[0], 1));
    assert_eq!((held.unarchived, held.unarchived_segments), (0, 0));
    assert_eq!(held.oldest_unarchived_ms, None);
}

/// INVARIANT: retention deletes no segment whose copy the archive no longer holds at its name,
/// length and digest, whatever the state file records. The pass copies the segment of a missing copy
/// again and deletes the local file only after that. A different file is a conflict and stays as it is.
#[test]
fn a_segment_whose_archive_copy_is_gone_is_copied_again_and_one_that_differs_stays() {
    for damage in ["gone", "short", "replaced"] {
        let fixture = Fixture::new(retention_config());
        let (older, _) = two_closed_segments(&fixture);
        let local = fixture.dir.path().join(older.file_name());
        let archive = tempfile::tempdir().expect("archive dir");
        let copy = archive.path().join(older.file_name());
        let pass = || fixture.store.archive_pass(archive.path());
        assert_eq!(pass().expect("the first pass").copied, 2);
        let whole = fs::read(&copy).expect("the copy");
        if damage == "gone" {
            fs::remove_file(&copy).expect("the copy is removed");
        } else if damage == "short" {
            fs::write(&copy, &whole[..whole.len() - 1]).expect("the copy is cut");
        } else {
            // Same length, other content, written after the verification: only the digest sees it.
            let mut other = whole.clone();
            other[0] ^= 0xff;
            fs::write(&copy, &other).expect("the copy is replaced");
        }

        fixture.clock.set(T0 + 60_000);
        let next = pass().expect("the pass runs");
        if damage == "gone" {
            assert_eq!((next.copied, next.retired), (1, vec![older]));
            assert_eq!(fs::read(&copy).expect("the new copy"), whole);
        } else {
            // Another file under the name is a conflict, which no pass overwrites.
            assert_eq!((next.conflicts, next.retired), (1, vec![]));
            assert!(local.exists());
        }
    }
}

/// INVARIANT: a segment whose archive copy cannot be read stays and is named with its cause, and the
/// segments with sound copies still go: the expired ones, and under the byte budget the next oldest
/// in its place. It goes once its copy can be read again.
#[test]
fn an_unreadable_archive_copy_keeps_its_own_segment_only() {
    for expired in [true, false] {
        // Four segments of one length: the budget keeps three quarters of it, so one has to go.
        let probe = Fixture::new(retention_config());
        let length = file_len(probe.dir.path(), two_closed_segments(&probe).0);
        let fixture = Fixture::new(StoreConfig {
            byte_budget: if expired { u64::MAX } else { length * 5 },
            ..retention_config()
        });
        let made: Vec<_> = (0..4)
            .map(|_| seq(&fixture.append(&["a"]).expect("appended")))
            .collect();
        let dir = fixture.dir.path();
        wait_for("the closes", || {
            fixture.store.held_bytes().closed_segments == 4
        });
        let archive = tempfile::tempdir().expect("archive dir");
        for sequence in &made {
            let name = sequence.file_name();
            fs::copy(dir.join(&name), archive.path().join(&name)).expect("a copy");
            let copy = copy_of(dir, *sequence);
            let marked = fixture.store.record_archive_copy(*sequence, copy);
            marked.expect("marked");
        }
        // A directory under the name is there and cannot be read as a file.
        let copy = archive.path().join(made[0].file_name());
        let whole = fs::read(&copy).expect("the copy");
        fs::remove_file(&copy).expect("removed");
        fs::create_dir(&copy).expect("an unreadable copy");
        if expired {
            fixture.clock.set(T0 + 60_000);
        }

        let pass = || fixture.store.archive_pass(archive.path());
        let first = pass().expect("the pass runs");
        let sound = if expired { &made[1..3] } else { &made[1..2] };
        assert_eq!(first.retired, sound);
        let failed: Vec<_> = first.failures.iter().map(|(name, _)| *name).collect();
        assert_eq!(failed, [made[0]]);
        assert!(dir.join(made[0].file_name()).exists());

        fs::remove_dir(&copy).expect("removed");
        fs::write(&copy, whole).expect("readable again");
        fixture.clock.set(T0 + 60_000);
        let next = pass().expect("the pass runs");
        assert!(next.retired.contains(&made[0]) && next.failures.is_empty());
    }
}

/// INVARIANT: retention ends when a pass has named one segment as failed more than once, as a copy
/// that cannot be read and a local file that cannot be read both do: the failed segment is skipped,
/// and nothing else is pending, so the call returns.
#[test]
fn retention_ends_when_a_pass_names_one_segment_twice() {
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let archive = tempfile::tempdir().expect("archive dir");
    assert_eq!(
        fixture
            .store
            .archive_pass(archive.path())
            .expect("the pass runs")
            .copied,
        2
    );
    fixture.clock.set(T0 + 60_000);
    let mut pass = ArchivePass {
        failures: vec![
            (older, String::from("the copy cannot be read")),
            (older, String::from("the local file cannot be read")),
        ],
        ..ArchivePass::default()
    };
    fixture
        .store
        .retain(archive.path(), &mut pass)
        .expect("retention ends");
    assert!(pass.retired.is_empty(), "the failed segment is not deleted");
}

/// INVARIANT: a segment expires by its oldest record. One that also holds a younger record goes
/// whole, and the archive then holds both.
#[test]
fn a_segment_expires_when_its_oldest_record_does() {
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..retention_config()
    });
    let older = seq(&fixture.append(&["old"]).expect("appended"));
    fixture.clock.set(T0 + 30_000);
    assert_eq!(seq(&fixture.append(&["young"]).expect("appended")), older);
    let newer = seq(&fixture.append(&["c", "d"]).expect("appended"));
    let dir = fixture.dir.path();
    wait_for_catalog(&fixture.store, file_len(dir, older) + file_len(dir, newer));
    let archive = tempfile::tempdir().expect("archive dir");
    let retired = |at| {
        fixture.clock.set(at);
        let pass = fixture.store.archive_pass(archive.path());
        pass.expect("the pass runs").retired
    };
    assert_eq!(retired(T0 + 59_999), vec![]);
    assert_eq!(retired(T0 + 60_000), vec![older]);
    assert_eq!(stored(archive.path(), older), ["old", "young"]);
}

/// INVARIANT: an archive pass whose root is not a directory, as an unmounted share is not,
/// writes nothing and records nothing: every segment stays local and unarchived.
#[test]
fn an_archive_pass_on_a_missing_root_writes_nothing_and_keeps_every_segment() {
    let fixture = Fixture::new(retention_config());
    let (older, newer) = two_closed_segments(&fixture);
    let dir = fixture.dir.path();
    let unmounted = dir.join("not-mounted-archive");
    let error = fixture
        .store
        .archive_pass(&unmounted)
        .expect_err("a missing root refuses the pass");
    assert_eq!(error.code, "STORAGE_FAILURE");
    assert!(!unmounted.exists(), "the pass creates nothing at the root");
    assert!(dir.join(older.file_name()).exists());
    assert!(dir.join(newer.file_name()).exists());
    let archive = tempfile::tempdir().expect("archive dir");
    let pass = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs once the root exists");
    assert_eq!(pass.copied, 2, "nothing was recorded by the refused pass");
}

/// INVARIANT: a `.partial` left by an interrupted copy is overwritten; the segment is copied whole,
/// read back, recorded, and no partial file remains.
#[test]
fn an_interrupted_archive_copy_is_overwritten_and_the_segment_is_copied_whole() {
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let dir = fixture.dir.path();
    let archive = tempfile::tempdir().expect("archive dir");
    let partial = archive
        .path()
        .join(format!("{}.partial", older.file_name()));
    fs::write(&partial, b"truncated by an interrupted copy").expect("the leftover partial");
    let pass = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert!(pass.failures.is_empty(), "{:?}", pass.failures);
    assert_eq!(
        fs::read(archive.path().join(older.file_name())).expect("the copy"),
        fs::read(dir.join(older.file_name())).expect("the segment"),
    );
    assert!(
        !partial.exists(),
        "the partial file is gone after the rename"
    );
}

/// INVARIANT: a partial that reads back with other bytes never gets the segment's name: it is
/// removed, a copy that is there stays, and the next pass copies the segment whole.
#[test]
fn a_partial_that_does_not_verify_is_never_published() {
    use crate::segment::archive::publish;
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let archive = tempfile::tempdir().expect("archive dir");
    let target = archive.path().join(older.file_name());
    let partial = archive
        .path()
        .join(format!("{}.partial", older.file_name()));
    let copy = copy_of(fixture.dir.path(), older);
    let whole = fs::read(fixture.dir.path().join(older.file_name())).expect("the segment");
    let mut flipped = whole.clone();
    flipped[0] ^= 0xff;
    let refused = |bad: &[u8]| {
        fs::write(&partial, bad).expect("a bad partial");
        publish(archive.path(), &partial, &target, &copy).expect_err("refused");
        assert!(!partial.exists());
    };
    refused(&flipped);
    refused(&whole[..whole.len() - 1]);
    assert!(!target.exists());

    let pass = fixture.store.archive_pass(archive.path());
    assert_eq!(pass.expect("the pass runs").copied, 2);
    refused(&flipped);
    assert_eq!(fs::read(&target).expect("the copy"), whole);
}

/// INVARIANT: an archive file that already holds a segment's bytes, left by a crash between
/// the placement and the record, is adopted and not copied again.
#[test]
fn an_archive_pass_adopts_an_identical_file_left_by_a_crash_before_its_record() {
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let archive = tempfile::tempdir().expect("archive dir");
    fs::copy(
        fixture.dir.path().join(older.file_name()),
        archive.path().join(older.file_name()),
    )
    .expect("the crash left a copy");
    let pass = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert_eq!((pass.adopted, pass.copied), (1, 1));
    assert!(pass.failures.is_empty(), "{:?}", pass.failures);
}

/// INVARIANT: an archive file with different bytes under a segment's name is a conflict: it is
/// left unchanged, the segment is not recorded, and the local segment is not deleted.
#[test]
fn an_archive_conflict_leaves_the_file_and_the_local_segment_alone() {
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let archive = tempfile::tempdir().expect("archive dir");
    fs::write(archive.path().join(older.file_name()), b"other bytes").expect("the other file");
    let pass = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert_eq!(pass.conflicts, 1);
    assert_eq!(
        fs::read(archive.path().join(older.file_name())).expect("the file"),
        b"other bytes"
    );

    fixture.clock.set(T0 + 60_000);
    let expired = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert_eq!(expired.conflicts, 1);
    assert!(expired.retired.is_empty());
    assert!(fixture.dir.path().join(older.file_name()).exists());
}

/// INVARIANT: a `.partial` file left by an interrupted copy is overwritten by the next pass,
/// and no partial file survives a completed copy.
#[test]
fn an_interrupted_copy_is_replaced_by_the_next_pass() {
    let fixture = Fixture::new(retention_config());
    let (older, _) = two_closed_segments(&fixture);
    let archive = tempfile::tempdir().expect("archive dir");
    let partial = archive
        .path()
        .join(format!("{}.partial", older.file_name()));
    fs::write(&partial, b"torn").expect("the interrupted copy");
    let pass = fixture
        .store
        .archive_pass(archive.path())
        .expect("the pass runs");
    assert_eq!(pass.copied, 2);
    assert!(!partial.exists());
    assert_eq!(
        fs::read(archive.path().join(older.file_name())).expect("the copy"),
        fs::read(fixture.dir.path().join(older.file_name())).expect("the segment"),
    );
}

/// INVARIANT: the neighbors of a record are the records adjacent to it in receipt order across
/// every source, oldest first, from the anchor's own segment and the segments around it; a walk
/// stops at the boundary of the store, at its segment budget and at the receipt window, and
/// reports which. A segment that retention deleted is read from the archive at its place in the
/// order, and is named as not read when the archive cannot be.
#[test]
fn neighbors_are_adjacent_in_receipt_order_across_sources_and_segments() {
    use crate::segment::{ArchiveAccess, ArchiveCoverage, NeighborBounds, NeighborFrontier};
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..config()
    });
    // Five records of two sources, one per flush, each received at its own instant, so the
    // segments hold [r0 r1] [r2 r3] [r4].
    let mut anchors = Vec::new();
    for (index, source) in ["a", "b", "a", "b", "a"].iter().enumerate() {
        fixture.clock.set(T0 + index as u64);
        let batch = StoreBatch::new(
            SegmentSource::new(source).expect("a valid source"),
            Format::Log,
            format!("r{index}\n").into_bytes(),
            vec![3],
        );
        let receipt = fixture
            .store
            .appender()
            .append(vec![batch])
            .expect("appended");
        anchors.push((
            seq(&receipt),
            crate::segment::Ordinal::new(receipt.ranges[0].start.get()),
        ));
        fixture.store.tick();
    }
    let open = NeighborBounds {
        received: 0..u64::MAX,
        max_segments: 16,
    };
    let text = |side: &crate::segment::NeighborSide| -> Vec<String> {
        side.records
            .iter()
            .map(|record| {
                String::from_utf8(record.bytes.clone())
                    .expect("utf8")
                    .trim()
                    .to_owned()
            })
            .collect()
    };
    let walk = |anchor, counts, bounds: &NeighborBounds| {
        let found = fixture
            .store
            .neighbors(
                anchor,
                counts,
                bounds,
                &ArchiveAccess::NotConfigured,
                &|_| true,
                &crate::QueryCancellation::default(),
            )
            .expect("neighbors");
        (found.earlier, found.later)
    };

    // r2 lies in the middle segment: the earlier side reads its own segment and the first one.
    let (earlier, later) = walk(anchors[2], (3, 3), &open);
    assert_eq!(
        text(&earlier),
        ["r0", "r1"],
        "oldest first, across the segment boundary"
    );
    assert_eq!(earlier.frontier, NeighborFrontier::ScopeBoundary);
    assert_eq!(text(&later), ["r3", "r4"]);
    assert_eq!(later.frontier, NeighborFrontier::ScopeBoundary);
    let sources: Vec<&str> = earlier
        .records
        .iter()
        .map(|record| record.source.as_str())
        .collect();
    assert_eq!(sources, ["a", "b"], "the walk does not filter by source");

    // A request for fewer records than exist is satisfied from the nearest of them.
    let (earlier, later) = walk(anchors[2], (1, 1), &open);
    assert_eq!(text(&earlier), ["r1"]);
    assert_eq!(earlier.frontier, NeighborFrontier::RequestedCount);
    assert_eq!(text(&later), ["r3"]);
    assert_eq!(later.frontier, NeighborFrontier::RequestedCount);

    // The first record has no earlier neighbor, and the last has no later one.
    let (earlier, _) = walk(anchors[0], (2, 0), &open);
    assert!(earlier.records.is_empty());
    assert_eq!(earlier.frontier, NeighborFrontier::ScopeBoundary);
    let (_, later) = walk(anchors[4], (0, 2), &open);
    assert!(later.records.is_empty());

    // A segment budget of one reads only the anchor's segment, and reports the gap it leaves.
    let one = NeighborBounds {
        max_segments: 1,
        ..open.clone()
    };
    let (earlier, _) = walk(anchors[2], (2, 0), &one);
    assert!(
        earlier.records.is_empty(),
        "the anchor's segment holds no record before r2"
    );
    assert_eq!(earlier.frontier, NeighborFrontier::ScanBudget);

    // A record outside the receipt window is neither returned nor counted.
    let windowed = NeighborBounds {
        received: (T0 + 1)..(T0 + 4),
        ..open.clone()
    };
    let (earlier, later) = walk(anchors[2], (3, 3), &windowed);
    assert_eq!(text(&earlier), ["r1"]);
    assert_eq!(text(&later), ["r3"]);

    // A closed segment whose catalogued receipt range misses the window is not read, and the
    // answer stays exact.
    let later_window = NeighborBounds {
        received: (T0 + 2)..u64::MAX,
        ..open.clone()
    };
    let (earlier, _) = walk(anchors[3], (3, 0), &later_window);
    assert_eq!(text(&earlier), ["r2"]);
    assert_eq!(earlier.segments_read, 1, "the first segment is not read");
    assert_eq!(earlier.frontier, NeighborFrontier::ScopeBoundary);

    // A source selection narrows the neighbors and must select the anchor.
    let only_a = fixture
        .store
        .neighbors(
            anchors[2],
            (3, 3),
            &open,
            &ArchiveAccess::NotConfigured,
            &|source| source == "a",
            &crate::QueryCancellation::default(),
        )
        .expect("neighbors");
    assert_eq!(text(&only_a.earlier), ["r0"]);
    assert_eq!(text(&only_a.later), ["r4"]);
    let error = fixture
        .store
        .neighbors(
            anchors[3],
            (1, 1),
            &open,
            &ArchiveAccess::NotConfigured,
            &|source| source == "a",
            &crate::QueryCancellation::default(),
        )
        .expect_err("r3 is of source b");
    assert_eq!(error.code, "NOT_FOUND");

    // An anchor the store does not hold is not found, not a storage failure.
    let (sequence, ordinal) = anchors[4];
    let missing_ordinal = (sequence, crate::segment::Ordinal::new(ordinal.get() + 1));
    let absent_segment = (SegmentSequence::new(sequence.get() + 100), ordinal);
    for anchor in [missing_ordinal, absent_segment] {
        let error = fixture
            .store
            .neighbors(
                anchor,
                (1, 1),
                &open,
                &ArchiveAccess::NotConfigured,
                &|_| true,
                &crate::QueryCancellation::default(),
            )
            .expect_err("no such record");
        assert_eq!(error.code, "NOT_FOUND");
    }

    // Each side answers for the receipt times up to its furthest neighbor, or to the end of the
    // interval when it did not find its count, and for none when the anchor's segment was enough.
    let (earlier, later) = walk(anchors[2], (1, 1), &open);
    assert_eq!((earlier.reach, later.reach), (T0 + 1..T0 + 3, 0..0));
    let (earlier, later) = walk(anchors[2], (3, 3), &open);
    assert_eq!((earlier.reach, later.reach), (0..T0 + 3, T0 + 2..u64::MAX));

    // Retention moves the middle segment, which holds the anchor, and then the first one.
    let archive = tempfile::tempdir().expect("a directory");
    let read = ArchiveAccess::Directory(archive.path().to_owned());
    let around = |anchor, access: &ArchiveAccess| {
        fixture.store.neighbors(
            anchor,
            (3, 3),
            &open,
            access,
            &|_| true,
            &crate::QueryCancellation::default(),
        )
    };
    let before = around(anchors[2], &read).expect("neighbors");
    let far = around(anchors[4], &read).expect("neighbors");
    for sequence in [anchors[2].0, anchors[0].0] {
        let name = sequence.file_name();
        let local = fixture.dir.path().join(&name);
        fs::copy(&local, archive.path().join(&name)).expect("archived");
        fs::remove_file(&local).expect("deleted");
        assert_eq!(around(anchors[2], &read).expect("neighbors"), before);
        assert_eq!(around(anchors[4], &read).expect("neighbors"), far);
    }
    assert_eq!(before.coverage, ArchiveCoverage::Read);
    assert_eq!(text(&far.earlier), ["r1", "r2", "r3"]);

    // An archive that is not mounted leaves the deleted records out and says so. An anchor in it
    // cannot be read.
    let unread = ArchiveAccess::Unreadable("not mounted".to_owned());
    let partial = around(anchors[4], &unread).expect("neighbors");
    assert!(partial.earlier.records.is_empty());
    assert!(matches!(partial.coverage, ArchiveCoverage::Unread { .. }));
    let error = around(anchors[2], &unread).expect_err("the anchor is in the archive");
    assert_eq!(error.code, "STORAGE_FAILURE");

    // A listed copy that cannot be read is named on its side; it is not passed over.
    let copy = archive.path().join(anchors[2].0.file_name());
    fs::write(copy, b"damaged").expect("damaged");
    let found = around(anchors[4], &read).expect("the walk goes on");
    assert_eq!(text(&found.earlier), ["r0", "r1"]);
    assert_eq!(found.earlier.damaged[0].sequence, anchors[2].0);
}

/// INVARIANT: after the clock steps back, a side that passed an unread segment does not answer
/// exact. Receipt times are not ordered along the walk, so the records the segment held can fall
/// anywhere in the receipt window.
#[test]
fn a_clock_step_back_leaves_a_side_that_passed_an_unread_segment_partial() {
    use crate::segment::{ArchiveAccess, ArchiveCoverage, NeighborBounds};
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..config()
    });
    // The clock steps back before the second segment, so its records are received earlier than
    // the first segment's.
    let times = [T0 + 10_000, T0 + 10_001, T0, T0 + 1, T0 + 2, T0 + 3, T0 + 4];
    let mut anchors = Vec::new();
    for (index, received) in times.iter().enumerate() {
        fixture.clock.set(*received);
        let end = fixture.store.end();
        let batch = StoreBatch::new(
            SegmentSource::new("a").expect("a valid source"),
            Format::Log,
            format!("r{index}\n").into_bytes(),
            vec![3],
        );
        let receipt = fixture
            .store
            .appender()
            .append(vec![batch])
            .expect("appended");
        anchors.push((
            seq(&receipt),
            crate::segment::Ordinal::new(receipt.ranges[0].start.get()),
        ));
        assert!(
            anchors.last().copied() >= end,
            "a record is appended at or after the end, also with the clock set back"
        );
        fixture.store.tick();
    }
    // The middle segment, which holds r2 and r3, is deleted and no archive is mounted.
    fs::remove_file(fixture.dir.path().join(anchors[2].0.file_name())).expect("deleted");
    let open = NeighborBounds {
        received: 0..u64::MAX,
        max_segments: 16,
    };
    let unread = ArchiveAccess::Unreadable("not mounted".to_owned());
    let walk = |anchor: usize, (before, after): (usize, usize)| {
        fixture
            .store
            .neighbors(
                anchors[anchor],
                (before, after),
                &open,
                &unread,
                &|_| true,
                &crate::QueryCancellation::default(),
            )
            .expect("neighbors")
    };

    // r4 has r3 before it, but r3 was deleted. The walk reaches r1 in the first segment, so
    // the earlier side must still say that records may be missing.
    let found = walk(4, (1, 0));
    assert_eq!(found.earlier.records.len(), 1);
    assert!(
        found.earlier.reach.contains(&(T0 + 1)),
        "the deleted r3, received at T0 + 1, lies in the earlier side's reach: {:?}",
        found.earlier.reach
    );
    assert!(matches!(found.coverage, ArchiveCoverage::Unread { .. }));

    // r1 has r4 after it, but r2 was deleted, and r2 was received before r1.
    let found = walk(1, (0, 1));
    assert_eq!(found.later.records.len(), 1);
    assert!(
        found.later.reach.contains(&T0),
        "the deleted r2, received at T0, lies in the later side's reach: {:?}",
        found.later.reach
    );
}

/// INVARIANT: a neighbors walk completes while another thread holds the catalogue lock, which
/// a writer holds across the I/O of a segment close, so a read never waits on the writer.
#[test]
fn a_neighbors_walk_does_not_wait_on_the_catalogue_lock() {
    use crate::segment::{NeighborBounds, Ordinal};
    use std::sync::mpsc;
    use std::time::Duration;
    let fixture = Fixture::new(StoreConfig {
        segment_records: 2,
        ..config()
    });
    let mut anchors = Vec::new();
    for index in 0..3_u64 {
        fixture.clock.set(T0 + index);
        let batch = StoreBatch::new(
            SegmentSource::new("a").expect("a valid source"),
            Format::Log,
            format!("r{index}\n").into_bytes(),
            vec![3],
        );
        let receipt = fixture
            .store
            .appender()
            .append(vec![batch])
            .expect("appended");
        anchors.push((seq(&receipt), Ordinal::new(receipt.ranges[0].start.get())));
        fixture.store.tick();
    }
    let open = NeighborBounds {
        received: 0..u64::MAX,
        max_segments: 16,
    };
    let held = fixture.store.lock_catalog();
    let (sent, received) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let answer = fixture
                .store
                .neighbors(
                    anchors[2],
                    (1, 1),
                    &open,
                    &crate::segment::ArchiveAccess::NotConfigured,
                    &|_| true,
                    &crate::QueryCancellation::default(),
                )
                .map(|found| found.earlier.records.len());
            // A receiver dropped after a timeout is the failure below, not a panic here.
            let _ = sent.send(answer);
        });
        let answer = received.recv_timeout(Duration::from_secs(10));
        // Release the lock before the scope joins, so a regression fails rather than hangs.
        drop(held);
        assert!(
            matches!(answer, Ok(Ok(1))),
            "the walk waited on the catalogue lock or failed: {answer:?}"
        );
    });
}

/// INVARIANT: a scan that is running when retention deletes a segment it has not read yet
/// completes over the segments still held, as a resume into a deleted segment does, and never
/// fails the reader because a file it listed is gone.
#[test]
fn a_scan_whose_later_segment_is_retired_mid_read_completes() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    let first = seq(&store.appender().append(request(&["a"])).expect("appended"));
    let second = seq(&store.appender().append(request(&["b"])).expect("appended"));
    let _third = seq(&store.appender().append(request(&["c"])).expect("appended"));
    assert_ne!(first, second);

    let mut visited = Vec::new();
    let mut retired = false;
    let result = store.scan(|record| {
        visited.push(record.bytes.clone());
        if !retired {
            // Retention deletes the second segment after the scan listed the directory and
            // before it reads that file.
            fs::remove_file(dir.path().join(second.file_name())).expect("the segment is retired");
            retired = true;
        }
        std::ops::ControlFlow::Continue(())
    });
    assert!(
        result.is_ok(),
        "a retired segment failed the scan: {result:?}"
    );
    assert_eq!(visited.first().map(Vec::as_slice), Some(&b"a\n"[..]));
    assert!(visited.iter().any(|bytes| bytes == b"c\n"));
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a reader that is blocked inside its visitor, while intake seals segments, does not
/// hold back intake: the appends return while the scan waits, and the scan still completes over
/// the segments it listed.
#[test]
fn a_blocked_reader_does_not_hold_back_intake_across_seals() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    seq(&store.appender().append(request(&["a"])).expect("appended"));

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let shared = &store;
    std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            let mut visited = Vec::new();
            let result = shared.scan(|record| {
                if visited.is_empty() {
                    entered_tx.send(()).expect("the test is listening");
                    release_rx.recv().expect("the test releases the reader");
                }
                visited.push(record.bytes.clone());
                std::ops::ControlFlow::Continue(())
            });
            (result, visited)
        });
        entered_rx.recv().expect("the reader is inside its visitor");
        // Two appends seal the segments the reader listed, and a third is written beyond them.
        seq(&store
            .appender()
            .append(request(&["b"]))
            .expect("appended while blocked"));
        seq(&store
            .appender()
            .append(request(&["c"]))
            .expect("appended while blocked"));
        release_tx.send(()).expect("the reader is waiting");
        let (result, visited) = reader.join().expect("the reader finishes");
        assert!(result.is_ok(), "the blocked reader failed: {result:?}");
        assert_eq!(visited.first().map(Vec::as_slice), Some(&b"a\n"[..]));
    });
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a reader that stops its scan early, by returning a break from its visitor, is not
/// given any further record, and the scan returns without an error.
#[test]
fn a_reader_that_breaks_gets_no_further_records() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    for line in ["a", "b", "c"] {
        seq(&store.appender().append(request(&[line])).expect("appended"));
    }
    // No handle may close between the two counts. The writer thread closes a full segment after
    // it answers the append, so a tick waits for that close. The sync thread drops a replaced
    // segment's handle when it takes the `Replace` the writer queued at the segment's creation,
    // so a round trip through its channel takes every queued command.
    store.tick();
    store.sync_now();

    let before = open_handles_under(dir.path());
    let mut visited = Vec::new();
    let result = store.scan(|record| {
        visited.push(record.bytes.clone());
        std::ops::ControlFlow::Break(())
    });
    assert!(result.is_ok(), "a stopped scan failed: {result:?}");
    assert_eq!(visited, [b"a\n".to_vec()]);
    // A stopped scan leaves no segment file open.
    assert_eq!(
        open_handles_under(dir.path()),
        before,
        "a stopped scan kept a segment open"
    );
    store.shutdown().expect("the store shuts down");
}

/// The open file descriptors of this process that name a path under `dir`.
fn open_handles_under(dir: &Path) -> usize {
    let dir = dir.canonicalize().expect("the directory exists");
    std::fs::read_dir("/proc/self/fd")
        .expect("the descriptor table")
        .flatten()
        .filter(|entry| {
            std::fs::read_link(entry.path()).is_ok_and(|target| target.starts_with(&dir))
        })
        .count()
}

/// INVARIANT: a scan visits only the records that were held when it began. A record appended
/// while the scan runs is not visited, so the result of one scan is a fixed set.
#[test]
fn a_scan_does_not_visit_records_appended_while_it_runs() {
    let dir = tempfile::tempdir().expect("a directory");
    let store =
        SegmentStore::open(dir.path(), retention_config(), TestClock::at(T0)).expect("opens");
    for line in ["a", "b"] {
        seq(&store.appender().append(request(&[line])).expect("appended"));
    }

    let mut visited = Vec::new();
    let mut appended = false;
    let result = store.scan(|record| {
        visited.push(record.bytes.clone());
        if !appended {
            seq(&store
                .appender()
                .append(request(&["c"]))
                .expect("appended while scanning"));
            appended = true;
        }
        std::ops::ControlFlow::Continue(())
    });
    assert!(result.is_ok(), "the scan failed: {result:?}");
    assert_eq!(visited, [b"a\n".to_vec(), b"b\n".to_vec()]);
    store.shutdown().expect("the store shuts down");
}

/// INVARIANT: a search of a receipt interval does not read a closed segment whose catalogued
/// receipt range misses the interval, and reads every segment that can hold a selected record.
/// The first segment is damaged, so a read of it fails the scan.
#[test]
fn a_scan_of_a_receipt_interval_reads_only_the_segments_that_meet_it() {
    let fixture = Fixture::new(retention_config());
    let damaged = seq(&fixture.append(&["a"]).expect("appended"));
    fixture.clock.set(T0 + 10);
    fixture.append(&["b"]).expect("appended");
    fixture.clock.set(T0 + 20);
    fixture.append(&["c"]).expect("appended");
    // The writer closes a full segment, and catalogues its range, after it answers the append.
    fixture.store.tick();
    fixture.store.sync_now();
    fs::write(fixture.dir.path().join(damaged.file_name()), b"damaged").expect("the damage");

    let scan = |received: std::ops::Range<u64>, selected: bool| {
        let mut visited = Vec::new();
        fixture
            .store
            .scan_located(
                None,
                (&received, None),
                &crate::segment::ArchiveAccess::NotConfigured,
                |_| selected,
                || Ok(()),
                |_, record, _| {
                    visited.push(record.bytes.clone());
                    std::ops::ControlFlow::Continue(())
                },
            )
            .and_then(|scanned| scanned.whole())
            .map(|()| visited)
    };
    assert_eq!(
        scan(T0 + 10..T0 + 20, true).expect("the damaged segment is outside"),
        [b"b\n".to_vec()]
    );
    assert_eq!(
        scan(T0 + 1..u64::MAX, true).expect("the damaged segment is outside"),
        [b"b\n".to_vec(), b"c\n".to_vec()]
    );
    assert!(
        scan(T0 + 10..u64::MAX, false)
            .expect("no source is selected")
            .is_empty()
    );
    assert_eq!(
        scan(T0..T0 + 1, true)
            .expect_err("the damaged segment is inside")
            .code,
        "STORAGE_FAILURE"
    );
}

/// INVARIANT: a scan and a read by ordinal decode only the pages they select. Damage in the bytes
/// of another page does not fail them, and damage in a selected page or in the rows that describe
/// the pages does.
#[test]
fn a_read_reports_damage_only_in_the_pages_it_selects_and_in_the_rows() {
    let fixture = Fixture::new(config());
    let of = |label: &str, line: &str| {
        let bytes = format!("{line}\n").into_bytes();
        let lines = (1..).zip(&bytes).filter(|(_, byte)| **byte == b'\n');
        let ends = lines.map(|(end, _)| end).collect();
        let label = SegmentSource::new(label).expect("a valid source");
        StoreBatch::new(label, Format::Log, bytes, ends)
    };
    let receipt = fixture
        .store
        .appender()
        .append(vec![
            of("source.quiet", "kept"),
            of("source.loud", "spoiled\nafter"),
            of("source.quiet", "kept too"),
            of("source.first", "the same"),
            of("source.second", "the same"),
        ])
        .expect("appended");
    let path = fixture.dir.path().join(seq(&receipt).file_name());
    let whole = fs::read(&path).expect("the segment");
    let scan_from = |resume: Option<u64>, selected: Option<&str>| {
        let mut visited = Vec::new();
        fixture
            .store
            .scan_located(
                resume
                    .map(|ordinal| {
                        (seq(&receipt), crate::Ordinal::new(ordinal))
                            ..(
                                SegmentSequence::new(u64::MAX),
                                crate::Ordinal::new(u64::MAX),
                            )
                    })
                    .as_ref(),
                (&(0..u64::MAX), None),
                &crate::segment::ArchiveAccess::NotConfigured,
                |held| selected.is_none_or(|selected| selected == held),
                || Ok(()),
                |_, record, _| {
                    visited.push(String::from_utf8(record.bytes.clone()).expect("text"));
                    std::ops::ControlFlow::Continue(())
                },
            )
            .and_then(|scanned| scanned.whole())
            .map(|()| visited)
            .map_err(|error| error.code)
    };
    let scan = |selected: Option<&str>| scan_from(None, selected);
    // The batches of one source share a page, in the order in which the sources first appear:
    // "quiet" holds the ordinals 0 and 1, and "loud" 2 and 3.
    let between = |first: u64, end: u64| {
        fixture
            .store
            .records_between(seq(&receipt), first, end)
            .map(|records| {
                let text = |bytes| String::from_utf8(bytes).expect("text");
                let records = records.into_iter();
                records
                    .map(|(ordinal, bytes)| (ordinal.get(), text(bytes)))
                    .collect::<Vec<_>>()
            })
            .map_err(|error| error.code)
    };
    let copies = |text: &[u8]| -> Vec<usize> {
        let windows = whole.windows(text.len()).enumerate();
        windows
            .filter(|(_, bytes)| *bytes == text)
            .map(|(at, _)| at)
            .collect()
    };
    let spoil_at = |places: &[usize]| {
        let mut bytes = whole.clone();
        for at in places {
            bytes[*at] ^= 1;
        }
        fs::write(&path, bytes).expect("the damage");
    };
    let spoil = |text: &[u8]| spoil_at(&copies(text)[..1]);

    let record = |ordinal: u64, text: &str| (ordinal, format!("{text}\n"));
    assert_eq!(
        between(1, 3),
        Ok(vec![record(1, "kept too"), record(2, "spoiled")])
    );

    spoil(b"spoiled");
    assert_eq!(
        scan(Some("source.quiet")).expect("the damaged page is not selected"),
        ["kept\n", "kept too\n"]
    );
    assert_eq!(scan(Some("source.loud")), Err("STORAGE_FAILURE"));
    assert_eq!(scan(None), Err("STORAGE_FAILURE"));
    assert_eq!(
        scan_from(Some(4), None).expect("the damaged page ends before the cursor"),
        ["the same\n", "the same\n"]
    );
    assert_eq!(scan_from(Some(3), None), Err("STORAGE_FAILURE"));
    assert_eq!(between(1, 2), Ok(vec![record(1, "kept too")]));
    assert_eq!(between(3, 3), Ok(vec![]), "an empty range reads no page");
    assert_eq!(between(3, 4), Err("STORAGE_FAILURE"));
    assert_eq!(between(1, 3), Err("STORAGE_FAILURE"));

    // Pages with the same bytes are stored once each, and either copy answers for both.
    let same = copies(b"the same");
    assert_eq!(same.len(), 2);
    for one in &same {
        spoil_at(&[*one]);
        for source in ["source.first", "source.second"] {
            assert_eq!(scan(Some(source)).expect("a copy is whole"), ["the same\n"]);
        }
    }
    spoil_at(&same);
    assert_eq!(scan(Some("source.first")), Err("STORAGE_FAILURE"));

    spoil(b"loud");
    assert_eq!(scan(Some("source.quiet")), Err("STORAGE_FAILURE"));
    assert_eq!(between(0, 1), Err("STORAGE_FAILURE"));
}

/// Set the modification time of the file at `path` to a fixed time in the past.
fn settle(path: &Path) {
    fs::File::options()
        .append(true)
        .open(path)
        .and_then(|file| file.set_modified(std::time::UNIX_EPOCH))
        .expect("the modification time is set");
}

/// INVARIANT: a search answered from kept rows returns the segment as it is now: with the records
/// appended since, refused when the file changed or a page it needs is damaged, and without a
/// segment that is gone.
#[test]
fn kept_rows_answer_only_for_the_file_they_were_read_from() {
    let fixture = Fixture::new(config());
    let lines = || {
        let mut lines = Vec::new();
        fixture
            .store
            .scan_located(
                None,
                (&(0..u64::MAX), None),
                &crate::segment::ArchiveAccess::NotConfigured,
                |_| true,
                || Ok(()),
                |_, record, _| {
                    lines.push(String::from_utf8(record.bytes.clone()).expect("text"));
                    std::ops::ControlFlow::Continue(())
                },
            )
            .and_then(|scanned| scanned.whole())
            .map(|()| lines)
            .map_err(|error| error.code)
    };
    let text = |lines: &[&str]| Ok(lines.iter().map(|line| format!("{line}\n")).collect());
    let receipt = fixture.append(&["one", "two"]).expect("appended");
    let path = fixture.dir.path().join(seq(&receipt).file_name());
    let is_kept = || {
        let file = fs::File::open(&path).expect("the segment");
        let length = file.metadata().expect("its length").len();
        let content = super::opened::Content::of(&file, seq(&receipt), length).expect("its state");
        fixture.store.opened.get(content).is_some()
    };
    assert_eq!(lines(), text(&["one", "two"]));
    assert!(!is_kept(), "the file was written a moment ago");
    settle(&path);
    assert_eq!(lines(), text(&["one", "two"]));
    assert!(is_kept());
    assert_eq!(lines(), text(&["one", "two"]));

    fixture.append(&["three"]).expect("appended");
    assert_eq!(lines(), text(&["one", "two", "three"]));
    settle(&path);
    assert_eq!(lines(), text(&["one", "two", "three"]));
    assert!(is_kept());

    let whole = fs::read(&path).expect("the segment");
    let at = whole
        .windows(5)
        .position(|window| window == b"three")
        .expect("the record");
    let mut spoiled = whole.clone();
    spoiled[at] ^= 1;
    fs::write(&path, &spoiled).expect("changed");
    assert!(!is_kept());
    // Damage that leaves the modification time alone, as a fault of the disk does.
    settle(&path);
    assert!(is_kept());
    assert_eq!(lines(), Err("STORAGE_FAILURE"));

    // Another payload with its own digest, in the frame of this page: the bytes of a page differ
    // and match the digest beside them.
    let other = Fixture::new(config());
    let written = other.append(&["one", "two"]).expect("appended");
    other.append(&["threw"]).expect("appended");
    let bytes = fs::read(other.dir.path().join(seq(&written).file_name())).expect("the segment");
    assert_eq!(bytes.get(at..at + 6), Some(&b"threw\n"[..]));
    let mut forged = whole.clone();
    // Before the payload stand its digest (a two-byte head and 32 bytes), the storage field of two
    // bytes and the one-byte head of the payload.
    let digest = at - 35..at - 3;
    assert_eq!(whole[at - 37..at - 35], [0x58, 0x20]);
    forged[at - 35..at + 6].copy_from_slice(&bytes[at - 35..at + 6]);
    assert_ne!(forged[digest.clone()], whole[digest]);
    fs::write(&path, &forged).expect("changed");
    settle(&path);
    assert_eq!(lines(), Err("STORAGE_FAILURE"));

    // Damage in the last frame, which no page needs, is found by a read of the whole file only.
    let mut spoiled = whole.clone();
    let last = spoiled.len() - 10;
    spoiled[last] ^= 1;
    fs::write(&path, &spoiled).expect("changed");
    let whole_read = || SegmentStore::read_records_at(&path, seq(&receipt), 0, 1);
    assert_eq!(whole_read().expect_err("damaged").code, "STORAGE_FAILURE");
    settle(&path);
    assert_eq!(lines(), text(&["one", "two", "three"]));

    fs::write(&path, &whole).expect("restored");
    settle(&path);
    assert_eq!(lines(), text(&["one", "two", "three"]));
    fs::remove_file(&path).expect("deleted");
    assert_eq!(lines(), text(&[]));
    let gone = fixture.store.records_between(seq(&receipt), 0, 1);
    assert_eq!(gone.expect_err("no file").code, "NOT_FOUND");
}

/// INVARIANT: the kept rows stay under their limit, and the ones unused for longest go first.
#[test]
fn kept_rows_stay_under_their_limit() {
    let fixture = Fixture::new(config());
    let receipt = fixture.append(&["one"]).expect("appended");
    let path = fixture.dir.path().join(seq(&receipt).file_name());
    let file = fs::File::open(&path).expect("the segment");
    let bytes = fs::read(&path).expect("the segment");
    let index = || {
        let (envelopes, blobs) = super::scan::open(&bytes, seq(&receipt)).expect("a segment");
        blobs.index(&envelopes).expect("its frames are known")
    };
    let of = |sequence, length| {
        super::opened::Content::of(&file, SegmentSequence::new(sequence), length)
            .expect("the state of the file")
    };
    let opened = super::opened::Opened::with_limit(index().held_bytes() * 2);
    opened.keep(of(1, 9), index());
    opened.keep(of(2, 9), index());
    assert!(opened.get(of(1, 9)).is_some());
    assert!(
        opened.get(of(1, 8)).is_none(),
        "another length is other content"
    );
    opened.keep(of(3, 9), index());
    let kept = [1, 2, 3].map(|sequence| opened.get(of(sequence, 9)).is_some());
    assert_eq!(kept, [true, false, true]);
    let small = super::opened::Opened::with_limit(1);
    small.keep(of(1, 9), index());
    assert!(
        small.get(of(1, 9)).is_none(),
        "one over the limit is not kept"
    );
}

/// INVARIANT: a scan whose caller is gone fails with `CANCELLED` and visits no later segment, also
/// when it has selected no page.
#[test]
fn a_cancelled_scan_visits_no_later_segment() {
    let fixture = Fixture::new(retention_config());
    fixture.append(&["a"]).expect("appended");
    fixture.append(&["b"]).expect("appended");

    let cancellation = crate::QueryCancellation::default();
    let selections = std::cell::Cell::new(0);
    let error = fixture
        .store
        .scan_located(
            None,
            (&(0..u64::MAX), None),
            &crate::segment::ArchiveAccess::NotConfigured,
            |_| {
                selections.set(selections.get() + 1);
                cancellation.cancel();
                false
            },
            || cancellation.checkpoint(),
            |_, _, _| std::ops::ControlFlow::Continue(()),
        )
        .expect_err("the scan is cancelled");
    assert_eq!(error.code, "CANCELLED");
    assert_eq!(selections.get(), 1);
}

mod receipt_lookup {
    use super::*;
    use crate::segment::{
        ArchiveScope, Ordinal, ReceiptAttempt, ReceiptEntry, ReceiptKey,
        receipts::{self, Identity},
        store::{ReceiptFailure, ReceiptFailureCause, flush::append_receipts},
    };

    const INSTANCE: [u8; 16] = [7; 16];

    fn identified(lines: &[&str], request_id: &str, attempt: Option<(u64, u64)>) -> StoreBatch {
        let batch = batch(lines);
        let digest = *thin_rust_blake3::hash(lines.join("\n").as_bytes()).as_bytes();
        batch.with_identity(Identity {
            request_id: request_id.to_owned(),
            attempt: attempt.map(|(first, last)| ReceiptAttempt {
                instance: INSTANCE,
                first,
                last,
            }),
            digest,
        })
    }

    fn two_requests(fixture: &Fixture) -> SegmentSequence {
        let first = fixture
            .store
            .appender()
            .append(vec![identified(
                &["alpha", "beta"],
                "request-1",
                Some((10, 12)),
            )])
            .expect("the first request is accepted");
        fixture
            .store
            .appender()
            .append(vec![identified(&["gamma"], "request-2", None)])
            .expect("the second request is accepted");
        seq(&first)
    }

    fn texts(found: &super::super::ReceiptMatch) -> Vec<Vec<u8>> {
        found
            .records
            .as_ref()
            .expect("the records are local")
            .iter()
            .map(|(_, bytes)| bytes.clone())
            .collect()
    }

    /// INVARIANT: a batch whose segment is retired locally is found through its archived sidecar,
    /// and its records are read from the archived copy of the segment, equal to the local ones.
    #[test]
    fn an_archived_identity_is_found_with_its_records_from_the_archive() {
        let fixture = Fixture::new(config());
        let sequence = two_requests(&fixture);
        let Fixture { dir, store, .. } = fixture;
        let key = ReceiptKey::Request("request-1".to_owned());
        let local = store
            .find_receipts(&key, None, ArchiveScope::NotConfigured)
            .expect("the local lookup runs");
        store.shutdown().expect("the store shuts down");
        let archive_root = tempfile::tempdir().expect("a directory");
        let archive = archive_root.path().join("archive");
        fs::create_dir(&archive).expect("the archive directory");
        let name = sequence.receipts_name();
        fs::copy(dir.path().join(&name), archive.join(&name)).expect("the sidecar is archived");
        fs::copy(
            dir.path().join(sequence.file_name()),
            archive.join(sequence.file_name()),
        )
        .expect("the segment is archived");
        fs::remove_file(dir.path().join(&name)).expect("the local sidecar is retired");
        fs::remove_file(dir.path().join(sequence.file_name()))
            .expect("the local segment is retired");
        let store =
            SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("the store reopens");
        let found = store
            .find_receipts(&key, None, ArchiveScope::Directory(&archive))
            .expect("the lookup runs");
        assert!(found.archive_read, "{found:?}");
        assert!(found.is_complete(), "{found:?}");
        assert_eq!(found.matches.len(), 1, "{found:?}");
        assert_eq!(found.matches[0].entry.request_id, "request-1");
        assert_eq!(found.matches[0].records, local.matches[0].records);
        store.shutdown().expect("the store shuts down");
    }

    /// INVARIANT: a scan that is given the archive visits the segments that retention deleted, in
    /// their place among the local ones, as it visited them before, also when a segment is deleted
    /// while the scan runs. It leaves out an archived segment only by its sequence, it fails when a
    /// listed copy is gone, and it reports an archive that it could not read.
    #[test]
    fn a_scan_reads_the_segments_that_retention_deleted_from_the_archive() {
        use crate::segment::{ArchiveAccess, ArchiveCoverage};
        const HOUR: u64 = 60 * 60 * 1000;

        let fixture = Fixture::new(retention_config());
        let mut sequences = Vec::new();
        // The clock is set back before the last line, so it is received before its own segment's
        // sequence.
        for (line, hours) in [("a", 0), ("b", 10), ("c", 20), ("d", 5)] {
            fixture.clock.set(T0 + hours * HOUR);
            sequences.push(seq(&fixture.append(&[line]).expect("appended")));
        }
        let [a, b, c, d] = sequences[..] else {
            panic!("a segment for each line: {sequences:?}");
        };
        assert!(a < b && b < c && c < d, "{sequences:?}");
        let archive = tempfile::tempdir().expect("a directory");
        let archived = |sequence: SegmentSequence| archive.path().join(sequence.file_name());
        let retire = |sequence: SegmentSequence| {
            let local = fixture.dir.path().join(sequence.file_name());
            fs::copy(&local, archived(sequence)).expect("archived");
            fs::remove_file(&local).expect("deleted");
        };
        // A scan that runs `during` at the first record it visits.
        let scan = |access: &ArchiveAccess,
                    resume: Option<crate::segment::Position>,
                    received: std::ops::Range<u64>,
                    during: &dyn Fn()| {
            let mut visited = Vec::new();
            let scanned = fixture.store.scan_located(
                resume
                    .map(|from| {
                        from..(
                            SegmentSequence::new(u64::MAX),
                            crate::Ordinal::new(u64::MAX),
                        )
                    })
                    .as_ref(),
                (&received, None),
                access,
                |_| true,
                || Ok(()),
                |sequence, record, _| {
                    if visited.is_empty() {
                        during();
                    }
                    visited.push((sequence, record.bytes.clone()));
                    std::ops::ControlFlow::Continue(())
                },
            );
            scanned.and_then(|scanned| {
                scanned.whole()?;
                Ok((visited, scanned.coverage))
            })
        };
        let nothing = || ();
        let every = 0..u64::MAX;
        let (before, _) =
            scan(&ArchiveAccess::NotConfigured, None, every.clone(), &nothing).expect("a scan");
        assert_eq!(before.len(), 4);

        // "a" is still local and older than deleted segments, so the time before it is not all that
        // is unread.
        retire(b);
        retire(d);
        let unread = ArchiveAccess::Unreadable("not mounted".to_owned());
        let (local, coverage) = scan(&unread, None, every.clone(), &nothing).expect("a scan");
        assert_eq!(local, [before[0].clone(), before[2].clone()]);
        assert_eq!(
            coverage,
            ArchiveCoverage::Unread {
                newest: Some(c),
                reason: "not mounted".to_owned()
            }
        );
        retire(a);
        let read = ArchiveAccess::Directory(archive.path().to_owned());
        assert_eq!(
            scan(&read, None, every.clone(), &|| retire(c)).expect("a scan"),
            (before.clone(), ArchiveCoverage::Read)
        );
        let second = Some((b, Ordinal::new(0)));
        let (resumed, _) = scan(&read, second, every.clone(), &nothing).expect("a scan");
        assert_eq!(resumed, before[1..]);
        let at = T0 + 5 * HOUR;
        let (set_back, _) = scan(&read, None, at..at + 1, &nothing).expect("a scan");
        assert_eq!(set_back, before[3..]);

        let copy = fs::read(archived(b)).expect("the copy");
        let lose = || fs::remove_file(archived(b)).expect("the copy is gone");
        let lost = scan(&read, None, every, &lose).expect_err("a listed copy is gone");
        assert_eq!(lost.code, "STORAGE_FAILURE", "{lost}");
        fs::write(archived(b), copy).expect("the copy is back");

        // The copy of "a" is damaged, so a scan that opens it fails. The segment ended ten hours
        // after it began, and is left out of a scan that starts more than an hour later.
        fs::write(archived(a), b"damaged").expect("damaged");
        let late = |minutes: u64| {
            let from = T0 + 10 * HOUR + minutes * 60 * 1000;
            scan(&read, None, from..u64::MAX, &nothing)
        };
        assert_eq!(
            late(61).expect("the damaged copy is not opened").0,
            before[2..3]
        );
        assert_eq!(late(59).expect_err("it is opened").code, "STORAGE_FAILURE");

        fixture
            .store
            .read_archive(archive.path().to_owned(), || Ok(()))
            .expect("the archive is named once");
        let held = fixture.store.records_between(d, 0, 1).expect("archived");
        assert_eq!(held, [(Ordinal::new(0), b"d\n".to_vec())]);
    }

    /// INVARIANT: an archived sidecar that cannot be decoded, or that was never archived with its
    /// segment, leaves the retired segment unread, so the lookup is not complete and names it.
    #[test]
    fn an_unreadable_archived_sidecar_is_not_complete() {
        let fixture = Fixture::new(config());
        let sequence = two_requests(&fixture);
        let Fixture { dir, store, .. } = fixture;
        store.shutdown().expect("the store shuts down");
        let archive_root = tempfile::tempdir().expect("a directory");
        let archive = archive_root.path().join("archive");
        fs::create_dir(&archive).expect("the archive directory");
        let name = sequence.receipts_name();
        fs::copy(
            dir.path().join(sequence.file_name()),
            archive.join(sequence.file_name()),
        )
        .expect("the segment is archived");
        fs::remove_file(dir.path().join(&name)).expect("the local sidecar is retired");
        fs::remove_file(dir.path().join(sequence.file_name()))
            .expect("the local segment is retired");
        let store =
            SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("the store reopens");
        let key = ReceiptKey::Request("request-1".to_owned());
        let unread = || {
            let found = store
                .find_receipts(&key, None, ArchiveScope::Directory(&archive))
                .expect("the lookup runs");
            assert!(!found.is_complete(), "{found:?}");
            found.without_receipts
        };
        assert_eq!(unread(), vec![sequence], "the sidecar is absent");
        fs::write(archive.join(&name), b"not a sidecar").expect("a corrupt archived sidecar");
        assert_eq!(unread(), vec![sequence], "the sidecar is corrupt");
        store.shutdown().expect("the store shuts down");
    }

    /// INVARIANT: each identity lookup returns exactly the records an exhaustive scan of the store
    /// finds in the batch's ordinal range, and a request nobody sent matches nothing and is complete.
    #[test]
    fn every_identity_lookup_agrees_with_an_exhaustive_scan() {
        let fixture = Fixture::new(config());
        type Request = (&'static [&'static str], &'static str, Option<(u64, u64)>);
        let requests: [Request; 4] = [
            (&["alpha", "beta"], "request-a", None),
            (&["gamma"], "request-b", None),
            (&["alpha", "delta"], "request-c", None),
            (&["epsilon"], "request-d", Some((21, 22))),
        ];
        for (lines, id, attempt) in requests {
            fixture
                .store
                .appender()
                .append(vec![identified(lines, id, attempt)])
                .expect("the request is accepted");
        }
        let scanned = fixture
            .store
            .records_received_between(0, u64::MAX)
            .expect("the scan runs");
        for (lines, id, attempt) in requests {
            let digest = *thin_rust_blake3::hash(lines.join("\n").as_bytes()).as_bytes();
            let mut keys = vec![
                ReceiptKey::Request(id.to_owned()),
                ReceiptKey::Digest(digest),
            ];
            if let Some((first, _)) = attempt {
                keys.push(ReceiptKey::Attempt {
                    instance: INSTANCE,
                    sequence: first,
                });
            }
            for key in keys {
                let found = fixture
                    .store
                    .find_receipts(&key, None, ArchiveScope::NotConfigured)
                    .expect("the lookup runs");
                assert_eq!(found.matches.len(), 1, "{key:?}");
                let batch = &found.matches[0].entry;
                let expected: Vec<Vec<u8>> = scanned
                    .iter()
                    .filter(|record| {
                        record.sequence == batch.sequence
                            && batch.ordinals.contains(&record.ordinal)
                    })
                    .map(|record| record.bytes.clone())
                    .collect();
                assert!(!expected.is_empty(), "{key:?}");
                assert_eq!(texts(&found.matches[0]), expected, "{key:?}");
            }
        }
        let unknown = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("never-sent".to_owned()),
                None,
                ArchiveScope::NotConfigured,
            )
            .expect("the lookup runs");
        assert!(unknown.matches.is_empty());
        assert!(unknown.is_complete(), "{unknown:?}");
    }

    /// INVARIANT: a miss while the configured archive is unreadable is incomplete and names the
    /// reason, so it is never reported as absent; a batch found in the local segments still returns.
    #[test]
    fn a_miss_with_an_unreadable_archive_is_incomplete_and_names_the_reason() {
        let fixture = Fixture::new(config());
        two_requests(&fixture);
        let unreadable = ArchiveScope::Unreadable("the archive is not mounted");
        let miss = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("nobody-sent-this".to_owned()),
                None,
                unreadable,
            )
            .expect("the lookup runs");
        assert!(miss.matches.is_empty());
        assert!(!miss.is_complete(), "{miss:?}");
        assert!(
            miss.unread_parts().contains("the archive is not mounted"),
            "{}",
            miss.unread_parts()
        );
        let hit = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("request-1".to_owned()),
                None,
                unreadable,
            )
            .expect("the lookup runs");
        assert_eq!(hit.matches.len(), 1, "{hit:?}");
        assert!(
            !hit.is_complete(),
            "a found match still states the unread archive"
        );
    }

    /// INVARIANT: an archive directory that does not exist is not read, so a miss over the fully
    /// read local segments is not complete, and the answer names the reason.
    #[test]
    fn a_missing_archive_directory_is_not_read_and_names_the_reason() {
        let fixture = Fixture::new(config());
        two_requests(&fixture);
        let missing = fixture.dir.path().join("archive-not-yet-created");
        let miss = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("nobody-sent-this".to_owned()),
                None,
                ArchiveScope::Directory(&missing),
            )
            .expect("the lookup runs");
        assert!(miss.matches.is_empty());
        assert!(!miss.archive_read, "{miss:?}");
        assert!(!miss.is_complete(), "{miss:?}");
        assert!(miss.unread_parts().contains("does not exist"), "{miss:?}");
    }

    #[test]
    fn each_identity_finds_its_batch_and_only_its_batch() {
        let fixture = Fixture::new(config());
        two_requests(&fixture);
        let digest = *thin_rust_blake3::hash(b"alpha\nbeta").as_bytes();
        for key in [
            ReceiptKey::Request("request-1".to_owned()),
            ReceiptKey::Digest(digest),
            ReceiptKey::Attempt {
                instance: INSTANCE,
                sequence: 11,
            },
        ] {
            let found = fixture
                .store
                .find_receipts(&key, None, ArchiveScope::NotConfigured)
                .expect("the lookup runs");
            assert_eq!(found.matches.len(), 1, "{key:?}");
            assert_eq!(
                texts(&found.matches[0]),
                [b"alpha\n".to_vec(), b"beta\n".to_vec()],
                "{key:?}"
            );
            assert_eq!(found.receipts_read, 2);
        }
        let outside = fixture
            .store
            .find_receipts(
                &ReceiptKey::Attempt {
                    instance: INSTANCE,
                    sequence: 13,
                },
                None,
                ArchiveScope::NotConfigured,
            )
            .expect("the lookup runs");
        assert!(outside.matches.is_empty());
        let late = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("request-1".to_owned()),
                Some(T0 + 1_000_000..T0 + 2_000_000),
                ArchiveScope::NotConfigured,
            )
            .expect("the lookup runs");
        assert!(
            late.matches.is_empty(),
            "a window after receipt excludes the batch"
        );
    }

    /// INVARIANT: a segment whose sidecar cannot be created still answers its appends, and each of
    /// its batches with an identity is counted. A batch without one has no receipt to lose.
    #[test]
    fn a_batch_stored_without_a_sidecar_is_counted() {
        let fixture = Fixture::new(config());
        let sequence = SegmentSequence::new(T0);
        fs::write(fixture.dir.path().join(sequence.receipts_name()), b"").expect("the name");
        let receipt = fixture
            .store
            .appender()
            .append(vec![
                identified(&["a"], "request-1", None),
                batch(&["b"]),
                identified(&["c"], "request-2", None),
            ])
            .expect("the append is answered");
        assert_eq!(seq(&receipt), sequence);
        let stats = fixture.store.stats();
        assert_eq!(stats.unrecorded_receipts, 2);
        assert_eq!(
            stats.last_receipt_failure,
            Some(ReceiptFailure {
                sequence,
                received_at_ms: T0,
                cause: ReceiptFailureCause::NoSidecar,
            })
        );
    }

    /// INVARIANT: an entry that cannot be encoded is counted alone, and a failed write counts the
    /// entries in it and every later one. A reader stops at the part a failed write leaves behind,
    /// so an entry after it would read as absent although nothing counted it.
    #[test]
    fn an_entry_the_sidecar_does_not_take_is_counted_by_cause() {
        /// A file that takes `room` bytes and then fails.
        struct Full {
            taken: Vec<u8>,
            room: usize,
        }
        impl std::io::Write for Full {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                let taken = bytes.len().min(self.room - self.taken.len());
                if taken == 0 {
                    return Err(std::io::ErrorKind::StorageFull.into());
                }
                self.taken.extend_from_slice(&bytes[..taken]);
                Ok(taken)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let entry = |request_id: &str| ReceiptEntry {
            sequence: SegmentSequence::new(T0),
            received_at_ms: T0,
            ordinals: Ordinal::new(0)..Ordinal::new(1),
            request_id: request_id.to_owned(),
            attempt: None,
            digest: [0; 32],
        };
        let long = "x".repeat(usize::from(u16::MAX) + 1);
        let sequence = SegmentSequence::new(T0);
        let one = receipts::encode(&entry("a")).expect("it fits").len();
        let mut sidecar = Some(Full {
            taken: Vec::new(),
            room: one + 1,
        });

        let left = append_receipts(
            sequence,
            &mut sidecar,
            [entry("a"), entry(&long)].into_iter(),
        );
        assert_eq!(left, [(ReceiptFailureCause::Encoding, 1)]);
        assert_eq!(sidecar.as_ref().map(|file| file.taken.len()), Some(one));

        let left = append_receipts(sequence, &mut sidecar, [entry("b"), entry("c")].into_iter());
        assert_eq!(
            left,
            [
                (ReceiptFailureCause::Encoding, 0),
                (ReceiptFailureCause::Write, 2)
            ]
        );
        let left = append_receipts(sequence, &mut sidecar, [entry("d")].into_iter());
        assert_eq!(left, [(ReceiptFailureCause::NoSidecar, 1)]);
    }

    #[test]
    fn a_segment_without_a_sidecar_is_named_and_stays_readable() {
        let fixture = Fixture::new(config());
        let sequence = two_requests(&fixture);
        fs::remove_file(fixture.dir.path().join(sequence.receipts_name()))
            .expect("the sidecar is removed");
        let found = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("request-1".to_owned()),
                None,
                ArchiveScope::NotConfigured,
            )
            .expect("the lookup runs");
        assert!(found.matches.is_empty());
        assert_eq!(found.without_receipts, [sequence]);
        assert!(
            !found.is_complete(),
            "an unread segment is not an absent request"
        );
        assert_eq!(fixture.stored(sequence), ["alpha", "beta", "gamma"]);
    }

    #[test]
    fn a_torn_sidecar_keeps_the_entries_before_the_tear() {
        let fixture = Fixture::new(config());
        let sequence = two_requests(&fixture);
        let path = fixture.dir.path().join(sequence.receipts_name());
        let length = fs::metadata(&path).expect("the sidecar exists").len();
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|file| file.set_len(length - 3))
            .expect("the sidecar is cut");
        let first = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("request-1".to_owned()),
                None,
                ArchiveScope::NotConfigured,
            )
            .expect("the lookup runs");
        assert_eq!(first.matches.len(), 1);
        assert_eq!(first.torn, [sequence]);
        let second = fixture
            .store
            .find_receipts(
                &ReceiptKey::Request("request-2".to_owned()),
                None,
                ArchiveScope::NotConfigured,
            )
            .expect("the lookup runs");
        assert!(second.matches.is_empty());
        assert!(!second.is_complete());
    }
}

/// INVARIANT: when the writer thread panics, appends that arrive afterwards fail with the
/// writer's failure. `SHUTTING_DOWN` names a shutdown that was requested, and none was.
#[test]
fn an_append_after_the_writer_thread_panics_reports_the_failure_not_a_shutdown() {
    let fixture = Fixture::new(config());
    fixture.plan.panic_creates.store(true, Ordering::SeqCst);
    assert!(
        fixture.append(&["first"]).is_err(),
        "the panicking request fails"
    );
    let later = fixture
        .append(&["second"])
        .expect_err("an append after the writer panicked fails");
    assert_eq!(later.code, "STORAGE_FAILURE", "{later:?}");
}

mod record_search {
    use super::super::search::{FieldPredicate, FieldValue, Origin, Search, SearchQuery};
    use super::*;
    use crate::segment::ArchiveScope;
    use crate::segment::Ordinal;

    /// One batch of JSON-lines records, each given as its bytes without the newline, with the
    /// source time of each record in nanoseconds, or none.
    fn records(lines: &[&[u8]], times: Option<Vec<i64>>) -> StoreBatch {
        let mut bytes = Vec::new();
        let mut ends = Vec::new();
        for line in lines {
            bytes.extend_from_slice(line);
            bytes.push(b'\n');
            ends.push(bytes.len());
        }
        let batch = StoreBatch::new(source(), Format::Jsonl, bytes, ends);
        match times {
            Some(times) => batch.with_source_times(times),
            None => batch,
        }
    }

    fn text(field: &str, value: &str) -> FieldPredicate {
        FieldPredicate {
            pointer: field.to_owned(),
            value: FieldValue::String(value.to_owned()),
        }
    }

    fn ids(found: &Search) -> Vec<String> {
        found
            .hits
            .iter()
            .map(|hit| String::from_utf8_lossy(&hit.bytes).trim_end().to_owned())
            .collect()
    }

    /// INVARIANT: a literal matches inside one record only, a structured predicate compares
    /// decoded JSON values so an escaped spelling equals the plain one, and a record that is
    /// not JSON is counted rather than matched.
    #[test]
    fn literal_and_structured_predicates_select_by_what_the_record_says() {
        let fixture = Fixture::new(config());
        fixture
            .store
            .appender()
            .append(vec![records(
                &[
                    r#"{"id":"r1","msg":"caf\u00e9 \"x\""}"#.as_bytes(),
                    "{\"id\":\"r2\",\"msg\":\"café \\\"x\\\"\"}".as_bytes(),
                    b"\xff\xfe binary r2",
                    br#"{"id":"r4","n":10,"ok":true}"#,
                    br#"{"id":"r5","gone":null}"#,
                ],
                None,
            )])
            .expect("appended");
        let search = |query: &SearchQuery| {
            fixture
                .store
                .search(query, ArchiveScope::NotConfigured)
                .expect("the scan runs")
        };
        let literal = search(&SearchQuery {
            literal: Some(b"r2".to_vec()),
            ..SearchQuery::default()
        });
        assert_eq!(literal.hits.len(), 2, "the JSON record and the binary one");
        let spelled = search(&SearchQuery {
            fields: vec![text("/msg", "café \"x\"")],
            ..SearchQuery::default()
        });
        assert_eq!(spelled.hits.len(), 2, "{spelled:?}");
        assert_eq!(spelled.hits[0].ordinal, Ordinal::new(0));
        assert_eq!(spelled.not_json, 1, "the binary record is counted");
        assert!(spelled.is_complete());
        let number = search(&SearchQuery {
            fields: vec![
                FieldPredicate {
                    pointer: "/n".to_owned(),
                    value: FieldValue::Number("10".to_owned()),
                },
                FieldPredicate {
                    pointer: "/ok".to_owned(),
                    value: FieldValue::Bool(true),
                },
            ],
            ..SearchQuery::default()
        });
        assert_eq!(ids(&number).len(), 1, "{number:?}");
        let null = search(&SearchQuery {
            fields: vec![FieldPredicate {
                pointer: "/gone".to_owned(),
                value: FieldValue::Null,
            }],
            ..SearchQuery::default()
        });
        assert_eq!(ids(&null), vec![r#"{"id":"r5","gone":null}"#], "{null:?}");
    }

    /// INVARIANT: the receipt window and the event window are half-open, a record with no
    /// source time is counted and not selected under an event window, and a continuation
    /// resumes after the last hit without repeating or skipping a record.
    #[test]
    fn windows_are_half_open_and_a_continuation_resumes_after_the_last_hit() {
        let fixture = Fixture::new(config());
        let appender = fixture.store.appender();
        appender
            .append(vec![records(
                &[br#"{"id":"a"}"#, br#"{"id":"b"}"#, br#"{"id":"c"}"#],
                Some(vec![100, 200, crate::segment::NO_SOURCE_TIME_NS]),
            )])
            .expect("appended");
        fixture.clock.set(T0 + 1000);
        appender
            .append(vec![records(&[br#"{"id":"d"}"#], Some(vec![200]))])
            .expect("appended");
        let search = |query: SearchQuery| {
            fixture
                .store
                .search(&query, ArchiveScope::NotConfigured)
                .expect("the scan runs")
        };
        let received = search(SearchQuery {
            received_ms: Some(T0..T0 + 1000),
            ..SearchQuery::default()
        });
        assert_eq!(received.hits.len(), 3, "the end of the window is excluded");
        let event = search(SearchQuery {
            event_ns: Some(100..200),
            ..SearchQuery::default()
        });
        assert_eq!(ids(&event), vec![r#"{"id":"a"}"#], "{event:?}");
        assert_eq!(event.unplaced, 1, "the record with no source time");
        let mut seen = Vec::new();
        let mut after = None;
        loop {
            let page = search(SearchQuery {
                after,
                limit: Some(3),
                ..SearchQuery::default()
            });
            seen.extend(ids(&page));
            match page.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        assert_eq!(seen.len(), 4, "{seen:?}");
        assert_eq!(seen[3], r#"{"id":"d"}"#);
    }

    /// INVARIANT: a segment retired locally is read from its archived copy and its records equal
    /// the local ones with the origin named, a segment held in both places is read once, and an
    /// archived copy that cannot be read is a named gap, not an empty answer.
    #[test]
    fn archived_segments_are_scanned_once_with_their_origin_and_gaps() {
        let fixture = Fixture::new(config());
        let first = fixture
            .store
            .appender()
            .append(vec![records(&[br#"{"id":"a"}"#, br#"{"id":"b"}"#], None)])
            .expect("appended");
        let sequence = seq(&first);
        let Fixture { dir, store, .. } = fixture;
        let query = SearchQuery {
            fields: vec![text("/id", "b")],
            ..SearchQuery::default()
        };
        let local = store
            .search(&query, ArchiveScope::NotConfigured)
            .expect("the local scan runs");
        store.shutdown().expect("the store shuts down");
        let archive_root = tempfile::tempdir().expect("a directory");
        let archive = archive_root.path().join("archive");
        fs::create_dir(&archive).expect("the archive directory");
        fs::copy(
            dir.path().join(sequence.file_name()),
            archive.join(sequence.file_name()),
        )
        .expect("the segment is archived");
        let store =
            SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("the store reopens");
        let both = store
            .search(&query, ArchiveScope::Directory(&archive))
            .expect("the scan runs");
        assert_eq!(both.hits.len(), 1, "a second copy is not counted: {both:?}");
        assert_eq!(both.hits[0].origin, Origin::Local);
        assert!(both.is_complete());
        store.shutdown().expect("the store shuts down");
        fs::remove_file(dir.path().join(sequence.file_name())).expect("retired locally");
        let store =
            SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("the store reopens");
        let archived = store
            .search(&query, ArchiveScope::Directory(&archive))
            .expect("the scan runs");
        assert_eq!(archived.hits.len(), 1, "{archived:?}");
        assert_eq!(archived.hits[0].origin, Origin::Archive);
        assert_eq!(archived.hits[0].bytes, local.hits[0].bytes);
        assert_eq!(archived.hits[0].ordinal, local.hits[0].ordinal);
        assert!(archived.is_complete());
        fs::write(archive.join(sequence.file_name()), b"not a segment").expect("damaged");
        let damaged = store
            .search(&query, ArchiveScope::Directory(&archive))
            .expect("the scan runs");
        assert!(damaged.hits.is_empty(), "{damaged:?}");
        assert!(!damaged.is_complete(), "{damaged:?}");
        assert_eq!(damaged.gaps[0].sequence, sequence);
        assert_eq!(damaged.gaps[0].origin, Origin::Archive);
        let missing = store
            .search(
                &query,
                ArchiveScope::Directory(&archive_root.path().join("absent")),
            )
            .expect("the scan runs");
        assert!(
            !missing.archive_read && !missing.is_complete(),
            "{missing:?}"
        );
        store.shutdown().expect("the store shuts down");
    }
}

/// The roll-set catalogue against what the segments hold.
mod catalogue {
    use super::super::{ArchiveAccess, ArchiveCoverage, CataloguePass, rollset::Window};
    use super::*;
    use purrdf::gts::v2::{
        ReadLimits, SignatureInputs,
        roll_set::{
            CatalogueBinding, CatalogueSettings, MemberIdentity, PageVocabulary, SealedMember,
            read_catalogue, rebuild_catalogue,
        },
    };
    use std::ops::Range;

    const EVERY: Range<u64> = 0..u64::MAX;

    /// A store with an archive and a catalogue, both beside the segment directory.
    struct Listed {
        fixture: Fixture,
        beside: TempDir,
    }

    impl Listed {
        fn new() -> Self {
            let fixture = Fixture::new(retention_config());
            let beside = tempfile::tempdir().expect("a directory");
            fs::create_dir(beside.path().join("archive")).expect("the archive");
            let listed = Self { fixture, beside };
            let store = &listed.fixture.store;
            store.keep_catalogue(listed.file()).expect("a catalogue");
            store
                .read_archive(listed.archive(), || Ok(()))
                .expect("an archive");
            listed
        }

        fn archive(&self) -> PathBuf {
            self.beside.path().join("archive")
        }

        fn file(&self) -> PathBuf {
            self.beside.path().join("catalogue")
        }

        /// Close one segment with a record received at `received` for each source time.
        fn segment(&self, received: u64, source: &str, events: &[Option<u64>]) -> SegmentSequence {
            self.fixture.clock.set(received);
            let line = format!("{source} {received}\n");
            let ends = (1..=events.len()).map(|count| count * line.len()).collect();
            let times = events
                .iter()
                .map(|at| at.map_or(crate::NO_SOURCE_TIME_NS, |ms| ms as i64 * 1_000_000))
                .collect();
            let batch = StoreBatch::new(
                SegmentSource::new(source).expect("a source"),
                Format::Log,
                line.repeat(events.len()).into_bytes(),
                ends,
            )
            .with_source_times(times);
            let appended = self.fixture.store.appender().append(vec![batch]);
            let sequence = seq(&appended.expect("appended"));
            wait_for("the close", || {
                self.fixture
                    .store
                    .ranges
                    .lock()
                    .unwrap()
                    .contains_key(&sequence)
            });
            sequence
        }

        /// Give each segment file an age, as it has by the time a pass reads it in service.
        fn settle(&self) {
            for dir in [self.fixture.dir.path().to_owned(), self.archive()] {
                for name in entries(&dir) {
                    let file = fs::File::options()
                        .append(true)
                        .open(dir.join(&name))
                        .expect("a file");
                    let written = file.metadata().and_then(|state| state.modified());
                    // A file that has its age keeps it: another time would be another content.
                    let age = written.expect("a time").elapsed().unwrap_or_default();
                    if age < Duration::from_secs(30) {
                        let then = std::time::SystemTime::now() - Duration::from_secs(60);
                        file.set_modified(then).expect("aged");
                    }
                }
            }
        }

        /// Give each local segment file a time of modification that is still to come, so that a pass
        /// takes it for one that can change, however long the test ran before.
        fn unsettle(&self) {
            let dir = self.fixture.dir.path();
            let then = std::time::SystemTime::now() + Duration::from_secs(3_600);
            for name in entries(dir) {
                let file = fs::File::options()
                    .append(true)
                    .open(dir.join(&name))
                    .expect("a file");
                file.set_modified(then).expect("dated");
            }
        }

        fn pass(&self) -> CataloguePass {
            self.settle();
            self.fixture.store.catalogue_pass().expect("the pass runs")
        }

        fn archive_pass(&self) -> Vec<SegmentSequence> {
            let pass = self.fixture.store.archive_pass(&self.archive());
            pass.expect("the pass runs").retired
        }

        /// The segments that a read of the window opens.
        fn opened(&self, received: &Range<u64>, events: Option<&Range<u64>>) -> usize {
            let window = Window {
                received: Some(received),
                events,
                published: None,
            };
            let store = &self.fixture.store;
            let access = store.archive_access();
            let selected = store.selected(None, window, &access, &mut || Ok(()));
            selected.expect("selected").segments.len()
        }

        /// The records received and, with `events`, written in the ranges, and those of them
        /// without a source time.
        fn read(&self, received: &Range<u64>, events: Option<&Range<u64>>) -> Vec<(u64, Vec<u8>)> {
            let store = &self.fixture.store;
            let mut found = Vec::new();
            store
                .scan_located(
                    None,
                    (received, events),
                    &store.archive_access(),
                    |_| true,
                    || Ok(()),
                    |sequence, record, at| {
                        let inside = events.is_none_or(|events| {
                            at.is_none_or(|ns| events.contains(&(ns as u64 / 1_000_000)))
                        });
                        if inside {
                            found.push((sequence.get(), record.bytes.clone()));
                        }
                        std::ops::ControlFlow::Continue(())
                    },
                )
                .expect("a scan");
            found
        }
    }

    /// Segments with overlapping receipt and source times, one of them with a record without a
    /// source time and one without any.
    fn filled() -> Listed {
        let listed = Listed::new();
        listed.segment(T0, "a", &[Some(100), Some(900)]);
        listed.segment(T0 + 1_000, "b", &[Some(5_000)]);
        listed.segment(T0 + 2_000, "a", &[Some(800), None]);
        listed.segment(T0 + 3_000, "c", &[None]);
        listed.segment(T0 + 4_000, "b", &[Some(850), Some(6_000)]);
        listed
    }

    /// INVARIANT: a read by receipt and source time ranges gives the same records with the
    /// catalogue as without it, before and after segments move to the archive, and opens no
    /// segment that the catalogue shows to hold nothing for it.
    #[test]
    fn a_read_by_the_catalogue_gives_what_an_exhaustive_read_gives() {
        let listed = filled();
        let receipts = [EVERY, T0..T0 + 1, T0 + 1..T0 + 3_001, T0 + 4_001..u64::MAX];
        let events = [
            None,
            Some(0..100),
            Some(0..101),
            Some(900..5_000),
            Some(850..901),
        ];
        let read_all = || -> Vec<_> {
            let pairs = receipts
                .iter()
                .flat_map(|received| events.iter().map(move |events| (received, events.as_ref())));
            pairs
                .map(|(received, events)| listed.read(received, events))
                .collect()
        };
        let exhaustive = read_all();
        let none = Some(10_000..10_001);
        assert_eq!(listed.opened(&EVERY, none.as_ref()), 5);

        assert_eq!(listed.pass().added, 5);
        assert_eq!(read_all(), exhaustive);
        // Only the two segments that hold a record without a source time are opened.
        assert_eq!(listed.opened(&EVERY, none.as_ref()), 2);

        listed.fixture.clock.set(T0 + 120_000);
        assert_eq!(listed.archive_pass().len(), 4);
        listed.settle();
        // The four copies are not compared yet. The newest segment is still local.
        assert_eq!(read_all(), exhaustive);
        assert_eq!(listed.opened(&EVERY, none.as_ref()), 4);
        assert_eq!(listed.pass().confirmed, 4);
        assert_eq!(read_all(), exhaustive);
        assert_eq!(listed.opened(&EVERY, none.as_ref()), 2);
        // The rule by sequence keeps every segment within an hour. The catalogue is exact.
        assert_eq!(listed.opened(&(T0 + 1_000..T0 + 1_001), None), 1);
    }

    /// INVARIANT: a segment that cannot be read is counted and does not keep the others out of the
    /// catalogue, both when it has no entry yet and when its file is to be compared with its entry.
    #[test]
    fn a_catalogue_pass_counts_an_unreadable_segment_and_goes_on() {
        for has_entry in [false, true] {
            let listed = filled();
            // With entries first, the comparison runs on the copies once they are written, so the
            // confirmation reaches the unreadable copy. The first pass must find every file too new
            // to be confirmed: one that it confirms is not compared again before a read.
            if has_entry {
                listed.unsettle();
                let first = listed
                    .fixture
                    .store
                    .catalogue_pass()
                    .expect("the pass runs");
                assert_eq!(first.added, 5);
            }
            listed.fixture.clock.set(T0 + 120_000);
            let moved = listed.archive_pass();
            listed.settle();
            let copy = listed.archive().join(moved[0].file_name());
            fs::remove_file(&copy).expect("removed");
            fs::create_dir(&copy).expect("an unreadable copy");
            let store = &listed.fixture.store;
            let pass = store.catalogue_pass().expect("the pass runs");
            let others = if has_entry {
                pass.confirmed
            } else {
                pass.added
            };
            // The same four files are reached either way: three readable copies and the newest segment.
            assert_eq!((others, pass.unread), (4, 1));
        }
    }

    /// INVARIANT: the entries are those of the segments' own pages, as the supplier's rebuild
    /// derives them, for the segments whose every record has a source time.
    #[test]
    fn the_catalogue_agrees_with_a_rebuild_by_the_supplier() {
        let listed = Listed::new();
        let made = [
            listed.segment(T0, "a", &[Some(100), Some(900)]),
            listed.segment(T0 + 1_000, "b", &[Some(5_000)]),
        ];
        assert_eq!(listed.pass().added, 2);
        let files = made.map(|sequence| {
            fs::read(listed.fixture.dir.path().join(sequence.file_name())).expect("a segment")
        });
        let units = made
            .iter()
            .zip(&files)
            .enumerate()
            .map(|(index, (sequence, bytes))| SealedMember {
                identity: MemberIdentity::new(&format!("urn:sparrow:segment:{sequence}"))
                    .expect("an identity"),
                ordinal: index as u64 + 1,
                bytes,
            });
        let predicate = |name: &str| format!("{}{name}", crate::RDF_VOCABULARY_NAMESPACE);
        let vocabulary = PageVocabulary::new(
            &predicate("receivedFrom"),
            &predicate("receivedTo"),
            &predicate("records"),
            1_000_000,
        )
        .and_then(|names| names.with_events(&predicate("eventFrom"), &predicate("eventTo")))
        .expect("a vocabulary");
        let rebuilt = rebuild_catalogue(
            units,
            CatalogueSettings::new(
                "urn:sparrow:segments",
                "urn:sparrow:vocab:receivedMs",
                Some([
                    "urn:sparrow:vocab:eventFromMs",
                    "urn:sparrow:vocab:eventToMs",
                ]),
            )
            .expect("settings"),
            &vocabulary,
            CatalogueBinding::Bytes,
            ReadLimits::default(),
            &SignatureInputs::default(),
            None,
        )
        .expect("the supplier rebuilds");
        assert_eq!(fs::read(listed.file()).expect("the catalogue"), rebuilt);
        read_catalogue(
            &rebuilt,
            ReadLimits::default(),
            &SignatureInputs::default(),
            None,
        )
        .expect("it reads");
    }

    /// INVARIANT: a catalogue goes on after a restart, and one that is cut, damaged or gone is
    /// written again with the same entries. Reads give the same records meanwhile.
    #[test]
    fn a_catalogue_that_is_cut_damaged_or_gone_is_written_again() {
        let listed = filled();
        assert_eq!(listed.pass().added, 5);
        let whole = fs::read(listed.file()).expect("the catalogue");
        let exhaustive = listed.read(&EVERY, None);
        let reopen = |listed: Listed, change: &dyn Fn(&Path)| {
            let Listed { fixture, beside } = listed;
            let Fixture {
                dir,
                clock,
                plan,
                store,
            } = fixture;
            store.shutdown().expect("the store shuts down");
            let store = SegmentStore::open(dir.path(), retention_config(), clock.clone())
                .expect("the store reopens");
            let fixture = Fixture {
                dir,
                clock,
                plan,
                store,
            };
            let listed = Listed { fixture, beside };
            change(&listed.file());
            let store = &listed.fixture.store;
            store.keep_catalogue(listed.file()).expect("a catalogue");
            store
                .read_archive(listed.archive(), || Ok(()))
                .expect("an archive");
            listed
        };
        let mut listed = reopen(listed, &|_| ());
        let resumed = listed.pass();
        assert_eq!((resumed.added, resumed.confirmed), (0, 5));
        assert_eq!(fs::read(listed.file()).expect("the catalogue"), whole);

        let mut flipped = whole.clone();
        flipped[whole.len() / 2] ^= 1;
        for damaged in [Some(&whole[..whole.len() - 7]), Some(&flipped[..]), None] {
            listed = reopen(listed, &|file| match damaged {
                Some(bytes) => fs::write(file, bytes).expect("damaged"),
                None => fs::remove_file(file).expect("removed"),
            });
            assert_eq!(listed.read(&EVERY, None), exhaustive);
            assert_eq!(listed.pass().added, 5);
            assert_eq!(fs::read(listed.file()).expect("the catalogue"), whole);
        }
        listed.segment(T0 + 5_000, "d", &[Some(1)]);
        assert_eq!(listed.pass().added, 1, "it goes on after the new catalogue");
    }

    /// INVARIANT: an entry leaves out no file that is not the catalogued one: such a file is opened.
    #[test]
    fn a_changed_segment_file_is_opened_whatever_its_entry_says() {
        let listed = Listed::new();
        let sequence = listed.segment(T0, "a", &[Some(100)]);
        listed.segment(T0 + 1_000, "b", &[Some(100)]);
        listed.fixture.clock.set(T0 + 120_000);
        assert_eq!(listed.archive_pass(), [sequence]);
        assert_eq!(listed.pass().added, 2);
        let elsewhere = Some(500..600);
        assert_eq!(listed.opened(&EVERY, elsewhere.as_ref()), 0);

        let copy = listed.archive().join(sequence.file_name());
        let mut bytes = fs::read(&copy).expect("the copy");
        let middle = bytes.len() / 2;
        bytes[middle] ^= 1;
        fs::write(&copy, bytes).expect("changed");
        assert_eq!(listed.opened(&EVERY, elsewhere.as_ref()), 1);
        assert_eq!(listed.pass().changed, 1);
        assert_eq!(listed.opened(&EVERY, elsewhere.as_ref()), 1);
    }

    /// INVARIANT: a listing of an interval counts each record once, wherever its segment is, gives
    /// the interval the records cover, and names the segments it could not read.
    #[test]
    fn a_source_listing_counts_once_through_a_move_and_names_what_it_cannot_read() {
        let listed = filled();
        listed.pass();
        let store = &listed.fixture.store;
        let list = |received: &Range<u64>| {
            store
                .list_sources(None, received, 10, || Ok(()))
                .expect("a listing")
        };
        let rows = |listing: &crate::segment::SourceListing| -> Vec<_> {
            let rows = listing.sources.iter();
            rows.map(|(source, span)| (source.clone(), span.records, span.first_ms, span.last_ms))
                .collect()
        };
        let whole = [
            ("a".to_owned(), 4, T0, T0 + 2_000),
            ("b".to_owned(), 3, T0 + 1_000, T0 + 4_000),
            ("c".to_owned(), 1, T0 + 3_000, T0 + 3_000),
        ];
        assert_eq!(rows(&list(&EVERY)), whole);
        assert_eq!(
            rows(&list(&(T0 + 1..T0 + 1_001))),
            [("b".to_owned(), 1, T0 + 1_000, T0 + 1_000)]
        );

        listed.fixture.clock.set(T0 + 120_000);
        let retired = listed.archive_pass();
        assert_eq!(retired.len(), 4);
        let moved = list(&EVERY);
        assert_eq!(rows(&moved), whole);
        assert_eq!(
            (moved.inaccessible, moved.coverage),
            (vec![], ArchiveCoverage::Read)
        );

        fs::remove_file(listed.archive().join(retired[1].file_name())).expect("lost");
        fs::write(listed.archive().join(retired[3].file_name()), b"damaged").expect("damaged");
        let gone = list(&EVERY);
        assert_eq!(gone.inaccessible, [retired[1], retired[3]]);
        assert_eq!(rows(&gone).len(), 2);
        assert_eq!(
            store
                .list_sources(None, &EVERY, 1, || Ok(()))
                .expect_err("over the limit")
                .code,
            "RESOURCE_LIMIT"
        );
        assert!(matches!(
            store.archive_access(),
            ArchiveAccess::Directory(_)
        ));
    }

    /// INVARIANT: when the archive does not answer, the listing names every archived segment that
    /// the catalogue places in the interval, and no other.
    #[test]
    fn a_source_listing_names_the_archived_segments_of_an_archive_that_is_away() {
        let fixture = Fixture::new(retention_config());
        let beside = tempfile::tempdir().expect("a directory");
        let away = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let state = Arc::clone(&away);
        fixture
            .store
            .keep_catalogue(beside.path().join("catalogue"))
            .expect("a catalogue");
        let archive = beside.path().join("archive");
        fs::create_dir(&archive).expect("the archive");
        fixture
            .store
            .read_archive(archive, move || {
                if state.load(Ordering::Relaxed) {
                    Err("not mounted".to_owned())
                } else {
                    Ok(())
                }
            })
            .expect("an archive");
        let listed = Listed { fixture, beside };
        let first = listed.segment(T0, "a", &[None]);
        listed.segment(T0 + 1_000, "b", &[None]);
        listed.segment(T0 + 2_000, "b", &[None]);
        listed.fixture.clock.set(T0 + 120_000);
        assert_eq!(listed.archive_pass().len(), 2);
        listed.pass();
        away.store(true, Ordering::Relaxed);
        let store = &listed.fixture.store;
        let listing = store
            .list_sources(None, &(T0..T0 + 1), 10, || Ok(()))
            .expect("a listing");
        assert_eq!(listing.inaccessible, [first]);
        assert!(matches!(listing.coverage, ArchiveCoverage::Unread { .. }));
        assert!(listing.sources.is_empty());
    }
}

mod damage {
    use super::*;
    use crate::segment::{
        ArchiveAccess, DamagedSegment, NeighborBounds, Ordinal, Scanned, SegmentFault,
    };

    /// A fixture whose segments close at three records, one flush and so one page each.
    fn fixture() -> Fixture {
        Fixture::new(StoreConfig {
            segment_records: 3,
            ..config()
        })
    }

    /// Append `lines` one flush each, and return their segment and the length its file had after
    /// the first of them.
    fn segment(fixture: &Fixture, lines: &[&str]) -> (SegmentSequence, u64) {
        let mut first = None;
        for line in lines {
            let sequence = seq(&fixture.append(&[line]).expect("appended"));
            first.get_or_insert_with(|| (sequence, file_len(fixture.dir.path(), sequence)));
        }
        fixture.store.tick();
        first.expect("a line")
    }

    fn truncate(dir: &Path, sequence: SegmentSequence, length: u64) {
        fs::OpenOptions::new()
            .write(true)
            .open(dir.join(sequence.file_name()))
            .expect("opened")
            .set_len(length)
            .expect("truncated");
    }

    /// Flip one byte of the first frame.
    fn flip(dir: &Path, sequence: SegmentSequence) {
        let path = dir.join(sequence.file_name());
        let mut bytes = fs::read(&path).expect("read");
        bytes[20] ^= 0xff;
        fs::write(&path, bytes).expect("written");
    }

    /// Every record a scan returns, and what it reports.
    fn scan(store: &SegmentStore, archive: &ArchiveAccess) -> (Vec<String>, Scanned) {
        let mut records = Vec::new();
        let scanned = store
            .scan_located(
                None,
                (&(0..u64::MAX), None),
                archive,
                |_| true,
                || Ok(()),
                |_, record, _| {
                    records.push(String::from_utf8_lossy(&record.bytes).trim_end().to_owned());
                    std::ops::ControlFlow::Continue(())
                },
            )
            .expect("the scan goes on past damage");
        (records, scanned)
    }

    fn short(damaged: &[DamagedSegment]) -> Vec<SegmentSequence> {
        damaged
            .iter()
            .filter(|segment| matches!(segment.fault, SegmentFault::Short(_)))
            .map(|segment| segment.sequence)
            .collect()
    }

    fn failed(damaged: &[DamagedSegment]) -> Vec<SegmentSequence> {
        damaged
            .iter()
            .filter(|segment| matches!(segment.fault, SegmentFault::Failed(_)))
            .map(|segment| segment.sequence)
            .collect()
    }

    /// INVARIANT: a published segment that lost records is named short, the newest one too, and one
    /// that does not parse is named failed. The records of every other segment are returned.
    #[test]
    fn a_published_segment_that_is_short_or_unreadable_is_named_and_the_others_are_read() {
        let fixture = fixture();
        let (unreadable, _) = segment(&fixture, &["a0", "a1", "a2"]);
        fixture.clock.set(T0 + 10);
        let (healthy, _) = segment(&fixture, &["b0", "b1", "b2"]);
        fixture.clock.set(T0 + 20);
        let (newest, first_page) = segment(&fixture, &["c0", "c1", "c2"]);
        let (records, scanned) = scan(&fixture.store, &ArchiveAccess::NotConfigured);
        assert_eq!(records.len(), 9);
        assert!(scanned.damaged.is_empty(), "a healthy store: {scanned:?}");

        flip(fixture.dir.path(), unreadable);
        // The cut falls inside the second page, so the file ends in a torn frame.
        truncate(fixture.dir.path(), newest, first_page + 5);
        let (records, scanned) = scan(&fixture.store, &ArchiveAccess::NotConfigured);
        assert_eq!(records, ["b0", "b1", "b2", "c0"]);
        assert_eq!(failed(&scanned.damaged), [unreadable]);
        assert_eq!(short(&scanned.damaged), [newest]);
        // A read that cannot name the damage fails.
        let refused = fixture.store.scan_literal(b"b1").expect_err("refused");
        assert_eq!(refused.code, "STORAGE_FAILURE");

        let listing = fixture
            .store
            .list_sources(None, &(0..u64::MAX), 8, || Ok(()))
            .expect("listed");
        // The short segment was read, so it is no segment that the listing could not read.
        assert_eq!(listing.inaccessible, [unreadable]);
        assert_eq!(listing.damaged, [newest]);
        assert_eq!(listing.sources["unit"].records, 4);

        // A context anchored in the healthy segment keeps what both neighbors still hold.
        let found = fixture
            .store
            .neighbors(
                (healthy, Ordinal::new(0)),
                (2, 5),
                &NeighborBounds {
                    received: 0..u64::MAX,
                    max_segments: 8,
                },
                &ArchiveAccess::NotConfigured,
                &|_| true,
                &crate::QueryCancellation::default(),
            )
            .expect("neighbors");
        assert!(found.earlier.records.is_empty());
        assert_eq!(failed(&found.earlier.damaged), [unreadable]);
        assert_eq!(found.later.records.len(), 3);
        assert_eq!(short(&found.later.damaged), [newest]);
    }

    /// INVARIANT: the retention account is refused for a segment that is damaged at its first read,
    /// also when it is asked again, and for one that is cut short after an account counted it.
    #[test]
    fn a_damaged_or_short_segment_refuses_the_retention_account() {
        for short in [false, true] {
            let fixture = fixture();
            let (sequence, first_page) = segment(&fixture, &["a0", "a1", "a2"]);
            if short {
                assert_eq!(accounted(&fixture.store).expect("a whole account"), 3);
                truncate(fixture.dir.path(), sequence, first_page);
            } else {
                flip(fixture.dir.path(), sequence);
            }
            for _ in 0..2 {
                let refused = accounted(&fixture.store).expect_err("a partial account");
                assert_eq!(refused.code, "STORAGE_FAILURE", "{short}");
            }
        }
    }

    /// INVARIANT: the torn tail of the open segment is left to crash recovery. It is not reported
    /// as damage, and the whole pages are returned.
    #[test]
    fn a_torn_tail_of_the_open_segment_is_not_damage() {
        let fixture = fixture();
        let (open, first_page) = segment(&fixture, &["a0", "a1"]);
        truncate(fixture.dir.path(), open, first_page + 5);
        let (records, scanned) = scan(&fixture.store, &ArchiveAccess::NotConfigured);
        assert_eq!(records, ["a0"]);
        assert!(scanned.damaged.is_empty(), "{scanned:?}");
    }

    /// INVARIANT: opening a store cuts the torn tail of its newest segment and keeps the count the
    /// store published for a segment it had closed, so the loss is still reported.
    #[test]
    fn a_reopened_store_still_names_its_newest_closed_segment_short() {
        let Fixture {
            dir, clock, store, ..
        } = {
            let fixture = fixture();
            let (newest, first_page) = segment(&fixture, &["a0", "a1", "a2"]);
            truncate(fixture.dir.path(), newest, first_page + 5);
            fixture
        };
        drop(store);
        for _ in 0..2 {
            let store = SegmentStore::open(dir.path(), config(), clock.clone()).expect("reopened");
            let (records, scanned) = scan(&store, &ArchiveAccess::NotConfigured);
            assert_eq!(records, ["a0"]);
            assert_eq!(short(&scanned.damaged).len(), 1, "{scanned:?}");
        }
    }

    /// INVARIANT: a damaged or missing archived copy of a retired segment is named, and the read
    /// goes on. An archive directory that is gone still fails a read that needs it.
    #[test]
    fn a_damaged_or_missing_archived_copy_is_named_and_a_missing_archive_still_fails() {
        let fixture = fixture();
        let (retired, first_page) = segment(&fixture, &["a0", "a1", "a2"]);
        fixture.clock.set(T0 + 10);
        segment(&fixture, &["b0", "b1", "b2"]);
        let archive = tempfile::tempdir().expect("a directory");
        let local = fixture.dir.path().join(retired.file_name());
        let copy = archive.path().join(retired.file_name());
        fs::copy(&local, &copy).expect("copied");
        fs::remove_file(&local).expect("retired");
        let access = ArchiveAccess::Directory(archive.path().to_owned());

        truncate(archive.path(), retired, first_page);
        let (records, scanned) = scan(&fixture.store, &access);
        assert_eq!(records, ["a0", "b0", "b1", "b2"]);
        assert_eq!(short(&scanned.damaged), [retired]);

        flip(archive.path(), retired);
        let (records, scanned) = scan(&fixture.store, &access);
        assert_eq!(records, ["b0", "b1", "b2"]);
        assert_eq!(failed(&scanned.damaged), [retired]);

        let error = fixture
            .store
            .scan_located(
                None,
                (&(0..u64::MAX), None),
                &ArchiveAccess::Directory(copy),
                |_| true,
                || Ok(()),
                |_, _, _| std::ops::ControlFlow::Continue(()),
            )
            .expect_err("the archive directory cannot be listed");
        assert_eq!(error.code, "STORAGE_FAILURE");
    }
}

/// A producer batch that is sent again.
mod repeated_batch {
    use super::super::repeats::{BatchKey, LastBatches};
    use super::*;
    use crate::segment::{ReceiptAttempt, receipts::Identity};

    /// The batch of `lines` that one producer instance sends as the sequences `first..=last`.
    fn sent(lines: &[&str], (first, last): (u64, u64)) -> StoreBatch {
        let batch = batch(lines);
        let digest = *thin_rust_blake3::hash(&batch.bytes).as_bytes();
        batch.with_identity(Identity {
            request_id: format!("events:{first}"),
            attempt: Some(ReceiptAttempt {
                instance: [7; 16],
                first,
                last,
            }),
            digest,
        })
    }

    fn append(store: &SegmentStore, batch: StoreBatch) -> Result<AppendReceipt, Error> {
        store.appender().append(vec![batch])
    }

    fn append_all(core: &mut Core, batches: Vec<StoreBatch>) -> Vec<Result<AppendReceipt, Error>> {
        let (requests, answers): (Vec<_>, Vec<_>) = batches
            .into_iter()
            .map(|batch| {
                let (reply, answer) = mpsc::channel();
                (Request::new(vec![batch], reply), answer)
            })
            .unzip();
        core.flush(requests, T0);
        answers
            .into_iter()
            .map(|answer| answer.recv().expect("the flush answers each request"))
            .collect()
    }

    /// INVARIANT: the last batch of a producer that is sent again is answered with the receipt of
    /// its first acceptance and stored once, and other bytes under its range are a conflict that
    /// stores nothing. The next range, and the same range under another source, are stored.
    #[test]
    fn the_last_batch_is_stored_once_and_other_bytes_under_its_range_are_refused() {
        let fixture = Fixture::new(config());
        let first = append(&fixture.store, sent(&["a", "b"], (1, 2))).expect("accepted");
        fixture.clock.set(T0 + 5_000);
        let again = append(&fixture.store, sent(&["a", "b"], (1, 2))).expect("answered");
        assert_eq!(again, first);
        let conflict = append(&fixture.store, sent(&["a", "x"], (1, 2))).expect_err("refused");
        assert_eq!(conflict.code, "CONFLICT", "{conflict}");
        assert!(!conflict.is_retryable());
        assert_eq!(fixture.stored(seq(&first)), ["a", "b"]);

        let mut elsewhere = sent(&["c"], (1, 2));
        elsewhere.source = SegmentSource::new("another").expect("a valid source");
        append(&fixture.store, elsewhere).expect("another source is another stream");
        append(&fixture.store, sent(&["d"], (3, 3))).expect("the next range is accepted");
        assert_eq!(fixture.stored(seq(&first)), ["a", "b", "c", "d"]);
    }

    /// INVARIANT: a batch that is sent again while its first attempt is still queued shares the
    /// outcome of that attempt: its receipt, or its error, after which the batch is stored when it
    /// is sent once more.
    #[test]
    fn a_repeat_gathered_with_its_first_attempt_shares_its_outcome() {
        let dir = tempfile::tempdir().expect("a directory");
        let plan = Arc::new(Plan::default());
        let (mut core, _commands, _stats) = bare_core(dir.path(), &plan);
        let flush = || {
            vec![
                sent(&["a"], (1, 1)),
                sent(&["a"], (1, 1)),
                sent(&["x"], (1, 1)),
                batch(&["other"]),
            ]
        };

        plan.refuse.store(1, Ordering::SeqCst);
        for refused in append_all(&mut core, flush()) {
            let error = refused.expect_err("the segment is not created");
            assert!(error.is_retryable(), "{error}");
        }

        let answers = append_all(&mut core, flush());
        let first = answers[0].as_ref().expect("accepted");
        assert_eq!(answers[1].as_ref().expect("answered"), first);
        let conflict = answers[2].as_ref().expect_err("refused");
        assert_eq!(conflict.code, "CONFLICT", "{conflict}");
        let other = answers[3].as_ref().expect("accepted");
        assert_eq!(other.ranges[0].start, first.ranges[0].end);
        assert_eq!(stored(dir.path(), seq(first)), ["a", "other"]);
    }

    /// INVARIANT: a batch in the highest segment is known after a restart, and a sidecar entry
    /// whose records a crash cut from the segment is not, so that batch is stored again.
    #[test]
    fn a_restart_keeps_the_last_batch_only_while_its_records_are_stored() {
        let fixture = Fixture::new(config());
        let first = append(&fixture.store, sent(&["a", "b"], (1, 2))).expect("accepted");
        let Fixture { dir, store, .. } = fixture;
        store.shutdown().expect("the store shuts down");
        let store =
            SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("the store reopens");
        let again = append(&store, sent(&["a", "b"], (1, 2))).expect("answered");
        assert_eq!(again, first);
        assert_eq!(store.stats().records, 0, "nothing is stored again");
        store.shutdown().expect("the store shuts down");

        let (reply, _answer) = mpsc::channel();
        let key = BatchKey::of(&Request::new(vec![sent(&["a", "b"], (1, 2))], reply))
            .expect("a producer batch");
        let known = |records| {
            LastBatches::read_back(dir.path(), seq(&first), records)
                .find(&key)
                .is_some()
        };
        assert!(known(2));
        assert!(!known(1), "the segment lost a record of the batch");
    }

    /// INVARIANT: a batch in a segment whose sync failed is stored again when it is sent again,
    /// because a crash can lose the first copy.
    #[test]
    fn a_batch_of_unknown_durability_is_stored_again() {
        let fixture = Fixture::new(config());
        let first = append(&fixture.store, sent(&["a"], (1, 1))).expect("accepted");
        fixture
            .plan
            .faults(0)
            .sync_data
            .store(true, Ordering::SeqCst);
        fixture.store.sync_now();
        fixture.store.tick();
        let again = append(&fixture.store, sent(&["a"], (1, 1))).expect("accepted");
        assert!(seq(&again) > seq(&first));
        assert_eq!(fixture.stored(seq(&again)), ["a"]);
    }

    /// INVARIANT: after a restart, a batch of a segment whose sync failed is stored again when it is
    /// sent again, because the failed segment is the highest one and its batch is not read back.
    #[test]
    fn a_batch_of_a_failed_segment_is_stored_again_after_a_restart() {
        let fixture = Fixture::new(config());
        let first = append(&fixture.store, sent(&["a"], (1, 1))).expect("accepted");
        fixture
            .plan
            .faults(0)
            .sync_data
            .store(true, Ordering::SeqCst);
        fixture.store.sync_now();
        fixture.store.tick();
        let Fixture { dir, store, .. } = fixture;
        store.shutdown().expect("the store shuts down");
        let store =
            SegmentStore::open(dir.path(), config(), TestClock::at(T0)).expect("the store reopens");
        let again = append(&store, sent(&["a"], (1, 1))).expect("accepted");
        assert!(
            seq(&again) > seq(&first),
            "the failed segment is not read back"
        );
        assert_eq!(stored(dir.path(), seq(&again)), ["a"]);
        store.shutdown().expect("the store shuts down");
    }
}
