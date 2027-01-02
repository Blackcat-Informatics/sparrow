// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment store: a directory of live segments written by one writer thread.
//!
//! [`SegmentStore`] owns a directory, appends the requests of every
//! [`StoreAppender`] through a bounded queue to one open segment, and rolls the
//! segment on records, bytes, pages or age. A sync thread syncs the open segment on a
//! timer. The writer thread closes each rolled segment itself. The contract is in
//! `docs/segment-store.md`.

mod archived;
mod catalog;
mod directory;
mod flush;
mod identity;
mod lookup;
mod neighbors;
mod opened;
mod queue;
mod repeats;
mod rollset;
mod seal;
#[cfg(test)]
pub(super) mod search;
mod stats;
mod syncer;
mod tail;

#[cfg(test)]
mod tests;

use super::{
    archive::{self, ArchivePass, Held},
    receipts,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    fs::File,
    ops::{ControlFlow, Range},
    path::Path,
    sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError, mpsc},
    thread::{self, JoinHandle},
    time::Duration,
};

pub use self::archived::{ArchiveAccess, ArchiveCoverage};
pub use self::lookup::{ArchiveScope, Lookup, ReceiptKey, ReceiptMatch};
pub use self::neighbors::{Neighbor, NeighborBounds, NeighborFrontier, NeighborSide, Neighborhood};
pub use self::rollset::CataloguePass;
pub use self::stats::{ReceiptFailure, ReceiptFailureCause, RollCounts, StoreStats};
pub use self::tail::{Delivery, SUBSCRIBER_HELD_BYTES, Subscription, TailFlush, TailRecord};
use self::{
    catalog::Catalog,
    flush::{CloseResult, Core, Create, Wiring},
    opened::{Content, Opened},
    queue::{Queue, Request},
    rollset::Window,
    stats::SharedStats,
    syncer::SyncCommand,
    tail::Tail,
};
use super::{
    Ordinal, SegmentBatch, SegmentCloseFailure, SegmentClosed, SegmentError, SegmentSequence,
    SegmentSource, SegmentWriter, error::chain, layout::check_batch, reader::Envelope, scan,
};
use crate::{Error, SpaceFloor, format::Format};

/// The source of the instants a store reads: receipt times, segment sequences and
/// segment age.
///
/// The store reads no other clock for those: it never reads system time itself.
/// The caller supplies the implementation, so a test can set the time.
pub trait Clock: Send + Sync + 'static {
    /// The time now in Unix milliseconds.
    fn now_ms(&self) -> u64;
}

/// The wall clock of the running process. A reading before the Unix epoch is zero; the
/// store still takes the greater of its clock and its highest sequence, so sequences
/// keep rising.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            })
    }
}

/// The bounds of a store.
///
/// The defaults are provisional. Every bound must be positive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreConfig {
    /// A segment closes once it holds this many records.
    pub segment_records: u64,
    /// A segment closes once its file is this many bytes, header included.
    pub segment_bytes: u64,
    /// A segment closes once it holds this many pages. The check of a segment at open holds the
    /// rows of every page, so this bounds its memory. The last flush can pass the bound by the
    /// pages it writes, at most one for each of its records.
    pub segment_pages: u64,
    /// A segment closes once this long has passed since the receipt time of its
    /// first flush, measured on the store's [`Clock`].
    pub segment_age: Duration,
    /// The time between syncs of the open segment.
    pub sync_interval: Duration,
    /// The most requests the queue holds.
    pub queue_requests: usize,
    /// The most bytes of records the queue holds. A request larger than this joins
    /// an empty queue.
    pub queue_bytes: usize,
    /// How long a request waits for room in the queue, and for the requests that
    /// arrived before it, before the store refuses it as overloaded.
    pub admit_wait: Duration,
    /// The most records one flush takes from the queue, unless one request holds
    /// more.
    pub flush_records: usize,
    /// The most bytes of records one flush takes from the queue, unless one request
    /// holds more.
    pub flush_bytes: usize,
    /// How long a closed segment is kept after its least receipt time, once it is
    /// archived and unpinned. Retention deletes it whole after that.
    pub retention: Duration,
    /// The most bytes the closed and open segments may hold together, header included. A
    /// flush that would pass it is refused as retryable pressure until retention returns bytes.
    pub byte_budget: u64,
    /// Free space the filesystem holding the store keeps. A flush is refused while free space
    /// is below it.
    pub min_free: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            segment_records: 4 << 20,
            segment_bytes: 256 << 20,
            segment_pages: 64 << 10,
            segment_age: Duration::from_secs(3600),
            sync_interval: Duration::from_secs(2),
            queue_requests: 256,
            queue_bytes: 64 << 20,
            admit_wait: Duration::from_secs(5),
            flush_records: 64 << 10,
            flush_bytes: 16 << 20,
            retention: Duration::from_secs(30 * 24 * 60 * 60),
            byte_budget: u64::MAX,
            min_free: 0,
        }
    }
}

impl StoreConfig {
    fn validate(&self) -> Result<(), Error> {
        let positive = [
            ("segment_records", self.segment_records == 0),
            ("segment_bytes", self.segment_bytes == 0),
            ("segment_pages", self.segment_pages == 0),
            ("segment_age", self.segment_age.is_zero()),
            ("sync_interval", self.sync_interval.is_zero()),
            ("queue_requests", self.queue_requests == 0),
            ("queue_bytes", self.queue_bytes == 0),
            ("admit_wait", self.admit_wait.is_zero()),
            ("flush_records", self.flush_records == 0),
            ("flush_bytes", self.flush_bytes == 0),
            ("retention", self.retention.is_zero()),
            ("byte_budget", self.byte_budget == 0),
        ];
        match positive.into_iter().find(|(_, zero)| *zero) {
            Some((name, _)) => Err(Error::new(
                "INVALID_ARGUMENT",
                format!("the store bound {name} must be positive"),
            )),
            None => Ok(()),
        }
    }
}

/// The archive copy of a closed segment, as the archive verified it.
///
/// The store records the copy; the archive verifies it before the caller marks it.
/// Retention deletes the segment only when the file's length still equals `bytes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveCopy {
    /// The length of the verified copy in bytes.
    pub bytes: u64,
    /// The content digest the archive verified: one token with no whitespace.
    pub digest: String,
}

/// Complete records of one source and one format, owned, for one request.
///
/// `bytes` holds the records back to back and `ends` the end offset of each record
/// in `bytes`, as [`SegmentBatch`] does.
#[derive(Clone, Debug)]
pub struct StoreBatch {
    source: SegmentSource,
    format: Format,
    bytes: Vec<u8>,
    ends: Vec<usize>,
    source_times_ns: Vec<i64>,
    identity: Option<receipts::Identity>,
}

impl StoreBatch {
    /// A batch of records. The store checks the record ends when the request is
    /// appended.
    #[must_use]
    pub const fn new(
        source: SegmentSource,
        format: Format,
        bytes: Vec<u8>,
        ends: Vec<usize>,
    ) -> Self {
        Self {
            source,
            format,
            bytes,
            ends,
            source_times_ns: Vec::new(),
            identity: None,
        }
    }

    /// The identity this batch was accepted under, recorded in the segment's receipt sidecar.
    /// A batch without this call has no identity, and its sidecar entry is not written.
    #[must_use]
    pub(crate) fn with_identity(mut self, identity: receipts::Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    fn identity(&self) -> Option<&receipts::Identity> {
        self.identity.as_ref()
    }

    /// The source time of each record: UTC nanoseconds since the Unix epoch, or
    /// [`NO_SOURCE_TIME_NS`](super::NO_SOURCE_TIME_NS) for a record whose time is unknown.
    /// The store checks the count and the values when the request is appended. A batch
    /// without this call has no source times.
    #[must_use]
    pub fn with_source_times(mut self, source_times_ns: Vec<i64>) -> Self {
        self.source_times_ns = source_times_ns;
        self
    }

    /// The batch as the segment writer takes it, received at `received_at_ms`.
    fn view(&self, received_at_ms: u64) -> SegmentBatch<'_> {
        SegmentBatch::new(
            &self.source,
            self.format,
            received_at_ms,
            &self.bytes,
            &self.ends,
        )
        .with_source_times(&self.source_times_ns)
    }

    fn records(&self) -> usize {
        self.ends.len()
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }
}

/// Where a request's records were stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendReceipt {
    /// The sequence of the segment that holds the records. `None` when the request
    /// holds no record: such a request writes nothing and creates no segment.
    pub sequence: Option<SegmentSequence>,
    /// The receipt time of the records in Unix milliseconds, the store's clock
    /// reading when the flush was taken.
    pub received_at_ms: u64,
    /// The ordinals each batch of the request received, in the request's order.
    pub ranges: Vec<Range<Ordinal>>,
}

/// One stored record with the segment and ordinal that hold it and its receipt time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceivedRecord {
    /// The segment that holds the record.
    pub sequence: SegmentSequence,
    /// The record's ordinal within its segment.
    pub ordinal: Ordinal,
    /// The receipt time of the record's page in Unix milliseconds.
    pub received_at_ms: u64,
    /// The record's bytes, exactly as accepted.
    pub bytes: Vec<u8>,
}

/// A cloneable handle that appends requests to a store.
#[derive(Clone, Debug)]
pub struct StoreAppender {
    queue: Arc<Queue>,
    stats: Arc<SharedStats>,
}

impl StoreAppender {
    /// Append `batches` as one request and wait until the flush that holds them is
    /// written and handed to the kernel. Durability follows the next sync.
    ///
    /// The call waits while the queue is full, for at most the configured
    /// `admit_wait`, and requests are admitted in the order they arrive.
    ///
    /// # Errors
    /// Fails only this request, without writing any of its records, with
    /// `INVALID_ARGUMENT` or `RESOURCE_LIMIT` when a batch's record ends are
    /// inconsistent or a record is over the record bound, with a retryable
    /// `RESOURCE_LIMIT` when the queue stays full for the whole `admit_wait`
    /// (counted as `refused_overloaded`), and with `SHUTTING_DOWN` after shutdown. A flush that fails answers each of its requests with
    /// `STORAGE_PRESSURE`, which is retryable, when a write, an encoding or a
    /// segment create fails, and with `STORAGE_FAILURE` when the clock reads past
    /// the format's last receipt time or the sequence space is exhausted.
    pub fn append(&self, batches: Vec<StoreBatch>) -> Result<AppendReceipt, Error> {
        for (index, batch) in batches.iter().enumerate() {
            // The receipt time is stamped when the flush is taken, so the check runs
            // with none.
            if let Err(error) = check_batch(index, &batch.view(0)) {
                if matches!(error, SegmentError::RecordTooLong { .. }) {
                    self.stats.update(|stats| stats.refused_over_limit += 1);
                }
                return Err(error.into());
            }
        }
        let (reply, answer) = mpsc::channel();
        if let Err(error) = self.queue.admit(Request::new(batches, reply)) {
            if error.code == "RESOURCE_LIMIT" {
                self.stats.update(|stats| stats.refused_overloaded += 1);
            }
            return Err(error);
        }
        answer.recv().unwrap_or_else(|_| {
            Err(Error::new(
                "STORAGE_FAILURE",
                "the segment store's writer thread stopped before it returned a result",
            ))
        })
    }
}

/// The threads and the lock of an open store.
#[derive(Debug)]
struct Running {
    writer: JoinHandle<Option<CloseResult>>,
    syncer: JoinHandle<()>,
    sync: mpsc::Sender<SyncCommand>,
    lock: File,
}

/// What a store reports when it shuts down.
#[derive(Debug)]
pub struct StoreShutdown {
    /// The final counters, the unknown-durability count included whether or not
    /// the close succeeded.
    pub stats: StoreStats,
    /// The close of the segment that was open: its counts, `None` when no segment
    /// was open, or the failure with what the file holds.
    pub closed: Result<Option<SegmentClosed>, Box<SegmentCloseFailure>>,
}

/// How often a count that waits for another one looks again.
const COUNT_WAIT: Duration = Duration::from_millis(100);

/// What the segments hold of one source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SourceCounts {
    /// The records.
    pub(crate) records: u64,
    /// The bytes of those records, without the segment's framing.
    pub(crate) bytes: u64,
}

/// The most sources of a closed segment whose summary is kept.
const KEPT_SOURCES: usize = 10_000;

/// The sums over the records of one or more segments.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RecordTotals {
    pub(crate) segments: u64,
    pub(crate) records: u64,
    /// The bytes of the records, without the segments' framing.
    pub(crate) payload_bytes: u64,
    /// The payload chunks of the records, each record's last chunk counted whole.
    pub(crate) payload_chunks: u64,
    /// The least and the greatest receipt time, `None` when there is no record.
    pub(crate) received: Option<(u64, u64)>,
}

impl RecordTotals {
    fn add(&mut self, other: &Self) {
        self.segments += other.segments;
        self.records += other.records;
        self.payload_bytes += other.payload_bytes;
        self.payload_chunks += other.payload_chunks;
        if let Some((least, greatest)) = other.received {
            self.receive(least, greatest);
        }
    }

    fn receive(&mut self, from: u64, to: u64) {
        let (least, greatest) = self.received.unwrap_or((from, to));
        self.received = Some((least.min(from), greatest.max(to)));
    }
}

/// What one whole read of a segment gives a source count and an account. That of a closed segment is
/// kept: the segment does not change, so a later read takes this and does not open the file again.
#[derive(Debug)]
struct SegmentSummary {
    /// The file length that was read.
    length: u64,
    sources: BTreeMap<String, SourceCounts>,
    totals: RecordTotals,
}

/// The records of one source in a receipt interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SourceSpan {
    pub(crate) records: u64,
    /// The receipt times of the first and the last of them, in Unix milliseconds.
    pub(crate) first_ms: u64,
    pub(crate) last_ms: u64,
}

impl SourceSpan {
    fn add(&mut self, records: u64, first_ms: u64, last_ms: u64) {
        self.records += records;
        self.first_ms = self.first_ms.min(first_ms);
        self.last_ms = self.last_ms.max(last_ms);
    }
}

/// The place of a record in the order of the store.
pub(crate) type Position = (SegmentSequence, Ordinal);

/// A segment that a read opened and could not read in full. The records it could read are part of
/// the answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DamagedSegment {
    /// The segment.
    pub sequence: SegmentSequence,
    /// The least and greatest receipt time the store published for it, in Unix milliseconds, or
    /// `None` when it published none.
    pub received: Option<(u64, u64)>,
    /// What is wrong with it.
    pub fault: SegmentFault,
}

/// Why a segment is [damaged](DamagedSegment).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentFault {
    /// The file, or a page the read selected, could not be read or parsed.
    Failed(String),
    /// The file parses and holds less than the store published.
    Short(String),
}

/// What the store published for a segment that no writer appends to.
#[derive(Clone, Copy, Debug)]
struct Published {
    records: u64,
    received: Option<(u64, u64)>,
}

/// A segment a read opens.
#[derive(Clone, Copy, Debug)]
struct Listed {
    sequence: SegmentSequence,
    /// The length a local segment had when it was selected. An archived one, or one retention
    /// deleted after the listing, has none.
    length: Option<u64>,
    /// Taken before `length`, so a segment with a published count is read whole.
    published: Option<Published>,
}

impl Listed {
    fn damaged(&self, fault: SegmentFault) -> DamagedSegment {
        DamagedSegment {
            sequence: self.sequence,
            received: self.published.and_then(|published| published.received),
            fault,
        }
    }
}

/// What the read of one [`Listed`] segment gave.
enum SegmentAnswer<R> {
    /// The visit's answer, and why the file holds less than the store published, when it does.
    Held(R, Option<String>),
    /// The segment is not local and no archive is configured.
    Gone,
    /// The file could not be read or parsed, for this reason.
    Failed(String),
}

/// What a scan covered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scanned {
    /// The segments that were opened and not read in full, in sequence order.
    pub damaged: Vec<DamagedSegment>,
    /// How far the scan covered the segments that retention deleted.
    pub coverage: ArchiveCoverage,
    /// The highest segment selected that had no local file.
    pub archived: Option<SegmentSequence>,
}

/// The segments a read opens, and how far they cover the archive.
#[derive(Debug)]
struct Selection {
    /// In sequence order.
    segments: Vec<Listed>,
    coverage: ArchiveCoverage,
}

/// The sources with records in a receipt interval, and what the listing could not read.
#[derive(Debug)]
pub(crate) struct SourceListing {
    pub(crate) sources: BTreeMap<String, SourceSpan>,
    /// The segments that hold or can hold records of the interval and could not be read, in order.
    pub(crate) inaccessible: Vec<SegmentSequence>,
    /// The segments that were read and hold less than the store published, in order. The spans count
    /// what they hold.
    pub(crate) damaged: Vec<SegmentSequence>,
    pub(crate) coverage: ArchiveCoverage,
}

/// A directory of live segments, written by one thread.
pub struct SegmentStore {
    dir: std::path::PathBuf,
    appender: StoreAppender,
    stats: Arc<SharedStats>,
    running: Option<Running>,
    catalog: Arc<Mutex<Catalog>>,
    ranges: catalog::Ranges,
    counts: catalog::Counts,
    /// The newest segment at open and the end of the records that its file then held. `counts` keeps
    /// the published count when that is more.
    recovered: Option<Position>,
    held: Arc<catalog::Held>,
    /// Held by the one [`SegmentStore::count_sources`] that reads the segments.
    counting: Mutex<()>,
    /// The summaries of the closed segments that were read whole and undamaged.
    counted: Mutex<BTreeMap<SegmentSequence, Arc<SegmentSummary>>>,
    /// The rows of the segments read last.
    opened: Opened,
    /// The archive that holds the segments retention deleted.
    archived: archived::Archived,
    /// The receipt and source time ranges of the closed segments.
    rollset: rollset::RollSet,
    clock: Arc<dyn Clock>,
    retention_ms: u64,
    byte_budget: u64,
    /// The most bytes of closed segments retention leaves, see [`retention_target`].
    keep_bytes: u64,
    /// Free space of the filesystem that holds the store, as the writer checks it.
    floor: SpaceFloor,
    tail: Arc<Tail>,
}

/// What the store holds on its own disk, and the limits it is held to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeldBytes {
    /// The file lengths of all closed segments.
    pub closed: u64,
    /// The part of `closed` that has no archive copy, which retention cannot delete.
    pub unarchived: u64,
    /// The file length of the open segment after its last flush.
    pub open: u64,
    /// The number of closed segments.
    pub closed_segments: u64,
    /// The number of closed segments without an archive copy.
    pub unarchived_segments: u64,
    /// The receipt time of the oldest record held, the open segment included.
    pub oldest_received_ms: Option<u64>,
    /// The receipt time of the oldest record in a closed segment without an archive copy: how far
    /// the archive is behind.
    pub oldest_unarchived_ms: Option<u64>,
    /// The most bytes a retention pass leaves while archived segments can go. More than this
    /// for longer than a pass takes means that retention does not make room.
    pub keep: u64,
    /// The most bytes the closed and open segments may hold together. A flush past it is refused.
    pub budget: u64,
}

/// The closed bytes retention reduces an archived store to, below `byte_budget` by the bytes of
/// two full segments: one that is open and one that closes before the next pass. A flush is
/// refused at the budget, so retention has to act before the store reaches it. A small budget
/// gives up at most a quarter.
fn retention_target(byte_budget: u64, segment_bytes: u64) -> u64 {
    byte_budget - segment_bytes.saturating_mul(2).min(byte_budget / 4)
}

impl fmt::Debug for SegmentStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentStore")
            .field("appender", &self.appender)
            .field("stats", &self.stats)
            .field("running", &self.running)
            .field("retention_ms", &self.retention_ms)
            .finish_non_exhaustive()
    }
}

impl SegmentStore {
    /// Adopt the database store's identity and role for this directory: written once when
    /// the directory has none, accepted when it names the same store and role.
    ///
    /// # Errors
    /// `STORE_MISMATCH` when the directory belongs to another store or role; `STORAGE_FAILURE`
    /// when the identity file cannot be read or written.
    pub fn adopt_identity(&self, store_id: &str, role: &str) -> Result<(), Error> {
        identity::adopt(
            &self.dir,
            &identity::Identity {
                store_id: store_id.to_owned(),
                role: role.to_owned(),
            },
        )
    }

    /// Open the store in `dir`.
    ///
    /// The directory must exist and hold only segment files `<sequence>.gts`, the lock
    /// file `lock` and the state file `state`. The store takes an exclusive lock on the
    /// lock file, loads the catalogue from the state file and reads every segment the
    /// state file does not describe. The highest segment and each segment read at open
    /// are truncated to their last whole page and the commit that follows it, and the
    /// recovery logs the units dropped as a lower bound on the records lost. No segment
    /// file is created: the first flush does.
    ///
    /// # Errors
    /// Fails when a bound is zero, when the directory holds another entry (the
    /// error names it), when another store holds the lock (the error names the
    /// directory), when the state file is malformed (the error names it and its
    /// line), when a segment cannot be read or synced (the error names the file, which
    /// stays in place and blocks the store until it is moved away), when a segment
    /// cannot be truncated to its last whole page, when a frame before the cut fails its
    /// checks (the error names the file, which is unchanged), and when a thread cannot
    /// be started.
    pub fn open(dir: &Path, config: StoreConfig, clock: Arc<dyn Clock>) -> Result<Self, Error> {
        Self::open_with(dir, config, clock, Box::new(SegmentWriter::create))
    }

    /// [`SegmentStore::open`] with the function that creates each segment.
    fn open_with(
        dir: &Path,
        config: StoreConfig,
        clock: Arc<dyn Clock>,
        create: Create,
    ) -> Result<Self, Error> {
        config.validate()?;
        let retention_ms = u64::try_from(config.retention.as_millis()).map_err(|_| {
            Error::new(
                "INVALID_ARGUMENT",
                "the store bound retention is longer than the catalogue can hold",
            )
        })?;
        // Refuse a directory that is not a store's before the lock file is made in it.
        directory::segment_sequences(dir)?;
        let lock = directory::lock(dir)?;
        let present = directory::segment_sequences(dir)?;
        let highest = present.last().copied();
        let recovered = match highest {
            Some(sequence) => Some((sequence, directory::check_segment(dir, sequence)?)),
            None => None,
        };
        let mut catalog = Catalog::load(dir, &present)?;
        // A highest segment whose sync failed keeps no repeat check: its batches are stored again.
        let known = recovered
            .filter(|(sequence, _)| catalog.is_durable(*sequence))
            .map(|(sequence, (_, records))| (sequence, records));
        if let Some((sequence, (length, records))) = recovered {
            catalog.set_held(sequence, length, records)?;
        }
        let ranges = catalog.ranges();
        let counts = catalog.counts();
        let held = catalog.held();
        let catalog = Arc::new(Mutex::new(catalog));
        let stats = Arc::new(SharedStats::default());
        let tail = Arc::new(Tail::default());
        let queue = Arc::new(Queue::new(&config));
        let (sync, commands) = mpsc::channel();
        let syncer = {
            let (queue, stats) = (Arc::clone(&queue), Arc::clone(&stats));
            spawn("sparrow-segment-sync", move || {
                syncer::run(&commands, config.sync_interval, queue, stats);
            })?
        };
        let wiring = Wiring {
            queue: Arc::clone(&queue),
            sync: sync.clone(),
            stats: Arc::clone(&stats),
            catalog: Arc::clone(&catalog),
            counts: Arc::clone(&counts),
            held: Arc::clone(&held),
            tail: Arc::clone(&tail),
        };
        // The writer thread builds the core, and so every segment writer, where it
        // runs: a writer holds an encoder that cannot move between threads.
        let writer_dir = dir.to_path_buf();
        let writer_clock = Arc::clone(&clock);
        let floor = SpaceFloor::new(dir, config.min_free);
        let writer_floor = floor.clone();
        let writer = match spawn("sparrow-segment-writer", move || {
            Core::new(
                writer_dir,
                &config,
                highest,
                known,
                writer_clock,
                create,
                wiring,
                writer_floor,
            )
            .run()
        }) {
            Ok(writer) => writer,
            Err(error) => {
                // The sync thread has no segment yet; stop it.
                drop(sync.send(SyncCommand::Stop));
                drop(syncer.join());
                return Err(error);
            }
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            appender: StoreAppender {
                queue,
                stats: Arc::clone(&stats),
            },
            stats,
            running: Some(Running {
                writer,
                syncer,
                sync,
                lock,
            }),
            catalog,
            ranges,
            counts,
            recovered: recovered.map(|(sequence, (_, records))| (sequence, Ordinal::new(records))),
            held,
            counting: Mutex::new(()),
            counted: Mutex::default(),
            opened: Opened::default(),
            archived: archived::Archived::default(),
            rollset: rollset::RollSet::default(),
            clock,
            retention_ms,
            byte_budget: config.byte_budget,
            keep_bytes: retention_target(config.byte_budget, config.segment_bytes),
            floor,
            tail,
        })
    }

    /// Pin the closed segment `sequence`. A pinned segment is never deleted.
    ///
    /// # Errors
    /// Fails when no closed segment has `sequence`, and when the state cannot be saved.
    pub fn pin(&self, sequence: SegmentSequence) -> Result<(), Error> {
        self.lock_catalog().set_pinned(sequence, true)
    }

    /// Clear the pin of the closed segment `sequence`.
    ///
    /// # Errors
    /// Fails when no closed segment has `sequence`, and when the state cannot be saved.
    pub fn unpin(&self, sequence: SegmentSequence) -> Result<(), Error> {
        self.lock_catalog().set_pinned(sequence, false)
    }

    /// Record the archive copy of the closed segment `sequence`, as the archive
    /// verified it. Retention deletes the segment only after this.
    ///
    /// # Errors
    /// Fails when no closed segment has `sequence`, when the segment's durability is
    /// unknown (its close failed a sync), when the digest is not one token without
    /// whitespace, and when the state cannot be saved.
    pub fn record_archive_copy(
        &self,
        sequence: SegmentSequence,
        copy: ArchiveCopy,
    ) -> Result<(), Error> {
        self.lock_catalog().record_archive_copy(sequence, copy)
    }

    /// The closed segments whose durability is known and whose archive copy is missing or
    /// no longer matches the file's length, as `(sequence, path)` in sequence order.
    #[must_use]
    pub fn archive_candidates(&self) -> Vec<(SegmentSequence, std::path::PathBuf)> {
        self.lock_catalog().archive_candidates()
    }

    /// Delete each closed segment that is unpinned, archived at its current length and
    /// expired by the store's clock, whole. When the closed segments would leave less room in
    /// the byte budget than two full segments need, the oldest unpinned archived segments go
    /// before they expire, so archived segments do not stop intake while this runs. The sequences
    /// deleted are added to `pass.retired`.
    ///
    /// Each segment's copy is looked for in `root`, the archive directory of the store, by its
    /// name, its length and its digest before the local file is deleted. A segment whose copy is
    /// gone or differs from the verified copy stays, and loses its archive mark, so a pass copies it
    /// again; that pass refuses to overwrite a different file under the name. A segment
    /// whose copy cannot be read stays with its mark and is added to `pass.failures`. A segment
    /// named there is left out, and another makes the room in its place.
    ///
    /// A segment is expired when its least receipt time plus the configured retention is
    /// not after the clock's reading. The open segment is never a candidate.
    ///
    /// # Errors
    /// Fails when `root` cannot be listed, and then deletes nothing; and when a file cannot be
    /// deleted or the directory or state cannot be synced. The deletions made before that
    /// failure stay made.
    pub(super) fn retain(&self, root: &Path, pass: &mut ArchivePass) -> Result<(), Error> {
        let now = self.clock.now_ms();
        // Copies read whole in this call. A later turn does not read them again.
        let mut verified = BTreeMap::new();
        loop {
            let skip: BTreeSet<_> = pass
                .failures
                .iter()
                .map(|(sequence, _)| *sequence)
                .collect();
            let candidates =
                self.lock_catalog()
                    .retirable(now, self.retention_ms, self.keep_bytes, &skip);
            // The archive can be slow to answer, and a roll takes the catalogue's lock, so the
            // lock is not held here.
            let mut seen = Vec::with_capacity(candidates.len());
            let mut gone = Vec::new();
            let failed_before = pass.failures.len();
            for (sequence, copy) in candidates {
                if verified.get(&sequence) == Some(&copy) {
                    seen.push(sequence);
                    continue;
                }
                match archive::holds(root, sequence, &copy)? {
                    Held::Verified => {
                        verified.insert(sequence, copy);
                        seen.push(sequence);
                    }
                    Held::Other => gone.push(sequence),
                    Held::Unreadable(cause) => pass.failures.push((sequence, cause)),
                }
            }
            // A turn that names a new failure or loses a mark leaves the next turn fewer candidates, since
            // retirable skips every failed segment, so the loop ends.
            if gone.is_empty() && pass.failures.len() == failed_before {
                pass.retired.extend(self.lock_catalog().retire(&seen)?);
                return Ok(());
            }
            if let Some(first) = gone.first() {
                tracing::warn!(
                    segments = gone.len(),
                    %first,
                    "archive copies are gone or differ from the verified copy; their segments stay local, and the pass copies a missing one again and reports a different one as a conflict"
                );
                self.lock_catalog().forget_archive_copies(&gone)?;
            }
        }
    }

    /// The sum of the file lengths of the closed segments. With the open segment they are held
    /// to [`StoreConfig::byte_budget`].
    #[must_use]
    pub fn catalog_bytes(&self) -> u64 {
        self.lock_catalog().bytes()
    }

    /// What the store holds against its limits. It reads no file and never waits on the
    /// catalogue, which a writer can hold across a sync.
    #[must_use]
    pub fn held_bytes(&self) -> HeldBytes {
        let held = *self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let open_since = held.open.and_then(|open| open.first_received_ms);
        HeldBytes {
            closed: held.closed.bytes,
            unarchived: held.unarchived.bytes,
            open: held.open.map_or(0, |open| open.bytes),
            closed_segments: held.closed.segments,
            unarchived_segments: held.unarchived.segments,
            oldest_received_ms: [held.closed.oldest_received_ms, open_since]
                .into_iter()
                .flatten()
                .min(),
            oldest_unarchived_ms: held.unarchived.oldest_received_ms,
            keep: self.keep_bytes,
            budget: self.byte_budget,
        }
    }

    /// The free-space floor of the filesystem that holds the store.
    #[must_use]
    pub fn space_floor(&self) -> &SpaceFloor {
        &self.floor
    }

    fn lock_catalog(&self) -> MutexGuard<'_, Catalog> {
        // The catalogue is plain entries and a dirty flag: a panic while the lock is
        // held cannot leave them inconsistent.
        self.catalog.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Follow the flushes the store appends from now on, with room for `capacity`
    /// records. A subscription that falls behind drops its oldest flushes and is told
    /// how many records it lost. After shutdown the subscription ends at once.
    ///
    /// # Errors
    /// Returns `INVALID_ARGUMENT` when `capacity` is zero.
    pub fn subscribe(&self, capacity: usize) -> Result<Subscription, Error> {
        self.tail.subscribe(capacity)
    }

    /// As [`SegmentStore::subscribe`], adding each record the subscription drops to `lost`
    /// as it is dropped, so the count includes records the subscriber ends without taking
    /// as a gap.
    ///
    /// # Errors
    /// Returns `INVALID_ARGUMENT` when `capacity` is zero.
    pub fn subscribe_counting(
        &self,
        capacity: usize,
        lost: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) -> Result<Subscription, Error> {
        self.tail.subscribe_counting(capacity, lost)
    }

    /// A handle that appends requests to this store.
    #[must_use]
    pub fn appender(&self) -> StoreAppender {
        self.appender.clone()
    }

    /// The records of one segment whose ordinals lie in `first..end`, each with its ordinal,
    /// in ordinal order. Only the pages that hold these records are decoded, except in a file
    /// that ends inside a frame, was compacted or fails a check of its frames, where every page
    /// is. A segment still being written is read up to its last complete page. One that retention
    /// deleted is read from its archived copy.
    ///
    /// # Errors
    /// Fails with `NOT_FOUND` when neither the store nor its archive holds a file for `sequence`,
    /// and with `STORAGE_FAILURE` when the archive is needed and cannot be read, or the file cannot
    /// be read, does not parse as a segment or holds no whole copy of a page that these records
    /// are in. Damage in the bytes of another page or of
    /// a second copy, and a missing commit or parity frame, need not be reported.
    pub fn records_between(
        &self,
        sequence: SegmentSequence,
        first: u64,
        end: u64,
    ) -> Result<Vec<(Ordinal, Vec<u8>)>, Error> {
        let missing = || Error::new("NOT_FOUND", format!("no segment {sequence} in this store"));
        self.with_held(
            sequence,
            None,
            true,
            || self.archive_access(),
            None,
            |envelopes, page| records_of(sequence, envelopes, page, first, end),
        )?
        .ok_or_else(missing)?
        .0
    }

    /// The records of the segment file at `path` (named `sequence`) whose ordinals lie in
    /// `first..end`, in ordinal order. The file may be a local segment or its archived copy,
    /// which is a byte-identical copy under the same name.
    ///
    /// # Errors
    /// Fails with `NOT_FOUND` when `path` does not exist, and otherwise as
    /// [`SegmentStore::records_between`].
    pub(crate) fn read_records_at(
        path: &Path,
        sequence: SegmentSequence,
        first: u64,
        end: u64,
    ) -> Result<Vec<(Ordinal, Vec<u8>)>, Error> {
        let bytes = std::fs::read(path).map_err(|source| {
            if source.kind() == std::io::ErrorKind::NotFound {
                Error::new("NOT_FOUND", format!("no segment {sequence} in this store"))
            } else {
                Error::new(
                    "STORAGE_FAILURE",
                    format!("could not read segment {sequence}: {source}"),
                )
            }
        })?;
        let (envelopes, blobs) =
            scan::open(&bytes, sequence).map_err(|error| unparsed(sequence, &error))?;
        records_of(
            sequence,
            &envelopes,
            &|number, envelope| blobs.page(number, envelope),
            first,
            end,
        )
    }

    /// As [`SegmentStore::with_segment`], from the local file, or from the archived copy that
    /// `access` gives when retention has deleted it, also while this read opens it. `length` is the
    /// file's own when it is not given. `None` when there is neither.
    ///
    /// The answer of `visit` comes with why the file holds less than the store published: fewer
    /// records than `published`, or, for an archived copy of a segment with no published count, an
    /// end without a commit. A copy with no published count that was cut just after a commit cannot
    /// be told from a whole one: what it holds in full is unknown.
    fn with_held<R>(
        &self,
        sequence: SegmentSequence,
        length: Option<u64>,
        keep: bool,
        access: impl Fn() -> ArchiveAccess,
        published: Option<u64>,
        mut visit: impl for<'a> FnMut(&'a [Envelope], &'a PageOf<'a>) -> R,
    ) -> Result<Option<(R, Option<String>)>, Error> {
        while let Some((path, held)) = self.segment_file(sequence, &access)? {
            let length = length.unwrap_or(held);
            let local = path.starts_with(&self.dir);
            let read = self.with_segment(&path, sequence, length, keep, |rows, committed, page| {
                let held: u64 = rows.iter().map(|page| page.records).sum();
                let short = match published {
                    Some(published) if held < published => Some(format!(
                        "segment {sequence} holds {held} of the {published} records published for it"
                    )),
                    None if !local && !committed => Some(format!(
                        "the archived copy of segment {sequence} ends without a commit"
                    )),
                    _ => None,
                };
                (visit(rows, page), short)
            })?;
            // A file that is gone after it was found is a local one that retention deleted. It does
            // not come back, so the next turn finds the archived copy.
            if read.is_some() || !local {
                return Ok(read);
            }
        }
        Ok(None)
    }

    /// Give `visit` the rows of the segment `sequence` in the file `path` up to `length`, and a way
    /// to decode a page of it. `None` when there is no such file.
    ///
    /// The rows of a file read before, and not changed since, can be kept in memory. Then only the
    /// frames of the pages that `visit` asks for are read. With `keep`, the rows read here are kept.
    fn with_segment<R>(
        &self,
        path: &Path,
        sequence: SegmentSequence,
        length: u64,
        keep: bool,
        visit: impl for<'a> FnOnce(&'a [Envelope], bool, &'a PageOf<'a>) -> R,
    ) -> Result<Option<R>, Error> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(source) => return Err(unread(sequence, &source)),
        };
        // Taken before the bytes are read, so a change during the read gives other content.
        let content =
            Content::of(&file, sequence, length).map_err(|source| unread(sequence, &source))?;
        let keep = keep && content.is_settled();
        if let Some(index) = self.opened.get(content) {
            use std::os::unix::fs::FileExt;
            let read = |range: &Range<usize>| {
                let mut bytes = vec![0; range.len()];
                file.read_exact_at(&mut bytes, range.start as u64)?;
                Ok(bytes)
            };
            return Ok(Some(visit(
                &index.envelopes,
                index.committed,
                &|number, envelope| index.page(number, envelope, read),
            )));
        }
        let bytes = prefix_of(&file, length).map_err(|source| unread(sequence, &source))?;
        let (envelopes, blobs) =
            scan::open(&bytes, sequence).map_err(|error| unparsed(sequence, &error))?;
        // A file shorter than the length asked for is not the file that a later read finds.
        if keep
            && bytes.len() as u64 == length
            && let Some(index) = blobs.index(&envelopes)
        {
            self.opened.keep(content, index);
        }
        Ok(Some(visit(
            &envelopes,
            blobs.committed,
            &|number, envelope| blobs.page(number, envelope),
        )))
    }

    /// What the store published for `sequence`: from the catalogue for a closed local segment, and
    /// from the roll-set catalogue for one that retention deleted. `None` for the open segment, which
    /// can end in a torn tail that the next open recovers, and for a segment that neither lists.
    fn published(&self, sequence: SegmentSequence) -> Option<Published> {
        // A segment has a published range once it is closed, and its count is final from then on.
        let closed = self
            .ranges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&sequence)
            .copied();
        match closed {
            Some(received) => self
                .counts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&sequence)
                .map(|records| Published {
                    records: *records,
                    received,
                }),
            None => self
                .rollset
                .published(sequence)
                .map(|(records, received)| Published {
                    records,
                    received: Some(received),
                }),
        }
    }

    /// Open a selected segment and give `visit` its rows. A segment that cannot be read is an
    /// answer, so that the caller keeps what it reads of the others.
    ///
    /// # Errors
    /// `STORAGE_FAILURE` when the segment is not local and the archive or its directory cannot be
    /// read.
    fn read_listed<R>(
        &self,
        listed: Listed,
        keep: bool,
        archive: &ArchiveAccess,
        visit: impl for<'a> FnMut(&'a [Envelope], &'a PageOf<'a>) -> R,
    ) -> Result<SegmentAnswer<R>, Error> {
        let Listed {
            sequence,
            length,
            published,
        } = listed;
        let access = || archive.clone();
        let published = published.map(|published| published.records);
        match self.with_held(sequence, length, keep, access, published, visit) {
            Ok(Some((answer, short))) => Ok(SegmentAnswer::Held(answer, short)),
            Ok(None) => match archive {
                ArchiveAccess::NotConfigured => Ok(SegmentAnswer::Gone),
                ArchiveAccess::Directory(root) if root.is_dir() => {
                    Ok(SegmentAnswer::Failed(gone(sequence)))
                }
                ArchiveAccess::Directory(_) | ArchiveAccess::Unreadable(_) => {
                    Err(Error::new("STORAGE_FAILURE", gone(sequence)))
                }
            },
            Err(error) => {
                let away = !self.dir.join(sequence.file_name()).exists()
                    && match archive {
                        ArchiveAccess::NotConfigured => false,
                        ArchiveAccess::Directory(root) => std::fs::read_dir(root).is_err(),
                        ArchiveAccess::Unreadable(_) => true,
                    };
                if away {
                    return Err(error);
                }
                tracing::warn!(%sequence, %error, "a segment is damaged and could not be read");
                Ok(SegmentAnswer::Failed(error.message))
            }
        }
    }

    /// The records whose receipt time lies in `from_ms..to_ms`, across every segment file in
    /// the directory, in segment order and then ordinal order. The range is half-open.
    ///
    /// A closed segment whose catalogued receipt range misses the range is not read. Of every
    /// other segment, the complete pages received within the range are decoded.
    ///
    /// # Errors
    /// Fails with `STORAGE_FAILURE` when the directory cannot be listed, when a segment file
    /// cannot be read, and when a segment file does not parse as a segment.
    pub fn records_received_between(
        &self,
        from_ms: u64,
        to_ms: u64,
    ) -> Result<Vec<ReceivedRecord>, Error> {
        let mut records = Vec::new();
        let received = from_ms..to_ms;
        let scanned = self.scan_pages(
            None,
            Window {
                received: Some(&received),
                ..Window::default()
            },
            &ArchiveAccess::NotConfigured,
            |_| true,
            || Ok(()),
            |sequence, page| {
                for (index, record) in page.records().enumerate() {
                    records.push(ReceivedRecord {
                        sequence,
                        ordinal: Ordinal::new(page.first.get() + index as u64),
                        received_at_ms: page.received_from_ms,
                        bytes: record.to_vec(),
                    });
                }
                ControlFlow::Continue(())
            },
        )?;
        scanned.whole()?;
        Ok(records)
    }

    /// Visit every record the store holds, in segment order and then ordinal order, as a
    /// subscriber to the tail receives it: with its source, format, receipt time and bytes.
    /// The open segment is read up to its last complete page, so the scan covers the live
    /// prefix and every closed segment. No index is consulted. The scan ends when `visit`
    /// returns [`ControlFlow::Break`].
    ///
    /// # Errors
    /// As [`SegmentStore::records_received_between`].
    pub fn scan(&self, mut visit: impl FnMut(&TailRecord) -> ControlFlow<()>) -> Result<(), Error> {
        self.scan_pages(
            None,
            Window::default(),
            &ArchiveAccess::NotConfigured,
            |_| true,
            || Ok(()),
            |_, page| {
                for (index, record) in page.records().enumerate() {
                    let record = TailRecord {
                        ordinal: Ordinal::new(page.first.get() + index as u64),
                        source: page.source.clone(),
                        format: page.format,
                        received_at_ms: page.received_from_ms,
                        bytes: record.to_vec(),
                    };
                    visit(&record)?;
                }
                ControlFlow::Continue(())
            },
        )?
        .whole()
    }

    /// Visit the records received within `received` whose source `selects` accepts, in the order
    /// of [`SegmentStore::scan`], with the sequence of the segment that holds each record,
    /// only the records in `span` when it is given. The visitor also receives the record's source
    /// time in UTC nanoseconds, or `None` when the record has none.
    ///
    /// A closed segment whose catalogued receipt range misses `received` is not read.
    /// Segments outside `span` are not read. A span whose first segment is no longer held starts
    /// at the next segment held.
    ///
    /// With `archive`, the segments that retention deleted are read from their archived copies, in
    /// the same order, and the result states whether they were. One whose sequence shows that it
    /// misses `received` is not read. A segment that the state file or the roll-set catalogue lists
    /// and that is in neither place is named in [`Scanned::damaged`].
    ///
    /// With `events`, a segment is not read when the catalogue shows that every record of it has a
    /// source time outside that range of Unix milliseconds. The records of the others are visited
    /// whatever their source time is.
    ///
    /// `checkpoint` runs before each segment is read and before each page, selected or not, so
    /// a scan whose caller is gone ends within one segment read.
    ///
    /// # Errors
    /// As [`SegmentStore::records_received_between`].
    pub fn scan_located(
        &self,
        span: Option<&Range<Position>>,
        (received, events): (&Range<u64>, Option<&Range<u64>>),
        archive: &ArchiveAccess,
        selects: impl Fn(&str) -> bool,
        checkpoint: impl FnMut() -> Result<(), Error>,
        visit: impl FnMut(SegmentSequence, &TailRecord, Option<i64>) -> ControlFlow<()>,
    ) -> Result<Scanned, Error> {
        let window = Window {
            received: Some(received),
            events,
            published: None,
        };
        self.scan_records(span, window, archive, selects, checkpoint, visit)
    }

    /// As [`SegmentStore::scan_located`] over all times, for a caller that must not pass over a
    /// record. `published` has the segments that the scan must find in `span`, with the least
    /// records of each, whatever their source is.
    ///
    /// # Errors
    /// As [`SegmentStore::scan_located`], and `STORAGE_FAILURE` when a segment of `published` is
    /// neither local nor in the archive, holds fewer records, or cannot be read or parsed. No record
    /// after such damage is visited. An archived copy that ends without a commit and has no
    /// published count is not known to have lost a record: it is read and named in
    /// [`Scanned::damaged`].
    pub(crate) fn scan_published(
        &self,
        span: &Range<Position>,
        published: &BTreeMap<SegmentSequence, u64>,
        selects: impl Fn(&str) -> bool,
        checkpoint: impl FnMut() -> Result<(), Error>,
        visit: impl FnMut(SegmentSequence, &TailRecord, Option<i64>) -> ControlFlow<()>,
    ) -> Result<Scanned, Error> {
        let window = Window {
            // Set, so that the rows of a segment are kept for the next batch.
            received: Some(&(0..u64::MAX)),
            events: None,
            published: Some(published),
        };
        let archive = self.archive_access();
        self.scan_records(Some(span), window, &archive, selects, checkpoint, visit)
    }

    /// Visit the records of the pages that [`SegmentStore::scan_pages`] visits, those in `span`.
    fn scan_records(
        &self,
        span: Option<&Range<Position>>,
        window: Window<'_>,
        archive: &ArchiveAccess,
        selects: impl Fn(&str) -> bool,
        checkpoint: impl FnMut() -> Result<(), Error>,
        mut visit: impl FnMut(SegmentSequence, &TailRecord, Option<i64>) -> ControlFlow<()>,
    ) -> Result<Scanned, Error> {
        self.scan_pages(
            span,
            window,
            archive,
            selects,
            checkpoint,
            |sequence, page| {
                for (index, record) in page.records().enumerate() {
                    let ordinal = Ordinal::new(page.first.get() + index as u64);
                    if span.is_some_and(|span| !span.contains(&(sequence, ordinal))) {
                        continue;
                    }
                    let record = TailRecord {
                        ordinal,
                        source: page.source.clone(),
                        format: page.format,
                        received_at_ms: page.received_from_ms,
                        bytes: record.to_vec(),
                    };
                    visit(sequence, &record, page.source_time_ns(index))?;
                }
                ControlFlow::Continue(())
            },
        )
    }

    /// The records that contain `literal` as a byte substring, in scan order.
    ///
    /// The literal is verified within each record's own bytes: a match never spans two
    /// records, and the page framing is never searched. A record is returned once however
    /// often the literal occurs in it.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` for an empty literal, and as [`SegmentStore::scan`].
    pub fn scan_literal(&self, literal: &[u8]) -> Result<Vec<TailRecord>, Error> {
        if literal.is_empty() {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a literal search needs at least one byte",
            ));
        }
        let mut found = Vec::new();
        self.scan(|record| {
            if find(&record.bytes, literal).is_some() {
                found.push(record.clone());
            }
            ControlFlow::Continue(())
        })?;
        Ok(found)
    }

    /// The closed segments that the state file lists and that can hold a record received in `received`.
    fn closed(&self, received: &Range<u64>) -> Vec<SegmentSequence> {
        let ranges = self.ranges.lock().unwrap_or_else(PoisonError::into_inner);
        let closed: Vec<_> = ranges.keys().copied().collect();
        drop(ranges);
        closed
            .into_iter()
            .filter(|sequence| !self.misses(*sequence, received))
            .collect()
    }

    /// The segments that the state file or the roll-set catalogue lists and that can hold a record
    /// received in `received`.
    fn catalogued(&self, received: &Range<u64>) -> Vec<SegmentSequence> {
        let mut known = self.closed(received);
        known.extend(self.rollset.away(&[], received));
        known
    }

    /// Each of `closed` that is not local and not confirmed to be in the archive: the segment that
    /// is in neither place, or the reason that the archive cannot tell. A caller that publishes a
    /// complete account fails on a reason. A listing leaves it out.
    fn lost(&self, closed: Vec<SegmentSequence>) -> Vec<Result<DamagedSegment, Error>> {
        let absent: Vec<_> = closed
            .into_iter()
            .filter(|sequence| !self.dir.join(sequence.file_name()).exists())
            .collect();
        if absent.is_empty() {
            return Vec::new();
        }
        let access = self.archive_access();
        absent
            .into_iter()
            .filter_map(|sequence| {
                let found = match &access {
                    ArchiveAccess::Directory(root) if root.is_dir() => {
                        self.segment_file(sequence, || access.clone())
                    }
                    ArchiveAccess::Unreadable(_) => self.segment_file(sequence, || access.clone()),
                    ArchiveAccess::NotConfigured | ArchiveAccess::Directory(_) => Err(Error::new(
                        "STORAGE_FAILURE",
                        format!("segment {sequence} is not local, and there is no archive to read"),
                    )),
                };
                match found {
                    Ok(Some(_)) => None,
                    Ok(None) => Some(Ok(DamagedSegment {
                        sequence,
                        received: None,
                        fault: SegmentFault::Failed(gone(sequence)),
                    })),
                    Err(error) => Some(Err(error)),
                }
            })
            .collect()
    }

    /// What a read of `window` opens, from the segment of `resume` on. The other parameters are those
    /// of [`SegmentStore::scan_pages`].
    fn selected(
        &self,
        resume: Option<(SegmentSequence, Ordinal)>,
        window: Window<'_>,
        archive: &ArchiveAccess,
        checkpoint: &mut impl FnMut() -> Result<(), Error>,
    ) -> Result<Selection, Error> {
        let received = window.received;
        let mut snapshot = Vec::new();
        // Taken before the directories are listed, so that each of these was in one of them unless its
        // file is lost.
        let known = match archive {
            ArchiveAccess::Directory(_) => self.catalogued(received.unwrap_or(&(0..u64::MAX))),
            ArchiveAccess::NotConfigured | ArchiveAccess::Unreadable(_) => Vec::new(),
        };
        // Listed before the archive, so that a segment retired in between is in one of the lists.
        let mut local = directory::segment_sequences(&self.dir)?;
        local.sort_unstable();
        let (mut archived, coverage) =
            self.archived_segments(archive, &local, received, &mut *checkpoint)?;
        // One that is in neither list is selected too, and its read reports that it is gone.
        if coverage == ArchiveCoverage::Read {
            archived.extend(
                known
                    .into_iter()
                    .filter(|sequence| local.binary_search(sequence).is_err()),
            );
        }
        for sequence in local {
            if resume.is_some_and(|(from, _)| sequence < from)
                || received.is_some_and(|received| self.misses(sequence, received))
            {
                continue;
            }
            let path = self.dir.join(sequence.file_name());
            // Before the length: a segment closed by now is then read whole.
            let published = self.published(sequence);
            let listed = |length| Listed {
                sequence,
                length,
                published,
            };
            match std::fs::metadata(&path) {
                Ok(meta) => snapshot.push(listed(Some(meta.len()))),
                // Retention deleted the segment after the listing.
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                    snapshot.push(listed(None));
                }
                Err(source) => {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        format!("could not stat segment {sequence}: {source}"),
                    ));
                }
            }
        }
        snapshot.extend(
            archived
                .into_iter()
                .filter(|sequence| resume.is_none_or(|(from, _)| *sequence >= from))
                .map(|sequence| Listed {
                    sequence,
                    length: None,
                    published: self.published(sequence),
                }),
        );
        snapshot.sort_unstable_by_key(|listed| listed.sequence);
        let mut kept = Vec::with_capacity(snapshot.len());
        for listed in snapshot {
            checkpoint()?;
            let now = || self.content_now(listed.sequence, archive);
            if !self.rollset.misses(listed.sequence, window, now) {
                kept.push(listed);
            }
        }
        Ok(Selection {
            segments: kept,
            coverage,
        })
    }

    /// Visit the complete pages of every segment the directory held when the scan began, in
    /// segment order. Each segment is read only up to the length it had at that moment, so a
    /// record that intake appends later is not visited, and a segment retention deletes after
    /// the listing is read from its archived copy, or skipped when `archive` names none.
    ///
    /// The segments that `archive` holds and the directory does not are visited too, each at its
    /// place in the order.
    ///
    /// Only the pages received within the receipt range of `window`, when it has one, and whose source `selects`
    /// accepts are decoded and visited, one at a time. With `span`, the segments outside it are not
    /// read, and the pages of its first and last segments that lie outside it are not decoded. A
    /// closed segment that `window` cannot select from is not read. Damage in the
    /// bytes of a page that is not visited need not be reported.
    ///
    /// A segment that cannot be read in full is named in [`Scanned::damaged`], and the scan goes on.
    /// With the published records of `window`, damage ends the scan with an error instead.
    ///
    /// `checkpoint` runs before each segment is read and before each page, visited or not; its
    /// error ends the scan and is returned.
    fn scan_pages(
        &self,
        span: Option<&Range<Position>>,
        window: Window<'_>,
        archive: &ArchiveAccess,
        selects: impl Fn(&str) -> bool,
        mut checkpoint: impl FnMut() -> Result<(), Error>,
        mut visit: impl FnMut(SegmentSequence, &crate::segment::SegmentPage<'_>) -> ControlFlow<()>,
    ) -> Result<Scanned, Error> {
        let received = window.received;
        // A read that must find every published record ends at damage and does not go on past it.
        let strict = window.published.is_some();
        let resume = span.map(|span| span.start);
        let Selection { segments, coverage } =
            self.selected(resume, window, archive, &mut checkpoint)?;
        let archived = segments.iter().rfind(|listed| listed.length.is_none());
        let mut scanned = Scanned {
            damaged: Vec::new(),
            coverage,
            archived: archived.map(|listed| listed.sequence),
        };
        if let (Some(published), Some(span)) = (window.published, span) {
            self.all_listed(published, span, &segments, archive)?;
        }
        for listed in segments {
            let sequence = listed.sequence;
            if span.is_some_and(|span| (sequence, Ordinal::new(0)) >= span.end) {
                break;
            }
            checkpoint()?;
            let first = resume
                .filter(|(from, _)| *from == sequence)
                .map_or(0, |(_, ordinal)| ordinal.get());
            let end = span
                .filter(|span| span.end.0 == sequence)
                .map_or(u64::MAX, |span| span.end.1.get());
            // A count of all sources reads every segment, and would only displace the rows that
            // the next answer of a search needs.
            let keep = received.is_some();
            let least = window
                .published
                .and_then(|published| published.get(&sequence))
                .copied()
                .unwrap_or_default();
            let read = self.read_listed(listed, keep, archive, |envelopes, page_of| {
                let records = envelopes.last().map_or(0, Envelope::end);
                if records < least {
                    return Err(shortened(sequence, records, least));
                }
                let mut broken = None;
                for (number, envelope) in (0_u64..).zip(envelopes) {
                    checkpoint()?;
                    if received.is_some_and(|received| !received.contains(&envelope.received_ms.0))
                        || !envelope.holds_any_of(&(first..end))
                        || !selects(envelope.source.as_str())
                    {
                        continue;
                    }
                    // The other pages of the segment are still read.
                    let page = match page_of(number, envelope.clone()) {
                        Ok(page) => page,
                        Err(error) if strict => return Err(unparsed(sequence, &error)),
                        Err(error) => {
                            broken.get_or_insert_with(|| unparsed(sequence, &error).message);
                            continue;
                        }
                    };
                    if visit(sequence, &page).is_break() {
                        return Ok((ControlFlow::Break(()), broken));
                    }
                }
                Ok::<_, Error>((ControlFlow::Continue(()), broken))
            })?;
            match read {
                SegmentAnswer::Held(read, short) => {
                    let (flow, broken) = read?;
                    let fault = broken
                        .map(SegmentFault::Failed)
                        .or(short.map(SegmentFault::Short));
                    scanned
                        .damaged
                        .extend(fault.map(|fault| listed.damaged(fault)));
                    if flow.is_break() {
                        return Ok(scanned);
                    }
                }
                // Without an archive, a segment that retention deletes is gone.
                SegmentAnswer::Gone if !strict => {}
                SegmentAnswer::Gone => return Err(lost(sequence)),
                SegmentAnswer::Failed(reason) if strict => {
                    return Err(Error::new("STORAGE_FAILURE", reason));
                }
                SegmentAnswer::Failed(reason) => scanned
                    .damaged
                    .push(listed.damaged(SegmentFault::Failed(reason))),
            }
        }
        Ok(scanned)
    }

    /// Fail when a segment of `published` in `span` is not in `segments`, which are in order.
    fn all_listed(
        &self,
        published: &BTreeMap<SegmentSequence, u64>,
        span: &Range<Position>,
        segments: &[Listed],
        archive: &ArchiveAccess,
    ) -> Result<(), Error> {
        for sequence in published
            .range(span.start.0..)
            .map(|(sequence, _)| *sequence)
        {
            if (sequence, Ordinal::new(0)) >= span.end {
                break;
            }
            if segments
                .binary_search_by_key(&sequence, |listed| listed.sequence)
                .is_err()
            {
                // An archive that cannot be read is the cause that the caller can act on.
                self.segment_file(sequence, || archive.clone())?;
                return Err(lost(sequence));
            }
        }
        Ok(())
    }

    /// The end of the local segments, as [`SegmentStore::end`], and the records that the store
    /// published of each segment from `from` on, or that the catalogue names when they are more. A
    /// segment without a record is left out.
    pub(crate) fn published_from(
        &self,
        from: SegmentSequence,
    ) -> (Option<Position>, BTreeMap<SegmentSequence, u64>) {
        let mut published = self.rollset.records_from(from);
        let counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        for (sequence, records) in counts.range(from..).filter(|(_, records)| **records > 0) {
            let least = published.entry(*sequence).or_default();
            *least = (*least).max(*records);
        }
        (end_of(&counts), published)
    }

    /// The records of every segment the store holds, the open one included. It reads the
    /// published counts, not the segments, so its cost is one entry per segment.
    #[must_use]
    pub fn record_count(&self) -> u64 {
        self.counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .sum()
    }

    /// The position after the last record of the local segments: the newest segment and the ordinal
    /// its next record takes. `None` when no segment is local.
    ///
    /// Sequences increase also when the clock is set back, so every later record is at or after
    /// this position. Every acknowledged record in a local segment is before it. The archive can
    /// hold a higher segment when the local files were moved.
    pub(crate) fn end(&self) -> Option<Position> {
        end_of(&self.counts.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The segment that was the newest when the store was opened, and the end of the records that its
    /// file held after the recovery of its tail. `None` when the store had no segment.
    pub(crate) const fn recovered_end(&self) -> Option<Position> {
        self.recovered
    }

    /// Keep every count waiting until the guard is dropped.
    #[cfg(test)]
    pub(crate) fn hold_counts(&self) -> MutexGuard<'_, ()> {
        self.counting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The records of each source, in source order, over the complete pages of every segment.
    /// `source` selects one source when it is given, and `checkpoint` runs before each page.
    ///
    /// The first count reads every segment and decodes its pages one at a time. The summary of each
    /// closed segment that is read whole and undamaged is kept at once, so a later count, also one
    /// after a count that was stopped, reads only the other segments and the open one.
    /// [`SegmentStore::record_totals`] uses and keeps the same summaries. A segment that is damaged
    /// after its summary was kept is therefore not named here.
    ///
    /// One count reads at a time and the others wait, so that concurrent counts hold one segment
    /// file in memory between them; `checkpoint` also runs while a count waits. The segments that
    /// were not read in full come with the counts, in sequence order, among them each one that the
    /// state file lists and that is in neither place.
    ///
    /// # Errors
    /// Fails with `RESOURCE_LIMIT` when more than `limit` sources are held, with the error of
    /// `checkpoint`, which runs before each segment and each page, and as [`SegmentStore::records_received_between`].
    pub(crate) fn count_sources(
        &self,
        source: Option<&str>,
        limit: usize,
        mut checkpoint: impl FnMut() -> Result<(), Error>,
    ) -> Result<(BTreeMap<String, SourceCounts>, Vec<DamagedSegment>), Error> {
        let mut sources = BTreeMap::<String, SourceCounts>::new();
        let mut damaged = Vec::new();
        let closed = self.summaries(&mut checkpoint, |listed, summary, fault| {
            damaged.extend(fault.map(|fault| listed.damaged(fault)));
            for (held, counts) in &summary.sources {
                if source.is_some_and(|source| source != held) {
                    continue;
                }
                if !sources.contains_key(held) {
                    if sources.len() == limit {
                        return Err(Error::new(
                            "RESOURCE_LIMIT",
                            format!("the segment store holds more than {limit} sources"),
                        ));
                    }
                    sources.insert(held.clone(), SourceCounts::default());
                }
                if let Some(total) = sources.get_mut(held) {
                    total.records += counts.records;
                    total.bytes += counts.bytes;
                }
            }
            Ok(())
        })?;
        damaged.extend(self.lost(closed).into_iter().filter_map(Result::ok));
        damaged.sort_unstable_by_key(|segment| segment.sequence);
        Ok((sources, damaged))
    }

    /// The sums over the complete pages of every local segment, for an account that must not leave a
    /// record out. It reads and keeps the segments as [`SegmentStore::count_sources`] does and takes
    /// its turn with it, so one read of a closed segment serves both.
    ///
    /// # Errors
    /// Fails with `STORAGE_FAILURE` for a segment that is damaged, short of its published records or
    /// lost, for a catalogued segment that is not local when the archive cannot be read to confirm
    /// it, with the error of `checkpoint`, which runs before each segment and each page, and as
    /// [`SegmentStore::records_received_between`].
    pub(crate) fn record_totals(
        &self,
        mut checkpoint: impl FnMut() -> Result<(), Error>,
    ) -> Result<RecordTotals, Error> {
        let mut totals = RecordTotals::default();
        let closed = self.summaries(&mut checkpoint, |_, summary, fault| match fault {
            None => {
                totals.add(&summary.totals);
                Ok(())
            }
            Some(SegmentFault::Failed(reason) | SegmentFault::Short(reason)) => {
                Err(Error::new("STORAGE_FAILURE", reason))
            }
        })?;
        match self.lost(closed).into_iter().next().transpose()? {
            None => Ok(totals),
            Some(segment) => {
                let (SegmentFault::Failed(reason) | SegmentFault::Short(reason)) = segment.fault;
                Err(Error::new("STORAGE_FAILURE", reason))
            }
        }
    }

    /// How many closed segments have a kept summary, of how many. The rest are read by the next
    /// [`SegmentStore::record_totals`].
    pub(crate) fn summarised(&self) -> (usize, usize) {
        let closed = self.closed(&(0..u64::MAX));
        let counted = self.counted();
        let kept = closed
            .iter()
            .filter(|sequence| counted.contains_key(sequence));
        (kept.count(), closed.len())
    }

    /// The number of segments the store holds, the open one included.
    pub(crate) fn segment_count(&self) -> u64 {
        self.counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len() as u64
    }

    /// Give `visit` the summary of every local segment, in sequence order, with what is wrong with
    /// the segment, and return the closed segments that the state file listed at the start. A kept
    /// summary is used when the file still has the length that was read.
    ///
    /// # Errors
    /// Fails with the first error of `visit`, which ends the read, with the error of `checkpoint`,
    /// which runs before each segment and each page, and when the segments cannot be listed.
    fn summaries(
        &self,
        checkpoint: &mut impl FnMut() -> Result<(), Error>,
        mut visit: impl FnMut(&Listed, &SegmentSummary, Option<SegmentFault>) -> Result<(), Error>,
    ) -> Result<Vec<SegmentSequence>, Error> {
        let _reading = self.counting_turn(checkpoint)?;
        let local = &ArchiveAccess::NotConfigured;
        // Taken before the lengths, so the length of each of these is its last one.
        let closed = self.closed(&(0..u64::MAX));
        let Selection { segments, .. } =
            self.selected(None, Window::default(), local, checkpoint)?;
        self.counted().retain(|sequence, _| {
            segments
                .binary_search_by_key(sequence, |listed| listed.sequence)
                .is_ok()
        });
        for listed in segments {
            checkpoint()?;
            let kept = self.counted().get(&listed.sequence).cloned();
            match kept {
                Some(kept) if Some(kept.length) == listed.length => visit(&listed, &kept, None)?,
                _ => {
                    let (summary, fault) = self.summarise(listed, checkpoint)?;
                    let whole = fault.is_none() && closed.binary_search(&listed.sequence).is_ok();
                    let summary = Arc::new(summary);
                    if whole && summary.sources.len() <= KEPT_SOURCES {
                        self.counted().insert(listed.sequence, Arc::clone(&summary));
                    }
                    visit(&listed, &summary, fault)?;
                }
            }
        }
        Ok(closed)
    }

    fn counted(&self) -> MutexGuard<'_, BTreeMap<SegmentSequence, Arc<SegmentSummary>>> {
        self.counted.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Read the local segment `listed` and sum it up, with what is wrong with it. A segment that
    /// retention deleted holds nothing.
    ///
    /// # Errors
    /// Fails with the error of `checkpoint`, which runs before each page.
    fn summarise(
        &self,
        listed: Listed,
        checkpoint: &mut impl FnMut() -> Result<(), Error>,
    ) -> Result<(SegmentSummary, Option<SegmentFault>), Error> {
        let sequence = listed.sequence;
        let mut sources = BTreeMap::<String, SourceCounts>::new();
        let mut totals = RecordTotals::default();
        // A count reads every segment, and would only displace the rows that the next answer of a
        // search needs, so the rows are not kept.
        let local = &ArchiveAccess::NotConfigured;
        let read = self.read_listed(listed, false, local, |envelopes, page_of| {
            let mut broken = None;
            for (number, envelope) in (0_u64..).zip(envelopes) {
                checkpoint()?;
                // The other pages of the segment are still counted.
                let page = match page_of(number, envelope.clone()) {
                    Ok(page) => page,
                    Err(error) => {
                        broken.get_or_insert_with(|| unparsed(sequence, &error).message);
                        continue;
                    }
                };
                let held = page.source.as_str();
                if !sources.contains_key(held) {
                    sources.insert(held.to_owned(), SourceCounts::default());
                }
                if let Some(counts) = sources.get_mut(held) {
                    counts.records += page.record_count();
                    counts.bytes += page.bytes().len() as u64;
                }
                totals.records += page.record_count();
                totals.payload_bytes += page.bytes().len() as u64;
                totals.payload_chunks += page
                    .records()
                    .map(|record| record.len().div_ceil(crate::storage::CHUNK) as u64)
                    .sum::<u64>();
                totals.receive(page.received_from_ms, page.received_to_ms);
            }
            Ok::<_, Error>(broken)
        })?;
        let fault = match read {
            SegmentAnswer::Held(broken, short) => {
                totals.segments = 1;
                broken?
                    .map(SegmentFault::Failed)
                    .or(short.map(SegmentFault::Short))
            }
            SegmentAnswer::Gone => None,
            SegmentAnswer::Failed(reason) => Some(SegmentFault::Failed(reason)),
        };
        let length = listed.length.unwrap_or_default();
        let summary = SegmentSummary {
            length,
            sources,
            totals,
        };
        Ok((summary, fault))
    }

    /// Wait until no other count reads the segments. `checkpoint` runs before each try.
    fn counting_turn(
        &self,
        checkpoint: &mut impl FnMut() -> Result<(), Error>,
    ) -> Result<MutexGuard<'_, ()>, Error> {
        loop {
            checkpoint()?;
            match self.counting.try_lock() {
                Ok(guard) => return Ok(guard),
                // The lock guards no data, so a panicked count leaves nothing inconsistent.
                Err(TryLockError::Poisoned(poisoned)) => return Ok(poisoned.into_inner()),
                Err(TryLockError::WouldBlock) => thread::sleep(COUNT_WAIT),
            }
        }
    }

    /// The records of each source received within `received`, over the local and the archived
    /// segments, each segment once. `source` selects one source when it is given.
    ///
    /// Only the rows of a segment are used and no page is decoded. A segment that cannot be read, or
    /// holds less than the store published, is named and does not end the listing. The counts take
    /// turns as in [`SegmentStore::count_sources`].
    ///
    /// # Errors
    /// Fails with `RESOURCE_LIMIT` when more than `limit` sources are found, with the error of
    /// `checkpoint`, and when the segments cannot be listed.
    pub(crate) fn list_sources(
        &self,
        source: Option<&str>,
        received: &Range<u64>,
        limit: usize,
        mut checkpoint: impl FnMut() -> Result<(), Error>,
    ) -> Result<SourceListing, Error> {
        let _reading = self.counting_turn(&mut checkpoint)?;
        let window = Window {
            received: Some(received),
            ..Window::default()
        };
        let access = self.archive_access();
        let Selection { segments, coverage } =
            self.selected(None, window, &access, &mut checkpoint)?;
        let visited: Vec<_> = segments.iter().map(|listed| listed.sequence).collect();
        // A catalogued segment that is in an archive that does not answer.
        let mut inaccessible = self.rollset.away(&visited, received);
        let mut damaged = Vec::new();
        let mut sources = BTreeMap::<String, SourceSpan>::new();
        for listed in segments {
            checkpoint()?;
            let sequence = listed.sequence;
            let read = self.read_listed(listed, true, &access, |envelopes, _| {
                let mut found = BTreeMap::<&str, SourceSpan>::new();
                for envelope in envelopes {
                    let held = envelope.source.as_str();
                    let at = envelope.received_ms.0;
                    if received.contains(&at) && source.is_none_or(|source| source == held) {
                        found
                            .entry(held)
                            .and_modify(|span| span.add(envelope.records, at, at))
                            .or_insert(SourceSpan {
                                records: envelope.records,
                                first_ms: at,
                                last_ms: at,
                            });
                    }
                }
                for (held, span) in found {
                    if let Some(total) = sources.get_mut(held) {
                        total.add(span.records, span.first_ms, span.last_ms);
                    } else if sources.len() == limit {
                        return Err(Error::new(
                            "RESOURCE_LIMIT",
                            format!("more than {limit} sources have records in this interval"),
                        ));
                    } else {
                        sources.insert(held.to_owned(), span);
                    }
                }
                Ok(())
            });
            match read {
                Ok(SegmentAnswer::Held(counted, short)) => {
                    counted?;
                    damaged.extend(short.map(|_| sequence));
                }
                Ok(SegmentAnswer::Gone | SegmentAnswer::Failed(_)) => inaccessible.push(sequence),
                Err(error) => {
                    tracing::warn!(%sequence, %error, "a source listing could not read a segment");
                    inaccessible.push(sequence);
                }
            }
        }
        inaccessible.sort_unstable();
        Ok(SourceListing {
            sources,
            inaccessible,
            damaged,
            coverage,
        })
    }

    /// The counters now.
    #[must_use]
    pub fn stats(&self) -> StoreStats {
        self.stats.snapshot()
    }

    /// Stop the store: refuse new requests, append what is queued, close the open
    /// segment, stop the threads and release the lock.
    ///
    /// A request that arrives after this call starts returns `SHUTTING_DOWN`.
    ///
    /// # Errors
    /// Fails when the writer or sync thread panicked. A segment that
    /// fails to close is not an error here: the final counters and the failure are
    /// returned in [`StoreShutdown`].
    pub fn shutdown(mut self) -> Result<StoreShutdown, Error> {
        self.stop()
    }

    fn stop(&mut self) -> Result<StoreShutdown, Error> {
        let Some(running) = self.running.take() else {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "the segment store is already shut down",
            ));
        };
        self.appender.queue.stop_admission();
        let closed = running.writer.join();
        // Every flush the writer appended has been offered; subscribers drain and end.
        self.tail.close();
        // The writer thread stops the sync thread itself unless it panicked.
        drop(running.sync.send(SyncCommand::Stop));
        let synced = running.syncer.join();
        if let Err(error) = running.lock.unlock() {
            // Closing the descriptor releases the lock all the same.
            tracing::warn!(%error, "the segment directory lock could not be released explicitly");
        }
        let closed = closed.map_err(|_| {
            Error::new(
                "STORAGE_FAILURE",
                "the segment store's writer thread panicked",
            )
        })?;
        synced.map_err(|_| {
            Error::new(
                "STORAGE_FAILURE",
                "the segment store's sync thread panicked",
            )
        })?;
        Ok(StoreShutdown {
            stats: self.stats.snapshot(),
            closed: closed.transpose(),
        })
    }

    /// Run the writer thread's wake path now and wait until it is done.
    #[cfg(test)]
    fn tick(&self) {
        let (reply, done) = mpsc::channel();
        self.appender.queue.send(queue::Control::Tick(reply));
        done.recv().expect("the writer thread answers a tick");
    }

    /// Run the sync thread's timed sync now and wait until it is done.
    #[cfg(test)]
    fn sync_now(&self) {
        let (reply, done) = mpsc::channel();
        let running = self.running.as_ref().expect("the store is running");
        running
            .sync
            .send(SyncCommand::Sync(reply))
            .expect("the sync thread takes the command");
        done.recv().expect("the sync thread answers");
    }
}

impl Drop for SegmentStore {
    fn drop(&mut self) {
        if self.running.is_some()
            && let Err(error) = self.stop()
        {
            tracing::warn!(%error, "the segment store did not stop cleanly");
        }
    }
}

/// The offset of the first occurrence of `needle`, a nonempty byte string, in `haystack`
/// as a contiguous run.
pub(crate) fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    let (first, rest) = needle.split_first()?;
    let mut from = 0;
    while let Some(at) = haystack[from..].iter().position(|byte| byte == first) {
        let start = from + at + 1;
        if haystack[start..].starts_with(rest) {
            return Some(from + at);
        }
        from = start;
    }
    None
}

/// Start a named thread.
fn spawn<T: Send + 'static>(
    name: &str,
    body: impl FnOnce() -> T + Send + 'static,
) -> Result<JoinHandle<T>, Error> {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(body)
        .map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("could not start the {name} thread: {error}"),
            )
        })
}

/// Decodes one page of a segment from its number and row.
type PageOf<'a> = dyn Fn(u64, Envelope) -> Result<super::SegmentPage<'a>, SegmentError> + 'a;

/// The records with an ordinal in `first..end`, from the pages that hold them.
fn records_of(
    sequence: SegmentSequence,
    envelopes: &[Envelope],
    page_of: &PageOf<'_>,
    first: u64,
    end: u64,
) -> Result<Vec<(Ordinal, Vec<u8>)>, Error> {
    let mut records = Vec::new();
    for (number, envelope) in (0_u64..).zip(envelopes) {
        if !envelope.holds_any_of(&(first..end)) {
            continue;
        }
        let page = page_of(number, envelope.clone()).map_err(|error| unparsed(sequence, &error))?;
        for (index, record) in page.records().enumerate() {
            let ordinal = page.first.get() + index as u64;
            if (first..end).contains(&ordinal) {
                records.push((Ordinal::new(ordinal), record.to_vec()));
            }
        }
    }
    Ok(records)
}

impl Scanned {
    /// For a read whose answer has no place to name damage: fail for a segment that could not be
    /// read or parsed. A short one keeps its records.
    ///
    /// # Errors
    /// `STORAGE_FAILURE` with what is wrong with the first such segment.
    fn whole(&self) -> Result<(), Error> {
        let failed = self
            .damaged
            .iter()
            .find_map(|damaged| match &damaged.fault {
                SegmentFault::Failed(reason) => Some(reason),
                SegmentFault::Short(_) => None,
            });
        failed.map_or(Ok(()), |reason| {
            Err(Error::new("STORAGE_FAILURE", reason.clone()))
        })
    }
}

fn gone(sequence: SegmentSequence) -> String {
    format!("segment {sequence} is not local, and its archived copy is gone")
}

/// The position after the last record that `counts` has.
fn end_of(counts: &BTreeMap<SegmentSequence, u64>) -> Option<Position> {
    counts
        .last_key_value()
        .map(|(sequence, records)| (*sequence, Ordinal::new(*records)))
}

fn lost(sequence: SegmentSequence) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!("segment {sequence} is neither local nor in the archive"),
    )
}

/// The failure of a segment that holds `records` where at least `least` were published.
pub(crate) fn shortened(sequence: SegmentSequence, records: u64, least: u64) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!("segment {sequence} holds {records} of at least {least} records"),
    )
}

fn unparsed(sequence: SegmentSequence, error: &SegmentError) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!("segment {sequence} does not parse: {}", chain(error)),
    )
}

fn unread(sequence: SegmentSequence, source: &std::io::Error) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!("could not read segment {sequence}: {source}"),
    )
}

/// The first `length` bytes from where `file` stands, or fewer when it is shorter now.
fn prefix_of(file: &File, length: u64) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let mut bytes = Vec::new();
    file.take(length).read_to_end(&mut bytes)?;
    Ok(bytes)
}
