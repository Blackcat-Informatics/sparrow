// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The writer thread: it owns the open segment, appends the flushes, rolls the
//! segment and answers each request.

use std::{
    collections::HashMap,
    fs::File,
    io::Write,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError, mpsc::Sender},
    time::{Duration, Instant},
};

use super::{
    AppendReceipt, Clock, StoreConfig,
    catalog::{Catalog, Counts, Held, OpenHolding},
    queue::{Control, Queue, Reply, Request, Wake},
    repeats::{BatchKey, LastBatches, Relation},
    seal::{finish, finish_panicked},
    stats::{ReceiptFailure, ReceiptFailureCause, RollCause, SharedStats},
    syncer::SyncCommand,
    tail::{self, Tail, TailFlush},
};
use crate::{
    Error, SpaceFloor,
    segment::{
        Ordinal, SegmentBatch, SegmentCloseFailure, SegmentClosed, SegmentError, SegmentSequence,
        SegmentWriter, layout::RECEIVED_AT_MS_MAX, receipts,
    },
};

/// The close of a segment panicked.
#[derive(Debug)]
struct ClosePanicked;

impl std::fmt::Display for ClosePanicked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the segment's close panicked")
    }
}

impl std::error::Error for ClosePanicked {}

/// Creates the file of a segment. Production passes [`SegmentWriter::create`]; a
/// test passes a function over a failing sink.
pub(super) type Create =
    Box<dyn FnMut(&Path, SegmentSequence) -> Result<SegmentWriter, SegmentError> + Send>;

/// The result of closing a segment.
pub(super) type CloseResult = Result<SegmentClosed, Box<SegmentCloseFailure>>;

/// The open segment.
struct Open {
    writer: SegmentWriter,
    /// The segment's receipt sidecar, or `None` when it could not be created or a write to it
    /// failed. The sidecar is advisory: its absence never fails a flush.
    sidecar: Option<File>,
    /// The receipt time of the segment's first flush; the age of the segment runs
    /// from it. `None` while the segment holds no record.
    first_received_ms: Option<u64>,
}

/// Where a flush went.
struct Placed {
    sequence: SegmentSequence,
    /// The ordinals of each batch of the flush, in input order.
    ranges: Vec<Range<Ordinal>>,
}

/// The size of a flush that was appended.
#[derive(Clone, Copy)]
struct Appended {
    requests: usize,
    records: usize,
    bytes: usize,
}

/// A producer batch in the same flush as an earlier batch of its instance with the same source
/// and sequence range. Its answer depends on what becomes of that batch.
struct Follower {
    /// The place of the earlier batch among the requests to append.
    of: usize,
    key: BatchKey,
    relation: Relation,
    reply: Sender<Reply>,
}

/// Answer the request at `place` among those to append, and the requests that follow it. An
/// appender that gave up has no one to tell.
fn answer(place: usize, reply: &Sender<Reply>, followers: &[Follower], outcome: &Reply) {
    for follower in followers.iter().filter(|follower| follower.of == place) {
        let own = match (outcome, follower.relation) {
            (Ok(_), Relation::Conflict) => Err(follower.key.conflict()),
            _ => outcome.clone(),
        };
        let _ = follower.reply.send(own);
    }
    let _ = reply.send(outcome.clone());
}

/// A segment the store could not use: the request fails as retryable pressure.
fn unusable(error: SegmentError) -> Error {
    Error::new("STORAGE_PRESSURE", Error::from(error).message)
}

/// Answers every queued request when the writer thread ends abnormally, so no appender waits
/// for ever. A writer that drains after a shutdown request has already stopped admission and
/// leaves the guard with nothing to answer.
struct StopGuard {
    queue: Arc<Queue>,
    drained: bool,
}

impl Drop for StopGuard {
    fn drop(&mut self) {
        if !self.drained {
            self.queue.fail_pending(&Error::new(
                "STORAGE_FAILURE",
                "the segment store's writer thread stopped",
            ));
        }
    }
}

/// The queue, the sync thread's commands and the counters the writer thread
/// shares with the rest of the store.
pub(super) struct Wiring {
    pub(super) queue: Arc<Queue>,
    pub(super) sync: Sender<SyncCommand>,
    pub(super) stats: Arc<SharedStats>,
    /// The closed segments, recorded by the writer thread as each one closes.
    pub(super) catalog: Arc<Mutex<Catalog>>,
    /// The records of each segment, which the writer thread keeps for the open one.
    pub(super) counts: Counts,
    pub(super) held: Arc<Held>,
    /// The subscribers that follow the appended flushes.
    pub(super) tail: Arc<Tail>,
}

/// What the writer thread owns.
pub(super) struct Core {
    dir: PathBuf,
    segment_records: u64,
    segment_bytes: u64,
    segment_pages: u64,
    /// The age bound in milliseconds.
    segment_age_ms: u64,
    clock: Arc<dyn Clock>,
    create: Create,
    queue: Arc<Queue>,
    sync: Sender<SyncCommand>,
    stats: Arc<SharedStats>,
    /// The closed segments, recorded by the writer thread as each one closes.
    catalog: Arc<Mutex<Catalog>>,
    counts: Counts,
    held: Arc<Held>,
    tail: Arc<Tail>,
    /// The highest sequence allocated, including one whose create failed, or
    /// found in the directory.
    highest: Option<u64>,
    open: Option<Open>,
    /// The most bytes the closed and open segments may hold together.
    byte_budget: u64,
    /// Free space the store's filesystem keeps, checked before each flush.
    floor: SpaceFloor,
    /// The last accepted batch of each producer instance.
    last_batches: LastBatches,
}

impl Core {
    /// `highest` is the highest segment found in `dir`. `known` is that segment with its records,
    /// when its batches may be read back for the repeat check; a segment whose sync failed is not.
    #[expect(
        clippy::too_many_arguments,
        reason = "the core takes the recovered segment, its known batches and its wiring"
    )]
    pub(super) fn new(
        dir: PathBuf,
        config: &StoreConfig,
        highest: Option<SegmentSequence>,
        known: Option<(SegmentSequence, u64)>,
        clock: Arc<dyn Clock>,
        create: Create,
        wiring: Wiring,
        floor: SpaceFloor,
    ) -> Self {
        let Wiring {
            queue,
            sync,
            stats,
            catalog,
            counts,
            held,
            tail,
        } = wiring;
        let last_batches = known.map_or_else(LastBatches::default, |(sequence, records)| {
            LastBatches::read_back(&dir, sequence, records)
        });
        Self {
            dir,
            segment_records: config.segment_records,
            segment_bytes: config.segment_bytes,
            segment_pages: config.segment_pages,
            segment_age_ms: u64::try_from(config.segment_age.as_millis()).unwrap_or(u64::MAX),
            clock,
            create,
            queue,
            sync,
            stats,
            catalog,
            counts,
            held,
            tail,
            highest: highest.map(SegmentSequence::get),
            open: None,
            byte_budget: config.byte_budget,
            floor,
            last_batches,
        }
    }

    /// Run until admission has stopped and the queue is drained, then close the
    /// open segment and stop the sync thread.
    pub(super) fn run(mut self) -> Option<CloseResult> {
        let mut guard = StopGuard {
            queue: Arc::clone(&self.queue),
            drained: false,
        };
        loop {
            let wake = self.queue.wait(self.age_wait());
            let drained = wake.closing && wake.requests.is_empty();
            self.on_wake(wake);
            if drained {
                break;
            }
        }
        guard.drained = true;
        let closed = self
            .open
            .take()
            .map(|open| self.close_now(open.writer, None));
        // The sync thread may already be gone; it has nothing left to do then.
        let _ = self.sync.send(SyncCommand::Stop);
        closed
    }

    /// How long the thread may wait before the open segment is due to roll on age,
    /// or `None` when there is no deadline.
    fn age_wait(&self) -> Option<Duration> {
        let first = self.open.as_ref()?.first_received_ms?;
        let now = self.clock.now_ms();
        if now > RECEIVED_AT_MS_MAX {
            // A reading past the format's limit rolls nothing, so waiting for the
            // deadline would wake the thread to no end; look again after an age.
            return Some(Duration::from_millis(self.segment_age_ms.max(1)));
        }
        let deadline = first.saturating_add(self.segment_age_ms);
        Some(Duration::from_millis(deadline.saturating_sub(now).max(1)))
    }

    /// What the thread does on every wake, whether a request, a control message
    /// or the age deadline woke it: handle the control messages, roll a segment
    /// that is due on age, append the flush. The clock is read once.
    pub(super) fn on_wake(&mut self, wake: Wake) {
        let now = self.clock.now_ms();
        #[cfg(test)]
        let mut ticks = Vec::new();
        for control in wake.control {
            match control {
                Control::SegmentFailed { sequence } => self.segment_failed(sequence),
                #[cfg(test)]
                Control::Tick(reply) => ticks.push(reply),
            }
        }
        // A reading past the format's limit fails the flush and is not an age: the
        // segment stays open for the next flush, which is stamped again.
        if now <= RECEIVED_AT_MS_MAX {
            self.roll_if_due(now);
        }
        if !wake.requests.is_empty() {
            self.flush(wake.requests, now);
        }
        #[cfg(test)]
        for reply in ticks {
            // The test may have stopped waiting.
            let _ = reply.send(());
        }
    }

    /// A sync of segment `sequence` failed. A report about a segment that is no
    /// longer open concerns a segment already closed.
    fn segment_failed(&mut self, sequence: SegmentSequence) {
        if self
            .open
            .as_ref()
            .is_some_and(|open| open.writer.sequence() == sequence)
        {
            self.retire(RollCause::Failure);
        }
    }

    /// Close the open segment when its age has reached the bound.
    fn roll_if_due(&mut self, now: u64) {
        let due = self
            .open
            .as_ref()
            .and_then(|open| open.first_received_ms)
            .is_some_and(|first| now.saturating_sub(first) >= self.segment_age_ms);
        if due {
            self.retire(RollCause::Age);
        }
    }

    /// Close the open segment for `cause`. The next flush creates the next
    /// segment.
    fn retire(&mut self, cause: RollCause) {
        if let Some(open) = self.open.take() {
            self.hand_off(open.writer, cause);
        }
    }

    /// Close a rolled segment on this thread. The thread waits for the segment's
    /// fsync, which the roll time counts: a writer is closed on the thread that built
    /// it. A failed close can leave records that a crash loses, so a producer batch of
    /// that segment is no longer known as accepted.
    fn hand_off(&mut self, writer: SegmentWriter, cause: RollCause) {
        let sequence = writer.sequence();
        if self.close_now(writer, Some(cause)).is_err() {
            self.last_batches.forget(sequence);
        }
    }

    /// Close `writer` on this thread and count what its close report says. A panic
    /// in the close is caught and counted as a failed sync of every record the segment
    /// wrote, so the thread goes on to the next segment.
    fn close_now(&self, writer: SegmentWriter, cause: Option<RollCause>) -> CloseResult {
        let began = Instant::now();
        let sequence = writer.sequence();
        let written = writer.records();
        let closed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            finish(
                writer.close(),
                cause,
                began.elapsed(),
                &self.stats,
                &self.catalog,
            )
        }));
        closed.unwrap_or_else(|panic| {
            finish_panicked(
                sequence,
                written,
                cause,
                began.elapsed(),
                &self.stats,
                panic.as_ref(),
            );
            Err(Box::new(SegmentCloseFailure {
                error: SegmentError::Unreadable {
                    source: Arc::new(ClosePanicked),
                },
                written: SegmentClosed {
                    sequence,
                    records: written,
                    pages: 0,
                    bytes: 0,
                    least_received_ms: None,
                    greatest_received_ms: None,
                },
                covered: crate::segment::SegmentPosition {
                    bytes: 0,
                    records: 0,
                },
            }))
        })
    }

    /// Answer each producer batch that repeats the last accepted batch of its instance, with that
    /// batch's receipt or as a conflict, and return the requests to append. A batch with the
    /// source and range of an earlier one among those follows it.
    fn split_repeats(&self, requests: Vec<Request>) -> (Vec<Request>, Vec<Follower>) {
        let mut fresh = Vec::with_capacity(requests.len());
        let mut followers = Vec::new();
        // The latest batch of each instance among `fresh`.
        let mut latest: HashMap<_, (usize, BatchKey)> = HashMap::new();
        for request in requests {
            let Some(key) = BatchKey::of(&request) else {
                fresh.push(request);
                continue;
            };
            if let Some((of, earlier)) = latest.get(&key.instance()) {
                let relation = key.relation_to(earlier);
                if relation != Relation::Other {
                    followers.push(Follower {
                        of: *of,
                        key,
                        relation,
                        reply: request.reply,
                    });
                    continue;
                }
            } else if let Some((relation, receipt)) = self.last_batches.find(&key) {
                let answer = match relation {
                    Relation::Other => None,
                    Relation::Repeat => Some(Ok(receipt.clone())),
                    Relation::Conflict => Some(Err(key.conflict())),
                };
                if let Some(answer) = answer {
                    // An appender that gave up has no one to tell.
                    let _ = request.reply.send(answer);
                    continue;
                }
            }
            latest.insert(key.instance(), (fresh.len(), key));
            fresh.push(request);
        }
        (fresh, followers)
    }

    /// Append one flush and answer its requests. A repeated producer batch is answered and not
    /// appended.
    pub(super) fn flush(&mut self, requests: Vec<Request>, now: u64) {
        // The clock is checked first: a receipt time past the format's limit is
        // never handed out, even by a request that holds no record.
        if now > RECEIVED_AT_MS_MAX {
            let error = Error::new(
                "STORAGE_FAILURE",
                format!(
                    "the clock reads {now} ms, past the format's last receipt time of \
                     {RECEIVED_AT_MS_MAX} ms"
                ),
            );
            for request in requests {
                let _ = request.reply.send(Err(error.clone()));
            }
            return;
        }
        let (requests, followers) = self.split_repeats(requests);
        if requests.iter().all(|request| request.records == 0) {
            // Nothing to store: the requests are answered without a segment, and the
            // ranges are empty at the ordinal the next record would take.
            let next = self.open.as_ref().map_or(0, |open| open.writer.records());
            for request in requests {
                let ranges = request
                    .batches
                    .iter()
                    .map(|_| Ordinal::new(next)..Ordinal::new(next))
                    .collect();
                // An appender that gave up has no one to tell.
                let _ = request.reply.send(Ok(AppendReceipt {
                    sequence: None,
                    received_at_ms: now,
                    ranges,
                }));
            }
            return;
        }
        let incoming = requests.iter().map(|request| request.bytes).sum();
        let admitted = self.admit(incoming);
        if admitted.is_err() {
            let refused = u64::try_from(requests.len()).unwrap_or(u64::MAX);
            self.stats.update(|stats| stats.refused_pressure += refused);
        }
        let outcome = admitted.and_then(|()| self.place(&requests, now));
        let appended = outcome.is_ok();
        match outcome {
            Ok(placed) => {
                self.record_receipts(&requests, &placed, now);
                self.publish(&requests, &placed, now);
                let mut ranges = placed.ranges.into_iter();
                for (place, request) in requests.into_iter().enumerate() {
                    let receipt = AppendReceipt {
                        sequence: (request.records > 0).then_some(placed.sequence),
                        received_at_ms: now,
                        ranges: ranges.by_ref().take(request.batches.len()).collect(),
                    };
                    if let Some(key) = BatchKey::of(&request) {
                        self.last_batches.keep(key, receipt.clone());
                    }
                    answer(place, &request.reply, &followers, &Ok(receipt));
                }
            }
            Err(error) => {
                let refused = Err(error);
                for (place, request) in requests.iter().enumerate() {
                    answer(place, &request.reply, &followers, &refused);
                }
            }
        }
        // The roll follows the answers: its sync does not delay an acknowledgement.
        if appended {
            self.roll_if_full();
        }
    }

    /// Write the sidecar entries of the flush just appended: one per batch that carries an
    /// identity, in the flush's order. The sidecar is advisory: the flush is still answered when
    /// an entry is not written, and each such batch is counted in the store's counters.
    fn record_receipts(&mut self, requests: &[Request], placed: &Placed, now: u64) {
        let entries = requests
            .iter()
            .flat_map(|request| &request.batches)
            .zip(&placed.ranges)
            .filter_map(|(batch, range)| {
                batch.identity().map(|identity| receipts::Entry {
                    sequence: placed.sequence,
                    received_at_ms: now,
                    ordinals: range.clone(),
                    request_id: identity.request_id.clone(),
                    attempt: identity.attempt.clone(),
                    digest: identity.digest,
                })
            });
        let sidecar = self.open.as_mut().map(|open| &mut open.sidecar);
        let unrecorded = match sidecar {
            Some(sidecar) => append_receipts(placed.sequence, sidecar, entries),
            None => vec![(ReceiptFailureCause::NoSidecar, entries.map(|_| 1).sum())],
        };
        for (cause, batches) in unrecorded.into_iter().filter(|(_, batches)| *batches > 0) {
            self.stats.update(|stats| {
                stats.unrecorded_receipts += batches;
                stats.last_receipt_failure = Some(ReceiptFailure {
                    sequence: placed.sequence,
                    received_at_ms: now,
                    cause,
                });
            });
        }
    }

    /// Refuse a flush while free space is under the floor, or when the closed and open
    /// segments with `incoming` more bytes would pass the byte budget. Both refusals are
    /// retryable pressure, as the database route's are; a refused flush writes nothing.
    fn admit(&self, incoming: usize) -> Result<(), Error> {
        self.floor.check()?;
        let closed = self
            .catalog
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bytes();
        let open = self.open.as_ref().map_or(0, |open| open.writer.bytes());
        let held = closed.saturating_add(open);
        let incoming = u64::try_from(incoming).unwrap_or(u64::MAX);
        if held.saturating_add(incoming) > self.byte_budget {
            return Err(Error::new(
                "STORAGE_PRESSURE",
                format!(
                    "the segment store holds {held} bytes and this flush adds {incoming}, past \
                     its budget of {}; retention returns bytes once a segment has its archive copy",
                    self.byte_budget
                ),
            ));
        }
        Ok(())
    }

    /// Hand the appended flush to the subscribers. Records are copied only while
    /// someone is subscribed. A subscriber never delays the writer: it is offered
    /// the flush and drops old flushes itself when it is behind.
    fn publish(&self, requests: &[Request], placed: &Placed, now: u64) {
        if !self.tail.has_subscribers() {
            return;
        }
        let mut batches = Vec::new();
        let mut ranges = placed.ranges.iter();
        for batch in requests.iter().flat_map(|request| &request.batches) {
            let Some(range) = ranges.next() else {
                // INVARIANT: `place` returns one range per batch of every request.
                break;
            };
            batches.push((batch, range.start.get()));
        }
        let records = tail::records_in_order(&batches, now);
        if !records.is_empty() {
            self.tail.publish(TailFlush {
                sequence: placed.sequence,
                records,
            });
        }
    }

    /// Append the flush to the open segment, creating it when none is open. A
    /// flush that the segment refuses with a standing sync failure, or because a
    /// counter is exhausted, wrote nothing and moves once to the next segment.
    fn place(&mut self, requests: &[Request], now: u64) -> Result<Placed, Error> {
        let views: Vec<SegmentBatch<'_>> = requests
            .iter()
            .flat_map(|request| &request.batches)
            .map(|batch| batch.view(now))
            .collect();
        let size = Appended {
            requests: requests.len(),
            records: requests.iter().map(|request| request.records).sum(),
            bytes: requests.iter().map(|request| request.bytes).sum(),
        };
        let mut moved = false;
        loop {
            let open = self.open_segment()?;
            let sequence = open.writer.sequence();
            let pages = open.writer.pages();
            match open.writer.append(&views) {
                Ok(ranges) => {
                    self.appended(now, pages, size);
                    return Ok(Placed { sequence, ranges });
                }
                Err(error) => self.refused(error, &mut moved)?,
            }
        }
    }

    /// Decide what a refused flush does. `Ok` means the flush moves to the next
    /// segment; `Err` is its answer.
    fn refused(&mut self, error: SegmentError, moved: &mut bool) -> Result<(), Error> {
        let cause = match &error {
            SegmentError::Sync { .. } => RollCause::Failure,
            SegmentError::Exhausted { .. } => RollCause::Exhausted,
            SegmentError::Write { .. } | SegmentError::Encode { .. } => {
                self.stats.update(|stats| stats.failed_writes += 1);
                self.retire(RollCause::Failure);
                return Err(Error::from(error));
            }
            // Any other refusal of a gathered flush breaks an invariant of the
            // store, which checks every batch before it queues it: the requests
            // receive the error and the segment stays open.
            _ => return Err(Error::from(error)),
        };
        self.retire(cause);
        if std::mem::replace(moved, true) {
            return Err(Error::from(error));
        }
        Ok(())
    }

    /// Count an appended flush.
    fn appended(&mut self, now: u64, pages_before: u64, size: Appended) {
        let Some(open) = self.open.as_mut() else {
            return;
        };
        let (records, pages) = (open.writer.records(), open.writer.pages());
        if open.first_received_ms.is_none() && records > 0 {
            open.first_received_ms = Some(now);
        }
        self.counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(open.writer.sequence(), records);
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .open = Some(OpenHolding {
            sequence: open.writer.sequence(),
            bytes: open.writer.bytes(),
            first_received_ms: open.first_received_ms,
        });
        let count = |count: usize| u64::try_from(count).unwrap_or(u64::MAX);
        self.stats.update(|stats| {
            stats.requests += count(size.requests);
            stats.records += count(size.records);
            stats.bytes += count(size.bytes);
            stats.flushes += 1;
            stats.pages += pages.saturating_sub(pages_before);
            stats.largest_flush_records = stats.largest_flush_records.max(count(size.records));
        });
    }

    /// Close the open segment when it has reached its record, byte or page bound.
    fn roll_if_full(&mut self) {
        let Some(open) = self.open.as_ref() else {
            return;
        };
        if open.writer.records() >= self.segment_records {
            self.retire(RollCause::Records);
        } else if open.writer.bytes() >= self.segment_bytes {
            self.retire(RollCause::Bytes);
        } else if open.writer.pages() >= self.segment_pages {
            self.retire(RollCause::Pages);
        }
    }

    /// The open segment, created first when none is open.
    fn open_segment(&mut self) -> Result<&mut Open, Error> {
        if self.open.is_none() {
            let created = self.create_segment()?;
            self.open = Some(created);
        }
        self.open.as_mut().ok_or_else(|| {
            Error::new(
                "STORAGE_FAILURE",
                "the segment store has no open segment after creating one",
            )
        })
    }

    /// The next sequence: the clock's reading, or one past the highest sequence
    /// seen if that is more. A sequence is consumed when it is allocated.
    fn allocate(&mut self) -> Result<SegmentSequence, Error> {
        let floor = match self.highest {
            Some(highest) => highest.checked_add(1).ok_or_else(|| {
                Error::new("STORAGE_FAILURE", "the segment sequence space is exhausted")
            })?,
            None => 0,
        };
        let sequence = self.clock.now_ms().max(floor);
        self.highest = Some(sequence);
        Ok(SegmentSequence::new(sequence))
    }

    /// Create the next segment and hand its sync handle to the sync thread. A
    /// segment that cannot be created, or whose handle cannot be made, is not
    /// used.
    fn create_segment(&mut self) -> Result<Open, Error> {
        let sequence = self.allocate()?;
        let writer = (self.create)(&self.dir, sequence).map_err(|error| {
            tracing::warn!(sequence = %sequence, %error, "a segment could not be created");
            unusable(error)
        })?;
        let handle = match writer.sync_handle() {
            Ok(handle) => handle,
            Err(error) => {
                tracing::warn!(sequence = %sequence, %error, "a segment's sync handle could not be made");
                drop(self.close_now(writer, Some(RollCause::Failure)));
                return Err(unusable(error));
            }
        };
        if self
            .sync
            .send(SyncCommand::Replace(sequence, handle))
            .is_err()
        {
            drop(self.close_now(writer, Some(RollCause::Failure)));
            return Err(Error::new(
                "STORAGE_FAILURE",
                "the segment store's sync thread stopped",
            ));
        }
        let sidecar = match open_sidecar(&self.dir, sequence) {
            Ok(file) => Some(file),
            Err(error) => {
                tracing::warn!(sequence = %sequence, %error, "a segment's receipt sidecar could not be created");
                None
            }
        };
        Ok(Open {
            writer,
            sidecar,
            first_received_ms: None,
        })
    }
}

/// Append `entries` to the `sidecar` of `sequence` in one write, and return how many were left out, by cause.
///
/// A failed write can leave part of an entry behind, and a reader stops there. The sidecar then
/// takes no further entry, so every later batch of its segment is counted too.
pub(super) fn append_receipts(
    sequence: SegmentSequence,
    sidecar: &mut Option<impl Write>,
    entries: impl Iterator<Item = receipts::Entry>,
) -> Vec<(ReceiptFailureCause, u64)> {
    let Some(file) = sidecar.as_mut() else {
        return vec![(ReceiptFailureCause::NoSidecar, entries.map(|_| 1).sum())];
    };
    let (mut bytes, mut written, mut refused) = (Vec::new(), 0, 0);
    for entry in entries {
        match receipts::encode(&entry) {
            Ok(encoded) => {
                bytes.extend(encoded);
                written += 1;
            }
            Err(reason) => {
                refused += 1;
                tracing::warn!(%sequence, reason, "a batch's receipt was not recorded");
            }
        }
    }
    let mut unrecorded = vec![(ReceiptFailureCause::Encoding, refused)];
    if !bytes.is_empty()
        && let Err(error) = file.write_all(&bytes)
    {
        tracing::warn!(%sequence, %error, batches = written, "a segment's receipt sidecar could not be written and takes no further entry");
        *sidecar = None;
        unrecorded.push((ReceiptFailureCause::Write, written));
    }
    unrecorded
}

/// Create the sidecar of `sequence` in `dir` and write its header. The file is new: an existing
/// sidecar of the same sequence is an error, never reused.
fn open_sidecar(dir: &Path, sequence: SegmentSequence) -> std::io::Result<File> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.join(sequence.receipts_name()))?;
    std::io::Write::write_all(&mut file, &receipts::header())?;
    Ok(file)
}
