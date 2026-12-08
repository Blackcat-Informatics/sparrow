// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The seal thread: it closes each rolled segment, so the writer thread does not
//! wait for a segment's fsync or for a sync in flight.
//!
//! The writer hands over a segment when it rolls it. The seal thread closes the
//! segment, which syncs it and waits for any sync in flight, and counts the outcome.
//! It seals the segments in the order they were rolled. So a segment's seal is never
//! overtaken by a later one, and a failed seal is named in the counters and the log.

use std::{
    any::Any,
    panic::{self, AssertUnwindSafe},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, mpsc::Receiver},
    time::{Duration, Instant},
};

use super::{
    catalog::{Catalog, Durability},
    flush::CloseResult,
    stats::{RollCause, SharedStats},
};
use crate::segment::{SegmentError, SegmentSequence, SegmentWriter};

/// The most rolled segments awaiting their seal at once. The writer thread waits
/// before it rolls another, so intake waits behind the queue's bounds.
pub(super) const MAX_PENDING_SEALS: usize = 2;

/// A rolled segment and the cause of its roll, handed to the seal thread.
#[derive(Debug)]
pub(super) struct Seal {
    pub(super) writer: SegmentWriter,
    pub(super) cause: RollCause,
}

/// The number of rolled segments that await their seal.
#[derive(Debug, Default)]
pub(super) struct Gate {
    pending: Mutex<usize>,
    changed: Condvar,
}

impl Gate {
    fn lock(&self) -> MutexGuard<'_, usize> {
        // The count is one number: a panic while the lock is held cannot leave it
        // inconsistent.
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait until fewer than [`MAX_PENDING_SEALS`] segments are pending, then count one
    /// more. The writer thread calls this before it hands a segment over.
    pub(super) fn admit(&self) {
        let mut pending = self.lock();
        while *pending >= MAX_PENDING_SEALS {
            pending = self
                .changed
                .wait(pending)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *pending += 1;
    }

    /// Count one admitted segment as sealed, or as not handed over.
    pub(super) fn settle(&self) {
        // INVARIANT: every call follows an `admit` that counted the segment.
        *self.lock() -= 1;
        // The writer thread and a test waiting for the seals both wait on this.
        self.changed.notify_all();
    }

    /// Wait until no segment awaits its seal.
    #[cfg(test)]
    pub(super) fn idle(&self) {
        let mut pending = self.lock();
        while *pending > 0 {
            pending = self
                .changed
                .wait(pending)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// Seal each segment in the order it was rolled, until the writer thread drops the
/// sending end of the channel.
///
/// A panic while a segment closes is caught, so the thread goes on to the next
/// segment and every admitted segment is settled. The panicking segment is counted
/// by [`finish_panicked`].
pub(super) fn run(
    seals: Receiver<Seal>,
    stats: Arc<SharedStats>,
    gate: Arc<Gate>,
    catalog: Arc<Mutex<Catalog>>,
) {
    for Seal { writer, cause } in seals {
        let began = Instant::now();
        let sequence = writer.sequence();
        let written = writer.records();
        let closed = panic::catch_unwind(AssertUnwindSafe(|| {
            drop(finish(
                writer.close(),
                Some(cause),
                began.elapsed(),
                &stats,
                &catalog,
            ));
        }));
        if let Err(panic) = closed {
            finish_panicked(
                sequence,
                written,
                cause,
                began.elapsed(),
                &stats,
                panic.as_ref(),
            );
        }
        gate.settle();
    }
}

/// Count a segment whose close panicked. The close returned no report, so the segment
/// is counted as a failed sync with every record it wrote of unknown durability: the
/// close could not establish that any of them were synced. The panic is logged.
fn finish_panicked(
    sequence: SegmentSequence,
    written: u64,
    cause: RollCause,
    took: Duration,
    stats: &SharedStats,
    panic: &(dyn Any + Send),
) {
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a non-string panic payload");
    tracing::error!(
        sequence = %sequence,
        written_records = written,
        unknown_durability_records = written,
        panic = message,
        "the segment's close panicked on the seal thread"
    );
    stats.update(|stats| {
        stats.unknown_durability_records += written;
        stats.failed_syncs += 1;
        stats.rolls.count(cause);
        stats.roll_time += took;
    });
}

/// Count the outcome of a segment's close. A roll is timed and counted by its cause.
/// A failed sync is counted as a failed sync and its records of unknown durability
/// are counted, and it is logged; it is not retried.
pub(super) fn finish(
    result: CloseResult,
    cause: Option<RollCause>,
    took: Duration,
    stats: &SharedStats,
    catalog: &Mutex<Catalog>,
) -> CloseResult {
    let (written, covered) = match &result {
        Ok(closed) => (closed.records, closed.records),
        Err(failure) => (failure.written.records, failure.covered.records),
    };
    let unknown = written.saturating_sub(covered);
    let failed_sync = result
        .as_ref()
        .err()
        .is_some_and(|failure| matches!(failure.error, SegmentError::Sync { .. }))
        || covered < written;
    if let Err(failure) = &result {
        let outcome = if matches!(failure.error, SegmentError::Sync { .. }) {
            "with a failed sync"
        } else {
            "after a failed write"
        };
        tracing::error!(
            sequence = %failure.written.sequence,
            written_records = written,
            covered_records = covered,
            covered_bytes = failure.covered.bytes,
            unknown_durability_records = unknown,
            error = %failure.error,
            "the segment closed {}",
            outcome
        );
    }
    // The catalogue is updated before the counters: if recording panics, the segment is
    // counted once, by the panic handler, rather than counted here and again there.
    // A clean close is recorded from its close report. A failed close is recorded from
    // its file. When the close's own sync failed, the segment's durability is unknown:
    // the file is not synced again, since a failed fsync leaves nothing a later sync can
    // confirm. Otherwise the file is synced first. A file that cannot be read, or whose
    // sync fails, is not recorded, and the next open reads it again.
    {
        let mut catalog = catalog.lock().unwrap_or_else(PoisonError::into_inner);
        match &result {
            Ok(closed) => catalog.record(closed),
            Err(failure) => {
                let durability = if failed_sync {
                    Durability::Unknown
                } else {
                    Durability::Known
                };
                if let Err(error) =
                    catalog.add_from_file(failure.written.sequence, durability, false)
                {
                    tracing::error!(%error, "a failed close could not be recorded from its file");
                }
            }
        }
        if let Err(error) = catalog.save() {
            tracing::error!(%error, "a closed segment could not be recorded in the state file");
        }
    }
    stats.update(|stats| {
        stats.unknown_durability_records += unknown;
        stats.failed_syncs += u64::from(failed_sync);
        if let Some(cause) = cause {
            stats.rolls.count(cause);
            stats.roll_time += took;
        }
    });
    result
}
