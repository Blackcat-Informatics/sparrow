// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The outcome of closing a rolled segment: the writer thread closes a segment itself
//! and counts the result here.
//!
//! A writer holds an encoder that is not [`Send`], so the thread that built a writer
//! closes it. The writer thread waits for the segment's fsync at a roll, and the roll
//! time counts that wait.

use std::{
    any::Any,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use super::{
    catalog::{Catalog, Durability},
    flush::CloseResult,
    stats::{RollCause, SharedStats},
};
use crate::segment::{SegmentError, SegmentSequence};

/// Count a segment whose close panicked. The close returned no report, so the segment
/// is counted as a failed sync with every record it wrote of unknown durability: the
/// close could not establish that any of them were synced. The panic is logged.
pub(super) fn finish_panicked(
    sequence: SegmentSequence,
    written: u64,
    cause: Option<RollCause>,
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
        "the segment's close panicked on the writer thread"
    );
    stats.update(|stats| {
        stats.unknown_durability_records += written;
        stats.failed_syncs += 1;
        if let Some(cause) = cause {
            stats.rolls.count(cause);
            stats.roll_time += took;
        }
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
