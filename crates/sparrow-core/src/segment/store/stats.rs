// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The store's counters.

use std::{sync::Mutex, sync::PoisonError, time::Duration};

use crate::segment::SegmentSequence;

/// Why the writer thread closed a segment before shutdown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RollCause {
    /// The segment reached its record bound.
    Records,
    /// The segment reached its byte bound.
    Bytes,
    /// The segment reached its page bound.
    Pages,
    /// The segment reached its age bound.
    Age,
    /// A segment counter would pass its range.
    Exhausted,
    /// A write, an encoding or a sync failed, or the segment could not be used.
    Failure,
}

/// Segments closed before shutdown, by cause.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RollCounts {
    /// Segments closed at the record bound.
    pub records: u64,
    /// Segments closed at the byte bound.
    pub bytes: u64,
    /// Segments closed at the page bound.
    pub pages: u64,
    /// Segments closed at the age bound.
    pub age: u64,
    /// Segments closed because a segment counter would pass its range.
    pub exhausted: u64,
    /// Segments closed after a failure, or abandoned because they could not be
    /// used.
    pub failure: u64,
}

impl RollCounts {
    pub(super) fn count(&mut self, cause: RollCause) {
        let counter = match cause {
            RollCause::Records => &mut self.records,
            RollCause::Bytes => &mut self.bytes,
            RollCause::Pages => &mut self.pages,
            RollCause::Age => &mut self.age,
            RollCause::Exhausted => &mut self.exhausted,
            RollCause::Failure => &mut self.failure,
        };
        *counter += 1;
    }
}

/// Why the receipt of an accepted batch is not in its segment's sidecar.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiptFailureCause {
    /// The segment has no sidecar that takes entries: it could not be created, or an earlier
    /// write to it failed.
    NoSidecar,
    /// The batch's identity could not be encoded.
    Encoding,
    /// The write to the sidecar failed.
    Write,
}

impl ReceiptFailureCause {
    /// The cause as the daemon's status names it.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NoSidecar => "no_sidecar",
            Self::Encoding => "encoding",
            Self::Write => "write",
        }
    }
}

/// The latest flush that left a receipt out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiptFailure {
    /// The segment that holds the batch.
    pub sequence: SegmentSequence,
    /// The receipt time of the flush, in Unix milliseconds.
    pub received_at_ms: u64,
    /// Why the receipt was left out.
    pub cause: ReceiptFailureCause,
}

/// A snapshot of the store's counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreStats {
    /// Requests appended and answered with a receipt.
    pub requests: u64,
    /// Records appended.
    pub records: u64,
    /// Bytes of the records appended, without the segment's own framing.
    pub bytes: u64,
    /// Flushes appended.
    pub flushes: u64,
    /// Pages written.
    pub pages: u64,
    /// The most records in one flush.
    pub largest_flush_records: u64,
    /// Segments closed before shutdown, by cause.
    pub rolls: RollCounts,
    /// The time the writer thread spent closing segments that rolled, fsync included.
    pub roll_time: Duration,
    /// Syncs the sync thread ran.
    pub syncs: u64,
    /// The time spent in those syncs.
    pub sync_time: Duration,
    /// Requests refused before any write because a record was over the record
    /// bound. Each such request is counted once, however many of its records are
    /// over the bound, and none of its records is stored.
    pub refused_over_limit: u64,
    /// Requests refused with a retryable `RESOURCE_LIMIT` because the queue
    /// stayed full for the whole admission wait. None of their records is stored.
    pub refused_overloaded: u64,
    /// Requests refused with a retryable error because free space is under the floor or the byte
    /// budget has no room for them. None of their records is stored.
    pub refused_pressure: u64,
    /// Segments failed by a write or an encoding.
    pub failed_writes: u64,
    /// Segments whose close report names a sync failure or covers fewer records
    /// than the segment wrote.
    pub failed_syncs: u64,
    /// Records acknowledged and not covered by a successful sync of a segment
    /// that failed. A segment is counted once, when it closes.
    pub unknown_durability_records: u64,
    /// Accepted batches with an identity whose receipt is not known to be in the sidecar of
    /// their segment. A lookup can miss such a batch although its records are stored. A failed
    /// write counts every batch in it, so the number is an upper bound.
    pub unrecorded_receipts: u64,
    /// The latest failure counted in `unrecorded_receipts`.
    pub last_receipt_failure: Option<ReceiptFailure>,
}

/// The counters the store's threads update and the store reads.
#[derive(Debug, Default)]
pub(super) struct SharedStats(Mutex<StoreStats>);

impl SharedStats {
    /// Change the counters.
    pub(super) fn update(&self, change: impl FnOnce(&mut StoreStats)) {
        // The counters are plain integers: a panic while the lock is held cannot
        // leave them inconsistent.
        change(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// The counters now.
    pub(super) fn snapshot(&self) -> StoreStats {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
