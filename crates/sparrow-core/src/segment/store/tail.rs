// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The live tail: each flush the store appends is handed to the subscribers that
//! follow it.
//!
//! A subscriber holds at most its capacity in records and [`SUBSCRIBER_HELD_BYTES`] in
//! record bytes. When it falls behind, the oldest flushes are dropped and the count of dropped records is delivered in-band,
//! as a [`Delivery::Gap`] before the flushes that remain. The writer never waits
//! for a subscriber: publishing takes each subscriber's lock only to append.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Condvar, Mutex, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

use super::StoreBatch;
use crate::{
    Error,
    format::Format,
    segment::{Ordinal, SegmentSequence, SegmentSource},
};

/// One record of a flush, as a subscriber receives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TailRecord {
    /// The record's ordinal in its segment.
    pub ordinal: Ordinal,
    /// The source the record was received from.
    pub source: SegmentSource,
    /// The format of the record.
    pub format: Format,
    /// The receipt time in Unix milliseconds.
    pub received_at_ms: u64,
    /// The record's bytes, exactly as accepted.
    pub bytes: Vec<u8>,
}

/// One flush the store appended: its records, in ordinal order, in one segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TailFlush {
    /// The segment the flush was appended to.
    pub sequence: SegmentSequence,
    /// The records of the flush.
    pub records: Vec<TailRecord>,
}

/// What a subscriber receives, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// An appended flush.
    Flush(Arc<TailFlush>),
    /// Records dropped since the last delivery, because the subscriber fell behind.
    /// They are older than every flush delivered after this gap.
    Gap {
        /// The records dropped.
        dropped: u64,
    },
}

/// The most record bytes one subscriber holds. It is the default bound on the record
/// bytes in the writer's queue, so a subscriber that has stopped reading never holds more
/// than the store admits in flight. A flush with more bytes than this drops itself.
pub const SUBSCRIBER_HELD_BYTES: usize = 64 * 1024 * 1024;

/// The state one subscriber shares with the publisher.
#[derive(Debug)]
struct Shared {
    capacity: usize,
    /// Told each record the subscriber drops, when the subscriber is counted.
    lost: Option<Arc<AtomicU64>>,
    state: Mutex<State>,
    ready: Condvar,
}

/// One flush in a subscriber's queue, with the record bytes it holds.
#[derive(Debug)]
struct Queued {
    flush: Arc<TailFlush>,
    bytes: usize,
}

#[derive(Debug, Default)]
struct State {
    queue: VecDeque<Queued>,
    /// The records held in `queue`.
    held: usize,
    /// The record bytes held in `queue`.
    held_bytes: usize,
    /// The records dropped and not yet delivered as a gap.
    dropped: u64,
    /// Set when the store has shut down: no more flushes will arrive.
    closed: bool,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Add `records` to the counter of lost records, if the subscriber has one, as they
    /// are dropped, and return them as a count.
    fn count_lost(&self, records: usize) -> u64 {
        let records = u64::try_from(records).unwrap_or(u64::MAX);
        if let Some(lost) = &self.lost {
            lost.fetch_add(records, Ordering::Relaxed);
        }
        records
    }

    /// Queue one flush, dropping the oldest flushes until it fits within the capacity
    /// in records and [`SUBSCRIBER_HELD_BYTES`] in bytes. A flush larger than either
    /// bound drops everything held and itself.
    fn offer(&self, flush: &Arc<TailFlush>, bytes: usize) {
        let count = flush.records.len();
        let mut state = self.lock();
        if state.closed {
            return;
        }
        if count > self.capacity || bytes > SUBSCRIBER_HELD_BYTES {
            let lost = state.held + count;
            state.queue.clear();
            state.held = 0;
            state.held_bytes = 0;
            state.dropped += self.count_lost(lost);
            self.ready.notify_one();
            return;
        }
        while state.held + count > self.capacity || state.held_bytes + bytes > SUBSCRIBER_HELD_BYTES
        {
            let Some(oldest) = state.queue.pop_front() else {
                // INVARIANT: `held` and `held_bytes` are the sums over the queued
                // flushes, so an empty queue holds nothing and, as the flush fits each
                // bound alone, the loop's condition cannot hold.
                break;
            };
            let lost = oldest.flush.records.len();
            state.held -= lost;
            state.held_bytes -= oldest.bytes;
            state.dropped += self.count_lost(lost);
        }
        state.queue.push_back(Queued {
            flush: Arc::clone(flush),
            bytes,
        });
        state.held += count;
        state.held_bytes += bytes;
        self.ready.notify_one();
    }

    fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        self.ready.notify_all();
    }

    /// End the subscription at once: what it holds is discarded and nothing more is queued.
    fn cancel(&self) {
        let mut state = self.lock();
        state.closed = true;
        state.queue.clear();
        state.held = 0;
        state.held_bytes = 0;
        state.dropped = 0;
        self.ready.notify_all();
    }
}

/// A subscription to the live tail of a store.
///
/// Dropping it unsubscribes; the store stops offering it flushes.
#[derive(Debug)]
pub struct Subscription {
    shared: Arc<Shared>,
}

impl Subscription {
    /// Wait for the next delivery.
    ///
    /// Returns `None` once the store has shut down and every flush it appended
    /// before then has been delivered.
    #[must_use]
    pub fn recv(&self) -> Option<Delivery> {
        let mut state = self.shared.lock();
        loop {
            if state.dropped > 0 {
                let dropped = std::mem::take(&mut state.dropped);
                return Some(Delivery::Gap { dropped });
            }
            if let Some(queued) = state.queue.pop_front() {
                state.held -= queued.flush.records.len();
                state.held_bytes -= queued.bytes;
                return Some(Delivery::Flush(queued.flush));
            }
            if state.closed {
                return None;
            }
            state = self
                .shared
                .ready
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// End the subscription from another thread.
    ///
    /// The flushes and gap it holds are discarded, the store stops queueing for it, and
    /// a thread waiting in [`Subscription::recv`] returns `None` at once. A closed
    /// subscription stays closed.
    pub fn close(&self) {
        self.shared.cancel();
    }
}

/// The records of a flush, built from each batch and the ordinal its first record
/// received, sorted by ordinal. The writer groups a flush's batches by source and
/// format, so the batches arrive in request order and their ordinals do not.
pub(super) fn records_in_order(
    batches: &[(&StoreBatch, u64)],
    received_at_ms: u64,
) -> Vec<TailRecord> {
    let mut records = Vec::new();
    for &(batch, first) in batches {
        let mut start = 0;
        for (index, &end) in batch.ends.iter().enumerate() {
            records.push(TailRecord {
                ordinal: Ordinal::new(first + index as u64),
                source: batch.source.clone(),
                format: batch.format,
                received_at_ms,
                bytes: batch.bytes[start..end].to_vec(),
            });
            start = end;
        }
    }
    records.sort_by_key(|record| record.ordinal.get());
    records
}

/// The publisher side: the subscribers of one store.
#[derive(Debug, Default)]
pub(super) struct Tail {
    inner: Mutex<TailState>,
}

#[derive(Debug, Default)]
struct TailState {
    subscribers: Vec<Weak<Shared>>,
    closed: bool,
}

impl Tail {
    /// Subscribe with room for `capacity` records.
    ///
    /// # Errors
    /// Returns `INVALID_ARGUMENT` when `capacity` is zero.
    pub(super) fn subscribe(&self, capacity: usize) -> Result<Subscription, Error> {
        self.open(capacity, None)
    }

    /// Subscribe with room for `capacity` records, adding every record the subscriber
    /// drops to `lost` at the moment it is dropped, whether or not the subscriber ever
    /// takes the gap.
    ///
    /// # Errors
    /// Returns `INVALID_ARGUMENT` when `capacity` is zero.
    pub(super) fn subscribe_counting(
        &self,
        capacity: usize,
        lost: Arc<AtomicU64>,
    ) -> Result<Subscription, Error> {
        self.open(capacity, Some(lost))
    }

    fn open(&self, capacity: usize, lost: Option<Arc<AtomicU64>>) -> Result<Subscription, Error> {
        if capacity == 0 {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a subscription needs room for at least one record",
            ));
        }
        let shared = Arc::new(Shared {
            capacity,
            lost,
            state: Mutex::new(State::default()),
            ready: Condvar::new(),
        });
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.closed {
            shared.close();
        } else {
            inner.subscribers.push(Arc::downgrade(&shared));
        }
        Ok(Subscription { shared })
    }

    /// Whether any subscriber is still subscribed. Flushes are only copied for
    /// publication when someone is listening.
    pub(super) fn has_subscribers(&self) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.subscribers.retain(|sub| sub.strong_count() > 0);
        !inner.subscribers.is_empty()
    }

    /// Offer a flush to every live subscriber, and forget the ones dropped.
    pub(super) fn publish(&self, flush: TailFlush) {
        let bytes: usize = flush.records.iter().map(|record| record.bytes.len()).sum();
        let flush = Arc::new(flush);
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.subscribers.retain(|sub| match sub.upgrade() {
            Some(shared) => {
                shared.offer(&flush, bytes);
                true
            }
            None => false,
        });
    }

    /// Close every subscription: no flush follows, and each receives `None` once
    /// it has drained what it holds.
    pub(super) fn close(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.closed = true;
        for sub in inner.subscribers.drain(..) {
            if let Some(shared) = sub.upgrade() {
                shared.close();
            }
        }
    }
}
