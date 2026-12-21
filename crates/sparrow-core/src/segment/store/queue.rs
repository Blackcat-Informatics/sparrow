// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The bounded queue between the appenders and the writer thread.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Condvar, Mutex, MutexGuard, PoisonError, mpsc},
    time::{Duration, Instant},
};

use super::{AppendReceipt, StoreBatch, StoreConfig};
use crate::{Error, segment::SegmentSequence};

/// The answer to a request.
pub(super) type Reply = Result<AppendReceipt, Error>;

/// One `append` call waiting for its flush.
#[derive(Debug)]
pub(super) struct Request {
    pub(super) batches: Vec<StoreBatch>,
    /// The records in the batches.
    pub(super) records: usize,
    /// The bytes in the batches.
    pub(super) bytes: usize,
    pub(super) reply: mpsc::Sender<Reply>,
}

impl Request {
    pub(super) fn new(batches: Vec<StoreBatch>, reply: mpsc::Sender<Reply>) -> Self {
        let records = batches.iter().map(StoreBatch::records).sum();
        let bytes = batches.iter().map(StoreBatch::len).sum();
        Self {
            batches,
            records,
            bytes,
            reply,
        }
    }
}

/// A message to the writer thread. Control messages are not held behind the
/// request bounds.
#[derive(Debug)]
pub(super) enum Control {
    /// A sync of this segment failed.
    SegmentFailed { sequence: SegmentSequence },
    /// Run the wake path now and answer when it is done.
    #[cfg(test)]
    Tick(mpsc::Sender<()>),
}

/// What the writer thread found when it woke.
#[derive(Debug)]
pub(super) struct Wake {
    pub(super) control: Vec<Control>,
    /// One flush: the oldest queued requests within the flush bounds.
    pub(super) requests: Vec<Request>,
    /// Admission has stopped.
    pub(super) closing: bool,
}

#[derive(Debug)]
struct State {
    admitting: bool,
    pending: VecDeque<Request>,
    pending_bytes: usize,
    /// The ticket the next appender takes. Appenders are admitted in ticket order.
    next_ticket: u64,
    /// The ticket that may be admitted now.
    serving: u64,
    /// Tickets whose appender gave up waiting before its turn; serving skips them.
    abandoned: BTreeSet<u64>,
    control: VecDeque<Control>,
    /// Why admission stopped when the writer thread ended abnormally; `None` for a shutdown.
    failure: Option<Error>,
}

/// The bounds of the queue and of one flush.
#[derive(Clone, Copy, Debug)]
struct Limits {
    requests: usize,
    bytes: usize,
    admit_wait: Duration,
    flush_records: usize,
    flush_bytes: usize,
}

/// The queue: a bounded list of requests in arrival order and an unbounded list
/// of control messages.
#[derive(Debug)]
pub(super) struct Queue {
    state: Mutex<State>,
    /// The writer thread waits here for work.
    work: Condvar,
    /// Appenders wait here for room and for their turn.
    space: Condvar,
    limits: Limits,
}

fn shutting_down() -> Error {
    Error::new("SHUTTING_DOWN", "the segment store is shutting down")
}

impl Queue {
    pub(super) fn new(config: &StoreConfig) -> Self {
        Self {
            state: Mutex::new(State {
                admitting: true,
                failure: None,
                pending: VecDeque::new(),
                pending_bytes: 0,
                next_ticket: 0,
                serving: 0,
                abandoned: BTreeSet::new(),
                control: VecDeque::new(),
            }),
            work: Condvar::new(),
            space: Condvar::new(),
            limits: Limits {
                requests: config.queue_requests,
                bytes: config.queue_bytes,
                admit_wait: config.admit_wait,
                flush_records: config.flush_records,
                flush_bytes: config.flush_bytes,
            },
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // The state is lists and counters changed in whole steps: a panic while the
        // lock is held cannot leave it inconsistent.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `request` may join the queue now. A request joins an empty queue
    /// whatever its size, so one larger than the byte bound waits for nothing but
    /// its turn.
    fn fits(&self, state: &State, request: &Request) -> bool {
        state.pending.len() < self.limits.requests
            && (state.pending.is_empty()
                || state
                    .pending_bytes
                    .checked_add(request.bytes)
                    .is_some_and(|total| total <= self.limits.bytes))
    }

    /// Queue `request`, waiting up to the admission wait for room and for the
    /// requests that arrived first.
    ///
    /// # Errors
    /// `SHUTTING_DOWN` when admission has stopped, also for a request that was
    /// waiting when it stopped. A retryable `RESOURCE_LIMIT` when the wait ends
    /// first; nothing of the request is queued.
    pub(super) fn admit(&self, request: Request) -> Result<(), Error> {
        let deadline = Instant::now().checked_add(self.limits.admit_wait);
        let mut state = self.lock();
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        loop {
            if !state.admitting {
                Self::give_up(&mut state, ticket);
                return Err(state.failure.clone().unwrap_or_else(shutting_down));
            }
            if state.serving == ticket && self.fits(&state, &request) {
                break;
            }
            let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            if left.is_some_and(|left| left.is_zero()) {
                Self::give_up(&mut state, ticket);
                drop(state);
                self.space.notify_all();
                return Err(Error::new(
                    "RESOURCE_LIMIT",
                    format!(
                        "the segment store's queue stayed full for {} ms; retry the request",
                        self.limits.admit_wait.as_millis()
                    ),
                ));
            }
            state = match left {
                Some(left) => {
                    self.space
                        .wait_timeout(state, left)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
                None => self
                    .space
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner),
            };
        }
        state.pending_bytes += request.bytes;
        state.pending.push_back(request);
        Self::advance(&mut state, ticket);
        drop(state);
        self.work.notify_one();
        self.space.notify_all();
        Ok(())
    }

    /// Move `serving` past the served `ticket` and past every abandoned ticket after it.
    fn advance(state: &mut State, ticket: u64) {
        debug_assert_eq!(state.serving, ticket);
        state.serving += 1;
        while state.abandoned.remove(&state.serving) {
            state.serving += 1;
        }
    }

    /// Leave the line: the tickets behind `ticket` are served without it.
    fn give_up(state: &mut State, ticket: u64) {
        if state.serving == ticket {
            Self::advance(state, ticket);
        } else {
            state.abandoned.insert(ticket);
        }
    }

    /// Send a control message to the writer thread.
    pub(super) fn send(&self, control: Control) {
        self.lock().control.push_back(control);
        self.work.notify_one();
    }

    /// Wait for a request, a control message, the end of admission or `timeout`,
    /// and return what is there. A timeout of `None` waits without limit.
    pub(super) fn wait(&self, timeout: Option<Duration>) -> Wake {
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let mut state = self.lock();
        while state.admitting && state.control.is_empty() && state.pending.is_empty() {
            state = match deadline {
                None => self
                    .work
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    self.work
                        .wait_timeout(state, left)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
            };
        }
        let control = state.control.drain(..).collect();
        let requests = self.gather(&mut state);
        let closing = !state.admitting;
        drop(state);
        if !requests.is_empty() {
            self.space.notify_all();
        }
        Wake {
            control,
            requests,
            closing,
        }
    }

    /// Take the oldest requests that fit one flush. A request larger than the
    /// flush bounds is a flush of its own.
    fn gather(&self, state: &mut State) -> Vec<Request> {
        let mut taken = Vec::new();
        let (mut records, mut bytes) = (0_usize, 0_usize);
        while let Some(next) = state.pending.front() {
            let records_after = records.saturating_add(next.records);
            let bytes_after = bytes.saturating_add(next.bytes);
            let fits = records_after <= self.limits.flush_records
                && bytes_after <= self.limits.flush_bytes;
            if !taken.is_empty() && !fits {
                break;
            }
            let Some(request) = state.pending.pop_front() else {
                break;
            };
            state.pending_bytes = state.pending_bytes.saturating_sub(request.bytes);
            (records, bytes) = (records_after, bytes_after);
            taken.push(request);
        }
        taken
    }

    /// Stop admission. Waiting appenders return `SHUTTING_DOWN`; the requests
    /// already queued stay for the writer thread to append.
    pub(super) fn stop_admission(&self) {
        self.lock().admitting = false;
        self.work.notify_all();
        self.space.notify_all();
    }

    /// Stop admission after the writer thread ended abnormally, and answer every queued request
    /// with `error`. Later appends fail with `error` too, not with `SHUTTING_DOWN`, which
    /// names a shutdown that was requested.
    pub(super) fn fail_pending(&self, error: &Error) {
        let mut state = self.lock();
        state.admitting = false;
        state.failure = Some(error.clone());
        let failed: Vec<Request> = state.pending.drain(..).collect();
        state.pending_bytes = 0;
        drop(state);
        self.space.notify_all();
        for request in failed {
            // The appender may have given up; there is no one to tell.
            let _ = request.reply.send(Err(error.clone()));
        }
    }

    /// The requests queued now.
    #[cfg(test)]
    pub(super) fn queued(&self) -> usize {
        self.lock().pending.len()
    }

    /// Whether the queue still admits requests.
    #[cfg(test)]
    pub(super) fn admitting(&self) -> bool {
        self.lock().admitting
    }
}
