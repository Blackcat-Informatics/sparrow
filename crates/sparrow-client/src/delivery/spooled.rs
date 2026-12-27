// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Independent disk intake and network replay. The admission mutex never owns file I/O.

use super::*;
use crate::{DeliveryMode, Durability, spool::Log};
use tokio::sync::oneshot;

/// The two workers signal through the fence's predicate and wait channels only
/// after releasing their reference to the journal. These fields own no disk handles.
pub(super) struct Completion {
    state: Arc<Mutex<State>>,
    changed: Arc<Condvar>,
    async_changed: Arc<tokio::sync::Notify>,
    room: Arc<tokio::sync::Notify>,
}

impl Completion {
    pub(super) fn new(shared: &Shared) -> Option<Self> {
        shared.spool.as_ref().map(|_| Self {
            state: shared.state.clone(),
            changed: shared.changed.clone(),
            async_changed: shared.async_changed.clone(),
            room: shared.intake_room.clone(),
        })
    }
    pub(super) fn release(self) {
        if let Ok(mut state) = self.state.lock() {
            state.released_workers += 1;
        }
        self.changed.notify_all();
        self.async_changed.notify_one();
        self.room.notify_waiters();
    }
    pub(super) fn both_released(state: &State) -> bool {
        state.released_workers == 2
    }
}

struct Offer {
    disk: u64,
    event: ProducerEvent,
    bytes: usize,
    token: Vec<u8>,
    ack: Option<oneshot::Sender<()>>,
}

fn reserve(bytes: usize, token: usize) -> u64 {
    (bytes + token + 128) as u64
}

/// Work the intake worker does before it writes anything: the hook `Delivery::start_with`
/// supplies, then the scan of the unconfirmed backlog.
pub(super) type Recovery = Box<dyn FnOnce() + Send>;

/// Why an offer cannot be admitted.
enum Denied {
    Refusal(Refusal),
    /// The events held while the spool recovers reached this many spool bytes.
    HeldFull(u64),
    Failed(Arc<Error>),
}

impl From<Refusal> for Denied {
    fn from(reason: Refusal) -> Self {
        Self::Refusal(reason)
    }
}

impl Delivery {
    pub(super) fn refuse(&self, reason: Refusal) -> Admission {
        let shared = &self.shared;
        shared.bump(&shared.refusals[reason as usize]);
        if matches!(shared.config.mode, DeliveryMode::LosslessConfirmed(_)) {
            Admission::Refused { reason }
        } else {
            let drop = if reason == Refusal::SpoolFull {
                DropReason::SpoolFull
            } else {
                reason.drop_reason()
            };
            shared.reject(drop, None)
        }
    }

    /// Reserve room for `offer`. The sequence is `None` while the spool recovers: the event
    /// is held in order and sequenced behind the recovered backlog.
    fn permit(
        &self,
        offer: &Offer,
        exact: bool,
    ) -> Result<(std::sync::MutexGuard<'_, State>, Option<u64>), Denied> {
        let shared = &self.shared;
        let config = shared.config.mode.spool().ok_or(Refusal::Invalid)?;
        let state = shared.state.lock().map_err(|_| Refusal::SpoolFailed)?;
        if let Some(cause) = &state.failure {
            return Err(Denied::Failed(cause.clone()));
        }
        if shared.exhausted.load(Ordering::Acquire) {
            return Err(Refusal::SpoolFailed.into());
        }
        if state.closing || shared.aborted.load(Ordering::Acquire) {
            return Err(Refusal::Closed.into());
        }
        if state.recovering {
            // The spool's own usage is unknown until the scan ends, so the held events are
            // bounded by the whole budget. The scan's end refuses what then no longer fits.
            if offer.disk > config.max_bytes.saturating_sub(state.reserved_disk) {
                return Err(Denied::HeldFull(config.max_bytes));
            }
            return Ok((state, None));
        }
        let used = state.spool.as_ref().ok_or(Refusal::SpoolFailed)?.bytes;
        let free = config.max_bytes.saturating_sub(used);
        if offer.disk > free {
            return Err(Refusal::SpoolFull.into());
        }
        if offer.disk > free.saturating_sub(state.reserved_disk) {
            return Err(if exact {
                Refusal::Busy
            } else {
                Refusal::SpoolFull
            }
            .into());
        }
        if state.count >= shared.config.max_queued_events
            || offer.bytes + offer.token.len()
                > shared.config.max_queued_bytes.saturating_sub(state.bytes)
        {
            return Err(Refusal::Busy.into());
        }
        let sequence = state.sequence.checked_add(1).ok_or(Refusal::SpoolFailed)?;
        Ok((state, Some(sequence)))
    }

    fn enqueue(
        &self,
        mut state: std::sync::MutexGuard<'_, State>,
        sequence: Option<u64>,
        mut input: Offer,
    ) {
        if let Some(sequence) = sequence {
            input.event.sequence = sequence;
            state.sequence = sequence;
            state.admitted_sequence = sequence;
        }
        state.admitted += 1;
        state.bytes += input.bytes + input.token.len();
        state.count += 1;
        state.reserved_disk += input.disk;
        state.queue.push_back(Queued {
            disk: input.disk,
            event: input.event,
            bytes: input.bytes,
            at: Instant::now(),
            token: input.token,
            ack: input.ack,
        });
        drop(state);
        self.shared.intake_work.notify_one();
    }

    /// Offer `event` to the spool. With `own`, a line of this crate, a refusal because the producer
    /// is closed is not counted.
    pub(super) fn spool_offer(&self, event: ProducerEvent, own: bool) -> Admission {
        self.shared.bump(&self.shared.offered);
        let Ok(bytes) = event.admission_bytes() else {
            return self.refuse(Refusal::Invalid);
        };
        let mut offer = Offer {
            disk: reserve(bytes, 0),
            event,
            bytes,
            token: Vec::new(),
            ack: None,
        };
        let mut admission = self.permit(&offer, false);
        if matches!(admission, Err(Denied::Refusal(Refusal::SpoolFull)))
            && matches!(self.shared.config.mode, DeliveryMode::LossySpooled(_))
        {
            offer.disk = Log::frame_bytes(&offer.event, &[]);
            admission = self.permit(&offer, true);
        }
        match admission {
            Ok((state, sequence)) => {
                self.enqueue(state, sequence, offer);
                Admission::Queued { sequence }
            }
            Err(Denied::Refusal(Refusal::Closed)) if own => Admission::Dropped {
                reason: DropReason::Closed,
                sequence: None,
            },
            Err(Denied::Refusal(reason)) => self.refuse(reason),
            Err(Denied::HeldFull(_)) => self.refuse(Refusal::SpoolFull),
            Err(Denied::Failed(_)) => self.refuse(Refusal::SpoolFailed),
        }
    }

    /// Append and synchronize an event on the local spool, independently of remote delivery.
    /// While the spool recovers the event is held instead and the call returns
    /// [`Emitted::Queued`] at once.
    pub async fn send(&self, event: ProducerEvent) -> Result<Emitted, SendError> {
        self.send_with_token(event, &[]).await
    }

    /// Confirm local disk ownership of the event and its opaque application cursor together.
    /// Cancellation after memory admission leaves the accepted operation running.
    /// While the spool recovers the event and cursor are held instead and the call returns
    /// [`Emitted::Queued`] at once.
    pub async fn send_with_token(
        &self,
        event: ProducerEvent,
        token: &[u8],
    ) -> Result<Emitted, SendError> {
        self.confirmed_offer(event, token, false).await
    }

    /// Wait for bounded intake room in lossy spooled mode. A synchronized event returns
    /// its receipt. Only an actual full on-disk segment budget drops valid input and
    /// returns `Ok(None)`. Setup, closed admission and storage failures remain errors.
    /// While the spool recovers the event is held and the call returns [`Emitted::Queued`].
    pub async fn offer_spooled(&self, event: ProducerEvent) -> Result<Option<Emitted>, SendError> {
        match self.confirmed_offer(event, &[], true).await {
            Ok(receipt) => Ok(Some(receipt)),
            Err(SendError::Refused {
                reason: Refusal::SpoolFull,
                ..
            }) => {
                self.shared.reject(DropReason::SpoolFull, None);
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    async fn confirmed_offer(
        &self,
        event: ProducerEvent,
        token: &[u8],
        backpressure: bool,
    ) -> Result<Emitted, SendError> {
        let refused = |reason, event| {
            self.shared.bump(&self.shared.refusals[reason as usize]);
            Err(SendError::Refused {
                reason,
                event: Box::new(event),
            })
        };
        // A disk confirmation API cannot offer an event on a disk-free handle.
        if self.shared.config.disk_free() {
            return refused(Refusal::Invalid, event);
        }
        self.shared.bump(&self.shared.offered);
        let Ok(bytes) = event.admission_bytes() else {
            return refused(Refusal::Invalid, event);
        };
        let Some(config) = self.shared.config.mode.spool() else {
            return refused(Refusal::Invalid, event);
        };
        if token.len() > 256
            || backpressure && !matches!(self.shared.config.mode, DeliveryMode::LossySpooled(_))
        {
            return refused(Refusal::Invalid, event);
        }
        if bytes + token.len() > self.shared.config.max_queued_bytes {
            return refused(Refusal::Invalid, event);
        }
        let deadline = tokio::time::Instant::now() + config.max_wait;
        let (tx, rx) = oneshot::channel();
        let mut offer = Offer {
            disk: if backpressure {
                Log::frame_bytes(&event, token)
            } else {
                reserve(bytes, token.len())
            },
            event,
            bytes,
            token: token.to_owned(),
            ack: Some(tx),
        };
        let sequence = loop {
            let room = self.shared.intake_room.notified();
            tokio::pin!(room);
            room.as_mut().enable();
            let reason = match self.permit(&offer, backpressure) {
                Ok((state, Some(seq))) => {
                    self.enqueue(state, Some(seq), offer);
                    break seq;
                }
                Ok((state, None)) => {
                    // Nothing waits on a held event: recovery has not told where it goes.
                    offer.ack = None;
                    self.enqueue(state, None, offer);
                    return Ok(Emitted::Queued);
                }
                Err(Denied::Refusal(reason)) => reason,
                Err(Denied::HeldFull(bound)) => {
                    self.shared
                        .bump(&self.shared.refusals[Refusal::SpoolFull as usize]);
                    return Err(SendError::RecoveryQueueFull {
                        bound,
                        event: Box::new(offer.event),
                    });
                }
                Err(Denied::Failed(cause)) => {
                    self.shared
                        .bump(&self.shared.refusals[Refusal::SpoolFailed as usize]);
                    return Err(SendError::Failed {
                        cause,
                        event: Box::new(offer.event),
                    });
                }
            };
            match reason {
                Refusal::Busy if backpressure => room.await,
                Refusal::Busy if tokio::time::Instant::now() < deadline => {
                    let _ = tokio::time::timeout_at(deadline, room).await;
                }
                reason => return refused(reason, offer.event),
            }
        };
        match rx.await {
            Ok(()) => Ok(Emitted::Spooled(SpoolReceipt {
                client_instance: self.shared.instance,
                sequence,
            })),
            Err(_) => Err(SendError::Uncertain { sequence }),
        }
    }

    /// Cursor on the latest local spool checkpoint, retained after segment cleanup.
    /// Fails while the spool is [`ProducerState::Recovering`]: the cursor is known only after
    /// the scan. Await [`Self::ready`] first.
    pub fn accepted_token(&self) -> Result<Vec<u8>, FlushError> {
        let state = self.shared.barrier_state()?;
        if state.recovering && state.failure.is_none() {
            return Err(FlushError::Unavailable(
                "spool recovery has not finished; await ready before reading the accepted cursor",
            ));
        }
        Ok(state
            .spool
            .as_ref()
            .ok_or(FlushError::Unavailable("delivery has no spool"))?
            .accepted_token
            .clone())
    }

    /// Cursor on the latest certified remote receipt, retained across process restarts.
    pub fn confirmed_token(&self) -> Result<Vec<u8>, FlushError> {
        Ok(self
            .shared
            .barrier_state()?
            .spool
            .as_ref()
            .ok_or(FlushError::Unavailable("delivery has no spool"))?
            .confirmed_token
            .clone())
    }

    /// Wait for fast offers through the captured sequence to reach local disk, even offline.
    pub async fn flush_local(&self, timeout: Duration) -> Result<u64, FlushError> {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or(DEADLINE_RANGE)?;
        // Events held for recovery are sequenced when it ends, so the target waits for that.
        self.recovered_by(deadline).await?;
        let target = {
            let mut state = self.shared.barrier_state()?;
            let target = state.admitted_sequence;
            state.force_local = state.force_local.max(target);
            target
        };
        self.shared.intake_work.notify_one();
        loop {
            let ready = self.shared.intake_room.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            {
                let state = self.shared.barrier_state()?;
                if let Some(error) = &state.failure {
                    return Err(FlushError::Delivery(error.clone()));
                }
                let synced = state
                    .spool
                    .as_ref()
                    .ok_or(FlushError::Unavailable("delivery has no spool"))?
                    .synced_sequence;
                if synced >= target {
                    return Ok(synced);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(FlushError::TimedOut(Box::new(self.shared.stats(&state))));
                }
            }
            let _ = tokio::time::timeout_at(deadline, ready).await;
        }
    }

    /// Ask the network worker to retry a held prefix immediately.
    pub fn retry_held(&self) {
        self.shared.operator_retry.notify_waiters();
        self.shared.retry_wake.notify_one();
    }

    /// Close admission, synchronize every fast offer and stop both workers without
    /// waiting for the server. Reopen the directory after releasing all other handles.
    pub async fn close_local(self, timeout: Duration) -> Result<u64, FlushError> {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or(DEADLINE_RANGE)?;
        {
            let mut state = self.shared.barrier_state()?;
            if state.spool.is_none() {
                return Err(FlushError::Unavailable("delivery has no spool"));
            }
            state.closing = true;
        }
        self.shared.intake_room.notify_waiters();
        self.shared.intake_work.notify_all();
        let synced = self.flush_local(timeout).await?;
        self.shared.aborted.store(true, Ordering::Release);
        self.shared.abort_wake.notify_one();
        self.shared.wake.notify_one();
        loop {
            let released = self.shared.intake_room.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if Completion::both_released(&*self.shared.barrier_state()?) {
                return Ok(synced);
            }
            if tokio::time::timeout_at(deadline, released).await.is_err() {
                return Err(FlushError::TimedOut(Box::new(self.stats()?)));
            }
        }
    }

    /// Bind disk-free delivery to the replacement store it observed.
    ///
    /// # Errors
    /// The delivery is not disk-free, or `store` is not the store it observed. A spool needs no
    /// call: it moves to the store its socket reaches.
    pub async fn rebind(&self, store: &str) -> Result<(), Error> {
        if self.shared.config.disk_free() {
            return self.shared.rebind_memory(store);
        }
        Err(Error::InvalidArgument(
            "only disk-free delivery is rebound by a call; a spool follows the store its socket reaches",
        ))
    }
}

pub(super) fn start_intake(shared: &Arc<Shared>, recovery: Option<Recovery>) -> Result<(), Error> {
    let worker = shared.clone();
    let completed =
        Completion::new(shared).ok_or(Error::Protocol("spool intake requires a disk journal"))?;
    std::thread::Builder::new()
        .name("sparrow-spool".into())
        .spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(before_scan) = recovery {
                    before_scan();
                    recover(&worker)?;
                }
                intake(&worker)
            }));
            if let Some(error) = match result {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error),
                Err(_) => Some(Error::Protocol("spool intake panicked")),
            } {
                worker.report_recovery_failure(&error);
                worker.fail(error);
                worker.recovery_failed();
                // Intake has stopped. Even a poisoned queue retains its ack
                // senders; release them so assigned offers learn their outcome
                // is uncertain. Leave admission closed on the poisoned state.
                let mut state = worker
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for queued in &mut state.queue {
                    queued.ack.take();
                }
            }
            worker.intake_room.notify_waiters();
            worker.wake.notify_one();
            drop(worker);
            completed.release();
        })?;
    Ok(())
}

fn disk(shared: &Shared) -> Result<std::sync::MutexGuard<'_, Log>, Error> {
    shared
        .spool
        .as_ref()
        .ok_or(Error::Protocol("configured spool is missing"))?
        .lock()
        .map_err(|_| Error::Protocol("spool lock poisoned"))
}

fn state(shared: &Shared) -> Result<std::sync::MutexGuard<'_, State>, Error> {
    shared
        .state
        .lock()
        .map_err(|_| Error::Protocol("producer queue state poisoned"))
}

/// Milliseconds since the wall clock time `at`.
pub(super) fn age_ms(at: Option<u64>) -> Option<u64> {
    Some(crate::unix_millis_now().ok()?.saturating_sub(at?))
}

/// Scan the spool, then place the events held meanwhile behind its backlog in arrival order.
/// Runs once on the intake worker, before it writes anything.
fn recover(shared: &Shared) -> Result<(), Error> {
    let settings = shared
        .config
        .mode
        .spool()
        .ok_or(Error::Protocol("disk intake requires spool limits"))?;
    let budget = settings.max_bytes;
    let mut log = disk(shared)?;
    // Reported here and not by the log, so a drain or an adoption of another spool is silent.
    let backlog = log.progress.snapshot();
    tracing::info!(
        dir = %settings.dir.display(),
        segments = backlog.segments_total,
        bytes = backlog.bytes_total,
        "producer spool recovery started"
    );
    log.finish_open()?;
    let done = log.progress.snapshot();
    tracing::info!(
        dir = %settings.dir.display(),
        duration_ms = done.duration.map(|duration| duration.as_millis() as u64),
        replayed_batches = log.stats.replayed_batches,
        replayed_events = done.replayed_events,
        oldest_unconfirmed_age_ms = age_ms(log.stats.oldest_spooled_at_ms),
        "producer spool recovery finished"
    );
    let mut state = state(shared)?;
    let confirmed = log.head.confirmed;
    let mut sequence = log.stats.spooled_sequence;
    // The backlog counts as admitted, as it does for a spool that opened already recovered.
    state.admitted += sequence - confirmed;
    state.spool = Some(log.stats.clone());
    let mut room = budget.saturating_sub(log.stats.bytes);
    let held = std::mem::take(&mut state.queue);
    let mut refused = 0_u64;
    for mut queued in held {
        let next = sequence
            .checked_add(1)
            .ok_or(Error::Protocol("producer sequence counter exhausted"))?;
        if queued.disk > room {
            state.count -= 1;
            state.bytes -= queued.bytes + queued.token.len();
            state.reserved_disk -= queued.disk;
            refused += 1;
            continue;
        }
        room -= queued.disk;
        sequence = next;
        queued.event.sequence = sequence;
        state.queue.push_back(queued);
    }
    state.sequence = sequence;
    state.admitted_sequence = sequence;
    state.recovering = false;
    drop((state, log));
    for _ in 0..refused {
        shared.bump(&shared.refusals[Refusal::SpoolFull as usize]);
        shared.reject(DropReason::SpoolFull, None);
    }
    if refused > 0 {
        tracing::warn!(
            refused,
            "spool recovery found less room than the events held for it; the excess was refused and counted"
        );
    }
    shared.announce_recovery_end();
    Ok(())
}

fn intake(shared: &Shared) -> Result<(), Error> {
    let interval = shared
        .config
        .mode
        .spool()
        .ok_or(Error::Protocol("disk intake requires spool limits"))?
        .sync_interval;
    let mut synced_at = Instant::now();
    loop {
        let (group, force): (Vec<_>, bool) = {
            let mut state = state(shared)?;
            loop {
                let stats = state
                    .spool
                    .as_ref()
                    .ok_or(Error::Protocol("missing spool progress"))?;
                let dirty = stats.synced_sequence < stats.spooled_sequence;
                let done = state.closing
                    || state.failure.is_some()
                    || shared.aborted.load(Ordering::Acquire);
                let force = done
                    || state.force_local > stats.synced_sequence
                    || synced_at.elapsed() >= interval;
                if !state.queue.is_empty() || dirty && force {
                    let count = state.queue.len().min(shared.config.batch_events);
                    break (state.queue.drain(..count).collect(), force);
                }
                if done {
                    return Ok(());
                }
                state = if dirty {
                    shared
                        .intake_work
                        .wait_timeout(state, interval.saturating_sub(synced_at.elapsed()))
                        .map_err(|_| Error::Protocol("spool sync wait poisoned"))?
                        .0
                } else {
                    shared
                        .intake_work
                        .wait(state)
                        .map_err(|_| Error::Protocol("spool intake wait poisoned"))?
                };
            }
        };
        let mut log = disk(shared)?;
        let at = crate::unix_millis_now()?;
        for item in &group {
            log.append(&item.event, &item.token, at)?;
        }
        if force || group.iter().any(|item| item.ack.is_some()) {
            log.sync()?;
            synced_at = Instant::now();
        }
        {
            let mut state = state(shared)?;
            state.spool = Some(log.stats.clone());
            for item in &group {
                state.count -= 1;
                state.bytes -= item.bytes + item.token.len();
                state.reserved_disk -= item.disk;
            }
        }
        drop(log);
        for item in group {
            if let Some(ack) = item.ack {
                let _ = ack.send(());
            }
        }
        shared.intake_room.notify_waiters();
        shared.wake.notify_one();
    }
}

/// Move a producer's spool from a replaced store to `connected`, the store that answered. A
/// configured expectation was checked when the connection opened. A sealed batch is sealed again
/// for `connected`, so its events are in both stores if the replaced one accepted them.
fn follow_store(shared: &Shared, connected: &str) -> Result<(), Error> {
    let mut log = disk(shared)?;
    let replaced = log.head.store.clone();
    if !log.follows_socket || replaced.is_empty() || replaced == connected {
        return Ok(());
    }
    let uncertain_batch = log.stats.sealed_batch;
    log.release_to(connected)?;
    state(shared)?.spool = Some(log.stats.clone());
    drop(log);
    // The subscriber may offer this event to this same producer, which takes the state lock.
    tracing::warn!(
        spool = shared
            .config
            .mode
            .spool()
            .map(|spool| tracing::field::display(spool.dir.display())),
        replaced,
        connected,
        uncertain_batch,
        "producer spool moved to the store that replaced its own; an uncertain batch is sent again"
    );
    Ok(())
}

pub(super) async fn deliver(shared: &Shared) -> Result<(), Error> {
    let mut connection: Option<Client> = None;
    let mut certified: Option<(crate::spool::Prepared, ArtifactReceipt)> = None;
    let mut discovered_at = Instant::now();
    let mut ready_since = None;
    let mut backoff = Backoff::new(&shared.config);
    loop {
        if shared.aborted.load(Ordering::Acquire) {
            return Ok(());
        }
        let (wait, delay, cleanup) = {
            let state = state(shared)?;
            let spool = state
                .spool
                .as_ref()
                .ok_or(Error::Protocol("missing spool progress"))?;
            // A shutdown that began during recovery still has the held events to write.
            if state.failure.is_some()
                || state.closing
                    && !state.recovering
                    && state.durable_sequence >= state.admitted_sequence
                    && !spool.cleanup_pending
            {
                return Ok(());
            }
            let pending = spool
                .spooled_sequence
                .saturating_sub(state.durable_sequence);
            let delay = if pending > 0
                && pending < shared.config.batch_events as u64
                && spool.bytes < shared.config.batch_bytes as u64
                && !state.closing
                && state.force_through <= state.durable_sequence
                && spool.sealed_batch.is_none()
            {
                let at = ready_since.get_or_insert_with(Instant::now);
                shared.config.flush_interval.saturating_sub(at.elapsed())
            } else {
                Duration::ZERO
            };
            (pending == 0, delay, spool.cleanup_pending)
        };
        if wait && !cleanup {
            ready_since = None;
            tokio::select! { _=shared.wake.notified()=>{}, _=shared.abort_wake.notified()=>return Ok(()) };
            continue;
        }
        if !delay.is_zero() && !cleanup {
            tokio::select! { _=shared.wake.notified()=>{}, _=tokio::time::sleep(delay)=>{}, _=shared.abort_wake.notified()=>return Ok(()) }
            continue;
        }
        let attempt = async {
            if cleanup {
                let mut log = disk(shared)?;
                log.finish_confirmation()?;
                let mut state = state(shared)?;
                state.spool = Some(log.stats.clone());
                state.transient = None;
                return Ok(());
            }
            // Once the server certified this batch, only the disk checkpoint remains.
            // Keep that evidence across ENOSPC or sync failures, including after the
            // server's retry window closes or its socket becomes unavailable.
            if let Some((prepared, receipt)) = &certified {
                let mut log = disk(shared)?;
                log.confirm(prepared, &receipt.id)?;
                let mut state = state(shared)?;
                state.spool = Some(log.stats.clone());
                state.durable_sequence = log.head.confirmed;
                state.durable = log.head.confirmed;
                state.receipt = certified.take().map(|(_, receipt)| receipt);
                state.pending = None;
                state.transient = None;
                state.held = None;
                return Ok(());
            }
            // Discovery samples the server clock. Renew a long-idle connection before
            // preparing new seals. A recovered seal always keeps its original deadline.
            if connection.is_none() || discovered_at.elapsed() >= Duration::from_secs(60) {
                drop(connection.take());
                connection = Some(
                    Client::open(
                        &shared.config.endpoint,
                        shared.config.expect.as_ref(),
                        crate::receipt::Contract::Producer,
                    )
                    .await?,
                );
                discovered_at = Instant::now();
            }
            let client = connection
                .as_ref()
                .ok_or(Error::Protocol("spool connection missing"))?;
            let info = client.discovery();
            follow_store(shared, &info.store_id)?;
            let limits = info
                .event_limits()
                .bounded(shared.config.batch_events, shared.config.batch_bytes);
            let prepared = {
                let mut log = disk(shared)?;
                let prepared = log
                    .prepare(&info.store_id, info.sealed_event_deadline_ms, limits)?
                    .ok_or(Error::Protocol("spool pending range vanished"))?;
                let mut state = state(shared)?;
                state.spool = Some(log.stats.clone());
                state.pending = Some(Pending {
                    original: Default::default(),
                    batch: prepared.batch.clone(),
                    bytes: 0,
                    at: Instant::now(),
                });
                prepared
            };
            shared.intake_room.notify_waiters();
            let receipt = client
                .submit_events(
                    &prepared.batch,
                    Durability::Durable,
                    Some(prepared.deadline),
                )
                .await?;
            certified = Some((prepared, receipt));
            Ok::<_, Error>(())
        };
        let result = tokio::select! { _=shared.abort_wake.notified()=>return Ok(()), result=tokio::time::timeout(backoff.answer_limit,attempt)=> result.unwrap_or_else(|_| {
            backoff.unanswered();
            Err(Error::Io(std::io::Error::new(std::io::ErrorKind::TimedOut,"sealed event RPC timed out")))
        }) };
        match result {
            Ok(()) => {
                ready_since = None;
                backoff.reset();
                shared.notify_barrier();
                shared.intake_room.notify_waiters();
            }
            Err(error) => {
                let manual = connection.is_some()
                    && !cleanup
                    && certified.is_none()
                    && (disposition(&error) == Disposition::SetAside
                        || matches!(&error,Error::Domain{code,..} if code == STORE_MISMATCH));
                connection = None;
                if manual {
                    // Register before publishing the reason so an immediate operator reply
                    // cannot be missed. Ordinary flushes and further appends cannot resume it.
                    let retry = shared.operator_retry.notified();
                    tokio::pin!(retry);
                    retry.as_mut().enable();
                    shared.retry(error, true)?;
                    tokio::select! { _=retry=>{}, _=shared.abort_wake.notified()=>return Ok(()) }
                    continue;
                }
                let delay = if matches!(error, Error::Unsupported(crate::PRODUCER_PROFILE)) {
                    Duration::from_secs(30)
                } else {
                    backoff.take()
                };
                shared.retry(error, false)?;
                tokio::select! { _=tokio::time::sleep(delay)=>{}, _=shared.retry_wake.notified()=>{}, _=shared.abort_wake.notified()=>return Ok(()) }
            }
        }
    }
}
