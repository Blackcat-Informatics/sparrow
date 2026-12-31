// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Background builds for listings that must first read what an unfinished migration owes
//! (#158). Such a read costs the unmigrated part of the store, which at the live size takes
//! longer than any caller's deadline. The first call registers the build and starts it at
//! once on its own thread, which holds its own snapshot. Each call then waits for the build
//! for at most [`BUILD_WAIT`]. A call that finds it unfinished answers with no rows, the
//! build's cursor and its progress, so the caller knows it is being served and how far the
//! build has read. Following the cursor resumes the same build and never restarts it. A build
//! whose cursor is abandoned is cancelled at its lease expiry, which ends its thread and
//! drops its snapshot.
//!
//! The migration keeps running while a build reads, and its own pages read the same entries.
//! At each check of its cancellation the build asks whether the migration has overtaken it;
//! if so it re-bases (#176): it drops its snapshot and the partial pass, takes a fresh
//! snapshot and reads only what the migration owes there, under the same identity and
//! cursor. A build therefore ends no later than one check after the migration completes,
//! and a redundant pass stops competing with the migration's pages.

use super::{
    Error,
    catalog_lease::{LEASE_MS, lock_whole as lock},
    random_id,
};
use crate::QueryCancellation;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// Longest one listing call waits for its build before it answers with the build's cursor.
/// Well inside the 30-second MCP tool deadline and the 60-second connection lease.
pub(super) const BUILD_WAIT: Duration = Duration::from_millis(5_000);

/// Longest a waiting listing call goes without checking its cancellation.
const CANCEL_CHECK: Duration = Duration::from_secs(1);

/// Catalog entries a build reads between checks of its cancellation, its lease and the
/// migration's progress, counting the records an artifact's count reads as well as the
/// entries its progress counts.
pub(super) const CHECK_EVERY: u64 = 4_096;

/// How far a listing's build has read, in the unit of the migration it completes: the
/// catalog entries it has examined, of the entries that migration still owed when the
/// build's snapshot was taken. A re-base takes a newer snapshot, so both restart from it and
/// `read` can go down. `total` is `None` while the store counters seed, when the remainder
/// has no known size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BuildProgress {
    /// Entries read so far.
    pub read: u64,
    /// Entries the build reads in all, once known.
    pub total: Option<u64>,
}

enum State<T> {
    Running,
    /// Kept until the build is retired, so a call that fails to deliver its first page
    /// leaves it for the next call on the same cursor.
    Done(Result<T, Error>),
}

struct Shared<T> {
    state: Mutex<State<T>>,
    ready: Condvar,
    /// Entries read since the build started, across re-bases.
    read: AtomicU64,
    /// `read` when the build last re-based: progress counts from there.
    rebased: AtomicU64,
    /// The total plus one once known; zero while unknown.
    total: AtomicU64,
    cancellation: QueryCancellation,
    /// When a call last waited on the build: its lease runs from then.
    polled: Mutex<Instant>,
}

impl<T> Shared<T> {
    fn progress(&self) -> BuildProgress {
        // A re-base racing this read saturates at 0 rather than wrapping.
        let rebased = self.rebased.load(Ordering::Relaxed);
        BuildProgress {
            read: self.read.load(Ordering::Relaxed).saturating_sub(rebased),
            total: self.total.load(Ordering::Relaxed).checked_sub(1),
        }
    }

    fn expired(&self) -> bool {
        lock(&self.polled).elapsed() >= Duration::from_millis(LEASE_MS)
    }
}

/// What a build's thread uses to report progress and learn that it must stop.
pub(super) struct Worker<T> {
    shared: Arc<Shared<T>>,
    /// Catalog entries the build's thread has read, the records an artifact's count reads
    /// included, across re-bases: the clock of its checks.
    work: std::cell::Cell<u64>,
}

impl<T> Worker<T> {
    /// Count one entry of the pass's progress, which read `entries` catalog entries (an
    /// artifact with the records its count read, or one record). Each time the entries read
    /// pass a multiple of [`CHECK_EVERY`], refuse once the build is cancelled or its lease
    /// has ended, then ask `overtaken`, given the progress entries read since the build's
    /// snapshot, whether the migration has overtaken the build. `false` means the build
    /// stops its pass and re-bases ([`Worker::rebase`]).
    pub(super) fn entry(
        &self,
        entries: u64,
        overtaken: impl FnOnce(u64) -> Result<bool, Error>,
    ) -> Result<bool, Error> {
        self.shared.read.fetch_add(1, Ordering::Relaxed);
        let before = self.work.get();
        let work = before.saturating_add(entries);
        self.work.set(work);
        if work / CHECK_EVERY > before / CHECK_EVERY {
            self.checkpoint()?;
            return Ok(!overtaken(self.shared.progress().read)?);
        }
        Ok(true)
    }

    /// Start counting progress again for a pass over a newer snapshot; the caller then
    /// records that pass's [`Worker::total`].
    pub(super) fn rebase(&self) {
        self.shared
            .rebased
            .store(self.shared.read.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    /// Refuse once the build is cancelled or its lease has ended.
    pub(super) fn checkpoint(&self) -> Result<(), Error> {
        self.shared.cancellation.checkpoint()?;
        if self.shared.expired() {
            return Err(Error::new(
                "RESULT_EXPIRED",
                "listing build lease ended before the build finished",
            ));
        }
        Ok(())
    }

    /// The build's own cancellation, cancelled when its registration is dropped.
    pub(super) fn cancellation(&self) -> QueryCancellation {
        self.shared.cancellation.clone()
    }

    /// Record how many entries the build's pass reads in all, `None` while unknown.
    pub(super) fn total(&self, total: Option<u64>) {
        self.shared.total.store(
            total.map_or(0, |total| total.saturating_add(1)),
            Ordering::Relaxed,
        );
    }
}

/// One registered build: what its first page needs besides the build's result, its lease,
/// and the state it shares with its thread. Dropping it cancels the thread.
pub(super) struct Build<C, T> {
    pub(super) context: C,
    expires_at: u64,
    shared: Arc<Shared<T>>,
}

impl<C, T> Build<C, T> {
    fn alive(&self, now: u64) -> bool {
        now < self.expires_at && !self.shared.expired()
    }
}

impl<C, T> Drop for Build<C, T> {
    fn drop(&mut self) {
        self.shared.cancellation.cancel();
    }
}

/// A call's view of one build, used without the registry lock.
pub(super) struct Waiter<T>(Arc<Shared<T>>);

impl<T: Clone> Waiter<T> {
    /// Wait until the build finishes, at most `budget`, refusing if the caller cancels.
    /// `Some` holds a copy of the build's result, which stays with the build until it is
    /// retired; `None` means it still runs.
    pub(super) fn wait(
        &self,
        budget: Duration,
        cancellation: &QueryCancellation,
    ) -> Result<Option<Result<T, Error>>, Error> {
        let deadline = Instant::now() + budget;
        let mut state = lock(&self.0.state);
        loop {
            match &*state {
                State::Done(Ok(result)) => return Ok(Some(Ok(result.clone()))),
                State::Done(Err(error)) => {
                    return Ok(Some(Err(error.clone())));
                }
                State::Running => {}
            }
            cancellation.checkpoint()?;
            let now = Instant::now();
            if now >= deadline {
                return Ok(None);
            }
            // The build's completion wakes this wait at once (`notify_all`); the slice only
            // bounds how long a caller's cancellation, which has no wake of its own, goes
            // unnoticed. One second is enough: the build runs on regardless, and the caller
            // that cancelled is already gone.
            let slice = (deadline - now).min(CANCEL_CHECK);
            state = self
                .0
                .ready
                .wait_timeout(state, slice)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
    }
}

/// A wait for one listing build that a caller makes outside its read: it holds no store, so it
/// keeps neither a read permit nor the store itself.
pub struct ListingWait(Waiting);

enum Waiting {
    Sources(Waiter<super::source_read::Captured>),
    Artifacts(Waiter<super::artifact_read::Owed>),
    Account(Waiter<()>),
}

impl ListingWait {
    /// Whether the build has finished, without waiting. A caller that waits in its own runtime polls
    /// this, so that it holds no thread while it waits.
    #[must_use]
    pub fn finished(&self) -> bool {
        match &self.0 {
            Waiting::Sources(build) => build.finished(),
            Waiting::Artifacts(build) => build.finished(),
            Waiting::Account(build) => build.finished(),
        }
    }
}

/// How long a caller that waits for a listing build waits in all, the same as a call of its own.
pub const LISTING_BUILD_WAIT: Duration = BUILD_WAIT;

impl super::Store {
    /// Set how long a listing or a retention account itself waits for its build, 5 seconds unless
    /// set. A caller that waits with [`super::Store::listing_wait`] sets a short time.
    ///
    /// # Errors
    /// Fails with `STORAGE_FAILURE` when a build registry is poisoned.
    pub fn set_listing_wait(&self, wait: Duration) -> Result<(), Error> {
        self.source_builds()?.set_wait(wait);
        self.artifact_builds()?.set_wait(wait);
        self.account_builds()?.set_wait(wait);
        Ok(())
    }

    /// The wait for the build that `cursor` names, its lease renewed from `now`. `None` when the
    /// cursor names no live build: the call that follows the cursor says why.
    ///
    /// # Errors
    /// Fails with `STORAGE_FAILURE` when a build registry is poisoned.
    pub fn listing_wait(&self, cursor: &str, now: u64) -> Result<Option<ListingWait>, Error> {
        let Ok(cursor) = super::catalog_lease::Cursor::parse(cursor) else {
            return Ok(None);
        };
        let waiting = if is_build(&cursor, super::source_read::BUILD) {
            let mut builds = self.source_builds()?;
            let build = builds.poll(cursor.id(), now).ok();
            build.map(|(_, build)| Waiting::Sources(build))
        } else if is_build(&cursor, super::artifact_read::BUILD) {
            let mut builds = self.artifact_builds()?;
            let build = builds.poll(cursor.id(), now).ok();
            build.map(|(_, build)| Waiting::Artifacts(build))
        } else {
            None
        };
        Ok(waiting.map(ListingWait))
    }

    /// The wait for the retention account's read of the closed segments, when one is registered.
    /// `None` when no account is waiting for a read.
    ///
    /// # Errors
    /// Fails with `STORAGE_FAILURE` when a build registry is poisoned.
    pub fn account_wait(&self, now: u64) -> Result<Option<ListingWait>, Error> {
        let mut builds = self.account_builds()?;
        let Some(id) = builds.shared(now) else {
            return Ok(None);
        };
        let (_, build) = builds.poll(&id, now)?;
        Ok(Some(ListingWait(Waiting::Account(build))))
    }
}

impl<T> Waiter<T> {
    /// Whether the build has a result, without waiting.
    fn finished(&self) -> bool {
        !matches!(&*lock(&self.0.state), State::Running)
    }

    pub(super) fn progress(&self) -> BuildProgress {
        self.0.progress()
    }
}

/// Tracks detached workers through the release of their native handles, including builds
/// whose registration has already expired or been released.
#[derive(Default)]
struct Threads {
    running: Mutex<usize>,
    ended: Condvar,
}

/// Decrements the running count after a build's work releases its captured store.
struct Running(Arc<Threads>);

impl Drop for Running {
    fn drop(&mut self) {
        let mut count = lock(&self.0.running);
        *count -= 1;
        if *count == 0 {
            self.0.ended.notify_all();
        }
    }
}

/// One listing kind's builds, at most [`super::catalog_lease::MAX_HANDLES`] at a time.
pub(super) struct Builds<C, T> {
    builds: BTreeMap<String, Build<C, T>>,
    threads: Arc<Threads>,
    wait: Duration,
}

impl<C, T> Default for Builds<C, T> {
    fn default() -> Self {
        Self {
            builds: BTreeMap::new(),
            threads: Arc::default(),
            wait: BUILD_WAIT,
        }
    }
}

impl<C, T: Send + 'static> Builds<C, T> {
    /// Drop every build whose lease has ended, cancelling its thread.
    pub(super) fn purge(&mut self, now: u64) {
        self.builds.retain(|_, build| build.alive(now));
    }

    /// Cancel registered builds and wait for every worker, including already retired ones.
    /// Workers do not take this registry's lock.
    pub(super) fn cancel_and_wait(&mut self) {
        self.builds.clear();
        drop(
            self.threads
                .ended
                .wait_while(lock(&self.threads.running), |count| *count != 0)
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
    }

    /// Register a build and start `work` on its own thread at once. Returns the build's
    /// identity and a waiter for it.
    pub(super) fn start(
        &mut self,
        kind: &str,
        context: C,
        now: u64,
        work: impl FnOnce(&Worker<T>) -> Result<T, Error> + Send + 'static,
    ) -> Result<(String, Waiter<T>), Error> {
        self.purge(now);
        if self.builds.len() >= super::catalog_lease::MAX_HANDLES {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                "catalog listing build count is exhausted",
            ));
        }
        let expires_at = now
            .checked_add(LEASE_MS)
            .ok_or_else(|| Error::new("INVALID_ARGUMENT", "listing build deadline overflow"))?;
        let id = random_id(kind)?;
        let shared = Arc::new(Shared {
            state: Mutex::new(State::Running),
            ready: Condvar::new(),
            read: AtomicU64::new(0),
            rebased: AtomicU64::new(0),
            total: AtomicU64::new(0),
            cancellation: QueryCancellation::default(),
            polled: Mutex::new(Instant::now()),
        });
        let worker = Worker {
            shared: Arc::clone(&shared),
            work: std::cell::Cell::new(0),
        };
        *lock(&self.threads.running) += 1;
        let running = Running(Arc::clone(&self.threads));
        std::thread::Builder::new()
            .name("sparrow-listing-build".into())
            .spawn(move || {
                let _running = running;
                // Consuming `work` drops the captured store before `_running` can signal
                // completion. A panic also drops it before we publish the failed build.
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work(&worker)))
                        .unwrap_or_else(|_| {
                            Err(Error::new(
                                "STORAGE_FAILURE",
                                "listing build failed: its thread panicked",
                            ))
                        });
                *lock(&worker.shared.state) = State::Done(result);
                worker.shared.ready.notify_all();
            })
            .map_err(|error| {
                Error::new(
                    "RESOURCE_LIMIT",
                    format!("listing build thread refused: {error}"),
                )
            })?;
        self.builds.insert(
            id.clone(),
            Build {
                context,
                expires_at,
                shared: Arc::clone(&shared),
            },
        );
        Ok((id, Waiter(shared)))
    }

    /// The live build registered with the same `context`, its lease renewed from `now`, and a
    /// waiter for it. A build is joined only while its lease runs; `None` means the caller must
    /// start one.
    pub(super) fn join(&mut self, context: &C, now: u64) -> Option<(String, Waiter<T>)>
    where
        C: PartialEq,
    {
        self.purge(now);
        let id = self
            .builds
            .iter()
            .find(|(_, build)| build.context == *context)
            .map(|(id, _)| id.clone())?;
        let (_, waiter) = self.poll(&id, now).ok()?;
        Some((id, waiter))
    }

    /// How many builds the registry holds, live or not yet purged.
    pub(super) fn retained(&self) -> usize {
        self.builds.len()
    }

    /// The build a cursor names, its lease renewed from `now`, and a waiter for it.
    pub(super) fn poll(&mut self, id: &str, now: u64) -> Result<(&C, Waiter<T>), Error> {
        self.purge(now);
        let build = self.builds.get_mut(id).ok_or_else(|| {
            Error::new(
                "RESULT_EXPIRED",
                "listing build is expired, unknown, or from a previous store owner",
            )
        })?;
        build.expires_at = now
            .checked_add(LEASE_MS)
            .ok_or_else(|| Error::new("INVALID_ARGUMENT", "listing build deadline overflow"))?;
        *lock(&build.shared.polled) = Instant::now();
        Ok((&build.context, Waiter(Arc::clone(&build.shared))))
    }

    /// The identity of a live build, for a kind whose callers all share one.
    pub(super) fn shared(&mut self, now: u64) -> Option<String> {
        self.purge(now);
        self.builds.keys().next().cloned()
    }

    /// What the build's first page needs besides its result.
    pub(super) fn context(&self, id: &str) -> Option<&C> {
        self.builds.get(id).map(|build| &build.context)
    }

    /// The build's absolute lease deadline.
    pub(super) fn expires_at(&self, id: &str) -> Option<u64> {
        self.builds.get(id).map(|build| build.expires_at)
    }

    /// Retire a build whose result a call has taken, or that its caller released; whether
    /// it was registered. Dropping it cancels its thread.
    pub(super) fn remove(&mut self, id: &str) -> bool {
        self.builds.remove(id).is_some()
    }

    /// Retire a build its caller released, as [`Builds::remove`], after dropping expired
    /// builds; whether it was live.
    pub(super) fn release(&mut self, id: &str, now: u64) -> bool {
        self.purge(now);
        self.remove(id)
    }

    /// How long one call waits for its build.
    pub(super) fn wait(&self) -> Duration {
        self.wait
    }

    /// Set how long one call waits.
    pub(super) fn set_wait(&mut self, wait: Duration) {
        self.wait = wait;
    }
}

/// Whether a cursor names a build of `kind` rather than a published capture.
pub(super) fn is_build(cursor: &super::catalog_lease::Cursor<'_>, kind: &str) -> bool {
    cursor
        .id()
        .strip_prefix(kind)
        .is_some_and(|rest| rest.starts_with(':'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_000;

    #[test]
    fn a_running_listing_is_joined_only_by_its_own_context_and_only_while_its_lease_runs() {
        let mut builds: Builds<u8, u8> = Builds::default();
        let (id, _) = builds
            .start("source-build", 1, NOW, |_| Ok(7))
            .expect("start");
        let (joined, _) = builds
            .join(&1, NOW + 1)
            .expect("the same listing joins its build");
        assert_eq!(joined, id);
        assert!(
            builds.join(&2, NOW + 1).is_none(),
            "another listing starts its own build"
        );
        assert!(
            builds.join(&1, NOW + LEASE_MS + 1).is_none(),
            "a build whose lease ended is not joined"
        );
    }
}
