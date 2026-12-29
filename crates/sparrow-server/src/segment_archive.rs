// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment archive worker. On each interval it confirms that the archive directory is on
//! its own mount, then copies, verifies and records every closed segment the archive lacks,
//! and deletes the archived segments that are expired or whose room the store needs. A pass that fails the mount check copies
//! nothing and deletes nothing.

use crate::archive::{self, ArchiveStatus};
use sparrow_core::SegmentStore;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

/// The file in the data directory that holds the roll-set catalogue of the segments.
pub const CATALOGUE: &str = "segments.rollset.gts";

/// The longest a stopped worker waits before it notices the stop request.
const STOP_POLL: Duration = Duration::from_millis(100);

/// A thread that runs the archive pass on an interval until it is dropped.
pub struct Worker {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Worker {
    /// Start the worker for `store`. Each pass archives into `dir/segments/<store_id>`.
    ///
    /// # Errors
    /// Fails when the thread cannot be started.
    pub fn start(
        store: Arc<SegmentStore>,
        dir: PathBuf,
        store_id: String,
        every: Duration,
        status: ArchiveStatus,
    ) -> std::io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let handle = std::thread::Builder::new()
            .name("segment-archive".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    pass(&store, &dir, &store_id, &status);
                    catalogue(&store);
                    let mut waited = Duration::ZERO;
                    while waited < every && !flag.load(Ordering::Relaxed) {
                        let step = STOP_POLL.min(every - waited);
                        std::thread::sleep(step);
                        waited += step;
                    }
                }
            })?;
        Ok(Self {
            stop,
            handle: Some(handle),
        })
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take()
            && handle.join().is_err()
        {
            tracing::error!("segment archive worker panicked");
        }
    }
}

/// The failure code `status` reports when the archive directory is not mounted.
const UNMOUNTED: &str = "SEGMENT_ARCHIVE_UNMOUNTED";
/// The failure code `status` reports when the archive directory cannot be created.
const DIRECTORY: &str = "SEGMENT_ARCHIVE_DIRECTORY";
/// The failure code `status` reports when a pass fails as a whole.
const PASS: &str = "SEGMENT_ARCHIVE_PASS";
/// The failure code `status` reports when a copy fails or a segment stays local.
const COPY: &str = "SEGMENT_ARCHIVE_COPY";

/// Unix milliseconds now, or `None` when the clock is unreadable.
fn now_ms() -> Option<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
}

/// Bring the catalogue up to the segments. It is derived, and reads open what it does not list, so a
/// failure is logged and the next cycle goes on.
fn catalogue(store: &SegmentStore) {
    match store.catalogue_pass() {
        Ok(outcome) if outcome == Default::default() => {}
        Ok(outcome) => tracing::info!(
            added = outcome.added,
            confirmed = outcome.confirmed,
            changed = outcome.changed,
            behind = outcome.behind,
            unread = outcome.unread,
            "segment catalogue pass finished"
        ),
        Err(error) => tracing::warn!(%error, "segment catalogue pass failed"),
    }
}

/// One pass, which the worker runs each cycle and a proof run may call directly: refuse on an
/// unmounted directory, otherwise archive into `dir/segments/<store_id>` and publish every outcome
/// that is not a plain copy to `status`, so `status` reports the worker's phase and the last
/// failure until a pass succeeds.
pub fn pass(store: &SegmentStore, dir: &Path, store_id: &str, status: &ArchiveStatus) {
    if let Err(cause) = archive::check_mount(dir) {
        tracing::warn!(%cause, "segment archive refused, the archive is not mounted");
        status.pass_failed(UNMOUNTED, "", &cause, now_ms());
        return;
    }
    let root = dir.join("segments").join(store_id);
    if let Err(error) = std::fs::create_dir_all(&root) {
        tracing::warn!(path = %root.display(), %error, "segment archive could not create its directory");
        status.pass_failed(DIRECTORY, "", &error.to_string(), now_ms());
        return;
    }
    match store.archive_pass(&root) {
        Ok(outcome) => {
            if let Some((sequence, cause)) = outcome.failures.first() {
                tracing::warn!(
                    failed = outcome.failures.len(),
                    %sequence,
                    %cause,
                    "segment archive copies failed; the first is named"
                );
            }
            if outcome.conflicts > 0 {
                tracing::warn!(
                    conflicts = outcome.conflicts,
                    "segment archive left segments local: the archive holds different bytes under their names"
                );
            }
            tracing::info!(
                copied = outcome.copied,
                adopted = outcome.adopted,
                conflicts = outcome.conflicts,
                failed = outcome.failures.len(),
                retired = outcome.retired.len(),
                "segment archive pass finished"
            );
            match outcome.failures.first() {
                Some((sequence, cause)) => {
                    status.pass_failed(COPY, &sequence.to_string(), &cause.to_string(), now_ms());
                }
                None if outcome.conflicts > 0 => {
                    status.pass_failed(
                        COPY,
                        "",
                        "segments stay local: the archive holds different bytes",
                        now_ms(),
                    );
                }
                None => status.pass_succeeded(),
            }
        }
        Err(error) => {
            tracing::warn!(%error, "segment archive pass failed");
            status.pass_failed(PASS, "", &error.to_string(), now_ms());
        }
    }
}
