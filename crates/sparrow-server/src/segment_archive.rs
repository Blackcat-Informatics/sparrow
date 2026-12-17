// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The segment archive worker. On each interval it confirms that the archive directory is on
//! its own mount, then copies, verifies and records every closed segment the archive lacks,
//! and deletes the expired archived segments. A pass that fails the mount check copies
//! nothing and deletes nothing.

use crate::archive;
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
    ) -> std::io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let handle = std::thread::Builder::new()
            .name("segment-archive".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    pass(&store, &dir, &store_id);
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

/// One pass: refuse on an unmounted directory, otherwise archive into the store's directory
/// and report every outcome that is not a plain copy.
fn pass(store: &SegmentStore, dir: &Path, store_id: &str) {
    if let Err(cause) = archive::check_mount(dir) {
        tracing::warn!(%cause, "segment archive refused, the archive is not mounted");
        return;
    }
    let root = dir.join("segments").join(store_id);
    if let Err(error) = std::fs::create_dir_all(&root) {
        tracing::warn!(path = %root.display(), %error, "segment archive could not create its directory");
        return;
    }
    match store.archive_pass(&root) {
        Ok(outcome) => {
            for (sequence, cause) in &outcome.failures {
                tracing::warn!(%sequence, %cause, "segment archive copy failed");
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
        }
        Err(error) => {
            tracing::warn!(%error, "segment archive pass failed");
        }
    }
}
