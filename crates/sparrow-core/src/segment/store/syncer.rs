// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The sync thread: it makes the open segment's written flushes durable on a
//! timer.

use std::{
    sync::{
        Arc,
        mpsc::{Receiver, RecvTimeoutError},
    },
    time::{Duration, Instant},
};

use super::{
    queue::{Control, Queue},
    stats::SharedStats,
};
use crate::segment::{SegmentSequence, SegmentSyncHandle};

/// A command to the sync thread. Commands are not held behind the request
/// bounds.
#[derive(Debug)]
pub(super) enum SyncCommand {
    /// Sync this segment's handle from now on. The thread drops the handle it held.
    Replace(SegmentSequence, SegmentSyncHandle),
    /// End the thread.
    Stop,
    /// Run the sync the timer runs and answer when it is done.
    #[cfg(test)]
    Sync(std::sync::mpsc::Sender<()>),
}

/// The segment the thread syncs.
struct Current {
    sequence: SegmentSequence,
    handle: SegmentSyncHandle,
    /// A sync of the segment failed: the thread calls its handle no more.
    failed: bool,
}

struct Syncer {
    current: Option<Current>,
    queue: Arc<Queue>,
    stats: Arc<SharedStats>,
}

impl Syncer {
    /// Sync the current segment, count the sync and report a failure to the
    /// writer thread. This is the one path of the timer and of a test's `Sync`.
    fn sync(&mut self) {
        let Some(current) = self.current.as_mut().filter(|current| !current.failed) else {
            return;
        };
        let began = Instant::now();
        let outcome = current.handle.sync();
        let took = began.elapsed();
        self.stats.update(|stats| {
            stats.syncs += 1;
            stats.sync_time += took;
        });
        if let Err(error) = outcome {
            current.failed = true;
            tracing::warn!(sequence = %current.sequence, %error, "the segment sync failed");
            self.queue.send(Control::SegmentFailed {
                sequence: current.sequence,
            });
        }
    }
}

/// Run the thread until `Stop` or until the writer thread drops its sender.
pub(super) fn run(
    commands: &Receiver<SyncCommand>,
    interval: Duration,
    queue: Arc<Queue>,
    stats: Arc<SharedStats>,
) {
    let mut syncer = Syncer {
        current: None,
        queue,
        stats,
    };
    let mut next = Instant::now().checked_add(interval);
    loop {
        let received = match next {
            Some(at) => commands.recv_timeout(at.saturating_duration_since(Instant::now())),
            None => commands.recv().map_err(|_| RecvTimeoutError::Disconnected),
        };
        match received {
            Ok(SyncCommand::Replace(sequence, handle)) => {
                syncer.current = Some(Current {
                    sequence,
                    handle,
                    failed: false,
                });
            }
            Ok(SyncCommand::Stop) | Err(RecvTimeoutError::Disconnected) => return,
            #[cfg(test)]
            Ok(SyncCommand::Sync(done)) => {
                syncer.sync();
                // The test may have stopped waiting.
                let _ = done.send(());
            }
            Err(RecvTimeoutError::Timeout) => {
                syncer.sync();
                next = Instant::now().checked_add(interval);
            }
        }
    }
}
