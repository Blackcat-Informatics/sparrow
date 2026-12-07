// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! What the writer sits on: the file it writes, the buffer PurRDF encodes into
//! and the state the writer and its sync handle share.

use std::{
    fmt,
    fs::File,
    io::{self, Write},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use super::{
    error::{SegmentError, SyncReport},
    types::SegmentPosition,
};

/// The file a segment writer writes. Production uses [`File`]; a test supplies a
/// sink whose write or sync fails on request.
pub(crate) trait Backing: Send + fmt::Debug {
    /// Append `bytes` at the end of the file.
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// Set the length of the file.
    fn set_len(&mut self, length: u64) -> io::Result<()>;
    /// Make the data and the metadata of the file durable.
    fn sync_all(&mut self) -> io::Result<()>;
    /// A handle over a duplicate of the descriptor, for a thread that syncs.
    fn syncer(&self) -> io::Result<Box<dyn Syncer>>;
}

/// The sync side of a [`Backing`], owned by a [`SegmentSyncHandle`](super::SegmentSyncHandle).
pub(crate) trait Syncer: Send + fmt::Debug {
    /// Make the data of the file durable.
    fn sync_data(&self) -> io::Result<()>;
}

impl Backing for File {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        Write::write_all(self, bytes)
    }

    fn set_len(&mut self, length: u64) -> io::Result<()> {
        File::set_len(self, length)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        File::sync_all(self)
    }

    fn syncer(&self) -> io::Result<Box<dyn Syncer>> {
        Ok(Box::new(self.try_clone()?))
    }
}

impl Syncer for File {
    fn sync_data(&self) -> io::Result<()> {
        File::sync_data(self)
    }
}

/// The memory PurRDF encodes a flush into. The writer keeps a clone to take the
/// bytes after each flush; the encoder owns the other.
#[derive(Clone, Debug, Default)]
pub(super) struct FlushBuffer(Arc<Mutex<Vec<u8>>>);

impl FlushBuffer {
    fn lock(&self) -> MutexGuard<'_, Vec<u8>> {
        // A panic while the guard is held cannot leave the vector inconsistent.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take the encoded bytes, leaving the buffer empty.
    pub(super) fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.lock())
    }

    /// Hand back a vector for reuse.
    pub(super) fn give_back(&self, mut spent: Vec<u8>) {
        spent.clear();
        *self.lock() = spent;
    }
}

impl Write for FlushBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut bytes = self.lock();
        bytes.try_reserve(buf.len()).map_err(io::Error::other)?;
        bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What a writer and its sync handles agree on.
#[derive(Debug)]
pub(super) struct SharedState {
    /// The file length and records of the complete flushes.
    pub(super) written: SegmentPosition,
    /// The file length and records the last successful sync covered.
    pub(super) covered: SegmentPosition,
    /// The first failure, which fails every later append.
    pub(super) failure: Option<SegmentError>,
    /// Whether any sync failed. The kernel reports a write-back error to one sync
    /// call, so after one failed sync a later success proves nothing: the covered
    /// counts never advance again. A write failure that stood first hides the sync
    /// failure from `failure`, and this still records it.
    pub(super) sync_failed: bool,
}

impl SharedState {
    /// The standing failure as the caller sees it now. A failed sync keeps the
    /// covered counts it saw; the records of unknown durability are the written
    /// records past them at this moment, so a flush that completed after the sync
    /// failed is counted.
    pub(super) fn standing(&self) -> Option<SegmentError> {
        Some(match self.failure.as_ref()? {
            SegmentError::Sync { source, report } => SegmentError::Sync {
                source: Arc::clone(source),
                report: SyncReport {
                    covered: report.covered,
                    unknown_records: self.written.records.saturating_sub(report.covered.records),
                },
            },
            other => other.clone(),
        })
    }
}

/// [`SharedState`] behind a lock, and the turn of the file's syncs.
#[derive(Debug)]
pub(super) struct Shared {
    state: Mutex<SharedState>,
    /// Held across each sync of the file and the recording of its outcome.
    syncing: Mutex<()>,
}

impl Shared {
    pub(super) fn new(position: SegmentPosition) -> Self {
        Self {
            state: Mutex::new(SharedState {
                written: position,
                covered: position,
                failure: None,
                sync_failed: false,
            }),
            syncing: Mutex::new(()),
        }
    }

    /// Wait for the sync in flight, if any, and hold the turn until the guard is
    /// dropped. The kernel hands a write-back error to one sync call, so a sync
    /// that overlapped the failed one could succeed and claim what was lost. An
    /// append takes no turn and never waits for a sync.
    pub(super) fn sync_turn(&self) -> MutexGuard<'_, ()> {
        // The turn guards no data: a panic while it is held leaves nothing to mend.
        self.syncing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Run `read` or `change` on the state.
    pub(super) fn with<T>(&self, run: impl FnOnce(&mut SharedState) -> T) -> T {
        // The state is plain counters and an optional failure: a panic while the
        // lock is held cannot leave them inconsistent.
        run(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The failure, when the writer is failed.
    pub(super) fn failure(&self) -> Option<SegmentError> {
        self.with(|state| state.standing())
    }

    /// Record `failure` unless an earlier one is kept, and return the failure that
    /// stands.
    pub(super) fn fail(&self, failure: SegmentError) -> SegmentError {
        self.with(|state| {
            let stored = state.failure.get_or_insert(failure).clone();
            state.standing().unwrap_or(stored)
        })
    }
}
