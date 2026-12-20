// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A write-ahead log synchronization a test can fail, for stores opened with
//! [`sparrow_core::Store::open_with`].

use sparrow_core::{Error, OpenOptions, Wal, WalSync};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The cause a failing [`ScriptedWal`] reports, which the store's latch carries.
pub const SCRIPTED_WAL_FAILURE: &str = "injected WAL sync failure";

/// Synchronizes the real log, except while the test has it failing; it counts every
/// synchronization the store asks for.
#[derive(Debug, Default)]
pub struct ScriptedWal {
    failing: AtomicBool,
    synchronizations: AtomicU64,
}

impl ScriptedWal {
    /// A source that synchronizes the log.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The default open options with this source synchronizing the log.
    #[must_use]
    pub fn options(self: &Arc<Self>) -> OpenOptions {
        OpenOptions::default().wal_sync(Arc::clone(self) as Arc<dyn WalSync>)
    }

    /// Fail every later synchronization with [`SCRIPTED_WAL_FAILURE`] while `failing` holds.
    pub fn fail(&self, failing: bool) {
        self.failing.store(failing, Ordering::Release);
    }

    /// Synchronizations the store has asked for, failed ones included.
    #[must_use]
    pub fn synchronizations(&self) -> u64 {
        self.synchronizations.load(Ordering::Acquire)
    }
}

impl WalSync for ScriptedWal {
    fn synchronize(&self, wal: Wal<'_>) -> Result<(), Error> {
        self.synchronizations.fetch_add(1, Ordering::AcqRel);
        if self.failing.load(Ordering::Acquire) {
            return Err(Error::new("STORAGE_FAILURE", SCRIPTED_WAL_FAILURE));
        }
        wal.flush()
    }
}
