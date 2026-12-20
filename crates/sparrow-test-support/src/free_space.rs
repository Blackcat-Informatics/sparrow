// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A free-space source a test sets, for stores opened with [`sparrow_core::Store::open_with`].

use sparrow_core::{Error, FreeSpace, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Free bytes that the store's floor reports for every measurement; the test sets them as free
/// space moves, so the floor observes a pause and its end without a volume that is nearly full.
#[derive(Debug)]
pub struct ScriptedFree(AtomicU64);

impl ScriptedFree {
    /// A source reporting `free` bytes.
    #[must_use]
    pub fn new(free: u64) -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(free)))
    }

    /// The default open options with this source measuring free space.
    #[must_use]
    pub fn options(self: &Arc<Self>) -> OpenOptions {
        OpenOptions::default().free_space(Arc::clone(self) as Arc<dyn FreeSpace>)
    }

    /// Report `free` bytes from the next measurement on.
    pub fn set(&self, free: u64) {
        self.0.store(free, Ordering::Release);
    }
}

impl FreeSpace for ScriptedFree {
    fn free(&self, _dir: &Path) -> Result<u64, Error> {
        Ok(self.0.load(Ordering::Acquire))
    }
}
