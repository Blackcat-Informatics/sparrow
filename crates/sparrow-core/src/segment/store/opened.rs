// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The rows of the segment files read last, so that the next answer of a search does not read
//! and check the whole file again.

use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime},
};

use crate::segment::{scan::Index, types::SegmentSequence};

/// The memory that the kept indexes may hold together.
const KEPT_BYTES: usize = 64 * 1024 * 1024;

/// How long a file must be unmodified before its index is kept. A file system states the time of a
/// modification in steps of some milliseconds, so a file written twice within one step has one time.
const UNCHANGED_FOR: Duration = Duration::from_secs(1);

/// The content that an index describes: a length of one file as it was last modified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Content {
    pub(super) sequence: SegmentSequence,
    length: u64,
    inode: u64,
    modified: SystemTime,
}

impl Content {
    /// The first `length` bytes of `file`, the segment `sequence`, as they are now.
    pub(super) fn of(file: &File, sequence: SegmentSequence, length: u64) -> std::io::Result<Self> {
        Self::at(&file.metadata()?, sequence, length)
    }

    /// As [`Content::of`], for the file with the metadata `state`.
    pub(super) fn at(
        state: &std::fs::Metadata,
        sequence: SegmentSequence,
        length: u64,
    ) -> std::io::Result<Self> {
        Ok(Self {
            sequence,
            length,
            inode: state.ino(),
            modified: state.modified()?,
        })
    }

    /// Whether a later write to the file gives it another modification time.
    ///
    /// The file system takes that time from the system clock, so this reads the same clock and not
    /// the [`Clock`](super::Clock) of the store.
    pub(super) fn is_settled(&self) -> bool {
        SystemTime::now()
            .duration_since(self.modified)
            .is_ok_and(|age| age >= UNCHANGED_FOR)
    }
}

/// An index with the content it describes.
struct Kept {
    content: Content,
    bytes: usize,
    index: Arc<Index>,
}

/// The indexes read last, the most recently used at the end.
pub(super) struct Opened {
    kept: Mutex<Vec<Kept>>,
    limit: usize,
}

impl Default for Opened {
    fn default() -> Self {
        Self::with_limit(KEPT_BYTES)
    }
}

impl Opened {
    pub(super) fn with_limit(limit: usize) -> Self {
        Self {
            kept: Mutex::default(),
            limit,
        }
    }

    /// The index of `content`, when it is kept.
    pub(super) fn get(&self, content: Content) -> Option<Arc<Index>> {
        let mut kept = self.lock();
        let at = kept.iter().position(|entry| entry.content == content)?;
        let entry = kept.remove(at);
        let index = Arc::clone(&entry.index);
        kept.push(entry);
        Some(index)
    }

    /// Keep `index` for `content`, in place of one for other content of the same segment, and drop
    /// the indexes unused for longest until all fit the limit. An index over the limit is not kept.
    pub(super) fn keep(&self, content: Content, index: Index) {
        let bytes = index.held_bytes();
        let mut kept = self.lock();
        kept.retain(|entry| entry.content.sequence != content.sequence);
        if bytes > self.limit {
            return;
        }
        let mut held = bytes + kept.iter().map(|entry| entry.bytes).sum::<usize>();
        while held > self.limit && !kept.is_empty() {
            held -= kept.remove(0).bytes;
        }
        kept.push(Kept {
            content,
            bytes,
            index: Arc::new(index),
        });
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Kept>> {
        // The entries are complete before the lock is taken, so a panic leaves none half made.
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
