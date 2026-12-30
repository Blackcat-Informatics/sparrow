// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Reads of the segments that retention deleted locally, from their archived copies.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, fs,
    io::ErrorKind,
    ops::Range,
    path::PathBuf,
    sync::{OnceLock, PoisonError},
};

use super::{ArchiveScope, SegmentStore, directory};
use crate::{
    Error,
    segment::{SegmentSequence, layout::RECEIVED_AT_MS_MAX},
};

/// Whether the archive can be read now, or the reason it cannot.
type Check = Box<dyn Fn() -> Result<(), String> + Send + Sync>;

/// How far the clock can have been set back while a segment was open for a search to still find the
/// segment by the receipt times of its records: an hour.
const SET_BACK_MS: u64 = 60 * 60 * 1000;

/// The archive of one store.
#[derive(Default)]
pub(super) struct Archived {
    /// The directory that holds the store's archived segments, and whether it can be read now.
    place: OnceLock<(PathBuf, Check)>,
}

impl fmt::Debug for Archived {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Archived")
            .field("directory", &self.place.get().map(|(dir, _)| dir))
            .finish_non_exhaustive()
    }
}

/// How a read reaches the archive, decided when the read starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArchiveAccess {
    /// No archive is configured.
    NotConfigured,
    /// The directory that holds the store's archived segments.
    Directory(PathBuf),
    /// An archive is configured and cannot be read, for this reason.
    Unreadable(String),
}

impl ArchiveAccess {
    /// The scope that a lookup by identity takes.
    #[must_use]
    pub fn scope(&self) -> ArchiveScope<'_> {
        match self {
            Self::NotConfigured => ArchiveScope::NotConfigured,
            Self::Directory(path) => ArchiveScope::Directory(path),
            Self::Unreadable(cause) => ArchiveScope::Unreadable(cause),
        }
    }
}

/// How far a scan covered the segments that retention deleted locally.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArchiveCoverage {
    /// No archive is configured, and none was read.
    NotConfigured,
    /// The archive was listed, and each archived segment that the scan reached and could not leave
    /// out was read.
    Read,
    /// The archive was not read.
    Unread {
        /// The newest local segment. Every segment that was not read is older. Its records can have
        /// been received later, because the clock can have been set back between the two.
        newest: Option<SegmentSequence>,
        /// Why it was not read.
        reason: String,
    },
}

impl ArchiveCoverage {
    /// The time in Unix milliseconds before which a record can be in a segment that the scan did
    /// not read, or 0 when it read every one. `floor_ms` is the retention floor, which bounds the
    /// time only when no archive is configured. An archive that was not read gives no bound, so the
    /// time is the last receipt time that a segment can hold.
    #[must_use]
    pub fn unread_before_ms(&self, floor_ms: u64) -> u64 {
        match self {
            Self::Read => 0,
            Self::NotConfigured => floor_ms,
            Self::Unread { .. } => RECEIVED_AT_MS_MAX,
        }
    }
}

impl SegmentStore {
    /// Whether segment `sequence` can be read, from its local file or its copy in `archive`.
    ///
    /// # Errors
    /// `STORAGE_FAILURE` when a file cannot be read, and when the segment is not local and the
    /// archive cannot be read or its directory does not exist.
    pub(crate) fn holds(
        &self,
        sequence: SegmentSequence,
        archive: &ArchiveAccess,
    ) -> Result<bool, Error> {
        let found = self.segment_file(sequence, || archive.clone())?.is_some();
        match archive {
            ArchiveAccess::Directory(root) if !found && !root.is_dir() => Err(Error::new(
                "STORAGE_FAILURE",
                format!(
                    "segment {sequence} is not local, and {} does not exist",
                    root.display()
                ),
            )),
            _ => Ok(found),
        }
    }

    /// The segments from `from` on that a replay must find, with the least records of each, and the
    /// highest segment that only the archive holds. They are the segments whose records the store
    /// published, those the catalogue names and those the archive lists.
    ///
    /// # Errors
    /// `STORAGE_FAILURE` when the segments cannot be listed, when one of them is neither local nor in
    /// the archive, and when one is not local and the archive cannot be read.
    pub(crate) fn expected_from(
        &self,
        from: SegmentSequence,
    ) -> Result<(BTreeMap<SegmentSequence, u64>, Option<SegmentSequence>), Error> {
        let (_, mut expected) = self.published_from(from);
        // Listed before the archive, so that a segment retired in between is in one of the lists.
        let mut local = directory::segment_sequences(&self.dir)?;
        local.sort_unstable();
        let access = self.archive_access();
        let (archived, _) = self.archived_segments(&access, &local, None, || Ok(()))?;
        for sequence in expected.keys() {
            if local.binary_search(sequence).is_err()
                && !archived.contains(sequence)
                && self.segment_file(*sequence, || access.clone())?.is_none()
            {
                return Err(super::lost(*sequence));
            }
        }
        for sequence in archived.range(from..) {
            // The archive states no count, so only the presence of such a segment is checked.
            expected.entry(*sequence).or_insert(0);
        }
        Ok((expected, archived.last().copied()))
    }

    /// Whether the next record can go to a segment that is not above `sequence`, which is above
    /// every local segment: into the open one, or into a new one numbered by a clock that is behind.
    pub(crate) fn can_append_below(&self, sequence: SegmentSequence) -> bool {
        let open = self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .open
            .is_some();
        open || self.clock.now_ms() <= sequence.get()
    }

    /// Read the segments that retention deletes from their copies in `dir`. `check` runs at the
    /// start of each read that needs the archive, and its error is the reason the archive is
    /// reported as unread.
    ///
    /// # Errors
    /// Fails with `INVALID_ARGUMENT` when the store reads an archive already.
    pub fn read_archive(
        &self,
        dir: PathBuf,
        check: impl Fn() -> Result<(), String> + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.archived
            .place
            .set((dir, Box::new(check)))
            .map_err(|_| Error::new("INVALID_ARGUMENT", "the store reads an archive already"))
    }

    /// Where the store reads archived segments, checked now.
    #[must_use]
    pub fn archive_access(&self) -> ArchiveAccess {
        match self.archived.place.get() {
            None => ArchiveAccess::NotConfigured,
            Some((dir, check)) => match check() {
                Ok(()) => ArchiveAccess::Directory(dir.clone()),
                Err(cause) => ArchiveAccess::Unreadable(cause),
            },
        }
    }

    /// The archived segments that are not in `local`, and how far they cover what retention
    /// deleted. With `received`, a segment is left out when no record of it can be in the range.
    pub(super) fn archived_segments(
        &self,
        access: &ArchiveAccess,
        local: &[SegmentSequence],
        received: Option<&Range<u64>>,
        mut checkpoint: impl FnMut() -> Result<(), Error>,
    ) -> Result<(BTreeSet<SegmentSequence>, ArchiveCoverage), Error> {
        let unread = |reason: String| ArchiveCoverage::Unread {
            // Retention can delete any segment but the newest closed one, in any order.
            newest: local.last().copied(),
            reason,
        };
        let root = match access {
            ArchiveAccess::NotConfigured => {
                return Ok((BTreeSet::new(), ArchiveCoverage::NotConfigured));
            }
            ArchiveAccess::Unreadable(cause) => {
                return Ok((BTreeSet::new(), unread(cause.clone())));
            }
            ArchiveAccess::Directory(root) => root,
        };
        let failed = |error: &std::io::Error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("archive directory {}: {error}", root.display()),
            )
        };
        let names = match fs::read_dir(root) {
            Ok(names) => names,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let reason = format!("{} does not exist", root.display());
                return Ok((BTreeSet::new(), unread(reason)));
            }
            Err(error) => return Err(failed(&error)),
        };
        let mut listed = BTreeSet::new();
        for item in names {
            let name = item.map_err(|error| failed(&error))?.file_name();
            listed.extend(
                directory::sequence_of(&name)
                    .filter(|sequence| local.binary_search(sequence).is_err()),
            );
        }
        let mut kept = listed.clone();
        if let Some(received) = received {
            let mut every: Vec<_> = local.iter().chain(&listed).copied().collect();
            every.sort_unstable();
            for (index, sequence) in every.iter().enumerate() {
                if !listed.contains(sequence) {
                    continue;
                }
                checkpoint()?;
                let before = index.checked_sub(1).and_then(|index| every.get(index));
                let after = every.get(index + 1);
                // The catalogue knows a segment whose records are not where its sequence puts them.
                if misses((before, *sequence, after), received)
                    && !self.rollset.can_hold(*sequence, received)
                {
                    kept.remove(sequence);
                }
            }
        }
        Ok((kept, ArchiveCoverage::Read))
    }

    /// The file of `sequence` and its length: the local one, or with `access` its archived copy.
    /// `None` when there is neither.
    ///
    /// # Errors
    /// `STORAGE_FAILURE` when a file cannot be read, and when the segment is not local and the
    /// archive cannot be read.
    pub(super) fn segment_file(
        &self,
        sequence: SegmentSequence,
        access: impl FnOnce() -> ArchiveAccess,
    ) -> Result<Option<(PathBuf, u64)>, Error> {
        let at = |path: PathBuf| match fs::metadata(&path) {
            Ok(meta) => Ok(Some((path, meta.len()))),
            Err(source) if source.kind() == ErrorKind::NotFound => Ok(None),
            Err(source) => Err(super::unread(sequence, &source)),
        };
        if let Some(found) = at(self.dir.join(sequence.file_name()))? {
            return Ok(Some(found));
        }
        match access() {
            ArchiveAccess::NotConfigured => Ok(None),
            ArchiveAccess::Directory(root) => at(root.join(sequence.file_name())),
            ArchiveAccess::Unreadable(cause) => Err(Error::new(
                "STORAGE_FAILURE",
                format!("segment {sequence} is not local, and the archive cannot be read: {cause}"),
            )),
        }
    }
}

/// Whether the archived segment `sequence`, held between the segments `before` and `after`, can hold
/// no record received within `received`.
///
/// The store takes a sequence and the receipt times from one clock, so the times of a segment lie
/// between its sequence and the one after it, unless the clock was set back. A clock that is behind
/// the last sequence when a segment is created gives the next number, so two adjacent numbers show
/// it, and such a segment is never left out. A clock that was set back while a segment was open shows
/// nowhere in the sequences. Such a segment is found when the clock was set back by at most
/// [`SET_BACK_MS`].
///
/// The receipt sidecar is no evidence here: it is advisory, and can lack the entries of a batch.
fn misses(
    (before, sequence, after): (
        Option<&SegmentSequence>,
        SegmentSequence,
        Option<&SegmentSequence>,
    ),
    received: &Range<u64>,
) -> bool {
    let adjacent = |lower: u64, upper: u64| lower.checked_add(1) == Some(upper);
    let next = after.map_or(u64::MAX, |after| after.get());
    if before.is_some_and(|before| adjacent(before.get(), sequence.get()))
        || adjacent(sequence.get(), next)
    {
        return false;
    }
    next.saturating_add(SET_BACK_MS) < received.start
        || sequence.get().saturating_sub(SET_BACK_MS) >= received.end
}
