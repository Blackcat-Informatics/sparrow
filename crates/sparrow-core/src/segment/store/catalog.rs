// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The catalogue of a store's closed segments: each one's size, receipt range, pin
//! and archive mark. It is held in memory and kept in the `state` file, so that
//! opening the store reads no segment whose entry is recorded.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, PoisonError},
};

use super::{ArchiveCopy, directory::STATE_NAME, directory::STATE_TEMP};
use crate::{
    Error,
    segment::{SegmentClosed, SegmentSequence, scan},
};

/// The first line of the state file. It names the format version.
const HEADER: &str = "sparrow-segment-state 2";
/// The placeholder for an absent value in a state line.
const ABSENT: &str = "-";

/// What the catalogue knows of one closed segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    /// The file length in bytes.
    pub(super) bytes: u64,
    /// The records in the segment.
    pub(super) records: u64,
    /// The least receipt time of a record, or `None` for a segment with no record.
    pub(super) least_received_ms: Option<u64>,
    /// The greatest receipt time of a record, or `None` for a segment with no record.
    pub(super) greatest_received_ms: Option<u64>,
    /// Whether the segment is pinned: a pinned segment is never deleted.
    pub(super) pinned: bool,
    /// Whether the segment's durability is known. It is not when the segment's own
    /// sync failed: the kernel may have dropped the unwritten pages, and a later sync
    /// proves nothing about them. Such a segment is counted but is never eligible for
    /// archive.
    pub(super) durable: bool,
    /// The archive copy the caller verified, if any.
    pub(super) archive: Option<ArchiveCopy>,
}

/// Whether a segment recorded from its file is synced before it is recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Durability {
    /// The file is synced, and the entry records it as durable.
    Known,
    /// The segment's own sync failed. The file is read, not synced, and the entry is
    /// recorded with unknown durability.
    Unknown,
}

/// The receipt range of each closed segment, `None` for a segment with no record. It is a
/// copy of the entries' ranges that readers consult on their own lock, which no writer holds
/// across I/O, so a read never waits on the catalogue.
pub(super) type Ranges = Arc<Mutex<BTreeMap<SegmentSequence, Option<(u64, u64)>>>>;

/// The records of each segment the store holds. The writer thread sets the open segment's
/// count after each flush, and the catalogue replaces it with the entry's count when the
/// segment closes and drops it with the segment. Like [`Ranges`], no writer holds the lock
/// across I/O, so a read never waits on the catalogue.
pub(super) type Counts = Arc<Mutex<BTreeMap<SegmentSequence, u64>>>;

/// What the store holds, as sums. Like [`Ranges`], no holder of the lock does I/O, so a read never
/// waits on the catalogue.
pub(super) type Held = Mutex<Holdings>;

/// The figures of [`Held`]. One lock covers them all, so a segment that closes is counted either as
/// open or as closed in every read.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Holdings {
    pub(super) closed: Tally,
    /// The closed segments without an archive copy of their current length.
    pub(super) unarchived: Tally,
    /// The segment being written, once it holds a flush.
    pub(super) open: Option<OpenHolding>,
}

/// A set of closed segments, summed.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Tally {
    pub(super) bytes: u64,
    pub(super) segments: u64,
    /// The least receipt time of a record in them.
    pub(super) oldest_received_ms: Option<u64>,
}

impl Tally {
    fn add(&mut self, entry: &Entry) {
        self.bytes += entry.bytes;
        self.segments += 1;
        self.oldest_received_ms = [self.oldest_received_ms, entry.least_received_ms]
            .into_iter()
            .flatten()
            .min();
    }
}

/// The open segment as of its last flush.
#[derive(Clone, Copy, Debug)]
pub(super) struct OpenHolding {
    pub(super) sequence: SegmentSequence,
    pub(super) bytes: u64,
    pub(super) first_received_ms: Option<u64>,
}

/// The closed segments of one store directory, with their state file.
#[derive(Debug)]
pub(super) struct Catalog {
    dir: PathBuf,
    entries: BTreeMap<SegmentSequence, Entry>,
    /// The entries differ from the state file, which the next save replaces.
    dirty: bool,
    ranges: Ranges,
    counts: Counts,
    held: Arc<Held>,
}

impl Catalog {
    /// Load the catalogue of `dir` from its state file, then reconcile it with
    /// `present`, the sequences of the segment files in the directory. An entry whose
    /// file is gone is dropped. A file with no entry is read once and recorded, so a
    /// segment whose close was not recorded (a crash, or a failed close) is catalogued
    /// at open.
    ///
    /// # Errors
    /// Fails when the state file cannot be read or is malformed (the error names the
    /// file and line), when a segment file the state file does not describe cannot be
    /// synced or is refused, and when the reconciled state cannot be saved. Each of these
    /// refuses the open.
    pub(super) fn load(dir: &Path, present: &[SegmentSequence]) -> Result<Self, Error> {
        discard_temporary(dir)?;
        let path = dir.join(STATE_NAME);
        let entries = match fs::read_to_string(&path) {
            Ok(text) => parse(&text, &path)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    format!("could not read the state file {}: {error}", path.display()),
                ));
            }
        };
        let mut catalog = Self {
            dir: dir.to_path_buf(),
            entries,
            dirty: false,
            ranges: Arc::default(),
            counts: Arc::default(),
            held: Arc::default(),
        };
        catalog.publish();
        let listed: BTreeSet<SegmentSequence> = present.iter().copied().collect();
        let missing: Vec<SegmentSequence> = catalog
            .entries
            .keys()
            .filter(|sequence| !listed.contains(sequence))
            .copied()
            .collect();
        for sequence in &missing {
            let entry = &catalog.entries[sequence];
            tracing::warn!(
                %sequence,
                pinned = entry.pinned,
                archived = entry.archive.is_some(),
                "a catalogued segment file is gone; its catalogue entry is dropped"
            );
            catalog.remove_entry(*sequence);
        }
        catalog.dirty |= !missing.is_empty();
        for sequence in present {
            if !catalog.entries.contains_key(sequence) {
                catalog.add_from_file(*sequence, Durability::Known, true)?;
            }
        }
        catalog.save()?;
        Ok(catalog)
    }

    /// Record a segment that closed: its size and receipt range from the close report.
    pub(super) fn record(&mut self, closed: &SegmentClosed) {
        let pinned = self
            .entries
            .get(&closed.sequence)
            .is_some_and(|entry| entry.pinned);
        self.set_entry(
            closed.sequence,
            Entry {
                bytes: closed.bytes,
                records: closed.records,
                least_received_ms: closed.least_received_ms,
                greatest_received_ms: closed.greatest_received_ms,
                pinned,
                durable: true,
                archive: None,
            },
        );
        self.dirty = true;
    }

    /// Record a closed segment from its file: a close that failed, or a segment the
    /// state file does not describe. With [`Durability::Known`] the file is synced
    /// before it is recorded, so an entry never describes bytes that a power loss could
    /// still remove, and a segment whose sync fails is not recorded. With
    /// [`Durability::Unknown`] the file is read and recorded without a sync, because a
    /// failed sync leaves no sync that can establish durability.
    ///
    /// # Errors
    /// Fails when a known file cannot be synced, when the file cannot be read, and when
    /// the reader refuses it; the error names the file. Nothing is recorded then.
    pub(super) fn add_from_file(
        &mut self,
        sequence: SegmentSequence,
        durability: Durability,
        recover: bool,
    ) -> Result<(), Error> {
        let path = self.dir.join(sequence.file_name());
        if durability == Durability::Known {
            File::open(&path)
                .and_then(|file| file.sync_all())
                .map_err(|error| {
                    Error::new(
                        "STORAGE_FAILURE",
                        format!("could not sync {}: {error}", path.display()),
                    )
                })?;
        }
        let bytes = fs::read(&path).map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("could not read {}: {error}", path.display()),
            )
        })?;
        let length = bytes.len();
        let checked = scan::check(&bytes, sequence).map_err(|error| {
            Error::from(error).with_context(&format!(
                "the segment {} is refused and blocks the store until it is moved out of the \
                 directory",
                path.display()
            ))
        })?;
        if recover {
            tracing::info!(
                sequence = %sequence,
                records = checked.records,
                trailing_bytes = checked.trailing_bytes,
                "a segment the state file does not describe is read to its last valid frame"
            );
        }
        drop(bytes);
        let length = if recover && (checked.trailing_bytes > 0 || checked.unnamed_blobs > 0) {
            super::directory::recover_torn_tail(&self.dir, sequence)?
        } else {
            u64::try_from(length).map_err(|_| {
                Error::new(
                    "STORAGE_FAILURE",
                    format!(
                        "the segment {} is longer than the catalogue can hold",
                        path.display()
                    ),
                )
            })?
        };
        self.set_entry(
            sequence,
            Entry {
                bytes: length,
                records: checked.records,
                least_received_ms: checked.least_received_ms,
                greatest_received_ms: checked.greatest_received_ms,
                pinned: false,
                durable: durability == Durability::Known,
                archive: None,
            },
        );
        self.dirty = true;
        Ok(())
    }

    /// Set the catalogued size and records of the described segment `sequence` to what the
    /// open read from its file. They differ from the entry when a tail was recovered: a cut
    /// that dropped only a partial frame changes the length, and one that lost whole pages
    /// changes both. The receipt range is unchanged and still covers every record kept.
    ///
    /// The record count of a durable entry is not lowered. Its file was synced with those records,
    /// so fewer of them is damage, which reads report against the count.
    ///
    /// # Errors
    /// Fails when the state file cannot be saved.
    pub(super) fn set_held(
        &mut self,
        sequence: SegmentSequence,
        length: u64,
        records: u64,
    ) -> Result<(), Error> {
        let records = self.entries.get(&sequence).map_or(records, |entry| {
            if entry.durable && entry.records > records {
                tracing::warn!(
                    %sequence,
                    published = entry.records,
                    held = records,
                    "a closed segment holds fewer records than the store published for it"
                );
                entry.records
            } else {
                records
            }
        });
        if let Some(entry) = self
            .entries
            .get_mut(&sequence)
            .filter(|entry| (entry.bytes, entry.records) != (length, records))
        {
            (entry.bytes, entry.records) = (length, records);
            self.counts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(sequence, records);
            self.publish_held();
            self.dirty = true;
            self.save()?;
        }
        Ok(())
    }

    /// The sum of the closed segments' file lengths.
    pub(super) fn bytes(&self) -> u64 {
        self.entries.values().map(|entry| entry.bytes).sum()
    }

    /// Publish the sums over the entries for readers without the catalogue lock. An open segment
    /// that has an entry now is closed.
    fn publish_held(&self) {
        let (mut closed, mut unarchived) = (Tally::default(), Tally::default());
        for entry in self.entries.values() {
            closed.add(entry);
            if entry
                .archive
                .as_ref()
                .is_none_or(|copy| copy.bytes != entry.bytes)
            {
                unarchived.add(entry);
            }
        }
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.closed = closed;
        held.unarchived = unarchived;
        held.open = held
            .open
            .filter(|open| !self.entries.contains_key(&open.sequence));
    }

    /// The handle readers use to read the sums without the catalogue lock.
    pub(super) fn held(&self) -> Arc<Held> {
        Arc::clone(&self.held)
    }

    /// Set or clear the pin of a closed segment, and save the state.
    ///
    /// # Errors
    /// Fails when no closed segment has `sequence`, and when the state cannot be saved.
    pub(super) fn set_pinned(
        &mut self,
        sequence: SegmentSequence,
        pinned: bool,
    ) -> Result<(), Error> {
        let entry = self.entry_mut(sequence)?;
        if entry.pinned != pinned {
            entry.pinned = pinned;
            self.dirty = true;
        }
        self.save()
    }

    /// Record the archive copy of a closed segment, and save the state.
    ///
    /// # Errors
    /// Fails when no closed segment has `sequence`, when its durability is unknown, when
    /// the digest is not a valid digest token (see [`valid_digest`]), and when the state
    /// cannot be saved.
    pub(super) fn record_archive_copy(
        &mut self,
        sequence: SegmentSequence,
        copy: ArchiveCopy,
    ) -> Result<(), Error> {
        if !valid_digest(&copy.digest) {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "an archive digest is one non-empty ASCII token without whitespace, and is not `-`",
            ));
        }
        let entry = self.entry_mut(sequence)?;
        if !entry.durable {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                format!(
                    "the durability of segment {sequence} is unknown: its sync failed, so it is \
                     not eligible for archive"
                ),
            ));
        }
        entry.archive = Some(copy);
        self.publish_held();
        self.dirty = true;
        self.save()
    }

    /// The segments retention deletes at `now_ms`, each with its archive copy: every
    /// closed segment that is expired, unpinned and archived at its current length, and while the
    /// closed segments then hold more than `keep_bytes`, the oldest unpinned archived segments
    /// too, expired or not. No segment in `skip` is named or counted as room that is made.
    ///
    /// A segment is expired when its least receipt time plus `retention_ms` is not after `now_ms`.
    /// A segment with no record has no receipt time and is expired.
    ///
    /// The catalogue's highest segment is never named. Its sequence is the floor that keeps
    /// sequences from being reused after a restart, so the store keeps it until a higher segment
    /// closes.
    pub(super) fn retirable(
        &self,
        now_ms: u64,
        retention_ms: u64,
        keep_bytes: u64,
        skip: &BTreeSet<SegmentSequence>,
    ) -> Vec<(SegmentSequence, ArchiveCopy)> {
        let free = |sequence| !skip.contains(&sequence) && self.deletable(sequence);
        let mut candidates: Vec<(SegmentSequence, u64)> = self
            .entries
            .iter()
            .filter(|(_, entry)| expired(entry, now_ms, retention_ms))
            .filter(|(sequence, _)| free(**sequence))
            .map(|(sequence, entry)| (*sequence, entry.bytes))
            .collect();
        // Size pass: an unarchived segment is never a candidate.
        let mut held = self.bytes();
        for (_, bytes) in &candidates {
            held = held.saturating_sub(*bytes);
        }
        for (sequence, entry) in &self.entries {
            if held <= keep_bytes {
                break;
            }
            if !candidates.iter().any(|(named, _)| named == sequence) && free(*sequence) {
                candidates.push((*sequence, entry.bytes));
                held = held.saturating_sub(entry.bytes);
            }
        }
        // Every candidate is deletable, so it holds the archive mark that the pass checks.
        candidates
            .into_iter()
            .filter_map(|(sequence, _)| {
                self.entries
                    .get(&sequence)
                    .and_then(|entry| entry.archive.clone())
                    .map(|copy| (sequence, copy))
            })
            .collect()
    }

    /// Whether `sequence` can be deleted once its archive copy has been seen: it is not the highest
    /// segment, not pinned, and archived at its current length.
    fn deletable(&self, sequence: SegmentSequence) -> bool {
        self.entries.keys().next_back() != Some(&sequence)
            && self
                .entries
                .get(&sequence)
                .is_some_and(|entry| !entry.pinned && self.archived_at_length(sequence, entry))
    }

    /// Drop the archive mark of each segment in `gone`, whose copy is no longer in the archive, so
    /// the next pass copies it again and retention keeps it until then.
    ///
    /// # Errors
    /// Fails when the state cannot be saved. The marks stay dropped in memory.
    pub(super) fn forget_archive_copies(&mut self, gone: &[SegmentSequence]) -> Result<(), Error> {
        for sequence in gone {
            if let Some(entry) = self.entries.get_mut(sequence) {
                entry.archive = None;
                self.dirty = true;
            }
        }
        self.publish_held();
        self.save()
    }

    /// Delete each segment in `seen`, whose archive copy the caller has just seen, unless it was
    /// pinned or its mark changed since. The directory is synced after the deletions and the state
    /// is saved last, so a crash leaves at most an entry whose file is gone, which the next load
    /// drops.
    ///
    /// # Errors
    /// Fails when a file cannot be deleted or the directory or state cannot be synced. The
    /// deletions made before the failure stay made, and are logged with it.
    pub(super) fn retire(
        &mut self,
        seen: &[SegmentSequence],
    ) -> Result<Vec<SegmentSequence>, Error> {
        let mut deleted = Vec::with_capacity(seen.len());
        let mut outcome = Ok(());
        for sequence in seen.iter().copied() {
            if !self.deletable(sequence) {
                continue;
            }
            match self.delete(sequence) {
                Ok(()) => deleted.push(sequence),
                Err(error) => {
                    outcome = Err(error);
                    break;
                }
            }
        }
        let synced = if deleted.is_empty() {
            Ok(())
        } else {
            self.sync_dir()
        };
        let saved = self.save();
        let outcome = outcome.and(synced).and(saved);
        if let Err(error) = &outcome {
            tracing::error!(
                %error,
                ?deleted,
                "retention stopped before it finished; these segments were deleted"
            );
        }
        outcome?;
        Ok(deleted)
    }

    /// Whether the archive copy of `sequence` matches the file's current length.
    fn archived_at_length(&self, sequence: SegmentSequence, entry: &Entry) -> bool {
        let Some(copy) = &entry.archive else {
            return false;
        };
        let path = self.dir.join(sequence.file_name());
        fs::metadata(path).is_ok_and(|metadata| metadata.len() == copy.bytes)
    }

    /// The closed segments whose durability is known and whose archive copy is missing or
    /// no longer matches the file, in sequence order.
    pub(super) fn archive_candidates(&self) -> Vec<(SegmentSequence, PathBuf)> {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.durable)
            .filter(|(sequence, entry)| !self.archived_at_length(**sequence, entry))
            .map(|(sequence, _)| (*sequence, self.dir.join(sequence.file_name())))
            .collect()
    }

    /// Unlink one segment and drop its entry in memory; the caller saves the state.
    fn delete(&mut self, sequence: SegmentSequence) -> Result<(), Error> {
        let path = self.dir.join(sequence.file_name());
        fs::remove_file(&path).map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("could not delete {}: {error}", path.display()),
            )
        })?;
        // The receipt sidecar shares the segment's life, but it is advisory: a sidecar that
        // cannot be removed is reported and does not stop the segment's retirement.
        let sidecar = self.dir.join(sequence.receipts_name());
        match fs::remove_file(&sidecar) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(
                path = %sidecar.display(),
                %error,
                "a receipt sidecar could not be removed with its segment"
            ),
        }
        self.remove_entry(sequence);
        self.dirty = true;
        Ok(())
    }

    /// Insert or replace the entry of `sequence`, keeping the published ranges and counts in
    /// step.
    fn set_entry(&mut self, sequence: SegmentSequence, entry: Entry) {
        let range = range_of(&entry);
        self.counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(sequence, entry.records);
        self.entries.insert(sequence, entry);
        self.ranges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(sequence, range);
        self.publish_held();
    }

    /// Drop the entry of `sequence`, its published range and its count.
    fn remove_entry(&mut self, sequence: SegmentSequence) {
        self.entries.remove(&sequence);
        self.ranges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&sequence);
        self.counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&sequence);
        self.publish_held();
    }

    /// Rebuild the published ranges and counts from every entry.
    fn publish(&mut self) {
        self.publish_held();
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        counts.clear();
        for (sequence, entry) in &self.entries {
            counts.insert(*sequence, entry.records);
        }
        let mut ranges = self.ranges.lock().unwrap_or_else(PoisonError::into_inner);
        ranges.clear();
        for (sequence, entry) in &self.entries {
            ranges.insert(*sequence, range_of(entry));
        }
    }

    /// The handle readers use to consult the receipt ranges without the catalogue lock.
    pub(super) fn ranges(&self) -> Ranges {
        Arc::clone(&self.ranges)
    }

    /// The handle the writer thread and readers use for the record counts without the
    /// catalogue lock.
    pub(super) fn counts(&self) -> Counts {
        Arc::clone(&self.counts)
    }

    /// Whether the closed segment `sequence` is recorded as durable. A segment the catalogue does
    /// not list counts as durable: an open segment is never listed, and a failed close that could
    /// not save its entry is the limit section 4.1 of the segment store states.
    pub(super) fn is_durable(&self, sequence: SegmentSequence) -> bool {
        self.entries
            .get(&sequence)
            .is_none_or(|entry| entry.durable)
    }

    fn entry_mut(&mut self, sequence: SegmentSequence) -> Result<&mut Entry, Error> {
        self.entries.get_mut(&sequence).ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                format!("no closed segment has the sequence {sequence}"),
            )
        })
    }

    /// Write the state file when its entries changed: a temporary file, synced, renamed
    /// over the state file, then the directory synced.
    ///
    /// # Errors
    /// Fails when any step of the replacement fails; the previous state file stays in
    /// place and the entries stay dirty for the next save.
    pub(super) fn save(&mut self) -> Result<(), Error> {
        if !self.dirty {
            return Ok(());
        }
        let state = self.dir.join(STATE_NAME);
        let temporary = self.dir.join(STATE_TEMP);
        let text = render(&self.entries);
        let written = (|| -> io::Result<()> {
            let mut file = File::create(&temporary)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
            fs::rename(&temporary, &state)
        })();
        written.map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!(
                    "could not replace the state file {}: {error}",
                    state.display()
                ),
            )
        })?;
        self.sync_dir()?;
        self.dirty = false;
        Ok(())
    }

    fn sync_dir(&self) -> Result<(), Error> {
        File::open(&self.dir)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| {
                Error::new(
                    "STORAGE_FAILURE",
                    format!(
                        "could not sync the segment directory {}: {error}",
                        self.dir.display()
                    ),
                )
            })
    }
}

/// Whether `digest` is a valid archive digest: one non-empty ASCII token without
/// whitespace, and not the absent placeholder, which a state line reserves.
fn valid_digest(digest: &str) -> bool {
    !digest.is_empty() && digest != ABSENT && digest.bytes().all(|byte| byte.is_ascii_graphic())
}

/// Whether an entry is expired at `now_ms` under `retention_ms`.
fn expired(entry: &Entry, now_ms: u64, retention_ms: u64) -> bool {
    entry
        .least_received_ms
        .is_none_or(|least| least.saturating_add(retention_ms) <= now_ms)
}

/// Remove a temporary state file a crash left; the state file it would replace is
/// still the last one saved.
fn discard_temporary(dir: &Path) -> Result<(), Error> {
    match fs::remove_file(dir.join(STATE_TEMP)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::new(
            "STORAGE_FAILURE",
            format!(
                "could not remove {}: {error}",
                dir.join(STATE_TEMP).display()
            ),
        )),
    }
}

/// The state file text for `entries`.
fn render(entries: &BTreeMap<SegmentSequence, Entry>) -> String {
    let mut text = String::from(HEADER);
    text.push('\n');
    for (sequence, entry) in entries {
        let archive = entry.archive.as_ref();
        let line = format!(
            "segment {} {} {} {} {} {} {} {} {}\n",
            sequence.get(),
            entry.bytes,
            entry.records,
            optional(entry.least_received_ms),
            optional(entry.greatest_received_ms),
            u8::from(entry.pinned),
            u8::from(entry.durable),
            archive.map_or_else(|| ABSENT.to_owned(), |copy| copy.bytes.to_string()),
            archive.map_or(ABSENT, |copy| copy.digest.as_str()),
        );
        text.push_str(&line);
    }
    text
}

fn optional(value: Option<u64>) -> String {
    value.map_or_else(|| ABSENT.to_owned(), |value| value.to_string())
}

/// Parse the state file text. Every line is checked: an unknown header, a line of the
/// wrong shape, or a duplicate sequence is refused, naming the file and line.
fn parse(text: &str, path: &Path) -> Result<BTreeMap<SegmentSequence, Entry>, Error> {
    let mut lines = text.lines();
    if lines.next() != Some(HEADER) {
        return Err(malformed(
            path,
            1,
            "the header is not the one this version writes",
        ));
    }
    let mut entries = BTreeMap::new();
    for (index, line) in lines.enumerate() {
        let number = index + 2;
        let (sequence, entry) =
            parse_line(line).map_err(|detail| malformed(path, number, detail))?;
        if entries.insert(sequence, entry).is_some() {
            return Err(malformed(path, number, "the sequence appears twice"));
        }
    }
    Ok(entries)
}

fn parse_line(line: &str) -> Result<(SegmentSequence, Entry), &'static str> {
    let fields: Vec<&str> = line.split_whitespace().collect();
    let [
        tag,
        sequence,
        bytes,
        records,
        least,
        greatest,
        pinned,
        durable,
        archive_bytes,
        archive_digest,
    ] = fields.as_slice()
    else {
        return Err("the line does not have ten fields");
    };
    if *tag != "segment" {
        return Err("the line does not start with segment");
    }
    let archive = match (*archive_bytes, *archive_digest) {
        (ABSENT, ABSENT) => None,
        (length, digest) if valid_digest(digest) => Some(ArchiveCopy {
            bytes: number(length)?,
            digest: digest.to_owned(),
        }),
        _ => return Err("the archive fields are neither both absent nor both present"),
    };
    let pinned = flag(pinned, "the pin field is not 0 or 1")?;
    let durable = flag(durable, "the durability field is not 0 or 1")?;
    if !durable && archive.is_some() {
        return Err("a segment of unknown durability has an archive mark");
    }
    Ok((
        SegmentSequence::new(number(sequence)?),
        Entry {
            bytes: number(bytes)?,
            records: number(records)?,
            least_received_ms: optional_number(least)?,
            greatest_received_ms: optional_number(greatest)?,
            pinned,
            durable,
            archive,
        },
    ))
}

fn flag(field: &str, detail: &'static str) -> Result<bool, &'static str> {
    match field {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(detail),
    }
}

fn number<T: FromStr>(field: &str) -> Result<T, &'static str> {
    field.parse().map_err(|_| "a numeric field is not a number")
}

fn optional_number(field: &str) -> Result<Option<u64>, &'static str> {
    if field == ABSENT {
        Ok(None)
    } else {
        number(field).map(Some)
    }
}

fn malformed(path: &Path, line: usize, detail: &str) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!(
            "the state file {} is malformed at line {line}: {detail}; move it out of the \
             directory to rebuild the catalogue from the segment files, which drops every \
             pin and archive mark",
            path.display()
        ),
    )
}

/// The receipt range an entry publishes: `None` for a segment with no record.
fn range_of(entry: &Entry) -> Option<(u64, u64)> {
    entry.least_received_ms.zip(entry.greatest_received_ms)
}
