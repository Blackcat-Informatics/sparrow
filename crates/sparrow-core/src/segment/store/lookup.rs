// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Finding the records of one accepted request by its identity: the digest of its bytes,
//! its request identifier, or the producer attempt that sent it. The identity lives in each
//! segment's receipt sidecar, so a lookup walks sidecars; no index is kept.

use super::{SegmentStore, directory};
use crate::{
    Error,
    segment::{Ordinal, SegmentSequence, receipts},
};
use std::{collections::BTreeSet, fs, ops::Range, path::Path};
use thin_rust_hex as hex;

/// The identity a lookup searches for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiptKey {
    /// The BLAKE3 digest of the request's record bytes.
    Digest([u8; 32]),
    /// The request identifier.
    Request(String),
    /// A producer attempt: the producer instance and a sequence the attempt carried.
    Attempt {
        /// The producer instance.
        instance: [u8; 16],
        /// A sequence inside the attempt's first and last.
        sequence: u64,
    },
}

impl ReceiptKey {
    /// The digest key of a payload identifier: `blake3:` and 64 lower-case hexadecimal digits.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` for any other text.
    pub fn from_payload_id(id: &str) -> Result<Self, Error> {
        id.strip_prefix("blake3:")
            .and_then(hex::decode_32_canonical)
            .map(Self::Digest)
            .ok_or_else(|| {
                Error::new(
                    "INVALID_ARGUMENT",
                    "a payload id is `blake3:` and 64 lower-case hexadecimal digits",
                )
            })
    }
}

/// One accepted batch that matched, with its records when its segment is held locally.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiptMatch {
    /// The batch's recorded identity and where its records sit.
    pub entry: receipts::Entry,
    /// The batch's records, in ordinal order, read from the local segment or else from its
    /// archived copy. `None` only when the segment is neither local nor in the archive scope.
    pub records: Option<Vec<(Ordinal, Vec<u8>)>>,
}

/// Where a lookup reads archived sidecars from.
#[derive(Clone, Copy, Debug)]
pub enum ArchiveScope<'a> {
    /// No archive is configured, so there is no archived scope to read.
    NotConfigured,
    /// The store's archive directory, listed for retired segments and their sidecars.
    Directory(&'a Path),
    /// An archive is configured but cannot be read; the reason is named in the answer.
    Unreadable(&'a str),
}

/// The answer of a lookup and what it read to give it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lookup {
    /// The batches that matched, in segment and ordinal order.
    pub matches: Vec<ReceiptMatch>,
    /// Sidecar entries examined.
    pub receipts_read: u64,
    /// Sidecars opened and read, local and archived.
    pub sidecars_read: u64,
    /// Segments in scope, local or archived, whose sidecar is missing, unreadable or of another version:
    /// their identities are not recorded, so "no match" says nothing about them.
    pub without_receipts: Vec<SegmentSequence>,
    /// Segments whose sidecar ends in a torn entry; the entries before it were read.
    pub torn: Vec<SegmentSequence>,
    /// Whether the archived scope was read: true when no archive is configured or the archive
    /// directory was listed. A missing archive directory is not read. Segments retired locally
    /// are visible only through the archive.
    pub archive_read: bool,
    /// Why the archive could not be read, when it is configured and unreadable.
    pub archive_note: Option<String>,
}

impl Lookup {
    /// Whether every segment in scope was read in full, so that an empty `matches` means the
    /// identity was not accepted in the window. An archive that was not read leaves retired
    /// segments unread, so it is not complete. A batch counted in
    /// [`StoreStats::unrecorded_receipts`](super::StoreStats::unrecorded_receipts) is the
    /// exception: its sidecar reads in full without it.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.archive_read && self.without_receipts.is_empty() && self.torn.is_empty()
    }

    /// The parts of the scope that were not read, in words a caller can show: the segments whose
    /// sidecar is missing or torn, and whether the archive was not read. Empty when `is_complete`.
    #[must_use]
    pub fn unread_parts(&self) -> String {
        let mut parts = Vec::new();
        if !self.without_receipts.is_empty() {
            let names: Vec<String> = self
                .without_receipts
                .iter()
                .map(ToString::to_string)
                .collect();
            parts.push(format!(
                "segments without a readable receipt sidecar: {}",
                names.join(", ")
            ));
        }
        if !self.torn.is_empty() {
            let names: Vec<String> = self.torn.iter().map(ToString::to_string).collect();
            parts.push(format!(
                "segments with a torn receipt sidecar: {}",
                names.join(", ")
            ));
        }
        if !self.archive_read {
            let note = self.archive_note.as_deref().unwrap_or("not listed");
            parts.push(format!("the archive was not read: {note}"));
        }
        parts.join("; ")
    }
}

fn matches(key: &ReceiptKey, entry: &receipts::Entry) -> bool {
    match key {
        ReceiptKey::Digest(digest) => &entry.digest == digest,
        ReceiptKey::Request(id) => &entry.request_id == id,
        ReceiptKey::Attempt { instance, sequence } => entry
            .attempt
            .as_ref()
            .is_some_and(|a| &a.instance == instance && (a.first..=a.last).contains(sequence)),
    }
}

impl SegmentStore {
    /// Find the accepted batches carrying `key`, among those received in `window`
    /// (`from_ms..to_ms`, Unix milliseconds), or among all of them when `window` is `None`.
    ///
    /// Local segments whose receipt range lies outside the window are not opened. Sidecars in
    /// `archive` whose segment is no longer local are read as well, and their matches' records
    /// come from the archived copy of the segment. The result states which segments could not be read, so that an empty answer
    /// is never mistaken for an absent request: see [`Lookup::is_complete`].
    ///
    /// # Errors
    /// `STORAGE_FAILURE` when the directory or the archive directory cannot be listed, and
    /// when a matching segment's records cannot be read.
    pub fn find_receipts(
        &self,
        key: &ReceiptKey,
        window: Option<Range<u64>>,
        archive: ArchiveScope<'_>,
    ) -> Result<Lookup, Error> {
        self.find_receipts_cancellable(key, window, archive, &crate::QueryCancellation::default())
    }

    /// As [`SegmentStore::find_receipts`]. `cancellation` is checked before each sidecar is read
    /// and before the records of each match are read.
    ///
    /// # Errors
    /// As [`SegmentStore::find_receipts`], and `CANCELLED` when `cancellation` ends the lookup.
    pub fn find_receipts_cancellable(
        &self,
        key: &ReceiptKey,
        window: Option<Range<u64>>,
        archive: ArchiveScope<'_>,
        cancellation: &crate::QueryCancellation,
    ) -> Result<Lookup, Error> {
        let mut lookup = Lookup::default();
        let local = directory::segment_sequences(&self.dir)?;
        let ranges = self
            .ranges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for sequence in &local {
            if let (Some(window), Some(range)) = (&window, ranges.get(sequence)) {
                // A closed segment with no record, or one received wholly outside the window.
                let outside = range
                    .is_none_or(|(least, greatest)| greatest < window.start || least >= window.end);
                if outside {
                    continue;
                }
            }
            cancellation.checkpoint()?;
            let path = self.dir.join(sequence.receipts_name());
            Self::read_sidecar(&mut lookup, *sequence, &path, key, window.as_ref());
        }
        match archive {
            ArchiveScope::NotConfigured => lookup.archive_read = true,
            ArchiveScope::Unreadable(cause) => {
                lookup.archive_read = false;
                lookup.archive_note = Some(cause.to_owned());
            }
            ArchiveScope::Directory(root) => {
                let retired = Self::archived_sequences(&mut lookup, root, &local)?;
                for sequence in retired {
                    cancellation.checkpoint()?;
                    let path = root.join(sequence.receipts_name());
                    Self::read_sidecar(&mut lookup, sequence, &path, key, window.as_ref());
                }
            }
        }
        lookup
            .matches
            .sort_by_key(|m| (m.entry.sequence, m.entry.ordinals.start));
        for found in &mut lookup.matches {
            cancellation.checkpoint()?;
            let (sequence, first, end) = (
                found.entry.sequence,
                found.entry.ordinals.start.get(),
                found.entry.ordinals.end.get(),
            );
            found.records = if self.dir.join(sequence.file_name()).exists() {
                Some(self.records_between(sequence, first, end)?)
            } else if let ArchiveScope::Directory(root) = archive {
                Some(Self::read_records_at(
                    &root.join(sequence.file_name()),
                    sequence,
                    first,
                    end,
                )?)
            } else {
                None
            };
        }
        Ok(lookup)
    }

    /// The archived segments that are not local, and whether the archive was listed, recorded in
    /// `lookup`. A segment is in scope when its file or its sidecar is there, so one archived
    /// without its sidecar is found unread. A directory that does not exist is not read.
    fn archived_sequences(
        lookup: &mut Lookup,
        root: &Path,
        local: &[SegmentSequence],
    ) -> Result<BTreeSet<SegmentSequence>, Error> {
        let names = match fs::read_dir(root) {
            Ok(names) => names,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                lookup.archive_read = false;
                lookup.archive_note = Some(format!("{} does not exist", root.display()));
                return Ok(BTreeSet::new());
            }
            Err(error) => {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    format!("archive directory {}: {error}", root.display()),
                ));
            }
        };
        let mut retired = BTreeSet::new();
        for item in names {
            let item = item.map_err(|error| {
                Error::new(
                    "STORAGE_FAILURE",
                    format!("archive directory {}: {error}", root.display()),
                )
            })?;
            let name = item.file_name();
            let listed =
                directory::sequence_of(&name).or_else(|| directory::sidecar_sequence_of(&name));
            retired.extend(listed.filter(|sequence| !local.contains(sequence)));
        }
        lookup.archive_read = true;
        Ok(retired)
    }

    /// Read one sidecar into `lookup`. A sidecar that cannot be read, local or archived, is
    /// recorded as unread, so an empty answer over that segment is never reported as complete.
    fn read_sidecar(
        lookup: &mut Lookup,
        sequence: SegmentSequence,
        path: &Path,
        key: &ReceiptKey,
        window: Option<&Range<u64>>,
    ) {
        let Some(read) = fs::read(path)
            .ok()
            .and_then(|bytes| receipts::decode(&bytes))
        else {
            lookup.without_receipts.push(sequence);
            return;
        };
        lookup.sidecars_read += 1;
        if read.torn {
            lookup.torn.push(sequence);
        }
        for entry in read.entries {
            lookup.receipts_read += 1;
            if window.is_some_and(|w| !w.contains(&entry.received_at_ms)) {
                continue;
            }
            if matches(key, &entry) {
                lookup.matches.push(ReceiptMatch {
                    entry,
                    records: None,
                });
            }
        }
    }
}
