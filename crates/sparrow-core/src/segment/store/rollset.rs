// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The roll-set catalogue of the closed segments: the receipt and source time range of each one, in
//! one PF-rollset file. It lets a read leave out a segment without opening it.
//!
//! The file is derived from the segments. One that is missing, damaged or behind is written again
//! from them, and a segment it does not list is read. It names no location and decides no deletion:
//! the state file is the authority for both.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::ErrorKind,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard, OnceLock, PoisonError},
};

use purrdf::gts::v2::{
    LiteralValue, ReadLimits, SignatureInputs, Term,
    roll_set::{
        AuthoredBinding, Bounds, Catalogue, CatalogueBinding, CatalogueSettings, CatalogueWriter,
        MemberIdentity, RollSetMember, read_catalogue,
    },
};

use super::{ArchiveAccess, SegmentStore, directory, opened::Content};
use crate::{
    Error,
    segment::{SegmentSequence, scan},
};

/// The catalogue node. One file describes one store, so the name needs no store identity.
const NODE: &str = "urn:sparrow:segments";
/// The IRI of a member before its sequence, which has 20 decimal digits.
const MEMBER: &str = "urn:sparrow:segment:";
/// The receipt time that orders the members, in Unix milliseconds.
const RECEIVED: &str = "urn:sparrow:vocab:receivedMs";
/// The least and greatest source time of a member, in Unix milliseconds.
const EVENTS: [&str; 2] = [
    "urn:sparrow:vocab:eventFromMs",
    "urn:sparrow:vocab:eventToMs",
];

/// The segment bytes that one pass reads for the catalogue. A pass reads at least one segment that
/// needs it, so a segment over the bound is catalogued too.
const PASS_BYTES: u64 = 64 * 1024 * 1024;

/// What the catalogue says of one closed segment.
#[derive(Clone, Copy, Debug)]
struct Member {
    /// The place of the entry in the file, from 1.
    ordinal: u64,
    /// The least and greatest receipt time, in Unix milliseconds.
    received: Bounds,
    /// The records of the segment file that was catalogued, as its entry counts them.
    records: u64,
    /// The least and greatest source time, in Unix milliseconds, when every record has one.
    events: Option<Bounds>,
    /// The file that was compared with the entry, and whether it agreed.
    checked: Option<Checked>,
}

/// The comparison of one file with its entry.
#[derive(Clone, Copy, Debug)]
struct Checked {
    content: Content,
    agrees: bool,
}

/// What one catalogue pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CataloguePass {
    /// Segments added to the catalogue.
    pub added: u64,
    /// Listed segments whose file was compared with its entry and agreed.
    pub confirmed: u64,
    /// Listed segments whose file is another than the catalogued one. Reads open them.
    pub changed: u64,
    /// Whether the pass reached its bound with segments left for the next one.
    pub behind: bool,
    /// Segments that could not be read this pass, listed or awaiting an entry; the next pass tries
    /// them again.
    pub unread: u64,
}

/// The catalogue of one store.
#[derive(Debug, Default)]
pub(super) struct RollSet {
    path: OnceLock<PathBuf>,
    /// Held by the pass that writes the file. Reads never take it.
    author: Mutex<Author>,
    /// The entries. No holder of the lock does I/O.
    members: Mutex<BTreeMap<SegmentSequence, Member>>,
}

/// The state of the thread that writes the catalogue.
#[derive(Debug, Default)]
struct Author {
    writer: Option<CatalogueWriter<'static, File>>,
    /// Segments that have no entry because they hold no record or are not one sound segment.
    left_out: BTreeSet<SegmentSequence>,
}

/// How a read of a segment that is about to start can be left out, and what a read must find.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Window<'a> {
    pub(super) received: Option<&'a Range<u64>>,
    pub(super) events: Option<&'a Range<u64>>,
    /// The segments that the read must find within its span, with the least records of each. A read
    /// that finds less fails before it visits a record of the segment.
    pub(super) published: Option<&'a BTreeMap<SegmentSequence, u64>>,
}

impl RollSet {
    /// Whether the entry of `sequence` says that a record can have been received in `received`.
    /// Without an entry it says nothing.
    pub(super) fn can_hold(&self, sequence: SegmentSequence, received: &Range<u64>) -> bool {
        self.member(sequence)
            .is_some_and(|member| !apart(member.received, received))
    }

    /// Whether `sequence` has no record that `window` selects. It is so only by an entry that this
    /// process compared with the file `now` finds. An entry of another file is compared again by the
    /// next pass.
    pub(super) fn misses(
        &self,
        sequence: SegmentSequence,
        window: Window<'_>,
        now: impl FnOnce() -> Option<Content>,
    ) -> bool {
        let Some(member) = self.member(sequence) else {
            return false;
        };
        let received = window
            .received
            .is_some_and(|received| apart(member.received, received));
        let events = window
            .events
            .zip(member.events)
            .is_some_and(|(events, held)| apart(held, events));
        if !received && !events {
            return false;
        }
        let Some(checked) = member.checked else {
            return false;
        };
        let content = now();
        if content.is_some_and(|content| content != checked.content) {
            self.set_checked(sequence, None);
        }
        checked.agrees && content == Some(checked.content)
    }

    /// The records and the receipt bounds listed for `sequence`.
    pub(super) fn published(&self, sequence: SegmentSequence) -> Option<(u64, (u64, u64))> {
        let member = self.member(sequence)?;
        Some((
            member.records,
            (member.received.first(), member.received.last()),
        ))
    }

    /// The catalogued segments that are not in `local` and can hold a record received in `received`.
    pub(super) fn away(
        &self,
        local: &[SegmentSequence],
        received: &Range<u64>,
    ) -> Vec<SegmentSequence> {
        self.lock()
            .iter()
            .filter(|(sequence, member)| {
                local.binary_search(sequence).is_err() && !apart(member.received, received)
            })
            .map(|(sequence, _)| *sequence)
            .collect()
    }

    /// The records of each catalogued segment from `from` on.
    pub(super) fn records_from(&self, from: SegmentSequence) -> BTreeMap<SegmentSequence, u64> {
        self.lock()
            .range(from..)
            .map(|(sequence, member)| (*sequence, member.records))
            .collect()
    }

    fn member(&self, sequence: SegmentSequence) -> Option<Member> {
        self.lock().get(&sequence).copied()
    }

    fn set_checked(&self, sequence: SegmentSequence, checked: Option<Checked>) {
        if let Some(member) = self.lock().get_mut(&sequence) {
            member.checked = checked;
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<SegmentSequence, Member>> {
        // Each entry is complete before the lock is taken, so a panic leaves none half made.
        self.members.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether `held`, which includes both ends, and the half-open `wanted` have no instant in common.
fn apart(held: Bounds, wanted: &Range<u64>) -> bool {
    held.last() < wanted.start || held.first() >= wanted.end
}

impl SegmentStore {
    /// Keep the roll-set catalogue of the closed segments in the file `path`, outside the segment
    /// directory, and read the entries it has. Call this before the first read of the store, so that
    /// a listed segment that was lost while the store was closed is known to be missing. A missing
    /// file, or one that is not a whole catalogue, is started empty, and
    /// [`SegmentStore::catalogue_pass`] fills it. This reads no segment.
    ///
    /// The file is derived, so one that cannot be read or started is no error: it is logged, the
    /// store has no entries, and the next pass tries it again.
    ///
    /// # Errors
    /// Fails with `INVALID_ARGUMENT` when the store has a catalogue already.
    pub fn keep_catalogue(&self, path: PathBuf) -> Result<(), Error> {
        // Taken before the path is set, so no pass reads the file at the same time.
        let mut author = self
            .rollset
            .author
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.rollset
            .path
            .set(path.clone())
            .map_err(|_| Error::new("INVALID_ARGUMENT", "the store has a catalogue already"))?;
        match self.open_catalogue(&path) {
            Ok(writer) => author.writer = Some(writer),
            Err(error) => {
                tracing::warn!(%error, "the segment catalogue was not loaded; until a pass loads it, segments that only it lists are not known to be missing");
            }
        }
        Ok(())
    }

    /// Bring the catalogue up to the closed segments, local and archived, and compare listed files
    /// with their entries. A pass after a failed load or a failed pass reads the file again; one
    /// that is not a whole catalogue is started again. Each segment that needs an entry or a
    /// comparison is read whole, one at a time and up to a bound per pass, so this belongs on a
    /// thread that intake does not wait for.
    ///
    /// Without [`SegmentStore::keep_catalogue`] it does nothing.
    ///
    /// # Errors
    /// Fails when the catalogue cannot be read, written or synced, when an entry cannot be compared
    /// with its segment file, or when the segment directory
    /// cannot be listed, or the archive directory exists and cannot be listed. An archive directory
    /// that is missing is not an error: its segments are not listed. A segment that cannot be read is
    /// skipped and counted in [`CataloguePass::unread`]; the entries made before a failure stay, and
    /// the next pass goes on.
    pub fn catalogue_pass(&self) -> Result<CataloguePass, Error> {
        let mut pass = CataloguePass::default();
        let Some(path) = self.rollset.path.get() else {
            return Ok(pass);
        };
        let mut author = self
            .rollset
            .author
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut writer = match author.writer.take() {
            Some(writer) => writer,
            None => self.open_catalogue(path)?,
        };
        let outcome = self.advance(path, &mut writer, &mut author, &mut pass);
        // A writer that refused an append takes no other, and the next pass reads the file again.
        outcome?;
        author.writer = Some(writer);
        Ok(pass)
    }

    fn advance(
        &self,
        path: &Path,
        writer: &mut CatalogueWriter<'static, File>,
        author: &mut Author,
        pass: &mut CataloguePass,
    ) -> Result<(), Error> {
        let access = self.archive_access();
        let mut local = directory::segment_sequences(&self.dir)?;
        local.sort_unstable();
        let mut every: BTreeSet<_> = self
            .ranges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .collect();
        // Listed on every pass: a segment that an archive pass copied and retention then deleted has
        // left the local listing, and only the archive still names it.
        let (archived, _) = self.archived_segments(&access, &local, None, || Ok(()))?;
        every.extend(archived);
        let mut left = PASS_BYTES;
        let mut next = self.rollset.lock().len() as u64 + 1;
        let missing: Vec<_> = every
            .into_iter()
            .filter(|sequence| !author.left_out.contains(sequence))
            .filter(|sequence| self.rollset.member(*sequence).is_none())
            .collect();
        for sequence in missing {
            // A pass reads at most PASS_BYTES. A segment longer than what is left waits for the next
            // pass, unless this pass has read nothing yet, so one segment above the bound still goes.
            let length = match self.segment_file(sequence, || access.clone()) {
                Ok(Some((_, length))) => length,
                Ok(None) => continue,
                Err(error) => {
                    pass.unread += 1;
                    tracing::warn!(%sequence, %error, "a segment cannot be read for the catalogue; the next pass tries it again");
                    continue;
                }
            };
            if left < PASS_BYTES && length > left {
                pass.behind = true;
                break;
            }
            // A segment that cannot be read is skipped, so the others still get entries.
            let (content, bytes) = match self.whole_segment(sequence, &access) {
                Ok(Some(found)) => found,
                Ok(None) => continue,
                Err(error) => {
                    pass.unread += 1;
                    tracing::warn!(%sequence, %error, "a segment cannot be read for the catalogue; the next pass tries it again");
                    continue;
                }
            };
            left = left.saturating_sub(bytes.len() as u64);
            let Some(summary) = scan::summary(&bytes, sequence) else {
                tracing::debug!(%sequence, "a segment has no catalogue entry and is always read");
                author.left_out.insert(sequence);
                continue;
            };
            let failed = |cause: String| catalogue_failure(path, &cause);
            let bounds =
                |(first, last)| Bounds::new(first, last).map_err(|error| failed(error.to_string()));
            let received = bounds(summary.received_ms)?;
            let events = summary.event_ms.map(bounds).transpose()?;
            let member = RollSetMember::new(
                MemberIdentity::new(&format!("{MEMBER}{sequence}"))
                    .map_err(|error| failed(error.to_string()))?,
                next,
                received,
                events,
                summary.records,
                *thin_rust_blake3::hash(&bytes).as_bytes(),
            )
            .map_err(|error| failed(error.to_string()))?;
            writer
                .append(&member, &summary.head, AuthoredBinding::Bytes)
                .map_err(|error| failed(error.to_string()))?;
            self.rollset.lock().insert(
                sequence,
                Member {
                    ordinal: next,
                    received,
                    events,
                    records: summary.records,
                    checked: content.is_settled().then_some(Checked {
                        content,
                        agrees: true,
                    }),
                },
            );
            next += 1;
            pass.added += 1;
        }
        if pass.added > 0 {
            File::open(path)
                .and_then(|file| file.sync_data())
                .map_err(|error| catalogue_failure(path, &error.to_string()))?;
        }
        self.confirm(path, &local, &access, left, pass)
    }

    /// Compare the files of entries that this process has not compared, up to `left` bytes, and at
    /// least one of them while `left` is not zero.
    fn confirm(
        &self,
        path: &Path,
        local: &[SegmentSequence],
        access: &ArchiveAccess,
        mut left: u64,
        pass: &mut CataloguePass,
    ) -> Result<(), Error> {
        let open: Vec<_> = self
            .rollset
            .lock()
            .iter()
            .filter(|(_, member)| member.checked.is_none())
            .filter(|(sequence, _)| {
                local.binary_search(sequence).is_ok()
                    || matches!(access, ArchiveAccess::Directory(_))
            })
            .map(|(sequence, member)| (*sequence, member.ordinal))
            .collect();
        if open.is_empty() {
            return Ok(());
        }
        if left == 0 {
            pass.behind = true;
            return Ok(());
        }
        let bytes = fs::read(path).map_err(|error| catalogue_failure(path, &error.to_string()))?;
        let catalogue = read(&bytes).map_err(|cause| catalogue_failure(path, &cause))?;
        for (sequence, ordinal) in open {
            // The same bound as `advance`: the pass reads at most PASS_BYTES, except that one segment
            // above the bound goes through when the pass has read nothing yet.
            let length = match self.segment_file(sequence, || access.clone()) {
                Ok(Some((_, length))) => length,
                Ok(None) => continue,
                Err(error) => {
                    pass.unread += 1;
                    tracing::warn!(%sequence, %error, "a segment cannot be compared for the catalogue; the next pass tries it again");
                    continue;
                }
            };
            if left < PASS_BYTES && length > left {
                pass.behind = true;
                break;
            }
            let (content, bytes) = match self.whole_segment(sequence, access) {
                Ok(Some(found)) => found,
                Ok(None) => continue,
                Err(error) => {
                    pass.unread += 1;
                    tracing::warn!(%sequence, %error, "a segment cannot be compared for the catalogue; the next pass tries it again");
                    continue;
                }
            };
            left = left.saturating_sub(bytes.len() as u64);
            if !content.is_settled() {
                continue;
            }
            let agrees = match states_file(&catalogue, ordinal, &bytes) {
                Ok(agrees) => agrees,
                Err(reason) => return Err(catalogue_failure(path, &reason)),
            };
            if agrees {
                pass.confirmed += 1;
            } else {
                pass.changed += 1;
                tracing::warn!(%sequence, "a segment file is not the one the catalogue lists; reads open it");
            }
            self.rollset
                .set_checked(sequence, Some(Checked { content, agrees }));
        }
        Ok(())
    }

    /// The state and bytes of the file of `sequence`, or `None` when there is none.
    fn whole_segment(
        &self,
        sequence: SegmentSequence,
        access: &ArchiveAccess,
    ) -> Result<Option<(Content, Vec<u8>)>, Error> {
        let Some((path, length)) = self.segment_file(sequence, || access.clone())? else {
            return Ok(None);
        };
        let unread = |source: std::io::Error| super::unread(sequence, &source);
        let file = File::open(&path).map_err(unread)?;
        // Taken before the bytes are read, so a change during the read gives other content.
        let state = file.metadata().map_err(unread)?;
        // Some file systems give an empty directory the length 0, and a read of no bytes succeeds.
        if state.is_dir() {
            return Err(unread(ErrorKind::IsADirectory.into()));
        }
        let content = Content::at(&state, sequence, length).map_err(unread)?;
        let bytes = super::prefix_of(&file, length).map_err(unread)?;
        Ok(Some((content, bytes)))
    }

    /// The file of `sequence` as it is now, when it can be examined.
    pub(super) fn content_now(
        &self,
        sequence: SegmentSequence,
        access: &ArchiveAccess,
    ) -> Option<Content> {
        let (path, length) = self
            .segment_file(sequence, || access.clone())
            .ok()
            .flatten()?;
        Content::at(&fs::metadata(path).ok()?, sequence, length).ok()
    }

    /// Read the catalogue file and go on after its last entry, or start an empty one when there is
    /// none or it is not a whole catalogue of this store.
    fn open_catalogue(&self, path: &Path) -> Result<CatalogueWriter<'static, File>, Error> {
        let failed = |error: std::io::Error| catalogue_failure(path, &error.to_string());
        let cause = match fs::read(path) {
            Ok(bytes) => match resumed(path, &bytes) {
                Ok((writer, members)) => {
                    *self.rollset.lock() = members;
                    return Ok(writer);
                }
                Err(cause) => cause,
            },
            Err(error) if error.kind() == ErrorKind::NotFound => String::from("there is none"),
            Err(error) => return Err(failed(error)),
        };
        tracing::info!(path = %path.display(), %cause, "the segment catalogue is written again from the segments");
        self.rollset.lock().clear();
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path)
            .map_err(failed)?;
        Ok(CatalogueWriter::new(
            file,
            settings().map_err(|cause| catalogue_failure(path, &cause))?,
        ))
    }
}

/// Whether `bytes` are the file that the catalogue member of `ordinal` states. The member is bound to
/// its file digest, so the check is a BLAKE3 digest over the bytes and decodes no graph. The writer
/// does not resume a catalogue of another hash algorithm, so the stated digest of a loaded catalogue
/// is a BLAKE3 digest.
///
/// # Errors
/// The reason the catalogue cannot be compared: it has no member of `ordinal`, the member is not bound
/// to its file digest, or the catalogue states no digest for the member.
fn states_file(catalogue: &Catalogue, ordinal: u64, bytes: &[u8]) -> Result<bool, String> {
    let member = catalogue
        .members()
        .iter()
        .find(|member| member.ordinal == ordinal)
        .ok_or_else(|| format!("the catalogue has no member for ordinal {ordinal}"))?;
    if member.binding != CatalogueBinding::Bytes {
        return Err(format!("member {ordinal} is not bound to its file digest"));
    }
    let stated = catalogue
        .fold()
        .values()
        .iter()
        .find_map(|(id, value)| match value {
            LiteralValue::Octets(digest) if *id == member.file_digest => Some(digest.as_slice()),
            _ => None,
        })
        .ok_or_else(|| format!("the catalogue states no digest for member {ordinal}"))?;
    Ok(stated == thin_rust_blake3::hash(bytes).as_bytes())
}

/// The checked catalogue in `bytes`.
fn read(bytes: &[u8]) -> Result<Catalogue, String> {
    read_catalogue(
        bytes,
        ReadLimits::default(),
        &SignatureInputs::default(),
        None,
    )
    .map_err(|error| error.to_string())
}

/// The writer that goes on after the catalogue in `bytes`, the content of `path`, and its entries.
///
/// # Errors
/// The reason that the file is not a whole catalogue of this store.
fn resumed(
    path: &Path,
    bytes: &[u8],
) -> Result<
    (
        CatalogueWriter<'static, File>,
        BTreeMap<SegmentSequence, Member>,
    ),
    String,
> {
    let catalogue = read(bytes)?;
    if catalogue
        .members()
        .iter()
        .any(|member| member.binding != CatalogueBinding::Bytes)
    {
        return Err("an entry is not bound to its file digest".to_owned());
    }
    let mut members = BTreeMap::new();
    for times in catalogue
        .member_times(RECEIVED, Some(EVENTS))
        .map_err(|error| error.to_string())?
    {
        let sequence = match catalogue.fold().term(times.member.node) {
            Some(Term::Iri(iri)) => iri
                .strip_prefix(MEMBER)
                .filter(|digits| digits.len() == 20)
                .and_then(|digits| digits.parse().ok())
                .map(SegmentSequence::new),
            _ => None,
        }
        .ok_or_else(|| format!("entry {} names no segment", times.member.ordinal))?;
        members.insert(
            sequence,
            Member {
                ordinal: times.member.ordinal,
                received: times.receipt,
                events: times.events,
                records: times.member.entry_count,
                checked: None,
            },
        );
    }
    let file = OpenOptions::new()
        .append(true)
        .open(path)
        .map_err(|error| error.to_string())?;
    let writer = CatalogueWriter::resume(file, settings()?, &catalogue)
        .map_err(|error| error.to_string())?;
    Ok((writer, members))
}

fn settings() -> Result<CatalogueSettings<'static>, String> {
    CatalogueSettings::new(NODE, RECEIVED, Some(EVENTS)).map_err(|error| error.to_string())
}

fn catalogue_failure(path: &Path, cause: &str) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!("segment catalogue {}: {cause}", path.display()),
    )
}
