// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The archive pass of the segment store: each closed segment is copied unchanged into the
//! archive directory, verified by reading the copy back, and recorded as archived. Retention
//! then deletes the local file, and only that once the record exists.

use super::{store::ArchiveCopy, store::SegmentStore, types::SegmentSequence};
use crate::Error;
use std::{
    fs::{self, File},
    io::Write,
    path::Path,
};
use thin_rust_blake3 as blake3;
use thin_rust_hex as hex;

/// What one archive pass did, one count per segment outcome.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ArchivePass {
    /// Segments copied, read back, verified and recorded.
    pub copied: u64,
    /// Segments whose archive file already held the same bytes, for example after a crash
    /// between the rename and the record. Recorded without a second copy.
    pub adopted: u64,
    /// Segments whose archive file holds different bytes. Neither file is changed, and the
    /// segment is not recorded, so it stays local.
    pub conflicts: u64,
    /// Segments whose copy could not be made or did not verify, and segments whose copy retention
    /// could not read, each with its cause. A copy that did not verify never gets the segment's
    /// name. The segment stays local, to be tried again by the next pass.
    pub failures: Vec<(SegmentSequence, String)>,
    /// Segments retention deleted during this pass.
    pub retired: Vec<SegmentSequence>,
}

impl SegmentStore {
    /// Copy every closed segment that lacks a current archive copy into `root`, verify each
    /// copy and record it. Retention runs first and after each recorded copy, so
    /// a full store gets room before a long backlog is copied.
    ///
    /// The copy is written as `<name>.partial`, synced and read back. Only a partial with the length
    /// and digest of the segment is renamed to `<name>` and recorded. A leftover `.partial` from
    /// an interrupted pass is overwritten.
    /// An existing `<name>` with the same bytes is adopted; one with other bytes is a conflict
    /// and is left alone. The caller checks that `root` is on its own mount before the pass.
    ///
    /// # Errors
    /// Fails when `root` is not a directory, when the archive state of a segment cannot be
    /// recorded, when `root` stops answering during retention, and when retention cannot delete a
    /// file. A copy that cannot be made or read is named in [`ArchivePass::failures`] and does not
    /// stop the pass.
    pub fn archive_pass(&self, root: &Path) -> Result<ArchivePass, Error> {
        if !root.is_dir() {
            return Err(Error::new(
                "STORAGE_FAILURE",
                format!("archive directory {} is not a directory", root.display()),
            ));
        }
        let mut pass = ArchivePass::default();
        // A retention failure does not stop the copies. The pass reports it and does not try again.
        let mut retention = Ok(());
        let mut retain = |pass: &mut ArchivePass| {
            if retention.is_ok() {
                retention = self.retain(root, pass);
            }
        };
        retain(&mut pass);
        for (sequence, source) in self.archive_candidates() {
            match archive_one(root, &source, sequence) {
                Ok(Placed::Copied(copy)) => {
                    self.record_archive_copy(sequence, copy)?;
                    pass.copied += 1;
                    retain(&mut pass);
                }
                Ok(Placed::Adopted(copy)) => {
                    self.record_archive_copy(sequence, copy)?;
                    pass.adopted += 1;
                    retain(&mut pass);
                }
                Ok(Placed::Conflict) => pass.conflicts += 1,
                Err(error) => pass.failures.push((sequence, error.to_string())),
            }
        }
        retention.map(|()| pass)
    }
}

/// What the archive holds under the name of a segment that retention wants to delete.
pub(super) enum Held {
    /// The verified copy, read whole now.
    Verified,
    /// No file, or one of another length or digest.
    Other,
    /// A file that cannot be read, for this reason, in a directory that can be listed.
    Unreadable(String),
}

/// Whether the archive directory `root` still holds the verified copy `copy` under the name of
/// `sequence`: the same length and the same digest as when the archive verified it. A file of the
/// same length with other content is not the copy, so the local segment is not released for it.
///
/// Every retention pass reads the destination whole, because a same-length replacement after the
/// verification cannot be seen by its length.
///
/// # Errors
/// Fails when the file cannot be read and `root` cannot be listed, so an archive that went away is
/// not taken for one without the copy.
pub(super) fn holds(
    root: &Path,
    sequence: SegmentSequence,
    copy: &ArchiveCopy,
) -> Result<Held, Error> {
    let path = root.join(sequence.file_name());
    let error = match fs::read(&path) {
        Ok(bytes) if bytes.len() as u64 == copy.bytes && digest_of(&bytes) == copy.digest => {
            return Ok(Held::Verified);
        }
        Ok(_) => return Ok(Held::Other),
        Err(error) => error,
    };
    fs::read_dir(root).map_err(|error| io_error(root, &error))?;
    if error.kind() == std::io::ErrorKind::NotFound {
        return Ok(Held::Other);
    }
    Ok(Held::Unreadable(io_error(&path, &error).to_string()))
}

/// The outcome of placing one segment's copy in the archive.
enum Placed {
    Copied(ArchiveCopy),
    Adopted(ArchiveCopy),
    Conflict,
}

/// Copy `source` to `root/<name>`, or adopt an identical file already there, and verify it.
fn archive_one(root: &Path, source: &Path, sequence: SegmentSequence) -> Result<Placed, Error> {
    let bytes = fs::read(source).map_err(|error| io_error(source, &error))?;
    let copy = ArchiveCopy {
        bytes: bytes.len() as u64,
        digest: digest_of(&bytes),
    };
    let target = root.join(sequence.file_name());
    let partial = root.join(format!("{}.partial", sequence.file_name()));
    match fs::read(&target) {
        Ok(existing) if existing == bytes => {
            remove_if_present(&partial)?;
            // The rename that a crash cut short of its directory sync is made durable here.
            sync_dir(root)?;
            archive_receipts(root, source, sequence);
            return Ok(Placed::Adopted(copy));
        }
        Ok(_) => return Ok(Placed::Conflict),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error(&target, &error)),
    }
    write_synced(&partial, &bytes)?;
    publish(root, &partial, &target, &copy)?;
    archive_receipts(root, source, sequence);
    Ok(Placed::Copied(copy))
}

/// Give the synced file `partial` the name `target` in `root`, once it reads back as `copy`. A partial
/// that does not is removed, and `target` is not touched.
pub(super) fn publish(
    root: &Path,
    partial: &Path,
    target: &Path,
    copy: &ArchiveCopy,
) -> Result<(), Error> {
    let read_back = fs::read(partial).map_err(|error| io_error(partial, &error))?;
    if read_back.len() as u64 != copy.bytes || digest_of(&read_back) != copy.digest {
        remove_if_present(partial)?;
        return Err(Error::new(
            "STORAGE_FAILURE",
            format!("archive copy {} did not verify", partial.display()),
        ));
    }
    fs::rename(partial, target).map_err(|error| io_error(target, &error))?;
    sync_dir(root)
}

/// Copy the receipt sidecar of `sequence` next to its archived segment, with the same
/// partial, sync, read-back and rename steps. The sidecar is advisory: a missing sidecar is
/// nothing to copy, and a failed copy is reported and leaves the segment's archive record
/// unaffected. A sidecar already archived with the same bytes is left as it is.
fn archive_receipts(root: &Path, source: &Path, sequence: SegmentSequence) {
    let name = sequence.receipts_name();
    let from = source.with_file_name(&name);
    let result = (|| -> Result<(), Error> {
        let bytes = match fs::read(&from) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(io_error(&from, &error)),
        };
        let target = root.join(&name);
        if fs::read(&target).is_ok_and(|existing| existing == bytes) {
            return Ok(());
        }
        let partial = root.join(format!("{name}.partial"));
        write_synced(&partial, &bytes)?;
        let copy = ArchiveCopy {
            bytes: bytes.len() as u64,
            digest: digest_of(&bytes),
        };
        publish(root, &partial, &target, &copy)
    })();
    if let Err(error) = result {
        tracing::warn!(%sequence, %error, "a receipt sidecar was not archived");
    }
}

/// The digest recorded for an archive copy: the algorithm, a colon, and the hex digest.
pub(super) fn digest_of(bytes: &[u8]) -> String {
    format!("blake3:{}", hex::encode(blake3::hash(bytes).as_bytes()))
}

fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let mut file = File::create(path).map_err(|error| io_error(path, &error))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| io_error(path, &error))
}

fn sync_dir(dir: &Path) -> Result<(), Error> {
    File::open(dir)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| io_error(dir, &error))
}

fn remove_if_present(path: &Path) -> Result<(), Error> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(path, &error)),
    }
}

fn io_error(path: &Path, error: &std::io::Error) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!("archive file {}: {error}", path.display()),
    )
}
