// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The directory a store owns: its entries, its lock and the segment it recovers.

use std::{
    ffi::OsStr,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    path::Path,
};

use crate::{
    Error,
    segment::{RecoverError, SegmentSequence, recover_pages, scan},
};

/// The name of the lock file.
const LOCK_NAME: &str = "lock";
/// The name of the state file that holds the catalogue of closed segments.
pub(super) const STATE_NAME: &str = "state";
/// The name of the temporary file a state save writes before the rename.
pub(super) const STATE_TEMP: &str = "state.tmp";

/// The file that names the database store and its role the directory belongs to.
pub(super) const IDENTITY_NAME: &str = "identity";

/// The temporary name the identity file is written under before its rename.
pub(super) const IDENTITY_TEMP: &str = "identity.tmp";
/// The digits of a segment file name.
const SEQUENCE_DIGITS: usize = 20;
/// The extension of a segment file name.
const EXTENSION: &str = ".gts";

/// The failure to list `dir`.
fn unlistable(dir: &Path, error: &io::Error) -> Error {
    Error::new(
        "STORAGE_FAILURE",
        format!(
            "could not list the segment directory {}: {error}",
            dir.display()
        ),
    )
}

/// The sequence a segment file name carries: exactly 20 decimal digits and
/// `.gts`, a value that fits a `u64`.
pub(super) fn sequence_of(name: &OsStr) -> Option<SegmentSequence> {
    sequence_before(name, EXTENSION)
}

/// The sequence a receipt sidecar's name carries: exactly 20 decimal digits and `.receipts`,
/// a value that fits a `u64`.
pub(super) fn sidecar_sequence_of(name: &OsStr) -> Option<SegmentSequence> {
    sequence_before(name, SegmentSequence::RECEIPTS_EXTENSION)
}

fn sequence_before(name: &OsStr, extension: &str) -> Option<SegmentSequence> {
    let digits = name.to_str()?.strip_suffix(extension)?;
    if digits.len() != SEQUENCE_DIGITS || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().map(SegmentSequence::new)
}

/// The sequences of the segment files in `dir`, in ascending order.
///
/// # Errors
/// Names the first entry that is neither the lock file, the state files nor a
/// segment file, and the failure to list the directory.
pub(super) fn segment_sequences(dir: &Path) -> Result<Vec<SegmentSequence>, Error> {
    let entries = fs::read_dir(dir).map_err(|error| unlistable(dir, &error))?;
    let mut sequences = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| unlistable(dir, &error))?;
        let name = entry.file_name();
        let is_file = entry.file_type().is_ok_and(|kind| kind.is_file());
        match sequence_of(&name) {
            Some(sequence) if is_file => sequences.push(sequence),
            _ if is_file && (is_store_file(&name) || sidecar_sequence_of(&name).is_some()) => {}
            _ => {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    format!(
                        "the segment directory {} holds the unknown entry {}",
                        dir.display(),
                        name.to_string_lossy()
                    ),
                ));
            }
        }
    }
    sequences.sort_unstable();
    Ok(sequences)
}

/// Whether `name` is one of the store's own files that carry no segment: the lock
/// and the state files.
fn is_store_file(name: &OsStr) -> bool {
    [
        LOCK_NAME,
        STATE_NAME,
        STATE_TEMP,
        IDENTITY_NAME,
        IDENTITY_TEMP,
    ]
    .into_iter()
    .any(|known| name == known)
}

/// Create the lock file if it is missing and take an exclusive lock on it.
///
/// # Errors
/// Fails when another store holds the lock, naming the directory.
pub(super) fn lock(dir: &Path) -> Result<File, Error> {
    let path = dir.join(LOCK_NAME);
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("could not open {}: {error}", path.display()),
            )
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::new(
            "STORAGE_FAILURE",
            format!(
                "the segment directory {} is in use by another store",
                dir.display()
            ),
        )),
        Err(TryLockError::Error(error)) => Err(Error::new(
            "STORAGE_FAILURE",
            format!(
                "could not lock the segment directory {}: {error}",
                dir.display()
            ),
        )),
    }
}

/// Check the segment `sequence` page by page, holding no decoded page. A segment with bytes after
/// its last whole page, or with units whose envelope was cut, is recovered by
/// [`recover_torn_tail`]; any other segment the reader refuses blocks the open.
///
/// Returns the file's length after any recovery and the records of its whole pages.
///
/// # Errors
/// Returns the reader's error with the file's path, and the failure of a recovery.
/// The file is neither removed nor rewritten by a refusal.
pub(super) fn check_segment(dir: &Path, sequence: SegmentSequence) -> Result<(u64, u64), Error> {
    let path = dir.join(sequence.file_name());
    let bytes = fs::read(&path).map_err(|error| {
        Error::new(
            "STORAGE_FAILURE",
            format!("could not read {}: {error}", path.display()),
        )
    })?;
    match scan::check(&bytes, sequence) {
        Ok(checked) => {
            let records = checked.records;
            tracing::info!(
                sequence = %sequence,
                pages = checked.pages,
                records,
                trailing_bytes = checked.trailing_bytes,
                unnamed_blobs = checked.unnamed_blobs,
                "the highest segment is read to its last valid frame"
            );
            if checked.trailing_bytes == 0 && checked.unnamed_blobs == 0 {
                let length = u64::try_from(bytes.len()).map_err(|_| {
                    Error::new(
                        "STORAGE_FAILURE",
                        format!(
                            "the segment {} is longer than a file can hold",
                            path.display()
                        ),
                    )
                })?;
                return Ok((length, records));
            }
            drop(bytes);
            Ok((recover_torn_tail(dir, sequence)?, records))
        }
        Err(error) => Err(Error::from(error).with_context(&format!(
            "the highest segment {} is refused and stays in place; move it out of the \
             directory to open the store",
            path.display()
        ))),
    }
}

/// Truncate segment `sequence` to its last whole page and the commit that follows
/// it, and log what was dropped.
///
/// The dropped bytes are not kept. The units dropped whole without their envelope
/// are a lower bound on the records lost: the envelope carries the record count.
///
/// # Errors
/// Returns `STORAGE_FAILURE` naming the file when it cannot be read, truncated or
/// synced, or when the file is damaged: a frame before the cut fails its checks, or a whole
/// frame follows the cut. A damaged file is unchanged.
pub(super) fn recover_torn_tail(dir: &Path, sequence: SegmentSequence) -> Result<u64, Error> {
    let path = dir.join(sequence.file_name());
    let recovery = recover_pages(&path).map_err(|error| {
        let cause =
            std::error::Error::source(&error).map_or_else(String::new, |s| format!(": {s}"));
        let remedy = if matches!(error, RecoverError::Damaged(_)) {
            "; the file is unchanged; move it out of the directory to open the store"
        } else {
            ""
        };
        Error::new(
            "STORAGE_FAILURE",
            format!(
                "could not recover the torn tail of {}: {error}{cause}{remedy}",
                path.display()
            ),
        )
    })?;
    tracing::warn!(
        sequence = %sequence,
        kept_bytes = recovery.kept_bytes,
        dropped_bytes = recovery.dropped_bytes,
        torn_bytes = recovery.torn_bytes,
        units_lost = recovery.units_lost,
        "the segment's torn tail was dropped; units_lost is a lower bound on the records lost"
    );
    Ok(recovery.kept_bytes)
}
