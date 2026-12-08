// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The directory a store owns: its entries, its lock and the segment it recovers.

use std::{
    ffi::OsStr,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Write},
    path::Path,
};

use crate::{
    Error,
    segment::{SegmentSequence, read},
};

/// The name of the lock file.
const LOCK_NAME: &str = "lock";
/// The name of the state file that holds the catalogue of closed segments.
pub(super) const STATE_NAME: &str = "state";
/// The name of the temporary file a state save writes before the rename.
pub(super) const STATE_TEMP: &str = "state.tmp";
/// The digits of a segment file name.
const SEQUENCE_DIGITS: usize = 20;
/// The extension of a segment file name.
const EXTENSION: &str = ".gts";
/// The extension of the side file that holds the bytes a recovered segment had after
/// its last valid frame.
const TAIL_EXTENSION: &str = ".tail";
/// The suffix of the temporary copy a side file is written as before it is renamed.
const TAIL_TEMP: &str = ".tail.tmp";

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
fn sequence_of(name: &OsStr) -> Option<SegmentSequence> {
    let digits = name.to_str()?.strip_suffix(EXTENSION)?;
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
            _ if is_file && is_store_file(&name) => {}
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

/// Whether `name` is one of the store's own files that carry no segment: the lock,
/// the state files, or the side file of a segment's tail.
fn is_store_file(name: &OsStr) -> bool {
    [LOCK_NAME, STATE_NAME, STATE_TEMP]
        .into_iter()
        .any(|known| name == known)
        || is_tail_file(name)
}

/// Whether `name` is the side file of a segment: 20 decimal digits and `.tail`.
fn is_tail_file(name: &OsStr) -> bool {
    let Some(digits) = name.to_str().and_then(|name| {
        name.strip_suffix(TAIL_TEMP)
            .or_else(|| name.strip_suffix(TAIL_EXTENSION))
    }) else {
        return false;
    };
    digits.len() == SEQUENCE_DIGITS && digits.bytes().all(|byte| byte.is_ascii_digit())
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

/// Read the segment `sequence` with the segment reader. A segment with bytes after
/// its last valid frame is recovered by [`recover_tail`]; any other segment the
/// reader refuses blocks the open.
///
/// # Errors
/// Returns the reader's error with the file's path, and the failure of a tail move.
/// The file is neither removed nor rewritten by a refusal.
pub(super) fn check_segment(dir: &Path, sequence: SegmentSequence) -> Result<u64, Error> {
    let path = dir.join(sequence.file_name());
    let bytes = fs::read(&path).map_err(|error| {
        Error::new(
            "STORAGE_FAILURE",
            format!("could not read {}: {error}", path.display()),
        )
    })?;
    match read(&bytes, sequence) {
        Ok(segment) => {
            let trailing = segment.end.trailing_bytes;
            tracing::info!(
                sequence = %sequence,
                pages = segment.pages.len(),
                records = segment.records(),
                trailing_bytes = trailing,
                "the highest segment is read to its last valid frame"
            );
            if trailing == 0 {
                return u64::try_from(bytes.len()).map_err(|_| {
                    Error::new(
                        "STORAGE_FAILURE",
                        format!(
                            "the segment {} is longer than a file can hold",
                            path.display()
                        ),
                    )
                });
            }
            recover_tail(dir, sequence, &bytes, trailing)
        }
        Err(error) => Err(Error::from(error).with_context(&format!(
            "the highest segment {} is refused and stays in place; move it out of the \
             directory to open the store",
            path.display()
        ))),
    }
}

/// Move the `trailing` bytes after the last valid frame of segment `sequence` to its
/// side file, then truncate the segment to its last valid frame.
///
/// The side file is written and synced before the segment is truncated. A crash
/// between the two leaves the bytes in both places; the next open finds the side file
/// holding the same bytes and truncates the segment. A side file that holds other
/// bytes is never overwritten.
///
/// # Errors
/// Returns `STORAGE_FAILURE` when the side file cannot be written, synced or read,
/// holds other bytes, or the truncated segment does not read to a valid end. On success
/// it returns the segment's length after the truncate.
pub(super) fn recover_tail(
    dir: &Path,
    sequence: SegmentSequence,
    bytes: &[u8],
    trailing: usize,
) -> Result<u64, Error> {
    let valid = bytes.len() - trailing;
    let tail = &bytes[valid..];
    let side = dir.join(format!("{sequence}{TAIL_EXTENSION}"));
    let path = dir.join(sequence.file_name());
    match fs::read(&side) {
        Ok(existing) if existing == tail => {
            // The copy is complete (a side file exists only after its rename), but a
            // crash may have left the rename unsynced; make it durable before the
            // truncate depends on it.
            sync_side_file(dir, &side)?;
        }
        Ok(_) => {
            return Err(Error::new(
                "STORAGE_FAILURE",
                format!(
                    "the side file {} holds other bytes and is not overwritten",
                    side.display()
                ),
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            write_side_file(dir, &side, tail)?;
        }
        Err(error) => {
            return Err(Error::new(
                "STORAGE_FAILURE",
                format!("could not read {}: {error}", side.display()),
            ));
        }
    }
    let length = u64::try_from(valid).map_err(|_| {
        Error::new(
            "STORAGE_FAILURE",
            format!(
                "the segment {} is longer than a file can hold",
                path.display()
            ),
        )
    })?;
    let file = OpenOptions::new()
        .write(true)
        .open(&path)
        .map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("could not open {} to truncate it: {error}", path.display()),
            )
        })?;
    file.set_len(length)
        .and_then(|()| file.sync_all())
        .map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!(
                    "could not truncate {} to its last frame: {error}",
                    path.display()
                ),
            )
        })?;
    let after = fs::read(&path).map_err(|error| {
        Error::new(
            "STORAGE_FAILURE",
            format!("could not read {}: {error}", path.display()),
        )
    })?;
    let segment = read(&after, sequence).map_err(|error| {
        Error::from(error).with_context(&format!(
            "the truncated segment {} does not read to its last frame",
            path.display()
        ))
    })?;
    if segment.end.trailing_bytes != 0 {
        return Err(Error::new(
            "STORAGE_FAILURE",
            format!(
                "the truncated segment {} still has {} bytes after its last frame",
                path.display(),
                segment.end.trailing_bytes
            ),
        ));
    }
    tracing::warn!(
        sequence = %sequence,
        moved_bytes = trailing,
        side_file = %side.display(),
        "the bytes after the last valid frame were moved to a side file; \
         the records they held are not counted"
    );
    Ok(length)
}

/// Create `side` with `tail` as its whole content, atomically: the content is written
/// and synced under a temporary name, renamed to `side`, and the directory is synced.
/// A crash before the rename leaves only the temporary copy, which the segment still
/// holds in full; the next open overwrites it.
fn write_side_file(dir: &Path, side: &Path, tail: &[u8]) -> Result<(), Error> {
    let failed = |error: io::Error| {
        Error::new(
            "STORAGE_FAILURE",
            format!("could not write the side file {}: {error}", side.display()),
        )
    };
    let temp = side.with_extension(&TAIL_TEMP[1..]);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp)
        .map_err(failed)?;
    file.write_all(tail).map_err(failed)?;
    file.sync_all().map_err(failed)?;
    drop(file);
    fs::rename(&temp, side).map_err(failed)?;
    File::open(dir)
        .and_then(|directory| directory.sync_all())
        .map_err(failed)
}

/// Sync the side file at `side` and its directory, so its name and content are durable.
fn sync_side_file(dir: &Path, side: &Path) -> Result<(), Error> {
    let failed = |error: io::Error| {
        Error::new(
            "STORAGE_FAILURE",
            format!("could not sync the side file {}: {error}", side.display()),
        )
    };
    File::open(side)
        .and_then(|file| file.sync_all())
        .map_err(failed)?;
    File::open(dir)
        .and_then(|directory| directory.sync_all())
        .map_err(failed)
}
