// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The shipper's checkpoints: for each file, the identity it was read under and the byte
//! offset up to which its records were accepted.

use crate::Error;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, Metadata};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// Which file a name stood for. A file system gives the inode of a deleted file to a new one, so
/// the time the file was created is part of the identity where the file system records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileId {
    /// The device the file is on.
    pub dev: u64,
    /// The inode of the file.
    pub ino: u64,
    /// When the file was created, in nanoseconds since the Unix epoch. Absent on a file system
    /// that does not record it, and in a checkpoint of a release that did not save it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub born: Option<u64>,
}

impl FileId {
    /// The identity of the file `meta` describes.
    #[must_use]
    pub fn of(meta: &Metadata) -> Self {
        // TOML integers are signed, so a time past their range counts as unknown.
        let born = meta
            .created()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .and_then(|age| i64::try_from(age.as_nanos()).ok())
            .map(i64::unsigned_abs);
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            born,
        }
    }

    /// Whether both name the same file, for one name seen twice. Creation times are compared when
    /// both are known.
    #[must_use]
    pub fn matches(&self, other: &Self) -> bool {
        let created_apart = matches!((self.born, other.born), (Some(a), Some(b)) if a != b);
        (self.dev, self.ino) == (other.dev, other.ino) && !created_apart
    }

    /// The request identity of bytes `from` to `to` of this file in `source`. The creation time
    /// keeps a new file on a reused inode from repeating a request of the deleted one with other
    /// bytes, which a store may refuse as a conflict on every pass.
    #[must_use]
    pub(crate) fn request_id(&self, source: &str, from: u64, to: u64) -> String {
        let Self { dev, ino, born } = self;
        match born {
            Some(born) => format!("{source}:{dev}:{ino}:{born}:{from}-{to}"),
            None => format!("{source}:{dev}:{ino}:{from}-{to}"),
        }
    }
}

/// Where the shipper stopped in one file. A new file under the same name starts at its first byte.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    /// The file that was read.
    #[serde(flatten)]
    pub file: FileId,
    /// The first byte not yet accepted by intake.
    pub offset: u64,
}

/// A record longer than the chunk bound, left in its file. The shipper never reads it into a
/// chunk; the file keeps its bytes at `offset` for `length` bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldLine {
    /// The file that was read when the record was held.
    #[serde(flatten)]
    pub file: FileId,
    /// The first byte of the record.
    pub offset: u64,
    /// The record's length in bytes, including its newline.
    pub length: u64,
}

const FILE: &str = "checkpoints.toml";

/// Every source's checkpoints, persisted in the state directory.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Checkpoints {
    #[serde(skip)]
    state_dir: PathBuf,
    #[serde(default)]
    sources: BTreeMap<String, BTreeMap<String, Cursor>>,
    #[serde(default)]
    held: BTreeMap<String, BTreeMap<String, Vec<HeldLine>>>,
    /// The source the next pass starts with, after a pass that stopped at its byte budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next_source: Option<String>,
}

impl Checkpoints {
    /// Load the checkpoints in `state_dir`, or start empty when there are none.
    ///
    /// # Errors
    /// [`Error::State`] when the file cannot be read; [`Error::Checkpoint`] when it does not
    /// parse. A checkpoint that does not parse is never overwritten.
    pub fn load(state_dir: &Path) -> Result<Self, Error> {
        let path = state_dir.join(FILE);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self {
                    state_dir: state_dir.to_path_buf(),
                    ..Self::default()
                });
            }
            Err(source) => return Err(Error::State { path, source }),
        };
        let mut loaded: Self = toml::from_str(&text).map_err(|error| Error::Checkpoint {
            path: path.clone(),
            detail: error.to_string(),
        })?;
        loaded.state_dir = state_dir.to_path_buf();
        Ok(loaded)
    }

    /// The source the next pass starts with, when the last one stopped at its byte budget.
    #[must_use]
    pub fn next_source(&self) -> Option<&str> {
        self.next_source.as_deref()
    }

    /// Save the source the next pass starts with; `None` starts it with the first one.
    ///
    /// # Errors
    /// The errors of [`Checkpoints::save`], which runs only when the value changes.
    pub fn start_next_with(&mut self, source: Option<&str>) -> Result<(), Error> {
        if self.next_source.as_deref() == source {
            return Ok(());
        }
        self.next_source = source.map(str::to_owned);
        self.save()
    }

    /// The checkpoint for `file` in `source`, if one exists.
    #[must_use]
    pub fn cursor(&self, source: &str, file: &str) -> Option<Cursor> {
        self.sources.get(source)?.get(file).copied()
    }

    /// Record `cursor` for `file` in `source`. Not persisted until [`Checkpoints::save`].
    pub fn set(&mut self, source: &str, file: &str, cursor: Cursor) {
        self.sources
            .entry(source.to_owned())
            .or_default()
            .insert(file.to_owned(), cursor);
    }

    /// Record `line` as held in `file` of `source`. Not persisted until [`Checkpoints::save`].
    pub fn hold(&mut self, source: &str, file: &str, line: HeldLine) {
        self.held
            .entry(source.to_owned())
            .or_default()
            .entry(file.to_owned())
            .or_default()
            .push(line);
    }

    /// Remove `line` from the records held in `file` of `source`, once intake has accepted its
    /// bytes. Not persisted until [`Checkpoints::save`].
    pub fn release(&mut self, source: &str, file: &str, line: &HeldLine) {
        if let Some(held) = self
            .held
            .get_mut(source)
            .and_then(|files| files.get_mut(file))
        {
            held.retain(|candidate| candidate != line);
        }
    }

    /// The records held in `file` of `source`, in file order. Empty when none is held.
    #[must_use]
    pub fn held(&self, source: &str, file: &str) -> &[HeldLine] {
        self.held
            .get(source)
            .and_then(|files| files.get(file))
            .map_or(&[], Vec::as_slice)
    }

    /// Forget the checkpoint of `file` in `source`. Not persisted until [`Checkpoints::save`].
    pub fn remove(&mut self, source: &str, file: &str) {
        if let Some(files) = self.sources.get_mut(source) {
            files.remove(file);
        }
    }

    /// Persist every checkpoint, replacing the file atomically. The new file is on disk before
    /// it takes the name, so a host crash leaves the earlier checkpoints or these, never an empty
    /// file, which would send every retained file again.
    ///
    /// # Errors
    /// [`Error::State`] when the state directory or the file cannot be written.
    pub fn save(&self) -> Result<(), Error> {
        std::fs::create_dir_all(&self.state_dir).map_err(|source| Error::State {
            path: self.state_dir.clone(),
            source,
        })?;
        let path = self.state_dir.join(FILE);
        let temporary = self.state_dir.join(format!("{FILE}.tmp"));
        let text = toml::to_string(self).map_err(|error| Error::Config(error.to_string()))?;
        File::create(&temporary)
            .and_then(|mut file| {
                file.write_all(text.as_bytes())?;
                file.sync_all()
            })
            .map_err(|source| Error::State {
                path: temporary.clone(),
                source,
            })?;
        std::fs::rename(&temporary, &path).map_err(|source| Error::State { path, source })
    }
}
