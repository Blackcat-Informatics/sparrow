// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

use super::{RECEIPT_WINDOW, RangeReceipt};
use crate::{Error, IMPORT_CHUNK_BYTES, parts::CutSource, record};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const BLOCK: u64 = IMPORT_CHUNK_BYTES as u64;
const STATE: &str = "state";
/// The journal state name used before the RDF record format.
const LEGACY_STATE: &str = "state.toml";

/// Read the journal state. A journal from before the RDF format keeps its state in
/// `state.toml`; the state moves to [`STATE`] on first read and the TOML file is removed.
fn read_state(dir: &Path) -> io::Result<State> {
    let legacy = dir.join(LEGACY_STATE);
    if !dir.join(STATE).exists() && legacy.exists() {
        let state: State = read_meta(&legacy)?;
        write_meta(dir, STATE, &state)?;
        fs::remove_file(&legacy)?;
        File::open(dir)?.sync_all()?;
        return Ok(state);
    }
    read_meta(&dir.join(STATE))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    pub(super) id: String,
    pub(super) source: String,
    pub(super) format: String,
    pub(super) staged: u64,
    pub(super) boundary: u64,
    pub(super) confirmed: u64,
    pub(super) count: u32,
    pub(super) receipts: Vec<RangeReceipt>,
    pub(super) page_start: u32,
    pub(super) page_offset: u64,
    pub(super) previous: Option<String>,
    pub(super) eof: bool,
    pub(super) file: Option<crate::CompletedFileIdentity>,
    pub(super) store: Option<String>,
    pub(super) pending: Option<Pending>,
    pub(super) completed: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pending {
    pub(super) length: u64,
    pub(super) format: String,
    pub(super) digest: String,
    pub(super) page_end: Option<u32>,
    pub(super) final_page: bool,
    pub(super) import: Option<String>,
}

/// Read one record. A record written before the RDF format is TOML; it is converted here,
/// and the converted RDF replaces it through the atomic write before the value is returned.
pub(crate) fn read_meta<T: serde::de::DeserializeOwned + Serialize>(path: &Path) -> io::Result<T> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "journal entry exceeds 64 KiB",
        ));
    }
    match record::decode::<T>(&bytes) {
        Ok(value) => Ok(value),
        Err(rdf) => {
            let text = std::str::from_utf8(&bytes).map_err(|_| invalid_record(path, &rdf))?;
            let value: T = record::from_toml(text).map_err(|_| invalid_record(path, &rdf))?;
            let dir = path.parent().ok_or_else(|| invalid_record(path, &rdf))?;
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| invalid_record(path, &rdf))?;
            write_meta(dir, name, &value)?;
            Ok(value)
        }
    }
}

fn invalid_record(path: &Path, rdf: &record::RecordError) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{} is neither a stored record nor a TOML record: {rdf}",
            path.display()
        ),
    )
}

pub(crate) fn write_meta<T: Serialize>(dir: &Path, name: &str, value: &T) -> io::Result<()> {
    let bytes = record::encode(value).map_err(io::Error::other)?;
    let scratch = dir.join("transaction.tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&scratch)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    fs::rename(scratch, dir.join(name))?;
    File::open(dir)?.sync_all()
}

pub(super) struct Journal {
    dir: PathBuf,
    pub(super) state: State,
    owner: crate::ExclusiveFileLock,
    pub(super) faulted: bool,
}

impl Journal {
    pub(super) fn open(root: &Path, initial: State) -> io::Result<Self> {
        let key = purrdf_hash::blake3::hash(initial.id.as_bytes());
        let dir = root.join(purrdf_hash::hex::encode(key.as_bytes()));
        crate::quarantine::create_dir(&dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(dir.join("owner"))?;
        let owner = crate::ExclusiveFileLock::acquire(lock)?;
        let state = match read_state(&dir) {
            Ok(state) => {
                if state.id != initial.id
                    || state.format != initial.format
                    || state.source != initial.source
                    || state.confirmed > state.staged
                    || state.boundary > state.staged
                    || state.page_start > state.count
                    || state.page_offset > state.confirmed
                    || !state.valid_receipts()
                    || (state.page_start != 0) != state.previous.is_some()
                    || state.completed.is_some()
                        && (!state.eof
                            || state.confirmed != state.staged
                            || state.pending.is_some())
                    || state.pending.as_ref().is_some_and(|p| {
                        p.page_end.is_none() && p.length > state.staged - state.confirmed
                    })
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "bulk job identity or durable offsets disagree",
                    ));
                }
                state
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                for entry in fs::read_dir(&dir)? {
                    let name = entry?.file_name();
                    if name != "owner" && name != "transaction.tmp" {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "bulk journal is missing its state while retained data remains",
                        ));
                    }
                }
                write_meta(&dir, STATE, &initial)?;
                initial
            }
            Err(e) => return Err(e),
        };
        let journal = Self {
            dir,
            state,
            owner,
            faulted: false,
        };
        journal.recover_space()?;
        Ok(journal)
    }

    pub(super) fn release(&mut self) -> io::Result<()> {
        self.owner.release()
    }

    fn recover_space(&self) -> io::Result<()> {
        // A receipt can survive a crash before its input blocks were unlinked.
        for item in fs::read_dir(&self.dir)? {
            let item = item?;
            let name = item.file_name();
            let block = name
                .to_str()
                .and_then(|n| n.strip_prefix("data-"))
                .and_then(|n| n.parse::<u64>().ok());
            if block.is_some_and(|n| self.reclaimable(n)) {
                fs::remove_file(item.path())?;
            }
        }
        Ok(())
    }

    pub(super) fn complete(&mut self, artifact: String) -> io::Result<()> {
        self.change(|s| {
            s.completed = Some(artifact);
            s.pending = None;
        })
    }

    pub(super) fn window(&mut self, artifact: String, end: u32, offset: u64) -> io::Result<()> {
        self.change(|s| {
            s.previous = Some(artifact);
            s.page_start = end;
            s.page_offset = offset;
            s.receipts.retain(|r| r.index >= end);
            s.pending = None;
        })
    }

    pub(super) fn change(&mut self, edit: impl FnOnce(&mut State)) -> io::Result<()> {
        let mut state = self.state.clone();
        edit(&mut state);
        // EOF and the first range's acknowledgment can arrive in either order. The later
        // transaction already has the complete certificate and can finish without discovery.
        if state.completed.is_none()
            && state.eof
            && state.confirmed == state.staged
            && state.count == 1
        {
            let range = state.receipts.first().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing sole bulk range receipt",
                )
            })?;
            state.completed = Some(range.artifact_id.clone());
        }
        let completed = self.state.completed.is_none() && state.completed.is_some();
        if let Err(error) = write_meta(&self.dir, STATE, &state) {
            // A failed directory sync can follow a successful rename. Reopen to establish
            // which transaction is present before permitting another append or RPC.
            self.faulted = true;
            return Err(error);
        }
        self.state = state;
        if completed {
            self.recover_space()?;
        }
        Ok(())
    }

    pub(super) fn append(&mut self, data: &[u8]) -> Result<(), Error> {
        let start = self.state.staged;
        let end = start
            .checked_add(data.len() as u64)
            .ok_or(Error::InvalidArgument("bulk offset exhausted"))?;
        self.blocks().write_at(data, start)?;
        let boundary = data
            .iter()
            .rposition(|b| *b == b'\n')
            .map(|n| start + n as u64 + 1);
        self.change(|s| {
            s.staged = end;
            if let Some(boundary) = boundary {
                s.boundary = boundary;
            }
        })?;
        Ok(())
    }

    pub(super) fn blocks(&self) -> Blocks {
        Blocks(self.dir.clone())
    }

    fn reclaimable(&self, block: u64) -> bool {
        // The planner needs the byte preceding its next position to recognize line boundaries.
        self.state.completed.is_some() || block < self.state.confirmed.saturating_sub(1) / BLOCK
    }

    pub(super) fn certify(&mut self, receipt: RangeReceipt) -> Result<(), Error> {
        let old = self.state.confirmed;
        let end = receipt.end;
        let next = self
            .state
            .count
            .checked_add(1)
            .ok_or(Error::InvalidArgument("bulk range ordinals exhausted"))?;
        self.change(|s| {
            s.confirmed = end;
            s.receipts.push(receipt);
            s.count = next;
            s.pending = None;
        })?;
        if self.state.completed.is_some() {
            return Ok(());
        }
        // Start one block earlier because the previous range retained its boundary byte.
        for n in old.saturating_sub(1) / BLOCK..=end / BLOCK {
            if self.reclaimable(n) {
                match fs::remove_file(self.blocks().path(n)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }
}

impl State {
    fn valid_receipts(&self) -> bool {
        let Some(count) = self.count.checked_sub(self.page_start) else {
            return false;
        };
        if count > RECEIPT_WINDOW || self.receipts.len() != count as usize {
            return false;
        }
        let mut offset = self.page_offset;
        for (index, receipt) in (self.page_start..self.count).zip(&self.receipts) {
            if receipt.index != index
                || receipt.start != offset
                || receipt.end < offset
                || self.store.as_ref() != Some(&receipt.store_id)
            {
                return false;
            }
            offset = receipt.end;
        }
        offset == self.confirmed
    }
}

#[derive(Clone)]
pub(super) struct Blocks(PathBuf);
impl Blocks {
    fn path(&self, n: u64) -> PathBuf {
        self.0.join(format!("data-{n:020}"))
    }
    fn write_at(&self, mut data: &[u8], mut offset: u64) -> io::Result<()> {
        while !data.is_empty() {
            let at = offset % BLOCK;
            let take = data.len().min((BLOCK - at) as usize);
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(self.path(offset / BLOCK))?;
            file.write_all_at(&data[..take], at)?;
            file.sync_data()?;
            offset += take as u64;
            data = &data[take..];
        }
        File::open(&self.0)?.sync_all()
    }
}
impl CutSource for Blocks {
    fn read_at(&self, mut bytes: &mut [u8], mut offset: u64) -> Result<(), Error> {
        while !bytes.is_empty() {
            let at = offset % BLOCK;
            let take = bytes.len().min((BLOCK - at) as usize);
            let (head, tail) = bytes.split_at_mut(take);
            File::open(self.path(offset / BLOCK))?.read_exact_at(head, at)?;
            offset += take as u64;
            bytes = tail;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INVARIANT: a journal state written in the TOML format is converted on its first read to
    /// the RDF form under the state name, and the TOML file is removed.
    #[test]
    fn toml_journal_state_converts_on_first_read() {
        let dir = tempfile::tempdir().unwrap();
        let legacy = "id = \"job\"\nsource = \"source\"\nformat = \"log\"\nstaged = 10\nboundary = 10\nconfirmed = 10\ncount = 1\npage_start = 0\npage_offset = 0\neof = false\nstore = \"store:1\"\n\n[[receipts]]\nindex = 0\nstart = 0\nend = 10\nformat = \"log\"\nstore_id = \"store:1\"\nartifact_id = \"artifact:1\"\npayload_id = \"payload:1\"\n";
        fs::write(dir.path().join(LEGACY_STATE), legacy).unwrap();
        let state = read_state(dir.path()).unwrap();
        assert_eq!(
            (state.id.as_str(), state.staged, state.count),
            ("job", 10, 1)
        );
        assert!(!dir.path().join(LEGACY_STATE).exists());
        let stored = fs::read(dir.path().join(STATE)).unwrap();
        assert!(record::decode::<State>(&stored).is_ok());
        let again = read_state(dir.path()).unwrap();
        assert_eq!(again.receipts[0].artifact_id, "artifact:1");
    }

    /// Closing an idle job permits immediate reacquisition even while a child retains a
    /// duplicate of the owner's file description between fork and exec.
    #[tokio::test]
    async fn close_releases_an_inherited_owner_description() {
        use crate::{
            Endpoint, Format,
            bulk::{BulkConfig, BulkImporter},
        };
        let dir = tempfile::tempdir().unwrap();
        let bulk = BulkImporter::new(BulkConfig::new(
            Endpoint::Unix(dir.path().join("absent.sock")),
            dir.path().join("bulk"),
        ))
        .unwrap();
        let job = bulk.open("job", "source", Format::Log).await.unwrap();
        let inherited = job
            .shared
            .lock()
            .unwrap()
            .owner
            .as_ref()
            .try_clone()
            .unwrap();
        job.close().await.unwrap();
        let reopened = bulk.open("job", "source", Format::Log).await.unwrap();
        drop(inherited);
        reopened.close().await.unwrap();
    }
}
