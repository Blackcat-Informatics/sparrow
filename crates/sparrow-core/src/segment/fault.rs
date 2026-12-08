// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A segment sink whose write or sync fails on request, for the writer's tests and
//! the store's. It lives here because `Backing` is crate-private, so no other crate
//! can supply one.

use std::{
    fs::File,
    io::{self, Write},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
};

use super::{
    SegmentSequence, SegmentWriter,
    sink::{Backing, Syncer},
};

/// The write succeeds.
pub(super) const WRITE_OK: u8 = 0;
/// The write fails before any byte reaches the file.
pub(super) const WRITE_REFUSED: u8 = 1;
/// Half of the bytes reach the file, then the write fails.
pub(super) const WRITE_HALF: u8 = 2;
/// Every byte reaches the file, then the write reports a failure.
pub(super) const WRITE_ALL_THEN_ERROR: u8 = 3;

/// Work the sink runs once, in the middle of its next call, to order another
/// thread's call against it.
#[derive(Default)]
pub(super) struct Hook(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

impl Hook {
    pub(super) fn set(&self, run: impl FnOnce() + Send + 'static) {
        *self.0.lock().expect("the hook lock") = Some(Box::new(run));
    }

    fn run(&self) {
        // The lock is released before the work runs, so the work may set a hook.
        let next = self.0.lock().expect("the hook lock").take();
        if let Some(run) = next {
            run();
        }
    }
}

/// What the sink does when asked.
#[derive(Debug, Default)]
pub(super) struct Faults {
    /// Runs inside the next `write_all`, before the bytes are written.
    pub(super) on_write: Hook,
    /// Runs inside the next `sync_data`, before it syncs.
    pub(super) on_sync_data: Hook,
    /// Runs inside the next `sync_all`, before it syncs or is refused.
    pub(super) on_sync_all: Hook,
    pub(super) write: AtomicU8,
    pub(super) set_len: AtomicBool,
    pub(super) sync_data: AtomicBool,
    pub(super) sync_all: AtomicBool,
    /// Writes that reached the file whole.
    pub(super) writes: AtomicUsize,
}

impl Faults {
    fn refuse(flag: &AtomicBool, what: &str) -> io::Result<()> {
        if flag.load(Ordering::SeqCst) {
            Err(io::Error::other(format!("{what} refused")))
        } else {
            Ok(())
        }
    }
}

#[derive(Debug)]
struct Faulty {
    file: File,
    faults: Arc<Faults>,
}

impl Backing for Faulty {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.faults.on_write.run();
        match self.faults.write.load(Ordering::SeqCst) {
            WRITE_REFUSED => Err(io::Error::other("write refused")),
            WRITE_HALF => {
                Write::write_all(&mut self.file, &bytes[..bytes.len() / 2])?;
                Err(io::Error::other("disk full"))
            }
            WRITE_ALL_THEN_ERROR => {
                Write::write_all(&mut self.file, bytes)?;
                Err(io::Error::other("write reported failure after writing"))
            }
            _ => {
                self.faults.writes.fetch_add(1, Ordering::SeqCst);
                Write::write_all(&mut self.file, bytes)
            }
        }
    }

    fn set_len(&mut self, length: u64) -> io::Result<()> {
        Faults::refuse(&self.faults.set_len, "set_len")?;
        self.file.set_len(length)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.faults.on_sync_all.run();
        Faults::refuse(&self.faults.sync_all, "sync_all")?;
        self.file.sync_all()
    }

    fn syncer(&self) -> io::Result<Box<dyn Syncer>> {
        Ok(Box::new(FaultySyncer {
            file: self.file.try_clone()?,
            faults: Arc::clone(&self.faults),
        }))
    }
}

#[derive(Debug)]
struct FaultySyncer {
    file: File,
    faults: Arc<Faults>,
}

impl Syncer for FaultySyncer {
    fn sync_data(&self) -> io::Result<()> {
        self.faults.on_sync_data.run();
        Faults::refuse(&self.faults.sync_data, "sync_data")?;
        self.file.sync_data()
    }
}

/// A segment writer over a faulty sink and the file `<sequence>.gts` it writes in
/// `dir`.
///
/// # Errors
/// Returns the failure to create the file or to write the header.
pub(super) fn faulty_writer(
    dir: &Path,
    sequence: SegmentSequence,
) -> io::Result<(SegmentWriter, Arc<Faults>)> {
    let file = File::options()
        .write(true)
        .create_new(true)
        .open(dir.join(sequence.file_name()))?;
    let faults = Arc::new(Faults::default());
    let backing = Faulty {
        file,
        faults: Arc::clone(&faults),
    };
    let writer = SegmentWriter::start(Box::new(backing), sequence)?;
    Ok((writer, faults))
}
