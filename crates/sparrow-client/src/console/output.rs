// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The console worker's local streams, and the report that one of them accepts no bytes.

use super::ConsoleStream;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::FileType,
    io::{Errno, ReadWriteFlags, pwritev2, write},
};
use std::{
    io::{self, IoSlice, Write},
    os::fd::{AsFd, BorrowedFd},
    time::Instant,
};
use tokio::sync::watch;

/// The largest single write to a stream that is asked for readiness first. A named pipe that is
/// ready takes this many bytes without waiting, unless another writer fills it first.
const READY_BYTES: usize = 4096;

/// The console's worker waits on a stream that accepts no bytes. The lines accepted before stay
/// queued, and the worker writes them when the stream accepts bytes again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsoleBlocked {
    /// The stream that accepts no bytes. One worker writes both streams in order, so lines for
    /// the other stream wait too.
    pub stream: ConsoleStream,
    /// When the write that waits began.
    pub since: Instant,
}

/// One local stream of the worker.
pub(super) struct Output<W> {
    stream: ConsoleStream,
    writer: W,
    /// The descriptor that takes the bytes and reports a refusal, for a kind that can block.
    descriptor: fn(&W) -> Option<BorrowedFd<'_>>,
}

impl<W: Write> Output<W> {
    /// A stream that cannot report readiness: a write waits inside the writer, unreported.
    pub(super) fn opaque(stream: ConsoleStream, writer: W) -> Self {
        Self {
            stream,
            writer,
            descriptor: |_| None,
        }
    }

    /// A stream with a descriptor. A pipe, a socket and a terminal report that they accept no bytes.
    pub(super) fn descriptor(stream: ConsoleStream, writer: W) -> Self
    where
        W: AsFd,
    {
        Self {
            stream,
            writer,
            descriptor: |writer| {
                let fd = writer.as_fd();
                let kind = FileType::from_raw_mode(rustix::fs::fstat(fd).ok()?.st_mode);
                matches!(
                    kind,
                    FileType::Fifo | FileType::Socket | FileType::CharacterDevice
                )
                .then_some(fd)
            },
        }
    }

    /// Write all of `data`. While the stream accepts no bytes, `blocked` says so.
    ///
    /// A stream with a descriptor takes the bytes directly, so none of them stay in the buffer of
    /// the process stdout. What the program itself left in that buffer goes first.
    pub(super) fn write_all(
        &mut self,
        mut data: &[u8],
        blocked: &watch::Sender<Option<ConsoleBlocked>>,
    ) -> io::Result<()> {
        if (self.descriptor)(&self.writer).is_none() {
            return self.writer.write_all(data);
        }
        self.writer.flush()?;
        let Some(fd) = (self.descriptor)(&self.writer) else {
            return self.writer.write_all(data);
        };
        while !data.is_empty() {
            match write_now(fd, data) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => data = &data[written..],
                Err(Errno::INTR) => {}
                Err(Errno::AGAIN) => {
                    blocked.send_replace(Some(ConsoleBlocked {
                        stream: self.stream,
                        since: Instant::now(),
                    }));
                    ready(fd, None);
                    blocked.send_replace(None);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Flush what the writer holds in memory.
    pub(super) fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

/// Write what `fd` takes now, or fail with `AGAIN` when it takes nothing. Only this call does not
/// wait: the mode of the stream belongs to every process that shares it and stays as it is.
fn write_now(fd: BorrowedFd<'_>, data: &[u8]) -> Result<usize, Errno> {
    match pwritev2(fd, &[IoSlice::new(data)], u64::MAX, ReadWriteFlags::NOWAIT) {
        // A terminal and a named pipe do not know such a write; they are asked before it.
        Err(Errno::OPNOTSUPP) if ready(fd, Some(&Timespec::default())) => {
            write(fd, &data[..data.len().min(READY_BYTES)])
        }
        Err(Errno::OPNOTSUPP) => Err(Errno::AGAIN),
        outcome => outcome,
    }
}

/// Whether a write to `fd` can go ahead within `timeout`. A failed or closed stream counts as
/// ready, because its write returns the error. So does a failed poll: the write then waits as it
/// does on a stream that cannot report readiness.
fn ready(fd: BorrowedFd<'_>, timeout: Option<&Timespec>) -> bool {
    loop {
        match poll(&mut [PollFd::from_borrowed_fd(fd, PollFlags::OUT)], timeout) {
            Ok(count) => return count > 0,
            Err(Errno::INTR) => {}
            Err(_) => return true,
        }
    }
}

/// Fill `pipe` until it accepts no more bytes, and return how many it took.
#[cfg(test)]
pub(super) fn fill(pipe: &mut std::io::PipeWriter) -> usize {
    let mut filled = 0;
    while ready(pipe.as_fd(), Some(&Timespec::default())) {
        pipe.write_all(&[b'#'; READY_BYTES]).unwrap();
        filled += READY_BYTES;
    }
    filled
}
