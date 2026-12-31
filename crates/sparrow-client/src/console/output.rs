// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The console worker's local streams, and the report that one of them accepts no bytes.

use super::ConsoleStream;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::FileType,
    io::Errno,
};
use std::{
    io::{self, Write},
    os::fd::{AsFd, BorrowedFd},
    time::Instant,
};
use tokio::sync::watch;

/// The largest single write to a stream that reports readiness. A pipe or socket that is ready
/// takes this many bytes without waiting, unless another writer fills it first.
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
    /// The descriptor that reports whether the stream accepts bytes, for a kind that can block.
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

    /// A stream with a descriptor. A pipe, a socket and a terminal report readiness.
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
    pub(super) fn write_all(
        &mut self,
        mut data: &[u8],
        blocked: &watch::Sender<Option<ConsoleBlocked>>,
    ) -> io::Result<()> {
        if (self.descriptor)(&self.writer).is_none() {
            return self.writer.write_all(data);
        }
        while !data.is_empty() {
            // The process stdout keeps an unfinished line in memory. Written on its own, it does
            // not take the room that the check found for the next bytes.
            self.flush_ready(blocked)?;
            self.wait_ready(blocked);
            match self.writer.write(&data[..data.len().min(READY_BYTES)]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => data = &data[written..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Flush bytes that the worker wrote, reporting a stream that does not accept them.
    pub(super) fn flush_ready(
        &mut self,
        blocked: &watch::Sender<Option<ConsoleBlocked>>,
    ) -> io::Result<()> {
        self.wait_ready(blocked);
        self.writer.flush()
    }

    /// Flush with nothing of the worker's outstanding, so an idle stream is not waited for.
    pub(super) fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }

    /// Return when the stream accepts bytes or has failed, which the next write then reports.
    fn wait_ready(&self, blocked: &watch::Sender<Option<ConsoleBlocked>>) {
        let Some(fd) = (self.descriptor)(&self.writer) else {
            return;
        };
        if ready(fd, Some(&Timespec::default())) {
            return;
        }
        blocked.send_replace(Some(ConsoleBlocked {
            stream: self.stream,
            since: Instant::now(),
        }));
        ready(fd, None);
        blocked.send_replace(None);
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
