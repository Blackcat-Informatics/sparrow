// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Recovery of a segment file cut at an arbitrary byte: keep the complete pages,
//! drop the rest and report what was dropped.

use std::{
    error::Error as StdError,
    fmt,
    fs::{File, OpenOptions},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
};

use purrdf::gts::v2::{
    FrameType, ReadCapacity,
    forward::{ArrivalKind, Event, Stream, Value},
};

use super::{
    error::{Cause, SegmentDamage, SegmentError},
    reader::{ReadFailure, live_header, without_zero_tail},
    scan::holds_linked_frame,
};

/// The bytes given to PurRDF's forward reader at a time.
const SCAN_CHUNK_BYTES: usize = 64 * 1024;

/// What a recovery kept and what it dropped.
///
/// The tail it drops never holds an envelope: a page's envelope rows are written
/// after the page's unit, so a record in the dropped tail cannot be counted, only
/// bounded from below.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentRecovery {
    /// The file length after the recovery. It ends after the last complete page,
    /// and after the commit that directly follows it when that commit is whole.
    pub kept_bytes: u64,
    /// The bytes the recovery removed from the end of the file.
    pub dropped_bytes: u64,
    /// The units of pages in the dropped bytes that were written whole but whose
    /// envelope was not: each held at least one record, and how many is unknown.
    pub units_lost: u64,
    /// The bytes after the last whole frame: a frame that was cut, or zero bytes. They
    /// are part of the dropped bytes. A cut frame may have held a further unit; that
    /// loss is not in `units_lost`.
    pub torn_bytes: u64,
}

impl SegmentRecovery {
    /// The records the dropped bytes are known to have held at least: one for each
    /// unit in `units_lost`.
    #[must_use]
    pub const fn records_lost_at_least(&self) -> u64 {
        self.units_lost
    }

    /// Whether the recovery removed nothing.
    #[must_use]
    pub const fn is_whole(&self) -> bool {
        self.dropped_bytes == 0
    }
}

/// Why a segment file was not recovered.
#[derive(Debug)]
pub enum RecoverError {
    /// The file could not be opened, read, truncated or synced.
    Io {
        /// What was being done.
        operation: &'static str,
        /// The file.
        path: PathBuf,
        /// The cause.
        source: Arc<io::Error>,
    },
    /// The file is damaged beyond a cut tail: it is not a generation-two segment
    /// of this module's writer, or a frame before the end failed its checks. The
    /// file is unchanged.
    Damaged(SegmentDamage),
    /// PurRDF could not read the file. The file is unchanged.
    Unreadable {
        /// The cause.
        source: Cause,
    },
}

impl fmt::Display for RecoverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io {
                operation, path, ..
            } => write!(f, "could not {operation} {}", path.display()),
            Self::Damaged(damage) => write!(f, "the segment is damaged: {damage}"),
            Self::Unreadable { .. } => f.write_str("PurRDF could not read the segment"),
        }
    }
}

impl StdError for RecoverError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Io { source, .. } => Some(&**source),
            Self::Unreadable { source } => Some(&**source),
            Self::Damaged(_) => None,
        }
    }
}

impl From<RecoverError> for SegmentError {
    fn from(error: RecoverError) -> Self {
        match error {
            RecoverError::Damaged(damage) => Self::Damaged(damage),
            RecoverError::Unreadable { source } => Self::Unreadable { source },
            RecoverError::Io { source, .. } => Self::Unreadable { source },
        }
    }
}

/// The most rows PurRDF writes in one `Quads` frame. A longer row group is split
/// into frames of this many rows, so a frame of exactly this many rows may end in
/// the middle of a page's rows. Observed in purrdf-gts 5.1: a row group of pages of
/// ten rows splits at 410 pages, which is 4,100 rows.
const QUADS_FRAME_ROWS: u64 = 4095;

/// Where the last complete page ends, and what follows it.
#[derive(Debug)]
struct Scan {
    /// The end and row count of the last `Quads` frame, until the frame after it
    /// shows whether it ended its row group.
    open_quads: Option<(u64, u64)>,
    keep: u64,
    frames_end: u64,
    units_lost: u64,
    unclean_frames: usize,
}

impl Scan {
    /// A `Quads` frame ends its row group, and so every page in it is whole, when it
    /// holds fewer rows than a frame takes or the frame after it is not a `Quads`
    /// frame. Keep it then.
    fn settle_quads(&mut self, next_is_quads: bool) {
        if let Some((end, rows)) = self.open_quads.take()
            && (rows < QUADS_FRAME_ROWS || !next_is_quads)
        {
            self.keep = end;
            self.units_lost = 0;
        }
    }

    /// The end of the stream: the last `Quads` frame ends its group only when it is
    /// short.
    fn finish(&mut self) {
        if let Some((end, rows)) = self.open_quads.take()
            && rows < QUADS_FRAME_ROWS
        {
            self.keep = end;
            self.units_lost = 0;
        }
    }

    fn frame(&mut self, kind: Option<u64>, offset: u64, length: u64) {
        let end = offset.saturating_add(length);
        self.frames_end = self.frames_end.max(end);
        let kind = kind.and_then(FrameType::from_code);
        self.settle_quads(kind == Some(FrameType::Quads));
        match kind {
            Some(FrameType::Quads) => self.open_quads = Some((end, 0)),
            // The commit that closes a flush is kept with the pages it commits.
            Some(FrameType::Commit) if offset == self.keep => self.keep = end,
            Some(FrameType::Blob) => self.units_lost += 1,
            _ => {}
        }
    }
}

/// Recover the segment file at `path` to its last complete page.
///
/// A page is complete when the row group that carries its envelope is whole: the recovery
/// keeps every page whose envelope frame is whole, where a frame of 4,095 rows counts only
/// when a frame other than a `Quads` frame follows it, and drops every byte after the last
/// one, including units whose envelope was cut. When bytes are dropped the file is truncated and synced; a
/// whole file is not written.
///
/// A file shorter than the segment header that is a prefix of it holds no page and
/// is truncated to nothing, so its bytes are all dropped.
///
/// A frame whose length is damaged can claim the bytes behind it, which looks like a cut. So a
/// file is refused when a whole frame that links to the one before it follows the place of the
/// cut. A cut write leaves such a frame only when the cut record itself holds linked GTS frames.
///
/// # Errors
/// Returns [`RecoverError::Io`] when the file cannot be read, truncated or
/// synced, [`RecoverError::Damaged`] when the file does not begin with the header
/// the writer emits, a frame before the cut failed its payload, link, commit or
/// unit-digest check, or a whole, linked frame follows the cut, and
/// [`RecoverError::Unreadable`] when PurRDF stops reading.
/// The file is unchanged in the last two cases.
pub fn recover_pages(path: &Path) -> Result<SegmentRecovery, RecoverError> {
    let io_error = |operation: &'static str| {
        let path = path.to_path_buf();
        move |source: io::Error| RecoverError::Io {
            operation,
            path: path.clone(),
            source: Arc::new(source),
        }
    };
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(io_error("open"))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(io_error("read"))?;
    let recovery = inspect(&bytes)?;
    if !recovery.is_whole() {
        truncate(&file, recovery.kept_bytes).map_err(io_error("truncate"))?;
    }
    Ok(recovery)
}

/// What a recovery of a file that holds `bytes` keeps and drops.
///
/// # Errors
/// As [`recover_pages`], without the failures of the file.
pub(super) fn inspect(bytes: &[u8]) -> Result<SegmentRecovery, RecoverError> {
    let header = live_header().map_err(|error| match error {
        SegmentError::Unreadable { source } => RecoverError::Unreadable { source },
        other => RecoverError::Unreadable {
            source: Arc::new(other),
        },
    })?;
    let length = as_u64(bytes.len());
    if bytes.len() < header.len() {
        if !header.starts_with(bytes) {
            return Err(RecoverError::Damaged(SegmentDamage::ShortFile {
                length: bytes.len(),
            }));
        }
        return Ok(SegmentRecovery {
            kept_bytes: 0,
            dropped_bytes: length,
            units_lost: 0,
            torn_bytes: length,
        });
    }
    if !bytes.starts_with(&header) {
        return Err(RecoverError::Damaged(SegmentDamage::NotGenerationTwo));
    }
    let header_length = as_u64(header.len());
    let mut scan = Scan {
        open_quads: None,
        keep: header_length,
        frames_end: header_length,
        units_lost: 0,
        unclean_frames: 0,
    };
    // Zero bytes can complete a cut frame, so PurRDF does not get the ones at the end.
    let body = without_zero_tail(bytes);
    let mut stream = Stream::new(ReadCapacity::default());
    for chunk in body.chunks(SCAN_CHUNK_BYTES) {
        stream
            .feed(chunk, |event| observe(&mut scan, event))
            .map_err(|error| RecoverError::Unreadable {
                source: Arc::new(ReadFailure(format!("{error:?}"))),
            })?;
    }
    scan.finish();
    if scan.unclean_frames != 0 {
        return Err(RecoverError::Damaged(SegmentDamage::FrameFailures {
            count: scan.unclean_frames,
        }));
    }
    let frames_end = usize::try_from(scan.frames_end).unwrap_or(usize::MAX);
    if holds_linked_frame(body, frames_end) {
        return Err(RecoverError::Damaged(SegmentDamage::FrameAfterCut {
            at: scan.frames_end,
        }));
    }
    let kept = scan.keep.min(length);
    Ok(SegmentRecovery {
        kept_bytes: kept,
        dropped_bytes: length - kept,
        units_lost: scan.units_lost,
        torn_bytes: length.saturating_sub(scan.frames_end),
    })
}

fn as_u64(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

/// Set the file's length and make the new length durable.
fn truncate(file: &File, length: u64) -> io::Result<()> {
    file.set_len(length)?;
    file.sync_all()
}

/// Fold one PurRDF event into the scan.
fn observe(scan: &mut Scan, event: Event<'_>) {
    match event {
        Event::Frame {
            offset,
            length,
            frame_type,
            payload,
            link,
            commit,
            stopped,
            ..
        } => {
            let clean = payload == purrdf::gts::v2::PayloadOutcome::Verified
                && link.state != purrdf::gts::v2::LinkState::Broken
                && !stopped
                && commit.is_none_or(|check| check.valid);
            if clean {
                scan.frame(frame_type, offset, length);
            } else {
                scan.unclean_frames += 1;
            }
        }
        Event::Content { checks, .. } if checks.unit_mismatches != 0 => scan.unclean_frames += 1,
        Event::Arrival(arrival, Value::Row(_)) if arrival.kind == ArrivalKind::Row => {
            if let Some((_, rows)) = &mut scan.open_quads {
                *rows += 1;
            }
        }
        _ => {}
    }
}
