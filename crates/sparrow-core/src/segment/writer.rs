// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The writer of one live segment file.

use std::{
    borrow::Cow,
    error::Error as StdError,
    fs::{File, OpenOptions},
    io,
    ops::Range,
    path::Path,
    sync::Arc,
};

use purrdf::{
    gts::v2::{
        FrameCompression, Line, RdfFold, SegmentWriter as Encoder, Term, TermId, TypedValue,
    },
    xsd::datatype::XSD_STRING,
};

use super::{
    envelope::{Predicate, encode_lengths, encode_source_times, format_iri, page_subject},
    error::{CutBack, SegmentError, SyncReport},
    layout::{self, GROUP_PAGES_MAX, Layout, PAGE_BYTES_MAX, PagePlan, line_framed},
    sink::{Backing, FlushBuffer, Shared, Syncer},
    types::{Ordinal, SegmentBatch, SegmentPosition, SegmentSequence},
};

/// The largest buffer the writer keeps between flushes.
const RETAINED_BUFFER_BYTES: usize = 16 << 20;

/// The zstd level at which a page's blob is stored. PurRDF stores a payload compressed only
/// when it is at least 64 bytes and the frame saves more than 16 bytes.
pub(super) const PAYLOAD_ZSTD_LEVEL: i32 = 3;

/// A failure while PurRDF encodes a flush.
type EncodeFault = Box<dyn StdError + Send + Sync>;

/// The counts of a closed segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentClosed {
    /// The sequence of the segment.
    pub sequence: SegmentSequence,
    /// The records in the segment.
    pub records: u64,
    /// The pages in the segment.
    pub pages: u64,
    /// The file length in bytes, header included.
    pub bytes: u64,
    /// The least receipt time of any record in Unix milliseconds, or `None` for a
    /// segment with no record.
    pub least_received_ms: Option<u64>,
    /// The greatest receipt time of any record in Unix milliseconds, or `None` for
    /// a segment with no record.
    pub greatest_received_ms: Option<u64>,
}

/// A segment that could not be closed cleanly: the failure, and what the file
/// holds.
#[derive(Clone, Debug)]
pub struct SegmentCloseFailure {
    /// The failure that failed the writer, or the sync that failed in `close`.
    pub error: SegmentError,
    /// The counts of the last complete flush.
    pub written: SegmentClosed,
    /// The file length and records a successful sync covered. After a failed sync,
    /// records between this and `written` are acknowledged and of unknown
    /// durability.
    pub covered: SegmentPosition,
}

impl std::fmt::Display for SegmentCloseFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the segment closed with a failure: {}", self.error)
    }
}

impl StdError for SegmentCloseFailure {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.error)
    }
}

/// A handle that makes the written flushes of a segment durable from another
/// thread.
///
/// It owns a duplicate of the file descriptor and shares the writer's counts. The
/// file stays open until the handle is dropped.
#[derive(Debug)]
pub struct SegmentSyncHandle {
    syncer: Box<dyn Syncer>,
    shared: Arc<Shared>,
}

impl SegmentSyncHandle {
    /// Make every flush complete at this moment durable and return the file
    /// length and record count it covers.
    ///
    /// The counts are read before the file is synced, so records appended during
    /// the sync are not claimed. The syncs of one segment, through any handle and
    /// in `close`, run one at a time: a call waits for the sync in flight. An
    /// `append` does not wait for a sync.
    ///
    /// # Errors
    /// Returns the writer's failure when it is already failed, without syncing; a
    /// sync failure counts the records of unknown durability at this call. When
    /// the sync fails the writer is failed too: the error carries the covered
    /// counts and the number of acknowledged records of unknown durability, and
    /// the next `append` returns it. A later sync does not change that.
    pub fn sync(&self) -> Result<SegmentPosition, SegmentError> {
        let _turn = self.shared.sync_turn();
        let written = self.shared.with(|state| match state.standing() {
            Some(failure) => Err(failure),
            None => Ok(state.written),
        })?;
        match self.syncer.sync_data() {
            Ok(()) => {
                // A write that failed during the sync leaves `written` complete.
                self.shared.with(|state| state.covered = written);
                Ok(written)
            }
            Err(source) => Err(fail_sync(&self.shared, source)),
        }
    }
}

/// Fail the writer for a failed sync and return the failure that stands. The
/// caller holds the sync turn.
fn fail_sync(shared: &Shared, source: io::Error) -> SegmentError {
    // A failure that stands first is the one returned, so the cause is logged here.
    tracing::warn!(error = %source, "segment sync failed");
    shared.with(|state| {
        state.sync_failed = true;
        let report = SyncReport {
            covered: state.covered,
            unknown_records: 0,
        };
        let stored = state
            .failure
            .get_or_insert(SegmentError::Sync {
                source: Arc::new(source),
                report,
            })
            .clone();
        state.standing().unwrap_or(stored)
    })
}

/// The writer of one live GTS v2 segment file.
///
/// A segment is one file, `<sequence>.gts`, written through PurRDF's stream
/// profile writer. [`SegmentWriter::append`] writes one flush: whole records in
/// pages, with an envelope per page, ending in a commit. The format is in
/// `docs/segment-format.md`.
///
/// A writer is built and used on one thread: its encoder cannot move between threads.
/// It has one owner. A write error fails it: the file is
/// cut back to the last complete flush and every later call returns the first
/// failure.
#[derive(Debug)]
pub struct SegmentWriter {
    sequence: SegmentSequence,
    backing: Box<dyn Backing>,
    encoder: Encoder<FlushBuffer>,
    buffer: FlushBuffer,
    shared: Arc<Shared>,
    pages: u64,
    least_received_ms: Option<u64>,
    greatest_received_ms: Option<u64>,
    scratch: Vec<u8>,
    /// The most pages in a row group; a test lowers or raises it.
    group_pages_max: usize,
    /// The most bytes a page holds: the stored format's bound, unless a test measures another.
    page_bytes_max: usize,
}

const _: () = {
    const fn is_send<T: Send>() {}
    is_send::<SegmentSyncHandle>();
};

impl SegmentWriter {
    /// Create the file `<sequence>.gts` in `dir` and write the segment header.
    ///
    /// The file is synced and then the directory is synced before this returns,
    /// so a created segment is never an empty file and survives a power loss.
    ///
    /// # Errors
    /// Returns [`SegmentError::Create`] when the file exists, or cannot be
    /// created, written or synced. A file this call created is removed again.
    pub fn create(dir: &Path, sequence: SegmentSequence) -> Result<Self, SegmentError> {
        let path = dir.join(sequence.file_name());
        let created = |source: io::Error| SegmentError::Create {
            path: path.clone(),
            source: Arc::new(source),
        };
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(created)?;
        let started = Self::start(Box::new(file), sequence)
            .and_then(|writer| File::open(dir)?.sync_all().map(|()| writer));
        match started {
            Ok(writer) => {
                tracing::info!(
                    sequence = %sequence,
                    bytes = writer.bytes(),
                    "segment created"
                );
                Ok(writer)
            }
            Err(source) => {
                if let Err(error) = std::fs::remove_file(&path) {
                    tracing::warn!(
                        sequence = %sequence,
                        %error,
                        "a segment file that failed to start could not be removed"
                    );
                }
                Err(created(source))
            }
        }
    }

    /// Start a segment over `backing`: write the header and sync it.
    pub(crate) fn start(
        mut backing: Box<dyn Backing>,
        sequence: SegmentSequence,
    ) -> io::Result<Self> {
        let buffer = FlushBuffer::default();
        let compression = FrameCompression::level(PAYLOAD_ZSTD_LEVEL).map_err(io::Error::other)?;
        let encoder = Encoder::new_live(buffer.clone())?.compressed(compression);
        let header = buffer.take();
        backing.write_all(&header)?;
        backing.sync_all()?;
        let position = SegmentPosition {
            bytes: u64::try_from(header.len()).map_err(io::Error::other)?,
            records: 0,
        };
        buffer.give_back(header);
        Ok(Self {
            sequence,
            backing,
            encoder,
            buffer,
            shared: Arc::new(Shared::new(position)),
            pages: 0,
            least_received_ms: None,
            greatest_received_ms: None,
            scratch: Vec::new(),
            group_pages_max: GROUP_PAGES_MAX,
            page_bytes_max: PAGE_BYTES_MAX,
        })
    }

    /// Set the most pages of a row group, to write a group the bound forbids.
    #[cfg(test)]
    pub(super) fn set_group_pages_max(&mut self, pages: usize) {
        self.group_pages_max = pages;
    }

    /// Set the page byte bound, to measure pages of another size. The stored format
    /// bounds a page at `PAGE_BYTES_MAX`; a page written at another bound is not the
    /// format's page.
    #[cfg(test)]
    pub(super) fn set_page_bytes_max(&mut self, bytes: usize) {
        self.page_bytes_max = bytes;
    }

    /// The sequence of the segment.
    #[must_use]
    pub const fn sequence(&self) -> SegmentSequence {
        self.sequence
    }

    /// The records in the complete flushes.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.shared.with(|state| state.written.records)
    }

    /// The file length in bytes after the last complete flush, header included.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.shared.with(|state| state.written.bytes)
    }

    /// The pages in the complete flushes.
    #[must_use]
    pub(super) const fn pages(&self) -> u64 {
        self.pages
    }

    /// Append one flush and return the ordinals each batch received, in input
    /// order.
    ///
    /// Records that share a source and format are laid out together, the keys in
    /// order of first appearance, each batch's records contiguous and in order, so
    /// ordinals follow that layout and not the input order. A batch with no records receives an empty range; an empty flush
    /// writes nothing. The flush is encoded in memory and reaches the file with
    /// one write; it ends in a commit.
    ///
    /// # Errors
    /// Returns a refusal before anything is written, with no ordinal assigned and
    /// the writer usable, when a batch's record ends are inconsistent with its
    /// bytes, a record is over 64 MiB, a receipt time is after 9999-12-31T23:59:59.999Z,
    /// a source time is before the epoch or a batch's source times do not match its records. Returns
    /// [`SegmentError::Exhausted`] when a count would pass its range. Returns the
    /// writer's first failure, without writing, when it is failed. Returns [`SegmentError::Encode`] when
    /// PurRDF cannot encode the flush and [`SegmentError::Write`] when the write
    /// fails; both fail the writer, and after a write failure the file is cut back
    /// to the last complete flush.
    pub fn append(
        &mut self,
        flush: &[SegmentBatch<'_>],
    ) -> Result<Vec<Range<Ordinal>>, SegmentError> {
        if let Some(failure) = self.shared.failure() {
            return Err(failure);
        }
        let written = self.shared.with(|state| state.written);
        let layout = layout::plan(flush, self.pages, written.records, self.page_bytes_max)?;
        if layout.pages.is_empty() {
            return Ok(layout.ranges);
        }
        if let Err(source) = self.encode(flush, &layout) {
            drop(self.buffer.take());
            let failure = self.shared.fail(SegmentError::Encode {
                source: Arc::from(source),
            });
            tracing::warn!(sequence = %self.sequence, error = %failure, "segment writer failed");
            return Err(failure);
        }
        let bytes = self.buffer.take();
        if let Err(source) = self.backing.write_all(&bytes) {
            return Err(self.fail_write(source, written.bytes));
        }
        self.commit_flush(flush, &layout, written, bytes.len())?;
        if bytes.capacity() <= RETAINED_BUFFER_BYTES {
            self.buffer.give_back(bytes);
        }
        Ok(layout.ranges)
    }

    /// Account for a flush that reached the file.
    fn commit_flush(
        &mut self,
        flush: &[SegmentBatch<'_>],
        layout: &Layout,
        before: SegmentPosition,
        length: usize,
    ) -> Result<(), SegmentError> {
        let counted = |count: usize| {
            u64::try_from(count).map_err(|_| SegmentError::Exhausted { counter: "flush" })
        };
        let after = SegmentPosition {
            bytes: before
                .bytes
                .checked_add(counted(length)?)
                .ok_or(SegmentError::Exhausted { counter: "byte" })?,
            records: before
                .records
                .checked_add(counted(layout.records.len())?)
                .ok_or(SegmentError::Exhausted { counter: "record" })?,
        };
        self.pages += counted(layout.pages.len())?;
        for batch in flush.iter().filter(|batch| !batch.ends.is_empty()) {
            let at = batch.received_at_ms;
            self.least_received_ms = Some(self.least_received_ms.map_or(at, |least| least.min(at)));
            self.greatest_received_ms = Some(
                self.greatest_received_ms
                    .map_or(at, |greatest| greatest.max(at)),
            );
        }
        self.shared.with(|state| state.written = after);
        Ok(())
    }

    /// Fail the writer for a failed write: cut the flush back out of the file.
    fn fail_write(&mut self, source: io::Error, complete: u64) -> SegmentError {
        let cut = match self.backing.set_len(complete) {
            Ok(()) => CutBack::Restored,
            Err(error) => CutBack::Failed(Arc::new(error)),
        };
        if let CutBack::Failed(error) = &cut {
            // A failure that stands first is the one returned; the file may still
            // hold this flush, so the cut's failure is logged.
            tracing::warn!(sequence = %self.sequence, %error, "a failed flush could not be cut back");
        }
        let failure = self.shared.fail(SegmentError::Write {
            source: Arc::new(source),
            cut,
        });
        tracing::warn!(sequence = %self.sequence, error = %failure, "segment writer failed");
        failure
    }

    /// Encode the flush into the buffer: row groups of whole pages, then a commit.
    fn encode(&mut self, flush: &[SegmentBatch<'_>], layout: &Layout) -> Result<(), EncodeFault> {
        let mut number = self.pages;
        for group in layout.pages.chunks(self.group_pages_max) {
            let mut digests = Vec::with_capacity(group.len());
            for page in group {
                let bytes = page_bytes(flush, layout, page, &mut self.scratch)?;
                digests.push(self.encoder.add_blob(bytes, None)?);
            }
            let fold = group_rows(self.sequence, number, flush, layout, group, &digests)?;
            self.encoder.add_rdf(&fold)?;
            number += u64::try_from(group.len())?;
        }
        self.encoder.add_commit()?;
        Ok(())
    }

    /// A handle that syncs the written flushes from another thread.
    ///
    /// # Errors
    /// Returns [`SegmentError::Duplicate`] when the descriptor cannot be
    /// duplicated.
    pub fn sync_handle(&self) -> Result<SegmentSyncHandle, SegmentError> {
        let syncer = self
            .backing
            .syncer()
            .map_err(|source| SegmentError::Duplicate {
                source: Arc::new(source),
            })?;
        Ok(SegmentSyncHandle {
            syncer,
            shared: Arc::clone(&self.shared),
        })
    }

    fn closed(&self, written: SegmentPosition) -> SegmentClosed {
        SegmentClosed {
            sequence: self.sequence,
            records: written.records,
            pages: self.pages,
            bytes: written.bytes,
            least_received_ms: self.least_received_ms,
            greatest_received_ms: self.greatest_received_ms,
        }
    }

    /// Sync the file and return the counts of the segment.
    ///
    /// Every successful `append` ends in a commit, so closing appends none: a
    /// segment with a flush ends at a valid commit, and one with none is the header
    /// alone. A sync in flight through a handle ends first, and its outcome counts.
    ///
    /// # Errors
    /// Returns the counts with the failure. A writer failed by a write or an
    /// encoding is synced, and `written` is the last complete flush; `covered`
    /// reaches it only when that sync succeeds and no sync of the file has failed.
    /// A writer failed by a sync reports its written and covered counts and does
    /// not claim the difference durable. A `sync_all` that fails here fails a
    /// healthy writer as a failed sync, with the same report.
    pub fn close(mut self) -> Result<SegmentClosed, Box<SegmentCloseFailure>> {
        // The handle's sync in flight ends, with its outcome recorded, before the
        // state is read; none starts until this returns.
        let _turn = self.shared.sync_turn();
        let (written, failure) = self.shared.with(|state| (state.written, state.standing()));
        let closed = self.closed(written);
        let error = match failure {
            Some(failure @ SegmentError::Sync { .. }) => failure,
            Some(failure) => {
                let synced = self.backing.sync_all();
                if let Err(error) = &synced {
                    tracing::warn!(sequence = %self.sequence, %error, "sync_all failed while closing a failed segment");
                }
                // A sync that failed after the write failure is not the failure
                // that stands, and it took the write-back error with it.
                self.shared.with(|state| {
                    state.sync_failed |= synced.is_err();
                    if !state.sync_failed {
                        state.covered = written;
                    }
                });
                failure
            }
            None => match self.backing.sync_all() {
                Ok(()) => {
                    self.shared.with(|state| state.covered = written);
                    tracing::info!(
                        sequence = %self.sequence,
                        records = closed.records,
                        pages = closed.pages,
                        bytes = closed.bytes,
                        "segment closed"
                    );
                    return Ok(closed);
                }
                Err(source) => fail_sync(&self.shared, source),
            },
        };
        let covered = self.shared.with(|state| state.covered);
        Err(Box::new(SegmentCloseFailure {
            error,
            written: closed,
            covered,
        }))
    }
}

/// The bytes of a page: the records' bytes in the batch when they are one run,
/// otherwise the records gathered in `scratch`.
fn page_bytes<'a>(
    flush: &'a [SegmentBatch<'_>],
    layout: &Layout,
    page: &PagePlan,
    scratch: &'a mut Vec<u8>,
) -> Result<&'a [u8], EncodeFault> {
    let records = layout
        .records
        .get(page.records.clone())
        .ok_or("a page names records outside the layout")?;
    let (Some(first), Some(last)) = (records.first(), records.last()) else {
        return Err("a page holds no record".into());
    };
    if first.batch == last.batch {
        let batch = flush
            .get(first.batch)
            .ok_or("a page names a missing batch")?;
        return Ok(batch
            .bytes
            .get(first.bytes.start..last.bytes.end)
            .ok_or("a page names bytes outside its batch")?);
    }
    scratch.clear();
    for record in records {
        let batch = flush
            .get(record.batch)
            .ok_or("a record names a missing batch")?;
        let bytes = batch
            .bytes
            .get(record.bytes.clone())
            .ok_or("a record names bytes outside its batch")?;
        scratch.try_reserve(bytes.len())?;
        scratch.extend_from_slice(bytes);
    }
    Ok(scratch.as_slice())
}

/// The record slices of a page.
fn page_records<'a>(
    flush: &'a [SegmentBatch<'_>],
    layout: &'a Layout,
    page: &PagePlan,
) -> Result<impl Iterator<Item = &'a [u8]>, EncodeFault> {
    let records = layout
        .records
        .get(page.records.clone())
        .ok_or("a page names records outside the layout")?;
    let mut slices = Vec::with_capacity(records.len());
    for record in records {
        let batch = flush
            .get(record.batch)
            .ok_or("a record names a missing batch")?;
        slices.push(
            batch
                .bytes
                .get(record.bytes.clone())
                .ok_or("a record names bytes outside its batch")?,
        );
    }
    Ok(slices.into_iter())
}

/// The predicate and datatype terms of a fold.
struct Vocabulary {
    /// Each predicate with its term.
    predicates: Vec<(Predicate, TermId)>,
    string: TermId,
}

impl Vocabulary {
    fn intern(fold: &mut RdfFold) -> Result<Self, EncodeFault> {
        let mut predicates = Vec::with_capacity(Predicate::ALL.len());
        for predicate in Predicate::ALL {
            let term = fold.intern_term(Term::Iri(Cow::Owned(predicate.iri())))?;
            predicates.push((predicate, term));
        }
        let string = fold.intern_term(Term::Iri(Cow::Borrowed(XSD_STRING)))?;
        Ok(Self { predicates, string })
    }

    fn term(&self, predicate: Predicate) -> Result<TermId, EncodeFault> {
        self.predicates
            .iter()
            .find_map(|(known, term)| (*known == predicate).then_some(*term))
            .ok_or_else(|| "a predicate has no term".into())
    }
}

/// The rows of one page: every row has the page's subject.
struct PageRows<'f> {
    fold: &'f mut RdfFold,
    vocabulary: &'f Vocabulary,
    subject: TermId,
}

impl PageRows<'_> {
    /// Add the row `predicate object` to the page.
    fn add(&mut self, predicate: Predicate, object: TermId) -> Result<(), EncodeFault> {
        let predicate = self.vocabulary.term(predicate)?;
        self.fold
            .add_line(Line::Quad([self.subject, predicate, object], None))?;
        Ok(())
    }
}

/// The time value of an instant in Unix milliseconds.
fn time_value(fold: &mut RdfFold, at_ms: u64) -> Result<TermId, EncodeFault> {
    Ok(fold.intern_literal_value(TypedValue::Time {
        seconds: i64::try_from(at_ms / 1000)?,
        nanoseconds: u32::try_from(at_ms % 1000 * 1_000_000)?,
    })?)
}

/// The envelope rows of one row group, as a fold. `number` is the page number of
/// the group's first page.
fn group_rows(
    sequence: SegmentSequence,
    number: u64,
    flush: &[SegmentBatch<'_>],
    layout: &Layout,
    group: &[PagePlan],
    digests: &[[u8; 32]],
) -> Result<RdfFold, EncodeFault> {
    let mut fold = RdfFold::default();
    let vocabulary = Vocabulary::intern(&mut fold)?;
    for (index, (page, digest)) in group.iter().zip(digests).enumerate() {
        let subject = page_subject(sequence, number + u64::try_from(index)?);
        let subject = fold.intern_term(Term::Iri(Cow::Owned(subject)))?;
        let batch = flush
            .get(page.batch)
            .ok_or("a page names a missing batch")?;
        let count = u64::try_from(page.records.len())?;
        let first_ordinal = layout.ordinal(page.records.start)?;
        let digest = fold.intern_literal_value(TypedValue::Octets(digest))?;
        let source = fold.intern_term(Term::Typed {
            lexical: Cow::Borrowed(batch.source.as_str()),
            datatype: vocabulary.string,
        })?;
        let format = fold.intern_term(Term::Iri(Cow::Owned(format_iri(batch.format))))?;
        let received_from = time_value(&mut fold, page.received_ms.0)?;
        let received_to = time_value(&mut fold, page.received_ms.1)?;
        let events = match page.event_ms {
            Some((from, to)) => Some((time_value(&mut fold, from)?, time_value(&mut fold, to)?)),
            None => None,
        };
        let first = fold.intern_literal_value(TypedValue::Unsigned(first_ordinal))?;
        let records = fold.intern_literal_value(TypedValue::Unsigned(count))?;
        let lengths = if count >= 2 && !line_framed(page_records(flush, layout, page)?) {
            let value = encode_lengths(page_records(flush, layout, page)?.map(<[u8]>::len));
            Some(fold.intern_literal_value(TypedValue::Octets(&value))?)
        } else {
            None
        };
        let source_times = if page.event_ms.is_some() {
            let records = layout
                .records
                .get(page.records.clone())
                .ok_or("a page names records outside the layout")?;
            let mut times = Vec::with_capacity(records.len());
            for record in records {
                let batch = flush
                    .get(record.batch)
                    .ok_or("a record names a missing batch")?;
                times.push(layout::source_time_ns(batch, record.record));
            }
            let value = encode_source_times(times.into_iter());
            Some(fold.intern_literal_value(TypedValue::Octets(&value))?)
        } else {
            None
        };
        let mut rows = PageRows {
            fold: &mut fold,
            vocabulary: &vocabulary,
            subject,
        };
        rows.add(Predicate::Digest, digest)?;
        rows.add(Predicate::Source, source)?;
        rows.add(Predicate::Format, format)?;
        rows.add(Predicate::ReceivedFrom, received_from)?;
        rows.add(Predicate::ReceivedTo, received_to)?;
        if let Some((from, to)) = events {
            rows.add(Predicate::EventFrom, from)?;
            rows.add(Predicate::EventTo, to)?;
        }
        rows.add(Predicate::First, first)?;
        rows.add(Predicate::Records, records)?;
        if let Some(lengths) = lengths {
            rows.add(Predicate::Lengths, lengths)?;
        }
        if let Some(source_times) = source_times {
            rows.add(Predicate::SourceTimes, source_times)?;
        }
    }
    Ok(fold)
}
