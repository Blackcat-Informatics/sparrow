// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The reader of one segment file that decodes only the pages its caller asks for.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    ops::Range,
    path::Path,
};

use purrdf::gts::v2::{
    DefinitionFindings, FormedBudget, FrameEnvelope, FrameField, FrameType, Header, Item, ItemKind,
    LinkState, PayloadBudget, PayloadCapacity, PayloadState, RdfFold, ReadCapacity, RowFindings,
    SegmentDictionary, SegmentVerifier, ValueName, ValueStore,
    forward::{WalkEnd, walk_structure},
};

use super::{
    error::{PageFault, SegmentDamage, SegmentError},
    reader::{
        Digest, Envelope, HEADERS, SegmentEndState, SegmentPage, envelopes_of, for_each_envelope,
        read, whole, without_zero_tail,
    },
    types::SegmentSequence,
};

/// Where the bytes of a page are.
enum Blob<'a> {
    /// The frames that store them, with the stored bytes still encoded, each with its place in
    /// the file. The writer stores one copy for each page, so pages with the
    /// same bytes have several.
    Stored(Vec<(Range<usize>, FrameEnvelope<'a>)>),
    /// The decoded bytes, from a whole read.
    Decoded(Cow<'a, [u8]>),
}

/// The blobs of one segment, by digest.
pub(super) struct Blobs<'a> {
    blobs: HashMap<Digest, Blob<'a>>,
    capacity: PayloadCapacity,
    registry: std::num::NonZeroU64,
    /// Whether the file ends at a commit, as every closed segment does.
    pub(super) committed: bool,
}

impl<'a> Blobs<'a> {
    /// The blobs a walk found, still encoded.
    fn of(stored: Stored<'a>) -> Self {
        Self {
            blobs: stored
                .blobs
                .into_iter()
                .map(|(digest, frames)| (digest, Blob::Stored(frames)))
                .collect(),
            capacity: ReadCapacity::default().payload,
            registry: stored.registry,
            committed: stored.committed,
        }
    }

    /// Decode the page `number` that `envelope` describes.
    ///
    /// # Errors
    /// Returns [`SegmentError::Damaged`] when no stored copy of the page's bytes matches the
    /// digest its frame declares, or the bytes do not divide into the envelope's records.
    pub(super) fn page(
        &self,
        number: u64,
        envelope: Envelope,
    ) -> Result<SegmentPage<'_>, SegmentError> {
        let bytes = match self.blobs.get(&envelope.digest) {
            None => return Err(no_blob(number)),
            Some(Blob::Decoded(bytes)) => Cow::Borrowed(bytes.as_ref()),
            Some(Blob::Stored(frames)) => {
                let mut found = None;
                for (_, frame) in frames {
                    found = payload(frame, self.registry, self.capacity)?;
                    if found.is_some() {
                        break;
                    }
                }
                found.ok_or(SegmentError::Damaged(SegmentDamage::FrameFailures {
                    count: frames.len(),
                }))?
            }
        };
        envelope.page(number, bytes)
    }

    /// Where the pages of the file are, for a later read of single pages. `None` for a file that
    /// was read whole, whose frames are not known.
    pub(super) fn index(&self, envelopes: &[Envelope]) -> Option<Index> {
        let mut frames = HashMap::with_capacity(self.blobs.len());
        for (digest, blob) in &self.blobs {
            let Blob::Stored(stored) = blob else {
                return None;
            };
            let places = stored
                .iter()
                .map(|(range, frame)| Place::of(range.clone(), frame))
                .collect::<Option<Box<[_]>>>()?;
            frames.insert(*digest, places);
        }
        Some(Index {
            envelopes: envelopes.into(),
            frames,
            capacity: self.capacity,
            registry: self.registry,
            committed: self.committed,
        })
    }
}

/// The decoded payload of a page's frame, or `None` when it does not have the digest the frame
/// declares.
fn payload<'a>(
    frame: &FrameEnvelope<'a>,
    registry: std::num::NonZeroU64,
    capacity: PayloadCapacity,
) -> Result<Option<Cow<'a, [u8]>>, SegmentError> {
    // The walk that found the frame verified its link, so the predecessor given here and the
    // link this check reports have no meaning.
    let checked = frame
        .check(
            &Digest::default(),
            None,
            registry,
            &mut PayloadBudget::new(capacity),
        )
        .map_err(|error| SegmentError::Unreadable {
            source: std::sync::Arc::new(error),
        })?;
    Ok(match checked.payload.state {
        PayloadState::Verified(bytes) => Some(bytes),
        _ => None,
    })
}

/// Where a frame of a page is, and the digest it declares for its payload. The digest comes from
/// the walk that verified the link of the frame, which covers it.
struct Place {
    range: Range<usize>,
    payload: Digest,
}

impl Place {
    /// The place of the page frame `frame`, whose bytes are at `range`.
    fn of(range: Range<usize>, frame: &FrameEnvelope<'_>) -> Option<Self> {
        Some(Self {
            range,
            payload: payload_digest(frame)?,
        })
    }

    /// The decoded page in `stored`, the bytes read at this place. `None` when they are not a
    /// frame that declares the payload digest the walk verified, or its payload does not have
    /// that digest.
    fn page_bytes<'a>(
        &self,
        stored: &'a [u8],
        registry: std::num::NonZeroU64,
        capacity: PayloadCapacity,
    ) -> Result<Option<Cow<'a, [u8]>>, SegmentError> {
        let frame = Item::first(stored)
            .ok()
            .flatten()
            .and_then(|item| item.frame().ok().flatten());
        match frame {
            Some(frame) if payload_digest(&frame) == Some(self.payload) => {
                payload(&frame, registry, capacity)
            }
            _ => Ok(None),
        }
    }
}

/// The rows of a segment file and the place of each page in it, without the file's bytes.
pub(super) struct Index {
    pub(super) envelopes: Box<[Envelope]>,
    frames: HashMap<Digest, Box<[Place]>>,
    capacity: PayloadCapacity,
    registry: std::num::NonZeroU64,
    /// As [`Blobs::committed`].
    pub(super) committed: bool,
}

impl Index {
    /// Decode the page `number` that `envelope` describes from the bytes that `read` returns for
    /// a range of the file. The frame must declare the payload digest that the walk verified, and
    /// its payload must have that digest.
    ///
    /// # Errors
    /// As [`Blobs::page`], and the error of `read`.
    pub(super) fn page(
        &self,
        number: u64,
        envelope: Envelope,
        read: impl Fn(&Range<usize>) -> std::io::Result<Vec<u8>>,
    ) -> Result<SegmentPage<'static>, SegmentError> {
        let places = self
            .frames
            .get(&envelope.digest)
            .ok_or_else(|| no_blob(number))?;
        for place in places {
            let stored = read(&place.range).map_err(|error| SegmentError::Unreadable {
                source: std::sync::Arc::new(error),
            })?;
            if let Some(bytes) = place.page_bytes(&stored, self.registry, self.capacity)? {
                return envelope.page(number, Cow::Owned(bytes.into_owned()));
            }
        }
        Err(SegmentError::Damaged(SegmentDamage::FrameFailures {
            count: places.len(),
        }))
    }

    /// The memory the index holds, about.
    pub(super) fn held_bytes(&self) -> usize {
        let pages: usize = self.envelopes.iter().map(Envelope::held_bytes).sum();
        let frames: usize = self
            .frames
            .values()
            .map(|places| size_of::<(Digest, Box<[Place]>)>() + size_of_val(&**places))
            .sum();
        pages + frames
    }
}

fn no_blob(page: u64) -> SegmentError {
    SegmentError::Damaged(SegmentDamage::Page {
        page,
        fact: PageFault::NoBlob,
    })
}

/// Read the envelope of every page of a segment file, and find the bytes of each page without
/// decoding them.
///
/// The link of every frame, every commit and the payload of every frame except those of pages
/// are verified. A link covers the digest of a page's bytes and not the bytes, so damage in them
/// is found by [`Blobs::page`] and not here. The stream profile, which bounds the frames between
/// commits and the bytes between parity frames, is not checked. A file whose frames fail a check
/// made here is read by [`whole`], which decides whether it is a cut file, another form of a
/// segment, or damaged. Rows that do not describe pages are refused here.
///
/// # Errors
/// As [`super::read`].
pub(super) fn open(
    bytes: &[u8],
    sequence: SegmentSequence,
) -> Result<(Vec<Envelope>, Blobs<'_>), SegmentError> {
    if let Some(stored) = stored(without_zero_tail(bytes)) {
        let envelopes = envelopes_of(&stored.rdf, sequence)?;
        for (number, envelope) in (0_u64..).zip(&envelopes) {
            if !stored.blobs.contains_key(&envelope.digest) {
                return Err(no_blob(number));
            }
        }
        return Ok((envelopes, Blobs::of(stored)));
    }
    let whole = whole(bytes, sequence)?;
    let committed = whole.state == SegmentEndState::AtValidCommit;
    let blobs = whole
        .blobs
        .into_iter()
        .map(|(digest, bytes)| (digest, Blob::Decoded(bytes)))
        .collect();
    Ok((
        whole.envelopes,
        Blobs {
            blobs,
            capacity: ReadCapacity::default().payload,
            registry: std::num::NonZeroU64::MIN,
            committed,
        },
    ))
}

/// What [`check`] finds in a segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Checked {
    /// The length of the file.
    pub(super) file_bytes: u64,
    /// The pages of the file.
    pub(super) pages: usize,
    /// The records of those pages.
    pub(super) records: u64,
    /// The least receipt time of any record in Unix milliseconds, or `None` without a page.
    pub(super) least_received_ms: Option<u64>,
    /// The greatest receipt time of any record in Unix milliseconds, or `None` without a page.
    pub(super) greatest_received_ms: Option<u64>,
    /// The bytes after the last whole frame, zero bytes at the end of the file included.
    pub(super) trailing_bytes: usize,
    /// The blobs that no page names: units whose envelope was cut.
    pub(super) unnamed_blobs: u64,
}

/// Why [`check`] gives no answer for a file, or refuses it.
#[derive(Debug)]
pub(super) enum CheckError {
    /// The file could not be read.
    Read(io::Error),
    /// The file is not a segment that is at most cut at its end.
    Refused(SegmentError),
}

impl From<io::Error> for CheckError {
    fn from(error: io::Error) -> Self {
        Self::Read(error)
    }
}

impl From<SegmentError> for CheckError {
    fn from(error: SegmentError) -> Self {
        Self::Refused(error)
    }
}

/// [`check`] the segment file at `path`.
///
/// # Errors
/// As [`check`], and [`CheckError::Read`] when the file cannot be opened.
pub(super) fn check_file(path: &Path, sequence: SegmentSequence) -> Result<Checked, CheckError> {
    check(&mut File::open(path)?, sequence)
}

/// Check a segment file as [`read`] does, holding one frame of it at a time.
///
/// The memory this takes follows the largest frame and the rows of all pages, which PurRDF holds
/// until the segment ends, and not the bytes of the pages. Only a file that is sound up to its end or to one cut
/// item is checked that way. Any other is left to [`read`], which holds the file and its decoded
/// pages and names the damage.
///
/// Every link, commit and payload is verified, each copy of a page and a page without rows too. As with [`open`], the stream profile is not
/// checked, and the shards of a parity frame are not compared with the frames they cover.
///
/// # Errors
/// [`CheckError::Refused`] with what [`read`] returns, and [`CheckError::Read`] when `source`
/// fails.
pub(super) fn check(
    source: &mut (impl Read + Seek),
    sequence: SegmentSequence,
) -> Result<Checked, CheckError> {
    let file_bytes = source.seek(SeekFrom::End(0))?;
    if let Some(checked) = check_paged(source, file_bytes, sequence)? {
        return Ok(checked);
    }
    source.rewind()?;
    let mut bytes = Vec::new();
    source.read_to_end(&mut bytes)?;
    let segment = read(&bytes, sequence)?;
    Ok(Checked {
        file_bytes,
        pages: segment.pages.len(),
        records: segment.records(),
        least_received_ms: segment.least_received_ms,
        greatest_received_ms: segment.greatest_received_ms,
        trailing_bytes: segment.end.trailing_bytes,
        unnamed_blobs: segment.end.unnamed_blobs,
    })
}

/// Check a file of `file_bytes` bytes with one frame of it held at a time. `None` when that finds
/// anything but sound pages and at most one cut item behind them.
fn check_paged(
    source: &mut (impl Read + Seek),
    file_bytes: u64,
    sequence: SegmentSequence,
) -> io::Result<Option<Checked>> {
    let Some(paged) = paged(source, file_bytes)? else {
        return Ok(None);
    };
    let mut unnamed = paged.places.keys().copied().collect::<HashSet<_>>();
    let mut checked = Checked {
        file_bytes,
        pages: 0,
        records: 0,
        least_received_ms: None,
        greatest_received_ms: None,
        trailing_bytes: paged.trailing_bytes,
        unnamed_blobs: 0,
    };
    let mut stored = Vec::new();
    let pages = for_each_envelope(&paged.rdf, sequence, |number, envelope| {
        unnamed.remove(&envelope.digest);
        let (least, greatest) = envelope.received_ms;
        checked.pages += 1;
        checked.least_received_ms = Some(
            checked
                .least_received_ms
                .map_or(least, |held| held.min(least)),
        );
        checked.greatest_received_ms = checked.greatest_received_ms.max(Some(greatest));
        let records = paged.records(source, &mut stored, number, envelope)?;
        checked.records = checked.records.saturating_add(records);
        Ok(())
    });
    match pages {
        Ok(()) => {
            checked.unnamed_blobs = u64::try_from(unnamed.len()).unwrap_or(u64::MAX);
            Ok(Some(checked))
        }
        Err(CheckError::Refused(_)) => Ok(None),
        Err(CheckError::Read(error)) => Err(error),
    }
}

/// What the rows of a closed segment say about it as a whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Summary {
    /// The identifier of the last frame, to which every frame of the segment is linked.
    pub(super) head: Digest,
    /// The records of all pages.
    pub(super) records: u64,
    /// The least and greatest receipt time in Unix milliseconds.
    pub(super) received_ms: (u64, u64),
    /// The least and greatest source time in Unix milliseconds, when every record has one.
    pub(super) event_ms: Option<(u64, u64)>,
}

/// Summarize the closed segment in `bytes` from its rows, decoding no page. `None` when the file
/// is not one whole, committed segment of the writer with at least one record.
pub(super) fn summary(bytes: &[u8], sequence: SegmentSequence) -> Option<Summary> {
    let stored = stored(bytes).filter(|stored| stored.committed)?;
    let envelopes = envelopes_of(&stored.rdf, sequence).ok()?;
    let widen = |one: (u64, u64), other: (u64, u64)| (one.0.min(other.0), one.1.max(other.1));
    Some(Summary {
        head: stored.head,
        records: envelopes.iter().map(|page| page.records).sum(),
        received_ms: envelopes
            .iter()
            .map(|page| page.received_ms)
            .reduce(widen)?,
        event_ms: envelopes
            .iter()
            .map(Envelope::all_event_ms)
            .reduce(|one, other| Some(widen(one?, other?)))?,
    })
}

/// Whether [`check`] checks `bytes` page by page, without the whole read.
#[cfg(test)]
pub(super) fn is_paged(bytes: &[u8], sequence: SegmentSequence) -> bool {
    let length = u64::try_from(bytes.len()).expect("a length");
    check_paged(&mut io::Cursor::new(bytes), length, sequence)
        .expect("a slice reads")
        .is_some()
}

/// The rows of a segment file that is at most cut at its end, and where its pages are.
struct Paged {
    rdf: RdfFold,
    /// The first copy of each page.
    places: HashMap<Digest, Place>,
    registry: std::num::NonZeroU64,
    /// The bytes after the last whole frame.
    trailing_bytes: usize,
}

impl Paged {
    /// Read the page `number` that `envelope` describes into `stored`, verify it and count its
    /// records.
    fn records(
        &self,
        source: &mut (impl Read + Seek),
        stored: &mut Vec<u8>,
        number: u64,
        envelope: Envelope,
    ) -> Result<u64, CheckError> {
        // The walk verified every copy of the page, so the first one serves.
        let place = self
            .places
            .get(&envelope.digest)
            .ok_or_else(|| no_blob(number))?;
        let start = u64::try_from(place.range.start).map_err(io::Error::other)?;
        source.seek(SeekFrom::Start(start))?;
        stored.resize(place.range.len(), 0);
        source.read_exact(stored)?;
        let bytes = place
            .page_bytes(stored, self.registry, ReadCapacity::default().payload)?
            .ok_or(SegmentError::Damaged(SegmentDamage::FrameFailures {
                count: 1,
            }))?;
        Ok(envelope.page(number, bytes)?.record_count())
    }
}

/// Find the rows and the pages of a file of `file_bytes` bytes. `None` as [`walk_file`].
fn paged(source: &mut (impl Read + Seek), file_bytes: u64) -> io::Result<Option<Paged>> {
    let mut places = HashMap::new();
    let walked = walk_file(source, file_bytes, |range, folded| {
        if let Some((digest, frame)) = &folded.page {
            let place = Place::of(range, frame)?;
            places.entry(*digest).or_insert(place);
        }
        Some(())
    })?;
    let Some((walk, end)) = walked else {
        return Ok(None);
    };
    Ok(usize::try_from(file_bytes).ok().map(|length| Paged {
        rdf: walk.rdf,
        places,
        registry: walk.registry,
        trailing_bytes: length - end,
    }))
}

/// Give `on_frame` the type, the place and the number of rows of each frame of a file of
/// `file_bytes` bytes, in order, and return where the last whole frame ends. `None` as
/// [`walk_file`], and `on_frame` may have got some frames then.
pub(super) fn frames(
    source: &mut (impl Read + Seek),
    file_bytes: u64,
    mut on_frame: impl FnMut(FrameType, Range<usize>, usize),
) -> io::Result<Option<usize>> {
    let walked = walk_file(source, file_bytes, |range, folded| {
        on_frame(folded.kind, range, folded.rows);
        Some(())
    })?;
    Ok(walked.map(|(_, end)| end))
}

/// Walk the frames of a file of `file_bytes` bytes with one of them held at a time, and return the
/// walk and where the last whole frame ends. `None` when `on_frame` returns it, and unless the file
/// has the header of a segment writer and holds verified frames up to its end or to one cut item.
/// The payload of every frame is verified, whether or not a row names it.
fn walk_file(
    source: &mut (impl Read + Seek),
    file_bytes: u64,
    mut on_frame: impl FnMut(Range<usize>, &Folded<'_>) -> Option<()>,
) -> io::Result<Option<(Walk, usize)>> {
    let body = length_without_zero_tail(source, file_bytes)?;
    source.rewind()?;
    let mut window = Window::new(source, body);
    let Next::Item(length) = window.next()? else {
        return Ok(None);
    };
    let opener = window.take(length);
    if !HEADERS.iter().any(|header| opener == header) {
        return Ok(None);
    }
    let Some(mut walk) = Item::first(opener).ok().flatten().and_then(Walk::start) else {
        return Ok(None);
    };
    let mut at = length;
    loop {
        match window.next()? {
            Next::Item(length) => {
                let range = at..at + length;
                at = range.end;
                let folded = Item::first(window.take(length))
                    .ok()
                    .flatten()
                    .and_then(|item| walk.item(item))
                    .filter(|folded| folded.is_verified(walk.registry));
                if folded.and_then(|folded| on_frame(range, &folded)).is_none() {
                    return Ok(None);
                }
            }
            // A damaged length makes a frame claim the frames after it, which reads as a cut. The
            // whole read finds that by the next parity frame, so a file with a frame in the cut
            // part is its.
            Next::Cut(rest) if holds_frame(rest) => return Ok(None),
            Next::Malformed => return Ok(None),
            Next::End | Next::Cut(_) => return Ok(Some((walk, at))),
        }
    }
}

/// The bytes read from a file at a time.
const WINDOW_BYTES: usize = 64 * 1024;

/// The length of the file without the zero bytes at its end, as [`without_zero_tail`].
fn length_without_zero_tail(source: &mut (impl Read + Seek), file_bytes: u64) -> io::Result<u64> {
    let mut chunk = vec![0; WINDOW_BYTES];
    let mut end = file_bytes;
    while end > 0 {
        let length = chunk.len().min(usize::try_from(end).unwrap_or(usize::MAX));
        let start = end - u64::try_from(length).map_err(io::Error::other)?;
        let part = &mut chunk[..length];
        source.seek(SeekFrom::Start(start))?;
        source.read_exact(part)?;
        let kept = without_zero_tail(part).len();
        if kept > 0 {
            return Ok(start + u64::try_from(kept).map_err(io::Error::other)?);
        }
        end = start;
    }
    Ok(0)
}

/// What follows the items taken from a [`Window`].
enum Next<'w> {
    /// A whole item of this many bytes.
    Item(usize),
    /// Nothing.
    End,
    /// The start of one item, and the input ends inside it.
    Cut(&'w [u8]),
    /// Bytes that start no item.
    Malformed,
}

/// The items of a source, in order, read with one item held at a time.
struct Window<'s, S> {
    source: &'s mut S,
    /// The bytes of the source that are not read yet.
    unread: u64,
    bytes: Vec<u8>,
    /// The bytes at the front of `bytes` that were taken.
    taken: usize,
}

impl<'s, S: Read> Window<'s, S> {
    /// The items in the next `length` bytes of `source`.
    const fn new(source: &'s mut S, length: u64) -> Self {
        Self {
            source,
            unread: length,
            bytes: Vec::new(),
            taken: 0,
        }
    }

    /// Find the next item, reading on until it is whole.
    fn next(&mut self) -> io::Result<Next<'_>> {
        loop {
            let rest = &self.bytes[self.taken..];
            if rest.is_empty() && self.unread == 0 {
                return Ok(Next::End);
            }
            if !rest.is_empty() {
                if let Ok(Some(item)) = Item::first(rest) {
                    return Ok(Next::Item(item.bytes().len()));
                }
                if !is_cut_item(rest) {
                    return Ok(Next::Malformed);
                }
                if self.unread == 0 {
                    return Ok(Next::Cut(&self.bytes[self.taken..]));
                }
            }
            self.read_on()?;
        }
    }

    /// Drop the bytes that were taken, and read as many as are left, but at least
    /// [`WINDOW_BYTES`], so an item of any length is found in few reads.
    fn read_on(&mut self) -> io::Result<()> {
        self.bytes.drain(..self.taken);
        self.taken = 0;
        let held = self.bytes.len();
        let more = held
            .max(WINDOW_BYTES)
            .min(usize::try_from(self.unread).unwrap_or(usize::MAX));
        self.bytes.resize(held + more, 0);
        self.source.read_exact(&mut self.bytes[held..])?;
        self.unread -= u64::try_from(more).map_err(io::Error::other)?;
        Ok(())
    }

    /// Take the `length` bytes of the item that [`Self::next`] found.
    fn take(&mut self, length: usize) -> &[u8] {
        let start = self.taken;
        self.taken += length;
        &self.bytes[start..self.taken]
    }
}

/// Whether `bytes`, which hold no whole item at their start, are the start of one.
fn is_cut_item(bytes: &[u8]) -> bool {
    u64::try_from(bytes.len()).is_ok_and(|length| {
        matches!(
            walk_structure(
                &mut io::Cursor::new(bytes),
                length,
                ReadCapacity::default(),
                |_, _| {},
            ),
            Ok(WalkEnd::InsideItem { offset: 0, .. })
        )
    })
}

/// The first bytes of a frame and of an item that reopens a damaged file: the head of an array of
/// 11 fields and the kind of the item.
const FRAME_HEADS: [&[u8]; 2] = [FRAME_HEAD, &[0x8b, 0x05]];
const FRAME_HEAD: &[u8] = &[0x8b, 0x02];

/// Whether a complete frame, or an item that reopens a file, starts at any byte of `bytes`.
fn holds_frame(bytes: &[u8]) -> bool {
    (0..bytes.len())
        .filter_map(|at| bytes.get(at..))
        .filter(|rest| FRAME_HEADS.iter().any(|head| rest.starts_with(head)))
        .any(|rest| matches!(Item::first(rest), Ok(Some(_))))
}

/// Whether a complete frame starts in `body` behind the byte `from`, where a frame that is cut or
/// damaged starts, and links to the frame directly before it or to the last frame before `from`.
///
/// Bytes of a record or of compressed data can look like a frame. The link is a digest over the
/// identifier of the frame before, so they do not pass for one, unless a record holds linked
/// frames. A body without a header holds no such frame.
pub(super) fn holds_linked_frame(body: &[u8], from: usize) -> bool {
    let Some(header) = header_of(body) else {
        return false;
    };
    let registry = header.registry_version();
    let last = identifier_before(body, from);
    (from.saturating_add(1)..body.len())
        .filter_map(|at| Some((at, body.get(at..)?)))
        .filter(|(_, rest)| rest.starts_with(FRAME_HEAD))
        .filter_map(|(at, rest)| Some((at, Item::first(rest).ok()??.frame().ok()??)))
        .any(|(at, frame)| {
            [identifier_before(body, at), last]
                .into_iter()
                .flatten()
                .any(|identifier| {
                    frame.check_link(identifier, None, registry).state == LinkState::Linked
                })
        })
}

/// The header of the segment that starts at the first byte of `body`.
fn header_of(body: &[u8]) -> Option<Header<'_>> {
    Header::decode(Item::first(body).ok()??).ok()
}

/// The identifier of a frame of the writer that ends at the byte `end`: its last 32 bytes but one.
/// The last byte states that the frame has no signature.
fn identifier_before(body: &[u8], end: usize) -> Option<&Digest> {
    let last = end.checked_sub(1)?;
    body.get(last.checked_sub(size_of::<Digest>())?..last)?
        .first_chunk()
}

/// The rows of a segment and the frames of its pages.
struct Stored<'a> {
    rdf: RdfFold,
    blobs: HashMap<Digest, Vec<(Range<usize>, FrameEnvelope<'a>)>>,
    registry: std::num::NonZeroU64,
    /// The identifier of the last frame.
    head: Digest,
    /// Whether a commit covers every row and page.
    committed: bool,
}

/// Walk the frames of `body`, or return `None` at the first thing that is not a verified frame
/// of a kind the writer emits.
fn stored(body: &[u8]) -> Option<Stored<'_>> {
    let opener = Item::first(body).ok()??;
    let mut walk = Walk::start(opener)?;
    let mut blobs = HashMap::<Digest, Vec<(Range<usize>, FrameEnvelope<'_>)>>::new();
    let mut at = opener.bytes().len();
    while let Some(rest) = body.get(at..).filter(|rest| !rest.is_empty()) {
        let item = Item::first(rest).ok()??;
        let range = at..at + item.bytes().len();
        at = range.end;
        if let Some((digest, frame)) = walk.item(item)?.page {
            blobs.entry(digest).or_default().push((range, frame));
        }
    }
    Some(Stored {
        head: *walk.verifier.head(),
        rdf: walk.rdf,
        blobs,
        registry: walk.registry,
        committed: walk.committed,
    })
}

/// The state of a walk over the items of one segment, which holds its rows and none of its pages.
struct Walk {
    verifier: SegmentVerifier,
    registry: std::num::NonZeroU64,
    decoding: PayloadBudget,
    /// A frame checked under this budget has its link verified and its payload left alone.
    linking: PayloadBudget,
    formed: FormedBudget,
    dictionary: SegmentDictionary,
    values: ValueStore,
    rdf: RdfFold,
    /// Whether a commit covers every item so far.
    committed: bool,
}

/// One verified frame, its rows folded.
struct Folded<'a> {
    kind: FrameType,
    /// The rows of a `Quads` frame.
    rows: usize,
    /// The digest and the frame of a page, whose payload is not verified.
    page: Option<(Digest, FrameEnvelope<'a>)>,
}

impl Folded<'_> {
    /// Whether the payload of a page has the digest that its frame declares for it, and the digest
    /// that rows name it by. The walk verified the payload of any other frame.
    fn is_verified(&self, registry: std::num::NonZeroU64) -> bool {
        self.page.as_ref().is_none_or(|(digest, frame)| {
            payload(frame, registry, ReadCapacity::default().payload)
                .ok()
                .flatten()
                .is_some_and(|bytes| ValueName::of(&bytes).digest == *digest)
        })
    }
}

impl Walk {
    /// Start at the header `opener`.
    fn start(opener: Item<'_>) -> Option<Self> {
        let limits = ReadCapacity::default();
        let header = Header::decode(opener).ok()?;
        let registry = header.registry_version();
        Some(Self {
            verifier: SegmentVerifier::new(header.identifier()?, registry),
            registry,
            decoding: PayloadBudget::new(limits.payload),
            linking: PayloadBudget::new(PayloadCapacity {
                decoded_bytes_per_frame: 0,
                ..limits.payload
            }),
            formed: FormedBudget::new(limits.formed_bytes),
            dictionary: SegmentDictionary::new(0),
            values: ValueStore::default(),
            rdf: RdfFold::default(),
            committed: false,
        })
    }

    /// Verify the next item and fold its rows. `None` when the item is not a verified frame of a
    /// kind the writer emits; the walk ends there.
    fn item<'a>(&mut self, item: Item<'a>) -> Option<Folded<'a>> {
        if item.classify(self.registry).ok()? != ItemKind::Frame {
            return None;
        }
        let frame = item.frame().ok()??;
        let [code] = frame.field(FrameField::FrameType) else {
            return None;
        };
        let kind = FrameType::from_code(u64::from(*code))?;
        let budget = match kind {
            FrameType::Terms | FrameType::Quads | FrameType::Commit | FrameType::Parity => {
                &mut self.decoding
            }
            FrameType::Blob => &mut self.linking,
            _ => return None,
        };
        let checked = self.verifier.check(&frame, None, budget).ok()?;
        if checked.frame.link.state != LinkState::Linked
            || checked.frame.malformed.is_some()
            || (kind != FrameType::Blob
                && !matches!(checked.frame.payload.state, PayloadState::Verified(_)))
            || (kind == FrameType::Commit && !checked.commit.is_some_and(|commit| commit.valid))
        {
            return None;
        }
        self.committed = kind == FrameType::Commit || (self.committed && kind == FrameType::Parity);
        let mut folded = Folded {
            kind,
            rows: 0,
            page: None,
        };
        match kind {
            FrameType::Terms => {
                let decoded = self
                    .verifier
                    .decode_terms(&checked, &mut self.formed)?
                    .ok()?;
                let findings = self
                    .dictionary
                    .observe_terms(
                        &mut self.rdf,
                        checked.terms.as_ref()?,
                        Some(decoded),
                        &self.values,
                    )
                    .ok()?;
                if !admitted(&findings) {
                    return None;
                }
            }
            FrameType::Quads => {
                let decoded = self.verifier.decode_rows(&checked)?.ok()?;
                if decoded.declared_order_violated
                    || self.dictionary.fold_rows(&mut self.rdf, &decoded).ok()?
                        != RowFindings::default()
                {
                    return None;
                }
                folded.rows = decoded.rows.len();
            }
            FrameType::Blob => folded.page = Some((blob_digest(&frame)?, frame)),
            _ => {}
        }
        Some(folded)
    }
}

/// Whether every definition of a terms frame was admitted.
fn admitted(findings: &DefinitionFindings) -> bool {
    !findings.ill_formed_term
        && !findings.forward_reference
        && !findings.position_constraint
        && !findings.declared_order_violated
        && findings.missing_values.is_empty()
}

/// The digest a frame declares for its decoded payload, a CBOR byte string of 32 bytes.
fn payload_digest(frame: &FrameEnvelope<'_>) -> Option<Digest> {
    let digest = frame
        .field(FrameField::PayloadDigest)
        .strip_prefix(&[0x58, 0x20])?;
    digest.first_chunk().copied()
}

/// The digest a blob frame declares for its bytes: the first element of its content, the CBOR
/// array `[digest, media type]`.
fn blob_digest(frame: &FrameEnvelope<'_>) -> Option<Digest> {
    let digest = frame
        .field(FrameField::Content)
        .strip_prefix(&[0x82, 0x58, 0x20])?;
    digest.first_chunk().copied()
}
