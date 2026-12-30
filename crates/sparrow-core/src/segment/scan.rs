// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The reader of one segment file that decodes only the pages its caller asks for.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    ops::Range,
};

use purrdf::gts::v2::{
    DefinitionFindings, FileEnd, FormedBudget, FrameEnvelope, FrameField, FrameType, Header, Item,
    ItemKind, LinkState, PayloadBudget, PayloadCapacity, PayloadState, RdfFold, ReadCapacity,
    RowFindings, SegmentDictionary, SegmentVerifier, ValueStore,
    forward::{
        Event, FrameFindings, FrameFold, FrameFoldChange, FrameFoldResult, PointChange,
        ResultCursor, Stream, Tail,
    },
};

use super::{
    error::{PageFault, SegmentDamage, SegmentError},
    reader::{
        Digest, Envelope, Opening, SegmentEndState, SegmentPage, envelopes_of, opening, read,
        whole, without_zero_tail,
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
                .map(|(range, frame)| {
                    Some(Place {
                        range: range.clone(),
                        payload: payload_digest(frame)?,
                    })
                })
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
            let Some(frame) = Item::first(&stored)
                .ok()
                .flatten()
                .and_then(|item| item.frame().ok().flatten())
            else {
                continue;
            };
            if payload_digest(&frame) != Some(place.payload) {
                continue;
            }
            if let Some(bytes) = payload(&frame, self.registry, self.capacity)? {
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

/// Check a segment file as [`read`] does and hold no page after it is checked.
///
/// The memory this takes follows the length of the file and the number of its records, not the
/// decoded size of its pages. Only a file that [`paged`] finds sound is checked that way. Any
/// other is left to [`read`], which holds the decoded pages and names the damage.
///
/// # Errors
/// As [`read`].
pub(super) fn check(bytes: &[u8], sequence: SegmentSequence) -> Result<Checked, SegmentError> {
    let Some((body, stored)) = paged(bytes) else {
        let segment = read(bytes, sequence)?;
        return Ok(Checked {
            pages: segment.pages.len(),
            records: segment.records(),
            least_received_ms: segment.least_received_ms,
            greatest_received_ms: segment.greatest_received_ms,
            trailing_bytes: segment.end.trailing_bytes,
            unnamed_blobs: segment.end.unnamed_blobs,
        });
    };
    let envelopes = envelopes_of(&stored.rdf, sequence)?;
    let mut unnamed = stored.blobs.keys().copied().collect::<HashSet<_>>();
    let blobs = Blobs::of(stored);
    let pages = envelopes.len();
    let least_received_ms = envelopes.iter().map(|page| page.received_ms.0).min();
    let greatest_received_ms = envelopes.iter().map(|page| page.received_ms.1).max();
    let mut records = 0_u64;
    for (number, envelope) in (0_u64..).zip(envelopes) {
        unnamed.remove(&envelope.digest);
        records = records.saturating_add(blobs.page(number, envelope)?.record_count());
    }
    Ok(Checked {
        pages,
        records,
        least_received_ms,
        greatest_received_ms,
        trailing_bytes: bytes.len() - body.len(),
        unnamed_blobs: u64::try_from(unnamed.len()).unwrap_or(u64::MAX),
    })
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
pub(super) fn is_paged(bytes: &[u8]) -> bool {
    paged(bytes).is_some()
}

/// The whole frames of a file with the header of a segment writer, in which PurRDF's forward reader
/// finds one segment of verified frames that is at most cut at its end.
fn paged(bytes: &[u8]) -> Option<(&[u8], Stored<'_>)> {
    let Opening::Header(_) = opening(bytes) else {
        return None;
    };
    let body = without_zero_tail(bytes);
    let end = frames_end(body)?;
    let (frames, cut) = body.split_at_checked(end)?;
    // A damaged length makes a frame claim the frames after it, which reads as a cut. The whole
    // read finds that by the next parity frame, so a file with a frame in the cut part is its.
    if holds_frame(cut) {
        return None;
    }
    Some((frames, stored(frames)?))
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

/// The bytes given to the forward reader at a time.
const FORWARD_CHUNK_BYTES: usize = 64 * 1024;

/// Where the last whole frame of `body` ends, when the forward reader finds one segment of
/// whole, verified frames that is at most cut at its end, and nothing else to report.
fn frames_end(body: &[u8]) -> Option<usize> {
    let mut stream = Stream::new(ReadCapacity::default());
    let mut sound = true;
    for chunk in body.chunks(FORWARD_CHUNK_BYTES) {
        stream
            .feed(chunk, |event| sound = sound && is_sound(&event))
            .ok()?;
        if !sound {
            return None;
        }
    }
    let end = stream
        .result_delta(true, &mut ResultCursor::default(), |change| {
            sound = sound
                && match change {
                    FrameFoldChange::Set(frame) => folds(frame),
                    _ => false,
                };
        })
        .ok()?;
    if end.items().next().is_some() {
        return None;
    }
    let mut torn = 0;
    let mut left_out = 0;
    for change in end.iter() {
        match change {
            PointChange::Tail(Some(Tail::Torn { length, .. })) => torn = length,
            PointChange::LeftOut(count) => left_out = count,
            PointChange::FileEnd(
                FileEnd::Torn | FileEnd::NoCommit | FileEnd::AfterCommit | FileEnd::AtValidCommit,
            )
            | PointChange::SegmentCount(1)
            | PointChange::Tail(None)
            | PointChange::DamageBeforeFailure(None)
            | PointChange::EndRecovery(None)
            | PointChange::SegmentRecoveryRefusal(None)
            | PointChange::End(_)
            | PointChange::Visibility(_)
            | PointChange::Position(_)
            | PointChange::SegmentEnd(_)
            | PointChange::CommittedFrames(_)
            | PointChange::UnprotectedTail(_)
            | PointChange::UncommittedTail { .. }
            | PointChange::Authentication(_)
            | PointChange::Storage(_)
            | PointChange::ProjectedStorage { .. } => {}
            _ => return None,
        }
    }
    if !sound || left_out != u64::from(torn != 0) {
        return None;
    }
    body.len().checked_sub(usize::try_from(torn).ok()?)
}

/// Whether `event` belongs to a whole segment of the writer.
fn is_sound(event: &Event<'_>) -> bool {
    match event {
        Event::Frame { link, commit, .. } => {
            link.state != LinkState::Broken && commit.is_none_or(|commit| commit.valid)
        }
        Event::Fold(frame) => folds(frame),
        Event::Opener(_)
        | Event::Provisional { .. }
        | Event::Content { .. }
        | Event::Arrival(..)
        | Event::Identifier(..) => true,
        _ => false,
    }
}

/// Whether the frame passed every check and nothing was found in it.
fn folds(frame: &FrameFoldResult) -> bool {
    matches!(frame.state, FrameFold::Folded | FrameFold::NotContent)
        && frame.checks.link != LinkState::Broken
        && frame.checks.commit.is_none_or(|commit| commit.valid)
        && frame.findings == FrameFindings::default()
        && frame.skipped_rebuilds().is_empty()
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
    let limits = ReadCapacity::default();
    let opener = Item::first(body).ok()??;
    let header = Header::decode(opener).ok()?;
    let registry = header.registry_version();
    let mut verifier = SegmentVerifier::new(header.identifier()?, registry);
    let mut decoding = PayloadBudget::new(limits.payload);
    // A frame checked under this budget has its link verified and its payload left alone.
    let mut linking = PayloadBudget::new(PayloadCapacity {
        decoded_bytes_per_frame: 0,
        ..limits.payload
    });
    let mut formed = FormedBudget::new(limits.formed_bytes);
    let mut dictionary = SegmentDictionary::new(0);
    let values = ValueStore::default();
    let mut rdf = RdfFold::default();
    let mut blobs = HashMap::<Digest, Vec<(Range<usize>, FrameEnvelope<'_>)>>::new();
    let mut committed = false;
    let mut rest = body.get(opener.bytes().len()..)?;
    while !rest.is_empty() {
        let at = body.len() - rest.len();
        let item = Item::first(rest).ok()??;
        rest = rest.get(item.bytes().len()..)?;
        if item.classify(registry).ok()? != ItemKind::Frame {
            return None;
        }
        let frame = item.frame().ok()??;
        let [code] = frame.field(FrameField::FrameType) else {
            return None;
        };
        let kind = FrameType::from_code(u64::from(*code))?;
        let budget = match kind {
            FrameType::Terms | FrameType::Quads | FrameType::Commit | FrameType::Parity => {
                &mut decoding
            }
            FrameType::Blob => &mut linking,
            _ => return None,
        };
        let checked = verifier.check(&frame, None, budget).ok()?;
        if checked.frame.link.state != LinkState::Linked
            || checked.frame.malformed.is_some()
            || (kind != FrameType::Blob
                && !matches!(checked.frame.payload.state, PayloadState::Verified(_)))
            || (kind == FrameType::Commit && !checked.commit.is_some_and(|commit| commit.valid))
        {
            return None;
        }
        committed = kind == FrameType::Commit || (committed && kind == FrameType::Parity);
        match kind {
            FrameType::Terms => {
                let decoded = verifier.decode_terms(&checked, &mut formed)?.ok()?;
                let findings = dictionary
                    .observe_terms(&mut rdf, checked.terms.as_ref()?, Some(decoded), &values)
                    .ok()?;
                if !admitted(&findings) {
                    return None;
                }
            }
            FrameType::Quads => {
                let decoded = verifier.decode_rows(&checked)?.ok()?;
                if decoded.declared_order_violated
                    || dictionary.fold_rows(&mut rdf, &decoded).ok()? != RowFindings::default()
                {
                    return None;
                }
            }
            FrameType::Blob => {
                blobs
                    .entry(blob_digest(&frame)?)
                    .or_default()
                    .push((at..at + item.bytes().len(), frame));
            }
            _ => {}
        }
    }
    Some(Stored {
        rdf,
        blobs,
        registry,
        head: *verifier.head(),
        committed,
    })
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
