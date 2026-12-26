// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The reader of one segment file that decodes only the pages its caller asks for.

use std::{borrow::Cow, collections::HashMap};

use purrdf::gts::v2::{
    DefinitionFindings, FormedBudget, FrameEnvelope, FrameField, FrameType, Header, Item, ItemKind,
    LinkState, PayloadBudget, PayloadCapacity, PayloadState, RdfFold, ReadCapacity, RowFindings,
    SegmentDictionary, SegmentVerifier, ValueStore,
};

use super::{
    error::{PageFault, SegmentDamage, SegmentError},
    reader::{Digest, Envelope, SegmentPage, envelopes_of, whole, without_zero_tail},
    types::SegmentSequence,
};

/// Where the bytes of a page are.
enum Blob<'a> {
    /// The frames that store them, with the stored bytes still encoded. The writer stores one
    /// copy for each page, so pages with the same bytes have several.
    Stored(Vec<FrameEnvelope<'a>>),
    /// The decoded bytes, from a whole read.
    Decoded(Cow<'a, [u8]>),
}

/// The blobs of one segment, by digest.
pub(super) struct Blobs<'a> {
    blobs: HashMap<Digest, Blob<'a>>,
    capacity: PayloadCapacity,
    registry: std::num::NonZeroU64,
}

impl Blobs<'_> {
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
                for frame in frames {
                    // The walk that found the frame verified its link, so the predecessor given
                    // here and the link this check reports have no meaning.
                    let checked = frame
                        .check(
                            &Digest::default(),
                            None,
                            self.registry,
                            &mut PayloadBudget::new(self.capacity),
                        )
                        .map_err(|error| SegmentError::Unreadable {
                            source: std::sync::Arc::new(error),
                        })?;
                    if let PayloadState::Verified(bytes) = checked.payload.state {
                        found = Some(bytes);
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
    let capacity = ReadCapacity::default().payload;
    if let Some(stored) = stored(without_zero_tail(bytes)) {
        let envelopes = envelopes_of(&stored.rdf, sequence)?;
        for (number, envelope) in (0_u64..).zip(&envelopes) {
            if !stored.blobs.contains_key(&envelope.digest) {
                return Err(no_blob(number));
            }
        }
        let blobs = stored
            .blobs
            .into_iter()
            .map(|(digest, frames)| (digest, Blob::Stored(frames)))
            .collect();
        return Ok((
            envelopes,
            Blobs {
                blobs,
                capacity,
                registry: stored.registry,
            },
        ));
    }
    let whole = whole(bytes, sequence)?;
    let blobs = whole
        .blobs
        .into_iter()
        .map(|(digest, bytes)| (digest, Blob::Decoded(bytes)))
        .collect();
    Ok((
        whole.envelopes,
        Blobs {
            blobs,
            capacity,
            registry: std::num::NonZeroU64::MIN,
        },
    ))
}

/// The rows of a segment and the frames of its pages.
struct Stored<'a> {
    rdf: RdfFold,
    blobs: HashMap<Digest, Vec<FrameEnvelope<'a>>>,
    registry: std::num::NonZeroU64,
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
    let mut blobs = HashMap::<Digest, Vec<FrameEnvelope<'_>>>::new();
    let mut rest = body.get(opener.bytes().len()..)?;
    while !rest.is_empty() {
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
                blobs.entry(blob_digest(&frame)?).or_default().push(frame);
            }
            _ => {}
        }
    }
    Some(Stored {
        rdf,
        blobs,
        registry,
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

/// The digest a blob frame declares for its bytes: the first element of its content, the CBOR
/// array `[digest, media type]`.
fn blob_digest(frame: &FrameEnvelope<'_>) -> Option<Digest> {
    let digest = frame
        .field(FrameField::Content)
        .strip_prefix(&[0x82, 0x58, 0x20])?;
    digest.first_chunk().copied()
}
