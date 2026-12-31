// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The last accepted batch of each producer instance, by which the writer thread knows a
//! batch that a producer sends again.
//!
//! A producer that lost the answer to a batch sends the same batch again, with the same
//! instance, sequence range and bytes, before it sends the next one. The writer thread then
//! answers with the receipt of the first attempt and appends nothing.

use std::{collections::HashMap, fs, io, path::Path};

use super::{AppendReceipt, queue::Request};
use crate::{
    Error,
    segment::{Ordinal, SegmentSequence, SegmentSource, receipts},
};

/// The most producer instances whose last batch is kept. The instance whose batch was
/// accepted first gives way to a new one.
const INSTANCES_MAX: usize = 4096;

/// A producer instance, as its batches name it.
pub(super) type Instance = [u8; 16];

/// What names one producer batch.
#[derive(Clone, Debug)]
pub(super) struct BatchKey {
    /// The source, or `None` for a batch read back from a sidecar, which does not record it.
    source: Option<SegmentSource>,
    attempt: receipts::Attempt,
    digest: [u8; 32],
}

/// What an arriving batch is to an earlier batch of its producer instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Relation {
    /// Another batch.
    Other,
    /// The same batch again.
    Repeat,
    /// The same source and sequence range with other bytes.
    Conflict,
}

impl BatchKey {
    /// The key of a request that is one producer batch with a record. Any other request has
    /// none and is always appended.
    pub(super) fn of(request: &Request) -> Option<Self> {
        let [batch] = request.batches.as_slice() else {
            return None;
        };
        let identity = batch.identity().filter(|_| request.records > 0)?;
        Some(Self {
            source: Some(batch.source.clone()),
            attempt: identity.attempt.clone()?,
            digest: identity.digest,
        })
    }

    pub(super) const fn instance(&self) -> Instance {
        self.attempt.instance
    }

    /// What `self`, arriving now, is to `earlier`. A range whose earlier source is unknown is a
    /// repeat with equal bytes and another batch otherwise, because the instance can have used
    /// the range under another source.
    pub(super) fn relation_to(&self, earlier: &Self) -> Relation {
        let same_source = earlier.source.is_none() || earlier.source == self.source;
        if !same_source || earlier.attempt != self.attempt {
            Relation::Other
        } else if earlier.digest == self.digest {
            Relation::Repeat
        } else if earlier.source.is_some() {
            Relation::Conflict
        } else {
            Relation::Other
        }
    }

    /// The refusal of a batch that is a [`Relation::Conflict`] with an accepted one.
    pub(super) fn conflict(&self) -> Error {
        Error::new(
            "CONFLICT",
            format!(
                "the producer sequences {} to {} are already accepted with other bytes; nothing \
                 of this batch is stored",
                self.attempt.first, self.attempt.last
            ),
        )
    }
}

/// An accepted batch and its receipt.
#[derive(Debug)]
struct Kept {
    key: BatchKey,
    receipt: AppendReceipt,
    /// Its place in the order of acceptance.
    order: u64,
}

/// The last accepted batch of each producer instance.
#[derive(Debug, Default)]
pub(super) struct LastBatches {
    kept: HashMap<Instance, Kept>,
    accepted: u64,
}

impl LastBatches {
    /// The last batches that the sidecar of `sequence` in `dir` names, of a segment that holds
    /// `records` records. An entry past them names records that a crash cut off, so it is left
    /// out. The sidecar is advisory: without a readable one, nothing is kept.
    pub(super) fn read_back(dir: &Path, sequence: SegmentSequence, records: u64) -> Self {
        let mut batches = Self::default();
        let bytes = match fs::read(dir.join(sequence.receipts_name())) {
            Ok(bytes) => bytes,
            Err(error) => {
                if error.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(%sequence, %error, "a segment's receipt sidecar could not be read; a producer batch it names is stored again if it is repeated");
                }
                return batches;
            }
        };
        let entries = receipts::decode(&bytes).map_or_else(Vec::new, |read| read.entries);
        for entry in entries {
            let Some(attempt) = entry.attempt else {
                continue;
            };
            if entry.sequence != sequence || entry.ordinals.end > Ordinal::new(records) {
                continue;
            }
            batches.keep(
                BatchKey {
                    source: None,
                    attempt,
                    digest: entry.digest,
                },
                AppendReceipt {
                    sequence: Some(sequence),
                    received_at_ms: entry.received_at_ms,
                    ranges: vec![entry.ordinals],
                },
            );
        }
        batches
    }

    /// What `key` is to the last accepted batch of its instance, with that batch's receipt.
    pub(super) fn find(&self, key: &BatchKey) -> Option<(Relation, &AppendReceipt)> {
        self.kept
            .get(&key.instance())
            .map(|kept| (key.relation_to(&kept.key), &kept.receipt))
    }

    /// Keep `key` as the last accepted batch of its instance.
    pub(super) fn keep(&mut self, key: BatchKey, receipt: AppendReceipt) {
        let instance = key.instance();
        if self.kept.len() >= INSTANCES_MAX && !self.kept.contains_key(&instance) {
            let oldest = self
                .kept
                .iter()
                .min_by_key(|(_, kept)| kept.order)
                .map(|(instance, _)| *instance);
            if let Some(oldest) = oldest {
                self.kept.remove(&oldest);
            }
        }
        let order = self.accepted;
        self.accepted += 1;
        self.kept.insert(
            instance,
            Kept {
                key,
                receipt,
                order,
            },
        );
    }

    /// Forget the batches of segment `sequence`, whose records may be lost: a repeat of one is
    /// then stored again.
    pub(super) fn forget(&mut self, sequence: SegmentSequence) {
        self.kept
            .retain(|_, kept| kept.receipt.sequence != Some(sequence));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INVARIANT: the kept batches are bounded, and the instance that was accepted first gives
    /// way, so a store that meets producer instances without end holds a fixed number of them.
    #[test]
    fn the_instance_accepted_first_gives_way_at_the_bound() {
        let key = |number: usize| {
            let mut instance = [0; 16];
            instance[..8].copy_from_slice(&(number as u64).to_le_bytes());
            BatchKey {
                source: None,
                attempt: receipts::Attempt {
                    instance,
                    first: 1,
                    last: 1,
                },
                digest: [0; 32],
            }
        };
        let receipt = AppendReceipt {
            sequence: Some(SegmentSequence::new(1)),
            received_at_ms: 1,
            ranges: Vec::new(),
        };
        let mut batches = LastBatches::default();
        for number in 0..INSTANCES_MAX {
            batches.keep(key(number), receipt.clone());
        }
        batches.keep(key(0), receipt.clone());
        batches.keep(key(INSTANCES_MAX), receipt);
        assert_eq!(batches.kept.len(), INSTANCES_MAX);
        assert!(batches.find(&key(0)).is_some(), "accepted again since");
        assert!(batches.find(&key(1)).is_none(), "accepted first");
        assert!(batches.find(&key(INSTANCES_MAX)).is_some());
    }
}
