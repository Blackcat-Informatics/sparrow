// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Producer batch validation and the opaque stream identifier carried by record positions.

use super::{Catalog, Error, blake3, hex, integer, read_field};
use purrdf_lex::json::{Object, Value};

/// Validated producer envelope accompanying already-normalized event bytes.
#[derive(Clone, Debug)]
pub struct ProducerBatch {
    /// Producer process identity, preserved across reconnects.
    pub instance: [u8; 16],
    /// One nonzero increasing sequence per normalized record.
    pub sequences: Vec<u64>,
}

impl ProducerBatch {
    pub(super) fn validate(&self) -> Result<(), Error> {
        if self.sequences.is_empty()
            || self.sequences.len() > 256
            || self.sequences[0] == 0
            || self.sequences.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "producer batch requires 1..256 nonzero increasing sequences",
            ));
        }
        Ok(())
    }

    /// Opaque stream identifier of this producer instance under `source`.
    ///
    /// The identifier is a deterministic digest of the source and the producer instance, so
    /// every batch of one instance under one source carries the same value across restarts.
    /// It names a producer instance per source. It is not a continuity window: no registry
    /// records which sequences were observed, and no gap evidence is kept.
    pub(super) fn stream_id(&self, source: &str) -> String {
        let mut input = Vec::with_capacity(8 + source.len() + self.instance.len());
        input.extend_from_slice(&(source.len() as u64).to_le_bytes());
        input.extend_from_slice(source.as_bytes());
        input.extend_from_slice(&self.instance);
        let digest = blake3::hash(&input);
        format!("producer-stream:{}", hex::encode(&digest.as_bytes()[..16]))
    }

    pub(super) fn encode(&self) -> Value {
        Object::new()
            .with("instance", super::hex::encode(&self.instance))
            .with(
                "sequences",
                self.sequences
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>(),
            )
            .into()
    }
}

/// Immutable record position: the producer sequence under an opaque stream identifier.
/// The pair carries no continuity guarantee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerPosition {
    /// Opaque identity of the producer instance per source, from [`ProducerBatch::stream_id`].
    pub stream_id: String,
    /// Producer sequence, distinct from the daemon WAL fence.
    pub sequence: u64,
}

impl Catalog for ProducerPosition {
    fn encode(&self) -> Value {
        Object::new()
            .with("stream_id", self.stream_id.clone())
            .with("sequence", self.sequence.to_string())
            .into()
    }

    fn decode(value: &Value) -> Result<Self, Error> {
        let position = Self {
            stream_id: read_field(value, "stream_id")?,
            sequence: integer(value, "sequence")?,
        };
        if !position.stream_id.starts_with("producer-stream:")
            || position.stream_id.len() > 128
            || position.sequence == 0
        {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "invalid producer record position",
            ));
        }
        Ok(position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use crate::storage::Store;

    /// A sealed producer can submit the missing prefix after reopening the store. Once
    /// GC retires its exact receipt, a backward clock can never admit it as new again.
    #[test]
    fn sealed_event_watermark_survives_restart_gc_and_clock_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let config = sparrow_test_support::storage_config!(Config);
        let now = 10_000;
        let deadline = Store::sealed_event_deadline(now);
        let producer = ProducerBatch {
            instance: [42; 16],
            sequences: vec![1],
        };
        let submit = |store: &Store, id, t, deadline, batch: &ProducerBatch| {
            store.ingest_events_before(
                id,
                "source",
                b"{}\n",
                batch,
                None,
                t,
                crate::Durability::Durable,
                Some(deadline),
            )
        };
        let store = Store::open(dir.path(), config.clone()).unwrap();
        drop(store);
        let store = Store::open(dir.path(), config.clone()).unwrap();
        let original =
            |store: &Store, t| submit(store, "events:sealed:test", t, deadline, &producer);
        let first = original(&store, now).unwrap();
        drop(store);
        let store = Store::open(dir.path(), config.clone()).unwrap();
        assert_eq!(original(&store, now + 1).unwrap().id, first.id);
        let later = now + super::super::RETRY_WINDOW + 10;
        assert_eq!(
            original(&store, later).unwrap_err().code,
            "UNCERTAIN_DELIVERY"
        );
        store.expire(later).unwrap();
        assert!(
            store
                .lock()
                .unwrap()
                .db
                .get("request:ingest:events:sealed:test")
                .unwrap()
                .is_none()
        );
        drop(store);
        let store = Store::open(dir.path(), config.clone()).unwrap();
        assert_eq!(
            original(&store, now + 1).unwrap_err().code,
            "UNCERTAIN_DELIVERY"
        );
        assert_eq!(store.artifacts(now + 1).unwrap().len(), 1);
        let next = ProducerBatch {
            instance: producer.instance,
            sequences: vec![2],
        };
        submit(
            &store,
            "events:sealed:next",
            later,
            Store::sealed_event_deadline(later),
            &next,
        )
        .unwrap();
        assert_eq!(store.artifacts(later).unwrap().len(), 2);
        // An upgraded writer cannot make a fresh assumption about missing GC evidence.
        store
            .lock()
            .unwrap()
            .db
            .delete(super::super::writer_format::RETRY_GC)
            .unwrap();
        drop(store);
        assert_eq!(
            Store::open(dir.path(), config).err().unwrap().code,
            "STORAGE_FAILURE"
        );
    }
}
