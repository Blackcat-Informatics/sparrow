// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Finite durable syslog receiver observations, distinct from sender sequences.

use super::{Catalog, Error, Store, blake3, hex, integer, random_id, read_field};
use purrdf_lex::json::{Object, Value};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// Row of the receiver registry that stores of earlier formats carry. It is neither read nor
/// written; it only keeps the format fence of such a store consistent.
pub(super) const KEY: &str = "syslog-receiver-registry";
pub(super) const FORMAT: &[u8] = b"sparrow.store/40";
pub(super) const WATCH_FORMAT: &[u8] = b"sparrow.store/41";

/// Receiver process/listener identity. A restart creates a fresh instance.
#[derive(Clone, Debug)]
pub struct SyslogReceiver {
    listener: String,
    instance: String,
    transport: String,
    observations: Arc<AtomicU64>,
}
impl SyslogReceiver {
    /// Create one listener instance with an explicit framing/transport law.
    pub fn new(listener: &str, transport: &str) -> Result<Self, Error> {
        if listener.is_empty() || listener.len() > 128 || !valid_transport(transport) {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "receiver requires a bounded listener and udp/tcp_octet_counting/tcp_lf/tcp_cr_lf transport",
            ));
        }
        Ok(Self {
            listener: listener.into(),
            instance: random_id("receiver-instance")?,
            transport: transport.into(),
            observations: Arc::new(AtomicU64::new(0)),
        })
    }
    /// Position of the next observation under `source`.
    ///
    /// The window identifier is a deterministic digest of the listener, the source and the
    /// instance, so every observation of one listener instance under one source carries one
    /// identifier. The sequence is the one-based ordinal of the observation in this
    /// instance's order. It is a position, not a continuity claim: no registry records which
    /// ordinals were observed.
    pub(super) fn next_position(&self, source: &str) -> Result<ReceiverPosition, Error> {
        if source.is_empty() || source.len() > 512 {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "receiver source must be 1..512 bytes",
            ));
        }
        let mut input = Vec::new();
        for part in [&self.listener, source, &self.instance] {
            input.extend_from_slice(&(part.len() as u64).to_le_bytes());
            input.extend_from_slice(part.as_bytes());
        }
        let digest = blake3::hash(&input);
        let sequence = self
            .observations
            .try_update(Ordering::AcqRel, Ordering::Acquire, |ordinal| {
                ordinal.checked_add(1)
            })
            .map_err(|_| Error::new("RESOURCE_LIMIT", "receiver observation sequence overflow"))?
            + 1;
        Ok(ReceiverPosition {
            window_id: format!("syslog-receiver:{}", hex::encode(&digest.as_bytes()[..16])),
            sequence,
        })
    }
    pub(super) fn encode(&self) -> Value {
        Object::new()
            .with("listener", self.listener.clone())
            .with("instance", self.instance.clone())
            .with("transport", self.transport.clone())
            .into()
    }
}
fn valid_transport(value: &str) -> bool {
    matches!(value, "udp" | "tcp_octet_counting" | "tcp_lf" | "tcp_cr_lf")
}

/// Known local discard classification, not evidence of network or sender loss.
#[derive(Clone, Copy, Debug)]
pub enum ReceiverDiscard {
    /// Complete message refused by local admission/publication.
    Refused,
    /// Bytes of a received packet were cut. The kept prefix is published and this counts
    /// the cut: a TCP line above the listener's `max_message_bytes`, or an octet-counted
    /// frame above the store's syslog ceiling. Oversize that fits the ceiling is kept whole
    /// and is not counted.
    Truncated,
    /// TCP framing failed; no complete packet was asserted.
    FramingFailure,
    /// TCP frame deadline expired; no complete packet was asserted.
    TimedOut,
}

/// Immutable receiver observation position: an opaque window identifier and the ordinal
/// within it. The pair carries no continuity guarantee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiverPosition {
    /// Opaque window identifier of one listener instance under one source.
    pub window_id: String,
    /// One-based observation ordinal in the window, never a sender sequence.
    pub sequence: u64,
}
impl Catalog for ReceiverPosition {
    fn encode(&self) -> Value {
        Object::new()
            .with("window_id", self.window_id.clone())
            .with("sequence", self.sequence.to_string())
            .into()
    }
    fn decode(value: &Value) -> Result<Self, Error> {
        let result = Self {
            window_id: read_field(value, "window_id")?,
            sequence: integer(value, "sequence")?,
        };
        if !result.window_id.starts_with("syslog-receiver:")
            || result.window_id.len() > 128
            || result.sequence == 0
        {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "invalid receiver record position",
            ));
        }
        Ok(result)
    }
}

impl Store {
    /// Accept one packet and its receiver observation in the same synchronized batch.
    pub fn ingest_received_syslog(
        &self,
        source: &str,
        receiver: &SyslogReceiver,
        bytes: &[u8],
        now: u64,
    ) -> Result<super::Artifact, Error> {
        self.ingest_input(
            &random_id("syslog-intake")?,
            source,
            "syslog",
            bytes,
            super::ingest::Origin::Receiver(receiver),
            None,
            now,
            super::durability::Durability::Durable,
        )
    }
}
