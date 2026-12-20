// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Where the shipper sends a chunk. The daemon's intake is the production sink; the shipper
//! depends only on this trait, so the reading and checkpoint logic runs without a store.

use std::fmt;
use std::fs::File;

/// A chunk the intake did not accept. The shipper keeps the chunk and offers it again on a
/// later pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal(pub String);

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Accepts one chunk of complete records.
///
/// `request_id` is derived from the source, the file identity and the byte range, so
/// offering the same chunk again names the same request and the intake can recognise a
/// retry. An `Ok` return means the intake has accepted the chunk; the shipper then moves its
/// checkpoint past the chunk.
pub trait Intake {
    /// Offer `bytes` as records of `source` in `format`.
    ///
    /// # Errors
    /// A [`Refusal`] when the intake did not accept the chunk.
    fn ingest(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        bytes: &[u8],
    ) -> Result<(), Refusal>;

    /// Offer the whole of the finished file `file`, from its first byte, as one document of
    /// `source` in `format`. The intake reads the file itself, so the shipper never holds the
    /// document in memory.
    ///
    /// # Errors
    /// A [`Refusal`] when the intake did not accept the document.
    fn ingest_file(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        file: &mut File,
    ) -> Result<(), Refusal>;
}
