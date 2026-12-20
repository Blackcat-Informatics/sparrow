// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The intake sink that delivers shipped chunks to the daemon's producer socket.

use crate::sink::{Intake, Refusal};
use sparrow_client::{Client, Durability};

/// Delivers each chunk through the daemon's producer connection and waits for its receipt.
///
/// The client's connection runs on a [`tokio::task::LocalSet`], so every call drives that set
/// on the shipper's runtime. Call it from outside any runtime context.
pub struct DaemonIntake<'a> {
    client: &'a Client,
    local: &'a tokio::task::LocalSet,
    runtime: &'a tokio::runtime::Runtime,
}

impl<'a> DaemonIntake<'a> {
    /// Wrap a connected producer client together with the set and runtime that drive it.
    pub fn new(
        client: &'a Client,
        local: &'a tokio::task::LocalSet,
        runtime: &'a tokio::runtime::Runtime,
    ) -> Self {
        Self {
            client,
            local,
            runtime,
        }
    }
}

impl Intake for DaemonIntake<'_> {
    /// Acknowledgment is durable: the daemon's receipt follows the write to the operating
    /// system, and the shipper advances its checkpoint only after that receipt.
    ///
    /// # Errors
    /// A [`Refusal`] carrying the daemon's error text when the format is unknown, the
    /// request is refused or the connection fails. The chunk is then offered again.
    fn ingest(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        bytes: &[u8],
    ) -> Result<(), Refusal> {
        let format =
            sparrow_client::parse_format(format).map_err(|error| Refusal(error.to_string()))?;
        self.local
            .block_on(
                self.runtime,
                self.client.ingest_with_durability(
                    request_id,
                    source,
                    format,
                    bytes,
                    Durability::Durable,
                ),
            )
            .map(|_| ())
            .map_err(|error| Refusal(error.to_string()))
    }

    /// The file streams through the daemon's resumable import in bounded positional reads,
    /// and the receipt follows its durable publication.
    ///
    /// # Errors
    /// A [`Refusal`] carrying the daemon's error text when the format is unknown, the file
    /// changed during the upload, the import is refused or the connection fails. The
    /// document is then offered again.
    fn ingest_file(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        file: &mut std::fs::File,
    ) -> Result<(), Refusal> {
        let format =
            sparrow_client::parse_format(format).map_err(|error| Refusal(error.to_string()))?;
        self.local
            .block_on(
                self.runtime,
                self.client
                    .import_open_file(request_id, source, format, file),
            )
            .map(|_| ())
            .map_err(|error| Refusal(error.to_string()))
    }
}
