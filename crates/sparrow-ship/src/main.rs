// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The `sparrow-ship` binary: loads the shipper's configuration and runs its passes.

use sparrow_client::Console;
use sparrow_ship::config::Config;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _console = Console::install_auto("sparrow.ship").await?;
    let path = std::env::args_os()
        .nth(1)
        .map_or_else(|| PathBuf::from("/etc/sparrow/ship.toml"), PathBuf::from);
    let config = Config::read(&path)?;
    for source in &config.sources {
        tracing::info!(source = %source.name, rule = ?source.rule, format = %source.format, "source configured");
    }
    Err(std::io::Error::other(
        "no intake sink is configured: the shipper's delivery to the daemon's intake waits on the production writer; the configuration is valid",
    )
    .into())
}
