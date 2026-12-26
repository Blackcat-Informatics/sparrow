// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The `sparrow-ship-files` binary: runs one shipping pass over the configured sources.

use sparrow_client::{Client, Console, Endpoint};
use sparrow_ship::config::Config;
use sparrow_ship::cursor::Checkpoints;
use sparrow_ship::daemon::DaemonIntake;
use sparrow_ship::run_pass;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How long the process waits at its end for the delivery of its own log.
const LOG_DELIVERY_LIMIT: Duration = Duration::from_secs(5);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = tokio::task::LocalSet::new();
    let console = local.block_on(&runtime, Console::install_auto("sparrow.ship"))?;
    let outcome = run(&runtime, &local);
    // A process that ends before the daemon's confirmation is saved sends the same lines again at
    // its next start. Lines that are not delivered in time stay in the spool for that start.
    if let Some(delivery) = console.delivery()
        && let Err(error) = local.block_on(&runtime, delivery.shutdown_async(LOG_DELIVERY_LIMIT))
    {
        tracing::warn!(%error, "the shipper's own log was not fully delivered; undelivered lines stay in its spool");
        // The pass decides the exit status. A failure to write to stderr has no other output.
        let _ = local.block_on(&runtime, console.flush());
    }
    outcome
}

/// Check the configuration, or run one pass over it, as the arguments select.
fn run(
    runtime: &tokio::runtime::Runtime,
    local: &tokio::task::LocalSet,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args_os().skip(1);
    let first = arguments.next();
    let check_only = first.as_deref() == Some(std::ffi::OsStr::new("--check"));
    let path = if check_only {
        arguments.next().map(PathBuf::from)
    } else {
        first.map(PathBuf::from)
    }
    .unwrap_or_else(|| PathBuf::from("/etc/sparrow/ship-files.toml"));
    let config = Config::read(&path)?;
    if check_only {
        tracing::info!(path = %path.display(), sources = config.sources.len(), "configuration is valid");
        return Ok(());
    }
    std::fs::create_dir_all(&config.state_dir)?;
    let mut checkpoints = Checkpoints::load(&config.state_dir)?;
    let client = local
        .block_on(
            runtime,
            Client::connect_producer(&Endpoint::Unix(config.socket.clone())),
        )
        .map_err(|error| {
            format!(
                "cannot connect to the producer socket {} named by {}: {error}",
                config.socket.display(),
                path.display()
            )
        })?;
    let intake = DaemonIntake::new(&client, local, runtime);
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let pass = run_pass(&config, &intake, &mut checkpoints, now)?;
    tracing::info!(
        chunks_sent = pass.chunks_sent,
        bytes_sent = pass.bytes_sent,
        chunks_refused = pass.chunks_refused,
        truncations = pass.truncations,
        lines_held = pass.lines_held,
        documents_held = pass.documents_held,
        held_released = pass.held_released,
        files_deleted = pass.files_deleted,
        sources_skipped = pass.sources_skipped,
        read_failures = pass.read_failures,
        budget_reached = pass.budget_reached,
        "shipping pass finished"
    );
    if !pass.failed_sources.is_empty() {
        return Err(format!(
            "{} read failures in the sources {}; the rest of the pass ran, and the next pass tries them again",
            pass.read_failures,
            pass.failed_sources.join(", ")
        )
        .into());
    }
    Ok(())
}
