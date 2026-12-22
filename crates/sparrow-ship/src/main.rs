// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The `sparrow-ship-files` binary: runs one shipping pass over the configured sources.

use sparrow_client::{Client, Console, Endpoint};
use sparrow_ship::config::Config;
use sparrow_ship::cursor::Checkpoints;
use sparrow_ship::daemon::DaemonIntake;
use sparrow_ship::run_pass;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = tokio::task::LocalSet::new();
    let _console = local.block_on(&runtime, Console::install_auto("sparrow.ship"))?;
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
            &runtime,
            Client::connect_producer(&Endpoint::Unix(config.socket.clone())),
        )
        .map_err(|error| {
            format!(
                "cannot connect to the producer socket {} named by {}: {error}",
                config.socket.display(),
                path.display()
            )
        })?;
    let intake = DaemonIntake::new(&client, &local, &runtime);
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
        budget_reached = pass.budget_reached,
        "shipping pass finished"
    );
    Ok(())
}
