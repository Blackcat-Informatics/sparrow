// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! One database owner, serving typed Cap'n Proto RPC over Unix and configured TCP sockets.

use sparrow_server::{Mode, serving_started, start_wait};
use std::path::Path;

/// Also the contract the deploy scripts read to tell an image with query-only mode and, for
/// migration measurements, an image with `--no-intake` or `--private-intake`. Its last part names
/// the segment files the image reads (`HEADERS` in `sparrow-core`); an image that does not say so
/// reads registry version 1 only.
const USAGE: &str = "usage: sparrowd --config FILE.toml [--query-only | --no-intake | --private-intake DIR] | sparrowd --check-config FILE.toml; reads segment registry versions 1 3";

/// Parse `--config FILE` and at most one mode, in either order.
fn arguments(args: &[String]) -> Result<(&str, Mode), Box<dyn std::error::Error>> {
    let (mut path, mut mode) = (None, None);
    let mut args = args.iter().map(String::as_str);
    while let Some(arg) = args.next() {
        match arg {
            "--config" if path.is_none() => path = Some(args.next().ok_or(USAGE)?),
            "--query-only" if mode.is_none() => mode = Some(Mode::QueryOnly),
            "--no-intake" if mode.is_none() => mode = Some(Mode::NoIntake),
            "--private-intake" if mode.is_none() => {
                mode = Some(Mode::PrivateIntake(args.next().ok_or(USAGE)?.into()));
            }
            _ => return Err(USAGE.into()),
        }
    }
    Ok((path.ok_or(USAGE)?, mode.unwrap_or(Mode::Normal)))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    // `--check-config FILE` validates the configuration a normal daemon would start with and exits,
    // without opening a store or binding a socket. Exit status 78 names an invalid configuration.
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if let [flag, path] = arguments.as_slice()
        && flag == "--check-config"
    {
        return match sparrow_server::ServerConfig::read(Path::new(path))
            .and_then(|config| config.check_archive_destination())
        {
            Ok(()) => {
                eprintln!("sparrowd: configuration is valid: {path}");
                std::process::ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("sparrowd: configuration is invalid: {error}");
                std::process::ExitCode::from(78)
            }
        };
    }
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        // A start failure not named as deterministic keeps the ordinary failure status.
        Err(error) if !serving_started() && !start_wait::is_permanent(error.as_ref()) => {
            // An ordinary failure such as transient I/O or descriptor exhaustion uses the
            // unit's crash retry delay.
            eprintln!(
                "sparrowd: start failed: {error}; not classified as permanent, so the exit status is 1 and the unit restarts it"
            );
            std::process::ExitCode::FAILURE
        }
        // A refusal named as deterministic repeats on a restart: end it with the status the
        // unit does not restart.
        Err(error) if !serving_started() => {
            eprintln!(
                "sparrowd: refused to start: {error}; a restart repeats it, so the exit status is {} and the unit does not restart it. Correct the configuration, image or store, then start the unit",
                start_wait::REFUSED_EXIT_STATUS
            );
            start_wait::notify(&format!("STATUS=refused to start: {error}"));
            std::process::ExitCode::from(start_wait::REFUSED_EXIT_STATUS)
        }
        Err(error) => {
            eprintln!("Error: {error:?}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    sparrow_server::journal_log::install()?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (path, mode) = arguments(&args).map_err(start_wait::permanent)?;
    // The subscription lives for the whole run, through startup and awaited maintenance work.
    // Recreating ctrl_c() inside select drops its listener when another branch wins.
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let shutdown = async {
        interrupt.recv().await.map(|_| ()).ok_or_else(|| {
            Box::<dyn std::error::Error>::from(
                "daemon interrupt subscription terminated unexpectedly",
            )
        })
    };
    sparrow_server::run(Path::new(path), mode, shutdown).await
}
