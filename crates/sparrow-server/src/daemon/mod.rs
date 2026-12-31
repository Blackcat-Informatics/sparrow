// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The daemon's start, serve and recovery sequence. The `sparrowd` binary and in-process callers
//! run it through [`run`], so both take the same path.

mod maintenance;
mod pressure_duty;
mod recovery;
mod session;
mod shutdown;
mod start_clock;

use crate::{
    ServerConfig,
    group_socket::{GroupRole, GroupSocket},
    local_endpoint,
    start_wait::{self, Wait},
};
use std::{
    path::Path,
    sync::{Arc, atomic::AtomicBool},
};

/// The daemon's mode, from its command line.
pub enum Mode {
    /// Writable with full intake and the archive destination checked.
    Normal,
    /// Read-only: serves queries and opens no stored watch root.
    QueryOnly,
    /// Writable with maintenance, no intake.
    NoIntake,
    /// Writable with full intake whose watch roots are rebound below this directory.
    PrivateIntake(std::path::PathBuf),
}

/// Set once the daemon serves. A failure before it is a refused start; one after it is a run
/// that failed, which the supervisor restarts.
static SERVING: AtomicBool = AtomicBool::new(false);

/// Reports whether [`run`] has begun serving. A caller that sees an error from [`run`] uses this to
/// tell a refused start from a run that failed.
pub fn serving_started() -> bool {
    SERVING.load(std::sync::atomic::Ordering::Relaxed)
}

/// Read the configuration at `path`, open its store and serve until `interrupt` completes or a
/// recovery reopen ends the run. Completing `interrupt`, with or without an error, stops the run.
///
/// `mode` selects the intake and maintenance the run performs. A refusal named as deterministic
/// is returned as a permanent start failure (see [`start_wait::is_permanent`]). Any other error
/// is returned as is. The caller owns `interrupt` and must not poll it after it has completed.
pub async fn run(
    path: &Path,
    mode: Mode,
    interrupt: impl std::future::Future<Output = Result<(), Box<dyn std::error::Error>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    start_clock::begin();
    let mut interrupt = std::pin::pin!(interrupt);
    let mut config = ServerConfig::read(path).map_err(start_wait::config_failure)?;
    start_clock::mark("config");
    // A no-intake daemon writes and runs maintenance but, like a query-only one, opens no
    // stored watch root, so a copy of a store never consumes the intake its catalog names.
    // A private-intake daemon opens every watch at a private root instead.
    let intake = !matches!(mode, Mode::NoIntake);
    let private = match &mode {
        Mode::QueryOnly => {
            config = config.into_query_only().map_err(start_wait::permanent)?;
            None
        }
        Mode::NoIntake => {
            config.check_no_intake().map_err(start_wait::permanent)?;
            None
        }
        Mode::PrivateIntake(dir) => {
            config
                .check_private_intake()
                .map_err(start_wait::permanent)?;
            Some(
                crate::watches::PrivateIntake::new(dir)
                    .map_err(start_wait::consume_start_failure)?,
            )
        }
        Mode::Normal => {
            config
                .check_archive_destination()
                .map_err(start_wait::permanent)?;
            None
        }
    };
    let intake_label = match (&private, intake && !config.query_only) {
        (Some(_), _) => "private",
        (None, true) => "true",
        (None, false) => "false",
    };
    let tcp_secret = config.tcp_secret().map_err(start_wait::config_failure)?;
    let archive_filesystem = config
        .archive
        .as_ref()
        .filter(|_| !config.query_only)
        .map(|_| crate::archive::Filesystem::start())
        .transpose()?;
    // Refuse an unavailable public port before opening/migrating the store or Unix endpoint.
    // A departing owner of the address is waited for, not exited on (start_wait).
    let tcp_listener = match config.rpc_tcp_address {
        Some(address) => match start_wait::until(
            &mut interrupt,
            &format!("bind the public TCP address {address}"),
            async || {
                tokio::net::TcpListener::bind(address)
                    .await
                    .map_err(|error| {
                        start_wait::held_unnamed(
                            &format!("the public TCP address {address}"),
                            error,
                        )
                    })
            },
            start_wait::bind_hold,
        )
        .await
        .map_err(start_wait::bind_failure)?
        {
            Wait::Ready(listener) => Some(listener),
            Wait::Interrupted => return Ok(()),
        },
        None => None,
    };
    if let Some(listener) = &tcp_listener {
        eprintln!("sparrowd: capnp_tcp={}", listener.local_addr()?);
    }
    // Opening writes a manifest and WAL and replays any WAL an unclean stop left.
    // Wait inside the process for room or a pending upgrade's write allowance.
    // Between the open floor and `min_free_bytes` the store opens and the floor pauses writes,
    // so a restart on a nearly full filesystem still serves reads and can reclaim.
    let store = match start_wait::open_store(&mut interrupt, &mut config, path).await? {
        Wait::Ready(store) => store,
        Wait::Interrupted => return Ok(()),
    };
    start_clock::mark("store_open");
    let phases = store.open_phases();
    eprintln!(
        "sparrowd: store_open_ms {} total={}",
        phases
            .iter()
            .map(|phase| format!("{}={}", phase.name, phase.elapsed.as_millis()))
            .collect::<Vec<_>>()
            .join(" "),
        phases
            .iter()
            .map(|phase| phase.elapsed)
            .sum::<std::time::Duration>()
            .as_millis()
    );
    let store_id: Arc<str> = store.store_id()?.into();
    let process = session::Process {
        config: Arc::new(config),
        intake,
        intake_label,
        private,
        archive: archive_filesystem,
        refusals: crate::refusals::Refusals::default(),
    };
    let config = &process.config;
    let mut session = session::Session::prepare(store, &process).await?;
    start_clock::mark("prepare");
    // Validate the catalog first; recover only a refused socket under exclusive store ownership.
    // A name a departing owner still holds is waited for (start_wait).
    let bound = start_wait::until(
        &mut interrupt,
        "bind the local endpoint",
        async || {
            local_endpoint::LocalEndpoint::bind(&config.socket_path, &session.store)
                .await
                .map_err(|error| start_wait::held_path(&config.socket_path, error))
        },
        start_wait::bind_hold,
    )
    .await;
    let endpoint = match bound {
        Ok(Wait::Ready(endpoint)) => endpoint,
        stopped => {
            return session.finish(ended_binding(stopped), &[]).await.map(drop);
        }
    };
    start_clock::mark("bind_local");
    let ingest = bind_group_socket(
        &mut interrupt,
        GroupRole::Ingest,
        "bind the ingest socket",
        config
            .ingest_socket_path
            .as_deref()
            .zip(config.ingest_socket_gid),
        config.max_ingest_connections,
    )
    .await;
    let ingest = match ingest {
        Ok(Wait::Ready(socket)) => socket,
        stopped => {
            return session
                .finish(ended_binding(stopped), &[&endpoint])
                .await
                .map(drop);
        }
    };
    start_clock::mark("bind_ingest");
    let mut endpoints: Vec<&local_endpoint::LocalEndpoint> = std::iter::once(&endpoint)
        .chain(ingest.as_ref().map(|(endpoint, _)| endpoint))
        .collect();
    let query = bind_group_socket(
        &mut interrupt,
        GroupRole::Query,
        "bind the query socket",
        config
            .query_socket_path
            .as_deref()
            .zip(config.query_socket_gid),
        config.max_query_connections,
    )
    .await;
    let query = match query {
        Ok(Wait::Ready(socket)) => socket,
        stopped => {
            return session
                .finish(ended_binding(stopped), &endpoints)
                .await
                .map(drop);
        }
    };
    start_clock::mark("bind_query");
    endpoints.extend(query.as_ref().map(|(endpoint, _)| endpoint));
    let sockets = crate::serving::Sockets {
        private: &endpoint,
        ingest: ingest.as_ref().map(|(endpoint, socket)| (endpoint, socket)),
        query: query.as_ref().map(|(endpoint, socket)| (endpoint, socket)),
        tcp: tcp_listener.as_ref().zip(tcp_secret),
    };
    let outcome = async {
        loop {
            match session.serve(&process, &sockets, &mut interrupt).await? {
                maintenance::End::Stopped => return Ok(()),
                maintenance::End::Reopen(_) => {
                    let Some(store) = recovery::run(
                        session.store,
                        config.clone(),
                        store_id.clone(),
                        &sockets,
                        &mut interrupt,
                    )
                    .await?
                    else {
                        return Ok(());
                    };
                    let Some(replacement) = session::Session::prepare_replacement(
                        store,
                        &process,
                        &sockets,
                        &mut interrupt,
                    )
                    .await?
                    else {
                        return Ok(());
                    };
                    session = replacement;
                }
            }
        }
    }
    .await;
    // Every session has drained, so no answer follows this line.
    if let Some(line) = process.refusals.last_report() {
        eprintln!("{line}");
    }
    shutdown::cleanup(outcome, &endpoints)
}

/// The end of a start whose bind was interrupted or refused.
fn ended_binding<T>(
    stopped: std::io::Result<Wait<T>>,
) -> Result<maintenance::End, Box<dyn std::error::Error>> {
    stopped
        .map(|_| maintenance::End::Stopped)
        .map_err(start_wait::bind_failure)
}

/// Bind the group socket `configured` names for `role`, waiting for a departing owner of the
/// name. An absent configuration binds nothing.
async fn bind_group_socket(
    interrupt: &mut (impl std::future::Future<Output = Result<(), Box<dyn std::error::Error>>> + Unpin),
    role: GroupRole,
    what: &str,
    configured: Option<(&Path, u32)>,
    max_connections: usize,
) -> std::io::Result<Wait<Option<(local_endpoint::LocalEndpoint, GroupSocket)>>> {
    let Some((path, gid)) = configured else {
        return Ok(Wait::Ready(None));
    };
    let bound = start_wait::until(
        interrupt,
        what,
        async || {
            local_endpoint::LocalEndpoint::bind_group(role, path, gid)
                .await
                .map_err(|error| start_wait::held_path(path, error))
        },
        start_wait::bind_hold,
    )
    .await?;
    Ok(match bound {
        Wait::Ready(endpoint) => Wait::Ready(Some((
            endpoint,
            GroupSocket::new(role, path.to_owned(), gid, max_connections),
        ))),
        Wait::Interrupted => Wait::Interrupted,
    })
}
