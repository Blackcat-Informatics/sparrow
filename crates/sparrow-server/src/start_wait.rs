// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Start-time waits: a start condition that will pass is waited for, never exited on.
//!
//! The daemon waits inside the process for free space for the open and WAL replay, a pending upgrade's
//! write allowance, the store's lock while another process holds it, and a TCP port or socket
//! name a departing owner still holds. A refusal a restart repeats (configuration, format,
//! identity, lexicon) is not waited for; it ends the start at once with its message.
//!
//! A start refusal that only a change of configuration, image or store clears is marked
//! [`Permanent`] where it is produced ([`permanent`], [`bind_failure`], [`open_failure`],
//! [`consume_start_failure`]). It ends with [`REFUSED_EXIT_STATUS`], which the unit lists in
//! `RestartPreventExitStatus=`. The unit remains failed and the journal names the refusal.
//! Any other failure before the daemon
//! serves (a transient I/O error, descriptor exhaustion, a mount that has not come up) keeps the
//! ordinary failure status, so the unit retries with its crash recovery delay, and the journal says
//! it was not classified as permanent.
//!
//! While it waits the daemon serves nothing: before the store opens it holds no socket (the
//! endpoint needs the store's lock, which the open takes), and in a later bind wait its sockets
//! accept no connection. The wait is reported where a person and the upgrade script can read
//! it: the journal lines below, and the unit's `StatusText` through `sd_notify` `STATUS=`
//! ([`notify`]).
//!
//! Each wait journals what it waits for on its first observation, again when the reason
//! changes and as a reminder every [`REMINDER`], re-checks on an interval chosen per condition,
//! and ends at once on SIGINT. Every line states how long the wait has run and how it ends. A
//! held address or socket name ends the start after [`BIND_LIMIT`], with the holder's process
//! ID and command in the failure where `/proc` names one ([`held_path`]) and an explicit
//! statement where it does not; the other waits end when their condition clears. SIGTERM keeps its default action, which ends the process at
//! once, as it does while serving: before the store opens there is nothing to drain, and
//! after it SIGINT alone takes the orderly teardown.

use crate::ServerConfig;
use std::{
    error::Error,
    ffi::OsStr,
    io,
    os::{
        linux::net::SocketAddrExt,
        unix::{
            ffi::OsStrExt,
            net::{SocketAddr, UnixDatagram},
        },
    },
    path::Path,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::time::Instant;

/// How often a free-space shortfall is measured: one `statvfs`, the cadence the serving loop
/// observes the same floor at.
const SPACE_RECHECK: Duration = crate::serving::SPACE_CHECK_INTERVAL;
/// How often a refused open is attempted again. An attempt opens and closes the whole store
/// (manifest, table files, WAL replay), far costlier than a measurement, so it is spaced like a
/// supervisor restart but without spending a start; an operator's fix is noticed within one
/// period.
pub const OPEN_RETRY: Duration = Duration::from_secs(30);
/// How often a held address is tried again: one bind, cheap. A departing owner leaves within the
/// unit's 120 s stop timeout, so the wait is short and bounded by the owner, not by this.
pub const BIND_RETRY: Duration = Duration::from_secs(1);
/// How long a held address or socket name is waited for before the start fails. The unit gives
/// a departing owner `TimeoutStopSec=120` to leave, so the wait covers that stop in full plus
/// thirty seconds for the owner's socket teardown and for the supervisor's own restart delay
/// to overlap it. An owner still there after that is not departing: another instance or a
/// foreign process holds the name, and a person must act. The start then fails with the
/// holder named, and the unit's restart delay spaces the next attempt.
pub const BIND_LIMIT: Duration = Duration::from_secs(150);
/// A wait whose reason has not changed is journaled again after this long, so a long wait stays
/// visible in the journal without a line per check.
const REMINDER: Duration = Duration::from_secs(60);

/// The exit status of a start that no wait clears: a configuration, image or store
/// condition only a person changes. `EX_CONFIG` of `sysexits.h`; the unit's
/// `RestartPreventExitStatus=` names it, so the supervisor does not restart the refusal.
pub const REFUSED_EXIT_STATUS: u8 = 78;

/// A start refusal a restart repeats. The marker wraps the cause and is the only thing that
/// selects [`REFUSED_EXIT_STATUS`].
#[derive(Debug)]
pub struct Permanent(Box<dyn Error>);

impl std::fmt::Display for Permanent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Error for Permanent {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Mark `cause` as a start refusal a restart repeats.
#[must_use]
pub fn permanent(cause: impl Into<Box<dyn Error>>) -> Box<dyn Error> {
    Box::new(Permanent(cause.into()))
}

/// Whether `error` was marked by [`permanent`].
#[must_use]
pub fn is_permanent(error: &(dyn Error + 'static)) -> bool {
    error.is::<Permanent>()
}

/// The I/O error kinds that name a refusal of a path, mode or permission, which a restart repeats.
/// Every other kind (an interrupted or exhausted resource, a device error) may pass.
fn refusing_kind(kind: io::ErrorKind) -> bool {
    use io::ErrorKind::{
        AlreadyExists, InvalidData, InvalidInput, IsADirectory, NotADirectory, NotFound,
        PermissionDenied, Unsupported,
    };
    matches!(
        kind,
        AlreadyExists
            | InvalidData
            | InvalidInput
            | IsADirectory
            | NotADirectory
            | NotFound
            | PermissionDenied
            | Unsupported
    )
}

/// A configuration, secret-file or private-intake failure: a parse or validation refusal is
/// permanent; an I/O failure is permanent only for the kinds that name a missing, unreadable or
/// malformed file ([`refusing_kind`]) and is not classified otherwise.
#[must_use]
pub fn config_failure(error: Box<dyn Error>) -> Box<dyn Error> {
    match error.downcast_ref::<io::Error>() {
        Some(io) if !refusing_kind(io.kind()) => error,
        _ => permanent(error),
    }
}

/// A bind, spill or socket-directory failure: the kinds that name a refusal of the configured
/// address, name, mode or owner are permanent; any other kind is not classified.
#[must_use]
pub fn bind_failure(error: io::Error) -> Box<dyn Error> {
    // `AddrNotAvailable` is not here: a bind to a specific address fails with it until the
    // interface has the address (DHCP or duplicate address detection at boot), which passes.
    if refusing_kind(error.kind()) {
        permanent(error)
    } else {
        Box::new(error)
    }
}

/// A refused open that no wait clears: `UNSUPPORTED` (format), `STORE_MISMATCH` (another store)
/// and `INVALID_ARGUMENT` (role, analyzer, lexicon, profile, archive fence, configuration) are
/// permanent. Corruption and I/O failures (`STORAGE_FAILURE`) are not classified, nor is an
/// expected store that is absent (`NOT_FOUND`), because its mount can still come up.
#[must_use]
pub fn open_failure(error: Box<dyn Error>) -> Box<dyn Error> {
    let refused = error
        .downcast_ref::<sparrow_core::Error>()
        .is_some_and(|error| {
            matches!(
                error.code,
                "UNSUPPORTED" | "STORE_MISMATCH" | "INVALID_ARGUMENT"
            )
        });
    if refused { permanent(error) } else { error }
}

/// A consume worker that cannot start: a contradictory or unsupported watch state (a watch
/// configuration that omits an unfinished journal, two roots sharing a private root) and the
/// store's own `UNSUPPORTED` or `INVALID_ARGUMENT` are permanent. I/O and transport failures are not classified. A watch root that does not
/// resolve never reaches this: the watch is reported and retried, and the start proceeds.
#[must_use]
pub fn consume_start_failure(error: crate::consumption::Error) -> Box<dyn Error> {
    use crate::consumption::Error as Start;
    let refused = match &error {
        Start::State(_) | Start::FinishedGeneration(_) | Start::PrivateRootShared { .. } => true,
        // An I/O error is not named as deterministic, and a deadline is a timing outcome.
        Start::Io(_) | Start::Deadline(_) => false,
        Start::Storage(error) => matches!(error.code, "UNSUPPORTED" | "INVALID_ARGUMENT"),
        Start::Upload(_) => false,
    };
    if refused {
        permanent(error)
    } else {
        Box::new(error)
    }
}

static NOTIFY_FAILURE_JOURNALED: AtomicBool = AtomicBool::new(false);

/// Send `state` (`sd_notify` text such as `STATUS=...`) to the service manager. Outside a unit
/// there is no `NOTIFY_SOCKET` and nothing is sent. A refused send is journaled once and never
/// stops the start: the journal lines carry the same facts.
pub fn notify(state: &str) {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else {
        return;
    };
    if let Err(error) = send_notification(&path, state)
        && !NOTIFY_FAILURE_JOURNALED.swap(true, Ordering::Relaxed)
    {
        eprintln!(
            "sparrowd: the service manager's notification socket {} refused a status: {error}; the journal lines still name each wait",
            path.to_string_lossy()
        );
    }
}

/// `STATUS=` for `text`, which stays on one line.
fn status(text: &str) -> String {
    format!("STATUS={}", text.replace(['\n', '\r'], " "))
}

/// Publish a process phase without changing its readiness state.
pub fn notify_status(text: &str) {
    notify(&status(text));
}

fn send_notification(path: &OsStr, state: &str) -> io::Result<()> {
    let address = match path.as_bytes().strip_prefix(b"@") {
        Some(name) => SocketAddr::from_abstract_name(name)?,
        None => SocketAddr::from_pathname(path)?,
    };
    let socket = UnixDatagram::unbound()?;
    // A full queue is a refusal to report, not a reason to block the start.
    socket.set_nonblocking(true)?;
    socket.send_to_addr(state.as_bytes(), &address)?;
    Ok(())
}

/// Report that the daemon serves.
pub fn notify_serving() {
    notify("READY=1\nSTATUS=serving");
}

/// A start condition that will pass: what it is (its key, for journal de-duplication) and how
/// soon to look again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hold {
    /// The condition reported while waiting.
    pub key: &'static str,
    /// How soon another attempt can be useful.
    pub interval: Duration,
    /// How long the condition is waited for before the start fails with the last error;
    /// `None` waits for as long as the condition stands.
    pub limit: Option<Duration>,
}

/// How a wait ended.
#[derive(Debug)]
pub enum Wait<T> {
    /// The condition passed and the attempt succeeded.
    Ready(T),
    /// SIGINT arrived first; the caller ends the start cleanly.
    Interrupted,
}

/// Run `attempt` until it succeeds, waiting while `hold` says its failure will pass and
/// returning any other failure at once.
///
/// The journal states how long the wait has run and how it ends: at the hold's limit the
/// start fails, and without one the wait ends when the condition clears or on SIGINT.
///
/// # Errors
/// The first failure `hold` does not classify as passing, and the last failure of a hold
/// that outlasts its [`Hold::limit`].
pub async fn until<T, E: std::fmt::Display>(
    interrupt: &mut (impl std::future::Future<Output = Result<(), Box<dyn std::error::Error>>> + Unpin),
    what: &str,
    mut attempt: impl AsyncFnMut() -> Result<T, E>,
    hold: impl Fn(&E) -> Option<Hold>,
) -> Result<Wait<T>, E> {
    let started = Instant::now();
    let mut last: Option<(&'static str, Instant)> = None;
    loop {
        let error = match attempt().await {
            Ok(value) => {
                if last.is_some() {
                    eprintln!(
                        "sparrowd: {what}: the condition cleared after {} s; proceeding",
                        started.elapsed().as_secs()
                    );
                    notify(&status("starting"));
                }
                return Ok(Wait::Ready(value));
            }
            Err(error) => error,
        };
        let Some(Hold {
            key,
            interval,
            limit,
        }) = hold(&error)
        else {
            return Err(error);
        };
        let waited = started.elapsed();
        if let Some(limit) = limit
            && waited >= limit
        {
            eprintln!(
                "sparrowd: {what}: still held after {} s, the limit of {} s; the start fails: {error}",
                waited.as_secs(),
                limit.as_secs()
            );
            return Err(error);
        }
        if last.is_none_or(|(prior, at)| prior != key || at.elapsed() >= REMINDER) {
            let ending = limit.map_or_else(
                || "it ends when the condition clears".to_owned(),
                |limit| format!("the start fails after {} s", limit.as_secs()),
            );
            let described = error.to_string();
            eprintln!(
                "sparrowd: waiting to {what}: {described}; checking again every {} s; waited {} s so far, {ending}",
                interval.as_secs().max(1),
                waited.as_secs()
            );
            notify(&status(&format!("waiting to {what}: {described}")));
            last = Some((key, Instant::now()));
        }
        // The last check lands on the limit, not past it.
        let pause = limit.map_or(interval, |limit| interval.min(limit - waited));
        tokio::select! {
            // An error from the shutdown future is a subscription failure, which ends the wait the
            // same way as a shutdown.
            _ = &mut *interrupt => return Ok(Wait::Interrupted),
            () = tokio::time::sleep(pause) => {}
        }
    }
}

/// The hold for an address or socket name an owner still holds: a bound address, or an owner
/// that is alive but does not answer a probe in time. Anything else (a permission, a name that
/// is not a socket, an unwritable directory) is deterministic.
#[must_use]
pub fn bind_hold(error: &io::Error) -> Option<Hold> {
    match error.kind() {
        io::ErrorKind::AddrInUse => Some(Hold {
            key: "address in use",
            interval: BIND_RETRY,
            limit: Some(BIND_LIMIT),
        }),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => Some(Hold {
            key: "owner not answering",
            interval: BIND_RETRY,
            limit: Some(BIND_LIMIT),
        }),
        _ => None,
    }
}

/// A process holding a socket.
#[derive(Debug, PartialEq, Eq)]
struct Process {
    pid: u32,
    command: String,
}

/// Who holds a name, as read from `/proc`.
#[derive(Debug, PartialEq, Eq)]
enum Owner {
    /// Every readable process with a descriptor on a socket bound to the name, and the count of
    /// processes whose descriptors could not be read, so the line states what the scan missed.
    Processes {
        found: Vec<Process>,
        unreadable: usize,
    },
    /// The lookup could not name an owner, and why. Never a guess.
    Undetermined(String),
}

impl std::fmt::Display for Owner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Processes { found, unreadable } => {
                formatter.write_str("held by ")?;
                for (index, Process { pid, command }) in found.iter().enumerate() {
                    if index > 0 {
                        formatter.write_str(", ")?;
                    }
                    write!(formatter, "process {pid} ({command})")?;
                }
                write!(
                    formatter,
                    "; the descriptors of {unreadable} processes could not be read"
                )
            }
            Self::Undetermined(reason) => {
                write!(formatter, "the holder is not determined: {reason}")
            }
        }
    }
}

/// Where a held name's owner is looked up.
#[derive(Debug)]
enum Holder {
    /// A Unix socket path, matched against `/proc` when the error is formatted.
    Socket(PathBuf),
    /// A name the lookup cannot match, with the reason stated as the owner.
    Unnamed(String),
}

/// A held name's bind failure together with where its owner is looked up. Keeps the I/O error's
/// kind, so the hold and the start's classification read it as they read the bare error.
///
/// The owner is looked up when the error is formatted. The wait formats an error only on a step
/// that writes a journal line, so a step that writes none reads no `/proc`.
#[derive(Debug)]
struct Held {
    cause: io::Error,
    holder: Holder,
}

impl Held {
    fn owner(&self) -> Owner {
        match &self.holder {
            Holder::Socket(path) => socket_owner(path),
            Holder::Unnamed(reason) => Owner::Undetermined(reason.clone()),
        }
    }
}

impl std::fmt::Display for Held {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}; {}", self.cause, self.owner())
    }
}

impl Error for Held {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

/// Whether `error` is a bind failure [`bind_hold`] waits on, so the holder is worth naming.
fn is_held(error: &io::Error) -> bool {
    bind_hold(error).is_some()
}

/// Name the owner of the Unix socket `path` in a held bind failure: the process ID and command
/// of every process with a descriptor on a socket bound to the path, matched through the
/// socket inode in `/proc/net/unix` and `/proc/<pid>/fd`. Any other failure is returned as it
/// is. A holder that cannot be found is stated as undetermined, with the reason.
///
/// The scan is blocking and runs only after a refused attempt, once per check interval.
#[must_use]
pub fn held_path(path: &Path, error: io::Error) -> io::Error {
    if !is_held(&error) {
        return error;
    }
    let kind = error.kind();
    io::Error::new(
        kind,
        Held {
            cause: error,
            holder: Holder::Socket(path.to_owned()),
        },
    )
}

/// State in a held bind failure that the owner of `what` is not looked up: only Unix socket
/// paths are matched against `/proc`. Any other failure is returned as it is.
#[must_use]
pub fn held_unnamed(what: &str, error: io::Error) -> io::Error {
    if !is_held(&error) {
        return error;
    }
    let holder = Holder::Unnamed(format!(
        "the lookup reads Unix socket paths only, and {what} is not one"
    ));
    let kind = error.kind();
    io::Error::new(
        kind,
        Held {
            cause: error,
            holder,
        },
    )
}

/// The inodes of the sockets `/proc/net/unix` lists as bound to `path`.
fn bound_inodes(path: &Path) -> Result<Vec<String>, String> {
    let table = std::fs::read_to_string("/proc/net/unix")
        .map_err(|error| format!("/proc/net/unix cannot be read: {error}"))?;
    let wanted = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
    let mut inodes = Vec::new();
    // Columns: Num RefCount Protocol Flags Type St Inode Path.
    for line in table.lines().skip(1) {
        let columns: Vec<&str> = line.split_whitespace().collect();
        if columns.len() > 7 {
            let bound = columns[7..].join(" ");
            if Path::new(&bound) == path || Path::new(&bound) == wanted {
                inodes.push(columns[6].to_owned());
            }
        }
    }
    Ok(inodes)
}

/// The command line of `pid`, falling back to its short name; the reason when neither reads.
fn command_of(pid: u32) -> String {
    let proc = Path::new("/proc").join(pid.to_string());
    if let Ok(bytes) = std::fs::read(proc.join("cmdline")) {
        let line = String::from_utf8_lossy(&bytes).replace('\0', " ");
        if !line.trim().is_empty() {
            return line.trim().to_owned();
        }
    }
    match std::fs::read_to_string(proc.join("comm")) {
        Ok(name) => name.trim().to_owned(),
        Err(error) => format!("command unreadable: {error}"),
    }
}

fn socket_owner(path: &Path) -> Owner {
    let inodes = match bound_inodes(path) {
        Ok(inodes) if inodes.is_empty() => {
            return Owner::Undetermined(format!(
                "no socket is bound to {} in /proc/net/unix",
                path.display()
            ));
        }
        Ok(inodes) => inodes,
        Err(reason) => return Owner::Undetermined(reason),
    };
    let targets: Vec<String> = inodes
        .iter()
        .map(|inode| format!("socket:[{inode}]"))
        .collect();
    let processes = match std::fs::read_dir("/proc") {
        Ok(entries) => entries,
        Err(error) => return Owner::Undetermined(format!("/proc cannot be read: {error}")),
    };
    let mut found = Vec::new();
    let mut unreadable = 0_usize;
    for entry in processes.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        match std::fs::read_dir(entry.path().join("fd")) {
            Ok(descriptors) => {
                let holds = descriptors.flatten().any(|descriptor| {
                    std::fs::read_link(descriptor.path()).is_ok_and(|target| {
                        targets.iter().any(|socket| target == Path::new(socket))
                    })
                });
                if holds {
                    found.push(Process {
                        pid,
                        command: command_of(pid),
                    });
                }
            }
            // The process ended between the listing and the read.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => unreadable += 1,
        }
    }
    if found.is_empty() {
        Owner::Undetermined(format!(
            "no readable process holds the socket, and the descriptors of {unreadable} processes cannot be read"
        ))
    } else {
        found.sort_by_key(|process| process.pid);
        Owner::Processes { found, unreadable }
    }
}

/// The text RocksDB and the kernel give an out-of-space failure; the typed `Error` carries
/// only the engine's message.
fn is_out_of_space(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("no space left on device") || message.contains("disk quota exceeded")
}

/// The text of RocksDB's refusal to take the store's `LOCK` file while another process holds it.
fn is_lock_held(message: &str) -> bool {
    message.contains("lock file") || message.contains("lock hold")
}

/// The hold for a refused open. Space and write allowance pass; everything else the open
/// checks (format, identity, analyzer, profile, archive fence, corruption, descriptors) is
/// deterministic.
#[must_use]
pub fn open_hold(error: &(dyn Error + 'static)) -> Option<Hold> {
    let error = error.downcast_ref::<sparrow_core::Error>()?;
    match error.code {
        // The pending upgrade's data-write allowance, or any other retryable pressure.
        "STORAGE_PRESSURE" => Some(Hold {
            key: "storage pressure",
            interval: OPEN_RETRY,
            limit: None,
        }),
        "STORAGE_FAILURE" if is_out_of_space(&error.message) => Some(Hold {
            key: "no space",
            interval: OPEN_RETRY,
            limit: None,
        }),
        // Another process holds the store's lock: an offline command, or a daemon on its way
        // out (the old unit while this one starts). It passes when that process ends, and
        // the refused attempt is as cheap as a bind, so it is tried as often.
        "STORAGE_FAILURE" if is_lock_held(&error.message) => Some(Hold {
            key: "store lock held",
            interval: BIND_RETRY,
            limit: None,
        }),
        _ => None,
    }
}

/// Why one open attempt did not produce a store.
enum Refusal {
    /// Free space is below what the open and the WAL replay need.
    Space(String),
    /// The open itself was refused.
    Open(Box<dyn Error>),
    /// A failure before the open that no wait clears (an unreadable data directory).
    Fatal(Box<dyn Error>),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Space(text) => formatter.write_str(text),
            Self::Open(error) | Self::Fatal(error) => error.fmt(formatter),
        }
    }
}

/// Open the store, waiting while the filesystem lacks the space the open and a left WAL's
/// replay need and while the open is refused for space or for a pending upgrade's write
/// allowance.
///
/// Free space is measured against [`ServerConfig::open_floor`] before every attempt, so a
/// refused open that left more WAL is waited out with the larger floor. After a refused open the
/// storage limits are read from `config_path` again before the next attempt: an operator who
/// raised `disk_budget` for a pending upgrade is noticed without a restart. A file that cannot
/// be read keeps the limits the start used and is journaled.
///
/// # Errors
/// A deterministic refusal of the open, or a failure to size the replay.
pub async fn open_store(
    interrupt: &mut (impl std::future::Future<Output = Result<(), Box<dyn std::error::Error>>> + Unpin),
    config: &mut ServerConfig,
    config_path: &Path,
) -> Result<Wait<sparrow_core::Store>, Box<dyn Error>> {
    let mut refused_open = false;
    let mut reload_failure = None::<String>;
    let outcome = until(
        interrupt,
        "open the store",
        async || {
            if std::mem::take(&mut refused_open) {
                match config.reload_storage_limits(config_path) {
                    Ok(Some(change)) => eprintln!("sparrowd: {change}"),
                    Ok(None) => reload_failure = None,
                    Err(error) => {
                        let text = error.to_string();
                        if reload_failure.as_ref() != Some(&text) {
                            eprintln!(
                                "sparrowd: the configuration {} cannot be read again, so the storage limits of the start stay: {text}",
                                config_path.display()
                            );
                            reload_failure = Some(text);
                        }
                    }
                }
            }
            let floor = config
                .open_floor()
                .map_err(|error| Refusal::Fatal(error.into()))?;
            if let Some(shortfall) = floor
                .shortfall()
                .map_err(|error| Refusal::Fatal(error.into()))?
            {
                return Err(Refusal::Space(shortfall));
            }
            config.open_store().map_err(|error| {
                refused_open = true;
                Refusal::Open(error)
            })
        },
        |refusal| match refusal {
            Refusal::Space(_) => Some(Hold {
                key: "free space",
                interval: SPACE_RECHECK,
                limit: None,
            }),
            Refusal::Open(error) => open_hold(error.as_ref()),
            Refusal::Fatal(_) => None,
        },
    )
    .await;
    match outcome {
        Ok(wait) => Ok(wait),
        Err(Refusal::Space(text)) => Err(text.into()),
        Err(Refusal::Open(error)) => Err(open_failure(error)),
        Err(Refusal::Fatal(error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A shutdown future that never completes, so a wait ends only on its own condition.
    fn idle() -> std::future::Pending<Result<(), Box<dyn std::error::Error>>> {
        std::future::pending()
    }

    fn pressure() -> sparrow_core::Error {
        sparrow_core::Error::new(
            "STORAGE_PRESSURE",
            "owned RDF metadata backfill needs more data-write allowance",
        )
    }

    /// Value: a start that cannot pass (format, identity, lexicon, corruption) must still
    /// fail at once, and one that will pass must wait. Protects: the open's error classes.
    #[test]
    fn an_open_waits_on_space_and_allowance_and_fails_on_everything_deterministic() {
        let wait = |code, message: &str| open_hold(&sparrow_core::Error::new(code, message));
        assert!(wait("STORAGE_PRESSURE", "backfill needs more allowance").is_some());
        assert!(
            wait(
                "STORAGE_FAILURE",
                "IO error: No space left on device: While appending to file: 000007.log"
            )
            .is_some()
        );
        assert!(wait("STORAGE_FAILURE", "IO error: Disk quota exceeded").is_some());
        assert!(
            wait(
                "STORAGE_FAILURE",
                "IO error: lock hold by current process: /var/lib/sparrow/store/LOCK"
            )
            .is_some()
        );
        assert!(
            wait(
                "STORAGE_FAILURE",
                "IO error: While lock file: /var/lib/sparrow/store/LOCK: Resource temporarily unavailable"
            )
            .is_some()
        );
        assert!(wait("STORAGE_FAILURE", "Corruption: bad block in 000009.sst").is_none());
        assert!(wait("UNSUPPORTED", "store format 3 is newer than this image").is_none());
        assert!(wait("INVALID_ARGUMENT", "analyzer fingerprint differs").is_none());
        // An error that is not the typed storage error is not recognised as passing.
        assert!(open_hold(&io::Error::other("No space left on device")).is_none());
    }

    /// Value: only a start failure named as deterministic ends with the status the unit does
    /// not restart; a transient or unclassified one keeps the ordinary failure status and is
    /// restarted (#446). Protects: the class of each producer's errors.
    #[test]
    fn only_named_deterministic_refusals_are_permanent() {
        use io::ErrorKind::*;
        let core = |code| -> Box<dyn Error> { Box::new(sparrow_core::Error::new(code, "x")) };
        let table: Vec<(&str, Box<dyn Error>, bool)> = vec![
            ("format mismatch", open_failure(core("UNSUPPORTED")), true),
            ("another store", open_failure(core("STORE_MISMATCH")), true),
            ("absent store", open_failure(core("NOT_FOUND")), false),
            (
                "identity, analyzer, lexicon, fence",
                open_failure(core("INVALID_ARGUMENT")),
                true,
            ),
            (
                "corruption or I/O at open",
                open_failure(core("STORAGE_FAILURE")),
                false,
            ),
            (
                "descriptor limit at open",
                open_failure(core("RESOURCE_LIMIT")),
                false,
            ),
            (
                "open not typed as a store error",
                open_failure("x".into()),
                false,
            ),
            (
                "address not yet on the host",
                bind_failure(io::Error::from(AddrNotAvailable)),
                false,
            ),
            (
                "name is not a socket",
                bind_failure(io::Error::from(AlreadyExists)),
                true,
            ),
            (
                "ingest directory refused",
                bind_failure(io::Error::from(InvalidInput)),
                true,
            ),
            (
                "ingest socket mode refused",
                bind_failure(io::Error::from(InvalidData)),
                true,
            ),
            (
                "bind denied",
                bind_failure(io::Error::from(PermissionDenied)),
                true,
            ),
            (
                "descriptors exhausted",
                bind_failure(io::Error::from(io::ErrorKind::Other)),
                false,
            ),
            (
                "interrupted",
                bind_failure(io::Error::from(Interrupted)),
                false,
            ),
            (
                "configuration unparsable",
                config_failure("bad key".into()),
                true,
            ),
            (
                "configuration file missing",
                config_failure(Box::new(io::Error::from(NotFound))),
                true,
            ),
            (
                "configuration read hit an I/O error",
                config_failure(Box::new(io::Error::from(io::ErrorKind::Other))),
                false,
            ),
            (
                "an I/O error is not named as deterministic",
                consume_start_failure(crate::consumption::Error::Io(io::Error::from(NotFound))),
                false,
            ),
            (
                "watch state contradicts",
                consume_start_failure(crate::consumption::Error::State("x")),
                true,
            ),
            (
                "watch catalog format",
                consume_start_failure(crate::consumption::Error::Storage(
                    sparrow_core::Error::new("UNSUPPORTED", "x"),
                )),
                true,
            ),
            (
                "catalog I/O",
                consume_start_failure(crate::consumption::Error::Storage(
                    sparrow_core::Error::new("STORAGE_FAILURE", "x"),
                )),
                false,
            ),
            (
                "transient read of a root",
                consume_start_failure(crate::consumption::Error::Io(io::Error::from(
                    io::ErrorKind::Other,
                ))),
                false,
            ),
        ];
        for (name, error, expected) in table {
            assert_eq!(is_permanent(error.as_ref()), expected, "{name}");
        }
    }

    /// Value: a port or socket name held by a departing owner spent the start limit (#446).
    /// Protects: held and unanswered names wait; a permission or a non-socket name does not.
    #[test]
    fn a_held_name_waits_and_a_refused_name_fails() {
        for kind in [
            io::ErrorKind::AddrInUse,
            io::ErrorKind::TimedOut,
            io::ErrorKind::WouldBlock,
        ] {
            assert!(bind_hold(&io::Error::from(kind)).is_some());
        }
        for kind in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::AlreadyExists,
            io::ErrorKind::AddrNotAvailable,
        ] {
            assert!(bind_hold(&io::Error::from(kind)).is_none());
        }
    }

    /// Value: a pending upgrade's refused open exited the daemon. Protects: the wait retries
    /// the refused attempt and proceeds, with the store the attempt that passed returns.
    #[tokio::test(start_paused = true)]
    async fn a_refused_open_is_retried_until_it_passes() {
        let mut interrupt = idle();
        let mut refusals = 3;
        let outcome = until(
            &mut interrupt,
            "open the store",
            async || {
                if refusals > 0 {
                    refusals -= 1;
                    return Err(pressure());
                }
                Ok(7)
            },
            |error| open_hold(error),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, Wait::Ready(7)));
        assert_eq!(refusals, 0);
    }

    /// Value: deterministic configuration errors must not become waits. Protects: the first
    /// unclassified failure returns at once, after one attempt.
    #[tokio::test(start_paused = true)]
    async fn a_deterministic_failure_returns_after_one_attempt() {
        let mut interrupt = idle();
        let mut attempts = 0;
        let error = until(
            &mut interrupt,
            "open the store",
            async || {
                attempts += 1;
                Err::<(), _>(sparrow_core::Error::new(
                    "UNSUPPORTED",
                    "newer store format",
                ))
            },
            |error| open_hold(error),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED");
        assert_eq!(attempts, 1);
    }

    /// Value: a port held by a departing owner must wait for it (#446). Protects: a real
    /// bind of a held address returns the listener once the holder lets go.
    #[tokio::test(start_paused = true)]
    async fn a_held_tcp_port_is_bound_when_its_holder_leaves() {
        let mut interrupt = idle();
        let holder = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = holder.local_addr().unwrap();
        let waiting = until(
            &mut interrupt,
            "bind the public TCP address",
            async || tokio::net::TcpListener::bind(address).await,
            bind_hold,
        );
        let leaving = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(holder);
        };
        let (outcome, ()) = tokio::join!(waiting, leaving);
        let Wait::Ready(listener) = outcome.unwrap() else {
            panic!("the wait was interrupted");
        };
        assert_eq!(listener.local_addr().unwrap(), address);
    }

    /// The attempt a local endpoint makes: a bind of `path`, with the holder named on refusal.
    async fn bind_socket(path: &Path) -> io::Result<std::os::unix::net::UnixListener> {
        std::os::unix::net::UnixListener::bind(path).map_err(|error| held_path(path, error))
    }

    /// Value: a daemon whose socket another process holds retried for ever, and an operator
    /// had to find the owner by hand. Protects: the start fails once the bound passes, not
    /// before and not long after, and the failure names the holder's process ID and command.
    #[tokio::test(start_paused = true)]
    async fn a_held_socket_ends_the_start_at_the_bound_and_names_the_holder() {
        let mut interrupt = idle();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("held.sock");
        let _holder = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let begun = Instant::now();
        let error = until(
            &mut interrupt,
            "bind the local endpoint",
            async || bind_socket(&path).await,
            bind_hold,
        )
        .await
        .unwrap_err();
        let waited = begun.elapsed();
        assert!(
            waited >= BIND_LIMIT && waited < BIND_LIMIT + BIND_RETRY,
            "{waited:?}"
        );
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        let text = error.to_string();
        let executable = std::env::current_exe().unwrap();
        let name = executable.file_name().unwrap().to_str().unwrap();
        assert!(
            text.contains(&format!("held by process {}", std::process::id())),
            "{text}"
        );
        assert!(text.contains(name), "{text}");
        assert!(text.contains("could not be read"), "{text}");
    }

    /// Value: an owner that leaves in time must not cost the start. Protects: a socket released
    /// inside the bound is bound, and the wait proceeds with the listener.
    #[tokio::test(start_paused = true)]
    async fn a_socket_released_inside_the_bound_is_bound() {
        let mut interrupt = idle();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("released.sock");
        let holder = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let waiting = until(
            &mut interrupt,
            "bind the local endpoint",
            async || bind_socket(&path).await,
            bind_hold,
        );
        let leaving = async {
            tokio::time::sleep(BIND_LIMIT / 2).await;
            drop(holder);
            std::fs::remove_file(&path).unwrap();
        };
        let (outcome, ()) = tokio::join!(waiting, leaving);
        assert!(matches!(outcome.unwrap(), Wait::Ready(_)));
    }

    /// Value: a guessed holder would send an operator after the wrong process. Protects: a name
    /// no socket is bound to, and a name that is not a Unix socket path, say the holder is not
    /// determined, and a failure that is not a held name is left untouched.
    #[test]
    fn an_unfound_holder_is_stated_as_undetermined() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("regular");
        std::fs::write(&file, b"").unwrap();
        let busy = || io::Error::from(io::ErrorKind::AddrInUse);
        let text = held_path(&file, busy()).to_string();
        assert!(text.contains("the holder is not determined"), "{text}");
        assert!(!text.contains("process"), "{text}");
        let text = held_unnamed("the public TCP address 127.0.0.1:1", busy()).to_string();
        assert!(text.contains("the holder is not determined"), "{text}");
        let refused = held_path(&file, io::Error::from(io::ErrorKind::PermissionDenied));
        assert!(refused.get_ref().is_none());
    }

    /// Value: the unit's StatusText and the upgrade gate read the wait through the service
    /// manager's socket. Protects: a status reaches a datagram socket as one `STATUS=` line.
    #[test]
    fn a_status_reaches_the_notification_socket_on_one_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("notify");
        let receiver = UnixDatagram::bind(&path).unwrap();
        send_notification(
            path.as_os_str(),
            &status("waiting to open the store: only 5 bytes\nfree"),
        )
        .unwrap();
        let mut buffer = [0_u8; 256];
        let length = receiver.recv(&mut buffer).unwrap();
        assert_eq!(
            &buffer[..length],
            b"STATUS=waiting to open the store: only 5 bytes free"
        );
        assert!(send_notification(dir.path().join("absent").as_os_str(), "STATUS=x").is_err());
    }

    /// Value: a wait must end promptly on SIGINT so a stop is never blocked by it.
    /// Protects: an interrupt ends a wait whose condition never clears.
    #[tokio::test(start_paused = true)]
    async fn an_interrupt_ends_a_wait_that_never_clears() {
        let shutdown = async {
            tokio::time::sleep(Duration::from_secs(90)).await;
            Ok::<(), Box<dyn std::error::Error>>(())
        };
        let mut interrupt = std::pin::pin!(shutdown);
        let outcome = until(
            &mut interrupt,
            "open the store",
            async || Err::<(), _>(pressure()),
            |error| open_hold(error),
        )
        .await;
        assert!(matches!(outcome.unwrap(), Wait::Interrupted));
    }
}
