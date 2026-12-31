// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Human-readable diagnostics and byte-exact explicit console capture.

mod facade;
mod output;
mod render;
mod stream;
pub use output::ConsoleBlocked;
pub use stream::{ConsoleStream, ConsoleWriter};

use crate::{Delivery, EventKind, ProducerEvent, TracingLayer};
use output::Output;
use std::{
    io::{self, IsTerminal, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};
use tokio::sync::{mpsc, oneshot, watch};

// Each event has already passed the producer's 64 KiB admission bound.
const QUEUE_CAPACITY: usize = 64;

enum Command {
    Event(render::Line),
    Raw(ConsoleStream, Vec<u8>),
    Flush {
        reply: oneshot::Sender<Option<Arc<FenceFailure>>>,
        report_errors: bool,
    },
}

impl Command {
    /// The stream that takes this command's bytes; a flush has none.
    fn stream(&self) -> Option<ConsoleStream> {
        match self {
            Self::Event(_) => Some(ConsoleStream::Stderr),
            Self::Raw(stream, _) => Some(*stream),
            Self::Flush { .. } => None,
        }
    }
}

struct FenceFailure {
    cause: Arc<io::Error>,
    observed: AtomicBool,
}

#[derive(Default)]
struct Counts {
    fence: tokio::sync::Mutex<()>,
    displayed: AtomicU64,
    refused: AtomicU64,
    invalid: AtomicU64,
    errors: AtomicU64,
    queued_stdout: AtomicUsize,
    queued_stderr: AtomicUsize,
}

impl Counts {
    fn queued(&self, stream: ConsoleStream) -> &AtomicUsize {
        match stream {
            ConsoleStream::Stdout => &self.queued_stdout,
            ConsoleStream::Stderr => &self.queued_stderr,
        }
    }
}

/// Cumulative local output counts. Remote receipts and drops are available from `Delivery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleStats {
    /// Formatted events and raw fragments successfully written.
    pub displayed: u64,
    /// Local log observations refused by a full or closed output queue.
    pub refused: u64,
    /// Observations that exceeded capture bounds or had an invalid capture context.
    pub invalid: u64,
    /// Write and flush failures on the local output streams.
    pub write_errors: u64,
}

/// What one local stream is doing now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleStreamState {
    /// When the write that waits on this stream began, while the stream accepts no bytes. `None`
    /// while it accepts bytes, and always for a stream that cannot report it.
    pub blocked_since: Option<Instant>,
    /// Log lines and raw fragments accepted for this stream and not yet written.
    pub queued: usize,
}

/// How a wait on the console's worker ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsoleWait<T> {
    /// The worker did what the caller waited for.
    Complete(T),
    /// The worker waits on a stream that accepts no bytes.
    Blocked(ConsoleBlocked),
}

/// The startup step that prevented an automatically configured console from installing.
#[derive(Debug)]
pub enum ConsoleInitError {
    /// Reading or validating the selected producer configuration failed.
    Configuration(crate::ConfigError),
    /// Starting the configured delivery worker failed.
    Delivery(crate::Error),
    /// Starting local output or installing its global subscriber failed.
    Console(io::Error),
}

impl std::fmt::Display for ConsoleInitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configuration(error) => write!(f, "{error}"),
            Self::Delivery(error) => write!(f, "starting producer delivery: {error}"),
            Self::Console(error) => write!(f, "installing the console: {error}"),
        }
    }
}

impl std::error::Error for ConsoleInitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Configuration(error) => Some(error),
            Self::Delivery(error) => Some(error),
            Self::Console(error) => Some(error),
        }
    }
}

/// A bounded, off-thread console with an optional structured delivery destination.
///
/// `start(None)` and `install(None)` select local display directly and skip
/// configuration discovery. Attach `layer()` to the application's subscriber. Use `flush().await` before exiting
/// a short-lived process to wait for already admitted local output.
#[derive(Clone)]
pub struct Console {
    pub(super) slots: Arc<AtomicUsize>,
    tx: mpsc::Sender<Command>,
    counts: Arc<Counts>,
    blocked: watch::Receiver<Option<ConsoleBlocked>>,
    delivery: Option<Delivery>,
}

impl Console {
    /// Install local tracing and attach delivery when [`crate::DeliveryConfig::discover`]
    /// selects a destination. Use [`Self::delivery`] for local spool or remote barriers.
    ///
    /// Logging is never a hard dependency: a spool held by another process is replaced by this
    /// process's own spool, and any other delivery start failure leaves the console local-only
    /// with one warning on stderr. Only a malformed configuration fails installation.
    pub async fn install_auto(source: impl Into<String>) -> Result<Self, ConsoleInitError> {
        let delivery = match crate::DeliveryConfig::discover(source)
            .await
            .map_err(ConsoleInitError::Configuration)?
        {
            None => {
                eprintln!("{}", absent_socket_notice());
                None
            }
            Some(config) => start_or_local(config).await,
        };
        Self::install(delivery).map_err(ConsoleInitError::Console)
    }

    /// Start local display and install its tracing subscriber for this application.
    /// Returns `AlreadyExists` when another global subscriber owns tracing. Applications
    /// composing multiple layers can use `start` and `layer` instead.
    pub fn install(delivery: Option<Delivery>) -> io::Result<Self> {
        use tracing_subscriber::prelude::*;
        let console = Self::start(delivery)?;
        let subscriber = tracing_subscriber::registry().with(console.layer());
        tracing::subscriber::set_global_default(subscriber)
            .map_err(|error| io::Error::new(io::ErrorKind::AlreadyExists, error))?;
        // A spool can recover, or fail to, before this subscriber exists to hear the report.
        if let Some(delivery) = &console.delivery {
            delivery.report_recovery();
        }
        Ok(console)
    }

    /// Start the console with the process's stdout and stderr. On a terminal, a log line starts
    /// with the time of day and is styled; a nonempty `NO_COLOR` environment variable disables
    /// the styling. On a redirected stderr it starts with date and time and is plain. Both are
    /// in UTC.
    pub fn start(delivery: Option<Delivery>) -> io::Result<Self> {
        let stderr = io::stderr();
        let terminal = stderr.is_terminal();
        let form = render::Form {
            color: terminal && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty()),
            dated: !terminal,
        };
        Self::with_form(
            delivery,
            Output::descriptor(ConsoleStream::Stdout, io::stdout()),
            Output::descriptor(ConsoleStream::Stderr, stderr),
            form,
        )
    }

    /// Supply the local destinations and select styling explicitly. Normal log events go to
    /// stderr; explicit writers and pipes send their original bytes to the matching stream.
    /// With `color`, a log line has the form for a terminal; without it, the form for a file,
    /// which starts with date and time. A supplied writer cannot report that it accepts no bytes,
    /// so [`Self::stream_state`] never shows it as blocked.
    pub fn with_writers(
        delivery: Option<Delivery>,
        stdout: impl Write + Send + 'static,
        stderr: impl Write + Send + 'static,
        color: bool,
    ) -> io::Result<Self> {
        let dated = !color;
        Self::with_form(
            delivery,
            Output::opaque(ConsoleStream::Stdout, stdout),
            Output::opaque(ConsoleStream::Stderr, stderr),
            render::Form { color, dated },
        )
    }

    fn with_form(
        delivery: Option<Delivery>,
        stdout: Output<impl Write + Send + 'static>,
        stderr: Output<impl Write + Send + 'static>,
        form: render::Form,
    ) -> io::Result<Self> {
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let counts = Arc::new(Counts::default());
        let worker_counts = counts.clone();
        let (report, blocked) = watch::channel(None);
        std::thread::Builder::new()
            .name("sparrow-console".into())
            .spawn(move || run(stdout, stderr, form, rx, &worker_counts, &report))?;
        Ok(Self {
            tx,
            counts,
            blocked,
            delivery,
            slots: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Capture logs and span context through a subscriber owned by the application. The layer
    /// delivers events only; [`TracingLayer::with_span_records`] adds the span records.
    #[must_use]
    pub fn layer(&self) -> TracingLayer {
        TracingLayer::with_console(self.clone())
    }

    /// The structured producer attached to this console, when configured.
    #[must_use]
    pub fn delivery(&self) -> Option<&Delivery> {
        self.delivery.as_ref()
    }

    /// Inspect cumulative local output outcomes, including overload and capture refusals.
    #[must_use]
    pub fn stats(&self) -> ConsoleStats {
        ConsoleStats {
            displayed: self.counts.displayed.load(Ordering::Relaxed),
            refused: self.counts.refused.load(Ordering::Relaxed),
            invalid: self.counts.invalid.load(Ordering::Relaxed),
            write_errors: self.counts.errors.load(Ordering::Relaxed),
        }
    }

    /// Whether `stream` accepts bytes now, and how much waits for it. The process's own stdout and
    /// stderr report this when they are a pipe, a socket or a terminal. A regular file always
    /// accepts bytes. The answer is what the stream itself reports: a full pipe is blocked until
    /// its reader takes bytes, even when the reader is only slow, and `blocked_since` starts again
    /// at each wait.
    #[must_use]
    pub fn stream_state(&self, stream: ConsoleStream) -> ConsoleStreamState {
        ConsoleStreamState {
            blocked_since: self
                .blocked
                .borrow()
                .filter(|blocked| blocked.stream == stream)
                .map(|blocked| blocked.since),
            queued: self.counts.queued(stream).load(Ordering::Relaxed),
        }
    }

    /// Send `command` and count it for its stream until the worker has written it.
    fn enqueue(&self, slot: mpsc::Permit<'_, Command>, command: Command) {
        if let Some(stream) = command.stream() {
            self.counts.queued(stream).fetch_add(1, Ordering::Relaxed);
        }
        slot.send(command);
    }

    /// Wait for `work`, or until the worker waits on a stream that accepts no bytes.
    async fn unless_blocked<T>(
        &self,
        work: impl Future<Output = io::Result<T>>,
    ) -> io::Result<ConsoleWait<T>> {
        let mut report = self.blocked.clone();
        // Seen before `work` starts, so a repeated flush does not fill the queue with fences.
        let now = *report.borrow();
        if let Some(blocked) = now {
            return Ok(ConsoleWait::Blocked(blocked));
        }
        let blocked = async {
            loop {
                // A stopped worker reports nothing more; `work` then fails with that cause.
                if report.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
                let now = *report.borrow_and_update();
                if let Some(blocked) = now {
                    return blocked;
                }
            }
        };
        tokio::select! {
            biased;
            done = work => done.map(ConsoleWait::Complete),
            blocked = blocked => Ok(ConsoleWait::Blocked(blocked)),
        }
    }

    /// Wait for earlier local writes and flush both streams. Every output error since the
    /// previous acknowledged flush is counted. The first error is returned with its cause.
    pub async fn flush(&self) -> io::Result<ConsoleStats> {
        // Serialize checked fences until the caller observes the reply or cancels.
        let _fence = self.counts.fence.lock().await;
        self.flush_local(true).await
    }

    async fn flush_local(&self, report_errors: bool) -> io::Result<ConsoleStats> {
        let (reply, result) = oneshot::channel();
        self.tx
            .send(Command::Flush {
                reply,
                report_errors,
            })
            .await
            .map_err(|_| worker_closed())?;
        if let Some(failure) = result.await.map_err(|_| worker_closed())? {
            failure.observed.store(true, Ordering::Release);
            return Err(io::Error::new(failure.cause.kind(), failure.cause.clone()));
        }
        Ok(self.stats())
    }

    fn flush_sync(&self, report_errors: bool) -> io::Result<ConsoleStats> {
        // A blocking writer cannot wait on an async fence owned by an unpolled future on
        // the same executor. The process logger drains without acknowledging failures.
        let _fence = if report_errors {
            Some(self.counts.fence.try_lock().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "another Sparrow console flush is active",
                )
            })?)
        } else {
            None
        };
        wait_sync(self.flush_local(report_errors))
    }

    pub(super) fn capture_failed(&self) {
        self.counts.invalid.fetch_add(1, Ordering::Relaxed);
        if let Some(delivery) = &self.delivery {
            delivery.capture_failed();
        }
    }

    pub(super) fn emit(&self, mut event: ProducerEvent) {
        if event.kind == EventKind::Log {
            match self.tx.try_reserve() {
                Ok(slot) => {
                    let line = render::Line::capture(&mut event, self.delivery.is_some());
                    self.enqueue(slot, Command::Event(line));
                }
                Err(_) => {
                    self.counts.refused.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if let Some(remote) = &self.delivery {
            remote.observe(event);
        }
    }
}

#[cfg(test)]
mod tests;

/// Run `work` to its end from a synchronous caller.
fn wait_sync<T: Send>(work: impl Future<Output = io::Result<T>> + Send) -> io::Result<T> {
    // Tokio's channels stop waking a task that has spent its budget until it yields, and a
    // synchronous wait inside a task never yields.
    let work = tokio::task::unconstrained(work);
    // A std::io::Write or log::Log caller can itself be running a futures LocalPool,
    // which forbids nested block_on. Only an explicit synchronous wait needs this.
    if let Ok(guard) = futures::executor::enter() {
        drop(guard);
        return futures::executor::block_on(work);
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("sparrow-console-flush".into())
            .spawn_scoped(scope, || futures::executor::block_on(work))?
            .join()
            .map_err(|_| io::Error::other("Sparrow console flush thread panicked"))?
    })
}

fn worker_closed() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "Sparrow console output worker stopped",
    )
}

fn run(
    mut stdout: Output<impl Write>,
    mut stderr: Output<impl Write>,
    form: render::Form,
    mut rx: mpsc::Receiver<Command>,
    counts: &Counts,
    blocked: &watch::Sender<Option<ConsoleBlocked>>,
) {
    let mut buffer = Vec::new();
    let mut first_error = None;
    let mut offered: Option<Arc<FenceFailure>> = None;
    while let Some(command) = rx.blocking_recv() {
        let stream = command.stream();
        let result = match command {
            Command::Event(event) => {
                buffer.clear();
                render::line(&mut buffer, &event, form)
                    .and_then(|()| stderr.write_all(&buffer, blocked))
            }
            Command::Raw(ConsoleStream::Stdout, data) => raw(&mut stdout, &data, blocked),
            Command::Raw(ConsoleStream::Stderr, data) => raw(&mut stderr, &data, blocked),
            Command::Flush {
                reply,
                report_errors,
            } => {
                for result in [stdout.flush(), stderr.flush()] {
                    if let Err(error) = result {
                        counts.errors.fetch_add(1, Ordering::Relaxed);
                        first_error.get_or_insert(error);
                    }
                }
                // The log facade has no return channel for output errors. Keep those for a
                // checked fence even when an intervening log::Log::flush drains the output.
                if report_errors {
                    let current = first_error.take();
                    if offered
                        .as_ref()
                        .is_none_or(|e| e.observed.load(Ordering::Acquire))
                    {
                        offered = current.map(|cause| {
                            Arc::new(FenceFailure {
                                cause: Arc::new(cause),
                                observed: AtomicBool::new(false),
                            })
                        });
                    }
                }
                // Keep the first unobserved failure even when a cancelled future received
                // its reply into the oneshot buffer and never polled that buffer.
                let _ = reply.send(if report_errors { offered.clone() } else { None });
                continue;
            }
        };
        if let Some(stream) = stream {
            counts.queued(stream).fetch_sub(1, Ordering::Relaxed);
        }
        match result {
            Ok(()) => {
                counts.displayed.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                counts.errors.fetch_add(1, Ordering::Relaxed);
                first_error.get_or_insert(error);
            }
        }
    }
}

/// Write the original bytes of an explicit writer or a pipe.
fn raw(
    output: &mut Output<impl Write>,
    data: &[u8],
    blocked: &watch::Sender<Option<ConsoleBlocked>>,
) -> io::Result<()> {
    output.write_all(data, blocked)?;
    // The process stdout is line-buffered. A child may wait for a reply to
    // a prompt that has no newline.
    if data.ends_with(b"\n") {
        Ok(())
    } else {
        output.flush()
    }
}

/// The one stderr line `install_auto` writes on a host without the ingest socket's directory.
/// Discovery runs once, so the process stays local-only for its whole life.
fn absent_socket_notice() -> String {
    format!(
        "sparrow-client: no directory for the ingest socket {}, so Sparrow is not installed here; events stay local for this process",
        crate::producer_config::LOCAL_INGEST_SOCKET
    )
}

/// Start delivery for one process. A source whose spool another process holds first takes over an
/// unheld `<spool>.<pid>` left by an exited process, so the number of such directories is bounded
/// by concurrent starts rather than by starts over time. Only when none is free does it create its
/// own spool, named by its process id, so no record is lost. Any other start failure returns
/// `None` after one warning, and the process runs local-only.
async fn start_or_local(config: crate::DeliveryConfig) -> Option<Delivery> {
    let cause = match Delivery::start_async(config.clone()).await {
        Ok(delivery) => {
            adopt_orphans(&config, None);
            return Some(delivery);
        }
        Err(cause) => cause,
    };
    let contended =
        matches!(&cause, crate::Error::Io(io) if io.kind() == io::ErrorKind::WouldBlock);
    if !contended {
        eprintln!(
            "sparrow-client: delivery disabled for this process ({cause}); events stay local"
        );
        return None;
    }
    let reused = reuse_orphan(&config).await;
    adopt_orphans(&config, reused.as_ref().map(|(dir, _)| dir.as_path()));
    if let Some((_, delivery)) = reused {
        return Some(delivery);
    }
    if let Some(own) = own_spool(config) {
        match Delivery::start_async(own).await {
            Ok(delivery) => return Some(delivery),
            Err(retry) => {
                eprintln!(
                    "sparrow-client: delivery disabled for this process ({retry}); events stay local"
                );
                return None;
            }
        }
    }
    eprintln!("sparrow-client: delivery disabled for this process ({cause}); events stay local");
    None
}

/// Take the first unheld `<spool>.<pid>` beside `config`'s spool as this process's own spool, and
/// return its directory with the started delivery. The start resumes that spool's records and
/// sequence. A candidate another process holds, or one that cannot start, is skipped and named.
async fn reuse_orphan(config: &crate::DeliveryConfig) -> Option<(std::path::PathBuf, Delivery)> {
    let spool = spool_dir(config)?;
    for dir in orphan_spools(&spool) {
        match Delivery::start_async(with_spool_dir(config.clone(), dir.clone())?).await {
            Ok(delivery) => return Some((dir, delivery)),
            Err(crate::Error::Io(io)) if io.kind() == io::ErrorKind::WouldBlock => {}
            Err(cause) => eprintln!(
                "sparrow-client: spool {} not reused: {cause}",
                dir.display()
            ),
        }
    }
    None
}

/// Deliver the spools that exited processes left beside `config`'s spool: `<spool>.<pid>` for a
/// process id that no longer exists, except `skip`, which this process has taken over. For a
/// default spool whose state root moved from the home, the source's spools there follow. Each runs
/// in the background, so no process waits on another's backlog. A spool is removed only when its
/// watermark shows every required sequence durable with nothing dropped or quarantined; any other
/// outcome keeps it and names it on stderr.
fn adopt_orphans(config: &crate::DeliveryConfig, skip: Option<&std::path::Path>) {
    let Some(spool) = spool_dir(config) else {
        return;
    };
    // The spool this process took over is not an orphan to drain; every other orphan is drained
    // through the bounded runner.
    let mut dirs: Vec<_> = orphan_spools(&spool)
        .into_iter()
        .filter(|dir| skip != Some(dir.as_path()))
        .collect();
    // Said before the drains, because a short process can exit before one of them reports.
    if !dirs.is_empty() {
        eprintln!(
            "sparrow-client: {} spool(s) left by exited processes beside {}; trying to deliver them",
            dirs.len(),
            spool.display()
        );
    }
    if let Some(former) = former_spool(
        &spool,
        crate::quarantine::state_directory(),
        crate::quarantine::former_state_directory(),
    ) {
        let left = spools_left_at(&former);
        if !left.is_empty() {
            eprintln!(
                "sparrow-client: {} spool(s) left at the former default {}; trying to deliver them",
                left.len(),
                former.display()
            );
        }
        dirs.extend(left);
    }
    if dirs.is_empty() {
        return;
    }
    let endpoint = config.endpoint.clone();
    let expect = config.expect.clone();
    let limit = config.max_concurrent_adoptions;
    tokio::spawn(async move {
        for (dir, outcome) in adopt_dirs(endpoint, expect, dirs, limit).await {
            report_adoption(&dir, outcome);
        }
    });
}

/// Where the default spool `spool` under `root` was while the state root was `former`. `None` for
/// a spool the configuration placed, or when the root did not move.
fn former_spool(
    spool: &std::path::Path,
    root: Option<std::path::PathBuf>,
    former: Option<std::path::PathBuf>,
) -> Option<std::path::PathBuf> {
    if spool.parent()? != root?.join("spool") {
        return None;
    }
    Some(former?.join("spool").join(spool.file_name()?))
}

/// The unheld spools at `spool`: the directory itself and every orphaned `<spool>.<pid>`.
fn spools_left_at(spool: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut dirs = orphan_spools(spool);
    if is_orphan(spool) {
        dirs.push(spool.to_owned());
    }
    dirs
}

/// Drain every orphaned `<spool>.<pid>` beside `spool` to `endpoint`, with at most
/// [`DEFAULT_MAX_CONCURRENT_ADOPTIONS`] drains in flight, and return one outcome per orphan in the order
/// the directories were found. A spool is removed only when its watermark confirms every required
/// sequence, or when its producer exited before it could accept a record; any other outcome keeps
/// the directory, and the caller decides what to report. A spool
/// of a replaced store moves to the store that answers. This function takes no expectation: a
/// caller whose own delivery sets [`DeliveryConfig::expect`](crate::DeliveryConfig::expect) checks
/// the endpoint first, or its orphans can go to a store that its delivery refuses.
///
/// # Errors
/// Each outcome carries its own drain's error. A failure in one drain does not stop the others.
pub async fn adopt_orphaned_spools(
    endpoint: crate::Endpoint,
    spool: impl Into<std::path::PathBuf>,
) -> Vec<(std::path::PathBuf, Result<SpoolAdoption, crate::FlushError>)> {
    adopt_dirs(
        endpoint,
        None,
        orphan_spools(&spool.into()),
        crate::delivery::DEFAULT_MAX_CONCURRENT_ADOPTIONS,
    )
    .await
}

/// Drain `dirs` through the bounded runner and return each directory with its outcome.
async fn adopt_dirs(
    endpoint: crate::Endpoint,
    expect: Option<crate::Expect>,
    dirs: Vec<std::path::PathBuf>,
    limit: usize,
) -> Vec<(std::path::PathBuf, Result<SpoolAdoption, crate::FlushError>)> {
    run_bounded(dirs, limit, move |dir| {
        let (endpoint, expect) = (endpoint.clone(), expect.clone());
        async move {
            let outcome = adopt_one(endpoint, expect, dir.clone()).await;
            (dir, outcome)
        }
    })
    .await
}

/// Run `work` on each item with at most `limit` in flight, and return each result in input order.
/// A permit is taken before each item starts, so the number running never exceeds `limit`.
async fn run_bounded<T, R, F, Fut>(items: Vec<T>, limit: usize, work: F) -> Vec<R>
where
    T: Send + 'static,
    R: Send + 'static,
    F: Fn(T) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = R> + Send + 'static,
{
    let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(limit));
    let mut handles = Vec::with_capacity(items.len());
    for item in items {
        let permit = slots
            .clone()
            .acquire_owned()
            .await
            .expect("the adoption semaphore is never closed");
        let work = work.clone();
        handles.push(tokio::spawn(async move {
            let result = work(item).await;
            drop(permit);
            result
        }));
    }
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(
            handle
                .await
                .unwrap_or_else(|cause| std::panic::resume_unwind(cause.into_panic())),
        );
    }
    results
}

/// The `<spool>.<pid>` directories beside `spool` that no live process holds. The owner of a spool
/// holds its `LOCK` for as long as it runs, and the kernel releases that lock when the owner exits,
/// so the lock, not the process id in the name, decides. A reused process id therefore cannot keep
/// an orphan, and a live owner whose id is reused cannot lose its spool.
fn orphan_spools(spool: &std::path::Path) -> Vec<std::path::PathBuf> {
    let (Some(parent), Some(base)) = (spool.parent(), spool.file_name()) else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(parent) else {
        return Vec::new();
    };
    let base = base.to_string_lossy().into_owned();
    entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            name.strip_prefix(base.as_str())?
                .strip_prefix('.')?
                .parse::<u32>()
                .ok()?;
            let path = entry.path();
            is_orphan(&path).then_some(path)
        })
        .collect()
}

/// Whether no process holds `dir`'s spool lock. A directory without a `LOCK` file is not a spool.
/// One without a `HEADER` that changed in the last minute can belong to a process that is creating
/// it, and trying the lock could fail that process, so it is not an orphan yet.
fn is_orphan(dir: &std::path::Path) -> bool {
    const CREATION: std::time::Duration = std::time::Duration::from_secs(60);
    let settled = || {
        let changed = std::fs::metadata(dir)?.modified()?;
        Ok::<_, io::Error>(changed.elapsed().is_ok_and(|age| age >= CREATION))
    };
    if !dir.join("HEADER").exists() && !settled().unwrap_or(false) {
        return false;
    }
    let Ok(lock) = std::fs::File::open(dir.join("LOCK")) else {
        return false;
    };
    // The probe's lock is released when `lock` drops, before drain_spool takes it again.
    lock.try_lock().is_ok()
}

/// The outcome of [`adopt_spool`] when the drain itself succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpoolAdoption {
    /// Every required sequence is durable and nothing was dropped or quarantined, so the directory
    /// was removed. A spool whose producer exited before it could accept a record is removed too.
    Removed,
    /// The watermark does not confirm the whole spool, so the directory stays.
    Kept(Box<crate::DeliveryWatermark>),
}

/// Deliver the spool at `dir` to `endpoint` and remove it once its watermark confirms every
/// required sequence. A spool of a replaced store moves to the store that answers, and a batch of
/// uncertain delivery is sent again there. Like [`adopt_orphaned_spools`], it takes no expectation.
/// A spool with a dropped or quarantined record is kept. The drain holds the spool's lock, so a
/// concurrent adoption fails rather than delivering the same records twice.
///
/// # Errors
/// The spool cannot be opened or drained, or its directory cannot be removed after confirmation.
/// A spool that another process took over after the drain stays, and is an error too.
pub async fn adopt_spool(
    endpoint: crate::Endpoint,
    dir: impl Into<std::path::PathBuf>,
) -> Result<SpoolAdoption, crate::FlushError> {
    adopt_one(endpoint, None, dir.into()).await
}

/// [`adopt_spool`], with nothing sent to a store that `expect` refuses.
async fn adopt_one(
    endpoint: crate::Endpoint,
    expect: Option<crate::Expect>,
    dir: std::path::PathBuf,
) -> Result<SpoolAdoption, crate::FlushError> {
    const ADOPTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
    let unstarted = dir.clone();
    if on_spool(move || crate::spool::Log::discard_unstarted(&unstarted)).await? {
        return Ok(SpoolAdoption::Removed);
    }
    let watermark = Delivery::adopt(endpoint, dir.clone(), expect, ADOPTION_TIMEOUT).await?;
    if watermark.durable_sequence >= watermark.required_sequence
        && watermark.dropped_before_fence == 0
        && watermark.quarantined_before_fence == 0
    {
        let spool = crate::SpoolConfig::new(dir);
        on_spool(move || crate::spool::Log::retire(&spool)).await?;
        Ok(SpoolAdoption::Removed)
    } else {
        Ok(SpoolAdoption::Kept(Box::new(watermark)))
    }
}

/// Run file work on a spool off the async threads.
async fn on_spool<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, crate::Error> + Send + 'static,
) -> Result<T, crate::FlushError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(std::io::Error::other)
        .map_err(crate::Error::from)
        .and_then(|done| done)
        .map_err(|cause| crate::FlushError::Delivery(std::sync::Arc::new(cause)))
}

/// Name on stderr what an adoption left behind. A removed spool is silent.
fn report_adoption(dir: &std::path::Path, outcome: Result<SpoolAdoption, crate::FlushError>) {
    match outcome {
        Ok(SpoolAdoption::Removed) => {}
        Ok(SpoolAdoption::Kept(watermark)) => eprintln!(
            "sparrow-client: spool {} kept: durable sequence {} of {} required, dropped {}, quarantined {}",
            dir.display(),
            watermark.durable_sequence,
            watermark.required_sequence,
            watermark.dropped_before_fence,
            watermark.quarantined_before_fence,
        ),
        Err(cause) => {
            let reason = match &cause {
                crate::FlushError::TimedOut(stats) => stats
                    .held
                    .as_ref()
                    .or(stats.last_transient_failure.as_ref()),
                _ => None,
            };
            let reason = reason.map_or_else(String::new, |reason| format!(" ({reason})"));
            eprintln!(
                "sparrow-client: spool {} not adopted: {cause}{reason}",
                dir.display()
            );
        }
    }
}

/// The spool directory of a mode that has one.
fn spool_dir(config: &crate::DeliveryConfig) -> Option<std::path::PathBuf> {
    match &config.mode {
        crate::DeliveryMode::LosslessConfirmed(spool)
        | crate::DeliveryMode::LossySpooled(spool) => Some(spool.dir.clone()),
        crate::DeliveryMode::LossyAspirational | crate::DeliveryMode::LossyMemory => None,
    }
}

/// The configuration with its spool directory replaced by `dir`, or `None` for a mode without a spool.
fn with_spool_dir(
    mut config: crate::DeliveryConfig,
    dir: std::path::PathBuf,
) -> Option<crate::DeliveryConfig> {
    let spool = match &mut config.mode {
        crate::DeliveryMode::LosslessConfirmed(spool)
        | crate::DeliveryMode::LossySpooled(spool) => spool,
        crate::DeliveryMode::LossyAspirational | crate::DeliveryMode::LossyMemory => return None,
    };
    spool.dir = dir;
    Some(config)
}

/// The configuration with its spool renamed `<spool>.<pid>` for this process, or `None` for a mode
/// without a spool.
fn own_spool(config: crate::DeliveryConfig) -> Option<crate::DeliveryConfig> {
    let dir = spool_dir(&config)?;
    let mut name = dir.file_name().unwrap_or_default().to_owned();
    name.push(format!(".{}", std::process::id()));
    with_spool_dir(config, dir.with_file_name(name))
}

#[cfg(test)]
mod adoption_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn spool_with_lock(path: &std::path::Path, held: bool) -> Option<std::fs::File> {
        std::fs::create_dir(path).unwrap();
        // A spool directory must be private, so the fixture creates it as the delivery would.
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        let lock = std::fs::File::create(path.join("LOCK")).unwrap();
        settle(path);
        held.then(|| {
            lock.lock().unwrap();
            lock
        })
    }

    /// Date the directory's last change before the time a creation can take.
    fn settle(path: &std::path::Path) {
        std::fs::File::open(path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH)
            .unwrap();
    }

    #[test]
    fn only_unheld_spools_beside_the_base_are_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("spool");
        std::fs::create_dir(&base).unwrap();
        let _live_held = spool_with_lock(&dir.path().join("spool.4000001"), true);
        let _orphan = spool_with_lock(&dir.path().join("spool.4000002"), false);
        // A spool whose id a live unrelated process now carries is an orphan: only the lock counts.
        let _reused = spool_with_lock(&dir.path().join("spool.1"), false);
        let _unrelated = spool_with_lock(&dir.path().join("spool-other.4000003"), false);
        // A process can be creating this one: it has no header yet and changed just now.
        let creating = dir.path().join("spool.4000004");
        let _creating = spool_with_lock(&creating, false);
        std::fs::File::open(&creating)
            .unwrap()
            .set_modified(std::time::SystemTime::now())
            .unwrap();
        let mut found = orphan_spools(&base);
        found.sort();
        assert_eq!(
            found,
            vec![dir.path().join("spool.1"), dir.path().join("spool.4000002")]
        );
    }

    /// INVARIANT: a default spool whose root moved finds its own unheld spool and its orphans at
    /// the former root, and no other source's. A spool the configuration placed finds none.
    #[test]
    fn a_moved_default_spool_finds_what_the_source_left_at_the_former_root() {
        let dir = tempfile::tempdir().unwrap();
        let (root, former) = (dir.path().join("unit"), dir.path().join("home"));
        std::fs::create_dir_all(former.join("spool")).unwrap();
        let at = |name: &str| former.join("spool").join(name);
        let _own = spool_with_lock(&at("source"), false);
        let _orphan = spool_with_lock(&at("source.4000001"), false);
        let _running = spool_with_lock(&at("source.4000002"), true);
        let _set_aside = spool_with_lock(&at("source.held"), false);
        let _other = spool_with_lock(&at("other"), false);
        let find = |spool: &std::path::Path, former: Option<&std::path::Path>| {
            former_spool(spool, Some(root.clone()), former.map(Into::into))
        };
        let spool = root.join("spool/source");
        let found = find(&spool, Some(&former)).unwrap();
        let mut left = spools_left_at(&found);
        left.sort();
        assert_eq!(left, vec![at("source"), at("source.4000001")]);
        assert_eq!(find(&spool, None), None);
        assert_eq!(find(&dir.path().join("placed/source"), Some(&former)), None);
    }

    #[tokio::test]
    async fn adoption_never_runs_more_drains_than_its_bound() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let (flight, top, done) = (in_flight.clone(), peak.clone(), finished.clone());
        run_bounded((0..40_u32).collect(), 4, move |_| {
            let (flight, top, done) = (flight.clone(), top.clone(), done.clone());
            async move {
                let now = flight.fetch_add(1, Ordering::SeqCst) + 1;
                top.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                flight.fetch_sub(1, Ordering::SeqCst);
                done.fetch_add(1, Ordering::SeqCst);
            }
        })
        .await;
        assert_eq!(
            finished.load(Ordering::SeqCst),
            40,
            "every orphan is drained"
        );
        assert!(
            peak.load(Ordering::SeqCst) <= 4,
            "no more drains run at once than the bound"
        );
    }

    #[tokio::test]
    async fn a_free_orphan_is_reused_before_a_new_spool_is_created() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("spool");
        let _shared_held = spool_with_lock(&base, true);
        let _orphan = spool_with_lock(&dir.path().join("spool.4000002"), false);
        let endpoint = crate::Endpoint::Unix(dir.path().join("absent.sock"));
        let config = crate::DeliveryConfig::lossy_spooled(
            endpoint,
            "test.source",
            crate::SpoolConfig::new(&base),
        );
        assert!(start_or_local(config).await.is_some());
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                std::ffi::OsString::from("spool"),
                std::ffi::OsString::from("spool.4000002")
            ],
            "a contended start takes the free orphan and creates no new spool directory"
        );
    }

    /// INVARIANT: a spool without a header is removed when it holds no segment, with no daemon
    /// needed. One with a segment can hold records, so it stays and its adoption fails.
    #[tokio::test]
    async fn adoption_removes_a_headerless_spool_only_when_it_holds_no_segment() {
        let dir = tempfile::tempdir().unwrap();
        let unstarted = dir.path().join("spool.4000000");
        let damaged = dir.path().join("spool.4000001");
        let _unstarted = spool_with_lock(&unstarted, false);
        let _damaged = spool_with_lock(&damaged, false);
        std::fs::write(unstarted.join("HEADER.new"), b"partial").unwrap();
        std::fs::write(damaged.join(format!("seg-{:020}", 0)), b"record").unwrap();
        settle(&unstarted);
        settle(&damaged);
        let endpoint = crate::Endpoint::Unix(dir.path().join("absent.sock"));
        let mut outcomes = adopt_orphaned_spools(endpoint, dir.path().join("spool")).await;
        outcomes.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(outcomes.len(), 2, "one outcome per orphan");
        assert!(matches!(outcomes[0].1, Ok(SpoolAdoption::Removed)));
        assert!(!unstarted.exists());
        assert!(outcomes[1].1.is_err());
        assert!(damaged.join(format!("seg-{:020}", 0)).is_file());
    }
}
