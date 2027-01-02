// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Measures the segment store under sustained, paced append.
//!
//! ```text
//! cargo run --locked --release -p sparrow-core --example store_bench -- \
//!     --input PATH --out DIR [--rate RECORDS_PER_SECOND] [--seconds N] \
//!     [--threads N] [--request-records N] [--format LABEL] [--source LABEL] \
//!     [--segment-records N] [--segment-bytes N] [--segment-seconds N] \
//!     [--sync-millis N] [--keep]
//! ```
//!
//! The input is a file of newline-delimited records. A record is one line with its
//! `\n`; a final line with no `\n` is not a complete record and is reported as
//! `unterminated_tail_bytes`. The run appends `--rate` times `--seconds` records
//! (default 10,000 per second for 300 seconds), repeating the sample in order to
//! reach that count. Each repetition keeps the sample's bytes and takes the receipt
//! times of its own time.
//!
//! `--threads` threads (default 8) each send requests of `--request-records` records
//! (default 100). Record `i` of the run is due at `i / rate` seconds after the start,
//! and a request is sent when its first record is due, so the threads together offer
//! the target rate. `--out` names an existing empty directory the store owns for the
//! run. The segment files are removed after a passing run unless `--keep` is given;
//! a failed run leaves them.
//!
//! The run fails, exits nonzero and names each reason when
//!
//! - a request fails,
//! - the achieved rate is below 95 percent of `--rate`,
//! - the syncs exceed the run's seconds divided by the sync interval, plus one, plus
//!   one per closed segment, or
//! - the final segment does not close cleanly.
//!
//! The two syncs `SegmentWriter::create` issues per segment are outside the count.
//! The report is one line of JSON on stdout: the records per second, the longest
//! wait for a receipt, the largest flush, the pages per record, the stored bytes
//! per record, the rolls, the syncs and their time, and the store's counters.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use purrdf_lex::json::{Object, Value};
use sparrow_core::{
    Clock, SegmentSource, SegmentStore, StoreBatch, StoreConfig, StoreShutdown, StoreStats,
    format::Format,
};
use sparrow_test_support::clock::wall_millis;

type BoxError = Box<dyn std::error::Error>;

const USAGE: &str = "usage: store_bench --input PATH --out DIR [--rate N] [--seconds N] [--threads N] \
     [--request-records N] [--format LABEL] [--source LABEL] [--segment-records N] \
     [--segment-bytes N] [--segment-seconds N] [--sync-millis N] [--keep]";
/// The achieved rate must reach this share of the target.
const RATE_PASS_PERCENT: f64 = 95.0;

struct WallClock;

impl Clock for WallClock {
    fn now_ms(&self) -> u64 {
        wall_millis()
    }
}

/// The parsed command line.
struct Args {
    input: PathBuf,
    out: PathBuf,
    rate: u64,
    seconds: u64,
    threads: u64,
    request_records: u64,
    format: Format,
    source: String,
    config: StoreConfig,
    keep: bool,
}

fn number(flag: &str, text: &str) -> Result<u64, BoxError> {
    text.parse()
        .map_err(|error| format!("{flag} needs a non-negative integer: {error}").into())
}

impl Args {
    /// `None` when `--help` was given.
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Option<Self>, BoxError> {
        let (mut input, mut out) = (None, None);
        let mut parsed = Self {
            input: PathBuf::new(),
            out: PathBuf::new(),
            rate: 10_000,
            seconds: 300,
            threads: 8,
            request_records: 100,
            format: Format::Log,
            source: String::from("bench"),
            config: StoreConfig::default(),
            keep: false,
        };
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))
            };
            match flag.as_str() {
                "--help" | "-h" => return Ok(None),
                "--input" => input = Some(PathBuf::from(value()?)),
                "--out" => out = Some(PathBuf::from(value()?)),
                "--rate" => parsed.rate = number(&flag, &value()?)?,
                "--seconds" => parsed.seconds = number(&flag, &value()?)?,
                "--threads" => parsed.threads = number(&flag, &value()?)?,
                "--request-records" => parsed.request_records = number(&flag, &value()?)?,
                "--format" => parsed.format = value()?.parse()?,
                "--source" => parsed.source = value()?,
                "--segment-records" => parsed.config.segment_records = number(&flag, &value()?)?,
                "--segment-bytes" => parsed.config.segment_bytes = number(&flag, &value()?)?,
                "--segment-seconds" => {
                    parsed.config.segment_age = Duration::from_secs(number(&flag, &value()?)?);
                }
                "--sync-millis" => {
                    parsed.config.sync_interval = Duration::from_millis(number(&flag, &value()?)?);
                }
                "--keep" => parsed.keep = true,
                _ => return Err(format!("unknown argument {flag}\n{USAGE}").into()),
            }
        }
        parsed.input = input.ok_or(USAGE)?;
        parsed.out = out.ok_or(USAGE)?;
        if [
            parsed.rate,
            parsed.seconds,
            parsed.threads,
            parsed.request_records,
        ]
        .contains(&0)
        {
            return Err(
                "--rate, --seconds, --threads and --request-records must be positive".into(),
            );
        }
        Ok(Some(parsed))
    }
}

/// The sample: its bytes and the end offset of each complete record.
struct Sample {
    data: Vec<u8>,
    ends: Vec<usize>,
    tail_bytes: usize,
}

impl Sample {
    fn load(path: &Path) -> Result<Self, BoxError> {
        let data =
            fs::read(path).map_err(|error| format!("reading {}: {error}", path.display()))?;
        let ends: Vec<usize> = data
            .iter()
            .enumerate()
            .filter(|(_, byte)| **byte == b'\n')
            .map(|(at, _)| at + 1)
            .collect();
        let last = ends
            .last()
            .copied()
            .ok_or("the input has no complete record")?;
        let tail_bytes = data.len() - last;
        Ok(Self {
            data,
            ends,
            tail_bytes,
        })
    }

    /// The bytes of record `index` of the run, counting the sample again from its
    /// start each time it ends.
    fn record(&self, index: u64) -> Result<&[u8], BoxError> {
        let count = u64::try_from(self.ends.len())?;
        let at = usize::try_from(index % count)?;
        let end = self.ends[at];
        let start = if at == 0 { 0 } else { self.ends[at - 1] };
        Ok(&self.data[start..end])
    }

    /// The batch of records `first` to `first + count` of the run.
    fn batch(
        &self,
        source: &SegmentSource,
        format: Format,
        first: u64,
        count: u64,
    ) -> Result<StoreBatch, BoxError> {
        let (mut bytes, mut ends) = (Vec::new(), Vec::new());
        for index in first..first + count {
            bytes.extend_from_slice(self.record(index)?);
            ends.push(bytes.len());
        }
        Ok(StoreBatch::new(source.clone(), format, bytes, ends))
    }
}

/// What one sender thread saw.
#[derive(Default)]
struct Sent {
    requests: u64,
    records: u64,
    failed: u64,
    first_failure: Option<String>,
    longest_wait: Duration,
}

/// The run's shape, shared by every sender.
struct Plan<'a> {
    sample: &'a Sample,
    source: SegmentSource,
    format: Format,
    rate: u64,
    total: u64,
    threads: u64,
    request_records: u64,
}

/// One sender: requests `thread`, `thread + threads`, … of the run, each sent when
/// its first record is due.
fn send(
    plan: &Plan<'_>,
    store: &SegmentStore,
    begin: Instant,
    thread: u64,
) -> Result<Sent, String> {
    let appender = store.appender();
    let mut sent = Sent::default();
    let mut request = thread;
    loop {
        let first = request * plan.request_records;
        if first >= plan.total {
            return Ok(sent);
        }
        let count = plan.request_records.min(plan.total - first);
        let due = begin + Duration::from_secs_f64(first as f64 / plan.rate as f64);
        thread::sleep(due.saturating_duration_since(Instant::now()));
        let batch = plan
            .sample
            .batch(&plan.source, plan.format, first, count)
            .map_err(|error| error.to_string())?;
        let started = Instant::now();
        let outcome = appender.append(vec![batch]);
        sent.longest_wait = sent.longest_wait.max(started.elapsed());
        match outcome {
            Ok(_) => {
                sent.requests += 1;
                sent.records += count;
            }
            Err(error) => {
                sent.failed += 1;
                sent.first_failure.get_or_insert_with(|| error.to_string());
            }
        }
        request += plan.threads;
    }
}

/// The senders' results together.
fn run_senders(plan: &Plan<'_>, store: &SegmentStore) -> Result<(Sent, Duration), BoxError> {
    let begin = Instant::now();
    let results: Vec<Result<Sent, String>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..plan.threads)
            .map(|thread| scope.spawn(move || send(plan, store, begin, thread)))
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err("a sender thread panicked".to_owned()))
            })
            .collect()
    });
    let elapsed = begin.elapsed();
    let mut total = Sent::default();
    for result in results {
        let sent = result?;
        total.requests += sent.requests;
        total.records += sent.records;
        total.failed += sent.failed;
        total.longest_wait = total.longest_wait.max(sent.longest_wait);
        if total.first_failure.is_none() {
            total.first_failure = sent.first_failure;
        }
    }
    Ok((total, elapsed))
}

/// The segment files of the run: their count and bytes.
fn stored(dir: &Path) -> Result<(u64, u64), BoxError> {
    let (mut files, mut bytes) = (0, 0);
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().ends_with(".gts") {
            files += 1;
            bytes += entry.metadata()?.len();
        }
    }
    Ok((files, bytes))
}

fn seconds(duration: Duration) -> f64 {
    duration.as_secs_f64()
}

fn stats_json(stats: &StoreStats) -> Object {
    Object::new()
        .with("requests", stats.requests)
        .with("records", stats.records)
        .with("bytes", stats.bytes)
        .with("flushes", stats.flushes)
        .with("pages", stats.pages)
        .with("largest_flush_records", stats.largest_flush_records)
        .with(
            "rolls",
            Object::new()
                .with("records", stats.rolls.records)
                .with("bytes", stats.rolls.bytes)
                .with("pages", stats.rolls.pages)
                .with("age", stats.rolls.age)
                .with("exhausted", stats.rolls.exhausted)
                .with("failure", stats.rolls.failure),
        )
        .with("roll_seconds", seconds(stats.roll_time))
        .with("syncs", stats.syncs)
        .with("sync_seconds", seconds(stats.sync_time))
        .with("failed_writes", stats.failed_writes)
        .with("failed_syncs", stats.failed_syncs)
        .with(
            "unknown_durability_records",
            stats.unknown_durability_records,
        )
}

/// The result of one run.
struct Outcome {
    report: Object,
    failures: Vec<String>,
}

fn judge(args: &Args, sent: &Sent, elapsed: Duration, shutdown: &StoreShutdown) -> Outcome {
    let stats = &shutdown.stats;
    let run_seconds = seconds(elapsed);
    let rate = sent.records as f64 / run_seconds;
    let percent = rate / args.rate as f64 * 100.0;
    let rolled = stats.rolls.records
        + stats.rolls.bytes
        + stats.rolls.pages
        + stats.rolls.age
        + stats.rolls.exhausted
        + stats.rolls.failure;
    let final_closed = u64::from(matches!(shutdown.closed, Ok(Some(_)) | Err(_)));
    let interval = seconds(args.config.sync_interval);
    let sync_bound = (run_seconds / interval).floor() as u64 + 1 + rolled + final_closed;
    let mut failures = Vec::new();
    if sent.failed > 0 {
        failures.push(format!(
            "{} requests failed; the first: {}",
            sent.failed,
            sent.first_failure.as_deref().unwrap_or("unknown")
        ));
    }
    if percent < RATE_PASS_PERCENT {
        failures.push(format!(
            "the achieved rate is {rate:.0} records per second, {percent:.1} percent of the \
             target of {}; {RATE_PASS_PERCENT} percent is required",
            args.rate
        ));
    }
    if stats.syncs > sync_bound {
        failures.push(format!(
            "{} syncs exceed the bound of {sync_bound}",
            stats.syncs
        ));
    }
    if let Err(failure) = &shutdown.closed {
        failures.push(format!(
            "the final segment did not close cleanly: {failure}"
        ));
    }
    let report = Object::new()
        .with("mode", "store")
        .with("target_records_per_second", args.rate)
        .with("planned_seconds", args.seconds)
        .with("threads", args.threads)
        .with("request_records", args.request_records)
        .with("run_seconds", run_seconds)
        .with("records_per_second", rate)
        .with("percent_of_target", percent)
        .with("sent_requests", sent.requests)
        .with("sent_records", sent.records)
        .with("failed_requests", sent.failed)
        .with("longest_receipt_wait_seconds", seconds(sent.longest_wait))
        .with("largest_flush_records", stats.largest_flush_records)
        .with(
            "pages_per_record",
            stats.pages as f64 / stats.records.max(1) as f64,
        )
        .with("rolls", rolled)
        .with("syncs", stats.syncs)
        .with("sync_seconds", seconds(stats.sync_time))
        .with("sync_bound", sync_bound)
        .with("stats", stats_json(stats))
        .with("pass", failures.is_empty());
    Outcome { report, failures }
}

fn run(args: &Args) -> Result<Outcome, BoxError> {
    if fs::read_dir(&args.out)
        .map_err(|error| format!("--out {}: {error}", args.out.display()))?
        .next()
        .is_some()
    {
        return Err(format!("--out {} is not an empty directory", args.out.display()).into());
    }
    let sample = Sample::load(&args.input)?;
    let plan = Plan {
        sample: &sample,
        source: SegmentSource::new(&args.source)?,
        format: args.format,
        rate: args.rate,
        total: args.rate * args.seconds,
        threads: args.threads,
        request_records: args.request_records,
    };
    let store = SegmentStore::open(&args.out, args.config, Arc::new(WallClock))?;
    let sent = run_senders(&plan, &store);
    // Close the store whether or not a sender failed, so its files are complete.
    let shutdown = store.shutdown()?;
    let (sent, elapsed) = sent?;
    let (files, stored_bytes) = stored(&args.out)?;
    let mut outcome = judge(args, &sent, elapsed, &shutdown);
    outcome.report.insert(
        "sample",
        Object::new()
            .with("bytes", sample.data.len())
            .with("records", sample.ends.len())
            .with("unterminated_tail_bytes", sample.tail_bytes)
            .with("run_records", plan.total),
    );
    outcome.report.insert("segments", files);
    outcome.report.insert("stored_bytes", stored_bytes);
    outcome.report.insert(
        "stored_bytes_per_record",
        stored_bytes as f64 / sent.records.max(1) as f64,
    );
    if outcome.failures.is_empty() && !args.keep {
        for entry in fs::read_dir(&args.out)? {
            fs::remove_file(entry?.path())?;
        }
    } else {
        outcome
            .report
            .insert("kept", args.out.display().to_string());
    }
    Ok(outcome)
}

fn main() -> Result<(), BoxError> {
    let Some(args) = Args::parse(std::env::args().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    let outcome = run(&args)?;
    println!(
        "{}",
        purrdf_lex::json::write_compact(&Value::from(outcome.report))
    );
    if outcome.failures.is_empty() {
        Ok(())
    } else {
        Err(outcome.failures.join("; ").into())
    }
}
