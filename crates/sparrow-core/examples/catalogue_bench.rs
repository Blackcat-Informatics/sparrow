// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Measures the roll-set catalogue of a segment store and what it spares a read.
//!
//! ```text
//! catalogue_bench build DIR SEGMENTS RECORDS   write SEGMENTS closed segments of RECORDS records
//! catalogue_bench archive DIR                  copy the closed segments to DIR/archive and verify them
//! catalogue_bench retire DIR                   delete the local files whose copies still verify
//! catalogue_bench append DIR                   catalogue them, then read the catalogue again
//! catalogue_bench exhaustive DIR               the questions, answered by reading every segment
//! catalogue_bench catalogue DIR                the questions, answered through the catalogue
//! catalogue_bench sources DIR                  the source listing of one hour, one day and all time
//! catalogue_bench count DIR                    the same counts, from every record of every segment
//! catalogue_bench sparql DIR                   the questions, as SPARQL over the page rows
//! ```
//!
//! Each command is one process, so `peak_kb` (`VmHWM`) belongs to it alone. `read_bytes` is the
//! growth of `rchar` in `/proc/self/io` and `files` the segment files that were read whole. The page
//! cache is not dropped. Each segment covers one hour of receipt times. Nine of ten records are of
//! one source, and one source has records in every tenth segment only. Source times are one day
//! behind the receipt times.
//!
//! After `archive`, every command reads the segments that `retire` deleted from `DIR/archive`, a
//! directory of synthetic segments on the local filesystem. Reads of it, seen for example with
//! `strace -y`, are simulated archive reads: they give files and ranges, and no network traffic.
//!
//! The questions are the records of the rare source in one hour that has them, in one day, and by
//! source time in one hour. The answers of the three ways are printed and must be equal.

use std::{
    borrow::Cow,
    collections::BTreeMap,
    fs,
    io::Cursor,
    ops::{ControlFlow, Range},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use purrdf::{
    PagedQueryLimits, SparqlRequest,
    gts::{SegmentSetIndex, SegmentSource as SetSource, v2::ReadCapacity},
    sparql::{NativeSparqlEngine, QueryOptions},
};
use sparrow_core::{
    Clock, Config, SegmentSource, SegmentStore, StoreBatch, StoreConfig, format::Format,
};

type E = Box<dyn std::error::Error>;

const HOUR: u64 = 3_600_000;
const DAY: u64 = 24 * HOUR;
/// The first receipt time: 2026-01-01T00:00:00Z.
const START: u64 = 1_767_225_600_000;
const RARE: &str = "rare";
const PER_FLUSH: u64 = 1_000;

#[derive(Debug)]
struct Set(AtomicU64);

impl Clock for Set {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

fn status_kb(name: &str) -> Result<u64, E> {
    let text = fs::read_to_string("/proc/self/status")?;
    let row = text.lines().find(|row| row.starts_with(name));
    Ok(row
        .and_then(|row| row.split_whitespace().nth(1))
        .ok_or("no such row")?
        .parse()?)
}

fn read_bytes() -> Result<u64, E> {
    let text = fs::read_to_string("/proc/self/io")?;
    let row = text.lines().find_map(|row| row.strip_prefix("rchar: "));
    Ok(row.ok_or("no rchar")?.parse()?)
}

fn open(dir: &Path, clock: Arc<Set>) -> Result<SegmentStore, E> {
    let config = StoreConfig {
        segment_age: Duration::from_millis(HOUR),
        segment_records: u64::MAX,
        segment_bytes: 1 << 40,
        ..StoreConfig::default()
    };
    let store = SegmentStore::open(&dir.join("segments"), config, clock)?;
    let archive = dir.join("archive");
    if archive.exists() {
        store.read_archive(archive, || Ok(()))?;
    }
    Ok(store)
}

/// One archive pass. With the clock at the first receipt time nothing is expired, so it copies only.
/// With the clock ten years later every segment is expired, so it deletes what it verified before.
fn archive_pass(dir: &Path, now_ms: u64) -> Result<(), E> {
    let archive = dir.join("archive");
    fs::create_dir_all(&archive)?;
    let store = open(dir, Arc::new(Set(AtomicU64::new(now_ms))))?;
    let start = Instant::now();
    let pass = store.archive_pass(&archive)?;
    println!(
        "copied={} adopted={} conflicts={} failures={} retired={} seconds={:.3} peak_kb={}",
        pass.copied,
        pass.adopted,
        pass.conflicts,
        pass.failures.len(),
        pass.retired.len(),
        start.elapsed().as_secs_f64(),
        status_kb("VmHWM:")?
    );
    store.shutdown()?;
    if pass.copied > 0 {
        settle(&gts_files(&archive)?)?;
    }
    Ok(())
}

/// Date the files a minute back, as files that no writer changes any more are.
fn settle(files: &[PathBuf]) -> Result<u64, E> {
    let mut total = 0;
    for file in files {
        let file = fs::File::options().append(true).open(file)?;
        file.set_modified(std::time::SystemTime::now() - Duration::from_secs(60))?;
        total += file.metadata()?.len();
    }
    Ok(total)
}

fn build(dir: &Path, segments: u64, records: u64) -> Result<(), E> {
    fs::create_dir(dir.join("segments"))?;
    let clock = Arc::new(Set(AtomicU64::new(START)));
    let store = open(dir, clock.clone())?;
    let mut state = 1_u64;
    for hour in 0..segments {
        for flush in 0..records.div_ceil(PER_FLUSH) {
            let at = START + hour * HOUR + flush;
            clock.0.store(at, Ordering::Relaxed);
            let mut batches = Vec::new();
            for source in ["main", "other", RARE] {
                let count = match source {
                    "main" => PER_FLUSH * 9 / 10,
                    RARE if hour % 10 != 3 => continue,
                    RARE => 1,
                    _ => PER_FLUSH / 10,
                };
                let (mut bytes, mut ends, mut times) = (Vec::new(), Vec::new(), Vec::new());
                for index in 0..count {
                    let _ =
                        thin_rust_mix::lcg64_next(&mut state, thin_rust_mix::LCG64_MMIX_INCREMENT);
                    bytes.extend_from_slice(
                        format!(
                            "level=info component=worker request={state:016x} item={index} \
                             duration_ms={} message=\"the request was completed\"\n",
                            state % 977
                        )
                        .as_bytes(),
                    );
                    ends.push(bytes.len());
                    times.push(i64::try_from((at - DAY) * 1_000_000 + index)?);
                }
                batches.push(
                    StoreBatch::new(SegmentSource::new(source)?, Format::Log, bytes, ends)
                        .with_source_times(times),
                );
            }
            store.appender().append(batches)?;
        }
    }
    store.shutdown()?;
    let files = segment_files(dir)?;
    let total = settle(&files)?;
    println!("segments={} segment_bytes={total}", files.len());
    Ok(())
}

/// The closed segments in sequence order, each from its local file when there is one.
fn segment_files(dir: &Path) -> Result<Vec<PathBuf>, E> {
    let mut files = gts_files(&dir.join("segments"))?;
    let archive = dir.join("archive");
    if archive.exists() {
        for copy in gts_files(&archive)? {
            if !files
                .iter()
                .any(|file| file.file_name() == copy.file_name())
            {
                files.push(copy);
            }
        }
    }
    files.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    Ok(files)
}

fn gts_files(dir: &Path) -> Result<Vec<PathBuf>, E> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|kind| kind == "gts") {
            files.push(path);
        }
    }
    Ok(files)
}

fn catalogue(dir: &Path, store: &SegmentStore, report: bool) -> Result<(), E> {
    store.keep_catalogue(dir.join("catalogue"))?;
    let before = status_kb("VmHWM:")?;
    let (mut added, mut passes) = (0, 0);
    let start = Instant::now();
    loop {
        let pass = store.catalogue_pass()?;
        added += pass.added;
        passes += 1;
        if !pass.behind {
            break;
        }
    }
    if report {
        println!(
            "passes={passes} added={added} seconds={:.3} peak_kb_before={before} peak_kb={} catalogue_bytes={}",
            start.elapsed().as_secs_f64(),
            status_kb("VmHWM:")?,
            fs::metadata(dir.join("catalogue"))?.len()
        );
    }
    Ok(())
}

/// A question's name, its receipt interval and its source time interval.
type Question = (&'static str, Range<u64>, Option<Range<u64>>);

fn questions() -> [Question; 3] {
    let hour = START + 13 * HOUR;
    [
        ("hour", hour..hour + HOUR, None),
        ("day", START..START + DAY, None),
        (
            "event_hour",
            0..u64::MAX,
            Some(hour - DAY..hour - DAY + HOUR),
        ),
    ]
}

fn ask(store: &SegmentStore, every: bool) -> Result<(), E> {
    for (name, received, events) in questions() {
        let (before, start, mut hits) = (read_bytes()?, Instant::now(), 0_u64);
        let whole = 0..u64::MAX;
        let window = if every {
            (&whole, None)
        } else {
            (&received, events.as_ref())
        };
        store.scan_located(
            None,
            window,
            &store.archive_access(),
            |source| source == RARE,
            || Ok(()),
            |_, record, at| {
                let inside = events.as_ref().is_none_or(|events| {
                    at.is_some_and(|at| events.contains(&(at as u64 / 1_000_000)))
                });
                hits += u64::from(inside && received.contains(&record.received_at_ms));
                ControlFlow::Continue(())
            },
        )?;
        println!(
            "question={name} hits={hits} seconds={:.4} read_bytes={}",
            start.elapsed().as_secs_f64(),
            read_bytes()? - before
        );
    }
    println!("peak_kb={}", status_kb("VmHWM:")?);
    Ok(())
}

/// The intervals a source listing is measured for.
fn intervals() -> [(&'static str, Range<u64>); 3] {
    let [(_, hour, _), (_, day, _), _] = questions();
    [
        ("hour", hour),
        ("day", day),
        ("all", 0..START + 3_650 * DAY),
    ]
}

/// The listing a client asks for, with its pages followed to the end.
fn sources(dir: &Path) -> Result<(), E> {
    let config = sparrow_test_support::storage_config!(Config);
    let mut store = sparrow_core::Store::open(dir.join("database"), config)?;
    store.open_segment_store(&dir.join("segments"), StoreConfig::default())?;
    let segments = store.segment_store().ok_or("no segment store")?;
    if dir.join("archive").exists() {
        segments.read_archive(dir.join("archive"), || Ok(()))?;
    }
    catalogue(dir, segments, false)?;
    println!("catalogued peak_kb={}", status_kb("VmHWM:")?);
    for (name, received) in intervals() {
        let (before, start) = (read_bytes()?, Instant::now());
        let (mut query, mut rows, mut pages) = (sparrow_core::SourceRead::default(), vec![], 0);
        query.selector.received = Some((received.start, received.end));
        query.page_size = 2;
        loop {
            let page = store.source_read(&query, START, &[])?;
            pages += 1;
            let found = page.body.sources.into_iter();
            rows.extend(found.map(|row| (row.source_id, row.retained_records as u64)));
            query.cursor = page.next_cursor;
            if query.cursor.is_none() {
                break;
            }
        }
        println!(
            "listing={name} sources={rows:?} pages={pages} seconds={:.4} read_bytes={} peak_kb={}",
            start.elapsed().as_secs_f64(),
            read_bytes()? - before,
            status_kb("VmHWM:")?
        );
    }
    Ok(())
}

fn count(store: &SegmentStore) -> Result<(), E> {
    for (name, received) in intervals() {
        let (before, start) = (read_bytes()?, Instant::now());
        let mut rows = BTreeMap::<String, u64>::new();
        store.scan_located(
            None,
            (&(0..u64::MAX), None),
            &store.archive_access(),
            |_| true,
            || Ok(()),
            |_, record, _| {
                if received.contains(&record.received_at_ms) {
                    *rows.entry(record.source.to_string()).or_default() += 1;
                }
                ControlFlow::Continue(())
            },
        )?;
        println!(
            "listing={name} sources={:?} seconds={:.4} read_bytes={} peak_kb={}",
            rows.into_iter().collect::<Vec<_>>(),
            start.elapsed().as_secs_f64(),
            read_bytes()? - before,
            status_kb("VmHWM:")?
        );
    }
    Ok(())
}

struct Files {
    paths: Vec<PathBuf>,
    read: Arc<AtomicU64>,
}

impl SetSource for Files {
    fn segment(
        &self,
        ordinal: u64,
    ) -> Result<Cow<'_, [u8]>, Box<dyn std::error::Error + Send + Sync>> {
        self.read.fetch_add(1, Ordering::Relaxed);
        let path = self
            .paths
            .get(usize::try_from(ordinal)?)
            .ok_or("no segment")?;
        Ok(Cow::Owned(fs::read(path)?))
    }
}

fn sparql(dir: &Path) -> Result<(), E> {
    let paths = segment_files(dir)?;
    let saved = dir.join("segment-set");
    if !saved.exists() {
        let start = Instant::now();
        let mut index = SegmentSetIndex::new();
        for path in &paths {
            index.push_segment(&fs::read(path)?, ReadCapacity::default())?;
        }
        let bytes = index.encode()?;
        println!(
            "index_seconds={:.3} index_bytes={} peak_kb={}",
            start.elapsed().as_secs_f64(),
            bytes.len(),
            status_kb("VmHWM:")?
        );
        fs::write(&saved, bytes)?;
        println!("run it again for the questions");
        return Ok(());
    }
    let read = Arc::new(AtomicU64::new(0));
    let files = Files {
        paths,
        read: Arc::clone(&read),
    };
    let set = SegmentSetIndex::open_persisted(
        Cursor::new(fs::read(&saved)?),
        Arc::new(files),
        ReadCapacity::default(),
    )?;
    let instant = |ms| sparrow_core::format_instant(ms);
    for (name, received, events) in questions() {
        let (range, predicates) = match &events {
            Some(events) => (events, ("eventFrom", "eventTo")),
            None => (&received, ("receivedFrom", "receivedTo")),
        };
        let query = format!(
            "PREFIX v: <urn:sparrow:vocab:>\n\
             PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
             SELECT ?page ?records WHERE {{\n\
             ?page v:source {source} ; v:{from} ?from ; v:{to} ?to ; v:records ?records .\n\
             FILTER(?to >= \"{start}\"^^xsd:dateTime && ?from < \"{end}\"^^xsd:dateTime)\n}}",
            source = format_args!("\"{RARE}\""),
            from = predicates.0,
            to = predicates.1,
            start = instant(range.start)?,
            end = instant(range.end)?,
        );
        let (before, start, files) = (read_bytes()?, Instant::now(), read.load(Ordering::Relaxed));
        let view = set
            .query_view(PagedQueryLimits::UNBOUNDED)
            .map_err(|error| error.to_string())?;
        let answer = NativeSparqlEngine::new()
            .query_fallible_view(
                &view,
                SparqlRequest {
                    query: &query,
                    base_iri: None,
                    substitutions: &[],
                },
                &QueryOptions::EMPTY,
            )
            .map_err(|error| format!("{error:?}"))?;
        let rows = format!("{:?}", answer.result)
            .matches("urn:sparrow:page:")
            .count();
        println!(
            "question={name} pages={rows} seconds={:.4} read_bytes={} files={}",
            start.elapsed().as_secs_f64(),
            read_bytes()? - before,
            read.load(Ordering::Relaxed) - files
        );
    }
    println!("peak_kb={}", status_kb("VmHWM:")?);
    Ok(())
}

fn main() -> Result<(), E> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let usage = "usage: catalogue_bench build DIR SEGMENTS RECORDS | archive|retire|append|exhaustive|catalogue|sources|count|sparql DIR";
    let [command, dir, rest @ ..] = args.as_slice() else {
        return Err(usage.into());
    };
    let dir = Path::new(dir);
    let clock = Arc::new(Set(AtomicU64::new(START)));
    match (command.as_str(), rest) {
        ("build", [segments, records]) => build(dir, segments.parse()?, records.parse()?),
        ("archive", []) => archive_pass(dir, START),
        ("retire", []) => archive_pass(dir, START + 3_650 * DAY),
        ("append", []) => {
            catalogue(dir, &open(dir, clock.clone())?, true)?;
            catalogue(dir, &open(dir, clock)?, true)
        }
        ("exhaustive", []) => ask(&open(dir, clock)?, true),
        ("catalogue", []) => {
            let store = open(dir, clock)?;
            catalogue(dir, &store, false)?;
            ask(&store, false)
        }
        ("sources", []) => sources(dir),
        ("count", []) => count(&open(dir, clock)?),
        ("sparql", []) => sparql(dir),
        _ => Err(usage.into()),
    }
}
