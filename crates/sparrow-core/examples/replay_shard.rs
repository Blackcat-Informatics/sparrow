// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Replays a frozen log corpus through the shard segment writer and reports the
//! stored size, device writes, time and memory of the run.
//!
//! ```text
//! cargo build --locked --release -p sparrow-core --example replay_shard
//! target/release/examples/replay_shard CORPUS OUT
//! ```
//!
//! `CORPUS` is a directory built by `tools/log-replay/replay.py build`: a
//! `manifest.json` and one `sources/<name>.lines` file per source. `OUT` is a new
//! or empty directory; a non-empty one is refused. The run writes its segments to
//! `OUT/segments` and the report to `OUT/report.json`, and prints the report.
//!
//! The arrival order is the one `replay.py run` uses: journal sources merged by
//! `__REALTIME_TIMESTAMP`, a tie going to the earlier source in manifest order,
//! then plain-file sources in manifest order. A record is one line with its `\n`;
//! a final line with no `\n` gets one.
//!
//! Records go to a `SegmentWriter` as `Format::Log` batches, one batch per source
//! in each flush. A flush is appended once 4 MiB of records are pending. A
//! segment is closed and the next started once its length reaches 256 MiB. A
//! batch's receipt time is the last journal timestamp of its records in
//! milliseconds, or the wall clock for a plain-file source.
//!
//! The report has the fields of the `replay.py run` report: offered and accepted
//! records and bytes, the total size of the files written (`stored_bytes`), the
//! whole-device bytes written from `/proc/diskstats` around the run with a `sync`
//! before and after, wall time, CPU time of this process and its children from
//! `/proc/self/stat` (10 ms resolution), peak resident memory (`VmHWM`) and the
//! per-source records and bytes. `segments` and `pages` replace `rotations`.
//! The stored size is the writer's output as written, with its page compression;
//! no compaction or other pass runs after the writer.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::Command,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use sparrow_core::{SegmentBatch, SegmentSequence, SegmentSource, SegmentWriter, format::Format};

type E = Box<dyn std::error::Error>;

const FLUSH_BYTES: usize = 4 << 20;
const SEGMENT_BYTES: u64 = 256 << 20;

fn ticks() -> Result<f64, E> {
    let text = fs::read_to_string("/proc/self/stat")?;
    let rest = &text[text.rfind(')').ok_or("stat")? + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    // After the comm field: state is index 0; utime 11, stime 12, cutime 13, cstime 14.
    let sum: u64 = (11..=14).map(|i| f[i].parse::<u64>().unwrap_or(0)).sum();
    Ok(sum as f64 / 100.0)
}

fn device_written(path: &Path) -> Result<(u64, String), E> {
    let out = Command::new("findmnt")
        .args(["-n", "-o", "SOURCE", "-T"])
        .arg(path)
        .output()?;
    let source = String::from_utf8(out.stdout)?.trim().to_string();
    let base = source.split('[').next().unwrap_or("");
    let name = base.rsplit('/').next().unwrap_or("").to_string();
    for row in fs::read_to_string("/proc/diskstats")?.lines() {
        let f: Vec<&str> = row.split_whitespace().collect();
        if f.get(2) == Some(&name.as_str()) {
            return Ok((f[9].parse::<u64>()? * 512, name));
        }
    }
    Err(format!("no diskstats row for {source}").into())
}

fn peak_rss_kb() -> u64 {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

/// `__REALTIME_TIMESTAMP` of a journal JSON line, or 0.
fn realtime(line: &[u8]) -> u64 {
    let key = b"\"__REALTIME_TIMESTAMP\"";
    let Some(at) = line.windows(key.len()).position(|w| w == key) else {
        return 0;
    };
    let digits: Vec<u8> = line[at + key.len()..]
        .iter()
        .skip_while(|b| !b.is_ascii_digit())
        .take_while(|b| b.is_ascii_digit())
        .copied()
        .collect();
    std::str::from_utf8(&digits)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

struct Lines {
    reader: BufReader<File>,
    journal: bool,
}

impl Lines {
    fn open(path: &Path, journal: bool) -> Result<Self, E> {
        Ok(Self {
            reader: BufReader::with_capacity(1 << 20, File::open(path)?),
            journal,
        })
    }
    fn next(&mut self) -> Result<Option<(u64, Vec<u8>)>, E> {
        let mut line = Vec::new();
        if self.reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        if line.last() != Some(&b'\n') {
            line.push(b'\n');
        }
        let ts = if self.journal { realtime(&line) } else { 0 };
        Ok(Some((ts, line)))
    }
}

#[derive(Default)]
struct Pending {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    last_ts_ms: u64,
}

struct Sink {
    dir: PathBuf,
    sources: BTreeMap<String, SegmentSource>,
    pending: BTreeMap<String, Pending>,
    pending_bytes: usize,
    writer: Option<SegmentWriter>,
    next_seq: u64,
    segments: u64,
    pages: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

impl Sink {
    fn feed(&mut self, name: &str, ts: u64, line: &[u8]) -> Result<(), E> {
        let p = self.pending.entry(name.to_string()).or_default();
        p.bytes.extend_from_slice(line);
        p.ends.push(p.bytes.len());
        if ts > 0 {
            p.last_ts_ms = ts / 1000;
        }
        self.pending_bytes += line.len();
        if self.pending_bytes >= FLUSH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), E> {
        if self.pending_bytes == 0 {
            return Ok(());
        }
        if self.writer.is_none() {
            let w = SegmentWriter::create(&self.dir, SegmentSequence::new(self.next_seq))?;
            self.next_seq += 1;
            self.writer = Some(w);
        }
        let wall = now_ms();
        let names: Vec<String> = self.pending.keys().cloned().collect();
        for n in &names {
            if !self.sources.contains_key(n) {
                self.sources.insert(n.clone(), SegmentSource::new(n)?);
            }
        }
        let flush: Vec<SegmentBatch<'_>> = names
            .iter()
            .filter_map(|n| {
                let p = &self.pending[n];
                if p.ends.is_empty() {
                    return None;
                }
                let at = if p.last_ts_ms > 0 { p.last_ts_ms } else { wall };
                Some(SegmentBatch::new(
                    &self.sources[n],
                    Format::Log,
                    at,
                    &p.bytes,
                    &p.ends,
                ))
            })
            .collect();
        let writer = self.writer.as_mut().unwrap();
        writer.append(&flush)?;
        let full = writer.bytes() >= SEGMENT_BYTES;
        drop(flush);
        for p in self.pending.values_mut() {
            p.bytes.clear();
            p.ends.clear();
        }
        self.pending_bytes = 0;
        if full {
            self.close()?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), E> {
        if let Some(w) = self.writer.take() {
            let c = w.close().map_err(|e| format!("{e}"))?;
            self.segments += 1;
            self.pages += c.pages;
        }
        Ok(())
    }
}

fn json_map(m: &BTreeMap<String, u64>, order: &[String]) -> String {
    let items: Vec<String> = order
        .iter()
        .filter_map(|k| m.get(k).map(|v| format!("    \"{k}\": {v}")))
        .collect();
    format!("{{\n{}\n  }}", items.join(",\n"))
}

fn main() -> Result<(), E> {
    let mut args = std::env::args().skip(1);
    let corpus = PathBuf::from(args.next().ok_or("usage: replay_shard CORPUS OUT")?);
    let out = PathBuf::from(args.next().ok_or("usage: replay_shard CORPUS OUT")?);
    if out.exists() && fs::read_dir(&out)?.next().is_some() {
        return Err(format!(
            "refusing to reuse non-empty output directory {}",
            out.display()
        )
        .into());
    }
    fs::create_dir_all(&out)?;
    let seg_dir = out.join("segments");
    fs::create_dir_all(&seg_dir)?;

    // Source names and kinds from the manifest, in manifest order.
    let manifest = fs::read_to_string(corpus.join("manifest.json"))?;
    let mut journals = Vec::new();
    let mut files = Vec::new();
    let mut name: Option<String> = None;
    for l in manifest.lines() {
        let t = l.trim();
        if let Some(v) = t.strip_prefix("\"name\": \"") {
            name = Some(v.trim_end_matches(&['"', ','][..]).to_string());
        } else if let Some(v) = t.strip_prefix("\"kind\": \"") {
            let n = name.take().ok_or("kind before name")?;
            if v.starts_with("journal") {
                journals.push(n);
            } else {
                files.push(n);
            }
        }
    }
    let src_dir = corpus.join("sources");

    let mut journal_streams = Vec::new();
    for n in &journals {
        journal_streams.push(Lines::open(&src_dir.join(format!("{n}.lines")), true)?);
    }

    Command::new("sync").status()?;
    let (dev_before, dev_name) = device_written(&out)?;
    let cpu_before = ticks()?;
    let wall_before = Instant::now();

    let mut sink = Sink {
        dir: seg_dir.clone(),
        sources: BTreeMap::new(),
        pending: BTreeMap::new(),
        pending_bytes: 0,
        writer: None,
        next_seq: 1,
        segments: 0,
        pages: 0,
    };
    let mut records: BTreeMap<String, u64> = BTreeMap::new();
    let mut bytes: BTreeMap<String, u64> = BTreeMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut note = |records: &mut BTreeMap<String, u64>,
                    bytes: &mut BTreeMap<String, u64>,
                    n: &str,
                    len: usize| {
        if !records.contains_key(n) {
            order.push(n.to_string());
        }
        *records.entry(n.to_string()).or_default() += 1;
        *bytes.entry(n.to_string()).or_default() += len as u64;
    };

    // Journal merge: by realtime, ties to the earlier source, like heapq.merge.
    let mut heap: BinaryHeap<Reverse<(u64, usize)>> = BinaryHeap::new();
    let mut head: Vec<Option<Vec<u8>>> = vec![None; journals.len()];
    for (i, s) in journal_streams.iter_mut().enumerate() {
        if let Some((ts, line)) = s.next()? {
            head[i] = Some(line);
            heap.push(Reverse((ts, i)));
        }
    }
    while let Some(Reverse((ts, i))) = heap.pop() {
        let line = head[i].take().unwrap();
        sink.feed(&journals[i], ts, &line)?;
        note(&mut records, &mut bytes, &journals[i], line.len());
        if let Some((nts, nline)) = journal_streams[i].next()? {
            head[i] = Some(nline);
            heap.push(Reverse((nts, i)));
        }
    }
    for n in &files {
        let mut s = Lines::open(&src_dir.join(format!("{n}.lines")), false)?;
        while let Some((_, line)) = s.next()? {
            sink.feed(n, 0, &line)?;
            note(&mut records, &mut bytes, n, line.len());
        }
    }
    sink.flush()?;
    sink.close()?;
    Command::new("sync").status()?;

    let wall = wall_before.elapsed().as_secs_f64();
    let cpu = ticks()? - cpu_before;
    let (dev_after, _) = device_written(&out)?;
    let mut stored = 0u64;
    for e in fs::read_dir(&seg_dir)? {
        stored += e?.metadata()?.len();
    }
    let tr: u64 = records.values().sum();
    let tb: u64 = bytes.values().sum();
    let r4 = |x: f64| (x * 10000.0).round() / 10000.0;
    let r2 = |x: f64| (x * 100.0).round() / 100.0;
    let r1 = |x: f64| (x * 10.0).round() / 10.0;
    let dev = dev_after - dev_before;
    let report = format!(
        "{{\n  \"arm\": \"sparrow-shard-gts-page16k\",\n  \"rotate_bytes\": {SEGMENT_BYTES},\n  \"flush_bytes\": {FLUSH_BYTES},\n  \"offered_records\": {tr},\n  \"offered_bytes\": {tb},\n  \"accepted_records\": {tr},\n  \"accepted_bytes\": {tb},\n  \"stored_bytes\": {stored},\n  \"stored_per_original_byte\": {},\n  \"device\": \"{dev_name}\",\n  \"device_bytes_written\": {dev},\n  \"device_write_note\": \"whole device delta; includes other host work\",\n  \"device_per_original_byte\": {},\n  \"wall_seconds\": {},\n  \"cpu_seconds\": {},\n  \"records_per_second\": {},\n  \"bytes_per_second\": {},\n  \"peak_rss_kb\": {},\n  \"segments\": {},\n  \"pages\": {},\n  \"per_source_records\": {},\n  \"per_source_bytes\": {}\n}}\n",
        r4(stored as f64 / tb as f64),
        r4(dev as f64 / tb as f64),
        r2(wall),
        r2(cpu),
        r1(tr as f64 / wall),
        r1(tb as f64 / wall),
        peak_rss_kb(),
        sink.segments,
        sink.pages,
        json_map(&records, &order),
        json_map(&bytes, &order),
    );
    File::create(out.join("report.json"))?.write_all(report.as_bytes())?;
    print!("{report}");
    Ok(())
}
