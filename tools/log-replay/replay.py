#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
"""Private, repeatable replay of a host log corpus through a rotated-file writer.

Stage 1 of PLAN.md. Four subcommands:

  build   Freeze a corpus: one line-oriented file per source plus a manifest with
          record and byte counts, a per-source digest and burst statistics.
  run     Replay the corpus through the ordinary rotated-file control arm: one
          active file per source, rotated by size and compressed with the zstd CLI.
          Writes an out directory and a JSON report of aggregate measurements.
  verify  Check that every stored source equals its corpus bytes exactly.
  search  Literal search over the stored files, cold and warm, checked against an
          exhaustive scan of the corpus.

Records are the exact input lines (newline-terminated). Journal exports are JSON
lines, so a record is the whole JSON object. Journal records are replayed in
realtime order; plain-file sources follow in file order. Run with `python3 -I`.
Keep the corpus and output under scratch paths, never inside a live log directory.
"""

import argparse
import hashlib
import heapq
import json
import os
import resource
import subprocess
import sys
import time
from collections import Counter

ZSTD_LEVEL = "3"


def journal_records(path):
    """Yield (realtime_usec, line) for a journal JSON-lines export."""
    with open(path, "rb") as fh:
        for line in fh:
            line = line if line.endswith(b"\n") else line + b"\n"
            try:
                ts = int(json.loads(line).get("__REALTIME_TIMESTAMP", 0))
            except (ValueError, TypeError, AttributeError):
                ts = 0
            yield ts, line


def file_records(path):
    """Yield (0, line) for a plain file; no timestamp, so file order is kept."""
    with open(path, "rb") as fh:
        for line in fh:
            yield 0, (line if line.endswith(b"\n") else line + b"\n")


def burst_stats(per_second):
    """Summarise records per second: sustained mean, p50, p99 and maximum."""
    if not per_second:
        return {"seconds": 0}
    counts = sorted(per_second.values())
    span = max(per_second) - min(per_second) + 1
    p = lambda q: counts[min(len(counts) - 1, int(q * len(counts)))]
    return {
        "active_seconds": len(counts),
        "span_seconds": span,
        "sustained_per_second": round(sum(counts) / span, 1),
        "p50_per_second": p(0.50),
        "p99_per_second": p(0.99),
        "max_per_second": counts[-1],
    }


def cmd_build(args):
    out = args.corpus
    src_dir = os.path.join(out, "sources")
    os.makedirs(src_dir, exist_ok=True)
    manifest = {"sources": [], "bursts": {}}
    journal_sources = []
    file_sources = []
    for spec in args.journal:
        name, path = spec.split("=", 1)
        journal_sources.append((name, path))
    for spec in args.file:
        name, path = spec.split("=", 1)
        file_sources.append((name, path))

    # Freeze every source to its own file, counting each input line once.
    seconds = Counter()
    seconds_bytes = Counter()
    for name, path in journal_sources + file_sources:
        dest = os.path.join(src_dir, name + ".lines")
        digest = hashlib.sha256()
        records = nbytes = 0
        first = last = None
        reader = journal_records if (name, path) in journal_sources else file_records
        with open(dest, "wb") as sink:
            for ts, line in reader(path):
                sink.write(line)
                digest.update(line)
                records += 1
                nbytes += len(line)
                if ts:
                    first = ts if first is None else min(first, ts)
                    last = ts if last is None else max(last, ts)
                    sec = ts // 1_000_000
                    seconds[sec] += 1
                    seconds_bytes[sec] += len(line)
        manifest["sources"].append({
            "name": name,
            "kind": "journal" if (name, path) in journal_sources else "file",
            "records": records,
            "bytes": nbytes,
            "sha256": digest.hexdigest(),
            "first_realtime_usec": first,
            "last_realtime_usec": last,
        })
        print(f"{name}: {records} records, {nbytes} bytes", file=sys.stderr)

    manifest["bursts"] = {
        "records": burst_stats(seconds),
        "bytes": burst_stats(seconds_bytes),
    }
    manifest["total_records"] = sum(s["records"] for s in manifest["sources"])
    manifest["total_bytes"] = sum(s["bytes"] for s in manifest["sources"])
    with open(os.path.join(out, "manifest.json"), "w") as fh:
        json.dump(manifest, fh, indent=2)
    print(json.dumps({k: manifest[k] for k in ("total_records", "total_bytes")}))


def device_written_bytes(path):
    """Bytes written to the block device holding path, from /proc/diskstats."""
    # A btrfs subvolume reports an anonymous st_dev, so resolve the mounted source.
    source = subprocess.run(["findmnt", "-n", "-o", "SOURCE", "-T", path],
                            check=True, stdout=subprocess.PIPE,
                            text=True).stdout.strip()
    name = os.path.basename(source.split("[", 1)[0])
    with open("/proc/diskstats") as fh:
        for row in fh:
            f = row.split()
            if f[2] == name:
                return int(f[9]) * 512, name
    raise SystemExit(f"no diskstats row for {source!r} backing {path}")


def cpu_seconds():
    own = resource.getrusage(resource.RUSAGE_SELF)
    kids = resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime + own.ru_stime + kids.ru_utime + kids.ru_stime


class RotatingWriter:
    """Ordinary logrotate-style writer: one active file, rotated by size, compressed."""

    def __init__(self, root, name, rotate_bytes):
        self.dir = os.path.join(root, name)
        os.makedirs(self.dir, exist_ok=True)
        self.name = name
        self.active = os.path.join(self.dir, name + ".log")
        self.rotate_bytes = rotate_bytes
        self.fh = open(self.active, "ab")
        self.size = 0
        self.generation = 0
        self.rotations = 0

    def write(self, line):
        self.fh.write(line)
        self.size += len(line)
        if self.size >= self.rotate_bytes:
            self.rotate()

    def rotate(self):
        self.fh.close()
        self.generation += 1
        self.rotations += 1
        plain = os.path.join(self.dir, f"{self.name}.log.{self.generation}")
        os.rename(self.active, plain)
        # Compress synchronously so the rotation cost is inside the measured CPU time.
        subprocess.run(["zstd", "-q", "-" + ZSTD_LEVEL, "-T1", "--rm", plain],
                       check=True)
        self.fh = open(self.active, "ab")
        self.size = 0

    def close(self):
        self.fh.close()


def cmd_run(args):
    with open(os.path.join(args.corpus, "manifest.json")) as fh:
        manifest = json.load(fh)
    out = args.out
    if os.path.exists(out) and os.listdir(out):
        raise SystemExit(f"refusing to reuse non-empty output directory {out}")
    os.makedirs(out, exist_ok=True)

    sources = manifest["sources"]
    journal_names = [s["name"] for s in sources if s["kind"] == "journal"]
    file_names = [s["name"] for s in sources if s["kind"] == "file"]
    src_dir = os.path.join(args.corpus, "sources")

    def stream(name, is_journal):
        reader = journal_records if is_journal else file_records
        for ts, line in reader(os.path.join(src_dir, name + ".lines")):
            yield ts, name, line

    # Arrival order: journal records by realtime, then plain-file sources in order.
    merged = heapq.merge(*(stream(n, True) for n in journal_names),
                         key=lambda item: item[0])
    ordered = list(file_names)
    writers = {}
    os.sync()  # settle earlier dirty data so it is not charged to the run
    dev_before, dev_name = device_written_bytes(out)
    cpu_before = cpu_seconds()
    wall_before = time.monotonic()
    offered = Counter()
    records = Counter()

    def feed(item):
        _, name, line = item
        w = writers.get(name)
        if w is None:
            w = writers[name] = RotatingWriter(out, name, args.rotate_bytes)
        w.write(line)
        offered[name] += len(line)
        records[name] += 1

    for item in merged:
        feed(item)
    for name in ordered:
        for item in stream(name, False):
            feed(item)
    for w in writers.values():
        w.close()
    os.sync()  # the final flush belongs to the run

    wall = time.monotonic() - wall_before
    cpu = cpu_seconds() - cpu_before
    dev_after, _ = device_written_bytes(out)
    stored = sum(os.path.getsize(os.path.join(d, f))
                 for d, _, files in os.walk(out) for f in files)
    total_records = sum(records.values())
    total_bytes = sum(offered.values())
    report = {
        "arm": "rotated-zstd" + ZSTD_LEVEL,
        "rotate_bytes": args.rotate_bytes,
        "offered_records": total_records,
        "offered_bytes": total_bytes,
        "accepted_records": total_records,
        "accepted_bytes": total_bytes,
        "stored_bytes": stored,
        "stored_per_original_byte": round(stored / total_bytes, 4) if total_bytes else None,
        "device": dev_name,
        "device_bytes_written": dev_after - dev_before,
        "device_write_note": "whole device delta; includes other host work",
        "device_per_original_byte": round((dev_after - dev_before) / total_bytes, 4)
        if total_bytes else None,
        "wall_seconds": round(wall, 2),
        "cpu_seconds": round(cpu, 2),
        "records_per_second": round(total_records / wall, 1) if wall else None,
        "bytes_per_second": round(total_bytes / wall, 1) if wall else None,
        "peak_rss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "rotations": {name: w.rotations for name, w in writers.items()},
        "per_source_records": dict(records),
        "per_source_bytes": dict(offered),
    }
    with open(os.path.join(out, "report.json"), "w") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps({k: report[k] for k in (
        "offered_bytes", "stored_bytes", "stored_per_original_byte",
        "records_per_second", "cpu_seconds", "wall_seconds")}, indent=2))


def stored_streams(out):
    """Return {source: [paths in arrival order]} for a run's output directory."""
    result = {}
    for name in sorted(os.listdir(out)):
        d = os.path.join(out, name)
        if not os.path.isdir(d):
            continue
        rotated = []
        for f in os.listdir(d):
            if f.startswith(name + ".log.") and f.endswith(".zst"):
                rotated.append((int(f[len(name) + 5:-4]), os.path.join(d, f)))
        paths = [p for _, p in sorted(rotated)]
        active = os.path.join(d, name + ".log")
        if os.path.exists(active):
            paths.append(active)
        result[name] = paths
    return result


def read_stream(path):
    if path.endswith(".zst"):
        return subprocess.run(["zstd", "-dc", "-q", path], check=True,
                              stdout=subprocess.PIPE).stdout
    with open(path, "rb") as fh:
        return fh.read()


def cmd_verify(args):
    """Every source in the store must equal its corpus bytes exactly."""
    with open(os.path.join(args.corpus, "manifest.json")) as fh:
        manifest = json.load(fh)
    streams = stored_streams(args.out)
    ok = True
    for src in manifest["sources"]:
        name = src["name"]
        digest = hashlib.sha256()
        size = 0
        for p in streams.get(name, []):
            data = read_stream(p)
            digest.update(data)
            size += len(data)
        match = digest.hexdigest() == src["sha256"] and size == src["bytes"]
        ok &= match
        print(f"{name}: {'OK' if match else 'MISMATCH'} {size}/{src['bytes']} bytes")
    if not ok:
        raise SystemExit("verify failed: stored bytes differ from the corpus")
    print("verify OK: every source equals its corpus bytes")


def evict_cache(paths):
    for p in paths:
        fd = os.open(p, os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)


def cmd_search(args):
    streams = stored_streams(args.out)
    all_paths = [p for paths in streams.values() for p in paths]
    corpus_lines = os.path.join(args.corpus, "sources")
    results = {}
    for literal in args.literal:
        needle = literal.encode()
        # Exhaustive reference over the raw corpus.
        expected = 0
        for f in sorted(os.listdir(corpus_lines)):
            with open(os.path.join(corpus_lines, f), "rb") as fh:
                expected += sum(1 for line in fh if needle in line)
        row: dict = {"expected_hits": expected}
        for label in ("cold", "warm"):
            if label == "cold":
                evict_cache(all_paths)
            start = time.monotonic()
            hits = 0
            read = 0
            for p in all_paths:
                data = read_stream(p)
                read += len(data)
                hits += sum(1 for line in data.splitlines(keepends=True) if needle in line)
            elapsed = time.monotonic() - start
            row[label] = {"hits": hits, "seconds": round(elapsed, 3),
                          "decompressed_bytes": read}
            if hits != expected:
                raise SystemExit(f"search mismatch for {literal!r}: {hits} != {expected}")
        results[literal] = row
    print(json.dumps(results, indent=2))


def main(argv):
    p = argparse.ArgumentParser(description="Replay host logs through a rotated-file control arm.")
    sub = p.add_subparsers(dest="cmd", required=True)

    b = sub.add_parser("build")
    b.add_argument("--corpus", required=True)
    b.add_argument("--journal", action="append", default=[], metavar="NAME=EXPORT")
    b.add_argument("--file", action="append", default=[], metavar="NAME=PATH")
    b.set_defaults(fn=cmd_build)

    r = sub.add_parser("run")
    r.add_argument("--corpus", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--rotate-bytes", type=int, default=64 << 20)
    r.set_defaults(fn=cmd_run)

    v = sub.add_parser("verify")
    v.add_argument("--corpus", required=True)
    v.add_argument("--out", required=True)
    v.set_defaults(fn=cmd_verify)

    s = sub.add_parser("search")
    s.add_argument("--corpus", required=True)
    s.add_argument("--out", required=True)
    s.add_argument("--literal", action="append", required=True)
    s.set_defaults(fn=cmd_search)

    args = p.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main(sys.argv[1:])
