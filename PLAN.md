<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Sparrow delivery plan

Replace scattered logs on one Linux server with a single collection and search
service. Optimize sustained intake first, physical writes second and stored
size third. Compare against rotating ordinary log files and searching them
with standard tools. The [architecture](docs/architecture.md#shard-architecture)
defines the target. The issue trackers record delivery status.

## Delivery order

Each stage supplies the input or acceptance evidence for the next. Keep the
replacement isolated from deployed stores until the [clean installation](MIGRATION.md).

| Stage | Deliverable | Exit condition |
| --- | --- | --- |
| 1. Baseline | Measure the full host log stream, including JSONL writers outside the journal. Build a repeatable, private replay. | Record bytes and records per second, burst distribution, source mix, record sizes and the cost of rotation, compression and search. Count each input once. |
| 2. Format | Compare compressed GTS pages with rotated Zstandard files. Vary page fill, shard size and age, compression, sync interval and substring indexing. | Select settings from measured results in priority order. Include small sources, repetitive lines and high entropy identifiers. Demonstrate the [upstream capabilities](docs/purrdf-integration-gaps.md#shard-dependencies) with the release selected for integration. |
| 3. Storage | Adapt the scratch writer, queue, recovery, roll and catalogue to the [shard format](docs/segment-format.md#shard-pages). | Reopen after arbitrary tail cuts, rebuild the catalogue, preserve complete records and seal without rewriting the file. Bound memory and queued bytes. |
| 4. Intake | Connect the SDK, syslog, system and user journals and text and JSONL files to one writer. Text and JSONL files arrive through the shipper's intake socket writes; the daemon watches no directory. The database route remains available until stage 7. Whole finished JSON documents are not on segments, because the shipper reads line-bounded records of a file appended in place. They are not handled by the shipper; their intake route is not yet defined. | Exercise rotation, bursts, disconnection, bounded spool replay and explicit losses. Slow storage cannot block application logging indefinitely. |
| 5. Investigation | Serve [search, context and tail](docs/interfaces.md#log-interface) over the active shard and closed files. | CLI and MCP agree with an exhaustive scan. A stalled reader leaves intake and diagnostics responsive. |
| 6. Archive | Copy sealed files to the NAS and verify before local retirement. | Exercise both [retention limits](docs/archive-format.md#shard-retention), interrupted transfers, missing files, duplicate copies and remote reads under load. |
| 7. Simplify | Make shards the sole production path. Remove the database, artifact RPCs, import journals, projections, postings, pins, archive encoder and their maintenance jobs. | Production callers and packages use one implementation. No conversion, backfill, old-store reader or dual-write path ships. |
| 8. Qualify | Rehearse an empty installation at service limits. Run the full replay and then activate sources in cohorts. | Meet the workload checks below before live use. Verify coverage and resource counters at each cohort before expanding. |

## Test fate

A test that asserts only the database format's internal shape (artifact rows, publication states,
handoff phases, pins, watermarks, graph forms) is removed with the route it tests. A test that
asserts what the log service owes whatever the format (nothing lost, nothing duplicated, search
finds a record, the archive holds it, a forwarder resumes without loss) is rewritten against the
segment route in the stage that builds its feature. The number of tests that fail before stage 7
is not the work owed.

## Measurement contract

Use identical input, arrival order, hardware, filesystem, service limits and
cache conditions for each comparison. Count original bytes at the source
before framing or compression. Report offered, accepted and lost bytes and
records separately. Include the final flush, seal and background work. Reject
runs that improve ratios by shedding input or leaving a growing backlog.

The target is at most **0.5 local physical bytes written per original byte
accepted** in sustained healthy operation. Measure attributable device writes
once across the daemon, shipper and producers, including spools, metadata,
index and filesystem overhead. Break down component counters separately
without adding them again to the device total. Report NAS traffic, archive
writes and outage replay separately. State the measurement error when other
work shares the device. Stored size is a separate ratio.

Record the build, settings, corpus composition and elapsed time. Report peak
memory, CPU, sync count, queue depth, page fill, index build and verification
cost, bytes retained and read, tail delay, archive lag and query latency
including the median and 99th percentile. Publish aggregate results only.

## Workload checks

- Sustain the measured full rate for 30 minutes and replay bursts at five times
  that rate. Keep input accounted for and drain the burst. Report any missed
  target explicitly before selecting a configuration.
- Find a literal between two instants, follow all providers except three and
  reconstruct the ten minutes around an instant across sources. Compare cold
  and warm reads on local storage and the NAS. Count pages skipped, bytes
  fetched and exact hits. Include a common string and a rare request ID.
- Compare accelerated results with exhaustive byte scans for lengths 1, 2, 3,
  15 and 16, binary data, repeated grams, false positives, absent or invalid
  filters and records at page edges. Include late arrivals and missing clocks.
- Force unclean exits on scratch data. Measure loss and replay duplicates.
  Simulate 30 days with an injected clock and fill the byte budget separately.
  Disconnect the NAS, exhaust a queue and saturate writer admission while
  querying status. Verify explicit gaps and recovery.
- Rehearse on isolated paths. After authorization, start with a tenth of the
  sources. Observe a full day without refused writes before expanding, then
  check counters and the same three queries at each increase to full load.
