<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# PurRDF integration

## Shard dependencies

The shard design assumes the upstream capabilities below. Verify the selected
release against the [workload checks](../PLAN.md#workload-checks). The runtime
lock and the revision for the helper census serve separate purposes.

- Use the [GTS specification](https://github.com/Blackcat-Informatics/gmeow-gts/blob/main/docs/GTS-SPEC.md)
  for live compression, incremental metadata, closing indexes, summaries,
  range reads and the `string_index` selection and trust rules. Use
  [PF-rollset](https://github.com/Blackcat-Informatics/gmeow-gts/blob/main/docs/v2/PF-rollset.md)
  for catalogue membership. The proposed substring facility is a release dependency
  even when a particular page lacks a filter.
- Use [PurRDF](https://github.com/Blackcat-Informatics/purrdf/blob/main/crates/rdf/src/gts/segment_set.rs)
  for the segment set and fallible query view. Keep statements disjoint across
  files. Build derived metadata in bounded sets as shards close. Avoid
  rewriting an unbounded dictionary on every append.
- Distinguish lazy file selection from sparse unit access. A segment source
  returning complete files can read an entire selected shard. Measure actual
  remote reads. Use the upstream graph and unit range interfaces for sparse
  retrieval and validate coverage separately. Request any missing operation
  upstream before qualification.

The database integration below describes the currently linked implementation.

---

## Current binary reference

<details>
<summary>Expand the reference for the current build</summary>

Sparrow uses the pinned PurRDF release for native RDF, SPARQL and text work.
The [architecture](architecture.md) describes the ownership boundary, and
the [interfaces](interfaces.md) define typed requests and results.

## Native query ownership

The persisted view implements PurRDF's bounded workspace and read
capabilities. Capture freezes eligible catalog owners and a RocksDB
snapshot, then releases the catalog writer before native evaluation.
Membership, content readiness and query certainty remain independent.
Catalog, scan and read admission can refuse before capture publishes a
result.

Sparrow uses native SELECT, ASK, CONSTRUCT, DESCRIBE and measured EXPLAIN.
Native results retain their admission and snapshot evidence. Immutable pages
borrow those results and preserve native completeness and partial-answer
certificates. Cursors share the catalog lease owner and its release and
expiry accounting. Typed RPC, CLI and MCP preserve the same result
contract.

The native evaluator enforces work, source, result and memory governors
under the original read scope. Borrowed term access and the shared
allocation owner charge actual materialized payloads. Broad queries can exceed admission even when only one result page is
requested.

## Stored text and correlation

Stored-text rank and span producers run under the captured snapshot and
share the same stored postings, scoring and source-byte span logic as
ordinary search. Requests name the native relations explicitly. Captured
results retain their text corpus identity, scores, coverage and original
byte spans. See [stored-text graph relations](interfaces.md#stored-text-graph-relations-source-schema-62).

Native correlation uses fixed SELECT recipes and typed substitutions.
Tracing metadata and explicit source-time bindings use the existing
metadata graph and interpretation diagnostics. Plain-log timestamp
bindings compile and match through PurRDF's public XPath engine.

## Qualification

Storage tests compare native persisted answers against a resident
PurRDF oracle. They exercise typed bindings, retained ownership,
cancellation, admission refusals, certificate propagation and frozen
page replay. Transport tests cover the typed RPC, CLI and MCP consumers.

The [synthetic load results](load-qualification.md#schema-62-native-graph-and-text-follow-up)
cover selected graph, text, explanation and whole-store admission cases.
The [synthetic turnover results](turnover-qualification.md#schema-62-retention-and-native-compaction-policy)
cover logical graph closure after retirement. Production-scale query
latency and capacity require separate workloads.

</details>
