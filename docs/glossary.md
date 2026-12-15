<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Sparrow glossary

## Shard release

| Term | Meaning |
| --- | --- |
| Provider | A named source of log records, such as a service or journal feed. |
| Receipt time | The instant Sparrow takes the record, used for local retention. |
| Effective event time | The source instant, or receipt time with an explicit fallback marker. |
| Page | A [binary unit](segment-format.md#shard-pages) of complete records with one RDF description. |
| Shard | A time- and size-bounded GTS file. Only the active file accepts appends. |
| Catalogue | The [ordered membership](archive-format.md#shard-retention) of local and archived shards, independent of file location. |
| Archive | Verified NAS copies of the same sealed files. |
| Candidate | A page that needs exact inspection under the [search rules](query-streaming.md#shard-search). |
| Coverage | Which requested intervals and sources could be examined. Gaps survive pagination. |

---

## Current binary terminology

<details>
<summary>Expand the reference for the current build</summary>

Each entry gives the term's meaning in Sparrow and the document that governs it.
The governing document wins over this page. The
[architecture](architecture.md#1-goals-and-boundaries) defines the project scope.

| Term | Meaning | Governing document |
| --- | --- | --- |
| Archive | The store to which aged-out evidence is written as verified GTS segment files before it is deleted. The daemon enables it through its archive configuration. | [Archive format](archive-format.md#archive-status) |
| Archive segment | One immutable GTS file of the archive, named by the first and last eviction positions it holds. | [Archive format, section 1](archive-format.md#1-layout) |
| Artifact | One accepted complete file, dump, document or upload, with an occurrence ID, receipt time, media type, provenance and an exact-byte payload or manifest. | [Architecture, section 3](architecture.md#3-logical-model-and-identity) |
| Cruft | What a producer sends Sparrow as material it has set aside. Sparrow stores it as an ordinary artifact or record, with no special path. | [Interfaces, Cruft](interfaces.md#cruft) |
| Deletion gate | The single check that every expiry and eviction passes: nothing is retired unless the archive watermark covers it. | [Archive format, section 7](archive-format.md#7-deletion-gate-and-store-fence) |
| Disk budget | The store's configured byte allowance, with the maintenance reserve and the free-space floor. Ingest above it is refused with `STORAGE_PRESSURE`. | [Architecture, section 4.3](architecture.md#43-budgets-and-reclamation) |
| Envelope | The RDF rows that describe one page: its digest, source, format, receipt time, first ordinal and record count, and its record lengths when line feeds alone do not frame its records. | [Segment format, section 5](segment-format.md#5-envelope) |
| Event time basis | Whether a record's event time is a source instant (`source`) or its receipt time derived when read (`receipt`). Expiry never uses event time. | [Architecture, section 3](architecture.md#3-logical-model-and-identity); [Interfaces, receipt-time event fallback](interfaces.md#receipt-time-event-fallback-schema-69) |
| Fate | Where one item of cruft is and how long it stays. While the item is live, Sparrow finds it by source, by an exact JSON field value, or, for a whole artifact, by its BLAKE3 payload id; once archived, `sparrow-archive` lists and extracts it. | [Interfaces, Cruft](interfaces.md#cruft) |
| Fence | The store format change at first open with an archive policy that makes older binaries refuse the store, so no writer can bypass the gate. | [Archive format, section 7](archive-format.md#7-deletion-gate-and-store-fence) |
| Flush | The records one `append` call stores in a live segment, written as one or more row groups and ended by one commit. | [Segment format, section 3](segment-format.md#3-flush-and-row-groups) |
| Ingest socket | The optional group-accessible Unix socket that admits producer operations only and records each caller's uid, gid and pid in provenance. | [Interfaces, section 5](interfaces.md#5-capn-proto-ingestion-queries-and-administration) |
| Live segment | One GTS v2 file `<sequence>.gts` of accepted records in pages, written by a stream-profile writer and readable at any cut. | [Segment format, section 2](segment-format.md#2-file) |
| Ordinal | The position of a record in its live segment, counted from zero in page order. A record is identified by its segment sequence and its ordinal. | [Segment format, section 8](segment-format.md#8-record-identity) |
| Page | The concatenated exact bytes of whole records of one source, one format and one receipt time from one flush, stored as one blob with an envelope. | [Segment format, section 4](segment-format.md#4-page) |
| Payload | An exact byte sequence identified by its full BLAKE3 digest, stored once however many records share it. | [Architecture, section 3](architecture.md#3-logical-model-and-identity) |
| Payload id | `blake3:` and the 64 lower-case hex digits of the BLAKE3 hash of an artifact's bytes. `payloadLookup` returns the artifacts that hold it. | [Interfaces, payload id index](interfaces.md#payload-id-index-store-format) |
| Pin | A named, expiring collection of artifact and record IDs that delays their deletion. Reads do not extend it. | [Architecture, section 5](architecture.md#5-retention-and-named-pins); [Interfaces, section 4](interfaces.md#4-named-pin-example-and-rules) |
| Projection | Derived RDF or text facts for a record, identified by content, codec and interpretation context, produced by PurRDF. | [Architecture, section 3](architecture.md#3-logical-model-and-identity) |
| Query-only daemon | A daemon started with `--query-only`: it opens a store to serve reads only and starts no consume or tail worker, syslog listener, TCP listener or maintenance worker. | [Interfaces, query-only daemon](interfaces.md#query-only-daemon-schema-67) |
| Data placement | Keep disposable logs in Sparrow and place evidence in a storage system that meets its assurance and retention needs. | [Architecture, section 1](architecture.md#1-goals-and-boundaries) |
| Queue | The bounded list of requests between the appenders of a segment store and its writer thread. It is bounded by request count and by queued bytes, and a full queue blocks the caller. | [Segment store, section 5](segment-store.md#5-queue-and-appender) |
| Receipt time | The server instant at which Sparrow accepted an artifact or record. Retention and expiry use it alone. | [Architecture, section 5](architecture.md#5-retention-and-named-pins) |
| Record | One addressable log event or JSONL entry, with its own occurrence ID, source byte range and payload references. | [Architecture, section 3](architecture.md#3-logical-model-and-identity) |
| Retention window | An unpinned item is due at `received_at + 30 days` and is retired then once the archive holds it. Disk pressure can retire archived, unpinned items earlier. Pins and the archive gate protect evidence until it is eligible for retirement. There is one global policy. | [Architecture, section 5](architecture.md#5-retention-and-named-pins) |
| Segment store | The directory of live segments written by one writer thread: a bounded queue of requests, one open segment that rolls on records, bytes or age, a sync thread and a seal thread. | [Segment store](segment-store.md) |
| Sequence allocation | The rule that gives a new segment the greater of the clock reading in Unix milliseconds and one more than the highest sequence seen, so sequences rise with creation time. | [Segment store, section 3](segment-store.md#3-sequence-allocation) |
| Source | A logical intake origin, such as a configured watch, syslog listener or client, that groups artifacts and stream generations. | [Architecture, section 3](architecture.md#3-logical-model-and-identity) |
| Store id | The persistent identity of one store, `store:<hex>`, that scopes every artifact, record, source, stream and pin ID. The archive holds one store per root. | [Architecture, section 3](architecture.md#3-logical-model-and-identity); [Archive format, section 1](archive-format.md#1-layout) |
| Stream | An ongoing source such as an active file or syslog stream. It describes provenance and ordering and does not retain unlimited history. | [Architecture, section 3](architecture.md#3-logical-model-and-identity) |
| Sync thread | The thread of a segment store that syncs the open segment through its sync handle at a set interval and reports a failed sync to the writer thread. | [Segment store, section 7](segment-store.md#7-sync-and-seal-threads) |
| Seal thread | The thread of a segment store that closes each rolled segment in roll order, syncing it, and counts the outcome. A rolled segment is not sealed until its close completes. | [Segment store, section 7](segment-store.md#7-sync-and-seal-threads) |
| Watermark | The durable `archive:through` position: the last eviction position written to the archive and verified. Nothing after it is deleted. | [Archive format, section 7](archive-format.md#7-deletion-gate-and-store-fence) |

</details>
