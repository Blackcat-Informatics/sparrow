<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Sparrow interfaces

## Log interface

These are the required behaviors of the shard release. The schema reference
below documents the current binary. The replacement advertises its capabilities
before accepting input. Reject incompatible clients explicitly. Preserve
allocated wire ordinals and reserve removed methods. Keep CLI and MCP on the
same typed client. No public SPARQL, artifact upload, graph export or pin API
is required.

| Operation | Contract |
| --- | --- |
| Search | Return complete matching records in a half-open time interval. Default to effective event time. Allow receipt time, provider inclusion or exclusion, host, severity, literal bytes and structured JSON field filters. A journal entry replayed after a forwarder restart can be stored twice, so counts of entries from a replay span may exceed the journal. |
| Context | Read an interval around an instant or an identified record across providers. A ten-minute interval around 22:30 runs from 22:25 inclusive to 22:35 exclusive in the supplied zone. |
| Tail | Follow new receipts with server-side filters. Stream in the CLI and use bounded resumable windows in MCP. Report an explicit gap when a subscriber falls behind. |
| Inspect | Retrieve an occurrence by identity with original bytes, provider, host, receipt time, effective event time, clock basis and local or archive origin. |
| Status and discovery | Answer independently of ordinary writer admission, including on fresh connections. Report intake rates, queue and spool pressure, refusals, drops, active work, archive lag and unavailable coverage. |

Require explicit zones for query instants. Use stable record identity to break
time ties. Bind a cursor to its filters and read boundary. Return continuation
and coverage separately. An exhausted work budget or unreadable shard cannot
produce a successful empty complete result. See [search](query-streaming.md#shard-search).

### Intake receipts

A buffered acknowledgement covers a complete append handed to the operating
system. A shared sync can follow later. A crash may lose recent data and a
retry after an uncertain response may duplicate records. Count permanent
refusals, retries, overflow and uncertain acceptance separately. Distinguish
local queue admission from server acceptance. Expose the limits before
submission. Keep status usable even when ingestion saturates the server.

### File source ownership

The shipper owns file identity, provider configuration, rotation and checkpoints for
every file source. It sends new complete records to intake and nothing else. The
daemon holds no consume roots and no watch management.

Each source rule maps to one collector:

| Source rule | Collector | When a file is read |
| --- | --- | --- |
| `daily` | Follow by offset | Always; the newest file may still grow. |
| `settled` | Read once when finished | After the file is quiet for `settle_seconds`. |
| `sealed` | Read once when finished | After the file is quiet for `settle_seconds` and its manifest exists. |
| Journal | Owned by the journal forwarder | Its own cursor; it is not a shipper collector. |

Positions and rotation:

- A file with no checkpoint starts at its first byte.
- A file is identified by device and inode. A file rotated under the same name is a new
  file and starts at its first byte.
- A file that shrinks under its checkpoint, with the same identity, is read again from its
  first byte, and the pass counts the truncation.
- Only complete records are read. A final record without its terminator is read only when the
  file is finished.

Malformed and oversized input:

- The shipper splits lines and ships the bytes unchanged. It does not parse record content.
- A record longer than the chunk bound is held in place, never cut. Its checkpoint stays
  before it, and the file is kept.
- A document larger than the chunk bound is held the same way.

Timestamps and retries:

- The shipper assigns no receipt time. Intake assigns it, and a source timestamp is kept
  only when the source provides one.
- A checkpoint moves only past a chunk intake accepted. A refused chunk is offered again on a
  later pass and counted as refused.
- A finished file is deleted only after intake acknowledges every byte of it, and only when
  the rule allows deletion.

Validation of this mapping is pending on the ingest and live-tail work that the source
collectors feed.

### Investigation examples

| Request | Selection and result |
| --- | --- |
| Find `connection refused` between two instants | Search the exact bytes across local and archived logs. Return one result per matching occurrence of a record, even if its text repeats the phrase. |
| Follow everything except three providers | Apply the exclusion set before delivery. Keep a cursor across bounded MCP calls and flag a gap if it falls behind. |
| What happened around 22:30 yesterday? | Resolve the date and offset first. Merge the ten-minute window across providers. Show the source clock or receipt fallback on each row. |

---

## Current binary reference

<details>
<summary>Expand the reference for the current build</summary>

Schema 45 uses anonymous, disk-admitted immutable staging for record, text, key
and value pages, including field filters, source-time ordering and artifact grouping. Each page remains bounded
and replayable with the original absolute deadline; release removes only the
query allocation. Host admission profile `sparrow-query-capture/7` advertises a
64 MiB maximum disk capture for this path, subject to the configured store budget.
Row offsets are disk-backed; a bounded resident page map preserves replay.
Chronological record and JSON captures report the requested scan budget as their
item ceiling. Source-time sorting and ranking retain 10,000 items and
their separate resident working bounds. Key aggregation has a separate 32 MiB
charged working allowance. See
[query streaming](query-streaming.md) for admission, cleanup and remaining work.

This document specifies the first-version contracts. Implemented schema sections
describe current typed operations; other design examples retain their required
target behavior. [Broad query paging](query-streaming.md)
records the remaining capture limitation. Lifecycle, storage and recovery
requirements are in [Architecture](architecture.md).

Admitted production TCP and Unix connections own cooperative lifetimes for their
record/text/key/value and source/artifact/pin captures. Disconnect, connection failure/expiry or serving
task teardown cancels those children at host scan/staging checkpoints. A worker
retains its permit until exit; private files and reservations are dropped, and
fresh captures abandoned before response rendering are released. Successfully
rendered cursors retain their ordinary replayable lease, including after an
abandoned continuation. A live artifact continuation releases its new handle if
it is not rendered, and the handle it continued only after rendering (schema 66). Store identity validation does not wait for the catalogue
writer. Cancellation does not
establish non-delivery of a mutation, interrupt individual native calls or mutex
waits, or qualify direct Cap'n Proto promise cancellation. Stdio MCP cancellation
notifications abort only the selected tool's owned SDK connection and retain its
four-call admission slot until the job is dropped; cancelled tools emit no reply.
See [cooperative query cancellation](query-streaming.md#cooperative-query-cancellation).

The `sparrow-access` package provides the `sparrow` executable, its command
dispatcher and its MCP adapter. Both call the daemon through the generated
Cap'n Proto client. The daemon owns filtering, retention, pins, query execution
and the database. Rust applications can depend on `sparrow-client` independently.

### Cruft

Cruft is what a producer sends Sparrow as material it has set aside: files and
records the producer no longer wants in its own store but does not want lost
while it may still be wanted. The producer's own specification owns what an
item means. Sparrow gives cruft no special path,
type or retention: an item of cruft is an ordinary artifact or record. Sparrow answers only where the item is and how long it
stays.

**Intake.** A producer sends cruft through the typed ingest and import
operations. Sparrow accepts them on the ingest-only Unix socket
(`ingest_socket_path`, see the RPC binding in section 1 and the ingest socket in
section 5) and on the private socket, like any other producer. The ingest socket records the sender's uid,
gid and pid in the item's provenance (`intake`). Every item is under the
source the producer names; the source is the item's lasting address in queries.

**Limits.** Sparrow has no per-artifact byte limit (see
[Large artifacts](#large-artifacts-schema-65)). What bounds an item is:

- the disk budget, the maintenance reserve and the free-space floor
  (`disk_budget`, `maintenance_reserve`, `min_free_bytes`): while nothing can be retired, ingest is
  refused with `STORAGE_PRESSURE`, which is retryable, once the store reaches the
  budget less the reserve or free space is below the floor;
- the inline ingest bound: one inline `ingest` carries at most 16 MiB
  (`Discovery.maxInlineArtifactBytes`) and a larger one is refused with
  `INVALID_ARGUMENT`, which is not retryable. It applies to a single inline
  `ingest`, not to imports; a larger input goes through the staged import;
- `max_records`, the records in one artifact;
- `MAX_IMPORT_BYTES`, 8515420160 bytes (129935 chunks, about 7.93 GiB), a fixed
  bound on one `import_begin` until the v2 store format. A larger input is
  split into parts of at most that many bytes, each imported as its own
  request, and then the manifest is imported;
- the cost of the form sent (see below): an item sent as `jsonl` can be
  refused above bounds that are not fixed byte limits, and it occupies about
  10 to 51 times its size.

**What the store counts as disk use.** `linked_physical_bytes` counts the
write-ahead log (WAL) files and the table files, not the memtables or caches.
In-flight WAL, up to about 256 MiB, is part of it and falls after a memtable
flush. Admission and the archive size trigger both use a figure that includes
it, so a store can refuse ingest or start archiving on bytes that a flush
returns. `status.physical_bytes` is the live figure and `pressure.linked_bytes`
the figure of the last pressure pass. An empty store reads under 0.1 MB.

**What an item costs.** The stored size depends on the record and the format,
not on a fixed overhead. The table gives the settled figure after a restart,
from one scratch measurement at main b420503 with a 20 GiB budget. The producers'
own files, such as the mentation traces, are not measured. Read the factors as
ranges to size from, not as the figure for any one producer.

| Sent as | Input | Stored per raw byte |
| --- | --- | --- |
| `jsonl` | random base64 lines of about 3 KB | 9.9x to 13x |
| `jsonl` | log-like records of about 170 B | 51.3x (about 8.7 KB per record) |
| `opaque` | log text | 0.21x to 0.27x |
| `opaque` | incompressible bytes | 1.03x to 1.08x |

Right after an ingest the figure is higher because of the WAL: 2.7 MB of random
`jsonl` read 44 times its size before the restart. Small records are the worst
case for `jsonl`. The figures above are for the staged import. The CLI `ingest` sends a
one-part file up to the inline bound through the inline route, which writes one log batch
and synchronizes once per ingest.

**Refused ingests.** Two bounds on a `jsonl` or `log` artifact refuse it with a
non-retryable `RESOURCE_LIMIT` that names the bound: more than 32,768 records in one
publication ("atomic source context update exceeds metadata admission" for an inline
ingest, "import of more than 32768 records in one publication exceeds metadata
admission" for a staged import), and RDF write staging over 64 MiB. A staged import
refuses the record bound while its layout is prepared, before any record is prepared,
so that refusal costs the layout read and leaves only the raw staging and layout pages
that `importCancel` releases. An inline ingest, an event batch and the RDF staging
bound refuse after the records are prepared. Sent as `opaque`, 100 MB of random bytes
ingested in 9 s; no log sends the refused files as `opaque`.

A 10 MB file of 58,945 log-like records ended after 635 s with "RDF write staging
exceeds 64 MiB"; the store went from 138 MB to 817 MB, so the refusal added about 679
MB. The smallest trigger measured for RDF write staging is 60,000 records of
`{"a":N}` (840 KB), refused after 204 s.

A staged import refused after preparation leaves its prepared records. Preparation
commits in checkpoints of at most 256 records or 256 KiB of source, each a synced
write, so lines of about 3 KB commit about 85 records at a time. The CLI `ingest`
cancels on the failure. A refused SDK `ingest` or `ingest_with_durability` above 16 MiB
does not cancel: it keeps its prepared records and its journal slot until the 2-day
retry window ends. Reclaim removes one prepared record per pass, at between about 14
and 147 records per second in the logged idle windows, and is starved while an ingest
runs. Space returns only after tombstone compaction.

Repeated refusals that arrive after preparation, such as RDF write staging, leave
prepared records until reclaim removes them and can drive `physical_bytes` to
`STORAGE_PRESSURE`; the lockout clears when compaction returns space. The
workload logs leave the RDF staging lockout, occupancy at the tested sixteen-row
journal limit, the exact staging threshold, and reclamation to zero after the
60,000-record refusal unmeasured.

**The staging bound and senders.** The daemon refuses an RDF write when its
anticipated staged writes exceed 64 MiB. The anticipated size is the sum of the
batch's pending writes, the compact JSON manifest of the graph (owner, terms, graphs
and rows), 576 bytes for each row of the graph being written, 128 bytes for each new
dictionary term in the batch, and the encoded bytes of those new dictionary terms. The
576 and 128 figures are fixed reservations in the code, not measured output, and the sum
is not the disk growth. A staged import starts a fresh write for each preparation
checkpoint and another for the artifact graph at publication, so earlier records count
through the batch's pending writes only. A record whose own projection graph crosses
the bound is not refused: it is stored without that graph (see
[RDF staging refusals are counted and named](#rdf-staging-refusals-are-counted-and-named)).
A sender cannot compute the sum in advance: the rows and new terms come from the
daemon's derivation of each record, and the pending writes depend on the other records
of the batch. A sender therefore sets no size from this bound and does not predict the
refusal.

A sender sees a refusal for this bound, or for the 32,768-record bound, as
`RESOURCE_LIMIT` with `retryable` false; the wire carries no other mark of an input
bound. The refused publication publishes nothing, and the same request at the same size
fails the same way. A staged import refused after preparation keeps its prepared
records and its journal slot until reclaim. A sender that publishes several records in one import then:

1. Cancels the refused import under its request ID with `importCancel`.
2. Splits the publication in half and sends each half as a new import under a new
   request ID.
3. Repeats step 2 for any half refused the same way, down to one record.

A sender that publishes one record per import has nothing to split. When that record
is refused with the same non-retryable `RESOURCE_LIMIT`, its publication publishes
nothing and the refusal is final for that publication. The sender may then resend the
record as one `opaque` document under a new request ID, recording the refusal's code,
`retryable` flag and message as the item's fate, so that no item is dropped and the
import does not stop because of the bound. This is permitted sender behaviour, not a
daemon rule. An accepted opaque resend stores the record whole, as its bytes, found by
payload ID only: its content is not queryable as RDF rows or by value. The opaque record
still writes an RDF metadata graph, so the resend is not exempt from the bound, and
whether it clears the bound is not measured. An opaque resend that is refused too is
recorded with its own refusal as the item's fate.

**Choosing the form.** An item sent `opaque` costs at most about its size (0.21x to
0.27x for log text, 1.03x to 1.08x for random bytes) and is found by payload id only
(`payloadLookup`); there is no search by value. An item sent as `jsonl` is
searchable by value (`values_search`, `records`) and costs about 10 to 51 times
its size. The measurements support this guidance and no more:

- Send `jsonl` in bounded chunks of whole lines, each of at most 32,768 records:
  one publication holds at most that many distinct records, and a larger
  artifact is refused with the non-retryable `RESOURCE_LIMIT` (the RDF staging message
  may come first, as at 60,000 records). Ten files of 10 MB with lines of about 3 KB (100
  MB; 112.7 MB with the two earlier files) ingested. A single 100 MB file and a
  10 MB file of tiny records did not. No safe chunk size is measured for small
  records, and 100 MB of log-like `jsonl` was not run.
- Send large files, and any file whose records need no search by value, as
  `opaque`. A file between 16 MiB and the import bound goes through the staged
  import as one artifact with one payload id; a larger one is cut into parts.
- Back off on `STORAGE_PRESSURE` and on a `RESOURCE_LIMIT` marked retryable; do not
  retry either at a fixed interval. A `RESOURCE_LIMIT` that is not retryable names a
  bound on the input: cut the input, because the same bytes fail the same way.

**Finding a sent item.** The one key for a file or an opaque item is its payload
id: `blake3:` and 64 lower-case hex digits, the BLAKE3 hash of the artifact's exact
bytes. A SHA-256 is not an index key. Sparrow computes the payload id of every
complete artifact, so the sender needs no companion record: it hashes the bytes
it holds and asks.

- **Live.** `payloadLookup` (CLI `payload`, MCP `payload_lookup`) returns the
  artifacts that hold those bytes, in pages, with `complete` (CLI and MCP
  `answer_certainty` `exact` or `pending`). Repeated bytes make several
  artifacts, possibly under several sources, and the lookup returns every one,
  so the caller counts rows. One artifact read gives each hit's source. See
  [Payload id index](#payload-id-index-store-format).
  On an instance with a segment store the same command finds a batch in the segment
  store's receipt sidecars instead: by payload id, `--request-id`, or `--attempt
  INSTANCE:SEQUENCE` (CLI; MCP `request_id`, `attempt`), in an optional window
  (`--from-ms`, `--to-ms`). It returns the batch's records exactly as accepted, with the
  segment, ordinals and receipt time, and states the receipts it read, the segments with no
  receipts or a torn sidecar, and whether the archive was read; see
  [Receipt sidecar](segment-store.md#21-receipt-sidecar).
- **Fate.** The payload id gives an item's fate in two steps, in this order. The live
  store answers first: it holds the item while it keeps the bytes, and an exact empty
  page once expiry has released them. An empty live page is not a verdict on an item
  that was archived. The reader then runs `sparrow-archive find` (below) on the archive:
  it names the item if an archived segment holds it, and reports `found:false` if none
  does. A production store does not record which segment holds an archived item, so
  the archive is the only answer to where it went.
- **Archive.** `sparrow-archive list DIR` prints one JSON line per segment with an
  `entries` array; each entry gives the artifact `id`, `source`, `received_at`,
  `byte_length` and `payload_id` (`blake3:` form, the same string `payloadLookup`
  takes). The reader runs `sparrow-archive find DIR PAYLOAD_ID`, which names the
  artifact and the segment file holding the payload; then it runs `sparrow-archive extract DIR ARTIFACT_ID`,
  which writes the artifact's verified bytes to stdout. The reader hashes the
  output and compares it with the payload id, since `extract` checks each record
  and the total length, not the whole-file hash. `sparrow-archive verify DIR`
  checks every segment. `list` and `verify` accept `--store`, `--from` and
  `--until` to select segments by store directory and receipt range; damaged
  segments are reported whatever the selection (see the archive format document).
  All three are offline and read-only. An artifact of
  several records still lists the payload id of its whole bytes. A segment that
  lacks it is refused by `list`, `verify` and `extract`.
- **Not held.** Live: a first page (no cursor) that is empty with `complete = true`.
  Archive: no payload id in the listing of any segment, from a `list` that exits 0
  (`list` prints the segments it decoded before it fails on a bad one, so a
  failed run proves nothing). Not held anywhere means
  both, with the archive read after the archive worker has run on that data.
- **Limits.** Whole artifacts only: a line inside a JSONL record has no payload
  id. Live holding differs from archive holding: the live index lists an artifact
  only while the store holds all its bytes, so an expired or evicted artifact is
  not listed live though the archive may hold it, and not held live is not not
  held. Until the `payload-index` migration completes (`complete = false`), a
  listed artifact is held and an empty list means unknown, never not held. A
  file that is cut into parts is found by its parts, each under its own payload
  id, and the whole file's hash is no artifact's payload id. A file is cut only
  where one artifact cannot hold it (the import bound, the record limit or the
  joint retirement bound; see [Part sets for consume roots](#part-sets-for-consume-roots)),
  and a syslog file over the packet limit is cut too. A file below those limits,
  including a staged import above the 16 MiB inline bound, is one artifact found by
  the hash of all its bytes. A tail checkpoint's payload id is the hash of
  its checkpointed range. The `payload` lookup is not scoped to a source.

As a convenience for records, `values_search` over a source finds a JSONL record by an
exact JSON field value, such as a `digest` the sender put in it; that is not the
contract. `records` over a source lists its records.

**Retention Sparrow guarantees.** Nothing is deleted that has not been archived:
the deletion gate, the archive watermark and the store fence enforce it (see
[Archive-before-delete gate](#archive-before-delete-gate-schema-63)). An unpinned item is due at `received_at + 30 days` and is retired then once the
archive holds it. Archiving starts early, by default at 75% of the window, and a
segment counts only once it is written and verified. Disk pressure can retire
archived, unpinned items earlier. A pin keeps an item until the pin ends. The
deletion gate keeps every unarchived item past its deadline. If the archive
is unavailable, ingest can return `STORAGE_PRESSURE` at the budget less
the reserve or below the free-space floor. Retention follows receipt time.
See [Archive status](archive-format.md#archive-status).

### Frozen scope receipts (schema 56)

Record, text, artifact-group, key and value captures include a typed
`QueryCapture.scope`, rendered as `receipt.scope` by the shared CLI/MCP adapter.
Profile `sparrow-scope-receipt/1` supplies a compact `scope:<BLAKE3>` identity,
selection kind (`live`, `evidence`, or `pin`), direct selected-reference count and
expanded record count before source/time/diagnostic filters. Live membership
counts are explicitly unknown. A pin receipt includes its stable ID, actual
resolved revision and absolute deadline, even when no revision guard was sent.
These are captured at the same serialized writer boundary as membership; later
renewal, release or reuse of a pin name cannot change a continuation receipt.

The identity frames the profile, store identity, selection (unique sorted evidence
IDs or resolved pin ID/revision), optional exact source, unique sorted OR
alternatives by source/diagnostic dimension, half-open receipt-time interval and
scope-level `require_complete_index`. The fingerprint hashes frames with BLAKE3. Each frame starts with
an eight-byte little-endian length. The receipt reports `has_exact_source`, alternative
and dimension counts, rather than potentially hundreds of KiB of selector values.
An exact-source selector need not fit a stored source name; it can validly select
no records. Its full value participates in the fingerprint without enlarging the receipt.
The original selector remains bound to the continuation through the existing
lease owner. Set normalization describes the logical identity; it does not relax
continuation selector equality.

`received_from_ms`, `received_before_ms` and pin `expires_at_ms` retain raw `UInt64`
milliseconds, rendered as decimal strings; `received_before_ms=18446744073709551615`
is the existing unbounded upper selector, never a formatted civil timestamp.
Membership counts and revisions also render as decimal strings. Page size and
scan budget remain in capture limits, outside the logical scope identity. Record
predicates, event-time intervals and text are operation inputs outside this scope
fingerprint. The identity is neither a content hash nor a snapshot or ranked corpus
identity: those retain their separate capture/profile fields. Scope-level strict
index input does not replace a record query's additional strictness setting.

Host admission profile advances to `sparrow-query-capture/7`; row, metadata, page,
lease and disk ceilings stay unchanged. Store format stays 70. Older endpoints
fail the existing exact-schema discovery check. The adapter refuses a missing or
incoherent required scope receipt. Schema 57 extends this same logical scope law
to SPARQL and context below. Correlation queries and production-volume acceptance
remain required.

### Graph and context scope receipts (schema 57)

Native graph pages carry the same `QueryScopeReceipt` in `SparqlPage.scope`,
rendered as top-level `scope` beside the native certificate and independent
coverage. Context carries it in `ContextCapture.scope`, rendered as `receipt.scope`.
Both use the same selection resolver, logical fingerprint, typed encoder and
CLI/MCP decoder as record/text/key/value captures. The redundant record-only
membership wrapper is removed. Scope receipts are captured under the writer
boundary; native graph execution still runs over its original immutable snapshot
after releasing the writer. Native partial, unknown and query-failure pages retain
their scope without changing certainty, diagnostics, row classification or coverage.
Continuation reuses the captured pin revision/deadline after renewal or release.
Graph text, bindings and layers, and the context anchor, implicit source-local
restriction and neighbor counts are operation inputs outside this scope identity.
The scope counts still describe resolved selection membership before those operations.

Source admission profile `sparrow-rdf-source-v5` charges each point read, such as a
dictionary term, by its key before the read and by the value it returns, so a term
costs its own bytes rather than the store's largest term. The profile also
reserves 64 KiB for the bounded
scope value and hashing work before capture, and another 64 KiB through the
existing owned native workspace seam before cloning that value into a result.
The result owns that second reservation, including for native query errors, after
the snapshot/view ends. Page metadata independently charges the frozen scope's
typed/agent envelope against the existing 64 KiB metadata and 256 KiB page limits.
The common source workspace, retained-handle and governor ceilings are unchanged.
`limits.scope_receipt_bytes` advertises the per-copy 64 KiB allowance, not measured
RSS or physical I/O.

Context admission profile `sparrow-context-capture/3` reserves the same 64 KiB
within its existing 32 MiB catalog allowance, and charges the encoded scope's
typed/agent envelope to the existing 256 KiB aggregate response allowance before
admitting the anchor and neighbors. Its `scope_receipt_bytes` limit reports that
partition. A direction-scan partial still identifies the complete requested scope;
it does not imply every selected member was returned. Context remains one reply
without a continuation lease. Record/text/key/value admission profile stays `/7`.
Schema discovery advances to 57; persistent store format remains 70.
Adapters refuse missing/incoherent scope receipts and a mismatched admission
profile or scope-workspace allowance before rendering a successful result.

### Local endpoint recovery

The installed daemon's private socket is `/mnt/xfs-2/sparrow/store-live/rpc.sock`, the endpoint of the
CLI, MCP and status. Producers use the ingest-only socket `/run/sparrow-ingest/ingest.sock`.

The Unix socket is directly inside the private store directory. Startup first
obtains the native exclusive store lock and validates the watch catalog. If bind
finds an occupied name, the daemon requires a socket (never a symlink or regular
file), a connection refusal from a bounded 250 ms probe and an unchanged
device/inode before removing that stale name and rebinding. A live connection,
probe timeout, other error or changed identity refuses startup and preserves the
name. Recovery coordinates with other Sparrow owners through the store lock;
the private directory remains its pathname ownership boundary. Shutdown removes
only the original bound socket identity and reports a replacement as a failure.
If validation rejects a newly bound socket, the diagnostic keeps that error
and reports any failure to remove the rejected name.
Socket-bind refusal joins the already-started consume worker before returning.
The public TCP bind still happens before opening or migrating the store.

### Daemon teardown

One native SIGINT subscription is registered before opening storage or starting
workers and retained through serving. Maintenance runs in its joined owner, so
the serving loop can select the signal while a native maintenance pass runs.
A signal during startup remains pending until serving can request teardown.
It does not interrupt an individual native operation or
certify a shutdown latency bound.

The accept loop never ends on an accept error. A failed accept (descriptor exhaustion, an
aborted connection), a failed free-space measurement and a failed clock read are journaled
(the accept line carries the running count) and retried: accepting pauses for a backoff that
doubles from 10 ms to 1 second and starts over at the next successful accept.

A completed-consumption worker error that belongs to no one claim or watch (the store
refusing reads or writes, including a latched store) does not end the worker or the daemon. The
worker journals it once per change, reports it as `worker: ...` in every watch's `failure`,
answers any waiting watch command with the store's refusal, and runs again after a backoff that
doubles from 5 seconds to 1 minute, so a store that becomes healthy again resumes the work with
its claims and retry clocks intact. A failure of one claim (quarantine, recording an attempt,
publishing), one tail drain, or one watch's root (missing, replaced, unreadable, over its
directory limit) stops only that claim or watch: the cause is in that watch's `failure`, the other
watches run, and the watch is rebuilt on the same backoff. A replacement root is never adopted
and a pending claim stays bound to the original root and is kept; the exact root restored
resumes the watch. A parked watch that holds no unfinished claim is opened again from its
configured path on each retry, as a start opens it, so a root removed and recreated resumes
without a restart. A root that cannot be opened at start leaves the watch reported with its
reason and does not delay the daemon's start or the other watches.

Socket-bind refusal, syslog-start refusal, terminal serving/worker failure and
graceful shutdown route through one teardown owner. It attempts intake and maintenance joins
and owned socket-name cleanup even when an earlier step fails; the final store
flush requires the successful RPC drain described below. Errors retain their
original cause and label each cleanup failure;
a later flush or cleanup failure cannot replace the original error. During
normal serving teardown the RPC LocalSet remains active while intake workers
join. Endpoint cleanup preserves replacement names under the ownership rules
above. Failed startup returns a failure after cleanup, allowing a corrected
configuration to reopen the same store.

For a durability-triggered session replacement, the TCP, private Unix and
ingest listeners stay bound. A peer connecting during the replacement receives
a retryable transport disconnect. An active query cancelled during retirement
receives retryable `SHUTTING_DOWN` or a transport disconnect. The old session
lets joined intake finish with its admitted capabilities and drains both storage
budgets. It then drops the old connection tasks and waits for detached native
owners before closing. Socket names may be restored under the reopened store's
ownership. The daemon reports draining, native close, replay or the standing
reopen refusal in the journal and service status. The listeners reject peers
while the replacement loads watch state and checks syslog spill ownership. A
stop waits for the owned close, open or intake setup to finish before terminal
cleanup.

### Daemon maintenance scheduling

One joined worker owns retention, pressure and periodic buffered synchronization.
It admits exactly one native job at a time, awaiting complete blocking execution
before selecting the next duty. Existing finite storage pass limits remain in
force. RPC and intake retain their request budget independently, as with the
previous serial maintenance path. Socket acceptance, SIGINT selection and the
wait for each worker's end signal continue on the serving loop; no worker health
check runs on a cadence.

Expiry retains its bounded pass limits and resumes an explicit continuation
after yielding, without waiting one second between every pass, but only while
due work remains. A pass walks the receipt-ordered `time:` and `empty-time:`
indexes from two in-memory cursors, one that retires at the deadline
(`received_at + RETENTION_MS`) and one that deletes a day later, and stops at the
first key whose deadline has not arrived, so its cost follows the due work and
never the store size. Scanning the whole catalog under the writer lock made
reads wait on the same lock for over 30 seconds on a 10 GB store. Entries a
pin holds are skipped, not retired, and are not read again until a pin ends. A
restart re-walks at most about a day of retired rows. Expiry already applies to
reads, so only physical retirement waits.

`ExpiryReport.next_due` is the earliest clock reading at which a pass can find
work with no external event: the next retirement or deletion deadline or the
earliest live pin deadline. The worker sleeps until then, never less than one
second and never more than one hour. The ceiling protects against a wall clock
that stepped forward, since the sleep itself is monotonic. A pin release, a pin
commit and an archive commit wake the worker at once.

Below the free-space floor, expiry uses the maintenance reserve and refuses
before reading any entries if free space is below the reserve. The floor's
resume wakes expiry immediately. During a floor episode, the pressure pass
also wakes expiry when it first observes that free space has reached the
reserve. An expiry pass refused below the reserve during a floor pause uses
the one-hour idle backstop and stays quiet on each refusal. Other failures
are journaled and retry after 60 seconds. Retry rows
(`request:`) have no time index; one pass scans them once per hour, and their
logical expiry is exact at read time regardless. The purge of expired read
leases runs on its own 60-second tick, not inside expiry. Expiry honours each row's
own `expires_at`: a row whose deadline differs from receipt plus retention is
counted in `ExpiryReport.anomalies` and retires at its own deadline, never
stopping the pass; a parent artifact whose own deadline is later keeps its records
undeleted until then. The count is per pass, and the worker journals it. A
dangling time-index key or malformed record RDF manifest refuses retirement
with `STORAGE_FAILURE`. Record RDF retirement checks the manifest's graph owner
and declared terms before deleting index entries or changing term references.

Store open and reopen check every record RDF manifest before catalog upgrades.
An invalid graph owner slot or a row referencing a term missing from the
manifest refuses open with `STORAGE_FAILURE`. The scan reads the manifests
without decoding dictionary terms.

Import journal reclamation runs on its own one-second tick, because a published
journal holds its import slot until reclamation. Pressure keeps
its one-second tick, and buffered synchronization keeps its configured interval.
Eligible duties are selected fairly, including when a short flush interval
remains due. Stop admission takes priority.

Shutdown prevents further maintenance admission and joins work that has already
entered storage. Teardown joins the archive coordinator, intake and maintenance
before closing storage dispatch. A blocked archive filesystem job holds no
store handle and cannot commit.

Teardown reserves the entire operation and diagnostic budgets through their
fair admission queues. Native workers retain their slots until they finish,
even when their caller disappears. Both budgets close permanently before the
final store flush and endpoint cleanup.
After the final flush succeeds, teardown asks RocksDB to cancel its background flushes
and compactions (`Store::cancel_background_work`) before the store drops. The flush has
made every acknowledged write durable, and a cancelled compaction leaves its input files
live, so cancellation loses no evidence. Teardown reads the store after the call for the
closing count and uses it for nothing else.
Once the drain begins, fresh authorized storage requests and writers still
waiting for a permit receive retryable `SHUTTING_DOWN`. Preserve the same
immutable intent when reconnecting. Endpoint permissions and query-only
refusals still apply. A failed admission drain is reported and withholds the
final flush.
During intake joins, existing RPC connections remain available for completing
owned producer work. Drain time depends on the work still owned by admitted
tasks.

### Pressure retirement recovery

Pressure retirement publishes its physical recovery floor and refused-write
estimate in the same durable native batch as evidence retirement. Reopening
restores the wait; counters and native maintenance observations remain
session-local. A later pass must observe a smaller linked store footprint before
retiring more evidence. Anonymous query allocations remain included in write
admission, but their release cannot establish stored-file reclamation. Temporary
query allocation alone cannot authorize evidence retirement.

The first such batch fences the store at format 38, or 39 when a watch registry
is present. The shared publication owner preserves this fence through later
watch, consumption and handoff updates; clearing a recovered wait retains the
fence. Older binaries refuse these formats. Existing stores retain their format
until durable pressure retirement requires the new invariant. Missing space,
native failures and malformed or oversized recovery markers remain failures;
logical retirement does not certify native physical reclamation.

#### The wait for reclamation ends

`awaitingReclamation` used to end only when linked bytes fell below their value at
the retirement. A retirement whose flush is no smaller than what it freed, bytes in
the data directory that RocksDB does not own, or growth during the wait left it
waiting for ever while every data write answered `STORAGE_PRESSURE`, and a restart
restored the same wait. Now, once a pass finds no native flush, compaction or
snapshot pending and linked bytes still not below the wait's start, it forces one
manual compaction of each family. The compaction runs on its own thread, never under
the writer lock or in the maintenance loop; the native call returns no status, so
only the measured linked bytes judge it. The next pass after it ends measures. If
linked bytes are still not below the wait's start, the wait is released
(`waitsReleased`) and that same pass retires more evidence: the earlier
retirement is durable, so waiting longer protects nothing. Evidence still
protected by a pin or the archive watermark is never retired by this, so a store
whose every remaining unit is protected stays `blocked` or `awaitingArchive`
and says so (`waitingOn`, `stalledPasses`); a pin release or archive commit wakes the
pass at once. These cannot end in process by design: the pin and the archive
gate are protections that outrank intake, and RocksDB's background-error count
is cumulative since open and cannot be cleared in place. A background error fails
only the pass that first sees it: the wait ends, the error is counted in
`nativeErrors` and journaled, and the next pass goes on, so an error never holds intake
until a restart.

The pressure pass writes a retirement batch, a flush and the forced compaction. All are
small beside the maintenance reserve the budget withholds for them, so the pass runs
below the free-space floor, where it is what frees space, but needs the reserve itself
free on the filesystem; with less it does nothing that writes and reports why. Its two commits, the retirement batch and the clearing of the wait marker (and only those), are admitted against that reserve instead of the floor; every ordinary write keeps the floor.

Ageing out and the read-lease purge also run below the floor. Ageing out is
retention that was only delayed: it retires evidence past its deadline in the same small
bounded batches as the pressure retirement, so its commits run under the same reserve
admission, and it never retires an unarchived entry or a pinned one. It does not run
import reclamation, and it refuses before reading anything when free space is under the
reserve. It frees bytes only after native flush and compaction, so when it retires
evidence for a floor episode that asked for reclamation it opens an in-memory pressure wait
(no stored marker, no format change) that the pass measures and ends, forcing a compaction
if linked bytes do not fall. Within one floor episode ageing out goes first: the pass waits
("waiting for ageing out to run first") until expiry has run or failed (a refusal at the
reserve is not a run; ageing out is asked again when free space clears the reserve), and
only then retires archived evidence early. Ageing out has no per-episode cap: evidence past
retention is not a policy risk, and a cap would leave aged-out data on disk and writes
refused while an honest avenue remains. What protects the reserve headroom the pass's own
flush and compaction need is the batch size (the ordinary 32 units) and that every batch is
admitted against the reserve, so a batch that would find free space under it is refused;
the duty continues a backlog by its continuation flag (an event) until nothing is due or the
reserve refuses, and a refusal parks it until the pass finds that free space has reached
the reserve again. On a store with no archive policy
ageing out is the only avenue. The lease purge writes nothing and ends the read snapshots a
pass stalls on ("open read snapshots"), so it runs below the floor and wakes the pass.
Import reclamation and online migration write more than they free (a migration page
rewrites data) and still wait for the floor; import reclamation deletes staged chunks and is
a candidate for a follow-up.

The pressure status names the three floor states: reclamation not yet attempted (phase
`requested`, "reclamation requested, not yet attempted"); attempted and in progress
(`requested` while ageing out has not run, `awaitingReclamation` while a retirement of
ageing out or of the pass waits for native work, with what it waits on); attempted and
nothing reclaimable (`blocked` or `awaitingArchive`, "reclamation tried"). Ageing out
that retired evidence shows as in progress, and one that found nothing aged leaves the
episode's other avenues to say what is left.

The worker no longer retries every second and discards the result. After a pass that
made progress it looks again after a second; each pass that made none doubles the delay
to a ceiling of 30 seconds, and a pin release, an archive commit or the end of a forced
compaction, the floor's resume, and a refused write that requests a pass run a pass at once. The delay is the one observer of native RocksDB flush and compaction state: the store
has no completion hook for it, so the pass reads the pending counts itself, and waiting less
cannot change what native work does. The daemon journals every entry to and exit from a
non-ready phase, and, at most once a minute, the passes that made no progress.

### The free-space pause

Below `min_free_bytes` the daemon keeps working; only writes wait.

- Accepting. The private socket, ingest socket, public TCP and syslog TCP keep
  accepting. Unix listeners require a connection slot before accepting, and the
  RPC transport deadlines apply during the pause. A syslog TCP frame refused
  for the floor is held unread, whether
  or not its connection was accepted before or during the pause. Syslog UDP is held by
  its own hold (below): datagrams queue in the daemon up to `hold_bytes`, then in the
  kernel buffer. Consume watches keep discovering candidates while claims and
  publication wait. Tail watches keep tracking file events while capture and
  checkpoint writes wait.
  Import reclamation and online migration wait. Ageing out, the lease purge and
  the pressure pass run under the maintenance reserve. A daemon that starts
  below the floor opens its store and serves reads. Only free space below the
  maintenance reserve (capped at `min_free_bytes`) plus every byte of write-ahead log an
  unclean stop left in `data_dir`, which an open writes its manifest, new WAL and replayed level-0 files into,
  keeps it waiting (`sparrowd: waiting to open the store`, nothing can answer then); the replay part is never capped.
  The running process waits for an open that fails for lack of space, an open
  the write allowance of a pending upgrade refuses (`STORAGE_PRESSURE`; the wait reads
  the three storage limits from the configuration file again before each attempt that follows a refused open, so a raised `disk_budget` is noticed
  without a restart), the store's `LOCK` file while another process holds it, and a TCP port, Unix socket name or syslog
  port a departing owner still holds. Each wait journals
  `sparrowd: waiting to ...` with its reason, checks again (one second for space, a held lock and addresses, 30 seconds
  for an open refused for space or allowance), repeats the line each minute while its reason stands, states how long the wait has run and how it ends, ends at once on SIGINT and journals when it proceeds.
  A TCP port, Unix socket name or syslog port still held after 150 seconds (the unit's 120 second stop timeout plus 30 seconds) ends the start with a failure that is not classified as permanent. For a Unix socket path the failure names the process ID and command of each holder, read from `/proc/net/unix` and `/proc/<pid>/fd`; where no holder can be read, or the address is not a Unix socket path, it says the holder is not determined and why.
  A start condition that cannot pass without a change of configuration, image or store (configuration,
  a format, identity, analyzer or archive mismatch, a normal daemon without an `[archive]` table, a
  watch configuration that contradicts a pending claim) is not waited for: the daemon journals `sparrowd: refused to start: ...` and exits
  with status 78, which the unit's `RestartPreventExitStatus=` does not restart. Only conditions named as deterministic
  take that status; any other failure before the daemon serves (corruption or I/O at the open, a descriptor limit) exits 1
  with `sparrowd: start failed: ...; not classified as permanent`. The system
  unit retries these exits with a delay that starts at 10 seconds and reaches
  two minutes over six steps. The journal records failures and scheduled restarts.
  A wait is also reported as the unit's
  `StatusText` (`sd_notify` `STATUS=`), which reads `serving` once the daemon serves.
  A watch catalog write refused under pressure is retried on each worker pass.
  Watches wait for the floor's resume edge to resume writes. File detection and
  periodic reconciliation continue. The next observation of restored free space
  signals that edge, including the daemon's one-second floor check for space
  freed outside the daemon.
- Writes. A write is answered with `STORAGE_PRESSURE`, `retryable` true and, new,
  `Failure.class = freeSpaceFloor`. The field is added after `retryable` (no schema
  version change). An older client ignores it and handles the refusal as the retryable
  `STORAGE_PRESSURE` it always did; the new Rust client reads it. The class is set only
  for the floor's own refusal. Budget pressure, `RESOURCE_LIMIT` and every other error
  stay `unclassified`.
- Rust client. A floor-labelled refusal is held: the immutable pending batch is retried
  on the normal backoff, never quarantined or dropped, and later events queue behind it
  up to the existing 16384-event / 64 MiB bound. `DeliveryStats.floor_refusals` counts
  the retries the floor caused, and `last_transient_failure` carries the refusal and
  its class (`Error::is_free_space_floor`) until a batch is acknowledged.
- Reads. Discovery, status, gets, record, text, key, value and artifact queries are
  served. Verified: no read path calls the floor's write check, and a read takes a
  reader slot, not a writer permit. The one read that writes to disk is query staging,
  which spends free space outside the store's own accounting. Sized separately (R5):
  above the floor a query stages what it did before (up to 64 MiB, within the store
  allowance). While paused, all reads together stage at most 32 MiB
  (`PAUSED_READ_STAGING_BYTES`), and the staging reserved by all reads together never
  exceeds the free space above half the floor, counting what earlier reads reserved but
  have not yet written. A query that cannot fit is refused with the same floor-labelled
  `STORAGE_PRESSURE` (retryable; the reader waits for space like a writer) and counted.
  Reads of memory-only or store-resident data need no staging.
- Counters. `Status.floorPause` (field 60, additive): `pausedSince`,
  `connectionsAccepted` (accepted while paused), `writesRefused` (RPC writes answered
  with the floor class), `readsServed` (reads that began paused and succeeded) and
  `readStagingRefused`. CLI and MCP status render them as `floor_pause`. The existing
  `pressureStatus.floorRefusedWrites` counts every refusal at the store, including
  internal writers and held syslog frames offered again.
- Journal. The accept loop observes the floor once a second (the cadence the
  maintenance worker uses; the end of a pause caused by another process freeing space
  has no event). It writes one line when a pause begins, one each minute while it lasts,
  with the counters, and one when it ends. A pause that begins within a minute of the
  last line is announced only if it lasts a minute, so a volume hovering at the floor
  cannot flood the journal, and no long pause is silent.
- Spool. A daemon-side file spool is not built for UDP. A
  spool would append to the filesystem the floor protects, so it would need its own
  higher floor or a separate filesystem. What remains: Syslog UDP datagrams are held in the
  daemon up to `hold_bytes` and then in the kernel buffer, and are lost past the kernel
  buffer, at a stop while the store still refuses them, on a listener failure (a store
  error or a reader error), and on an unclean daemon exit (see the UDP hold section); every other source holds at the producer (client queue, ship queue, source
  file, sender socket).

### A floor refusal requests reclamation

The refusal stays immediate and typed; it now also leaves a pass in motion. A write
refused at the floor (every commit path, and the intake fence) records that someone was
turned away, moves the pressure phase from `ready` to `requested` and wakes the pressure
pass through the same waker a budget refusal uses, once per episode: later refusals cost a
flag read and wake nothing. The episode ends when a pass measures the deficit at zero. The
pass measures the deficit itself (`min_free_bytes` less the free space of the store's
filesystem) and keeps it apart from `requestedBytes`: that field is a store-footprint
quantity compared with the disk budget, and a free-space deficit added to it would make an
under-budget store look ready. The pass acts on the floor only after a write was refused;
the pause edge itself requests nothing.

What the pass may retire for the floor is limited. It uses the same oldest-first avenue as
the budget path, so it never deletes unarchived evidence and never deletes pinned evidence,
and it applies only to a store with an archive policy. Archived evidence has its copy, so
retiring some of it earlier than the budget would, to take the log being offered now, is
allowed up to a bound: the first measured deficit plus `maintenance_reserve`, counted in
linked store bytes freed. Past the bound the pass retires nothing more for that episode and
says the rest is held outside Sparrow. Native compaction returns the
freed bytes after retirement. Each floor episode therefore allows at most
eight early retirement batches, even while their reclaimed bytes remain
unmeasured. In a store without an archive policy, expiry is the only route
to evidence retirement during the episode.

The honest state of a store with no archive policy and nothing expired: at the floor it has
no avenue left and refuses writes until space returns from outside. The counters that show
it are `floorPause.writesRefused` (RPC writes answered with the floor class), the pressure
status `floorRefusedWrites` (every refusal at the store) and the new floor fields below, with
`waitingOn` saying in words that free space is below the floor by N bytes and that the store
has no archive policy, so nothing is retired early.

The status says which of three states the floor is in:

- Reclaim not yet attempted. Phase `requested`, `floorRequests` counts the episode and
  `waitingOn` says a write was refused and reclamation is requested but not yet attempted.
  This lasts until the woken pass has run.
- Attempted and in progress. Phase `requested` or `awaitingReclamation`; `waitingOn` says
  how far below the floor the store is and what it waits on: a native flush or compaction, a
  forced compaction, open read snapshots, or the free space the pass itself needs (the
  maintenance reserve).
- Attempted and nothing reclaimable. Phase `blocked` or `awaitingArchive`; `waitingOn`
  says free space is below the floor by N bytes and that reclamation was tried (passes and
  bytes freed), then why nothing more can go: entries are protected by a pin, the archive
  watermark has not reached the oldest evidence, the store has no archive policy, or the
  episode's bound was reached and the rest is held outside Sparrow.

A client that does not retry is a loss the store cannot count. Sparrow counts the refusal,
not what the producer then does with the data it was refused: the producer's discard is not
visible to the store. The counters that show the refusals are `floorPause.writesRefused`
and the pressure status `floorRefusedWrites`; a producer that holds and retries (the Rust
client, syslog TCP, the UDP hold) is not a loss, and its own counters say how much it held.

The daemon journals the edges of an episode (it begins, it reaches its bound, it ends)
through one limiter of at most one line a minute; a line held back is counted into the next
one, so a volume hovering at the floor cannot flood the journal and a long episode is still
reported by the quiet-pass line each minute with the same counters. No line is written per
refusal.

The status `pressureStatus` extends additively (schema 71, no version change; an older
reader ignores the fields and an older server leaves them zero): `observedAt` (the last
pass's clock), `linkedBytes`, `episodeSince` (intake refused since), `phaseSince`,
`waitSince` and `waitBeforeBytes` (the wait's start and its linked bytes at the start),
`forcedCompactions`, `waitsReleased`, `stalledPasses`, `refusedWrites` (data writes
answered `STORAGE_PRESSURE` at physical admission), `waitingOn` (why the last pass could
do no more), and for the free-space floor `floorPausedSince`, `floorPauses`,
`floorResumes` and `floorRefusedWrites`. Status also carries `forcedCompactionMs` (wall time of the
last forced compaction), `forcedCompactionFamilies` (a list of `family`, `beforeBytes` and
`afterBytes`, the table and blob file bytes of each family around it), `forcedFailures` (forced
compactions that ended in a panic or a raised native error) and `nativeErrors` (new RocksDB
background errors the pressure passes saw). The pressure status also carries
`floorRequests` (episodes in which a refused write asked for reclamation),
`floorRequestedBytes` (bytes below the floor at the last pass, zero when none),
`floorPasses` (retirement passes run while the floor was the reason) and
`floorFreedBytes` (linked bytes the current or last episode freed), at ordinals 30 to 33;
CLI and MCP render them under `free_space_floor` as `reclaim_requests`, `requested_bytes`,
`passes` and `freed_bytes`. CLI and MCP render ages as `wait_age_ms`,
`episode_age_ms` and `phase_age_ms`, measured to `observedAt`. Counters are session-local
and the clocks of an episode or wait restored at open start at the first pass; the
stored wait marker is unchanged. Status also carries `diskBudget`, `maintenanceReserve`,
`archiveConfigured`, `archiveHeld` and `reserveHeadroom` at ordinals 34 to 38. CLI and MCP
render them under `pressure` as `disk_budget`, `maintenance_reserve`, `archive_configured`,
`archive_held` and `reserve_headroom`, with `linked_bytes` the physical bytes. `archive_held`
is true while expiry and eviction keep evidence for want of an archive, because the store
has no archive policy or the last pass stopped at the archive watermark; `last_pass.frontier`
names the frontier. `reserve_headroom` is the budget less the reserve less `linked_bytes` at
the last pass, a signed decimal string that is negative once the store is over that line.

Both pressure paths expose `waitingOn`, rendered as `waiting_on` by CLI and
MCP, for display. Use structured fields such as `phase`, `last_pass.frontier`
and the floor counters in automation.

### Archive-before-delete gate (schema 63)

The `[archive]` server table makes the store archive evidence before it deletes
it. A normal `sparrowd` requires it and refuses to start without it, before the
store opens; query-only, `--no-intake` and `--private-intake` daemons refuse it.
The format, schedule and write protocol are in [the archive format](archive-format.md). Phase P1 implements the store side:
the deletion gate, the watermark and the writer fence. The daemon's process-wide
filesystem worker (`sparrow-archive-io`) takes each prepared segment, writes its files
under `<dir>/<store_id>/` as `<from>-<through>.gts`, never anywhere else in `dir` except
the `STORE_ID` file below.
Each file is written as `.gts.partial`, synced, renamed into place and the directory
synced; it is then read back byte for byte, decoded with the PurRDF GTS reader (any
diagnostic fails it) and only then does the worker advance `archive:through`. Any
failure leaves the watermark where it was and is journaled with its cause; the next
pass writes the segment again. `dir` must already exist and be on its own mount: a device other than the root
filesystem's, and a filesystem type that is a network filesystem (NFS, SMB/CIFS, Ceph, AFS, 9P,
Lustre, NCP, Coda) or differs from the root's. Otherwise it is refused with the named error
"archive directory ... is not on its expected mount", which names the device or type found,
before anything is read or written, because an unmounted share leaves its mount point as an
ordinary local directory. `dir` must hold this store's `STORE_ID` file (this store's id and a
newline). The worker writes it on its first pass when `dir` is empty (no entry at all, apart
from a leftover `STORE_ID.partial`), durably: temp file, fsync, rename, directory fsync. It
accepts a matching file, never overwrites one, and refuses a directory that holds other
entries but no `STORE_ID`. A missing root, another store's id or a non-empty directory
without `STORE_ID` is a
failure, never a directory made on the local disk, and nothing in `dir` outside
`<store_id>/` and `STORE_ID` is written. A record whose stored bytes exceed the segment bound
(oversized) stops the watermark in front of it, is never deleted or skipped, and is journaled on
every pass with its id, reason, bytes and position; the count held and the bytes waiting behind it
are reported as unknown. A record whose RDF projection failed at ingest is not held: it is archived
with its bytes and carries a projection-absent mark.

```toml
[archive]
dir = "/<archive-dir>"  # required, absolute, outside data_dir
start_fraction = 0.75                   # 0.5..0.95
max_segment_bytes = 67108864            # 1 MiB..256 MiB; a larger entry gets its own segment
max_segment_records = 10000             # at least 1
max_segment_quads = 3000000             # at least 1; a record with more quads gets its own segment
check_secs = 60                         # wait between worker passes when nothing is due
stall_warn_secs = 120                   # 0 < stall_warn_secs < io_timeout_secs
io_timeout_secs = 900
```

The store worker observes the filesystem step in flight. After `stall_warn_secs`
it journals the step, path and elapsed seconds and emits a `tracing` warning.
It repeats the warning at that interval until the step ends or reaches
`io_timeout_secs`. At the deadline or on shutdown it stops waiting for the
result and reports `ARCHIVE_OVERRAN` with the step and path. The store worker
can release the store while the system call is blocked. The filesystem thread
keeps the single slot until its job returns, so other passes report the hold
without starting a competing write. The intent and any completed files stay
available for the next verified pass. Only the store worker that receives a
verified result can advance the watermark.

The archive worker writes `STORE_ID`, holding this store's id, into `dir` on its first pass when
`dir` is on its mount and empty. A directory that has content but no `STORE_ID` is refused, not
adopted; a file naming another store means `dir` points at that store's archive or the wrong
mount, and is never overwritten.

Unknown fields are refused. Configuration checks are lexical: `dir` must be
absolute, contain no `..`, and neither contain nor sit inside `data_dir`. The
device and writability checks run on the archive filesystem thread for a pass
with a prepared segment. An empty backlog leaves the mount unchecked at
startup. An unreachable archive degrades archiving when a segment is due.
Core `Config.archive` carries the store-side `ArchivePolicy`; the
destination and timers stay in the daemon.

The first open with a policy fences the store at formats 99 to 109. These keep
the underlying authority family and include the log time law. Older binaries
refuse them. The fence records `archive:through` with nothing archived, so an
existing backlog is archived before anything is deleted. A fenced store opened
without a policy, as a query-only, `--no-intake` or `--private-intake` daemon
opens it, keeps its fence and watermark with archiving held: no segment is
prepared, and only evidence the watermark covers can be retired. A fence without its
watermark, or a watermark without its fence, fails with `STORAGE_FAILURE`.
A store that was never fenced has archived nothing, so it deletes nothing:
expiry and pressure eviction hold at `ArchiveLag`, and disk use grows toward
`disk_budget` until an archive is configured and has committed segments. Each
expiry pass that retired or held evidence, and each eviction pass, writes one
structured journal line with its counts.

One gate guards every deletion. Expiry stops at the first due entry the watermark
does not cover, with frontier `ArchiveLag` and `ExpiryReport.archive_waiting` of 1,
because the watermark is a prefix of the receipt order and nothing after that
entry is covered either. An archive commit wakes expiry. Pressure eviction stops
at the first unarchived, unprotected entry with frontier `archiveLag`. If that
pass retired nothing, pressure reports phase `awaitingArchive` rather than
`blocked`. Ingest above the data allowance still receives `STORAGE_PRESSURE`.
Retirement asserts the gate itself; reaching unarchived evidence there is a
`STORAGE_FAILURE` that commits nothing. Pins only delay deletion: an archived
pinned record survives until its pin ends.

`Store::archive_intend` durably records the segment about to be written. Its
range must start at the first unarchived entry and match the catalog's
counts (`CONFLICT` otherwise), and must fit `max_segment_records`
(`RESOURCE_LIMIT`). Identical retries succeed. `Store::archive_commit(segment
id)` advances the watermark and removes the intent in one synchronized batch.
`Store::archive_state` reads both. A publication whose earliest receipt position
is at or before the watermark or the in-flight intent's end is refused with
`STORAGE_FAILURE`, and the message says to correct the clock.

Archive intent and watermark commits use the maintenance reserve for
filesystem admission, as do pressure reclamation commits. Ordinary writes
use the free-space floor. If the reserve is lower than the floor, reaching the
reserve lets the archive worker commit on a subsequent pass while writes can
still receive a floor refusal. If the floor is lower than the reserve, writes
can clear their filesystem check first while archive commits still wait for
the reserve. A reserve refusal returns `STORAGE_PRESSURE` with the reserve
diagnostic and leaves the watermark in place. The archive worker retries on
its configured interval.

Schema 63 adds the enum values `PressurePhase.awaitingArchive` and
`EvictionFrontier.archiveLag`. CLI and MCP status render them as
`awaiting_archive` and `archive_lag`. `Status.pressureStatus` reports `archiveConfigured` and `archiveHeld`
(`PressureStatus` ordinals 36 and 37), and `Status` reports `archiveHalvings`
(ordinal 63). `Status.archiveWorker` (ordinal 64) reports the worker; see
[Archive worker status](#archive-worker-status). Backlog age, the last
segment and a listing of held entries are not in the schema. The daemon journals a failed
pass and a held entry.

### Table rewrite status (schema 64)

Schema 64 adds `Status.recompression`, a `RecompressionStatus`. It reports the
running binary's table options `profile` and a `phase` of `running`, `paused`
or `complete`. It also reports `remainingBytes`, the table bytes of the
rewritten families still written under an older profile as of the last step,
and an optional `waiting` reason and latched `failure`. CLI and MCP status
render it as `recompression`, with `remaining_bytes` as a decimal string. A new
store reports `complete` with zero remaining bytes. A store whose files predate
the profile reports `running` until the rewrite finishes, or `paused` while a
step holds native rewriting off for pressure, the data allowance or the
free-space floor. `Store::recompress_step(now, settle)` observes progress and
turns RocksDB periodic compaction on or off without compacting anything
itself. `Store::recompression_status` reads the last observation.

### Live artifact pages (schema 66)

Schema 66 changes the live artifact listing, the one with no explicit selection,
from one immutable capture into pages read from the per-source artifact index. A page reads only
the rows it selects, so the listing answers at any store size. Explicit
selections keep one immutable capture, and the earlier statements still hold
for them.

How a page reads:

- A page walks the per-source artifact index (`source-artifact:`, see
  "Per-source counters and artifact index") from its position. With a source,
  it walks only that source's rows, seeking straight to the
  `--received-from` bound and stopping at `--received-before`, so it never reads
  or charges another source's rows, including recordless artifacts. Without a
  source it walks the index source by source in the same way, so an unfiltered
  page costs what its selected rows cost. Index rows are positions and are not
  charged.
- For each index row the page reads the artifact's entry and then its records
  through the entry's `record_ids`. For a parent whose entry was retired while
  pinned records survive, it reads those records through the source's record
  receipt index (`source-context-v1:`) at the parent's receipt time.
- Rows are ordered by source (an opaque per-source key order, not the label's
  order), then original receipt time, then artifact ID.
- A page stops at its page size, at most 31 rows. It charges each catalog row
  it reads against its own admission: the scan budget in entries and the
  32 MiB conservative catalog charge. Artifact rows are decoded without owning
  their record and chunk arrays.
- An artifact whose records exceed one page's admission spans pages, and the
  cursor resumes inside it. A page that exhausts its admission
  after reading a row ends early with a cursor, possibly with no rows. Only a
  page that cannot fit a single catalog row refuses with `RESOURCE_LIMIT`. The
  message names the page size, both bounds, the artifact and its receipt time.

What a page reports:

- Each page is its own lease, with its own snapshot ID, `as_of` and scan
  evidence. `ArtifactListPage.receiptWalk` marks such a page.
- `total_items` counts the rows delivered through that page, and `page_start`
  the rows before it. Diagnostic coverage covers the rows that page delivered or
  excluded.
- While a live listing continues, CLI and MCP render `matching_artifacts` as
  null, `answer_certainty` as `incomplete` and `coverage.catalog_complete` as
  false. Only the final page of one walk reports an exact count.
- Evidence received or retired between pages can appear in or leave later
  pages, but no row repeats.

Continuation:

- A cursor binds the selector and limits and continues after the page's last
  row, through `artifacts_list` or `result_next`. Continuing reads the store as
  it is then and publishes a new handle.
- The daemon releases the continued page's handle only after it renders the
  new page. A cursor the client already holds therefore survives an abandoned
  or failed continuation. After a rendered continuation it returns
  `RESULT_EXPIRED`. A reply lost after rendering still spends the cursor the
  client held, and the new page's handle lives out its lease.
- A retained record whose parent catalog was reclaimed appears under its
  parent's index row, at the parent's receipt time, with no origin. The index
  keeps that receipt time, so receipt filtering finds it.
- While the online `source-summary` migration is seeding the index, a live
  listing also lists the rows the migration still owes, so it answers as it will
  after the migration (see "Per-source counters and artifact index"). The listing
  reads those rows from a snapshot without the writer lock, a window of 32,768
  rows after its position at a time: when it starts, and when a continuation
  passes the window's end. Each window is read by a listing build (see "Listing
  builds"). A page stops before any row after the window, so no owed row is
  skipped. A row the migration has copied since is listed once, and an artifact
  retired since is skipped, as the finished index omits it.

While the migration is seeding, a `sources` listing reads the per-source counter rows and adds the counts the
migration still owes to them, from one immutable capture (see `sources_list` below). Its only read of the artifact
index is the missing-row probe: a source with counted entries and no counter row fails with `STORAGE_FAILURE`.

### Large artifacts (schema 65)

Sparrow has no configurable per-artifact limit. The server configuration no longer has `max_artifact_bytes`. A
configuration that still sets it refuses to start, and the error says to delete
the key. The disk budget, the maintenance reserve and the free-space floor still
bound what the store admits, and `max_records` still bounds the records in one
artifact.

One fixed bound remains until the v2 store format. It is the smaller of
two limits, and `MAX_IMPORT_BYTES` is derived from both, with a compile-time
assertion that ties the admitted chunk count to each:

- Expiry and eviction read an artifact's whole catalog row in one pass. The 32
  MiB pass catalog budget, less a 4 MiB reserve for the record row the pass reads
  with it, lets the row carry 129935 chunk identities, counting a record identity
  for each chunk. This bound binds.
- Publication commits an artifact's catalog in one atomic write batch of at most
  128 MiB, which carries every 64 KiB chunk identity four times: in the record
  rows, the artifact row, the saved publication receipt and the ingest receipt.
  That admits 438210 chunks.

`import_begin` therefore refuses a declared input above `MAX_IMPORT_BYTES`,
which is 8515420160 bytes (129935 chunks, about 7.93 GiB), before any byte is
uploaded. The refusal is a non-retryable `INVALID_ARGUMENT`: no retry can change
it. Its message states the bound in bytes and the remedy: split the input into
parts of at most that many bytes, import each part as its own request, then
import the manifest. The refusal is counted in `Status.importOverBoundRefusals`
(additive, in memory, since the daemon started), which names a caller that does
not split. A client learns the bound before it declares from
`Discovery.maxImportBytes` (additive field `@11`; an older daemon sends 0). No
schema version changes and no stored format changes; an older client reads the
refusal as an ordinary non-retryable domain error. An artifact of many small
records can still need more chunks or record identities than its size implies.
Layout preparation then refuses it with a non-retryable `RESOURCE_LIMIT` when its row would
exceed the retirement pass, and publication
checks again for layouts prepared earlier and refuses record rows that would
exceed the batch. An inline `ingest` is held to the same retirement check.
The v2 store format replaces the whole-row read and the single batch, and with them this
bound.

### RDF staging refusals are counted and named

An intake stages its RDF in memory before commit: at most 32 MiB of new dictionary
terms and 64 MiB of anticipated writes per batch (the RDF index rows and manifest, plus
the batch's other pending writes, so earlier records in the batch count). A graph that
would pass either is refused with the non-retryable `RESOURCE_LIMIT` ("RDF dictionary staging exceeds 32
MiB", "RDF write staging exceeds 64 MiB"). The refusal is counted where the write
raises it, so every intake path that stages through a counted write is covered:
inline `ingest`, record batches and the import publication's artifact graph. A
refused projection graph that an ingest absorbs into a failed projection state is
counted too, though no client sees an error; if the batch then commits, the record is
stored without its graph, but a later graph of the same batch can still be refused and
drop the whole batch, and that refusal counts again. The counter therefore names
refused graphs, not refused intakes: one client-visible refusal can add several
counts. A client retry of a refused intake adds its own. Upgrades and migrations
stage uncounted.

`Status.stagingRefusals` (field 62, additive; a reader that does not know it sees no
change) carries `refusals` (every refused graph since the daemon started, in memory),
and the latest refusal: `lastLimit` (`write` or `dictionary`), `lastSource` (the
artifact's source), `lastGraph` (the record, artifact or projection identity) and
`lastBytes` (the bytes the write anticipated). All are empty or 0 before the first.
CLI and MCP status render them as `staging_refusals`; `Store::properties` carries
them as `staging_refusals` and `staging_refused_last_*`.

The daemon journals one stderr line per refusal, with no record bytes:

```
sparrowd: rdf staging refused limit=write source="app" graph="record:..." anticipated_bytes=70123456 refusals_total=3
```

Every counted refusal writes its line; none is thinned. The line is written without
panicking, because it is written while the store's writer lock is held, and a failed
stderr write is dropped (the counter still holds the fact). Whether to stage an artifact's RDF in pieces or store it with
its graph deferred is separate work.

### Projection term limit

Projection stores each scalar JSON value of a record as an RDF literal, and refuses a
record whose encoded literal exceeds 65,536 bytes.

- **Term.** Each JSON string, number, boolean and null value of a stored record becomes a
  literal with datatype `xsd:string` and no language or direction. Its lexical form is the
  value's source text exactly as written: for a string, the bytes between its quotes, with
  escape sequences left undecoded.
- **Unit.** The length in bytes of the term's canonical JSON, the compact encoding of its
  kind, lexical form, datatype, language and direction. For a plain ASCII string this is
  the source text's length plus 117 bytes. Each backslash in the source text is escaped
  again in the canonical encoding, so an escape sequence costs more than its source length.
- **Limit.** 65,536 bytes, inclusive. A term of exactly 65,536 bytes projects.
- **Ingest.** Ingest does not check this limit. The record is stored with projection state
  `failed` and zero primary rows. `rdf` and `rdf_inspect` report
  `PROJECTION_FAILURE: projection resource-limit error: canonical term JSON exceeds the 65536-byte artifact limit`.
- **Boundaries.** A plain ASCII value of 65,419 bytes projects and 65,420 does not. A value
  of 65,415 characters followed by one double quote projects and 65,416 characters followed
  by one quote does not. Two-byte UTF-8 values follow the plain boundary in bytes.
- **What a sender must do.** Keep each value's source text, with escapes as written, so that
  its canonical encoding stays within 65,536 bytes. Split a longer value across records.
  Check `rdf_inspect` for `state` = `failed` to find a record that did not project.

### Archive worker status

`Status.archiveWorker` (field 64, additive; a reader that does not know it sees no change) is
an `ArchiveWorkerStatus`, a copy the worker publishes as each step ends. `status` reads the
copy and never waits on the worker or takes the store's writer lock, so a worker stuck on a
hung mount still reports where it stopped.

| Field | Ordinal | Meaning |
| --- | --- | --- |
| `phase` | 0 | `ArchivePhase`: `notConfigured` (no worker runs), `idle`, `preparing`, `writing` (root checks and file writes), `verifying` (read-back, decode and commit) or `holding` (the last pass failed and the worker waits to retry). |
| `through` | 1 | The durable `archive:through` watermark; empty before the first commit. The worker reads it, with `intentInFlight`, from the store when it starts and at the top of every pass, so status is right after a restart and on passes that fail before they choose a segment. |
| `intentInFlight` | 2 | A prepared segment is recorded and not yet committed. |
| `failure` | 3 | `OptionalArchiveFailure`: absent, or the last failed pass. |
| `restarts` | 4 | Passes that panicked since the daemon started. The worker journals each, records it as the `ARCHIVE_PANIC` failure with the panic message, and starts the next pass from the store's durable watermark. |
| `heldRecordId` | 5 | The record a hold stands on, from the last pass that reached its hold check; empty when the head is free. |
| `heldReason` | 6 | The hold's reason: `oversized` (the record's stored bytes exceed the segment bound). Empty when no record is held. |
| `lastSegmentMarked` | 7 | Records the last committed segment marked as projection absent (their RDF projection failed). Zero before the first commit. |
| `markedTotal` | 8 | Records marked across committed segments since the daemon started. |
| `lastMarkedRecordId` | 9 | The last record marked in a committed segment since the daemon started; empty before the first mark. |
| `lastMarkedReason` | 10 | The mark's reason, `projection_failed`; empty before the first mark. |

The fields at ordinals 5 to 10 are read from the copy the worker publishes; they reset to empty or zero
when the daemon restarts, like `restarts`.

`ArchiveFailure` carries `code` (ordinal 0: `ARCHIVE_VERIFY`, `ARCHIVE_IO`, `ARCHIVE_ROOT`,
`ARCHIVE_NOT_ON_MOUNT`, `ARCHIVE_OVERRAN`, `ARCHIVE_PANIC`, `INVALID_ARGUMENT`, or the store's own code such as
`STORAGE_PRESSURE`), `segment` (1: the segment file name, empty when the failure came before a
segment was chosen), `reason` (2: the cause, cut to 512 characters; the journal line holds it
whole) and `since` (3: an `OptionalInstant`, when the failure began, kept while the same code and
segment keep failing; absent while the clock could not be read, and filled in on the first pass
that reads it). A pass that ends without error clears
the failure and returns the phase to `idle`. CLI and MCP status render the field as
`archive_worker` with `phase`, `through`, `intent_in_flight`, `failure` (`code`, `segment`,
`reason`, `since` as an instant or null, or the whole failure null), `restarts` as a decimal
string, `held` (`record_id` and `reason`, or null when no record is held) and `marked`
(`last_segment` and `total` as decimal strings, and `last` as `record_id` and `reason`, or null
before the first mark).

### Instance role

A store records whether it is the live store or a scratch one in one metadata
row, `instance_role`, holding `production` or `scratch`. No record or segment
encoding changes. `Discovery.instanceRole` (field 16) and `Status.instanceRole`
(field 65) carry it as the enum `InstanceRole`: `unspecified` (0), `production`
(1) and `scratch` (2). Both fields are additive; a reader that does not know
them sees no change. A store with no row reports `unspecified` and behaves as
before. The Rust client decodes the discovery field as `Discovery.instance_role`,
and CLI and MCP status render the status field as `instance_role`. The ingest socket
admits `discover`, so a sender reads the role there: `sparrow SOCKET discover` prints
the connection's `store_id`, `schema_version` and `instance_role`. A sender that must
not reach the live store sends only when the role reads `scratch` and refuses
`production` and `unspecified`.

The server configuration key `instance_role` (`"production"` or `"scratch"`)
names the role. A store created while the key is set records the role in its
creation batch. At every open, a configured role that differs from the stored
role stops startup with a message naming both values, and a configured role
meeting a store with no row stops startup with a message saying so. No
operation changes a stored role. Stamping an existing store is a separate
operator step, the offline `sparrow-stamp` tool
([deployment](deployment.md#stamp-the-role)); the daemon never performs it. A daemon without the key accepts
any store.

### Receipts that were not recorded

`Status.receiptFailures` (field 72, additive; a reader that does not know it sees no change)
reports the accepted batches whose receipt is not in the sidecar of their segment
([Counters](segment-store.md#9-counters)). It is null on an instance without a segment store.

| Field | Meaning |
| --- | --- |
| `unrecorded` | The number of such batches since the daemon started, as an upper bound |
| `lastSegment` | The file name of the segment that holds the latest one |
| `lastCause` | `no_sidecar`: the segment has no sidecar that takes entries. `encoding`: the identity could not be encoded. `write`: the write failed. |
| `lastAt` | The receipt time of the latest one, in Unix milliseconds |

CLI and MCP status render it as `receipt_failures`, and `deploy/check.sh` fails while the count is
above zero.

### The segment store against its limits

`Status.segmentStore` (field 74, additive; a reader that does not know it sees no change) reports what
the segment store holds on its own disk and how far the archive is behind. It is null on an instance
without a segment store. The daemon keeps these figures in memory, so a status reads no segment for
them and waits on no writer.

| Field | Meaning |
| --- | --- |
| `closedBytes`, `closedSegments` | The file lengths and the number of the closed segments |
| `openBytes` | The file length of the open segment after its last flush |
| `unarchivedBytes`, `unarchivedSegments` | The closed segments without a recorded archive copy. Retention keeps them. |
| `oldestReceivedAt` | The receipt time of the oldest local record, in Unix milliseconds; 0 when there is none |
| `oldestUnarchivedAt` | The receipt time of the oldest record in a closed segment without an archive copy; 0 when there is none. Its age is the lag of the archive. |
| `keepBytes` | What a retention pass reduces the closed segments to while archived segments can go |
| `budgetBytes` | The disk budget. A write that would take the closed and open segments past it is refused. |
| `refusedPressure` | The write requests refused for free space or for the budget since the daemon started |

CLI and MCP status render it as `segment_store`.

### Error answers by operation

`Status.refusals` (field 73, additive; a reader that does not know it sees no change) counts the error
answers of the daemon since its process started, one row for each combination that occurred. A restart
starts the counts again. An in-process store reopen keeps them.

| Field | Meaning |
| --- | --- |
| `operation` | The method in snake case, such as `ingest` or `discover` |
| `code` | The error code of the answer, or one of the two codes below for a SPARQL query |
| `retryable` | Whether the answer said that a retry can succeed. `false` is a permanent refusal. |
| `count` | The number of such answers |

A SPARQL query or explanation that reaches one of its limits counts as `QUERY_STOPPED`, also when its
answer holds a partial result, or a failure with `RESOURCE_LIMIT`. It counts once, with its first page;
`result_next` adds nothing for the later pages. One that the engine rejects counts as `QUERY_REJECTED`,
and the answer to the client carries the engine's own code.

A row counts answers and not records. A producer keeps a batch that was refused with a retryable
answer, so its count is not a loss. An answer that did not reach the client is counted, and the
client sees that attempt as uncertain. An error of a capability that a call returned, such as a live
tail or a session, is not counted there; a session counts its own operations. Calls that end with an
exception of the protocol, such as a method the daemon does not have, are not counted.

The daemon writes the new counts to its journal as one line, at most once a minute, and the rest when it
stops. The line and the
rows name no caller, source or payload. CLI and MCP status render the rows as `refusals`.

### Archive prepare halvings and the daemon's library warnings

`Status.archiveHalvings` (field 63, additive; a reader that does not know it sees no
change) counts the times an archive prepare halved its range after an encode error since
the daemon started. Each halving counts, so one prepare can add several. It is in memory
and restarts at zero. CLI and MCP status render it as `archive_halvings`; `Store::properties`
carries it under the same name.

When a prepare returns fewer entries than it selected, the worker writes one stderr line:

```
sparrowd: archive prepare shortened selected=10000 kept=5000 first_code=RESULT_EXPIRED halvings_total=3
```

`first_code` is the code of the first halving of that prepare; a later halving may have had
another, and each halving is warned with its own code. The daemon installs a `tracing`
subscriber that writes warnings and errors from the storage library (`sparrow_core`) to
stderr, one event per line with no timestamp (the journal adds one) and with line breaks in
a field written as `\n`. The daemon's own warnings are not written by it; they have the
`sparrowd:` lines above.

### Bulk producer imports

Use `sparrow_client::bulk::BulkImporter` from an ordinary Tokio runtime. Give
`BulkConfig::new` the producer endpoint and an absolute private staging
directory. A job ID identifies one input and its source and format across
process restarts. One process at a time holds its journal. Use distinct IDs for
distinct occurrences, including two files with identical bytes.

`import_file` imports a completed file. `import_files` accepts an iterator and
yields each input and its result as it finishes, with bounded concurrency.
`open` exposes the same per-input job for progress, local staging and recovery.
`stage_file` keeps the caller's file and verifies its original inode, length
and mutation clocks around reads. A file within the staging allowance can be
fully staged while Sparrow is offline. Larger files stop reading at the allowance
and continue as Sparrow confirms ranges. Reopen a partial file job with the same
unchanged file. Once EOF is staged, repeating `import_file` with that job ID
uses the retained snapshot. Published ranges remain visible if a later source read fails.

`stage_stream(offset, reader)` accepts Tokio `AsyncRead`. Reattach an upstream
source at the job's durably staged offset after interruption. The process can
recover bytes through that offset. A pipe's upstream must supply any bytes it
handed the reader past that boundary. Complete lines can reach Sparrow before
EOF. Long lines split into opaque fragments under the range bound. Only EOF
finishes a final unterminated line. The input retains its original bytes,
including binary values, and each range receipt identifies its source offsets.

`BulkJob::progress` observes locally staged bytes, the contiguous remote durable
prefix, receipt count, and the latest retry or refusal. `upload_progress`
exposes the native received, prepared and raw-chunk checkpoints for an active
upload. `receipt(index)` returns one durable range receipt. `finish` waits for
the whole input and returns its store, artifact, byte length and range count.
Small multipart inputs produce a `sparrow.parts/1` manifest. Longer inputs
publish bounded `sparrow.bulk-window/1` manifests during the import. Each
window names its previous window's artifact, absolute byte range, first part
ordinal, and ordered `parts`. The final window sets `complete`. Follow the
previous links and concatenate the data artifacts in ascending source-offset
order. Each window and data artifact follows the store's retention policy from
its own publication time. Window sizing obeys the discovered manifest bounds.

The local journal keeps at most eight current range receipts. After a window
is certified, `last_window` points to its artifact and `first_local_range`
marks the start of the remaining local receipts. Each range receipt and its
confirmed offset commit in one local transaction. When EOF follows a single
certified range, the job can finish offline. The input's completion
record and the final window's local receipts survive reopening. `close` stops
a worker and waits for it to release the input for another process.

Bulk jobs have their own worker threads, connections and byte quotas. The
defaults are two active jobs, 128 MiB of outstanding bytes per job and a
256 KiB stream range. Each reader prefetches up to 64 KiB after reserving room.
Bulk operations leave ordinary log admission and its queue available. Once
discovery succeeds the journal binds the persistent store. Before sending
`importPublish` the uploader syncs the native import identity. An unknown
publication retries that same native import on the same store. If its receipt
has expired, the job retains its pending input and reports the refusal. Input
blocks become reclaimable after their certified range receipt is on disk.

Run `cargo run -p sparrow-client --example bulk -- ENDPOINT ABSOLUTE_SPOOL JOB_ID [FILE]`
for a completed file or a new input arriving on stdin.

### Part sets for consume roots

A consume-root file above what one artifact can hold is published as a part set.
Discovery and status report the configured `maxRecordsPerArtifact`. Consume roots
and SDK bulk imports limit each part to the smaller of that count and the storage
metadata ceiling of 32,768 records. A file can need several parts on record count
alone even when its bytes fit in one import.

Discovery also reports `maxImportBytes @11`, `rawRecordBytes @12` (the longest
record a layout keeps whole) and the joint retirement bound. Each record costs one
chunk per 65,536 bytes, rounded up. Layout refuses the artifact with non-retryable
`RESOURCE_LIMIT` if `retireChunkCharge * chunks + retireRecordCharge * records`
exceeds `retireRowBudget`. An older daemon sends zero for the byte and retirement
limits. A consume root then keeps the single path for files within the advertised
import bound or when that bound is unknown.

The cut lives in `sparrow_client::parts` (`next_cut`). A `jsonl` or `log` part
holds whole lines while the byte bound, the record limit and the joint bound all
hold, counting each line as the layout does, terminator included. A line too
large to fit alone is cut raw, and the pieces that begin or end inside it are
stored `opaque`. Every other format (`json`, `markdown`, `syslog`, `opaque`) is cut
into raw parts stored `opaque`, so nothing parses a fragment. A syslog part is at most
the 65536-byte syslog packet limit: the daemon stores one syslog artifact as one packet,
so a syslog file above that limit (and within the import bound) is cut at the limit, and a
syslog file at or under it keeps the single path. The packet limit is the daemon's own
constant, named by the consume worker; discovery does not advertise it. Part `k` of claim
`consume:{H}` is the ordinary staged import `consumeset:{H}.part{k:010}` under the
claim's source; its records are readable as soon as it publishes. The manifest,
ingested last and durably as `consumeset:{H}.manifest` in format `json`, is
`{"schema":"sparrow.parts/1","set","source","format","byte_length","parts":[{"index","start","length","format","artifact"}]}`
with the original format and each part's range, stored format and artifact id in
order. The manifest alone defines the set: a reader that needs the file reads the
listed artifacts in order and concatenates their bytes.

For a part-set claim, the journal's `published_artifact` and a handoff receipt's
`artifact_id` name the manifest. Use the import ID from `watch claims` to read
it through ingestion status. Ingestion status by import, request or handoff
reports the durable JSON manifest as the accepted artifact, with
`accepted.kind = "ordered_set"` and no staging. The ordinary import operations
(begin, get, admit, cancel and publish) refuse with `CONFLICT` naming the manifest. The manifest's
receipt is kept while the claim's active or completed journal exists, not only
for the retry window. A `consumeset:` request id is refused `INVALID_ARGUMENT` to
an ingest-socket caller, and a manifest receipt that carries an intake is refused
as proof.

`Client::import_open_file_with_progress` uploads as `Client::import_open_file`
does and reports each durable progress raise to a sink, so a caller that drops the
upload at a deadline still knows how far it got.

Limits of the part path:

- On a daemon without the retirement numbers, a dense file within the byte bound
  is uploaded whole before layout refuses it; the worker names the missing values
  in the attempt text. A file above a known `maxImportBytes` whose other values are
  missing is held, named and never uploaded.
- A part whose staging lease lapsed answers `IMPORT_EXPIRED`; it is never
  permanent. Once reclamation deletes its row, the part begins again from byte zero
  under the same request id and publishes under a new artifact id; the manifest
  lists the ids finally published. Every attempt reads the daemon's recorded parts
  first (`ingestPartReceipt`, by request id) and never trusts a cached answer: a part
  the daemon holds is listed without a read, a hash or a begin, and only the parts after
  them are cut, under the limits as they stand now. A part's receipt is kept while its
  claim's journal exists, so a part published before a restart, even after a stall of
  more than two days, returns its saved receipt for as long as its artifact is stored,
  and its records are not stored twice.
- While the claim is pending, a part whose artifact is evicted or deleted is sent again
  from the claim's source under the same request id, and its bytes come back under a
  new publication time. It is sent again only once no record of the old artifact is
  still stored: while eviction has retired some of its records and not the rest, the
  claim is pending and nothing is sent, so no record is read twice. Time expiry still
  runs from each part's own publication, so the earliest part can expire or be
  evicted before the manifest; a part past its time but not yet swept is listed, not
  sent again. The artifact of a claim's single path, and of a manifest accepted and not
  yet recorded, is held against eviction until the source is removed; set parts are not
  held. Removal checks the manifest proof, not that each listed part is still stored.
- A part whose recorded span the limits as they stand no longer admit cannot be cut
  again, because later parts start where it ends; the claim stays pending until limits
  that admit that span are restored. A draft at the frontier that the limits no longer
  admit, or whose bytes are not the file's, is cancelled and waited for, then cut again
  at its index. A daemon without `ingestPartReceipt` leaves every unrecorded claim pending
  with a named text until it has the method.
- The choice between the single path and a split is not durable for a claim with
  no recorded state; a claim whose manifest is accepted or recorded never plans
  again, and a recorded single-path claim returns its saved receipt.
- A part holds an import slot until reclaimed, so a fast set can meet
  "journals occupied", which the worker retries.
- A claim that began single-path staging and is later recorded as a set has that
  staging row released by the next reclaim pass.
- Retiring an unrecorded set claim whose source is gone leaves its parts as
  ordinary artifacts with no manifest; after the two-day receipt window their
  order is lost. The retirement reason should name the parts left behind.
- An operator who raises `max_records` far enough can meet the 128 MiB publish
  batch refusal after a whole part was uploaded; it is retryable, so the worker
  repeats it.

Every expiry and eviction pass also reads every pin row, expired rows included,
before any artifact. That capture has its own 64 MiB budget, apart from the
artifact's share, so pins cannot crowd out an artifact row. Admission charges
27,648 bytes per pin row and 1,376 bytes per member against that one budget.
The production visit limit covers even the row-only bound. Creating or extending
a pin beyond the admission limits fails with `RESOURCE_LIMIT`, which names the
budget and the store's current row and member totals. Expired rows count until
expiry deletes them. Release does not require pin catalog capacity.

`MAX_PINS` is the row-only upper bound of 2,427 in the default budget. A
catalog of one-member pins fits up to 2,312 rows. `MAX_PINNED_MEMBERS` is the
upper bound of 48,750 members after charging one row. Every additional row
uses part of that capacity. The configured per-collection membership limit
and the paged pin-read governor apply separately.

A larger artifact ingests through the staged import: the CLI `ingest` command,
completed-file consumption and the SDK `import_file` calls append it in 64 KiB
chunks. Sealing, layout, preparation and publication each read the staged chunks
one at a time. A record above 16 MiB is stored raw in pages of 128 chunks, with
a recorded projection failure instead of a JSON projection. A record above
128 MiB (2048 chunks) is laid out as consecutive raw records: every piece but
the last holds 112 MiB, and the last holds more than 16 MiB and at most
128 MiB. Each record's chunk manifest then fits one retirement pass and one
catalog read. An artifact admitted under `MAX_IMPORT_BYTES` and the layout check
fits one pass alongside a record row, and pins stay within their own budget, so expiry
and eviction retire the pieces and their artifact in bounded passes.
Stores laid out before this change keep their records; only new layouts split.
No step holds more than 16 MiB of an artifact's bytes in memory. Sealing,
layout and publication of an input of many GiB each run as one call, so they
can outlast the 45-second consumption deadline; resumable steps are also part
of the v2 store format.

One inline `ingest` message, and the single write batch behind it, carries at
most 16 MiB. That fixed bound protects the daemon's memory. A larger inline
message is refused with `INVALID_ARGUMENT`, which is not retryable, and the message names the staged
import. The SDK `ingest` and `ingest_with_durability` calls stream any larger
input through the staged import, and the receipt is durable whatever durability
was requested. The bound is advertised as `Discovery.maxInlineArtifactBytes`
and `Status.maxInlineArtifactBytes`; CLI and MCP status render it as
`max_inline_artifact_bytes`. These replace `maxArtifactBytes` at the same
ordinals, so the schema advances to 65, and older endpoints fail the exact
schema discovery check. The store format is unchanged.

Byte reads of a record, or of an artifact with at most one record, go straight
to the chunk that holds the requested offset. An artifact with several records
finds the record holding the offset by a binary search over its ordered record
rows, then seeks within that record, so a document split into raw records reads
back byte-exact. Besides the requested chunks, every artifact read decodes the
whole artifact row once, about 8.7 MB of chunk identities at the bound, and a
few record rows. A tail capture keeps its
fixed 1 MiB window. The archive's `max_segment_bytes` is a closing target from
1 MiB to 256 MiB, and an entry larger than the target is archived in a segment
of its own; see [the archive format](archive-format.md).

### Systemd journal export import

Use a completed systemd Journal Export Format file for the `journal-export`
CLI input format.

```sh
journalctl --file input.journal --output=export > input.export
sparrow /path/to/rpc.sock ingest REQUEST_ID SOURCE journal-export input.export
```

Use a dedicated source and connect through a socket that grants the full
capability. The CLI registers immutable diagnostic pointers before upload.
The ingest-only socket and anonymous TCP refuse that registration. The CLI
derives service from a single usable `_SYSTEMD_UNIT`, falling back to
`SYSLOG_IDENTIFIER`, host from `_HOSTNAME`, and severity from the
single-character `PRIORITY` value `0` through `7`.
Each diagnostic needs a nonempty UTF-8 value of at most 512 bytes. Conflicting
source mappings refuse the import.

Each entry becomes one JSON Lines record. The `journal_fields` array retains
field names, repeats and order. UTF-8 values, including multiline messages,
use `text`. Other values use standard `base64`. Original journal timestamps
remain among the fields. Record receipts and byte reads refer to the normalized
JSON Lines artifact. Text search indexes the decoded text, and records queries
can filter on the interpreted diagnostic fields.

The CLI parses the entire export into a private temporary file before upload.
Each entry can occupy at most 1 MiB in the export and contain at most 1,024
fields. A malformed or truncated entry stops the import with an entry number.
For larger imports, split the export on entry boundaries so each normalized
file fits the daemon's staged import limits, and give each completed file its
own request ID. Retry the same completed export with the original request ID.


### Systemd journal forwarding

`sparrow-journal --config FILE system|user` follows one systemd journal instance and
sends each entry to Sparrow through lossless-confirmed delivery. The `system` instance
writes source `journal.system`, and the `user` instance writes `journal.user`. The
configuration file is strict TOML with five keys: `socket` and `state_dir`, both
absolute, `spool_max_bytes`, the spool budget, which defaults to 1 GiB, and
`exclude_units` and `forward_units`, lists of unit names, which default to empty. Each instance
keeps its spool in `state_dir/<instance>/spool` and its cursor file in
`state_dir/<instance>/cursor`.

Each entry is one producer event named `journal_entry`, with the source as its target.
Its time is `__REALTIME_TIMESTAMP` in milliseconds. Its level comes from `PRIORITY`:
0 to 3 are `Error`, 4 is `Warn`, 5 and 6 are `Info`, and 7 is `Debug`. An entry without
`PRIORITY` is `Info`. The fields follow this order:

| Position | Field | Content |
| --- | --- | --- |
| 0 | `service` | `_SYSTEMD_USER_UNIT`, then `_SYSTEMD_UNIT`, then `SYSLOG_IDENTIFIER`, then `_COMM` |
| 1 | `host` | `_HOSTNAME` |
| 2 | `severity` | The `PRIORITY` name, from `emerg` to `debug` |
| 3 | `message` | `MESSAGE`, as text or bytes |
| 4 | `journal_cursor` | `__CURSOR` |

The remaining fields follow in export order, without `MESSAGE` and `__CURSOR`, up to
128 fields in total. Each field is text when journald exported it as text and holds
valid UTF-8, and bytes otherwise.

An event over the 64 KiB bound keeps its fixed fields. Its message is cut to the longest
prefix that fits, at a UTF-8 boundary for text. The event then carries `message_truncated`
(true), `message_bytes` (the full length) and `message_blake3` (the BLAKE3 digest of the
full message). Fields that do not fit are left out and counted. Entries from a
`sparrow-journal@` unit are not forwarded and are counted as skipped.

An entry that cannot be forwarded costs that entry and nothing after it. Such an entry has
more than 1 MiB of fields, has no text `__CURSOR`, has no usable `__REALTIME_TIMESTAMP`, has a
`PRIORITY` that is not from 0 to 7, or has fixed fields that exceed the event bound. The
forwarder skips it, counts it as `unreadable`, and writes one JSON line to stderr with the count
and, in `skipped`, the reason and the entry's cursor, or the cursor before it when it has none.
The line does not hold the entry's text. The entry is not stored elsewhere and not tried again,
though a restart whose cursor lies before it reads and logs it again. An entry over 1 MiB is
read past without being held in memory, and counts as `unreadable` even when its unit is in
`exclude_units`.

Entries of a unit in `exclude_units` are not forwarded and are counted as `excluded`. An
entry belongs to a unit when `_SYSTEMD_UNIT`, `_SYSTEMD_USER_UNIT`, `COREDUMP_UNIT`,
`COREDUMP_USER_UNIT`, `OBJECT_SYSTEMD_UNIT` or `OBJECT_SYSTEMD_USER_UNIT` holds that name. One
`*` in a name stands for any text: `job@*.service` covers every instance of a template, and
`session-*.scope` every login session. This covers every process in the unit's control group,
nested groups included, and crash records that name the unit. The service manager's own lines
about the unit, such as its start and stop, are still forwarded. A name must end in `.service`
or `.scope` and hold at most one `*`, and a template is written `job@*.service`, not
`job@.service`. The forwarder refuses to start on any other name, because that name would
exclude nothing. A misspelled name that meets those rules is accepted
and excludes nothing, and so does an alias. Take the name from `systemctl show -p Id --value UNIT`,
and put it in single quotes when it holds a backslash.

`forward_units` names the exceptions: units whose own output is forwarded although a name in
`exclude_units` covers them. Use it to keep a whole family excluded, with each new unit of it,
and to forward one member. Each is an exact name without `*`, ending in `.service` or `.scope`.
It frees only entries whose `_SYSTEMD_UNIT` or `_SYSTEMD_USER_UNIT` is that name. A crash record
that describes the unit stays excluded, because it can carry a command line. A misspelled
exception leaves the unit excluded. The forwarder refuses to start when both lists hold the
same name. An exception does not free a user unit whose user manager is excluded, as with
`user@*.service`.

The journal cannot name the unit of a process that exits right after it logs. While
`exclude_units` is not empty, an entry that has neither `_SYSTEMD_UNIT` nor
`_SYSTEMD_USER_UNIT` is not forwarded, unless its `_TRANSPORT` is `kernel` or `driver`. It is
counted as `unattributed`.

The configuration is read at start, and entries already in the spool are delivered whatever it
says. To exclude a unit whose entries may be in the spool, stop the forwarder, rename
`state_dir/<instance>/spool`, then start it: it reads the journal again from the cursor file
through the new list. Entries that were delivered already stay in the store. An entry that is
not forwarded does not move the cursor. After an exclusion is removed or a name is added to
`forward_units`, a restart can forward that unit's entries from after the last confirmed cursor.
Make that change only once the cursor is past the last entry that must not be sent: let the
forwarder run with the old list until then.

The forwarder resumes after the spool's accepted cursor. With no spool, it resumes after
the cursor file. With neither, it starts at the journal's tail, and it does not import
earlier history. The cursor file holds the daemon's confirmed cursor and is replaced
atomically at most once a second, so it never names an entry the daemon has not
confirmed.

On each start, the forwarder defines the source's diagnostic mapping with
`service` at `/fields/0/value`, `host` at `/fields/1/value` and `severity` at
`/fields/2/value`. The definition is idempotent. The forwarder retries until the daemon
accepts it, and it reads no entries before then.

When the spool has no room, the forwarder waits and offers the same event again, so it
never drops an entry. It exits with a nonzero status on a break in the export framing,
where the next entry cannot be found, a binary field that declares more than 768 MiB, a
refused spool, a held delivery, or the end of the `journalctl` output. Each failure
names the step that failed, and a restart resumes from the cursor.

Every minute the forwarder writes one JSON line to stderr with the counts since its start:
`instance`, `read`, `spooled`, `confirmed`, `skipped_own`, `excluded`, `unattributed`, `truncated`,
`omitted_fields`, `unreadable`, `spool_bytes` and `held`. `held` is `null` or the message of the
failure holding the delivery.

### CLI ingestion and verification of ordered part sets

`sparrow SOCKET ingest REQUEST_ID SOURCE FORMAT FILE` returns the ordinary
artifact receipt when a completed file fits in one import. When it needs
several imports, the CLI uses the shared part planner and returns a
`manifest` receipt followed by a `parts` array in byte order. Each entry
contains `index`, `start`, `byte_length`, `format` and `artifact_id`. The
manifest uses the original request ID and source. The CLI publishes it only
after receiving durable receipts for all parts. The file stays at its original
path on success, refusal and interruption.

Resume with the same request, source, format, original file and local state
directory. The per-store journal lives under
`sparrow-client/file-sets` in the [state directory](#configured-spool). It preserves the completed prefix and the original
publication identity. Retry an uncertain publication within the daemon's
48-hour retry window. Once an unconfirmed part's native attempt has expired
and been reclaimed, the CLI re-offers it under the same request ID.
It retains the certified prefix and original file. When a part committed and
its reply was lost, re-offering after receipt expiry can create another
occurrence. An unresolved final manifest publication keeps its ticket and
reports the refusal after expiry. A completed journal returns the same
original receipt on repetition, while each artifact remains subject to the
store's independent retention rules.

### Receipt intake on replayed publications

The SDK's `ArtifactReceipt` has no `intake` field. An accepted wire artifact carries
optional intake provenance, which the SDK drops when it decodes the reply. Two paths
build the receipt, and they do not share that value:

- Initial publication of an ordered file takes the intake from the import manifest
  (`ImportManifest.intake`).
- A replay of a completed ordered file rebuilds the receipt from the SDK's local
  completion certificate. That certificate has a strict schema and holds no intake
  provenance. An older client rejects unknown certificate fields, so the certificate
  cannot gain the field without a compatible journal change.

The daemon's accepted-ingest retry rebuilds its receipt from the saved ingest receipt,
which also omits the manifest's intake. It compares the saved producer, tail and receiver
provenance with the retried request and returns `CONFLICT` on a mismatch. It does not
compare intake.

A receipt that carries intake would therefore differ between initial publication and
replay. Adding the field to `ArtifactReceipt` requires that the certificate and the saved
ingest receipt both store intake, so that every path reads the same value.

Run `sparrow SOCKET parts verify SOURCE MANIFEST_ARTIFACT_ID` for a
`sparrow.parts/1` manifest. It checks each member against the current artifact
listing and reports its ordinal and ID with a status of available, missing,
unavailable or mismatched. A partial set produces the report and a nonzero
exit status. Retention can run between verification and readback.

Append `--match-stdin` and give the command the original bytes on standard
input to also compare each span against its durable artifact digest. The report
includes `matches_input`. A changed, short or longer input fails, as does an
unavailable manifest or member.

### Query-only daemon (schema 67)

`sparrowd --config FILE --query-only`, or `query_only = true` in the server
configuration, opens a store to serve reads only. It exists so that a copy of a
store, such as a backup, can be opened and queried. A copy's watch catalog names
the live intake folders, and a normal daemon on the copy would consume them.

A query-only daemon starts no consume or tail worker, syslog listener, TCP
listener or maintenance worker. No periodic buffered flush, expiry, pressure
eviction, import reclamation or table rewrite runs, so retention and eviction
never change the store. The shutdown flush still runs. A configuration that also sets `consume`, `syslog`,
`rpc_tcp_address` or `archive` refuses to start before the store is opened, and
the error names the conflicting key. A store fenced for archiving opens with
archiving held: no segment is written, and its archive watermark stays in force.

The daemon serves the Unix socket. Every read answers exactly as a normal
daemon's does. `watchList` and `Status.consumeWatches` report the stored watch
catalog, but no root is opened. Each watch reports coverage `reconciling`, no
directories or candidates, its pending claims from the stored journals, and no
worker counters.

One gate, `sparrow_server::query_only::WriteGate`, wraps the service of every
connection: Unix connections, CHAP sessions and the anonymous TCP gate's
forwards. It classifies every operation once. It forwards each read, and on a
query-only daemon it refuses each write before decoding its request. The writes are `ingest`, `eventsIngest`, `importBegin` through
`importCancel` (except `importGet`), `flush`, `pin`, `pinRenew`, `pinRelease`,
`watchPut`, `watchRemove`, `watchClaimRetire`, `watchHandoff`, `tailFinish`,
`sourceTimeDefine` and `diagnosticDefine`. Each returns the typed error `READ_ONLY`, whose message says
the daemon is in query-only mode. `resultRelease` stays a read: it releases a
query capture held in memory and writes nothing to the store. An operation added
to the schema without a decision in the gate returns Cap'n Proto
`unimplemented`.

A query-only daemon still modifies the store directory, so open only a
disposable copy, never the only one. An open whose source-context cache is
stale resets it with one range deletion in the fence batch (see "Single
context capture admission"); an open of a current store leaves it alone. Opening also applies any catalog upgrade that
a store written by an older image still needs, and RocksDB writes its own files
in `data_dir` (the write-ahead log, `MANIFEST`, `OPTIONS` and `LOG`). It replays
a write-ahead log left by an unclean stop and may compact the files that replay
flushes. At shutdown the daemon synchronizes and flushes every column family into
new table files. None of this adds or removes evidence: record, artifact and
payload chunk rows are unchanged, so `Status.uniquePayloadChunks` reads the same
as when the store was closed. Opening a store last written by the schema 62
image left its format, `sparrow.store/92`, unchanged under schema 68. Since
schema 69, any open, query-only included, fences the store for the online
migrations (see "Online store migrations") in one synchronized batch, lifting
that format to `/202`. A query-only daemon runs no migration page: it answers
through the pending read paths and its `status` reports each migration's
progress where the copy left it. A store that still owes the
table rewrite reports `recompression` as `running`, but the rewrite never runs.
The daemon sets `data_dir` to mode 0710, creates its socket name and removes it
at shutdown. The accept loop checks its Unix socket names once a second: a name removed
while the daemon runs is bound again at once with its mode (and, for the ingest socket,
its directory, group and mode checks), and journaled as `sparrowd: local endpoint PATH
was removed; bound it again`. The start's liveness rules hold: a name another live
listener answers on, or that is not a socket, is preserved and journaled once while it
lasts, and a socket left on the name is replaced only after a refused connection proves
it dead. Every daemon, query-only or not, logs
`sparrowd: closed store=ID unique_payload_chunks=N` once its workers have stopped
and its final flush has succeeded. A later shutdown error can still follow it. Query captures use anonymous temporary files that leave no name
behind.

Schema 67 adds `Status.queryOnly`, true in this mode, and
`Status.retentionSeconds`, how long an unpinned record is retained after it is
received (`sparrow_core::RETENTION_MS`, 30 days). CLI and MCP status render them
as `query_only` and `retention_seconds`, the latter as a decimal string.

`sparrowd --config FILE --no-intake` opens a store writable with its
maintenance worker, so a disposable copy can run its online migrations, but
starts no intake. Like a query-only daemon, it starts no consume worker and
reports the stored watch catalog without opening any root, and its
configuration may not set `consume`, `syslog`, `rpc_tcp_address`,
`ingest_socket_path` or `archive`. The refusal names the key. The mode has no
configuration key and cannot be combined with query-only mode. Reads and
writes on its Unix socket are served as by a normal daemon, and
`Status.queryOnly` is false. If its maintenance worker ends, the daemon exits
with an error, as a normal daemon does. The startup line reports
`query_only=false intake=false`.

`sparrowd --config FILE --private-intake DIR` opens a disposable copy of a
store writable with its maintenance worker and its watches. Every stored watch
definition, and every definition `watchPut` accepts, is rebound to `DIR/NAME`,
where `NAME` is the final component of its root, before any root opens; a root
without a final component refuses the open, or the put with
`INVALID_ARGUMENT`. So does a configured root that is `DIR`, lies under it or
holds it: rebinding would then reach that root itself, or put the private
roots inside a root another daemon consumes. Paths are compared canonically,
and a configured root present on the host is also compared by device and
inode with `DIR`, its ancestors and `DIR/NAME`, so a bind mount or other alias
of the root is refused too. Two configured roots with one final component
would share a private root, so they refuse the open, or the put with
`INVALID_ARGUMENT`, naming both. Never point `DIR` at a live
intake directory or its parent; the refusal covers the configured roots
only, so use a fresh scratch directory. The rebinding is held in memory: a
later watch mutation persists the configured roots, never the private ones,
so the catalog keeps naming where its watches consume. A consume or
tail claim bound to another root identity, such as the original root's, does
not refuse the open in this mode and is never recovered: each recovery refuses
a claim of another root, which becomes the watch's failure. An active tail
generation of another root is never resumed, adopted or given a gap; a file
under the private root that reuses its file identity is refused. "Another root" is
decided by the root inode alone, as everywhere a stored identity is compared: if
`DIR/NAME` happens to have the original root's inode, the original's claims and
generations are treated as the private root's own, within the disposable copy. The configuration
may not set `consume`, `syslog`, `rpc_tcp_address` or `archive`, and the
refusal names the key; `ingest_socket_path` is allowed. The mode cannot be
combined with query-only mode. The startup line reports
`query_only=false intake=private`.

### Receipt-time event fallback (schema 69)

A record whose source profile yields no event time is placed on the event
timeline at its receipt time, and every such placement is marked as a fallback.
The basis is `source` when the source profile supplied the instant and `receipt`
otherwise. The fallback is derived at read time from the record's `received_at`.
Stored records and source profiles are unchanged, and the stored unknown reason
stays inspectable.

The Cap'n Proto shape is unchanged in structure: the `EventTime` union variant is
the basis (`known` is `source`, `unknown` is `receipt`). Schema 69 adds
`UnknownEventTime.fallback`, the receipt instant that places the record, and
`RecordsResults.eventTimeFallback`, the count of qualified records an event-time
read placed by receipt time (0 for a receipt-time read). Older endpoints fail the
exact schema discovery check.

For event-clock queries, each core `Store::records_query` JSON row includes
`event_time.basis` with the clock that supplies its placement. The row retains
the original event-time evidence, including the reason for an unknown source
instant.

The CLI and MCP JSON shape for record output (`records`, `record`, `context`)
renders the basis explicitly as `event_time.basis`. A `source` basis keeps
`instant` and its source evidence. A `receipt` basis adds `fallback_instant`
beside the original `state`, `reason` and `profile_id`, and never sets `instant`.
An event-time records read reports top-level `event_time_fallback` as a decimal
string. Correlation profile `sparrow-correlation/2` and the RDF vocabulary below
carry the same law.

Receipt-time fallback triples are derived at read time and are not stored.
A reader serves `eventTimeFallback` (the record's `received_at`) and
`eventTimeBasis` from each selected record metadata graph that has no source
`eventTime` and whose stored rows lack `eventTimeFallback`, so a graph written
without them answers exactly as one that stores them. Ingest writes none. The
online backfill that once rewrote every retained record graph to store them
(`event-fallback-rdf-upgrade`) is removed: it cost about 190 key writes per
graph and the compaction debt behind them, and the derivation it duplicated is
the one reading path. Graphs that already carry the facts, from the backfill or
an earlier writer, keep them and are served as stored; nothing is rewritten or
deleted. The store format keeps its fallback writer family, `sparrow.store/132`
to `/186`, which lifts each tracing, log time, archive and intake family by 55
and keeps its switches, so binaries older than schema 69 still refuse the store
rather than publish graphs without the facts. The switch is one-way: the schema 71
image that predates the derivation opens the store, does not derive the facts for graphs written
without them, and so serves such graphs without the receipt-time facts. Opening a store that
carries the backfill's checkpoint, finished or pending, applies no migration
and rewrites nothing; the checkpoint and its counter row stay as inert keys.

### Owner-to-graph index (store format)

Every graph declaration has an owner-to-graph row, written and deleted with it,
which scoped SPARQL reads use to find their graphs (see the cost rule under
SPARQL below). Opening a store written before this index first moves the store
format to an owner-graph writer family, `sparrow.store/187` to `/241`, which lifts
each event fallback family by 55 and keeps its log time, archive and intake
switches, so older binaries refuse the store. The same synchronized batch
clears any existing owner-to-graph rows and seeds the rebuild checkpoint.
This removes orphan mirrors left when an older writer retires declarations
after an interrupted upgrade. This cleanup runs when the fence is installed.
A resumable online job
(`owner-graph-index-upgrade`, see "Online store migrations") then copies every
existing declaration in durable pages of 65,536, each committed with its
frontier, so a restart resumes after the last committed page. It reads only
declaration keys, so a graph prepared by an unfinished staged import is covered
before its publication. The build reads each declaration once and writes one
small row for it. While the build is pending, scoped SPARQL combines the
mirrors with declarations after the build frontier from the same snapshot.

### Online store migrations (schema 69)

Opening a store that owes the schema 69 migrations applies the writer fences
and seeds the checkpoints in one synchronized batch, then serves; the open does
not wait for any job. The joined maintenance worker runs them as one duty,
`store-counters` first (see "Store counters"), then `source-summary` (see
"Per-source counters and artifact index"), `payload-index` (see "Payload id index"), `owner-summary` (see "Per-owner payload summary"), `owner-graph-index`
and `source-context` (see "Single context capture
admission"), one page per admission. `source-summary` runs second because, until
it completes, every `sources` and live `artifacts` listing first reads what the
migration still owes. The migrations are independent: each reads and
checkpoints its own keys, so a store left part way through by an image that ran
them in another order resumes each one from its own checkpoint. `status` lists
them in a fixed order apart from the run order: `store-counters`,
`owner-graph-index`, `source-summary`, `source-context`, `payload-index`, `owner-summary`.
The migration duty is selected fairly with buffered synchronization, pressure
maintenance, import reclamation, retention and the table rewrite. Below the
free-space floor it is skipped, as import reclamation and retention are; buffered
synchronization, the table rewrite and pressure maintenance still run there.
Each page commits its rows and its checkpoint in one synchronized batch through
the ordinary write path, so it is admitted against the data allowance and a
failed write latches durability uncertainty as any write does; the migration resumes
after the last committed page. While pages succeed the next one follows at once,
except that writers come first: an ingest, a consume publication or an RPC write
that is waiting for the writer lock takes it before the next page does. Before a
page the worker waits while any writer is waiting, for at most the longer of 100
ms and the time the previous page held the writer, so the migration still
progresses under a continuous stream of writers. The wait blocks on a condition
the last waiting writer signals; nothing polls. It runs apart from the worker's
other duties, which keep their own schedule, so it delays only the page. When
that wait ended while another duty ran, or the page is the first after a retry,
writers may have arrived since, so the worker waits again immediately before the
page, inline. A failed page commits nothing, sets that migration's `failure` and
is retried every 60 seconds until it succeeds; a page skipped below the free-space floor
is not a failure and runs when the floor resumes. Nothing is skipped. The daemon
logs `sparrowd: migration NAME start pages=1 done=D total=T` at a migration's
first committed page of the session,
`sparrowd: migration NAME progress pages=P done=D total=T watermark=W elapsed_seconds=S`
every 64 pages, and
`sparrowd: migration NAME complete pages=P done=D elapsed_seconds=S` when a
migration finishes. Each line reports the counters the page's own batch updated
and reads nothing else; `total` is `counting` while `store-counters` seeds.
`pages` counts this session's committed pages of that migration, and
`elapsed_seconds` runs from the start of the job that committed its first page
of the session, so it includes the wait for writers before every later page. A
wait the worker ran beside its other duties before that first page, at most the
longer of 100 ms and the previous page's hold, is not counted. So the `complete`
line of a migration that started in this session gives its whole duration, its
page count and its final `done`; after a restart part way through, the lines
cover only the remainder. The `start` line's `done` already includes that first
page.

Schema 70 adds two flags. `Status.countsPending` (CLI and MCP `counts`,
`pending` or `exact`) is true while the `store-counters` migration seeds;
`MigrationStatus.totalPending` is true for every migration then. While pending,
`live_records`, `unique_payload_chunks` and `unique_json_projections` count
exactly the keys through the `store-counters` watermark, and each migration's
`done` counts its entries through both its own and the seeding watermark; none
of them is a total. A pending `total` is 0 on the wire and `counting` in CLI and
MCP. On a store that keeps its records in segment files, `live_records` is the seeded
counter plus the records of every segment, the open one included; a segment record counts
until retention deletes its segment. The segment part comes from the catalogue's record
counts and the writer's count of the open segment, so status reads no segment.
`unique_payload_chunks` and `unique_json_projections` count database rows, which segment
records do not have, so they can be 0 beside a nonzero `live_records`. The
`store-counters` migration's `done` and `watermark` report the seeding's
progress. Status answers from the seeding checkpoint and never counts the
unseeded keys, so its cost is the same at any store size. A query-only
daemon never runs a page, so its counts stay pending until a writable daemon
seeds them.

`Status.migrations` (CLI and MCP `migrations`) lists every migration with
`name`, `done` and `total` (decimal strings), `watermark` and `failure`. `total`
counts the migration's source entries now in the store: every counted key for
`store-counters`, graph declarations for `owner-graph-index`, record metadata
`artifact:` and `record:` entries for `source-summary`, `record:` entries for
`source-context`. `done` counts those at
or before the watermark, so it moves with ingest and retirement as well as with
pages. The watermark is an opaque position, `start` before the first page and
null once complete, when `done` equals `total` (or `total` is still counting). A
store that never owed a migration reports it complete. Both numbers come from
the store counters, read from the same snapshot as the rest of the status reply
without the writer lock; no status read walks a migration's keys. The `migration-total:NAME` rows schema 69 images recorded are discarded
when the counters are fenced.

Readers are explicit while a migration is pending:

| Reader | Pending | Complete |
| --- | --- | --- |
| Scoped SPARQL (selection, pin, or a source, time or diagnostic filter) | The owner-to-graph index for the declarations the migration has copied, plus the declarations past its frontier, filtered to the scope's owners; the same rows. The uncopied declarations are walked without charging the request budget, checking cancellation every 4,096 rows, and each kept graph is charged to the view's reservation | The owner-to-graph index, at the cost of the scope |
| Whole-live-store SPARQL | The whole-store plan | The whole-store plan |
| Record metadata graphs in a SPARQL scope | A selected record without a source event time whose graph lacks `eventTimeFallback` is served the `eventTimeFallback` and `eventTimeBasis` facts derived from the record's receipt time, and is counted in `SparqlCoverage.eventFallbackPending` (CLI and MCP `coverage.event_fallback_pending`). Strict reads answer the same way | The same: derivation is permanent, so the count is the number of selected receipt-time graphs without stored facts, not pending work, and it does not fall to zero |
| New graphs written during the migration | Owner-to-graph rows; no fallback facts | The same |
| Catalog event time (intervals, sorting, correlation clocks, `event_time_fallback`) | Derived from each record's `received_at`; independent of the RDF rewrite | The same |
| Record context (`recordsContext`, CLI `context`, MCP `records_context`), and a live `artifacts` listing row that reads its parent records through the cache | Walks the primary `time:` index and keeps the source's records, never the partial cache; the same neighbors, visits and frontier. Context reads from a snapshot without the writer lock and checks cancellation every 4,096 entries; skipped entries of other sources are not charged | Walks the source timeline cache |

Each candidate record (a selected record without a source event time) costs an
extra manifest point read and a subject lookup, and each derived fact its term
lookups. None of these reads is charged to the request budget, so a metadata
scope near its budget answers as it would with stored facts; the derived facts
and terms are charged to the view's reservation as they are held.

These fields were added within schema 69, before its first deployment. The
schema 70 flags below were added after it.

### Store counters (store format)

`status` and the migration report take no writer lock and walk no store-sized
key range. They read fixed counter rows, `store-counter:NAME`, each a
big-endian 64-bit count, from one RocksDB snapshot:

| Row | Counts |
| --- | --- |
| `records`, `retained-records` | `record:` entries; those neither evicted nor marked `retired` by expiry |
| `artifacts` | `artifact:` entries |
| `graph-declarations` | `rdf:g:` graph declarations |
| `record-graphs` | `provenance-rdf:record:` markers, one per record metadata graph |
| `payload-chunks`, `json-projections` | `ref:` and `projection-ref:` rows |
| `payload-index` | `payload-id:` index keys, one per complete artifact (see "Payload id index") |
| `done:owner-graph-index`, `done:source-summary`, `done:source-context`, `done:payload-index`, `done:owner-summary` | The migration's source entries at or before its checkpoint |

Status `live_records` is `retained-records`, plus the segment records on a segment
store (see `Status.countsPending`). `retained-records` keeps its deadline meaning:
records neither evicted nor retired by expiry. Expiry marks a record `retired`
in the batch that retires its evidence, when the record's deadline has passed
and no active pin covers it, so the count drops in that batch rather than when
the entry is deleted a day later. That count equals the deadline rule
(`retention_metrics` `live_records`) once expiry has run at the same instant;
between a deadline or pin release and the next expiry pass, and while the
archive gate holds an expired record, the record still counts. An entry expiry
retired before this marker existed is marked at expiry's next visit to it, so it
stops counting at the next expiry pass. This differs from the per-source `retained_records`, which count entries
until they are deleted. `unique_payload_chunks` and `unique_json_projections` are the two row
counts. `active_pins` reads the pin rows, which the pin catalog charge bounds, and
`physical_bytes` measures the database directory, except the files RocksDB
no longer references (obsolete table and blob files and write-ahead logs below
the oldest one recovery needs), which RocksDB holds until a reader releases them. Flush and compaction
output RocksDB does not reference yet is not counted either, so a large
compaction can briefly occupy more than `disk_budget` on disk; the free-space
floor still guards the filesystem. A status read
therefore reads a fixed number of keys plus one per pin row, whatever the size
of the store, seeding or not. The read handles each
listing registry holds are counted from a ledger kept beside the registry and
locked only to copy its rows, never while a page reads, so a listing that waits
for the writer while holding its registry does not delay status. The durability, pressure and table rewrite state
the same reply carries is kept by the writer to itself, which may hold it
across commits; when a change ends the writer publishes a small copy, and status
reads only that copy. A status reply therefore waits for no migration page,
write, pressure pass or rewrite step, at most for one short copy. It still
checks, without waiting, whether a writer panicked while holding the writer
lock. With no durability latch, the next operation that needs to recover the
writer reloads pressure, table rewrite and archive state and resets the eviction
and expiry cursors. It synchronizes the WAL before clearing poison. A failed
revalidation or synchronization leaves the writer poisoned and returns retryable
`STORAGE_PRESSURE`. While a durability latch stands, status reads snapshots and
published state. Operations that need the poisoned writer return the retryable
refusal naming the latch. `durability.writerRecoveries` counts successful writer
recoveries.

One owner, `store_counters::apply`, runs on every write batch after the
per-source counters and adds its row changes to the same batch. A key the batch
creates, deletes, evicts or restores changes each counter whose position covers
it after the batch. A batch that moves a migration checkpoint adds the keys
between the old and new position, read from the store before the batch. The two
together are exact whichever a batch contains, and a crash keeps or loses the
rows with the change they follow. A count a write would take below zero, a
missing row, a merge on a counted key or checkpoint, or a batch that writes the
rows itself refuses the whole write with `STORAGE_FAILURE` naming the row.
Nothing is clamped. A write batch holding a range delete is refused with
`STORAGE_FAILURE` before any counter follows it, because the batch iterator the
owners read never reports a range; only the open-time fences, which rewrite
these rows themselves, delete ranges.

Opening a store written before the rows moves its format to a store counter
writer family, `sparrow.store/297` to `/351`, which lifts each source summary
family by 55 and keeps its log time, archive and intake switches, so older
binaries refuse the store. The same synchronized batch writes every row as zero
and seeds the first online migration, `store-counters`
(`store-counters-upgrade`); a store with no counted key is complete at once.
The open walks no key range. Each page advances the checkpoint across up to
16,384 keys of one counted prefix, and the owner counts the keys it passes in
the same batch; every row's position is also capped at that checkpoint, so a
write during seeding keeps each row exact for the keys it covers. While the
counters seed, `status` and the migration report read the same fixed rows and
report them as pending (`counts` and each `total`, above), exact through the
seeding watermark; nothing recounts. The migration journal reports
`total=counting`.

### Per-source counters and artifact index (store format)

The store keeps three derived catalog row families exact in every write:

- `source-summary:<source key>`, one per source with retained input: the exact
  source label and its `retained_records`, `complete_artifacts`,
  `fragment_parents` and `retained_payload_bytes` totals. The row is deleted
  when there are no retained records or complete artifacts.
- `artifact-retained:<artifact id>`: the artifact's retained record count and
  readable record bytes, with a full or partial marker. A full count covers every retained
  record of the artifact. A partial count belongs to a parent whose entry was
  deleted before the `source-summary` migration reached it, and covers only the
  records the migration's record phase has passed; the migration completes it,
  and the marker stays partial afterwards.
  The row exists while the artifact is listable: its entry is present and not
  evicted, or at least one of its records is retained.
- `source-artifact:<source key>:<received_at as 16 hex digits>:<artifact id>`,
  the per-source artifact index, present exactly while the artifact is
  listable.

The source key is the lower-case hex BLAKE3 digest of the exact source label,
the same key the source record index (`source-context-v1:`) uses. It is an
internal key and never appears on the wire.

One owner, `source_summary::apply`, observes every catalog write batch before
it commits and adds the row changes to the same batch. It reads the `artifact:`,
`artifact-retirement:` and `record:` changes in the batch, so ingest, import
publication, typed producer events, eviction, manifest retirement, expiry and
pin release all keep the rows exact without their own bookkeeping. A count that
a write would take below zero, a missing counter row for a source with counted
entries, a merge on an observed key, or a batch that writes these rows itself
together with catalog changes refuses the whole write with `STORAGE_FAILURE`
naming the source or the key. Nothing is clamped.

The counts follow retirement, not the retention deadline. A record past its
deadline that has not been retired, for example while the archive gate holds
it, still counts. Status `live_records` keeps its deadline meaning (see "Store
counters").

Schema 74 adds `retainedPayloadBytes` to the `sourcesList` wire row. CLI and
MCP require a matching daemon schema and expose the count as the decimal
string `retained_payload_bytes`. Each complete
artifact contributes its original length once, including gaps and recordless
payloads. An incomplete or missing parent contributes the sum of its remaining
readable record spans. Retired and evicted spans contribute zero. The total
measures logical occurrences before physical deduplication, compression or
RocksDB overhead.

The `store_format` key names the writer family the store holds now. A store
that adopts a feature moves to the family that feature requires, and a store
the binary creates starts in the family that binary writes for a new store.
Two stores opened by one binary can therefore report different values when
their feature history differs. The value describes the store's history, not
the binary version, and clients must not compare it as a version number.

Opening a store from an older writer family moves it into `sparrow.store/462`
through `/571`. The identity preserves its log time, archive, intake, and
sealed receipt settings. The synchronized open batch clears the old source
summary rows, resets that migration's progress and fences older writers out.
The service answers while the `source-summary` migration rebuilds those rows.
To roll back to an older binary, restore a backup taken before this upgrade.

The migration runs in the maintenance duty directly after `store-counters`,
before `owner-graph-index`, with the same admission,
failure, retry and journal rules (see "Online store migrations"). It has two
phases. The first walks `artifact:` entries and counts each artifact from its
entry and its `record_ids`, up to 512 artifacts or 16,384 records per page,
always counting one artifact whole. The second walks `record:` entries and
counts the retained records of parents whose entry was already deleted. Each
page commits its rows and its checkpoint in one synchronized batch, so a restart
resumes after the last committed page. Writes during the migration keep exact
every artifact the migration has passed or that the write creates; the migration
reads the current state of the rest when it reaches them. `total` counts
`artifact:` and `record:` entries, and `done` those at or before the watermark.

Readers while the migration is pending:

| Reader | Pending | Complete |
| --- | --- | --- |
| `sources` (`sourcesList`, CLI `sources`, MCP `sources_list`) | A listing build adds the counts the migration still owes to the counter rows of the same snapshot | Reads the counter rows |
| Live `artifacts` listing | Merges a window of the index rows the migration owes, each read by a listing build, with the stored rows, page by page | Walks the per-source index |
| Explicit artifact selections, record reads, SPARQL, search | Served; they do not read these rows | The same |

What the migration owes is computed by running its own counting passes to the
end over the reader's view without writing, so a listing during the migration
equals the listing after it. The pass reads each catalog entry the migration
has not reached once, so its cost shrinks as the migration advances. It runs
from a snapshot without the writer lock, as a listing build: once per `sources`
capture, and for a live `artifacts` listing once when it starts and again for
each further window of 32,768 owed rows its pages pass. CPU is not capped. What
it holds is charged when a page holds it: the owed count changes to the `sources`
capture, and the owed window, at 64 bytes plus the key per row, to each page of
the listing; a window always fits that admission. While a build runs, before its
page exists, its memory is not yet charged to a request. An artifact window is bounded
by its window; a `sources` build holds its count changes for the whole owed pass, and
the capture admission is checked when the pass ends. No
reader refuses because a migration is pending.

#### Listing builds

On the live store the pass costs the unmigrated part of the store, which can
take longer than a caller's deadline (30 seconds for an MCP tool call or the
connection's idle deadline). The first call
registers the capture's build and starts it at once on its own thread, which
takes and holds its own snapshot; the writer lock is held only while a `sources`
build reads its registries and takes that snapshot. Each call then waits for the
build for at most 5 seconds; after the first 100 ms the wait holds no reader slot and no
operation permit. If the build has finished, the call returns its
first page as usual. Otherwise it returns a page with no rows whose
`next_cursor` names the build, and whose `CatalogReadReceipt.build` (CLI and
MCP `build`) reports `read`, the catalog entries the build has read, and
`total`, the entries the migration still owed at its snapshot (`totalPending`,
`counting` in CLI and MCP, while the store counters seed). Its `snapshot_id` is
the build's. Following that cursor waits on the same build again and never
starts another; a capture's lease starts when its first page is delivered. A
build's lease runs 60 seconds from the last call that followed its cursor, and
`resultRelease` with its `snapshot_id` cancels it.

To complete a listing, call again with `next_cursor` while the page has a `build`. Any interval
between two calls that is shorter than the lease keeps the build, and it reads on between them,
so a call every 30 seconds is enough. `lease_expires_at` gives the end of the lease. A call after
it fails with `RESULT_EXPIRED`; start the listing again without a cursor. On a segment store
the new build goes on from the segments that the expired one had counted.

Cancellation of a
`resultNext` call stops its build wait or live page read at a cancellation
check. A build whose cursor has already been returned keeps its lease when
cancellation interrupts its poll. The next read-lease purge drops an abandoned
build after expiry, cancels its thread and releases its snapshot. On `sources`, while a build
of a selector is registered, a call with no cursor for the same selector is refused with
`RESOURCE_LIMIT` whose message says a listing of the selector is already building, and it
starts no second build. A build stays registered until its first page is taken, it is
released, or its lease ends, and each poll renews its lease. The refused caller holds no
cursor for that build: it retries the call without a cursor after one of those events. Builds
of different selectors do not block each other. The cap of eight live builds is per listing
kind and its refusal names the cap instead.
The store retires a finished build once it publishes the resulting page in the
read registry. A page with `build` has
no rows and is not a result: `total_items` of a `sources` build page is 0 and does
not mean an empty catalog, so a client follows `next_cursor`. CLI and MCP render such
a page with `execution_status` `partial`, `answer_certainty` `incomplete` and
`coverage.catalog_complete` false. At most eight builds
of each listing run at a time, counting a live `artifacts` window continuation; a
further fresh listing or window refuses with `RESOURCE_LIMIT`. When no reader slot is free after
the wait, the call that started the build answers with the build's page. Once the migration
is complete no listing builds, except `sources` on a segment store, which always does.
One build at a time reads segments; the others wait for it. A build's thread keeps its
own handle on the store. A daemon that stops cancels its builds once admission has closed
and waits for their threads, which takes at most the read of one segment, so that the
segment store closes its open segment.

The migration's own pages keep reading the same entries while a build runs. So
each time the build has read another 4,096 catalog entries (an artifact's
records count, though `read` counts the artifact once), when it checks its
cancellation and lease, it also reads the migration's checkpoint and `done`
counter (a few point reads). It re-bases when the migration has overtaken it:
the migration is complete, or its checkpoint has moved and it has passed more
entries since the build's snapshot than the build has read plus 4,096. A re-base
drops the build's snapshot and the part of the pass it has read, takes a fresh
snapshot (a `sources` build reads its registries again under the writer lock)
and reads only what the migration owes there. Its `read` and `total` then count
from the fresh snapshot, so `read` can go down. The build keeps its identity,
cursor and lease, and its rows are those of the snapshot it ends on, so a source
or artifact written before the re-base is included. A build started while the
migration runs therefore delivers its rows no later than its next check after
the migration completes, and a redundant pass stops competing with the
migration's pages for CPU.

### Payload id index (store format)

An artifact's `payload_id` is `blake3:` and the 64 lower-case hex digits of the
BLAKE3 hash of all its own bytes. The store indexes every complete artifact by
it, so "does the store already hold this content" is a point read instead of a
page walk over a source's artifacts. One key per artifact in the default family:

```
payload-id:<64 hex digest>:<artifact id>        value: empty
```

The artifact id is part of the key because the same bytes ingested under two
requests make two artifacts, and a prefix scan of one digest returns them all.
An artifact is indexed exactly while the store holds all of its bytes: its entry
exists, the entry is not marked evicted, and its manifest retirement state has
neither evicted it nor retired any chunk. This is stricter than the per-source
counters' completeness, which looks only at the evicted flags: expiry retires an
artifact's chunks at its deadline and keeps the entry a day longer, and the index
already does not list it in that window. One owner observes every write batch before
it is written and adds the key changes to the same batch, so no writer can
create, retire or delete an artifact entry without its key, and a crash cannot
leave a catalog row with no key or a key with no row. The `payload-index`
store counter (`store-counter:payload-index`) counts the keys through the same
observer as every other counter, and
`done:payload-index` counts the artifact entries the migration has passed.
The count of keys equals the count of complete artifacts, so a count that
disagrees with the catalog is detectable.

Every entry is removed in the batch that ends its completeness:

- expiry retires an artifact's chunks at its deadline (the manifest retirement
  state records the retired chunks), and the key goes in that batch; the entry is
  deleted a day later, or with its time-index key for a recordless artifact;
- pressure eviction marks an artifact evicted or retires its chunks through its
  manifest retirement state, or deletes a recordless artifact entry;
- an import's reclamation deletes only import staging rows and the import
  manifest, never an artifact entry, so it changes no key.

An archived artifact stays indexed until its entry is deleted or retired: the
index describes what the store holds, not what the archive holds.

Which artifacts carry a digest of all their bytes. Inline ingestion hashes the
whole input, and that covers a tail checkpoint (the artifact is exactly its
checkpointed byte range, so the digest is of that range, not of the whole file
that grew past it) and a recordless artifact (zero bytes, the digest of no
bytes). A published import verifies the hash of the whole staged artifact
against the manifest before publishing. Parts of a consume-root set are
separate artifacts, each indexed under its own digest; the digest of the whole
source file is never an artifact's `payload_id`, so a file cut into parts is
found by its parts' digests and its manifest artifact's digest, not by its own.
An evicted artifact, whose bytes are no longer all held, is not indexed. No
other path exists: every `Artifact` entry is created by inline ingestion or by
import publication.

`payloadLookup` (schema 71, additive, ordinal 56) takes a store ID, a payload id,
an optional cursor (the last artifact id of the previous page) and a page size
(1 to 1000, default 200) and returns the artifact ids in order, the next
cursor, and `complete`. It reads one snapshot and takes no writer lock. The CLI
is `payload STORE_ID PAYLOAD_ID [--cursor CURSOR] [--page-size N]` and the
read-only MCP tool is `payload_lookup`; both render `answer_certainty`:
`exact` once the migration is complete (an empty list then means no artifact
holds the digest), `pending` before (every listed artifact is held, and an
unlisted one is unknown, never absent).

A store written before the index is fenced at open so an older binary cannot
write or delete an artifact without its key. The open seeds the
`payload-index-upgrade` checkpoint and zero counter rows. The `payload-index`
migration then walks the artifact entries in id order, 1,024 entries at a time,
puts the key of each complete one and advances the checkpoint in one batch
through the ordinary write path, after the same wait for waiting writers as every
migration page. A write during the migration keeps the keys it creates or retires
exact whatever the checkpoint says; the migration puts the key of an entry it
reaches again as a no-op. A restart resumes after the last committed page, and a
failed page is retried, never skipped. `status` reports its done count and
watermark with the other migrations.

### Per-owner payload summary (store format)

Retention metrics account each payload digest from a derived row per owner instead
of one reference per chunk occurrence. The row `owner-summary:<owner id>` exists for
every `artifact:` and `record:` entry. Its value holds the owner's receipt and
deadline clocks, its evicted flag, the parent artifact of a record, and the
remaining occurrences of each distinct chunk digest in ascending digest order.
An artifact's chunks are those after its manifest retirement position, and its
evicted flag comes from its entry or its retirement state; a record's chunks are
its own. Whether the owner is live is not stored: it depends on the query instant
and the pin set, so the query derives it per owner. An owner is live while it is
not evicted and either unexpired or protected; a record is protected by its own pin
or by its parent artifact's pin. A digest shared by several owners counts its
bytes once in each category it belongs to, and owner identity is what makes
that exact.

One owner observes every write batch before it is written and adds the row changes
to the same batch, so no writer can publish, ingest, import, expire, evict, retire,
consume or delete an owner entry without its row, and a crash cannot leave one
without the other. A batch that rewrites an entry gets its row computed from the
written entry; a deleted entry loses its row; a retirement state that advances
without rewriting its entry subtracts the chunks it passes from the stored row,
and a subtraction below zero is a `STORAGE_FAILURE`. A retirement state for an
artifact with no row is left to the migration while the migration has not reached
the artifact, and is a `STORAGE_FAILURE` once it has.

Retention metrics read the rows only while the summary is trusted: the
`owner-summary` migration is complete and the store counters are seeded. The
query visits one row per owner and one visit per distinct digest the owner holds,
and refuses with `STORAGE_FAILURE` when the number of rows it reads disagrees
with the `artifacts` and `records` store counters. Until the migration
completes, the query reads the owner entries and returns the same totals, so no
query ever reads an incomplete summary as complete. A complete summary is trusted as
the entries wrote it: the query does not re-read the owner entries, so it does not
re-validate a corrupt record entry that the summary row already summarises.

Compatibility and rollback. The summary is a writer-format family: a store
opened by this binary is lifted to `sparrow.store/572` through `626` (`627`
through `681` once sealed producer replay is also active), which no earlier binary
knows, so an older binary refuses the store at open and cannot write an owner
entry without its row. A store whose format does not carry the family, whether
it predates the summary or an older writer has opened and written it, is fenced
at open: every `owner-summary:` row and the checkpoint are discarded and the
`owner-summary` migration is seeded again. Rows an older writer left behind are
therefore never trusted. The migration walks artifact entries, then record
entries, in id order, 256 owners or 32 MiB of entries per page, writing each
owner's row and advancing the `owner-summary-upgrade` checkpoint in one batch
through the ordinary write path, after the same wait for waiting writers as every
migration page. A write during the migration maintains the row of every owner it
writes; the migration recomputes an owner it reaches again from the same entry.
A restart resumes after the last committed page, and a failed page is retried,
never skipped. `done:owner-summary` counts the owner entries the migration has
passed. The authoritative entries are never altered by the summary, so returning
to an older binary means restoring a store image written before the lift; opening
the current binary on any store restores a complete summary.

## 1. Common types and defaults

| Type | Contract |
| --- | --- |
| `StoreId` | Persistent identity of the store; returned with evidence and receipts. A fresh store has a different identity. |
| `ArtifactId`, `RecordId`, `SourceId`, `StreamId`, `PinId` | Opaque store-local strings, stable across restart. Clients preserve them verbatim and do not decode internal counters or RDF term IDs. |
| `PayloadId` | `blake3:` followed by the complete lowercase 256-bit digest of exact bytes. Separate from native projection/representation digests. |
| `Instant` | Cap'n Proto uses typed `Instant.unixMillis`; stdio MCP renders RFC 3339 UTC with `Z` and preserves stored precision. |
| `DayCount` | Positive integer; a day is 24 hours. Zero, negative, fractional, missing, or overflowing durations are rejected. |
| Byte/count values | Cap'n Proto uses unsigned integer fields. Stdio MCP renders logical `u64` offsets, lengths and counts as decimal strings; bounded page sizes and day durations are JSON integers. |
| `ByteRange` | Half-open `[offset, offset + length)` over a specified artifact/record byte sequence. Out-of-range reads fail; bytes are not silently clipped. |
| `RequestId` | Client-generated retry identity for a mutation. Reuse it with identical arguments on retry; conflicting reuse fails. |
| `Cursor`, `ResultId` | Opaque, bounded-lifetime handles bound to a store, snapshot, operation, and scope. They do not create investigation pins. |

Examples such as `artifact:17`, `record:42`, and `pin:8` illustrate opaque IDs;
they do not specify their generated wire grammar.

| Setting | Initial contract |
| --- | --- |
| Retention | Global deadline 30 days after acceptance for an unpinned item, retired once archived; earlier eviction of archived, unpinned items under pressure; a pin or an unarchived item keeps it longer. |
| Buffered durability | Two-second flush interval, configurable; expose lag and bounded-queue pressure. |
| Watch detection | Linux inotify first, with recursive startup/overflow/periodic reconciliation. |
| Completed-file readiness | `close_or_idle`: writable-close/publication candidates plus scan-stable pre-existing files, within a finished-file producer contract. |
| Completed-file quiet interval | 30 seconds, configurable per watch; observed reopen/write activity postpones consumption. |
| Pin duration | Required on every create/add/renew operation; no permanent or implicit pin. |
| Disk capacity | An explicit deployment budget and maintenance reserve are required. |
| RPC binding | The private Unix-domain socket uses mode 0660 in a store directory with mode 0710. Group members can connect while directory listing and store reads require additional permission. Configure a TCP listener explicitly. Anonymous TCP peers use the [producer operations](#producer-contract-sparrow-producer1). TCP reads and administration require a shared-secret CHAP session. An optional ingest-only Unix socket (`ingest_socket_path`, schema 68) admits members of `ingest_socket_gid` to the same producer operations and records each caller's `SO_PEERCRED` uid, gid and pid in provenance. |
| Pagination | Default 200 items, maximum 1,000, additionally limited by serialized response bytes. |
| Structured response budget | Default 256 KiB, configurable under a server maximum. |
| Byte-read chunk | Default 64 KiB; maximum 1 MiB per call. |
| Read/result lease | Default 60 seconds; server ceilings also bound operation deadlines and retained handles. |

Page counts are upper bounds, not a guarantee that a byte-limited response can
contain that many items. Never truncate a scalar RDF binding or alter a row to
make it fit. Refuse an oversized row with `RESULT_TOO_LARGE`; callers can select
IDs/spans and retrieve bytes separately. Result leases expire even when clients
stop consuming them. A continuation must remain within the original deadline;
it cannot hold an unbounded native snapshot through repeated calls.

Each mutation receipt states `buffered` or `durable`, its operation/request ID,
and the IDs it published. A durable receipt means the operation's dependencies
have crossed the durable storage boundary. A buffered receipt permits loss on a
crash before that boundary.

Ingest acceptance defaults to `Buffered`. `Client::events` and `Client::ingest` request a buffered receipt: the server has taken the complete append, and a crash may lose it. A caller that needs a durable receipt requests one explicitly with `events_with_durability` or `ingest_with_durability` (`Durability::Durable`). The producer delivery path, the manifest ingest in parts and the spool request `Durable`; the spool deletes its local copy only after a certified durable receipt. On the wire, `Ingest.durability` and the `eventsIngest` argument default to `buffered`.

Retry receipts are retained for a bounded advertised
window, at least 24 hours by default; external clients must not infer exactly-once
delivery beyond that window. Import journals/checkpoints retain their source
generation identity for as long as recovery can still require it.

## 2. Evidence, scope, and query outcomes

### Evidence records

Artifact/record summaries expose:

- Store and occurrence ID, occurrence IRI and graph IRIs, source/stream ID, receipt time, ordinary deadline,
  event time with its `source` or `receipt` basis, media/format, and source name.
- Payload identity, byte length, source byte range when applicable, and whether
  the complete artifact remains available.
- Projection state and codec/profile identifiers, parsed diagnostic fields,
  active protecting pin IDs, and structured diagnostics.

Projection states are `pending`, `ready`, `partial`, `failed`, or
`not_applicable`. They describe derived data rather than raw ingestion success.
`partial` identifies incomplete derived coverage with affected records/diagnostics.
It is not permission to claim a partly retained file has complete original bytes.

Evidence links refer to IDs and byte spans, not arbitrary server paths. Source
paths can appear as provenance; they are not read capabilities. Reads of binary
or invalid UTF-8 data return base64 bytes. Text rendering is explicitly selected
and reports its encoding; raw retrieval remains exact. Retention errors identify
expired/evicted evidence when that state is still available, or `NOT_FOUND` once
its metadata has also been reclaimed.

### Scope

Operations select one scope kind:

```json
{
  "kind": "live",
  "filter": {
    "received_from": "2026-10-01T00:00:00Z",
    "received_to": "2026-10-07T00:00:00Z",
    "service": ["worker"],
    "severity": ["ERROR"]
  }
}
```

```json
{
  "kind": "pin",
  "pin_id": "pin:8"
}
```

```json
{
  "kind": "selection",
  "artifact_ids": ["artifact:17"],
  "record_ids": ["record:42"]
}
```

`live` is the default and includes all currently eligible data, including pins
older than the ordinary window. Time filters are explicit half-open intervals.
All kinds may include a filter. Filter dimensions combine with AND; members of
one filter array combine with OR. Present empty arrays and empty selections are
invalid rather than silently meaning the entire store. Filters support source
IDs, service, host, severity, receipt time, event time, and trace/span IDs; more
expressive conditions use SPARQL.

Temporal reads select receipt time (`received_at`) or source event time
(`event_time`) explicitly. An event-time interval places a record whose source
time is unknown at its receipt time, marks it with basis `receipt`, and reports
both the unknown count and `event_time_fallback`, the count of selected records
placed by receipt time (schema 69). A known source instant is never replaced by
receipt time. A source profile states which field and representation supplies
event time. Chronological sorting uses the selected placement and occurrence ID
as a stable tiebreaker.
Timestamp mappings, lexical/logical field matching, and text interpretation are
advertised profiles rather than guesses based on names or file extensions.

### Plain-log timestamp captures (source schema 60)

`source-time-define REQUEST.json` and MCP `source_time_define` accept exactly one
JSON `path` or one `log_capture`, with an explicit representation. The existing
`source-time SOURCE POINTER REPRESENTATION` command shares the JSON binding owner.
For a log whose first token is an RFC3339 timestamp:

```json
{
  "source": "application-log-v2",
  "representation": "rfc3339",
  "log_capture": {"pattern": "([^ ]+) .*", "group": 1, "flags": "s"}
}
```

`sparrow-log-time/1` uses PurRDF's native XPath 3.1 law, dated 2017-03-21.
The complete original UTF-8 record must match, including retained line terminators.
A native noncapturing wrapper preserves group numbering. Group 0 selects the
whole record; groups 1..32 select a declared capture. Only native `i` and `s`
flags are admitted; `s` allows the body to include a terminal newline.

The capture uses the existing timestamp codecs: `rfc3339`, `unix_millis` or
integer `unix_seconds`. RFC3339 must denote an exact millisecond instant. No
timezone, epoch unit, missing date or timestamp format is inferred. Known evidence
uses the native group number as `occurrence` and exact original artifact byte
bounds, including UTF-8 prefixes and earlier records. Receipt time and retention
remain unchanged.

No match, absent optional capture, invalid UTF-8, invalid instant, unavailable
materialized input and incompatible non-syslog format retain explicit unknown
reasons: `log_no_match`, `log_capture_missing`, `log_invalid_utf8`,
`invalid_instant`, `log_input_unavailable` and `log_wrong_format`. Raw bytes remain
authoritative. Syslog retains its protocol timestamp interpretation. Event-time
queries place unknown clocks at receipt time, marked with basis `receipt`, and
report their count. Strict index completeness does not promise every clock is known;
a source time that depends on a failed JSON projection is incomplete evidence, so
strict event-time reads and strict event-clock correlation refuse it with
`EVIDENCE_INCOMPLETE`.

Patterns admit at most 4096 UTF-8 bytes. Compilation has finite native ceilings
of 100,000 steps, 16,384 nodes and 65,536 construction slots. Each match has
2,000,000 steps, 4096 pending states and 65,536 live slots. Native operational
refusals remain `RESOURCE_LIMIT` failures and prevent successful ingestion-batch
publication; they are not negative matches or partial success. Invalid syntax,
unsupported controls and missing declared groups refuse the definition. PurRDF's
single-program cache owns reuse. Catalog reads verify identity/control bounds
without compiling; definitions and ingestion perform native admission/matching.

Profile identity covers source, whole-record law, pattern, flags, group and
representation. JSON identities are unchanged. Definitions do not reinterpret
earlier records or split a staged import's captured interpretation. The existing
1024-source registry ceiling applies to both selectors. A declaration past it is
refused with the non-retryable `INVALID_ARGUMENT`, because no mapping is ever removed and
a retry could never succeed; a log never is (see "Source time mapping on the event
route"). Returned profiles expose an `extraction` descriptor; the legacy `path` is empty
for a log capture.

The first log definition atomically publishes its interpretation marker and
writer fence 88..98, preserving the corresponding prior authority family 77..87.
On a schema 69 store, already lifted by +55, the same definition moves 132..142
to 143..153.
Other stores keep their format. Later watch/receiver/pressure/retirement
transitions preserve the fence; marker/format disagreement fails on open. Older
writers refuse the new family. Source time definition/lookup RPCs require schema
60 explicitly; the CLI/MCP adapter performs discovery and supplies the version.

The native pattern API is in `purrdf-core`. Sparrow uses that pinned kernel
for pattern compilation and matching.

The initial agent investigation surfaces include `keys_list`, `values_search`,
and `records_context`, as specified below. JSON fields use native RFC 6901
pointers and occurrence identities. Key presence counts distinguish records from
value occurrences; absent fields, nulls, and duplicate members remain distinct.
Value operators identify their lexical or decoded semantics. Field and text
predicates intersect within one selected record; same-array-element constraints
also bind the parent occurrence. A decoded search view does not alter the native
ordered JSON graph or its original-byte evidence.

Selection expands complete artifacts to their retained records and dependencies.
Record selection includes its minimal provenance and shared content projection.
Missing/expired selections are reported, not omitted without evidence. Pin names
can be resolved using `pin_get`; subsequent reads use the returned stable
`pin_id` to avoid accidentally following a reused name.

Schema 13 implements membership scopes for key/value, text, combined record,
and context reads. The generated `Scope.selection` union defaults to `live`,
accepts a list of typed `Evidence` references, or a stable `PinScope` with
store ID and optional positive revision. Foreign-store references produce a
typed `STORE_MISMATCH` failure. All membership validation precedes source/time
filtering; an expired complete artifact cannot be substituted by its pinned
individual records. Reclaimed references return `NOT_FOUND`; expired or evicted
catalog references return `EVIDENCE_UNAVAILABLE`; expired pin collections return
`PIN_NOT_ACTIVE`. A supplied stale pin revision returns `CONFLICT`.

CLI queries accept `--scope-file FILE`, a regular native-JSON control file of
at most 256 KiB. MCP query tools accept the same closed object as `scope`:
`{"kind":"selection","store_id":"store:...","artifact_ids":["artifact:..."]}`
or `{"kind":"pin","store_id":"store:...","pin_id":"pin:...","expected_revision":"1"}`.
Live scope omits `store_id`; supplied arrays must be nonempty. Up to 1,000
explicit references are accepted, and overlapping artifact/record references
are deduplicated. Scope filters presently use the existing outer source,
receipt-time and combined-query event-time fields. Schema 20 adds a closed
`filter` object to every scope kind, currently requiring `source_ids`:
`{"kind":"live","filter":{"source_ids":["worker","scheduler"]}}`.
These exact logical source IDs use the original ingestion spelling; there is no
case folding or source-name inference. Accept 1..128 alternatives, each 1..512
UTF-8 bytes. An absent filter admits all sources; an empty array, empty ID or
unsupported dimension fails with `INVALID_ARGUMENT`. Alternatives combine with
OR, and intersect the outer exact `source`, receipt interval and resolved
membership. Duplicate alternatives never duplicate records or counts. Context
remains source-local and refuses an anchor excluded by the filter.

Live record, text and JSON discovery
use a forward temporal-index seek at the inclusive receipt start and a native
exclusive iterator bound at the receipt end. They do not load the first record
beyond that interval. Invalid catalog/index data inside the interval remains an
operational failure; an out-of-interval record is not query input.

Schema 21 also supports `service`, `host`, `severity`, `trace_id` and `span_id`
arrays in the same closed filter object. Each dimension uses the same alternative
bounds, OR within an array and AND across dimensions. Before ingesting that
source, define explicit native JSON pointer mappings with `diagnostic_define`,
or `sparrow SOCKET diagnostic-define SOURCE MAPPINGS.json`. The mapping object
is a nonempty subset of those five names, with one concrete RFC 6901 pointer per
dimension. `diagnostic_get` and `diagnostic-get SOURCE` expose the immutable
profile. Identical definitions are idempotent; conflicts require a new source ID.
There are at most 1,024 immutable diagnostic profiles, independently of time
profiles, and definitions obey the shared physical control-admission gate.

The declared interpretation is exact native decoded string equality. It makes
no severity case, integer, host or trace-ID guesses. Known values are nonempty
strings of at most 512 UTF-8 bytes. Their profile, native occurrence and original
string-body byte span are captured atomically with record publication. Duplicate
mapped occurrences remain ambiguous even when their strings are equal. Missing
fields, wrong kinds, decode failures, oversized/empty values, non-JSON inputs and
failed projections retain explicit unknown reasons. Raw bytes and ordered JSON
projections remain unchanged. Profile creation never reinterprets existing
records, and staged preparation captures profile presence or absence once before
any record; later definitions cannot split an import's interpretation.

All five query surfaces filter captured evidence before qualification/ranking;
context applies the same predicate to anchor and same-source neighbors.
Schema 22 returns proven matches by default and reports uncertain scope membership
separately. A known mismatch excludes a record even when another dimension is
unknown. Otherwise, unknown/unprofiled evidence contributes to
`coverage.diagnostic_scope.unknown`, never to proven match rows. The receipt
reports evaluated/matched/excluded/unknown visited units and whether membership
is complete. Eligible and qualified totals are `null` when scope membership or
traversal prevents exact counts; `known_eligible_records` and
`known_qualified_records` expose covered lower bounds. Key presence/occurrence
counts cover proven membership and are lower bounds when coverage is incomplete.
Rankings identify their covered corpus and report incomplete membership; scores
do not certify ranking over unknown records. An output row limit alone does not
erase totals obtained from a complete membership scan.

Every surface accepts `require_complete_index=true` (CLI
`--require-complete-index true`). Unknown diagnostic membership then refuses
with `EVIDENCE_INCOMPLETE`, without successful rows; JSON discovery also refuses
unavailable applicable projections. Context anchors must be proven members even
in default mode; uncertain neighbors remain visible in coverage. Operational
storage failures always refuse with no successful prefix. Membership references
are validated before filtering, and all existing scan/response ceilings remain.

`Record.diagnostics` and chronological or ranked combined-query rows use a typed snapshot
with a profile reference and per-dimension known/unknown union. The generated
`diagnosticDefine`/`diagnosticGet` methods use typed mapping lists. Each captured
profile produces an occurrence-owned diagnostic RDF graph, separately named
from metadata and shared content; it includes interpreted values or reasons,
profile references, native occurrences and byte evidence. RDF inspection exposes
the graph and exact persisted primary-row count. Pin retention, expiry, eviction
and canceled private preparation use the existing graph retirement owner.
Scoped native views include it without resident-corpus replay.
`Store::with_rdf_record_layers` accepts typed `RdfGraphLayers` flags for
`metadata`, `diagnostic` and `content`, selecting their physical graph owners
through the existing bounded native snapshot. Shared content owners remain
deduplicated. `with_rdf_records` delegates to this implementation with all three
layers, preserving its strict content-readiness behavior. A selected content
projection must be ready; an excluded content projection's failed or corrupt
state does not block metadata/diagnostic reads. Record identity, eligibility,
pins and read admission remain mandatory even for an empty layer selection.
`Store::with_rdf_scope` adds live, explicit artifact/record and revision-guarded
pin membership with the shared source/time/diagnostic filters. Its coverage
counts record occurrences independently of shared graph owners. Permissive reads
expose ready content with failed/not-applicable coverage; strict reads refuse
unavailable applicable content or unknown diagnostic membership. Exhausted
capture admission refuses the whole selection, and the page-size limit never
clips graph membership. The writer lock is released before native execution;
membership and graph values remain on the same captured native snapshot.
Unbound statement reads seek the existing graph-leading indexes for selected
graph declarations, then merge their heads in physical SPOG order. The same
native-identity deduplication preserves named statements and the default union.
This uses memory proportional to active graph cursors; it does not replay a
resident RDF corpus. Source requests, row visits, cursor buffers and deadlines
remain admitted and failures remain sticky across the native read fence.

`Store::sparql_query` passes typed substitutions and governors to PurRDF's native
SELECT, ASK, CONSTRUCT and DESCRIBE implementation. Complete, certified partial
and diagnostic/failure outcomes retain native ownership and certainty. A query that a
ceiling of a governor stops is never returned as complete: `outcome` is then the error
`BudgetExhausted`, which names the ceiling and carries the partial answer with its
certainty and the receipts. The wire page shows it as `certain`, `atMost` or `unknown`
and never as `complete`. A cancelled query fails with `CANCELLED`, and one whose read
lease ends fails with `RESULT_EXPIRED`; neither has an outcome or a partial answer. The
governor receipt lists eight resources. The native ceiling on live bytes is not among them,
because Sparrow sets none: the read evidence states the live bytes, and the limits of the page
state their ceiling. UPDATE is
refused by native read preparation; federation is disabled. These are core
integration surfaces. Schema 51 exposes the same native read through typed
`Sparrow.sparqlQuery`, CLI `sparrow ENDPOINT sparql REQUEST.json`, and MCP
`sparql_query`. [Measured explanations](#measured-native-explanation-schema-61)
and [stored-text relations](#stored-text-graph-relations-source-schema-62)
share this query scope and continuation. Graph queries include
[recordless artifact metadata](#recordless-artifact-rdf-writer-authority).
[Native correlation](#native-correlation-schema-58) exposes fixed governed
SELECT recipes through a separate typed operation.

The core `sparql_read`/`sparql_read_next` pair publishes immutable native captures
through the existing finite catalog lease owner. Pages share the native outcome
and its original admission; they do not build a second RDF store. Native SELECT
solutions and auxiliary graphs, ASK values, graph declarations (including empty
graphs), ordinary quads, reifier bindings and annotations remain available through
borrowed typed items. Internal term IDs belong only to their accompanying native
dataset and must be resolved there before transport.

Native outcome certainty remains authoritative: item counts describe transport
units, never proven-answer cardinality. Unknown outcomes expose no items, and
query failures retain their native diagnostics without answer items. Certain and
at-most results retain their original certificate and positional-prefix evidence.
The typed `ResultPage.sparql` arm and generic `result_next` resume that same
native capture. Schema additions in source do not imply deployment.

The native registry admits at most eight handles and 8 MiB of aggregate retained
capacity, with a fixed 60-second lease from capture start. Page size is at most
1,000 items and 256 KiB of conservatively admitted structured output, including
metadata and worst-case JSON escaping. Native traversal and term/diagnostic
capacity helpers supply the sizing inputs; Sparrow owns only transport charges.
Each solution includes the escaped projection-name charge because native SPARQL
JSON repeats those names in every row. Result JSON decoding derives its nesting
and input bounds from the admitted term forest and page bytes. Binding-input
depth remains independent; a deeper native result that fits egress admission
does not inherit the binding-input depth limit.
An oversized indivisible item or receipt refuses publication, never clips RDF.
`result_release` releases these captures; status and maintenance share expiry
accounting. Core status reports `sparql_read_handles`, `sparql_read_bytes` and
their effective maxima/lease. No page read renews a lease or pins evidence.

The graph request JSON uses the shared scope object, source/receipt-time filters,
`page_size`, `scan_budget`, `require_complete_index`, optional `base_iri`, and
`layers` flags (all three enabled by default). `bindings` is an array of
`{"name":"predicate","term":<PurRDF canonical term JSON>}`; native projection
validation owns its term semantics. Names are at most 128 UTF-8 bytes, with at
most 64 bindings. JSON member order does not change the native binding identity.
The transport admits at
most 512 expanded transport nodes, 256 KiB term admission, and
native projection nesting limit 16. Example:

```json
{"store_id":"STORE_ID","query":"SELECT ?record WHERE { ?record <urn:sparrow:vocab:payload> ?payload }","page_size":100,"layers":{"content":false}}
```

Schema 53 identifies host read admission as `sparrow-rdf-source-v2` in
`limits.source_profile` and `profile_ids`, independently of the native governor
profile. Capture admits prospective bounded index rows and the actual pinned
catalog body/key bytes before native catalog decoding. Catalog entries retain
their original width, 64x memory charge, scan and time checks. Body admission uses
the same sticky source account without counting a second logical request or row.
All source and native governor ceilings remain unchanged. Terminal iterator
advances are admitted too; these counters describe admitted work, not physical
RocksDB block reads or process RSS. Unknown/missing source profiles refuse at the
agent boundary instead of claiming the current law.

A SPARQL, SPARQL-explain or correlation request's cost follows its scope's graphs
and rows, not the store's size. When the scope is narrower than the whole live
store (a `selection` or `pin` scope, or a `live` scope with any source,
receipt-time or diagnostic filter), the read enumerates the graphs of the captured
owners from the owner-to-graph index and reads only those graphs' rows, in the
same global order and with the same union-default deduplication as the
store-wide plan, so answers and certainty do not change. Requests and row visits
are charged under the same law. A request over the whole live store reads the
store's rows by definition. The host ceilings are unchanged.

Record and empty-artifact timelines share one native borrowed iterator. It
checks key/identity widths before copying or loading a catalog and preserves
native status errors and half-open receipt bounds. This removes the previous
512-KiB charge for every tiny catalog body and preserves index integrity.

Schema 54 and source profile `sparrow-rdf-source-v3` add independent
populated-artifact metadata. Live graph scopes
include complete eligible artifacts on their own receipt timeline. Explicit
whole-artifact and pin selections include that metadata alongside their record
expansion; selecting an individual record does not select its whole parent.
Diagnostic filters include a populated artifact only when its eligible records
prove a match in the same capture. Empty artifacts retain explicit unknown
diagnostic coverage and strict refusal. Metadata-layer exclusion suppresses all
artifact quads without erasing known membership.

The new timeline and receipt-bearing RDF ownership marker are published atomically
with the catalog. Direct ingestion shares its existing record RDF dictionary
writer; staged imports publish the parent after validating their complete byte
cover. Expiry and eviction retire the parent graph and timeline through that same
reference owner, while individual record pins retain their original evidence.
Startup fences older writers with store formats 55 through 65, preserving each
original authority family. One-owner migration pages retain durable progress and
original clocks. Native streaming manifest headers supply scalar metadata without
materializing large record/chunk arrays; their input and scalar allocations share
the existing finite catalog account. Record catalog bodies retain their 64x DOM
charge. The source/request/row and native governor ceilings remain unchanged.

Historical test fixtures retire artifact-only graphs through a dev-only feature
entry into that production owner before removing feature checkpoints. The shared
test-support crate selects the feature; ordinary runtime builds do not.

Optional `limits` counters use unsigned decimal strings: `fuel`, `answer_rows`,
`intermediate_cells`, `scratch_bytes`, `live_bytes`, `requests`, `io_bytes`,
`row_visits`, `source_lease_ms`. Defaults and actual effective limits are echoed
in each page. Remote requests are always zero. Fuel zero is a real native
governor setting, not a request for an unbounded query.

Typed RDF values use a flat child-before-parent term forest with page-local
`UInt32` links, preserving blank scope, datatype, language, direction and nested
triple structure. Unreachable nodes, forward/cyclic references and expanded DAG
amplification refuse admission. Persistent native dictionary IDs never cross
the wire. Graph items distinguish primary/auxiliary streams, named declarations,
quads, reifiers and annotations. Query diagnostics retain native severity,
location, detail, presentation arguments and exact 128-bit capacity values.

Agent `rows.native_result` uses PurRDF's own SPARQL JSON serializer; graph results
carry its extended N-Quads envelope. Explicit `named_graphs` and
`auxiliary_graph` preserve declarations and SELECT auxiliary graphs that the
native JSON result envelope does not otherwise include. Each object describes
one page fragment, not the entire leased answer. Native `Certain` remains
`answer_certainty=certain`, while `AtMost` uses `candidates` instead of `rows`.
Unknown results expose a barrier without answer/candidate data. Page counts
count transport items, never proven answers. Query failures preserve the receipt
and native evidence, set MCP `isError`, and make the CLI exit unsuccessfully after
printing its failure JSON. Releasing or expiring the handle releases only replay
memory. It never changes evidence retention.

Storage formats 13/14/15/16 fence older writers for the basic, consumption,
watch-registry and handoff states. Existing 9/10/11/12 stores durably advance to
the corresponding state before serving, retaining their completed recordless
index and store identity. Earlier recordless upgrades also preserve their
consumption/watch/handoff authority. Absent historical diagnostic fields remain
unprofiled. Schema 22 changes query counts to the typed `Count.known`/`unknown`
union and adds scope coverage. Every query request carries `Scope.schemaVersion`;
older/absent versions refuse with `UNSUPPORTED` before the changed reply is encoded.
CLI/MCP perform current discovery before every query, so older endpoints cannot
silently omit scope coverage or interpret unknown counts as zero. Storage remains
at formats 13/14/15/16 because this changes reads rather than persisted evidence.

The generated contract uses `Scope.sourceIds :OptionalSourceIds`, with distinct
absent and present-list states. CLI scope files and MCP use the same native JSON
decoder and typed encoder. Before sending a filtered read, these adapters require
current discovery through the native client; an older daemon is refused with
`UNSUPPORTED` rather than silently ignoring the added wire field. This discovery
check uses bounded `discover`; explicit operational `status` reads fixed
counter rows and the pin rows (see "Store counters").

Membership expansion permits at most 100,000 direct pin members and 100,000
record visits, including overlaps, and retains only bounded IDs/timestamps.
Exceeding these bounds fails before any result is published. This resolution
work is additional to `scan_budget`, which governs the subsequent chronological
candidate scan; it is not an all-I/O budget. Explicit field/text reads seek only
resolved candidates, ordered by receipt time and ID. Context reads continue
bounded directional scans of the source catalog, excluding unselected records
and reporting a scan frontier when the budget is exhausted. The writer lock
holds membership stable throughout each operation. Schema 28 adds immutable
result captures and cursors for `recordsSearch`, including its same-record field,
source-time and native ranked-text forms. Schema 29 routes standalone text search
through that same capture. Schema 30 routes native key/value discovery through the same result lease and
bounded native JSON page body. Schema 56 adds frozen scope receipts for the
paged record/text/key/value pipeline described below; other query families retain
their separate receipt contracts.

### Exact JSON key path restriction

Schema 34 adds OptionalText path to keysList. CLI `keys --path POINTER` and
MCP keys_list.path restrict discovery to that exact native RFC 6901 path.
Absent or null selects every observed path; the empty string explicitly selects
the document root. `/` selects an empty member name. Escaped names retain their
native spelling: `/a~1b` addresses a member named `a/b`, `/m~0n` addresses `m~n`,
and `/a~01b` addresses `a~1b`. There is no implicit subtree, prefix or wildcard
match. Field/value predicate syntax uses the same public PurRDF pointer parser.
Invalid pointer syntax refuses INVALID_ARGUMENT rather than appearing as no hits.

Keys and values share the existing occurrence predicate and one typed input
admission owner. JSON query paths admit at most 65,536 UTF-8 bytes before the
server allocates an owned spelling. The core enforces the same limit for direct
JSON discovery calls. The updated host capture profile is
sparrow-query-capture/7; QueryLimits.queryPathBytes reports that ceiling for
JSON captures and explicit absence for other query phases. Stored evidence,
native projection identities and storage formats are unchanged.

Key counts still aggregate all matching native occurrences across the selected
membership before pagination. Duplicate members contribute to occurrence counts;
each containing record contributes once per path/kind to record presence.
Scope coverage continues to describe selected records independently of the path
restriction. Captured selectors retain the exact optional path, including root
versus absence. Changing it on an original continuation refuses CONFLICT;
result_next resumes the original frozen selection without repeating the path.
Later ingestion, pin changes and evidence retirement do not recompute counts.

### Record, text and JSON result pagination

Typed `RecordQuery.cursor`, CLI `records --cursor CURSOR --page-size N`, and MCP
`records_search.cursor/page_size` use one captured result. `Scope.limit`, CLI
`--limit`, and MCP `limit` are page item ceilings for this operation; the agent
adapters refuse supplying both page-size spellings. Schema 29 gives `textSearch`
the same page item semantics through typed `TextQuery.cursor`, CLI
`text QUERY --cursor CURSOR --page-size N`, and MCP `text_search.cursor/page_size`.
Schema 30 adds typed cursors and page receipts to keysList and valuesSearch.
CLI keys/values and MCP keys_list/values_search accept the same cursor and
page-size options; their limit is also a page ceiling. Key counts aggregate the
entire admitted membership before pagination, preserving duplicate occurrence
counts separately from record presence. Values retain every matching native
occurrence, including duplicate members. JSON capture uses the existing native
fact matcher, with independent bounded record and value visits; exhausting either
scan budget refuses before publishing a page.
The daemon uses the complete-capture mode of the
existing record matcher and native ranker, rather than paging a truncated prefix.
Record captures without a text query that exhaust their candidate scan budget before
the receipt walk ends publish the matches found so far, with `execution` `limited` and
`certainty` `incomplete`. Their `next_cursor` continues the walk strictly after the last
visited receipt, so no record is read twice or skipped. A walk that reaches the present
reports `execution` `complete`. The continuation rules are stated below.

`records` takes the same candidate budget option as its siblings: CLI `--scan-budget N`,
MCP `scan_budget`, 1 to 100,000 and 10,000 by default. A value outside the range is
refused with `INVALID_ARGUMENT` before any request is sent. A smaller budget makes each
page return sooner, which keeps a page within the connection's idle lease.

Text queries refuse candidate scan exhaustion with `RESOURCE_LIMIT` and publish no page.
Their BM25 scores use corpus statistics over the walked set (the document count and the
total token count), so a partial walk would score differently from the complete answer.

More than 10,000 matches and result capacity exhaustion refuse with `RESOURCE_LIMIT`
before a page or handle is published. Diagnostic and applicable index uncertainty remains
explicit in the original query receipt.

An event-window record query reads receipts from the later of the caller's receipt lower
bound and the event window start less 1,800,000 ms, up to the caller's receipt upper
bound. That 30-minute allowance covers the settle of the enrolled shipper's buckets and
the measured write lateness. It sets the lower bound and orders the walk's fast part; it
is not a cutoff for later receipts. A record received before the lower bound is not read,
even when its event time is inside the window, so an event-window answer does not cover
it.

The CLI and the MCP tool report the bounds in `receipt_window`: `event_from_ms`,
`event_before_ms`, `received_from_ms`, `received_before_ms`,
`fast_part_received_before_ms`, `receipt_allowance_ms`, `possibly_missed` (true when the
walk stopped on the scan budget) and `not_covered`, which states that receipts before
`received_from_ms` were not read. A raw client on the Cap'n Proto RPC interface receives
the wire receipt (`execution`, `certainty`, the page and its next cursor) but not
`receipt_window` or `not_covered`. Such a client derives the lower bound from the event
window it sent, and reads `execution` `limited` as a partial walk. No production reader in
this repository is a raw client; the access layer is the only client of this operation
here.

A continuation handle is held in the issuing daemon's memory under a lease. It is gone when
the daemon restarts or the lease expires. A cursor whose handle the daemon no longer holds
is refused with `RESULT_EXPIRED`; the message names the three causes: another store, a
restart, and an expired lease. A live handle presented with another query, page size or
scan budget is refused with `CONFLICT`.

`Keys.page`, `Values.page`, `RecordsResults.page` and `TextSearchPage.page` use the shared typed catalog
capture receipt; `TextSearchPage.result` carries the original typed text results.
Agent output
keeps it in `page` alongside the original semantic `receipt`; its store/snapshot,
as-of, absolute deadline, total captured rows, page start and continuation describe
pagination. `total_items` counts captured proven rows, while semantic matching
counts retain their existing unknown/lower-bound laws. Pagination alone does not
mark query execution limited. Query receipt, coverage, time basis, ranking corpus,
native scores and witnesses are frozen across pages. Reading summaries neither
protects evidence nor renews the lease; raw bytes independently check retention.

A capture stages rows in an anonymous file with a maximum 64 MiB disk reservation,
subject to store admission. Retained offsets, metadata and selector capacity remain
bounded by 2 MiB, with 32 KiB per row and 32 KiB metadata ceilings. Keys aggregate
complete counts in a separately charged 32 MiB working map before writing sorted
rows; `QueryLimits.keyAggregationBytes` reports this ceiling only for keys.
Values stage each matching native occurrence in receipt-time/record-ID order,
then native occurrence order. PurRDF's native
codec owns encoding and page reconstruction; no database snapshot versions are
retained. Pages conservatively charge duplicated typed record/text rendering and
may return fewer than the requested 1..1000 items to fit 256 KiB. Variable byte
boundaries are verified by the shared lease owner. Eight handles and 8 MiB retained
result capacity are shared by record, standalone text, key and value reads across Store clones,
with fixed 60-second wall/monotonic
expiry. Status exposes record result handle counts, retained bytes and ceilings.

Cursors bind the operation as well as every membership, predicate, text query,
time interval, strictness and limit. Cursors cannot cross record, text, key or value operations, even when their
predicates otherwise agree.
Continuations replay captured rows after pin mutation/release and evidence
retirement; fresh reads revalidate current evidence. A changed query refuses with
`CONFLICT`, an invalid page boundary with `INVALID_ARGUMENT`, and expired, unknown
or previous-owner handles with `RESULT_EXPIRED`. Current schema 34 is required;
storage formats remain unchanged. `scanned` records candidate visits, not all I/O:
reference expansion, field visits and posting visits retain their independent
documented bounds and original coverage evidence.

### Artifact match grouping

Schema 43 adds explicit artifact grouping to `recordsSearch`: typed
`RecordQuery.groupByArtifact`, CLI `records --group-by-artifact true` and MCP
`records_search.group_by_artifact=true`. Grouping uses the same complete captured
record matcher, including source/time/field predicates, diagnostic coverage and
native ranked text. It does not rescore, reorder, merge or replace independent
record occurrences, or invent a file-level score.

`RecordsResults.artifactGroups` is a typed absent/list union. Agent output uses
`artifact_groups=null` when grouping was not requested and a list when it was,
including an empty list for no captured matches. Each group contains an opaque
`artifact_id`, exact `captured_matches` across the frozen capture (a `UInt64` decimal
string in agent output), and `page_indices` into this page's unchanged `rows`
(bounded `UInt32` integers). Groups are ordered by artifact ID; indices preserve
the record matcher order. Text scores and evidence remain in the original text
result. The count is of proven captured record occurrences, not all file lines,
all possible matches under incomplete indexing, or a complete file's byte length.
The original certainty and coverage govern those distinctions.

A group can span pages. Its count is frozen across continuations, while its
indices refer only to the current page. An artifact absent from a page has no
group on that page. `page.total_items` and `page_start` remain record positions,
and page size remains a record ceiling. Counts are charged to existing metadata
and capture limits; grouping does not enlarge them or bypass broad-capture
refusals. The grouping flag is part of cursor identity; changing it refuses
`CONFLICT`. Cursor-only continuation, lease release and expiry use their existing
owners. Artifact grouping creates no pin or complete-file download promise;
retrieve the original artifact or record bytes through its concrete evidence ID.
Schema discovery now requires 44; the storage representation is unchanged.

### Cursor-only continuation

Schema 31 implements typed ResultNextQuery and resultNext. CLI
result-next STORE_ID CURSOR and MCP result_next require only the original
store identity and cursor. They resume the operation, selector, page size and
scan ceilings stored in that capture; they accept no replacement predicates or
limits. ResultPage is a typed union over record, standalone text, key, value,
artifact, source and pin pages. Pin pages retain their collections/members union.

Every branch uses the same wire encoder and agent renderer as its original
operation. Query replies now explicitly identify their operation; continuation
output is identical to replay through the original operation with its cursor.
No membership, ranking corpus, source watch inventory or pin name is re-resolved.
The shared lease owner parses the cursor and validates the original variable
page boundary. Reading never renews a handle or evidence retention and never
creates another handle, except that a live artifact listing reads and publishes
its next page (schema 66). Foreign stores refuse STORE_MISMATCH; malformed/non-page
positions refuse INVALID_ARGUMENT; expired, unknown and previous-owner handles
refuse RESULT_EXPIRED. These are typed failures with no successful prefix.
Schema discovery refuses older daemons before requesting continuation.


### Frozen query capture provenance

Schema 32 extends Receipt with an optional typed QueryCapture for successful
record, standalone text, key and value result pages, including cursor-only
continuations. It binds the original CatalogReadReceipt, role-tagged native
profile identities, explicit native governor absence and typed QueryLimits.
The native JSON projection fingerprint comes from the same public profile owner
as ingestion. Analyzer, ranking and corpus identities come from the captured
native ranking result; they are absent when text ranking did not run.
The separately identified host admission profile owns Sparrow's phase ceilings.

CLI/MCP semantic receipts include snapshot_id, as_of, absolute lease deadline,
execution_status, profile_ids, native_governor, limits and stop_reason. The
original execution, certainty and coverage remain unchanged. Inactive phase
budgets are null, rather than fabricated zero. Limits include candidate,
native JSON occurrence, field and posting visits; independent membership member
and record visits; text membership, text input/terms and compiled field admission;
and result item, row, metadata, byte, page, registry and lease ceilings.
Numeric `UInt64` ceilings use exact decimal strings; requested page_size remains
a bounded integer. These are phase-specific ceilings, not an all-I/O or RSS claim.
JSON capture refusals identify the exhausted record-visit or native JSON
occurrence budget and its effective ceiling. Both use the requested
`scan_budget`; callers can narrow scope or explicitly raise that request up to
100,000. Result-item and response-byte refusals require narrower scope. No failed
capture publishes a page or a partial-success receipt.

Semantic receipts remain frozen across pages; page position and cursor stay in
the existing separate page object. QueryCapture reuses the typed catalog page
receipt on the wire. Capture evidence is admitted with result metadata and
decoded by PurRDF's native JSON codec. Retention, pin changes and profile
declarations do not recompute it. A successful capture has complete execution
and null stop_reason; capacity/scan exhaustion refuses before a page is published.

These operations do not invoke a native query governor, and native_governor is
explicitly absent. Existing incomplete index/scope certainty is preserved;
it is not relabeled as a native certified partial answer. Native graph queries
separately preserve PurRDF governor certificates through the schema-51 graph
surface. Frozen scope receipts extend these host captures in schema 56 and
graph and context captures in schema 57. [Measured explanations](#measured-native-explanation-schema-61)
and [stored-text relations](#stored-text-graph-relations-source-schema-62)
are available through the native graph surface.


### Single context capture admission

Schema 33 adds a typed ContextCapture to records_context. Each successful
operation has a fresh snapshot_id and captured as_of, the host admission
profile sparrow-context-capture/3, explicit native governor absence, and
ContextLimits. Context is one complete reply without a continuation or retained
result handle. CLI/MCP receipts report has_more=false and next_cursor=null;
there is no read lease deadline to renew. Original execution, certainty,
directional frontiers, diagnostic coverage and continuity_unknown remain visible.

Chronological visits remain independently bounded per direction. The source
timeline excludes unrelated sources before catalog decoding or visit admission.
Catalog decoding charges the anchor and every visited same-source neighbor,
including members skipped by the requested membership or diagnostic scope,
against one 32 MiB conservative allowance across both scans. The shared catalog
owner charges encoded catalog bytes at its established expansion factor before
decoding. One 256 KiB response allowance includes the anchor, both directional
outputs and a metadata reserve. Native encoded record rows use the same
conservative typed/agent envelope charge as paged searches. Byte exhaustion is
RESOURCE_LIMIT with no successful result; it never publishes a byte-limited
prefix. Request fewer neighbors or narrow the acceptance interval to reduce work.
These are host admission allowances, not a measured RSS or all-I/O guarantee.

The source timeline (`source-context-v1:`) is a disk-backed derivative of the
authoritative record and primary time catalogs. Production record and time
mutations maintain it in their original atomic batch, so a crash cannot leave
it stale. Its generation marker, `source-context-v1:!generation`, sorts before
every entry. An open keeps the cache when the marker holds the current
generation, no reconstruction failure is latched and the job checkpoint
decodes. Otherwise the open resets it in the migration fence batch: one range
deletion of the whole family, the marker, a checkpoint at `start` and a zero
`done:source-context` row. It writes no point tombstone per entry. Images
that rebuilt the cache on every open by deleting its entries in key
order; their first deletion batch removes the marker, so a cache such an image
touched, or left half cleared, is reset at the next open. The `source-context`
online migration then rebuilds the cache with the shared bounded catalog pager,
one page per maintenance admission, while the daemon serves. Until it
completes, context reads walk the primary `time:` index instead and return the
neighbors the rebuilt cache will give. Context captures its scope, protection
and membership under the writer lock, then releases it and reads the anchor and
both directions from a snapshot taken with it, so a walk that skips many other
sources' entries holds back no write; it checks cancellation every 4,096
entries. Receipt bounds stop each direction before its visit budget, so a
direction that leaves the receipt interval reports the scope boundary. A query-only daemon runs no page, so on a
stale cache its context reads keep using the time index until a writable daemon
completes the rebuild. Selected entries must agree with the primary time index and the
record's source; disagreement refuses the capture without a global scan fallback.
Corrupt record metadata found during reconstruction latches a durable failure:
`Status.migrations` reports the failure, and context keeps walking the primary
`time:` index. The latched rebuild re-verifies on the maintenance worker's migration
retry interval (60 s): the page runs again from its checkpoint, commits nothing and
fails while the metadata is still corrupt, and once the record is gone (retired by
retention, or repaired) the page succeeds, clears the latch in the same batch and
the rebuild continues. The rebuild runs last of the migrations, so a latched one
holds back no other. A reopen also resets the cache and rebuilds it. A context read that reaches the
corrupt record itself refuses with a storage failure. The failure does not
publish a partial timeline or prevent unrelated evidence reads. Other page failures, such
as storage I/O or admission, are retried like any migration page. The daemon
prints the wall time of each open phase once at startup as
`sparrowd: store_open_ms rocksdb=N identity=N upgrades=N migration_fence=N archive=N wal_sync=N state=N registries=N total=N`
(milliseconds).

Limits report direction_visits, catalog_bytes, response_bytes, output_records,
requested_before, requested_after and independent membership member/record visit
ceilings. `UInt64` limits remain exact decimal strings; bounded output counts are
integers. Record diagnostic/source-time profile references stay in each immutable
row. Context does not perform JSON projection, text scoring or a native governor
query, so its receipt identifies host admission without inventing those profiles.

A direction scan frontier reports execution_status=partial and
stop_reason=direction_scan_budget. On the segment route an archive gap reports
execution_status=partial and stop_reason=archive_gap. Otherwise execution_status=complete and
stop_reason=null. This describes host traversal only; it does not relabel
incomplete diagnostic membership or producer continuity as a native-certified
answer. A snapshot ID identifies this captured reply, not an investigation pin.


SPARQL additionally selects graph layers `metadata`, `diagnostic`, and `content`,
defaulting to all three. The default RDF graph is the set union of visible
triples; named graphs retain their separate identities. Shared content is not
duplicated per occurrence. Count events through occurrence nodes.

### Read receipts

Every search/query result includes a receipt with:

| Field | Meaning |
| --- | --- |
| `store_id`, `snapshot_id`, `as_of` | The store, eligible membership snapshot, and captured server time. |
| `execution_status` | `complete`, `partial`, or `failed` for execution over that snapshot. |
| `answer_certainty` | `exact`, `certain`, `at_most`, or `unknown`, preserving native governor evidence. |
| `coverage` | Counts of selected eligible units and ready/pending/failed/not-applicable projections; explicitly states whether the requested index coverage is complete. |
| `limits`, `stop_reason` | Effective ceilings and any governor or host limit reached. |
| `has_more`, `next_cursor` | Page continuation; pagination alone is not incomplete query execution. |
| `profile_ids` | Codec, analyzer, ranking, and governor identities applicable to the result. |

An exact result can have incomplete index coverage. A caller must check both
execution certainty and coverage before treating no matches as evidence of
absence. `require_complete_index=true` refuses the operation when selected,
applicable projections are not ready; raw/non-projectable inputs are counted
explicitly rather than treated as parser failures. The default returns available
evidence with the coverage receipt. When unready diagnostic fields prevent exact
scope counts, mark those counts unknown rather than report a fabricated zero.

Certain partial outcomes return only native-certified answers in `rows`.
At-most outcomes expose possible answers in `candidates`, with the native
certificate; they are never labeled proven matches. Unknown outcomes expose no
answer rows. Genuine operational failures expose a typed error and no purported
successful prefix. Counts and aggregate bindings retain the same certainty law.

Search reports the ranking corpus/scope and profile with its scores. Correlation
and explanation operations return supporting IDs/spans and receipts, so an agent
can inspect evidence for each asserted relationship.

## 3. MCP operations

### Native correlation (schema 58)

`correlate` is a typed Cap'n Proto operation with shared CLI/MCP controls. CLI
uses `correlate REQUEST.json`. It runs fixed native governed SELECT recipes;
callers supply typed selector parameters, never interpolated query fragments.
Example:

```json
{
  "store_id": "store:...",
  "scope": {"kind": "live"},
  "selector": {"kind": "evidence", "ids": ["record:..."]},
  "relation": {
    "kind": "cooccurs_in_interval",
    "interval": {
      "clock": "event",
      "from": "2026-10-18T10:00:00Z",
      "before": "2026-10-18T10:05:00Z"
    }
  },
  "page_size": 100
}
```

Selectors are `evidence` (1..32 record/complete-artifact IDs), `diagnostic`
(`dimension` and exact decoded string `value`), `source` (exact label `value`),
or `time` (an `interval` with receipt or event clock). Diagnostic dimensions use
the existing service/host/severity/trace_id/span_id vocabulary. All seed evidence
references are checked for retention and complete-artifact availability through
the original selection owner before filters. Both endpoints must belong to the
same captured outer scope. An eligible seed excluded by its filters produces no
relationship; a missing/unavailable reference fails before native evaluation.

Relations are `shared_trace_id`, `shared_span_id`, `shared_source`, or
`cooccurs_in_interval`. The first two compare known declared strings exactly;
they do not establish a global trace/span identity or causal link. Shared source
means the same recorded Source entity. Co-occurrence requires both endpoint times
in the explicit half-open interval; it is not a guessed relative window or a
producer-order claim. On the event clock an endpoint without a source instant is
placed at its receipt time, derived at read time from `receivedAt`. Profile
`sparrow-correlation/2` (schema 69) returns `seed_window_basis`,
`related_window_basis` and, for an event-clock time selector, `selected_basis`,
each `source` or `receipt`; they are unbound on the receipt clock.

Native rows are directed `(seed, related)` pairs, exclude self-edges, and preserve
distinct occurrences with equal payloads. Reverse pairs may both appear when
both records are seeds. Native SRJ bindings contain `seed_id`, `record_id`, both
occurrence/parent/source IRIs, exact source labels, receipt instants and original
source byte ranges (`seed_start/end`, `related_start/end`). Shared-value recipes
also return `relationship_value`; interval recipes return both window-clock
instants. Rows sort by seed receipt/ID then related receipt/ID. The IDs and spans
support original-byte inspection; a result lease does not retain those bytes.

The native result envelope, governor certificate and all partial/failure laws are
the same as raw SPARQL. `operation=correlate` and a frozen `correlation` descriptor
survive `result_next`. Its `sparrow-correlation/2` profile and
`correlation-query:<BLAKE3>` key cover recipe text and normalized typed parameters;
scope and snapshot identities remain separate. A descriptor is validated through
the same recipe owner before rendering. Source, scope, page and governor controls
share their original decoders/admission/delivery owners; remote reads stay disabled.
Content projection is not needed: correlation reads metadata and diagnostics.

All native graph replies additionally expose `interpretations`: known/unknown
event-time and per-dimension diagnostic counts among known selected occurrences.
Outer diagnostic-membership unknowns remain separate in the existing coverage.
CLI and MCP correlation replies include `interpretations.event_time.fallback`
when the selector or relation uses the event clock. It counts selected scope
occurrences whose event-clock placement uses receipt time. Raw SPARQL and
correlation without an event clock omit the field.
For correlation, `coverage.complete` also requires known diagnostic interpretations
for all selector/relation fields throughout that selected scope, not only matching
rows. Every record has an event-clock placement, so an unknown source time alone
does not leave it incomplete. An event clock does require that no selected
record's source time depends on a failed JSON projection, the same readiness law
as a strict records read.
Strict `require_complete_index=true` refuses an incomplete interpretation with
`EVIDENCE_INCOMPLETE`. In permissive mode, available relationships retain their native
certainty while incomplete coverage prevents an empty result proving absence.
Governor at-most results remain candidates and unknown outcomes expose no rows.
Raw SPARQL keeps its existing readiness law and has `correlation=null`.

Correlation requires schema 58 and uses the existing stored RDF vocabulary.

Sparrow supports stdio and localhost Streamable HTTP. Both call the daemon
through the typed Cap'n Proto client over the selected Unix or TCP endpoint.
Tools use JSON Schema inputs and bounded structured outputs. Stdio writes
protocol messages to stdout and diagnostics to stderr. It provides both read
tools and mutations.

### Local Streamable HTTP

Start the read-only HTTP adapter and point a Streamable HTTP MCP client at the
URL printed on stdout.

```sh
sparrow /path/to/rpc.sock mcp --http
# Optional IPv6 listener
sparrow /path/to/rpc.sock mcp --http '[::1]:8765'
```

The default URL is `http://127.0.0.1:8765/mcp`. The optional listener address
must be a numeric loopback address. Port zero lets the OS select a free port.
The first argument is the daemon endpoint. With a TCP daemon endpoint, pass
`--secret-file PATH` before it to authenticate the backend reads.

The HTTP adapter serves the read tools listed by `tools/list`, including
`status`, `records_search`, `records_context`, `text_search`, and `bytes_read`.
Use `status` to get the store ID for tools that require it. The endpoint uses
MCP protocol revision `2025-11-25` with stateless JSON responses and HTTP 202
for accepted notifications. It returns HTTP 405 to GET because it offers no
server-sent event stream. Request bodies are capped at 128 KiB and responses at
8 MiB. At most four tool calls run at once.

Any process that can reach the loopback port can read the logs that the
adapter's daemon connection can access. Run this listener on a trusted host
and keep it off proxies and tunnels. For per-user access, use stdio with the
Unix socket's permissions. HTTP requests must name the bound address or
`localhost` with the bound port in the Host header. If an Origin header is
present, it must match that HTTP origin.

[MCP transports](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) ·
[MCP tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)

### Tool catalog

| Tool | Principal input | Output |
| --- | --- | --- |
| `capabilities` | None | Certified status/profile identities, accepted formats, occurrence vocabulary, implemented tools/input schemas, limits, retention and clock bases. |
| `status` | None | Bounded storage/queue/projection/ingestion/pin metrics and pressure state. |
| `flush` | Store ID, current session ID, decimal sequence | Typed synchronization through that fence; reached sequence, or stale/future/store refusal. |
| `sources_list` | Filter, cursor, page size | Sources, active stream state, and known gaps. |
| `artifacts_list` | Scope, cursor, page size | Artifact summaries with byte availability and projection state. |
| `records_search` | Scope, text and/or filters, cursor, page size | Matching record summaries, text evidence, scores when applicable, and read receipt. |
| `records_tail` | Store ID, optional `after` record ID, tail filter, limit, wait | One bounded window of held and live records in store order, gaps, and the position for the next window. |
| `keys_list` | Scope, field/path restriction, cursor, page size | Observed diagnostic fields and JSON pointers, kinds, record-presence counts, and read receipt. |
| `values_search` | Scope, optional JSON pointer/kind/lexical/decoded text, cursor, page size | Exact matching value occurrences and parent evidence IDs/spans, with read receipt. |
| `records_context` | Record ID, scope, ordering basis, bounded before/after counts | Retained neighbors (source-local on the database route, across sources on the segment route), gap information, and read receipt. |
| `artifact_get` | Artifact ID | Metadata and availability, including retained-record-only provenance after parent expiry. |
| `record_get` | Record ID | Record metadata, parsed fields, projection/profile references, and source spans. |
| `bytes_read` | Artifact/record/completed-generation ID, offset, length, encoding | Exact bounded bytes with original offset/length. Refuse an unavailable complete representation rather than substitute surviving partial bytes. |
| `sparql_query` | Query, scope, graph layers, bindings, limits, coverage requirement | Typed native query result, result handle/page, and receipt. |
| `sparql_explain` | Same closed request contract as `sparql_query` | Structured native measured-work ledger, original governor/source/scope receipts and immutable continuation; no query-answer certificate. |
| `correlate` | Scope and seed IDs or trace/span/source/time selector | Relationships and their supporting evidence; implemented through prepared queries/retrieval. |
| `result_next` | Store ID, result cursor | Next page from the same leased result; an expired handle refuses continuation. |
| `result_release` | Store ID, snapshot ID | Release the captured replay lease and memory; never releases evidence pins. |
| `ingest_get` | Import/request ID | Raw acceptance/durability, projection states, source checkpoint, and deletion state. |
| `pins_list` | Store ID, cursor, page size, scan budget | Active named collections and deadlines under one finite captured metadata lease. |
| `pin_get` | Store ID, exactly one pin name or ID, cursor, page size, scan budget | Collection identity, deadline, revision, and captured members; continuations preserve the captured name resolution. |
| `pin` | Request ID, name, concrete targets, days | Durably created/extended collection and actual expiry. |
| `pin_renew` | Request ID, pin ID, days | Durably extended deadline. |
| `pin_release` | Request ID, pin ID | Durable removal of that collection's protection; ordinary retention still applies. |
| `text_search` | Text, scope, cursor, limits | Native ranked postings, corpus/profile identity, source spans and coverage. |
| `rdf_inspect` | Store ID, record ID | Persisted native projection state, graph references and stream counts. |
| `source_time_define`, `source_time_get` | Source and optional explicit extraction/representation | Immutable JSON-pointer or bounded whole-log timestamp profile; no reinterpretation of existing evidence. |
| `diagnostic_define`, `diagnostic_get` | Source and optional pointer mappings | Immutable normalized diagnostic interpretation profile. |
| `retention_metrics` | Store ID and finite catalog/payload/visit limits | Logical retained window and shared payload ownership; no physical reclamation certificate. |
| `payload_lookup` | Store ID, payload id, optional cursor and page size | The held artifacts of one content digest, from the payload id index; exact once the `payload-index` migration completes, pending before. |
| `syslog_listener_get` | Store, source and listener IDs | Actual binding, framing, limits and process-scoped counters. |
| `file_generation_get` | Store ID and generation ID | Original file declaration, durable checkpoint and terminal/completion evidence. |
| `file_finish`, `file_finish_get` | Immutable original completion intent | Retained producer-finish admission/progress; no source deletion. |
| `watch_handoff`, `watch_handoff_get` | Immutable original handoff intent | Durable claim/publication/removal progress for completed files or producer-finished tail generations. |

`sparrow ENDPOINT capabilities` and the MCP `capabilities` tool share one
document and the certified status renderer. `transport="capnp"` identifies
the protocol; `transports=["unix","tcp"]` lists supported endpoint kinds,
not enabled listeners or the current connection. The document includes the
implemented tool catalog and its closed input schemas, accepted `formats`,
`vocabulary.occurrence_namespace`, retention basis and record clock choices.
Formats come from native generated enum introspection through the shared SDK
label owner; the vocabulary namespace is shared with occurrence RDF generation.
Its nested `status` is a current operational read, with
the same integrity checks and cost as explicit status; it is not the catalog-free
typed `discover` operation used internally for compatibility admission.

### Measured native explanation (schema 61)

`Sparrow.sparqlExplain`, CLI `sparrow ENDPOINT sparql-explain REQUEST.json` and
MCP `sparql_explain` accept the same closed input schema as `sparql_query`:
query/base IRI, typed substitutions, retained selection, temporal/diagnostic
filters, graph layers and finite source/native governors. They call native
`explain_governed_fallible_view` through the same captured scope and admission
owner as query execution. Remote requests remain zero; UPDATE is refused.

The typed `SparqlOutcome.explanation` carries the original native profile ID,
version, digest, stop polling granularity and charge schedule, plus statement
index support. Its paged entries preserve native node ordinals/depths/labels,
per-charge counters, total fuel, rows, cells and optional planner estimates;
join-order/statistical descriptions; and physical strategies with optional
provider/registry identity, actual work and optional access estimates. Unknown
estimates remain absent. Sparrow does not render/reparse native explanation
text, reprice native counters or evaluate the query a second time for paging.

Query answers and explanations share one eight-handle/8 MiB native capture
family, the existing 256 KiB page/64 KiB metadata ceilings, `result_next`,
`result_release`, cancellation and the original absolute one-minute replay
lease. Repeated cursors replay the same captured range without renewing it.
An entry that cannot fit a page fails before publication. Every page retains the
original native governor, source evidence, independent coverage and frozen scope.

The shared agent renderer reports `operation="sparql_explain"` and
`execution_status="measured"` or `"stopped"`. It deliberately omits
`answer_certainty`: a stopped measured ledger does not certify query answers.
Native parse/operational failures report `"failed"` with original diagnostics
and evidence. Without `text_relations`, declaration lists are explicitly empty.
Schema 62 supplies the optional ordinary stored-text registry described below.
Unsupported custom aggregate or native ranked-retrieval declarations fail
before publication rather than being silently omitted.

The synthetic
[load/native measurements](load-qualification.md#schema-62-native-graph-and-text-follow-up)
and [turnover](turnover-qualification.md#schema-62-retention-and-native-compaction-policy)
qualify their declared finite workloads.

The query interface supports read forms such as SELECT, ASK, CONSTRUCT, and
DESCRIBE through PurRDF. Preserve RDF term kind, datatype, language, base
direction, and triple-term structure using its result serializers. SPARQL UPDATE
does not provide arbitrary mutation of Sparrow's derived storage; it is refused
by the read surface.

### Stored-text graph relations (source schema 62)

`sparql_query` and `sparql_explain` optionally accept the closed object
`text_relations: {"ranked_iri":"urn:investigation:rank", "spans_iri":"urn:investigation:spans"}`.
Both names must be distinct absolute IRIs, each at most 1024 UTF-8 bytes. The
typed RPC uses the same optional pair. Omitting it registers no text relations.

```sparql
SELECT ?doc ?record_id ?score ?rank ?matched WHERE {
  ?doc <urn:investigation:rank> ("needle" ?record_id ?score ?rank ?matched) .
  ?doc a <urn:sparrow:vocab:Record> .
} ORDER BY ?rank
```

The bound string needle uses the stored profile's native analyzer. Distinct
analyzed terms match with OR semantics. Scores use native BM25 over the entire
captured covered corpus, including when the document is bound. Ranks are global
within that corpus, start at one, and break score ties by record ID. `matched`
counts distinct matched terms. `doc` joins the existing occurrence graph;
`record_id` is the opaque ID accepted by `bytes_read`.

```sparql
SELECT ?record_id ?term ?start ?end ?basis ?path ?coarse WHERE {
  ?doc <urn:investigation:spans>
    ("needle" ?record_id ?term ?start ?end ?basis ?path ?coarse) .
}
```

Each span is persisted occurrence evidence, with record-local byte offsets
`[start,end)`. `raw_record` spans identify original lexical bytes and have an
empty path. `decoded_json_scalar` spans carry the native JSON pointer; escaped
strings can have coarse spans covering the original string contents, excluding
quotes. A span does not assert a token ordinal or a narrower exact alignment.
The relation streams stored postings; it does not reanalyze retained payloads
or rebuild a resident text index.

Every response and continuation carries `text_corpus`: profile, analyzer and
ranking identities, corpus ID, document/token counts, relation names and
ready/failed-or-incomplete/not-applicable coverage. Counts use decimal strings.
The corpus identity describes ordered covered records and their lengths; the
snapshot sequence identifies this execution's storage version. Different
corpora's scores are not directly comparable. Empty analyzed records contribute
coverage but no scoring document. Membership completeness and projection
coverage remain independent of native answer certainty. Strict requests refuse
failed text interpretations. The original snapshot, finite host/native budgets,
cancellation, storage-failure precedence and result lease apply to both relations.

Measured explanations page the actual native relation descriptors (IRIs,
arities, volatility and access modes) alongside node work. Custom aggregate and
native ranked-retrieval declarations are not registered by this input.
PurRDF's selected fallible-query return type does not expose its internal
relation-witness ledger; Sparrow does not invent a returned generation or
service-level attestation. Schema 62 exposes these relations through both
typed transports and CLI/MCP.

### Recordless artifact RDF writer authority

Schema 52 adds independently captured metadata for complete zero-byte artifacts,
including empty JSONL/log inputs. These have no record occurrence and no content
projection. Their native PurRDF metadata uses `Artifact`, `payload`, `source`,
`sourceName`, `receivedAt`, `expiresAt`, `byteLength` and `format`. Record and
artifact envelopes share one builder implementation; the persisted dictionary,
statement indexes and native query evaluator remain the original owners.

Publication commits the empty-artifact temporal index, RDF owner and catalog in
one batch. Expiry/eviction retire its graph and ownership marker with its evidence;
graph retirement consumes a bounded maintenance unit. Live graph scope streams
the existing `empty-time:` index in the same half-open receipt interval. Concrete
artifact and pin selections use the shared membership owner and do not expand an
empty artifact into a fabricated record. Source filters precede diagnostic
coverage. An otherwise eligible empty artifact cannot satisfy record diagnostic
filters: permissive reads exclude it and count `artifact_diagnostic_unknown`;
strict reads refuse `EVIDENCE_INCOMPLETE`. Metadata layer exclusion removes its graph.

Graph coverage keeps `known_selected_records` unchanged and separately reports
`artifacts_visited`, `known_selected_artifacts` and
`artifact_diagnostic_unknown`. Completeness requires known artifact membership as
well as the existing record/content conditions. Captures use the original native
snapshot and read/scan/catalog governors; they do not pin evidence. Missing
required temporal/RDF ownership fails without successful rows.

Store formats 44 through 54 add this feature respectively to existing authority
families 33 through 43: basic, consumption, watches, handoff, completed tail,
pressure without/with watches, receivers without/with watches, and manifest
retirement without/with watches. The stored identity fences older writers; one
internal map preserves the underlying authority checks across later transitions.
Public discovery returns the actual fenced identity. No authority is discarded.
Startup fences before backfill, then resumes durable one-owner batches through
the shared catalog pager and RDF writer. This prevents separately resolved term
counters from colliding in one batch. The service stays unavailable until backfill
finishes. A missing checkpoint or unfenced pre-existing owner is a storage failure.
Each new graph batch uses the original linked-file measurement, maintenance
reserve and complete write-batch estimate before its durable migration commit.
Capacity refusal preserves the prior checkpoint and can resume after space or
budget recovery. Direct empty ingestion also admits its final RDF/catalog batch
through the original live publication observer before any dependency is committed.
The development service adopted schema 52 and format 48 after closed-copy
migration qualification and a fresh closed-store backup.

### Core graph vocabulary

Sparrow's vocabulary is `urn:sparrow:vocab:`. Metadata uses `Artifact`, `Record`,
`Source`, and `Stream` classes. Its initial query predicates are:

| Predicate | Value |
| --- | --- |
| `receivedAt`, `expiresAt`, `eventTime` | Typed UTC `xsd:dateTime`. `eventTime` is a source instant only and is absent when the source time is unknown. `expiresAt` is the ordinary retention deadline, not an implicit pin renewal. |
| `eventTimeFallback`, `eventTimeBasis` | On a record without a source instant: its receipt instant as a typed `xsd:dateTime`, and the simple literal `receipt`. Absent on a record with `eventTime`, so a query cannot confuse the two (schema 69). |
| `source`, `stream`, `artifact` | Entity IRIs linking an occurrence to its origin, generation, or parent. |
| `payload` | Content IRI corresponding to the occurrence's exact payload identity. |
| `projection` | Named graph IRI for a content projection under its recorded profile. |
| `byteLength`, `sourceByteStart`, `sourceByteEnd` | Typed nonnegative integer lengths/half-open offsets. |
| `service`, `host`, `severity`, `traceId`, `spanId` | Normalized diagnostic strings when available; source spelling remains in the original evidence. |
| `sourceName` | Exact logical source label on each occurrence and its `Source` entity. |
| `streamKind` | `producer`, `file-generation`, or `receiver-window`, identifying the native origin represented by a `Stream`. |
| `intakeEndpoint` | `ingest-socket` on an artifact or record accepted on the ingest socket; absent otherwise (schema 68). |
| `peerUid`, `peerGid`, `peerPid` | The ingest-socket caller's `SO_PEERCRED` user, group and process IDs as `xsd:nonNegativeInteger` literals, on the artifact graph and each record's metadata graph. |

Schema 55 makes minimal `Source` and `Stream` provenance queryable in the
metadata layer. The Source IRI is the same identity exposed by `sources_list`.
Records with a declared producer position, tail generation, or receiver window
link through `stream` to that identity; existing `fileGeneration` and
`receiverWindow` links remain available. Ordinary file imports do not invent a
Stream. A receiver window identifier names one listener instance under one
source and carries no sender continuity. Mutable stream state is not an
immutable RDF fact.

These facts belong to the occurrence's metadata graph. Identical facts collapse
in the default union; named graphs preserve their occurrence contexts. A pinned
record retains its minimal Source and Stream facts after its parent artifact or
stream registry entry expires. Retirement removes them with their last selected
evidence owner. Registry-only sources or windows without retained occurrences
remain discoverable through the typed registry operations. Excluding the metadata
layer excludes these facts without changing scope membership.

Store formats 66–76 preserve the underlying authority families while excluding
older writers. Startup durably fences both provenance migration jobs before
visiting record and artifact graph owners, including private prepared imports.
Each bounded page replaces one owner through the existing native RDF dictionary,
reference and index writer, then checkpoints atomically. Missing terms, conflicting
origin identities, unsupported metadata stream shapes or insufficient admission
fail explicitly. The store is served only after both jobs complete. New graph
publication and retirement maintain an atomic per-owner provenance marker.

Store formats 110–120 (and 121–131 for an archiving store) fence a store for
intake provenance before it first accepts ingest-socket evidence or begins an
ingest-socket import, so an older writer refuses the store rather than
publishing or rewriting evidence without its `intake`, `peerUid`, `peerGid` and
`peerPid` facts. A store that never served the ingest socket keeps its earlier
family. Like the archive family, the fence includes the log time law.

Archive manifests and link quads use the same namespace: `ArchiveStore`,
`ArchiveSegment`, `ArchiveTable` and `QuarantineEntry` classes, and
`payloadSha256`, `archiveFormat`, `storeId`, `table` and the other predicates
listed in [the archive format](archive-format.md#9-no-manifest). Archive segments
hold only these facts and the store's existing graphs.

The API returns occurrence/graph IRIs; clients do not construct them by guessing
an opaque ID's layout. PurRDF JSON and Markdown graphs retain their own explicitly
selected vocabularies. For example, the following query finds retained error
occurrences rather than counting shared payloads:

```sparql
PREFIX sp: <urn:sparrow:vocab:>
SELECT ?record ?receivedAt ?payload
WHERE {
  ?record a sp:Record ;
          sp:receivedAt ?receivedAt ;
          sp:severity "ERROR" ;
          sp:payload ?payload .
}
ORDER BY DESC(?receivedAt) ?record
LIMIT 200
```

## 4. Named pin example and rules

An agent captures selected evidence with the following `pin` input:

```json
{
  "request_id": "investigation-1-pin-request-1",
  "name": "problem_investigation_1",
  "targets": {
    "artifact_ids": ["artifact:17"],
    "record_ids": ["record:42", "record:43"]
  },
  "days": 10
}
```

An illustrative receipt for a new collection is:

```json
{
  "store_id": "store-example",
  "request_id": "investigation-1-pin-request-1",
  "pin_id": "pin:8",
  "name": "problem_investigation_1",
  "created_at": "2026-10-06T12:00:00Z",
  "expires_at": "2026-10-16T12:00:00Z",
  "revision": "1",
  "direct_member_count": "3",
  "durability": "durable"
}
```

Names are case-sensitive UTF-8 labels, 1–128 bytes, without control characters.
They are not filesystem paths. Targets must be concrete, non-empty, live IDs.
Duplicate direct members are counted once; file expansion/dependency counts are
reported separately. A frozen selection can be built from paginated search
results, but no pin continuously tracks a query or future stream appends.

`pin` adds to the named active collection and uses
`max(current_expiry, now + days)`. `pin_renew` extends that identified collection
with the same rule. Neither operation shortens an existing deadline. Successful
calls return their actual expiry, revision, and durable receipt. A retry with the
same request ID returns the original receipt rather than moving the deadline.

Mutation validation and commit are atomic with respect to expiry and eviction.
One invalid target refuses the whole call. Operations may carry an optional
`expected_revision` for conflict detection; a mismatch makes no change. Exceeding
membership/admission limits refuses the call rather than silently pinning a
subset. Server limits are exposed through `capabilities`.

Release operates on the stable pin ID, so it cannot release a replacement that
reused the same name. It leaves other pins and unexpired ordinary retention in
force. Names can be reused after expiry/release with a fresh ID. Pinning for ten
days does not shorten a record that would ordinarily remain for another twenty.

## 5. Cap'n Proto ingestion, queries, and administration

### Producer source admission

The daemon applies [configured source bindings](deployment.md#producer-source-bindings)
to inline ingest, ordinary and sealed events, and staged imports. It
checks the source before starting an import and checks the stored source
before resuming, publishing or cancelling it. Existing import ownership
checks also apply. A refusal returns nonretryable `PERMISSION_DENIED`
with the source label and producer class. No evidence is staged or
published by the refused operation.

### Segment receipt, read-back and context (schemas 75 and 76)

The `Artifact` result of `ingest`, `eventsIngest` and `sealedEventsIngest` gains the
field `segmentReceipt @12 :OptionalSegmentReceipt`, after `intake @11`. Its value is a
`SegmentReceipt`: `sequence`, `receivedAtMs`, `firstOrdinal` and `lastOrdinal`, which
give the segment that holds an accepted batch, its receipt time, and the ordinals of
its first and last record. An instance of any role configured with `segment_store_path` appends each acceptance
to its segment store and sets the field; an instance without it leaves the field absent.
The SDK counts the records of an acceptance that carries the field from its ordinals, so a
producer's acknowledgement check holds on either route.
An instance with `segment_store_path` accepts inline requests only: a staged
import, including the `import` route the CLI uses for a file, is refused at publication
with `INVALID_ARGUMENT`, and a replay of an import published before the segment store
opened returns its receipt. An acceptance writes no artifact or record row. The segment
store is the record of acceptance.

**Repeated producer batches.** A batch of `eventsIngest` or `sealedEventsIngest` is named by
its source, its `clientInstance` and its first and last sequence. The store keeps the last
accepted batch of each producer instance and compares the next one with it:

| The batch that arrives | Answer |
| --- | --- |
| The same source, range and bytes | The `segmentReceipt` and `receivedAt` of the first acceptance. Nothing is appended. The `id` of the `Artifact` is new. |
| The same source and range, other bytes | `CONFLICT`, not retryable. Nothing is appended. |
| Any other | It is appended. |

The comparison runs where batches are appended, so it also covers a repeat that arrives while
the first attempt is still queued. That repeat gets the outcome of the first attempt, its error
included. The guarantee has these limits:

- Only the last batch of an instance is known. A producer that sends a new batch only after the
  answer to the one before, as a spooled producer does, repeats no other.
- The store knows 4,096 instances. The one whose batch was accepted first gives way to a new one.
- After a restart, the store knows the batches of its newest segment, from the
  [receipt sidecar](segment-store.md#21-receipt-sidecar). The sidecar does not hold the source, so
  until the instance sends its next batch, the same range and bytes under another source are answered
  with the first receipt and nothing is stored. Other bytes under a known range are appended.
- A batch is appended again when it lies in an older segment after a restart, when its sidecar entry
  was not written, and when the sync of its segment failed and the failure reached the state file.
  If the state file could not record the failure, the restart cannot tell it, and the
  [segment store](segment-store.md#41-catalogue-and-state-file) states that limit.

Every other route appends a retried request again. So do another store and a batch outside these
limits. Segment records are at-least-once there.

Schema 76 adds `sequenceRead` (method 58), which reads the segment file and returns the
records of one segment whose ordinals lie in `firstOrdinal..endOrdinal` (end exclusive), in
ordinal order, with their bytes. A sequence the store does not hold answers `NOT_FOUND`. A
read serves only the records the segment file holds as complete pages; a segment still being
written returns its complete pages. `payloadLookup` on an instance with a segment store
answers from the receipt sidecars in its `segmentReceipts` field (schema 76, field 5), which
is empty on every other instance. A lookup that matches nothing while part of its scope was
not read answers `LOOKUP_INCOMPLETE`, as [the segment store](segment-store.md) states.
`SCHEMA_VERSION` is 77; a client on an earlier schema is refused by a daemon on 77, as for
every additive schema change.
Rollback to a binary before schema 76 is possible only if the store is discarded,
because the older catalogue scanner rejects the `segment` member of an artifact row.

Schema 77 adds `archiveCoverage` (field 11) to `RecordsResults`, set by the segment route and
absent from the database route's answer. `origin` is `local+archive` when the search also covered
the segments that retention deleted, from their archived copies, and `local` when it read the
segment store only. `floor` is the daemon's `segment_retention_floor_ms`. When records can be
missing from a part of the scope's receipt interval, `gap` is true and `[gapFrom, gapBefore)` is that
part, and the receipt's certainty and the event coverage report the answer as incomplete.
[The segment store](segment-store.md#segments-in-the-archive) states when there is a gap.
`ArchiveCoverage.damaged` (field 5) names up to 100 of the `damagedTotal` (field 6)
[damaged segments](segment-store.md#damaged-segments) that the answer opened, the oldest first. The
answer holds what could be read of them, and the gap covers their receipt times. Both fields are
additions to schema 77, whose number is unchanged; a client that does not know them reads the gap.
The agent's `records_search` output (CLI and MCP) renders it as `archive_coverage` with
`origin`, `floor`, `gap` (`null`, or `from` and `before`), `damaged` and `damaged_total`; the
database route renders `null`.
A cut segment-route answer carries its continuation in `page.next_cursor`; the next call
repeats the query with that value as the cursor. The cursor is opaque. It is bound to the scope and
the query, and the page size and the scan budget can change between pages. It is also bound to the
records that the store held at the first page: a record accepted later is in no later page, and a new
search finds it. The order is the store's receipt order, segments by sequence and records by ordinal,
so records with one receipt time keep their places. A cursor holds no lease and no memory in the
daemon, and stays valid over a restart. A cursor of another scope or query answers `INVALID_ARGUMENT`,
and so does one from a release that wrote another form. When the record at which the next page
starts is held neither locally nor in the archive, the answer is `RESULT_EXPIRED`: repeat the search
without a cursor. When its segment is not local and the archive cannot be read, the answer is `STORAGE_FAILURE`,
and the same cursor works again once the archive can be read. A caller learns that more records match from
`has_more` or the cursor, not from the receipt: a cut page is `complete`, with its qualified
and eligible counts unknown. The agent's ingest output renders the
acceptance's `segmentReceipt` as `segment_receipt` (`sequence`, `received_at`, `first_ordinal`,
`last_ordinal`), from which a caller reads the `segment:<sequence>:<ordinal>` identities
of its records, and `null` where the daemon sent none.
Rollback to a binary before schema 77 loses the field only.

`recordsContext` with a `segment:<sequence>:<ordinal>` anchor on an instance with a segment
store reads the segment route. The neighbors are the records adjacent to the anchor in the
store's receipt order, segments by sequence and records by ordinal, across every source. The
scope's receipt interval, exact source and source alternatives select the anchor and its
neighbors; a record they reject is neither returned nor counted, and an anchor they reject
answers `NOT_FOUND`. A selection other than the live store, a diagnostic scope filter and
`requireCompleteIndex` are refused with `INVALID_ARGUMENT`, and `before + after + 1` must not
exceed the scope's limit. `scope.scanBudget` is the most segment files one direction reads;
a closed segment whose catalogued receipt range misses the scope's interval is skipped without
being read or counted. A segment that retention deleted is read from its archived copy, at its
place in the order, and counts toward the budget.
`Context.archiveCoverage` (field 7) has the type and meaning it has in `RecordsResults`; its gap is
the interval in which a neighbor can be missing because its segment was not read in full, and it
names [damaged segments](segment-store.md#damaged-segments) as a search does. A context read fails
with `STORAGE_FAILURE` when the anchor cannot be read from its segment.
`ContextSide.stop` (field 4) says why the walk of a side ended: `requestedCount`, `scopeBoundary`
or `scanBudget`. `ContextSide.frontier` is `scanBudget` for every side from which a record can be
missing, by the budget or by a segment that was not read in full, and equals `stop` for the others. The receipt then
reports limited execution and incomplete certainty.
Both fields are additions to schema 77, whose number is unchanged. A client that does not know them
reads the frontier and the receipt, and so takes an answer with a gap as partial. A daemon that does
not know them leaves `stop` as `unspecified` and the coverage absent; the client then reads the
frontier alone. The database route sets neither field.
The agent's `context` and `records_context` output renders `stop` as each side's `frontier`, and
the coverage as `archive_coverage`. The receipt's `stop_reason` is `direction_scan_budget`, or
else `segment_damage` when a segment is damaged, or else `archive_gap` when the archive was not
read.
A segment or record that neither the store nor its archive holds answers `NOT_FOUND`. The
capture's `directionVisits` is that segment budget; its catalog, reply and membership
allowances are zero because the walk reads no catalog and admits no selection. Each row's
record and artifact identity is the segment record identity, and its event time is the
record's source time with the profile bound to its source. A segment record has no retention
deadline of its own, because the archive pass retires whole segments, so `expiresAt` carries
its receipt time. A caller reads the record's bytes through `sequenceRead` with the identity's
sequence and ordinal. The CLI `context` and MCP `records_context` accept a segment
record identity as the anchor and render the answer as on the database route.

`tailFollow` (method 59) follows the records an instance with a segment store accepts after the call,
or after a record it already holds.
It takes a `TailQuery` (the store id, a `TailFilter`, a `capacity` in records, zero
for the default of 65,536 and at most 1,048,576, and the optional position `after`) and a
`TailCallback` capability, and
returns once the follow is subscribed, with a `TailFollow` capability. Calling `end` on
that capability or releasing it ends the follow, as does a failing callback. Ending
cancels the callback task even while a delivery is outstanding, so a stalled callback
does not keep the follow. An instance with no segment store answers `UNSUPPORTED`, and
the producer-only endpoints refuse the method. The daemon subscribes once per follow.
The query socket holds at most 16 follows open over all its connections and refuses the
next with a retryable `RESOURCE_LIMIT`. A follow that ends frees its place. The private
socket has no such limit.

The follow's buffer is the store's subscription, bounded by `capacity` records and by
64 MiB of queued record bytes, the default bound on the record bytes in the writer's queue.
When a flush would pass either bound the follow drops its oldest flushes first. A flush
larger than either bound drops everything held and itself. A flush has at most 65,536
records and 16 MiB unless one request is larger, in which case that request is a flush of
its own and drops itself if it passes a bound. Three flushes sit outside the buffer and are
never counted as dropped: the one being delivered to the callback, the one in the one-slot
hand-off and the one in the forwarding thread's hand. The byte bound applies to the queued
bytes only; the three outside flushes are additional, and each is bounded by the flush
limit. A stalled callback therefore pins at most the buffer plus three flushes.

The filter's members are optional and all must hold. `source` is an exact source.
`host` is a list of alternatives matched against the record's diagnostic host by exact
decoded string. `severityFloor` is `emerg`, `alert`, `crit`, `err`, `warning`,
`notice`, `info`, `debug` or a digit 0 to 7; a record passes when its diagnostic severity
is on that ladder at the floor or more severe, and a severity off the ladder does not pass.
`text` is analyzed by the store's analyzer and a record passes when it holds every token,
in its raw text or a decoded JSON string; an opaque record holds no text and no term
selects it, as for a search. `field` is one JSON field equality, a
`JsonPredicate` with a lexical or decoded value, over the record's native
occurrences; without a path it holds when any value of the record equals it. Host and severity come from the record's source as for a search: the
source's diagnostic profile over a JSON record, read once per source for the follow, and
the header of a syslog record. A record that cannot show a value the filter names, such as
a record that is not JSON, does not pass. A malformed filter is refused when the follow
starts.

The callback receives `TailDelivery` messages in order. A `batch` holds the matching
records of one flush, in ordinal order, with the bytes accepted. A `gap` holds `dropped`,
the records lost since the previous delivery, which are older than the next batch, and
`totalDropped`, every record this follow has lost. The follow forwards from a thread of
its own, which takes deliveries until the hand-off to the callback task is full. While the
callback is busy the subscription fills and the store drops the follow's oldest flushes,
so a stalled callback never slows intake or another subscriber. `ended` is the last
delivery when the follow cannot continue, with the failure that ended it; a store that
shuts down ends the follow with no delivery. `status.tailFollow` reports the follows
running and the records they have lost since the daemon started. The store adds a record
to the total as it drops it, so the total is current while a callback is stalled and keeps
the records of a follow that ends before it takes its gap.

A follow ends with its connection, and the connection limits apply to it (see
[RPC connection admission and leases](#rpc-connection-admission-and-leases)). A
connection closes after 60 seconds without bytes from the peer, and at the latest 10
minutes after its admission. The reply to a delivery counts as bytes from the peer; a
delivery the daemon sends does not. A follow with no matching record for 60 seconds, or
with a callback that holds a delivery that long, therefore loses its connection unless
the peer sends another request. No `ended` delivery reports such a close; the abort
reason of the connection names the limit. A new follow without a position delivers only the
records accepted after its own call.

#### Resume a live tail

`TailQuery.after` (field 3) is the identity of a held record, `segment:<sequence>:<ordinal>`, in
which the segment `sequence` of a batch is padded with zeros to 20 digits. Searches report the
same identity. The client keeps it with the store id, and no other cursor exists. A follow with a
position delivers, each once and in store order:

1. the held records strictly after the position that match the filter, in batches of one segment
   with at most the flush limit;
2. one `replayed` delivery;
3. the live records, as a follow without a position does.

The daemon subscribes first and then fixes the end of the replay, so a record accepted in between
is in both and is delivered from the replay only. The same matcher applies the filter to held and
live records. The replay reads local segments and the archived copies of deleted ones. Each of its
reads takes one reader permit, as a search does, and none while the callback is busy. The end of
the follow, a daemon stop and a reopen of the store session each end the replay before the next page.

The replay ends after the last held record, also when that record is in an archived segment
numbered above every local one. It checks each segment after the position against the record count
that the store published for it, or that the segment catalogue states. A segment that retention
deleted is read from its archived copy and is no loss. A segment that is in neither place, or that
holds fewer records, ends the replay before any record of it or after it, so `replayed` states that
nothing known to the store was left out. When the segment that was the newest at the last start then
held fewer records than the state file or the catalogue states, it was cut while the daemon was
stopped, and a position in it or before it is refused.

The state file keeps the durable record count of each closed segment, so a segment that was cut before
the last start is known from it or from the segment catalogue. One that was removed before the last
start is known from the segment catalogue only, which the daemon reads before it serves requests. A
daemon without a configured `archive` keeps no catalogue, so it does not detect such a removal. A
catalogue that is missing or damaged at the start is written again from the segments that are left.
One that cannot be read is logged and has no entries until a later pass of the archive worker reads it.

The store does not know of these losses:

- a segment without a catalogue entry that was removed before the last start;
- the end of the newest segment when it was cut before the last start and neither the state file nor
  the catalogue has its count;
- a shortened archived copy without a catalogue entry;
- a segment without a catalogue entry that was moved from above the local ones to an archive that
  cannot be read.

A record stored below an archived segment, after the clock was set back, is before every position in
that segment. A follow resumed from such a position does not deliver it.

The subscription fills while the replay runs, within the same bounds. If more is accepted during
the replay than it holds, the follow reports a `gap` after `replayed`. The lost records are still
in the store: a follow resumed after the last record before the gap reads them again. A larger
`capacity` makes room for a longer replay.

A position is refused, and no follow starts, with:

| Code | Cause |
| --- | --- |
| `INVALID_ARGUMENT` | The position is not a segment record identity, such as a `record:` identity. |
| `STORE_MISMATCH` | The store id is not this store's. |
| `NOT_FOUND` | Neither the store nor its archive holds the record. |
| `STORAGE_FAILURE` | The record's segment cannot be read, or a later segment that the store published or its catalogue names is lost or is in an archive that cannot be read. Or the segment that was the newest at the last start is not before the position and then held fewer records than the state file or its catalogue entry states. |
| `UNSUPPORTED` | The instance has no segment store, or the archive holds a segment numbered above every local one and the next record can be stored below it, because a local segment is open or the clock is behind that number. |

A replay that cannot go on ends the follow with `ended`: `STORAGE_FAILURE` when a segment cannot be
read, is lost or holds fewer records than were published, or when an unread archive can hold a
segment after the position; a retryable `RESOURCE_LIMIT` when no reader permit is free; and
`SHUTTING_DOWN` when the daemon stops or the store session reopens. No record from beyond the
failure is delivered. After `replayed`, a live record stored in a segment below the end of the
replay ends the follow with `UNSUPPORTED`, because it cannot be delivered in order.

While a configured archive cannot be read, a follow resumes only from a record of the newest local segment,
even when every later segment is local.

`TailStarted.resumedAfter` (field 2) repeats the position. A daemon that does not know `after`
starts at the live edge and leaves `resumedAfter` absent. A client that sets `after` must require
the same value back and discard the follow otherwise. These fields and `TailDelivery.replayed` are
additions to schema 77, whose number is unchanged. A follow without a position never receives
`replayed`.

`sparrow ENDPOINT tail STORE_ID [--after RECORD_ID]` writes one JSON line for each `record`, `gap`
and `replayed` until the tail ends. `--source`, `--host` (repeatable), `--severity-floor`, `--text`,
`--path`, `--kind`, `--lexical` and `--decoded` set the filter, and `--capacity` the buffer. A record
line has the `record_id` to resume after. The command sends a request every 30 seconds to keep a
quiet connection open. At the 10 minute limit it fails with `LEASE_EXPIRED`; run it again with the
last `record_id`.

The MCP tool `records_tail` takes the same filter, with `hosts` as an array, and returns one window
of at most `limit` records (default 200, at most 1,000) and 2 MiB of rendered rows, or what arrived
in `wait_seconds` (default 5, at most 20). `stop_reason` is `limit`, `bytes`, `wait` or `ended`.
Pass `next_after` as `after` in the next call. It is null when the call had no `after` and no record
arrived; the next window then starts at the live edge again. `replay_complete` is false when the
window ended before the held records were all examined, so an empty window does not show that none
matches. Each entry of `gaps` has the `dropped` count and the record before the loss as `after`. A
record too large for a window has a null `data`; read it with `bytes_read`. Both commands fail with
`UNSUPPORTED` when the daemon does not confirm the position.

### Producer contract `sparrow-producer/1`

`Discovery.producerProfiles` names the ingestion contracts the daemon serves.
The same list appears in `Status.producerProfiles`. Discovery admits at most
128 names, each 1 to 128 UTF-8 bytes. A producer can use any
schema version advertising `sparrow-producer/1`. Its operations are `discover`,
`ingest`, `eventsIngest`, `flush`, and the staged upload methods `importBegin`,
`importAppend`, `importGet`, `importSeal`, `importLayout`, `importPrepare`,
`importPublish` and `importCancel`. The private Unix socket, producer-only
Unix socket and anonymous TCP endpoint admit these operations. Read `status`
over the private socket or an authenticated TCP connection.

Read `maxInlineArtifactBytes`, `maxRecordsPerArtifact`, `maxEventBatchBytes`,
and `maxEventBatchEvents` from discovery. The event
worker uses the smallest of the configured, advertised and native limits.
Discovery requires at least one event per batch and at least 64 KiB of batch
space. The event and its request envelope must both fit the byte ceiling.
Each event becomes one record, so `maxRecordsPerArtifact` also limits the
count. The canonical JSONL must fit `maxInlineArtifactBytes`. The worker
groups events using a conservative byte estimate and checks the actual
encoded length before sending a singleton.

Schema 73 adds `sealedEventsIngest` on each producer endpoint. Its
`storeId` and `deadlineMs` bind first publication to a particular store and
server-clock deadline. Discovery supplies `sealedEventDeadlineMs` for new
batches. Zero means the daemon lacks this operation. A previously accepted
request with a live matching receipt returns the same durable artifact.
Absent that receipt, the daemon permits first publication only before the
deadline, inside half its retry window, and above its persisted receipt-GC
watermark. An expired or ambiguous request returns `UNCERTAIN_DELIVERY`.

Keep the request identity across transport failures, timeouts, overload and
retryable daemon refusals such as `STORAGE_PRESSURE`, `SHUTTING_DOWN` and a
busy `RESOURCE_LIMIT`. Retry an unknown outcome with the same data. If the
new ceiling cannot admit a possibly committed batch, delivery holds it
until a compatible daemon returns. The memory worker quarantines permanent
input refusals. Spooled delivery holds the original batch while the store stays
the same, as described in section 7.

Extend the profile with trailing Cap'n Proto fields or new operations.
Removing a field or operation, or changing its meaning, requires a new
profile name. Advertise every profile still served.

### File-generation checkpoints and active tail watches

The core has `tail_start`, `tail_append`, `tail_generation` and
`tail_discontinue`. An explicit declaration binds a stable start request,
watch/revision, original root/parent directory identities, raw relative Unix
path, source, line format and opened inode (the device number is recorded but never compared).
The observer owns file-descriptor validation; these calls do not probe, rename
or delete producer files. Reusing a declaration preserves its generation and
current checkpoint; changing it conflicts. The stored registry holds at most 64 generations
and 512 KiB of encoded checkpoint metadata; every shipped reader refuses a longer
value, so raising either bound is a stored-format change that rides the next one
, together with the persistence of the counts below.
Active entries consume this quota; terminal summaries expire 30 days after
completion/discontinuity.

A full registry never turns a file away. `tail_start` first drops expired
rows, then retires the one oldest finished row that nothing can still need,
counted, and stores the new row. Only a complete row is retirable, and only when
it finished at least two days ago (the retry window) and no active consumption
journal binds it. Never retired are an active row, a row with a finish that is
not complete, a complete row inside that window or bound by a journal, and a
discontinued row, which is the only durable record of a truncation, identity
change or read gap. A retired complete row answers NOT_FOUND to a file-generation
byte read (its records stay readable). If no row is retirable the
file is tailed under a generation held only in memory: it is read, appended,
finished, discontinued and byte-read like a stored row and its records are stored normally,
but it is never written to the registry and is lost with the process. After a
restart the tailer finds no row for the file and reads it again from offset 0
under a new generation, so the records already stored are stored again. That
duplicate risk is counted, and it is realised only after a restart, when the counts
are gone too. Retiring a complete row carries the same risk if its
file is still present, and is counted too. Status shows both under
`tail_registry_evidence`: the `max_named` (16) files with the most bytes at risk,
by `watch`, `path` (non-UTF-8 bytes shown as U+FFFD), `source`, `generations`,
`records` and `bytes`; the rest in `other_files`, `other_generations`,
`other_records` and `other_bytes` (`other_files_exact` is false when more than
1024 files are tracked); `total_generations`, `total_records` and `total_bytes`
over every file; and `retired_terminal` with the `retired_duplicate_risk` share
that were complete generations. The counts live in memory for the daemon's life.
Live in-memory generations are bounded by the per-watch descriptor quota
(`max_candidates <= 64`, an existing limit this change leaves as it is: a 65th
simultaneous file in one watch waits unconsumed on disk); terminal ones expire after 30 days and are evicted oldest
first above 64, counted in `retired_terminal`. Source listings read the stored
registry and do not list in-memory generations.

Append accepts only the complete prefix found by the existing log/JSONL record
boundary owner. An unfinished suffix remains at the uncommitted source offset;
it is not acknowledged as stored. Explicit completion admits a final line
without LF, including completion at an already committed EOF. Idle time and
writable close do not imply completion. Generation checkpoint, exact records,
native indexes and immutable retry provenance commit in one durable WAL batch.
Conflicting or failed publication advances no checkpoint. Exact retries reuse
the original occurrence IDs even after later records or a declared discontinuity.

Record metadata retains the original declaration and file byte range, so a
pinned record keeps its provenance after parent/terminal metadata expiry.
The batch artifact represents precisely that accepted prefix; it does not claim
to be the entire source file. Native RDF metadata includes the generation IRI
and original file offsets. A discontinuity stops the old generation at its
accepted offset without inventing overwritten bytes; a replacement has a new
opaque identity. Missing/corrupt registries refuse startup. The 25..28 writer
fences preserve the prior consumption/watch/handoff family across upgrade.

The storage core additionally supplies `tail_finish_start` and `tail_finish_get`.
A stable finish request binds the original generation and watch revision to the
producer's final inode, byte length and nanosecond modification/change
clocks. The descriptor coordinator must certify this observation before first
admission; the storage core performs no filesystem probes. Exact request retries
recover the original durable admission before checking current authority.
Changing the request's bound observation conflicts. Admission records no new
occurrence and is distinct from terminal publication.

An admitted finish bounds every subsequent checkpoint by its final length.
Terminal publication requires exactly that length, includes a final unterminated
line, and durably sets the original `finished_at` in the same publication batch.
An empty EOF completion creates no record. Retries preserve earlier occurrence
IDs and acceptance/expiry clocks. A discontinuity retains the admitted intent and
accepted prefix without asserting completion. This core path grants neither
source deletion nor a complete downloadable file. Schema 39 exposes the
explicit retained completion coordinator below.

Storage formats 29..32 fence older writers that cannot enforce the admitted
completion boundary. Stores at 25..28 preserve their entire validated checkpoint
registry while upgrading to the corresponding family. Missing registries and
completion authority found beneath an older fence refuse startup; an upgrade
must never substitute an empty registry for missing checkpoints.

### Schema 39 explicit retained completion

`tailFinish(TailFinishIntent)` admits the original producer assertion through the
one descriptor-owning watch worker. `tailFinishGet` reads current progress for
that exact admitted intent, returning `NOT_FOUND` before first admission.
Both return `TailGeneration` with optional `finish` containing the original
request, first `admittedAt`, and optional original `finishedAt`. A finished
checkpoint is not a whole-file artifact. The SDK certifies the original request,
store, declaration, final size and terminal state before returning a receipt.

First admission requires the original enabled `active_files_retain` watch
revision, root binding and held inode. It checks the final descriptor
size and nanosecond clocks before durably binding authority. Capture holds the
same operation semaphore as ordinary tailing, RPC and syslog. Each bounded
read must still match the admitted final observation before and after reading;
a change stops at a durable `identity_changed` gap without publishing the
captured bytes. A final unterminated line is accepted only at the exact final
boundary. Completion at an already accepted EOF, including an empty file,
creates no extra occurrence. Source paths are never removed by these calls.

Pending admissions recover against surviving original descriptors after
restart. Missing generations receive durable `read_gap`; changed final
observations receive `identity_changed`. A known terminal refusal does not
defer unrelated scan entries. Capacity/coverage deferrals retain their existing
missing-generation safeguards. An unchanged completed file is excluded from
readmission under the same watch revision. A changed declared-terminal inode is
refused until explicit new producer authority is established. Exact completion
retries resolve the stored original before present-day watch/path checks,
including after independent source removal.

The client exports `TailFinishIntent`, `TailFinishReceipt`, `Client::tail_finish`
and `Client::tail_finish_get`. Immutable local retry files share the completed
handoff container's 16 KiB ceiling, traversal/nesting limits and refusal of
trailing bytes/messages. CLI commands are:

```sh
sparrow SOCKET file-finish-prepare REQUEST_ID STORE_ID GENERATION_ID FINAL_FILE INTENT.capnp
sparrow SOCKET file-finish INTENT.capnp
sparrow SOCKET file-finish-status INTENT.capnp
```

Preparation observes a producer-supplied final file, verifies its original
tracked inode/checkpoint and exclusively saves the synchronized intent
outside enabled intake roots. It never replaces an existing retry file.
MCP `file_finish` and `file_finish_get` share the SDK admission/certification
path. Inputs contain `store_id`, `request_id`, `generation_id`, decimal-string
`watch_revision`, and `observed` with decimal-string `device`, `inode` and
`byte_length`, signed integer `modified_seconds`/`changed_seconds`, and integer
`modified_nanos`/`changed_nanos` in 0..999999999. Persist and retry these exact
inputs; do not recapture replacement files. Generation reads also expose the
original completion observation and clocks.

Schema 40 adds retained byte-cover reads as specified below. Schema 41 adds the
explicit [completed-tail claim/deletion handoff](#schema-41-completed-tail-source-retirement).
Completion alone grants no deletion authority
and never reimports retired prefixes to manufacture a complete downloadable file.

Schema 37 exposes `tailGenerationGet` as a finite metadata read guarded by the
current schema and persistent store identity. CLI `file-generation STORE_ID
GENERATION_ID` and MCP `file_generation_get` share this operation and rendering.
The original relative path is `Data` on the wire and native hex in agent output;
no UTF-8 replacement is used. Record metadata and context include optional typed
file positions with the full original declaration and half-open byte range.
`replacement_eligible_at` is a terminal registry replacement deadline, not an
evidence pin or an assertion that all bytes remain retained. Continuity remains
unknown; a checkpoint reports the accepted prefix, not a whole-file receipt.

Schema 38 enables recursive active observation through the existing watch
catalog and bounded inotify discovery. A watch definition uses
`producer_contract = "active_files_retain"`, `format = "log"` or `"jsonl"`, and
`max_candidates <= 64`. Bootstrap uses the existing `[[consume]]` intake table;
CLI `watch put` accepts the same TOML definition. The wire mode is `tail` with
explicit `activeFilesRetain` authority. Source files remain in the producer root;
tail observation does not create the private completed-consumption directory.

Tail publication acquires the same operation budget as RPC and syslog. Busy
work remains descriptor-owned and reports admission waiting; no checkpoint is
advanced while waiting.

Each watch retains bounded opened regular files across rename/replacement and
drains one descriptor per worker pass in round-robin order. One capture reads
at most 1 MiB; a line exceeding that window produces a visible failure and
preserves the source/checkpoint. Complete
prefixes use the one shared durable record pipeline. Idle and close events keep
a final unterminated line pending. Observed truncation preserves the old offset
and starts a new opaque generation, which reads the file from offset 0.

A new modification time at an unchanged length is an edit in place or an append in
progress, because an append shows its new time before its new length. The change
stays pending for one second. Growth within it makes the change an append, and
capture goes on from the checkpoint. Without growth the change is a declared
`read_gap`, and a new generation reads the file from offset 0. A change seen during
a read is pending in the same way, and the bytes of that read are not published. A
completion declares a pending change at the next drain, because a finished file has
no append in progress. A watch that stops, or a daemon that ends, drops a pending
change: the next start resumes from the checkpoint and records no gap for it.

This is an append-only producer contract; these observations do not certify
detection of every rewrite or overwrite followed by growth. A writer that is
stopped for more than one second between the two updates of one append still gets a
`read_gap`, and its lines are stored again.

Restart attaches surviving in-root identities to original checkpoints. A file, a
root and a parent directory are identified by their inode alone. The device number
is stored as written but is never compared with a stored value, because it changes
across a reboot on btrfs subvolumes, network, overlay and re-enumerated mounts; a
descriptor held while the daemon runs already fixes the object. A stored active
generation whose root inode, watch revision, source and format equal the current
ones resumes whatever its stored device numbers say, and the file with the declared
inode is attached to its checkpoint. A pending finished-file claim likewise stays
bound to its stored root and parent inodes. A file smaller than its checkpoint still
takes the `truncated` discontinuity, an mtime change at equal size within a run still
takes `read_gap` once it has been pending for one second, and a changed root inode still refuses the start. The known
weakness is inode reuse after a delete and create: a new file given the old inode
and larger than the old offset is read on from the checkpoint; the device number
never detected that either, and closing it needs a content digest in the stored
checkpoint, which is a stored-format change. After a complete reconciliation,
unavailable active identities receive durable read gaps. A reconciliation ready
to record gaps during a free-space pause stays incomplete and resumes on the
floor's wake event. The gap preserves the last accepted checkpoint. Status
exposes finite `tail_generation_ids`,
`tail_read_bytes`, `tail_descriptors`, `tail_admission_waiting` and
`tail_checkpoint_records`; the latter
counts accepted occurrences across currently known checkpoints rather than live
retention membership. Kernel coverage and producer continuity remain separate.
A watch's status also carries `publish_hold`, `held_claims` and
`oldest_held_first_seen` (additive, ordinals 20 to 22): the hold flag, how many
pending finished-file claims it holds, and the reservation time of the oldest of
them, which is not when the hold was set. See "Publish hold" in the deployment
guide.
Active generations bind their watch revision and refuse definition changes or
removal until resolved. Schema 39 provides explicit retained-generation
completion as above. Schema 41 adds the separately admitted completed-tail
handoff; ordinary consumption admission cannot supply that authority.

### RPC connection admission and leases

`max_rpc_connections` reserves connection slots for the private Unix socket.
The group ingest socket uses `max_ingest_connections`. The daemon acquires
each Unix slot before accepting, so extra peers wait in the listener backlog.
Public TCP is admitted independently of both ceilings, including connections
that authenticate after admission. The listeners share storage operation
admission and process resources, including file descriptors.

A public TCP connection has 10 seconds to send its first bytes. Unix
connections have 60 seconds. Each positive read renews the 60-second idle
lease. Every connection closes by 10 minutes after admission, even while
traffic continues. Only bytes from the peer renew the idle deadline, so an RPC
whose reply takes longer than the deadline reaches it while the reply is
pending. The transport closes the connection, and the operation keeps its
normal durable retry contract.

The daemon states the deadline that closed a connection as the reason of the
RPC abort it sends before closing: `connection lease closed: cause=idle
limit_seconds=N` or `cause=max_age limit_seconds=N`. This is Cap'n Proto's
abort reason; the schema is unchanged. The Rust client reports it as
`Error::lease_close()` (`LeaseClose`), and the CLI reports the failure with
the code `LEASE_EXPIRED` and `retryable` true, instead of the generic
`RPC_FAILURE`. An MCP tool call runs under its own 30-second deadline, shorter
than the idle lease, so a slow call there ends in `RPC_TIMEOUT` first. Retrying sends the request over a new connection with a fresh
lease. An operation whose reply takes longer than the idle deadline closes
again on every attempt, so narrow it: a smaller `--scan-budget` or a narrower
window for `records`. A peer that cannot read the abort, or an older daemon,
sees the generic disconnect. The connection's slot frees within 2 seconds of the close,
which bounds how long the daemon waits for a peer to read the abort.

Discovery and status advertise the deadlines in `connectionLease`.
Status reports the Unix ceiling under `admission.rpcConnections` and active
public TCP connections and their idle and maximum-age closures under
`admission.publicTcpConnections`.

### Public TCP and syslog packet interpretation

`rpc_tcp_address` enables public Cap'n Proto TCP, as requested on 2026-10-08. It
requires `rpc_tcp_secret_file`, and either setting without the other refuses
startup. See [RPC connection admission and leases](#rpc-connection-admission-and-leases).

A TCP connection bootstraps an anonymous `Sparrow` capability with the
[producer operations](#producer-contract-sparrow-producer1) and the CHAP
exchange. Read and administrative operations, including `status`, return a
typed `UNAUTHENTICATED` failure until authentication. An operation added to the
schema without an explicit admission decision returns Cap'n Proto `unimplemented`.
The Unix socket serves the complete capability unchanged.

The ingest socket (`ingest_socket_path` and `ingest_socket_gid`, schema 68)
shares this one producer list: anonymous TCP and the ingest socket forward the
same operations, and an operation added later needs one admission decision.
The ingest socket refuses every other operation with `PERMISSION_DENIED` and
refuses `authChallenge` and `authenticate` with `UNSUPPORTED`; it offers no
CHAP session. On accept the daemon reads the peer's uid, gid and pid; a
connection without them is refused and logged. Every artifact and record
accepted on that connection carries `intake`: endpoint `ingest-socket` and
those three identities, in the typed `Artifact` and `Record`, in the CLI
`context` and MCP `records_context` rendering (`null`, or
`{"endpoint":"ingest-socket","uid":"N","gid":"N","pid":"N"}` with decimal
strings), and in the metadata graphs. An import keeps the intake of the
connection that ran `importBegin`; `importAppend` through `importPublish` from
another uid return `PERMISSION_DENIED`, and an inline retry of a request
committed by another caller returns `CONFLICT`. Its connections have their own
ceiling, `max_ingest_connections` (1..256, default 16), and use the Unix RPC
connection deadlines. The private socket records no caller identity. `status.ingestSocket`
reports the path, group, ceiling, active connections and refused connections,
which now counts only a peer whose credentials the kernel cannot report; a peer
over the ceiling waits (see Admission waits).

The query socket (`query_socket_path` and `query_socket_gid`) serves the reads of
the private socket to the members of one group. It refuses every operation that
a query-only daemon refuses, with `PERMISSION_DENIED`, on a daemon in any mode,
and stores nothing. A new operation is refused there until it is classified as a
read. The socket offers no CHAP session and refuses `authChallenge` and
`authenticate` with `UNSUPPORTED`. A connection whose uid, gid and pid the kernel
cannot report is refused and logged. Its connections have their own ceiling,
`max_query_connections` (1..256, default 16), and use the Unix RPC connection
deadlines. `Status` has no field for this socket, and `Status.queryOnly` states the
daemon's mode, not the socket's.

### Intake transports

Five transports can admit log bytes. Each is off until its configuration key is
set. Two kinds of failure stay apart. Bytes a transport accepts as a payload
but cannot interpret (a log line that is not RFC 5424 or RFC 3164, a line in a
`log` artifact) are admitted as raw bytes and kept exactly as received. A
transport envelope the daemon cannot decode (a Cap'n Proto request, an event
batch, an inline request over its bound) is refused with a typed failure and
stores nothing. The syslog TCP framing sits between the two: a broken frame is
not refused but kept as received and counted as a framing failure.

| | Private Unix socket | Ingest socket | Public TCP | Syslog TCP | Syslog UDP |
| --- | --- | --- | --- | --- | --- |
| Enabled by | `socket_path`, always on | `ingest_socket_path` with `ingest_socket_gid` | `rpc_tcp_address` with `rpc_tcp_secret_file` | `[[syslog]]` with `transport = "tcp"` | `[[syslog]]` with `transport = "udp"` |
| Reachable by | Mode 0660 in the private store directory | Mode 0660 in a setgid 2750 directory, group `ingest_socket_gid` | Any peer that reaches the address | Loopback address only | Loopback address only |
| Authentication | Filesystem permission; the kernel reports uid and pid | Filesystem permission; the kernel reports uid, gid and pid | None for producer operations; CHAP with the shared secret for everything else | None | None |
| Operations | Complete service | Producer operations only | Producer operations anonymous; the complete service after CHAP | Packets of one configured source | Datagrams of one configured source |
| Source binding class | `private-unix` with the uid | `ingest-socket` with the uid | `anonymous-tcp`, or `chap` after CHAP | Not applicable | Not applicable |
| Peer recorded in provenance | No | Yes: endpoint, uid, gid and pid | No | No; the listener and its receiver position | No; the listener and its receiver position |
| Framing | Cap'n Proto RPC | Cap'n Proto RPC | Cap'n Proto RPC | `octet_counting`, `lf` or `cr_lf` | One packet per datagram |
| Connection ceiling | `max_rpc_connections` | `max_ingest_connections` | None | `max_connections`, 1 to 16 per listener | One reader |

**Source binding.** `[[source_bindings]]` rules apply to the Cap'n Proto
producer operations: inline ingest, ordinary and sealed events, and staged
imports. A source that no rule names is admitted for every producer class. A
rule that names it refuses a caller outside its `allow` list with nonretryable
`PERMISSION_DENIED` and stores nothing. The class comes from the transport
the caller used, never from the request, so a producer cannot claim another
class. Syslog listeners take their `source` from the listener
configuration and bypass `source_bindings`. A rule that names a listener's
source constrains RPC producers that send under that label, not the listener.
The syslog sender is identified only by the loopback binding, and the listener
records neither its address nor its port.

**Cap'n Proto transports.** A message is read under a 64 MiB traversal limit
(8 Mi words) and a nesting limit of 64. An inline `ingest` request carries at
most 16 MiB (`INLINE_ARTIFACT_BYTES`); the bound is inclusive and a larger
request returns nonretryable `INVALID_ARGUMENT` with the staged import named as
the alternative. An event batch is bounded at 1 MiB and by its event count; a
batch that fails to decode is refused with `INVALID_ARGUMENT`. A `log` artifact
is stored as received: lines the daemon cannot parse are kept as raw bytes, and
an empty `source` is refused by the client before it is sent.
Connection deadlines and ceilings are in
[RPC connection admission and leases](#rpc-connection-admission-and-leases).
CHAP allows one attempt on a connection: a wrong response returns
`UNAUTHENTICATED`, and the peer reconnects to try again. A configuration that
sets only one of `rpc_tcp_address` and `rpc_tcp_secret_file` is refused when it
is read, as is one that sets only one of `ingest_socket_path` and
`ingest_socket_gid`.

**Syslog TCP.** Framing is fixed by configuration and never guessed.

| Framing | Packet | At the limit |
| --- | --- | --- |
| `octet_counting` | The announced number of bytes after `N `, where `N` is one to five digits and its first digit is not zero | A frame up to 65536 bytes is kept whole, whatever `max_message_bytes` says. Bytes above 65536 are read and dropped in constant memory, and the frame counts in `truncated`. |
| `lf` | The bytes before the first LF, a preceding CR included | The first `max_message_bytes` bytes are kept, the rest of the line is dropped and counted in `truncated`, and the next line is intact. A line of exactly `max_message_bytes` is not cut. |
| `cr_lf` | The bytes before the first CRLF; a bare LF is content | As `lf`. |

`max_message_bytes` is 480 to 65536. A bad octet count (a zero or non-digit
first byte, a count over five digits, a missing space) keeps the line it starts
as one packet, counts a framing failure and resumes at the next line. A frame
cut by the end of the stream or by a read error keeps the bytes read, counts a
framing failure and ends the connection. A frame that stalls for
`read_timeout_ms` keeps the bytes read, counts `timed_out_connections` and
closes the connection. A sender idle at a frame boundary has no deadline. A
frame that fails syslog interpretation is stored as raw bytes and counted in
`interpretation_failures`. The listener refuses nothing at its connection
ceiling: an arrival closes the longest-idle connection at its frame boundary.
Pressure holds and the stop spill are described under
[Public TCP and syslog packet interpretation](#public-tcp-and-syslog-packet-interpretation).

**Syslog UDP.** One datagram is one packet, kept whole. A datagram never
exceeds 65507 payload bytes, so the 65536-byte store ceiling cannot be reached
and nothing is truncated; `max_message_bytes` is validated and otherwise
unused. An unparsed datagram is stored as raw bytes with an interpretation
failure. UDP has no acknowledgement, so a datagram has three fates, each
counted. It is stored (`accepted_messages`). The kernel drops it when the
socket buffer is full (`kernel_drops`; `kernel_drops_unknown` when the counter
cannot be read). The daemon holds it in the queue bounded by `hold_bytes` and
publishes it later. A stop or listener failure that cannot publish the queue
counts the rest in `lost_at_shutdown` and `lost_at_shutdown_bytes`. A crash,
kill or out-of-memory kill loses the queue and the kernel buffer uncounted.

Syslog listeners behave as follows. They take their source from the listener
configuration, not from `source_bindings`. A syslog frame that cannot be
interpreted is kept as raw bytes and counted as a framing failure, and the
connection continues at the next line. A syslog sender is identified only by
the loopback address the listener binds, and only the ingest socket records
the peer's uid, gid and pid. A UDP datagram is at most 65507 bytes, so no
datagram reaches the 65536-byte syslog ceiling.

**Not defined in the code.** These limits are absent and are not implied by the
contract:

- No per-sender limit exists on any transport: not per peer address, per uid,
  per source or per connection. The ceilings above count connections per
  listener or per socket.
- No rate limit exists on any transport. Pressure acts through holds, queue
  bounds and kernel buffers.
- No byte limit exists for the lines of a `log` artifact; the whole inline
  input is bounded by the inline bound.
- Public TCP has no connection ceiling. It is not enabled in production and
  is not to be enabled until it has one.

Evidence not yet collected: an end-to-end run through a running unit, and a
check of the production admitted-batch path that hands accepted batches to the
durable writer, both of which wait on that writer. Fixture-level tests cover
the rest of this section.

### Admission waits

Three limits that used to refuse at once now wait, and every wait is counted.

- Operation permits. `max_concurrent_requests` is the whole budget. A writer (the
  intake path: ingest, events, imports, flush, pins and handoffs, and the
  daemon's own consume and syslog workers) that finds none free waits in arrival
  order, as Tokio's fair semaphore queue serves, for 3 seconds, which is inside the
  client's default `rpc_timeout` of 5 seconds, then receives the same retryable
  `RESOURCE_LIMIT`. A reader (queries and gets) takes a permit only if one is
  free and is first limited to the budget minus the writer reserve, a quarter of it
  rounded up and never so much that no reader can run, so a query storm cannot take
  the last permits. A reader never waits, because it would queue ahead of a later
  writer; beyond its share it is refused at once and counted. `status` is the exception
  to the permit rule: it takes no operation permit (as many status reads run at once
  as readers may, one more is refused and counted), so a budget saturated by writers
  still answers the counters that explain it. `discover` takes no operation permit
  either, so a new client gets its first answer from a saturated daemon. It has as many
  places as status has. Many producers connect at once after a restart, so one more waits
  its turn, for at most the same 3 seconds, and then receives `RESOURCE_LIMIT`. Teardown
  drains both budgets as well because their tasks can revalidate and synchronize a
  poisoned writer. The UDP syslog
  listener keeps its instant try, which it counts as a refusal, because it must keep
  reading its socket: a wait there lets the kernel drop datagrams uncounted. The
  MCP four-call limit is a per-session cap of that adapter, not this budget, and is
  unchanged. A waiting writer ends its wait on a permit released by finished storage
  work, on shutdown beginning, or on the budget closing (`SHUTTING_DOWN`, retryable);
  the only timer is the 3-second bound, which exists because the client stops
  reading after its own deadline.
- Import journal slots. `max_import_journals` defaults to 16 and accepts 20 for
  expanded admission. Anonymous TCP may create a journal while total occupancy
  is below 16. Private Unix, group ingest, CHAP and consume can use the configured
  total. Replays of a receipt and continuation of an existing journal work at
  capacity. A begin-import that reaches its admission limit waits for a slot to
  free, under one bound of 3 seconds that covers the whole call, including any wait for
  an operation permit (which is capped at the time left); no attempt starts once the
  bound has passed. A slot frees when a reclamation commit deletes a journal (a
  published, cancelled or expired import). An explicit cancel, a publication and the
  retirement of a consumption claim whose import had begun each wake the maintenance
  reclamation duty at once, which performs the deletion. A pass bounds its work (128 chunks, or one
  private prepared record or raw step of an unpublished import), so a pass that freed
  something and rewrote a journal it did not finish wakes the duty again for the next, and
  such an import frees over a run of passes with no interval between them. The free-space floor's resume
  edge wakes a pass the pause skipped. A lease that merely expires has no
  event, so the duty's existing one-second interval is the named observer of lease expiry
  and nothing else. Each wake also gives held syslog frames one extra evaluation, which is
  harmless. The deletion commit signals the waiters; a pass
  that deletes nothing signals nobody, and nothing retries on a clock. The wait also
  ends at shutdown, or at the bound, and then answers the same `RESOURCE_LIMIT`. It
  holds no permit while it waits. `Discovery.importJournalLimits` advertises
  total capacity and the anonymous threshold. `status.importJournals` reports
  the same limits plus active rows, including cancelled and published journals
  that still occupy a slot before reclamation.
- Connection ceilings. The private, ingest and query sockets each acquire a
  slot before accepting. A peer over its ceiling waits in the kernel listen
  backlog until a connection ends and releases a slot. Public RPC TCP accepts
  independently. [RPC connection admission and leases](#rpc-connection-admission-and-leases)
  defines the transport deadlines. Shutdown stops accepting. A syslog TCP
  listener holds a waiting arrival and reclaims the longest-idle connection.
  A ceiling wait counts how often the accept loop waits for a slot. The kernel
  backlog has no per-peer count in status.

`status.admission` reports
`writerReserve`, `readerSlots`, `writerWaitLimitMs`, `writerPermitWait`, `discoveryWait`,
`readerRefusals`, `importSlotWait`, `importSlotWaitLimitMs` and `rpcConnections`
(the private Unix `maxConnections`, `activeConnections`, `ceilingWait` and
`leaseExpiries`). It also reports `publicTcpConnections`.
`holders` lists each admission permit in use: `class` (`reader`, `writer`, `status` or `discovery`),
`site` (the source location of the RPC call that took the permit, as `file:line:column`)
and `ageMs`. An entry is removed when its permit is released. The status reply carries
it as ordinal 9 of `AdmissionStatus`; a server that predates it sends no list.
Each wait has `waits` (acquisitions that had to wait), `waiting`
(now), `longestWaitMs` (finished or running) and `timeouts`. `status.ingestSocket`
reports `ceilingWait` and `leaseExpiries`. The CLI and MCP status show them as
`admission` and `ingest_socket`. The daemon journals a line when a wait episode
begins, at most one a minute per kind, and a line when an announced episode (or any
episode of a minute or more) ends, with the waits, timeouts and longest wait.
`status.admission` counters cover the current serving session and reset on a
restart or in-process store reopen.

Shared-secret CHAP upgrades a connection. `authChallenge` returns a fresh 32-byte
nonce. `authenticate(response)` consumes it and checks the BLAKE3 keyed hash of
`nonce || storeId`, keyed by a key derived from the exact secret-file bytes. A
correct response returns `TcpSession.session`, the complete typed service for
that connection's lifetime. Each connection gets one attempt: a wrong response,
a response without a challenge or any later attempt returns `UNAUTHENTICATED`,
and the client must reconnect. Unix connections and sessions refuse both
methods with `UNSUPPORTED`. The secret file must be a regular file with no group
or world permissions, holding 32..4096 bytes. Rust clients use
`Endpoint::AuthenticatedTcp(address, TcpSecret::read(path)?)`. The CLI, the stdio
MCP adapter and the `bytes`, `handoff` and `load` examples accept a leading
`--secret-file PATH`; `load` requires it. MCP
reconnects for each tool call and authenticates each connection.

Calls queued on the promised session can reach the service after authentication
succeeds. A refused exchange fails those queued calls before they return status
or records. The RPC test `pipelined_calls_on_a_refused_session_reach_no_service`
exercises both outcomes. If the operating system random source fails, the
challenge publishes no nonce and returns `RANDOMNESS_UNAVAILABLE` with
`retryable = false`.

CHAP authenticates only the start of a session. Traffic is not encrypted, the
client does not authenticate the server, and an on-path attacker can observe or
take over an authenticated connection. An observer of one exchange can test
secret guesses offline, so the secret must be random rather than a passphrase.
Anonymous imports share the import journal pool and request-ID space with
authenticated clients, and anonymous ingestion consumes the disk budget. Both
risks were accepted on 2026-10-27.

Explicit `[[syslog]]` entries select TCP or UDP, source, loopback address,
maximum message bytes (480..65536), maximum connections (TCP 1..16; UDP 1),
and complete-frame timeout (1..60000 ms). A UDP entry may also set `hold_bytes`,
the bound of its queue (1048576..536870912, default 67108864); it is refused on a
TCP entry. The `hold_bytes` of all UDP entries together may not exceed 536870912, which is
also the most one entry can have.
TCP additionally requires a framing
law: `octet_counting`, `lf`, or `cr_lf`. The framing trailer is excluded from
the original packet; LF framing preserves a preceding CR. No framing guesses
are made. At most four listeners exist.

A listener keeps every byte it can and counts every byte it cannot, using the
existing discard reasons. No oversize, bad-start or idle case closes a TCP
stream or discards a frame:

- UDP reads a buffer of the store's 65536-byte syslog ceiling, so each datagram
  is kept whole. `max_message_bytes` frames TCP lines only.
- Octet counting reads exactly the announced length (at most five digits). A
  frame above `max_message_bytes` is kept whole up to 65536 bytes. Above that,
  the first 65536 bytes are kept, the rest is dropped as it arrives and one
  `truncated` is counted. The stream stays open.
- An LF or CRLF line above `max_message_bytes` keeps its first
  `max_message_bytes` bytes, drops the rest up to the newline without holding
  it, and counts one `truncated`. The stream stays open.
- A broken frame is published capped at the store's 65536-byte ceiling, header
  included, with the cut counted `truncated`.
- A bad octet-count start publishes the bytes read, with the rest of that line,
  as a malformed packet, counts one `framing_failure`, and resumes after the
  newline. A frame cut by end of stream publishes the bytes read as a malformed
  packet and counts `framing_failure`. A frame that stalls past the timeout
  publishes the bytes read, counts `timed_out`, and closes the stream. The
  timeout runs from a frame's first byte, so a sender idle between frames is
  not a fault. Bytes dropped from such a frame also count `truncated`.
- When a new connection arrives at the connection ceiling, the connection idle
  longest at a frame boundary is closed for it, and nothing the daemon has read
  is lost. The arrival waits for that slot and is not refused, so
  `rejected_connections` stays zero. A sender that has not yet noticed the close
  and writes again has that write reset by the daemon, and no counter sees it.
  On daemon shutdown a frame in flight is published as a malformed packet and
  counted `framing_failure`; bytes still unread in the socket cannot be counted.
- When the store answers a TCP frame with `STORAGE_PRESSURE`, the frame is held,
  not discarded, and the connection stays open. The listener offers the
  same bytes again and reads no further frame, so the sender's TCP window closes and
  the sender holds the rest. Pressure can last as long as reclamation takes. A held
  frame blocks on a wake, the stop and nothing else: it owns no timer and
  never retries on a clock. A frame waiting for an operation permit blocks on the
  permit and on the observer tick below, which only lets the journal announce a wait that
  outlasts its report interval; the wait keeps its place in the queue. Every ending the
  daemon can see sends the wake, and one observer covers the two it cannot:

  | Ending | Signal | Observer |
  | --- | --- | --- |
  | A pressure pass ends, or fails | wake from the maintenance worker | event |
  | A pin release or commit, an archive commit, a forced compaction ending | wake from the store's retention callback | event |
  | The free-space floor resumes | wake sent by the floor itself in the observation that sees the edge, whichever loop that is | event |
  | A refused write requests a pressure pass | wakes the pass at once; the pass's end wakes the frame | event |
  | Free space returns because another process freed it | none exists | the maintenance worker's one-second floor observation wakes every held frame while any is held |
  | Native flush or compaction work completes | none exists; the store has no listener | the same one-second observation |
  | Stop | the stop channel | event |
  | An operation permit frees | the semaphore | event |
  | An explicit import cancel, a publication, or the retirement of a claim with a begun import, makes a journal reclaimable | wake from the store to the reclamation duty, which deletes the journal and signals the import slot | event |
  | A reclamation pass freed something but left a journal unfinished | the store wakes the duty again for the rest | event |
  | The floor resumes after a reclaim pass was skipped below it | the resume edge wakes the reclamation duty | event |
  | An import lease expires | none exists (time passing is the event) | the reclamation duty's one-second interval, for lease expiry only |
  | A hold's report interval passes (announcing a long hold) | none exists | the same one-second observation, for a permit wait; a pressure hold announces on each wake |

  The one-second observation is the cadence at which the daemon measures the floor; it
  is one tick for every held frame, never a timer per frame. The same table governs the
  other waits: online migration skipped below the floor wakes on its resume, and expiry
  refused under the maintenance reserve wakes on the floor's resume or when
  the pressure pass sees free space reach the reserve during a floor episode.
  The pressure pass's one-to-30-second delay observes native state.

  A held connection is not idle. The read timeout does not run while it holds,
  and an arrival at the connection ceiling cannot reclaim it; it is reclaimed
  only after its frame is stored and it waits at a frame boundary. A frame
  waiting for an operation permit is held the same way. The daemon holds one
  frame per connection: at most 65536 bytes plus its 4096-byte read buffer, so
  at most 16 connections times that per listener. Arrivals the listener does not
  accept wait in the kernel backlog only at the connection ceiling; the free-space
  floor no longer stops the listener accepting, and a held frame does not
  depend on accepting. On shutdown a hold ends: the frame gets one last
  attempt and, if the store still refuses it for pressure, is spilled to
  `syslog-spill/` beside `data_dir`, one file per TCP listener, and is
  not counted. The next start publishes the spilled frames, in order, before the
  listener accepts a connection; the file is removed once the store has taken
  every frame, so delivery after a crash during that publication is at least
  once. A frame the store refuses for pressure during that publication waits as
  a held frame does, so the listener accepts no connection behind it. A refusal
  other than pressure fails the listener and keeps the file. A spill that cannot
  be written fails the stop with the error naming the file. Startup checks the
  spill directory even when the configuration has no syslog listeners. A spill
  file without a matching TCP listener cannot replay, so the daemon refuses to
  start and names the file. Restore the matching TCP listener to replay the
  file, or move the file out of the spill directory by hand. A configured TCP
  listener also requires a writable spill directory. A spill cut off at its end
  by a crash drops that record, counted in the journal line in bytes.
  A wait for an operation permit is not cut short by a stop: the frame must
  still be published, which takes a permit from the budget shutdown waits on
  anyway. Each new offer is a refused write attempt, so the store-wide refusal
  counters (the free-space floor's `refused_writes` and the pressure status's
  `refused_writes`) count attempts and rise by one per offer; the listener's
  held counters count frames.
  Refusals that no retry can change (`RESOURCE_LIMIT`) are not held; they keep
  their counted discard.

UDP has no sender to hold, so a UDP listener holds differently. It runs a
reader and a publisher joined by a first-in first-out queue bounded in bytes:

- The reader takes datagrams off the socket as they arrive. It never calls the store
  and never waits for an operation permit. It stamps each datagram with the instant it
  was read, which becomes the record's `received_at`; within a listener the stamp never
  goes backwards, so a clock stepping back stalls the stamp instead of reversing it.
- Each queue entry holds the datagram's bytes and its read instant, and costs its
  length plus 128 bytes against `hold_bytes`, so a flood of tiny datagrams is bounded in
  count as well as in bytes. The memory a listener can use is `hold_bytes` plus the
  one datagram, at most 65536 bytes, that the reader holds while it waits for room.
- The publisher takes a drain from the head of the queue: the datagrams already queued, at
  most 256 datagrams, 1 MiB of datagram bytes and a 1000 ms spread of read instants (the
  first datagram is always taken). It offers the drain to the store as one batch through the
  same hold as a TCP frame: a fair wait for an operation permit, and on `STORAGE_PRESSURE`
  a wait for the wake and the stop and nothing else, governed by the table above. A drain is
  one artifact and one synchronized commit with one record per datagram, in arrival order;
  the datagrams of a drain share the earliest read instant among them as `received_at`, so no
  datagram is stamped more than the spread before it was read. The head drain stays the head
  until it is stored, so the order of the store is the order of arrival.
  For a UDP listener `held_frames`, `holds_storage_pressure`, `holds_no_permit` and
  `longest_hold_ms` describe the head drain. A queue behind a healthy store is
  burst absorption and is not a hold. A TCP frame is a drain of one.
- When the queue is full the reader stops reading, and the kernel socket buffer takes
  the arrivals. Nothing is dropped in the daemon. When the kernel buffer fills too, the
  kernel drops the newest datagrams and counts them in `kernel_drops`, so what is
  stored is an ordered prefix and the loss is counted. The reader's wait ends when the
  publisher frees room. A stop does not end it: the datagram in hand is published if the
  store takes it, and counted lost with the rest of the queue if the store is still under
  pressure at the stop (see the stop below). The wait owns no timer.
- A datagram waits for the store with its read instant. A client that pages by moving
  `received_from` past the last record it saw will not see a datagram stored behind that
  position; a read run again over the range does, and a pin's membership does not change.
  If the store refuses the read instant as at or behind the archive watermark
  (`ARCHIVE_WATERMARK`), the publisher offers the datagram once more with the commit
  instant and counts it `restamped`. If the commit instant is also at or behind the
  watermark (the clock stepped back), the datagram is still not refused: it is stored with
  the instant just past the watermark (the fence plus one millisecond), counted
  `restamped_past_watermark`, and journaled, at most one line a minute. Its `received_at` is
  then that fence-adjusted time and not the clock; the read instant and the clock appear in
  the journal line. A log is never refused for its stamp.
- A `STORAGE_FAILURE`, a `SHUTTING_DOWN` or, for a TCP frame, an `ARCHIVE_WATERMARK`
  answer names a state of the whole store, not of the packet. The packet is held as for pressure,
  counted once in `holds_store_failure`, shown in the listener's `failure` and journaled once per
  change of its text, and offered again every 5 seconds and at each pressure wake until the store
  takes it. A stop ends the hold as it ends a pressure hold.
- Any other store error returns from the listener. The reader stops with it, the datagrams
  still queued are counted in `lost_at_shutdown` (the datagram the reader holds while it waits
  for room is counted with them, and its wait ends, so `reader_full_longest_ms` stops growing)
  and named in the error, and the listener is bound again (next item). Datagrams still in the
  kernel buffer at this exit are lost and not counted.
- A listener's error never ends the daemon or a sibling listener. A failed bind, receive,
  setup or connection, or an unexpected store error, is counted in `listener_errors`, journaled,
  shown in the listener's `failure`, and the socket is bound again after a backoff that doubles
  from 10 ms to 1 second and starts over after the listener has run 60 seconds. A failed accept
  or a failed connection is counted and the listener keeps its socket, backing off the same
  way. The listener stops only on the daemon's stop.
- A socket or stamping error in the reader closes the queue: the publisher stores what is
  queued, and then the listener returns the reader's error. A datagram the reader had taken
  off the socket and not queued when it failed (including one it was holding in a full-queue
  wait, which ends) is counted in `lost_at_shutdown` and named in the error.
- On a stop the reader drains the socket, reading up to the queue bound, and the
  publisher publishes the queue while the store accepts it. A stop that finds the store
  under pressure gives the head one last attempt. If that is refused, the head and the
  rest of the queue are counted once, as `lost_at_shutdown` datagrams and
  `lost_at_shutdown_bytes`, with one journal line and no discard row per datagram.

There is no spool. The loss window is the queue and the kernel buffer on any exit the
daemon does not get to count: a crash, a kill, an out-of-memory kill and the exit on a
full disk lose up to `hold_bytes` of queue and the kernel buffer for each UDP listener,
uncounted, because the process that would count them is gone. A publisher error counts the
queue and the datagram in the reader's hand, but the kernel buffer at that exit is lost
uncounted too. A stop inside the unit's
`TimeoutStopSec` counts the queue's remainder as above; datagrams left in the kernel
beyond the drain bound are lost uncounted.

The waits a UDP listener adds, with what ends each:

| Wait | Ending | Signal or observer |
| --- | --- | --- |
| The publisher holds the head for pressure or a permit | as the table above | as the table above |
| The reader waits for room in a full queue | the publisher stores or counts a datagram and frees its budget | event (the budget semaphore) |
| A full-queue episode's report interval passes | none exists | the same one-second observation, since the reader counts as held while it waits |
| The kernel drop count changes | none exists | read when a status is requested, when the reader leaves a wait and when the queue drains to empty after an episode; no timer |

Each accepted packet is one exact-byte `syslog` record, including embedded
newlines. Its immutable profile records parsed RFC 5424 or RFC 3164 headers,
PRI, ordered structured-data elements (maximum 32) and parameter occurrences
(maximum 128). Parameter values expose original encoded byte spans inside
quotes, preserving repeated names and escapes. Header host/app or legacy TAG
populate diagnostic host/service. Diagnostic severity is decimal PRI modulo 8
with the original PRI digit span; it is a protocol derivation. Millisecond-exact
modern timestamps populate event time through the native RFC3339 parser.
NIL timestamps, finer precision and year/zone-free legacy timestamps remain
explicitly unknown. Failed interpretation preserves raw acceptance and one
diagnostic without claiming successfully parsed header or parameter evidence.

Status exposes configured and actual listener bindings, bounds, active TCP
connections and observed successful publications, interpretation failures,
refusals, cut packets (`truncated`), framing failures and timeouts. Connection
refusals stay zero because an arrival at the ceiling is served. Held frames add
`held_frames` (frames held now), `holds_storage_pressure`, `holds_no_permit` and
`holds_store_failure` (frames held at least once for that reason, each counted once however often it
is retried) and `longest_hold_ms` (the longest hold, finished or running). They
were added without a schema bump, as were the UDP kernel fields described below.
The daemon journals a line when a hold episode begins and, for every episode it
announced, a line when it ends, with the frames held and the longest wait. Beginning
lines are limited to one a minute per listener. An episode that starts inside that
interval is announced once the interval has passed, and the trigger depends on the
reason: a pressure hold is announced by its next offer to the store (every wake, so at
the latest at the next one-second observation), and a permit wait by that same
observation, since the wait itself has no retry. An episode that starts inside the
interval and ends before it has passed prints no line at all, neither beginning nor end:
a short suppressed episode leaves counters only.

A UDP listener adds kernel evidence, appended to the listener status without a schema
bump: `rcvbuf_requested_bytes` (always 8 MiB, 8388608), `rcvbuf_granted_bytes`,
`kernel_drops`, `kernel_counter_state` and `kernel_counter_reason`. A TCP listener
reports state `not_applicable` and zeros. The daemon asks for the 8 MiB receive buffer
with SO_RCVBUF when it binds and reads the size back with getsockopt. Linux stores
twice the clamped request, so the granted size is that stored size; it can be lower
than twice the request when `net.core.rmem_max` is lower than 8 MiB, which is reported
and is not an error. The daemon journals the request, the grant and `rmem_max` once per
listener at start; `rmem_max` reads as unreadable where `/proc/sys` is hidden. A failed
getsockopt read-back, or the socket's own `fstat`, fails startup with a message
naming the listener. A refused SO_RCVBUF request does not stop the daemon taking
syslog: the socket keeps the default buffer, `rcvbuf_granted_bytes` shows that size,
`rcvbuf_enlarge_error` carries the error text, `rcvbuf_enlarge_failures` is 1 (it is 0 or 1 for a listener, since the request is made once), and the
start-up journal line says the enlarge failed.
`kernel_drops` is the `drops` column of the socket's row in `/proc/self/net/udp`
(`udp6` for an IPv6 address), matched by the socket inode. It counts every datagram
the kernel dropped for that socket, for any cause, since the socket was bound. It is
read when a status is requested, when the reader leaves a wait and when the listener
stops; no timer reads it. When the listener stops, whether cleanly or on an error, its last count is taken, journaled
and frozen: `kernel_counter_final` is then true and later status requests keep that
count, although the closed socket's row has left the kernel table. `kernel_counter_state` is `available` when the count was
read. It is `unavailable` when the file cannot be read or has no row for the socket;
then `kernel_drops` is 0, `kernel_drops_unknown` is true and `kernel_counter_reason`
says why. A zero count is never reported unless the kernel reported it.

UDP syslog is lossy by its nature; loss is counted where it can be (the kernel's
drops, a clean shutdown) and stated plainly where it cannot (a crash, an exit on a
full disk). The shutdown count is the final kernel drop count and `lost_at_shutdown`.
Under storage pressure a UDP listener queues datagrams up to `hold_bytes` and the kernel
buffer takes the rest, so a datagram that arrives while both are full is lost, and its
sender keeps no copy. Four counters show it: `kernel_drops` for the datagrams the kernel
dropped, `reader_full_waits` for the times the queue was full, and `lost_at_shutdown` with
`lost_at_shutdown_bytes` for the datagrams a stop or a listener failure could not publish. A sender that cannot
lose a record does not use UDP syslog: it sends over syslog TCP, which holds the sender
instead of dropping, or through the ingest socket. No configured sender uses a UDP
listener, so no sender moves.

The UDP queue adds these fields to the listener status, also without a schema bump and
zero for TCP: `queued_datagrams` and `queued_bytes` (the datagrams in the queue, the head
included until it is stored, and the budget they use, length plus 128 each), `hold_bytes`
(the bound), `reader_full_waits` (times the reader stopped on a full queue),
`reader_full_longest_ms` (the longest such wait, finished or running), `restamped`
(datagrams published with the commit instant after the archive watermark refused the
read instant), `restamped_past_watermark` (datagrams that the watermark refused at the commit
instant too, stored just past it), and `lost_at_shutdown` with `lost_at_shutdown_bytes`. The daemon journals
an episode of full-queue waits as it does a hold: the entering line gives the queued
datagrams and bytes against the bound and the kernel drops so far, with at most one a
minute per listener. An episode the limit suppressed is announced by the next wait or
observer tick once the minute has passed. The leaving line, printed when the queue next
drains for an episode that was announced, gives the waits, the longest wait and the
kernel drops during the episode. A head hold of a UDP listener prints the same hold lines
as TCP, naming datagrams.

Counters are process-lifetime evidence and reset on restart. Successful counts
follow durable store publication, but syslog provides no typed sender receipt.
TCP sends therefore do not prove publication; UDP network loss remains
unknown beyond the kernel drops above. Identical newly received packets are independent occurrences sharing
payload storage. Sources include configured listeners before their first packet.

Listener and TCP connection task failures stop admission for the entire syslog
group. Both levels join every admitted child, including blocking publications,
before reporting termination to the daemon's final store flush. Returned task
errors and task panics remain visible together; one failure cannot abort sibling
publications or replace another error. Receivers also observe an already-published
stop state before admitting more work.

The daemon contract is `crates/sparrow-client/schema/sparrow.capnp`. Generated
client/server types carry requests, binary payloads, instants, counts,
result/error unions and store-scoped references. Mutation requests carry stable
`requestId` values. Uploads, batches, RPC traversal, operation work and concurrency
are bounded. Domain errors remain distinct from a broken RPC connection.

| Typed operation | Contract |
| --- | --- |
| `ingest`, `importBegin`/`importAppend`/`importGet`, `importSeal`/`importLayout`/`importPrepare`/`importPublish`/`importCancel` | Original bytes, occurrence identity and explicit durability. A partial stream cannot publish a complete artifact. |
| `eventsIngest` | Bounded typed fields, independent event occurrences, producer instance/sequence identities, and stable batch retries. |
| `flush` | Synchronization through a specified store/session/sequence watermark; typed stale-session and future-sequence refusal. |
| `discover`, `status` | Bounded compatibility/admission metadata, and separately measured operational status. |
| `artifactGet`, `recordGet`, `bytesRead` | Store-scoped metadata and exact bounded ranges. |
| `pin`, `pinRenew`, `pinRelease` | Durable all-or-nothing protection with stable retry identities; renewal optionally checks the current collection revision. |
| `pinRead` | Typed active-list/name/ID selector, finite catalog capture and store-scoped continuation pages. |
| `keysList`, `valuesSearch`, `recordsSearch`, `recordsContext`, `sparqlQuery` | Shared native semantics, typed results, scope and query coverage; stored-text SPARQL relations remain required. |
| `watchList`, `watchPut`, `watchRemove` | Durable revision-checked recursive consume/tail administration; removal preserves existing claims and active tail generations guard definition changes/removal. |
| `watchClaimRetire` | Administration (schema 70): retire one claim that can never complete, recording the authenticated caller, time and reason; see "Retiring an unrecoverable claim". |
| `backup` | Removed. The method keeps its ordinal (@53) and answers `UNSUPPORTED`; see "Removed online backup". |
| `watchClaims` | Read-only (schema 71): every pending claim and every completed or abandoned claim whose pending span overlaps a time window, with its history; see "Per-claim state listing". |
| `ingestPartReceipt` | Read-only (schema 71, additive): one set part's receipt state by request id (absent, stored, evicted or evicting) with its artifact id, byte length and format, and no record scan while the artifact is stored (once it is evicted or absent, the records it names are read until one is still stored); used by the part walk of a pending claim. |
| `payloadLookup` | Read-only (schema 71, additive, ordinal 56): the artifacts that hold one payload id (`blake3:` and 64 lower-case hex digits), one page by artifact id, bounded by `pageSize` (1 to 1000, default 200), with `complete` false while the `payload-index` migration runs; see "Payload id index". |
| `watchHandoff`, `watchHandoffGet` | Immutable store/request/watch/revision/raw-path/file-generation handoff; durable admission and explicit reserved/claimed/published/removed progress. Stable retries recover the original binding before inspecting the current source path. |

Schema 23 adds `discover`: store identity, schema version, native text/RDF profile
identities, upload/event ceilings and bounded durability state. SDK connection,
producer admission and CLI/MCP query admission use this typed operation rather
than `status`. Its work is independent of the retained evidence catalog size;
store-lock contention can still delay it. The pending durability ledger is
bounded by the configured admission ceilings. Older daemons without this method
are refused with `UNSUPPORTED`; there is no fallback to a catalog scan.

Discovery establishes compatibility and admission limits, not store health.
Explicit `status` still reads catalog counts and physical usage, and queries
still validate the evidence they read. Corrupt evidence must produce an
actionable failure on those paths even when discovery succeeds. Status metadata
must agree with discovery. This wire revision does not change storage formats.

Schema 27 uses the common typed `Scope` in `ArtifactListQuery.scope`, including
live/evidence/pin membership and source/diagnostic filter arrays. Membership was
introduced in schema 26.
CLI artifact reads accept the existing bounded native JSON control file through
`--scope-file FILE`; MCP `artifacts_list` accepts the same membership object as
`scope`. The default is live. Explicit selections admit 1..1000 store-scoped
artifact/record references, including overlaps and duplicate references. Pin
selection uses its stable ID and optional positive decimal revision. The shared
membership owner validates every reference before source or original receipt
filtering. Foreign stores, missing/reclaimed references, expired complete
artifacts, expired pins and stale revisions retain their existing typed failures.

Whole-artifact membership includes recordless inputs; record membership exposes
its parent provenance and counts only selected retained record occurrences.
Thus `retained_records` is exact within the captured membership, while
`origin.original_records` describes the original complete artifact. An available
complete parent's byte availability is independent of selecting only one record.
An expired complete artifact cannot be substituted by its pinned record fragments.
Selecting a surviving record can report its unavailable or reclaimed parent.
Overlapping references never duplicate parent rows or record counts.

Selected captures seek only resolved records and parent/whole-artifact metadata;
they do not scan unrelated artifact/record catalog entries. Reference expansion
and metadata folding share one aggregate entry/byte/scan/time admission. The
existing live scan and selected seeks use one collector. `scope.filter.source_ids`
uses OR alternatives intersected with the outer exact source. Diagnostic arrays
use the shared record matcher: AND across dimensions, OR within arrays, and exact
captured decoded values. Source and original parent receipt filters run before
diagnostic evaluation. The outer receipt interval never becomes a record
acceptance-time interval. The typed scope's source/time/limits must retain their
canonical defaults; callers use outer artifact query fields for those values.

With diagnostic filters, rows require at least one proven matching retained
record. Recordless artifacts have no diagnostic matches. Unknown-only parents
contribute coverage without being presented as proven results. Each row retains
its exact `retained_records` within membership and carries shared typed coverage:
`eligible_records` is the matching-record count or unknown, accompanied by a
`known_eligible_records` lower bound and matched/excluded/unknown evidence.
Page coverage includes every source/receipt-eligible record, including parents
without proven matches. For a selection it remains identical across
continuation; a live page covers its own rows (schema 66).

`total_items` and `known_matching_artifacts` count captured proven rows, or on
a continuing live page the rows delivered so far, with `matching_artifacts` null
(schema 66);
`matching_artifacts` is null and `answer_certainty` is incomplete when diagnostic
membership is unknown. CLI `--require-complete-index` and MCP
`require_complete_index=true` refuse with `EVIDENCE_INCOMPLETE` on applicable unknown
mappings. No prefix or handle is published on refusal. CLI and MCP share scope
decoding, typed coverage encoding and rendering.

Cursors bind the original membership, selector and limits. For a selection,
continuation serves the immutable capture after pin release, collection changes
or evidence retirement, while a live listing reads its next page (schema 66);
fresh reads revalidate current evidence. No read renews protection. Current
discovery schema 34 is required; old clients/daemons are explicitly refused.
Storage formats and retained evidence encodings are unchanged.

Schema 25 adds typed `sourcesList`, CLI `sparrow SOCKET sources STORE_ID`
and MCP `sources_list`. Its optional exact `source` intake key, `cursor`,
`page_size` and `scan_budget` bind one immutable source capture. CLI uses
`--source`, `--cursor`, `--page-size` and `--scan-budget`. Store and current
schema are required on the wire; watch declarations come from the daemon's
watch owner, never from RPC callers. Older schemas refuse with `UNSUPPORTED`.

On a store that keeps its records in segment files, `retained_records` and
`retained_payload_bytes` include the segment records of the source. No per-source count is
stored for them. A listing reads and decodes a closed segment once, for all its sources, and the
daemon keeps the counts in memory until it stops or the segment leaves the store. The first
listing after a start therefore costs a read of the whole store, and a later one reads the open
segment and the segments that closed since. The counts of each segment are kept as soon as it is
read, so a listing whose build was released or expired leaves its work to the next one. A segment
that is damaged on its first read is not kept, and every listing names it; damage that comes
after that read is named by the searches and the archive pass, and not here. The read is outside
the scan and byte budgets; each source listed still costs its entries. It runs as a listing build
(see "Listing builds", which says how a caller completes a listing): a call
that finds it unfinished after 5 seconds returns no rows and a cursor to follow, and `build`
counts catalog entries, not segments, so `read` can stay 0 while segments are read. A later page of the same listing reads no segment. The scan counts the complete pages the segments hold when it runs,
so a batch accepted during the listing may be absent. A segment record counts until
retention deletes its segment. It is not an artifact, so `complete_artifacts` and
`fragment_parents` do not include it.

On such a store a listing can be bounded by receipt time: `received` on the wire, `--received-from` and
`--received-before` on the CLI, `received_from` and `received_before` in MCP, given together. It lists only
the sources with segment records received in that half-open interval, in local segments and in
the archive:

- `retained_records` counts those records, and `received` on the row runs from the receipt time of the first
  to just after the last. The artifact counts are zero, and `retained_payload_bytes` is null.
- Each segment is counted once, also when it moves to the archive during the listing. Only the rows that
  describe the pages are used. No page is decoded, but a segment whose rows are not
  [kept](segment-store.md#kept-rows) is read whole, from the archive where it is there.
- `gaps` states what was not read. `inaccessible` names up to 100 segments that can hold records of the
  interval and could not be read, and `inaccessible_total` counts them. They come from the
  [roll-set catalogue](segment-store.md#42-roll-set-catalogue) and from failed reads. A nonzero
  `unread_before` states that the archive was not listed: records received before it can be missing, also
  from segments that the catalogue does not list yet.
- It pages as any other listing does, at most 15 rows a page, from one capture that later arrivals do not
  change. The capture is bounded by its 2 MiB, which hold about 2,400 sources with names of 32 bytes and
  1,100 with names of 512 bytes. More are refused with `RESOURCE_LIMIT`; a shorter interval or one `source`
  lists them. What other sources declare takes none of the 2 MiB, but its entries count against
  `scan_budget`.

An instance without a segment store refuses the interval with `INVALID_ARGUMENT`. Status does not
contain any of it.

A listing without an interval leaves `gaps` null. `damaged` (field 3) names up to 100 of the
`damaged_total` (field 4) [damaged segments](segment-store.md#damaged-segments), the oldest first; the
counts hold what could be read. Without an interval these are the segments that could not be read or
parsed in full. With an interval they are the segments that were read and hold fewer records than the
store published; those that could not be read are in `gaps`. When `damaged_total` is not zero, the CLI
and MCP render `execution_status` as `partial`, `answer_certainty` as `incomplete` and
`coverage.catalog_complete` as false. A client that does not know these fields sees the counts without
the damage.

#### Sources silent since a store replacement

A source is registered by its first record in the present store, so no listing of a new store names a
source that stopped sending when the old one was replaced. The report is the output of
`deploy/source-list.py compare FILE`, where `FILE` holds the sources that `deploy/source-list.py save FILE`
read from the old store ([procedure](../deploy/README.md#replacing-a-store)). It compares two
listings with a receipt interval and names each saved source that has no record in the present store.
Status does not contain it, and the daemon does not know of it.

It can miss:

- One silent process of a source whose other processes send. The listing has no producer instance, so
  the source counts as heard.
- A source whose records had all left the old store, by retention, when the list was saved.
- A source that sent after the replacement and then stopped. Its row gives the time of its last
  record in `received`.
- A source with records only in segments that the old store could not read. An `INCOMPLETE` line states that
  there were such segments.
- Every source, when no list was saved before the old store was cleared.

It names a source that is only quiet, or that is retired, as silent.

#### Source rows

Each row carries `source_id`, the exact intake key already used by ingestion
and `Scope.sourceIds`, and a separate `rdf_iri` matching native occurrence RDF
metadata. Treat both as opaque; no normalization or label/ID guessing occurs.
Complete artifact occurrences, unavailable parents with retained fragments and
retained record occurrences have separate exact counts. Identical content does
not collapse occurrences. The counts come from the per-source counter rows (see
"Per-source counters and artifact index") and follow retirement, not the
retention deadline: a record past its deadline that has not been retired, for
example while the archive gate holds it, still counts. Status `live_records`
keeps its deadline meaning. A listing reads a snapshot taken
under the writer lock, which it releases before reading, so a listing never
holds up ingest. It costs one entry against `scan_budget`, and that row's
encoded size against the byte budget, per counter row it reads: one point read
with `source`, one row per source without. A selected or bound source without a
counter row costs one more entry, a probe of its artifact index that proves it
has no counted entries; finding one is a `STORAGE_FAILURE` naming the source.
It never reads the record catalog.
Bindings (watches, tail generations, mapping
profiles) are charged as before. Immutable time/diagnostic mapping IDs are optional;
use their existing get operations for definitions. Declared mapping and
configured watch sources remain discoverable with zero retained input.
Watch IDs, revisions and enabled state are captured and sorted within each row.
Producer stream continuity remains `continuity_unknown=true`; a source row
carries no producer stream identities.
Schema 46 adds `tail_generation_ids`, sorted opaque IDs for active or unexpired
terminal file-generation checkpoints under the exact source key. Empty inputs
remain discoverable with zero retained records. IDs resolve through
`tailGenerationGet`, CLI `file-generation STORE_ID ID`, and MCP
`file_generation_get`. The existing native registry decoder owns identity and
metadata validation; registry bytes and entries count against source scan
admission, and reference allocation counts against capture/lease capacity.
Source pages freeze these IDs with their original catalog snapshot: later
generations and terminal metadata expiry change fresh reads, while continuation
retains captured IDs. A captured reference is not a pin or a promise that a
later checkpoint lookup will still succeed. Store formats are unchanged and
older discovery schemas refuse instead of silently omitting the added field.
`page_size` is an item ceiling: response byte limits may require continuation
before that many rows. Follow `next_cursor` to complete the captured inventory.
Schema 47 adds sorted `syslog_listener_ids` for currently configured syslog
listeners under each exact source key, including listeners that have accepted
no packets. Multiple listeners may share a source. The runtime registry owns
these bindings; callers cannot supply them. Listener declarations count against
the source scan and capture admission, and duplicate listener identities or
invalid declarations refuse before publication. Continuation freezes the
original references; fresh reads reflect the current configuration. Removing a
listener does not erase retained packet sources, but removes its binding from
fresh reads. No listener reference is a pin or a durable stream checkpoint.

Resolve each reference with typed `syslogListenerGet`, CLI
`syslog-listener STORE_ID SOURCE LISTENER_ID`, or closed read-only MCP tool
`syslog_listener_get` with `store_id`, `source` and `listener_id`. The exact
store and source are required: a matching listener ID under another source
cannot satisfy the query. Older schemas refuse with `UNSUPPORTED`; a different
store refuses with `STORE_MISMATCH`; an absent or rebound listener refuses with
`NOT_FOUND`. Current source labels are 1..512 bytes and listener IDs 1..64 bytes.
The runtime registry has at most four entries and is read through its existing
fallible snapshot owner. Both source discovery and listener lookup return registry
failures as typed `STORAGE_FAILURE`, rather than a successful empty result or a
transport error. A poisoned-registry RPC unit scenario verifies both error unions
and zero published source leases using the shared dev-only daemon configuration.

The reply uses the existing typed `SyslogListenerStatus`: configured listener
ID, exact source, actual binding, transport/framing, payload/connection/time
bounds, active connections, observed accepted/refused/malformed/truncated counts,
connection timeouts (arrivals at the ceiling are never refused) and explicit
failure. The canonical CLI/MCP listener renderer is also used by status. CLI/MCP wrap it with `store_id`, operation
`syslog_listener_get` and `listener`. This lookup reads current runtime
observations, not the source capture's historical counters. Counters reset on
restart; continuity remains unknown, and UDP kernel/network loss remains
unknown. Durable observations are separate from these process-lifetime counters.

### Durable syslog receiver observations (schema 48)

Configured listeners publish each accepted packet and its immutable `receiver`
position in one synchronized WAL batch. Receiver identities are accepted and
validated per request; each record keeps its receiver position, an opaque
window identifier derived from the listener and source plus the observation
fields. The position's `window_id` and one-based `sequence` order observations of
one listener instance under one source; they are not network arrival order or a
sender sequence. Concurrent TCP connections may commit in a different order than
their read timestamps. Failed protocol interpretation still accepts the complete
raw packet and a position. Ordinary typed syslog uploads have no fabricated
receiver position.
Use full typed record/context metadata, including CLI `context STORE_ID
RECORD_ID --before 0 --after 0`, to resolve a search result's receiver position.

No receiver registry, gap evidence or receiver continuity is kept: sender,
network, kernel and pre-commit loss are not recorded, and an absent ordinal is
not evidence of loss. The `receiverWindowGet` method, the `receiver_window_get`
tool, the CLI `receiver-window` command and source-row `receiver_window_ids` are
removed; their ordinals are reserved and not reused. Native occurrence RDF adds
`receiverWindow` and typed `receiverSequence` through PurRDF's builder.

A UDP datagram is kept whole. A TCP frame that is oversize, cut by end of stream,
broken or stalled publishes the bytes read as a packet; the listener counts the
cut, the framing failure or the timeout in its process-lifetime counters. Local
discards are counted there and not stored. Storage admission refusals may be
classified; an uncertain storage failure stops the intake group. A TCP
connection at the ceiling is not rejected, so no connection count exists.

A store written before the registry was removed keeps its
`syslog-receiver-registry` row. The row is neither read nor written, opening such
a store needs no migration, and existing records keep their receiver position.

### Structured producer sequence windows (schema 35)

`eventsIngest` commits the normalized batch, its record positions, native RDF
metadata and producer checkpoint in one atomic storage write at the requested
buffered or durable boundary. Ordinary uploads share that record preparation
path and carry no declared producer position. Each complete artifact here is
one complete event batch; it does not imply a finished continuous stream.

Producer identities are accepted and validated per request: a batch carries a
16-byte producer instance and one nonzero, strictly increasing sequence for each
record. An exact committed retry returns the original occurrence IDs, even after
newer batches or reconnect/reopen. Producer instance and sequence declarations
are part of the immutable retry receipt; they cannot be attached retrospectively
to an ordinary accepted upload.

Records expose an optional typed `ProducerPosition` with an opaque stream ID and
`UInt64` sequence. Native occurrence metadata includes `stream` and
`producerSequence` triples through PurRDF's dataset builder. Each record keeps
its producer sequence and an opaque stream identifier derived from the source
and the producer instance, so every batch of one instance under one source
carries the same identifier. The identifier names a producer instance per
source. No registry, gap evidence or producer continuity is kept, so no reader
expects continuity evidence: overlapping or repeated sequences from one
instance are not refused, and an absent sequence is not recorded. The
`producerStreamGet` method, the `producer_stream_get` tool, the CLI
`producer-stream` command, `producer_stream_ids` and the producer limits in
discovery and status are removed; their ordinals are reserved and not reused.

A store written before the registry was removed keeps its `producer-stream-registry`
row. The row is neither read nor written, opening such a store needs no
migration, and existing records keep their producer field.

The registry admits at most 64 windows and 128 KiB of native encoded metadata.
Each window retains at most 16 recent gap intervals while preserving its exact
aggregate counts; older intervals make `gaps_complete=false`. Metadata expires
30 days after the most recent acceptance. Expired windows are omitted from
discovery and return `NOT_FOUND`; a later observation creates a fresh opaque
window ID, including for the same source and instance. Pins on records preserve
their original positions without extending the stream summary deadline. The
bounded registry reclaims expired entries on its next atomic replacement.
Missing or invalid registry state is a hard storage failure, not an empty
fallback. Full capacity never refuses a log: the batch is stored without
stream positions (its records carry no `producer` position) and only that stream's
gap evidence is lost. The loss is counted per stream and shown in status under
`stream_evidence_loss`: the `max_named` (16) streams with the most lost positions
are named by kind, source and instance with their `batches` and `events`, every other
stream folds into `other_streams`, `other_batches` and `other_events`, and
`total_batches` and `total_events` cover all streams. The daemon tracks at most 1024
lost streams; `other_streams_exact` is false when more exist, and their positions are
still in `other_events` and the totals. The counts live in memory for the daemon's
life, and a retry of a request already accepted is idempotent and is not counted
twice. A stream without a window has no sequence overlap check, so the exact retry
(same request ID) is answered from the receipt, while a new request ID that repeats
sequences of an unrecorded stream is stored again, never dropped. A stream that
has a window keeps its overlap `CONFLICT` and gap accounting unchanged.

A window created later, after expiry frees a slot, starts at its first
observed position as every window does. A registry that would pass its byte bound
sheds that window's oldest exact gap intervals (`gaps_complete=false`, counts exact)
rather than refusing. A new window that cannot fit is treated as full, and an
existing window with nothing left to shed takes the batch without a window update
and counts it as lost; a later batch of that stream may then show those positions
as a gap.

Source time mapping on the event route. The daemon binds each event source's
`/event_time` (Unix milliseconds) mapping on its first batch. The mapping registry holds at
most 1024 sources and never shrinks. A batch from a source past that ceiling is never refused:
it is stored, its records carry unknown time (`no_profile`, the original `event_time` stays in
the record bytes), and no mapping row is written, so the stored format is unchanged. The
loss is counted per source, in memory for the daemon's life, and shown in status under
`source_time_loss` (schema 71, additive wire field `sourceTimeLoss`): the same bounded
report as `stream_evidence_loss`, with rows of kind `source_time`, an empty `instance`, the
`batches` taken and the `events` (records) stored without a mapping, at most 16 named
sources, the rest in `other_*`, and totals over all sources. A retry of an accepted request
returns its receipt and is not counted twice. A source that already has a mapping keeps it,
and a source with a different mapping still gets `CONFLICT`. Explicit
`define_time_profile`, `define_log_time_profile` and diagnostic profile declarations past the
ceiling are refused, but with the non-retryable `INVALID_ARGUMENT`: they are not logs,
and nothing ever removes a mapping row, so no slot frees and a retry could never succeed.
Once the registry is seen full the daemon remembers it for the life of the process, so a
batch past the ceiling does not walk the mapping rows again.

A batch that no retry can ever accept is not answered with a retryable code. On the
event route an over-bound batch (more records than `max_records`, inline bytes over 16 MiB, an
atomic write over 128 MiB or larger than the whole data budget) answers `INVALID_ARGUMENT`,
which is not retryable, and the client quarantines it; an operator who raises `max_records`
can replay the quarantine file. The size of the joined write, which includes source context
and authority metadata, is judged at write time against the same whole data budget and
answers the same non-retryable code. The `ingest` call answers an inline payload over 16 MiB
with `INVALID_ARGUMENT` too. Other callers keep the code `RESOURCE_LIMIT`, answered non-retryable. An input-only refusal
(record count, sequence count) is decided before the source mapping is bound, so a refused
batch leaves no mapping behind. A batch refused after the mapping is bound (at the write-size
checks, a record-level check, or when the write is applied) can still leave the mapping of its
source, which every later batch of that source needs anyway.

The existing Rust `events` example accepts an optional sequence after its
durability argument so separate invocations can demonstrate ordered batches
using one instance. Its default sequence remains 1; exact retries keep all
arguments unchanged, and new events require new request IDs and higher sequences.

Storage families 17/18/19/20 fence earlier writers while preserving base,
consumption, watch and handoff authority respectively. Families 13..16 upgrade
without reinterpreting historical unpositioned records or diagnostic mappings.
Earlier pre-diagnostic families retain their existing invariant checks.

Sources share artifact and pin catalog lease/cursor/receipt ownership. A capture
uses at most 2 MiB, 10,000 source rows, a 32 MiB conservative catalog charge and the
requested aggregate scan budget (including pins, artifacts, records, mappings
and watch declarations). Native catalog entries are bounded before decoding.
The catalog byte charge multiplies encoded bytes by 64 to admit decoded shapes;
32 MiB is the charged ceiling, not an allowance to scan 32 MiB of raw JSON.
Pages have a conservative 256 KiB ceiling, at most 15 source rows per page.
Eight handles and 8 MiB retained source metadata are shared across store clones,
with absolute 60-second wall/monotonic expiry. Cursors bind selector and limits;
new ingestion, declaration changes, evidence retirement or pin release do not
change later pages or renew protection. All scan/capacity/corruption failures
refuse without publishing a successful prefix. Typed status exposes source
handle counts, retained bytes and ceilings. Storage formats remain unchanged.

Schema 24 adds typed `artifactsList`, CLI `sparrow SOCKET artifacts STORE_ID`
and MCP `artifacts_list`. The initial selector accepts an exact source label and
half-open original artifact receipt interval, plus `cursor`, `page_size` and
`scan_budget`. CLI uses `--source`, `--received-from`, `--received-before`,
`--cursor`, `--page-size` and `--scan-budget`; MCP uses their snake-case names and
required `store_id`. RPC requests declare the current discovered schema.
An instance with a segment store keeps no artifact catalog and refuses the call with
`UNSUPPORTED`. `sourcesList`, `recordsSearch` and `payloadLookup` answer there.

Pages use the shared `CatalogReadReceipt` with fixed store/snapshot/as-of,
absolute lease deadline, total items, page position, scan evidence and limits.
Continuation must retain its original selector and limits. Reading later pages
does not renew the lease or pin any evidence. Schema 66 gives each live page its
own lease instead. Summaries carry original artifact
metadata in an explicit optional union, complete-byte availability at capture
time and exact retained record count. Reclaimed parent catalogs return absent
origin metadata while surviving records retain parent ID/source. Receipt-time
filtering on an applicable unknown origin refuses with `EVIDENCE_INCOMPLETE`.
Complete-byte availability is an observation at `as_of`; byte reads independently
check current retention. All counts render as decimal strings in agent output.

Status now carries typed artifact catalog handle/byte counts, limits and lease
duration. Artifact and pin pages share both their receipt wire codec and agent
renderer. Corpus-scale operational selection remains unqualified.

Artifact upload metadata accepts `source_name`, an optional existing `source_id`,
`media_type`, `format`, labels, and requested `durability`. Omitted source identity
uses the configured upload source. Format selects the interpretation profile;
it does not authorize changing original bytes or supplying server receipt time.
Typed `EventBatch` messages carry a 16-byte producer instance, ordered events,
integer producer instants, severity/lifecycle enums, typed fields and span
context. `eventsIngest` uses native JSON serialization to store each event as a
`sparrow.events/1` JSONL record with independently queryable source evidence.
String, boolean, signed/unsigned 64/128-bit integer, exact floating-point bits,
binary, debug and error field variants remain distinguishable. Ordered field
lists preserve repeated names. JSON/JSONL byte uploads remain available through
the ordinary upload operations. Preserve event subspans through the shared JSON
parser rather than round-tripping events through a lossy serialization.

Large upload publication can be asynchronous. An accepted receipt is accompanied by
an import ID and precise accepted/durability state; it does not imply ready
projections. Import status reports raw staging/publication progress without
publishing a partially uploaded artifact as complete. At raw completion, the
caller can request durable confirmation before retiring its own source.

Watch registration is administrative, outside the ordinary MCP read tools. A
watch declares path, mode, recursive scanning, `readiness`, quiet interval,
parser/format hint, and deletion policy. `consume` defaults to
`readiness=close_or_idle`, `idle_for=30s`, and deleting completed claimed files
after durable import. Writable-close/publication events feed the quiet timer;
stable pre-existing files use the scan fallback. `tail` defaults to retaining the
current file, including after an observed writable close, with deletion only for
a completed handoff. Rotation counts as completion only under a configured
producer contract that ends writes to the old generation; otherwise require an
explicit completion signal. Reject overlapping roots and Sparrow's own storage
directories. Updating/removing a watch must preserve outstanding claim journals
for recovery. Status exposes event coverage, overflow/reconciliation state, and
watch-limit failures. Close events do not replace the producer handoff contract.

Schema 15 provides store-scoped `WatchPut` and `WatchRemove`, with stable
`requestId` and exact `expectedRevision`; zero creates an absent definition.
`WatchDefinition.authority` defaults to `unacknowledged` and must explicitly select
`finishedFilesDeleteAfterDurablePublish`. Only recursive consume/close-or-idle
is currently admitted. The daemon owns at most eight active or draining roots,
a 16-command control queue and 128 mutation receipts with a 48-hour retry window;
eight receipt slots are reserved for removing watches rather than further puts.
Changed arguments under an existing request ID and stale revisions are refused.
Retries return the original mutation receipt, which does not reapply its old
definition; list/status describe current authority.

The bounded catalog and mutation receipt commit atomically with a `sparrow.store/7`
writer fence. Startup `[[consume]]` entries seed only a missing catalog; once
initialized, its durable definitions govern restart. Removing a watch with
outstanding claims retains its disabled definition and root owner until those
claims finish. Root rebinding is refused while old claims remain. Updates reset
readiness rather than carry old quiet evidence into new policy. Ordinary status
also includes durable definitions, revisions and admission state. CLI mutations
are explicit administrative commands; no destructive watch mutation was added
to ordinary MCP search tools.

Schema 16 provides `WatchHandoff` requests for explicit finished-file admission
and read-only progress lookup. They carry the original store, stable request ID,
watch and exact revision, relative Unix path as `Data`, and a typed device and inode (the device informational only),
byte-length, modification and change-clock generation. First admission requires
the current enabled watch revision and matching anchored regular-file identity,
with the opened file on the held root's filesystem by a live device check;
it bypasses the quiet timer under the watch's explicit producer contract.
The durable request binding and existing consumption reservation commit together,
with a monotonic `sparrow.store/8` writer fence. Up to 128 bindings and 16 active
claims are retained. Active ownership survives ordinary retry expiry; synchronized
removal starts a 48-hour completed retry window. This ownership is not a pin.

`HandoffReceipt.request` echoes the immutable original intent. The SDK certifies
that echo, durable acknowledgment and phase/artifact consistency. `reserved`
means durable admission; `claimed`, `published` and `removed` expose subsequent
progress through the existing worker. A reserved receipt does not certify source
deletion. Repeated admission returns original current progress before inspecting
today's watch definition or source path. Changed arguments conflict, and progress
lookup never creates a new admission. CLI preparation saves a bounded, strict
single-message Cap'n Proto intent outside consumption roots and refuses overwrite.
Retries submit that saved intent rather than recapture the source path.

No upload or tool-supplied path independently authorizes deleting arbitrary files.
The configured consume watch and its claimed source generation are the deletion
authority. Ordinary file import preserves the caller's file unless it belongs to
that completed-consumption workflow.

### Completed descriptor upload and producer receipt certification

The SDK supplies `Client::import_open_file` and the generated-capability
`import_open_file` helper for an already opened completed regular file. The
caller retains descriptor ownership; upload reads positionally from byte zero and never
reopens or deletes a path. `CompletedFileIdentity::capture` and `require` share
the inode, length and nanosecond modification/change-clock guard used
by hashing, uploading, accepted-retry receipts and final publication replies.
An observed source mutation refuses certification even if the daemon has
already committed its original bytes. This observation is not a writer lock
or deletion authority.

CLI and SDK path imports use one `open_completed_file` helper backed by safe
Rustix `openat2` with `NO_SYMLINKS` and nonblocking open flags. Symlinks in any
path component and special files are refused. Unsupported kernels return an
actionable error rather than use weaker resolution; caller-owned regular-file
descriptors remain supported. The native filesystem wrapper is a concrete
requirement of path resolution and later claims, not a second semantic helper.

Direct artifact, event-batch and file uploads share one receipt-certification
owner. Before returning success, they match the discovered store/session,
requested source and format, exact byte length and native BLAKE3 payload,
record limit/count when known, and requested durability. A buffered request
may receive a stronger durable acknowledgment; a durable request cannot receive
a weaker one. Malformed/duplicate occurrence IDs, invalid retention intervals,
and noncanonical payload identities are protocol failures. Inspection also
checks the requested store and artifact identity.

`EventBatch::source_bytes` owns the existing `sparrow.events/1` native JSON
codec for both producer verification and daemon publication; no second source
normalizer is maintained. The bounded delivery worker retires a batch only
after these checks and keeps its immutable pending body and charge on a
permanent receipt mismatch. Ingestion may already have committed: the refusal
certifies no producer retirement or deletion, and does not roll back that write.

The daemon now admits explicit `[[consume]]` configuration, with the required
`producer_contract = "finished_files"`. The owned recursive inotify worker
uses the durable claim journal and the SDK descriptor upload path before retiring
the exact private source. Schema 15 `status.consumeWatches` reports coverage,
bounded candidates/deferral, pending claims, completion counts and failures;
the CLI and stdio MCP share its rendering. Completed-tail handoff requires
schema 41. Ordinary upload preserves each caller source.


### Watcher coverage-loss qualification

`watches::tests::kernel_overflow_and_directory_exhaustion_require_fresh_coverage`
uses the production detector with a real temporary producer root and RocksDB
store. It reads the host's current inotify queue capacity without changing it,
and generates alternating opens and read-only closes beyond that capacity.
An independent owned inotify queue must report a real `IN_Q_OVERFLOW`; the
bounded fixture refuses queue capacities above 65,536 rather than skipping.

The production detector's 4,096-event processing ceiling can reset its queue
before reaching the kernel overflow marker. The test therefore qualifies that
conservative reset as well: coverage becomes uncertain, old readiness and rename
evidence are cleared, the visible loss counter advances and no claim is ready.
A new bounded recursive scan restores coverage with a fresh quiet interval;
previously aged candidates cannot become immediately consumable. Exact source
bytes remain present, with no import journals or published records.

The same test exhausts the configured directory budget while scanning a real
subdirectory. Discovery must return an actionable coverage-limit error and
refuse readiness. Explicitly repairing that fixture budget and reconciling
restores both directory watches and fresh candidates. It does not exhaust the
host's shared kernel watch quota, alter sysctls or touch the running daemon.
This is detector-level Linux acceptance, independent of the process-crash matrix;
it does not prove every watcher scheduling or host power-loss scenario.

## 6. CLI

### Read-only upload progress

Schema 49 adds typed `ingestStatus`, used by
`sparrow_client::get_ingest_status`, CLI `ingest-get` and MCP `ingest_get`.
Supply `store_id` and exactly one `import_id`, `request_id` or
`handoff_request_id`. CLI accepts `ingest-get STORE_ID IMPORT_ID`, or
`ingest-get STORE_ID --request-id REQUEST_ID` / `--handoff-request-id REQUEST_ID`.
Import identities come from native admission; clients do not derive them. Explicit
request namespaces prevent a handoff label from aliasing an upload label.
Direct-ingest status returns a null `import_id`, because that intake has no admitted
upload or consumption import object.

One catalog lock captures `as_of`, the resolved original identities, optional
`staging`, private `preparation`, original `accepted` receipt summary, terminal
`tail` checkpoint, source `ownership`, `deletion` and `removed_at`. The acceptance
summary names the artifact and original record count; retrieve its ordered evidence
membership with `artifact_get`. Tail acknowledgement creates zero new records and
preserves the original generation's accepted offset and count. Private staging and
preparation are inaccessible evidence identities until complete publication.

`json`, `rdf` and `text` classify inspected record occurrences as `complete`,
`failed`, `incomplete` (text only), `not_applicable` or `unavailable`, and report
known unprepared records as `pending`. `total_records` is null until native layout
establishes the total. Failed native projection is distinct from missing or corrupt
catalog state, which refuses the whole read. Retired evidence is unavailable while
the original managed publication receipt remains recoverable; recovery is no pin.

Deletion is `not_managed`, `reserved`, `claimed`, `published`, `removed` or
`retired_unrecoverable`, the last for a claim an administrator retired with
`watchClaimRetire`.
Acceptance alone never proves source removal; only the original synchronized
ownership journal supplies `removed_at`. Completed handoff lookup follows its
existing finite retry lifetime. `watch_handoff_get` continues to certify the exact
saved producer intent when that authority is needed.

### Per-claim state listing (schema 71)

Status reports only per-watch counts. `watchClaims` (CLI `watch claims
[--since RFC3339] [--until RFC3339]`) lists claims one by one, so the zero-loss
check after a write stall is one read: of the claims that were pending at some
point since T, how many completed, which are still pending and for how long, and whether any
was abandoned. It is read-only: anonymous TCP and the ingest socket refuse it,
and a query-only daemon serves it. The daemon reads its own store; the CLI
never opens the store.

Each claim journal keeps a history from schema 71 on: `first_seen`, the
reservation time; `attempts`, one for each publication attempt that left the
claim pending and one for the attempt that completed it; `last_attempt`; and
`last_pending_at` with `last_pending_reason`, the time and error of the latest
attempt that left it pending, such as the 45-second consume publication
deadline. The reason is cut to 320 encoded bytes. The history moves with the
journal when the claim completes or is retired. A journal reserved by an
older binary has no `first_seen`; its span is its latest pending attempt alone.
Reserving a source now refuses a journal that would leave less than 448
bytes of its 8 KiB for this history.

A claim is `pending` while it is in the active recovery set, `complete` once
its publication and source removal are recorded, and `abandoned` once it was
retired unrecoverable, by an administrator or by the consume worker when it
quarantined a source the daemon refused permanently. The listing returns every pending
claim, and every complete or abandoned claim whose pending span overlaps the
window. The span runs from `first_seen` to `last_pending_at`, the only times the
journal keeps for pending attempts, so a claim with any pending attempt in the
window is listed even when a later attempt falls after it. A claim that pended
only before and after the window is listed too, because the intermediate
attempt times are not kept. An abandoned claim is also listed when its
retirement falls in the window. A
claim that completed on its first attempt never went pending and is not
listed. A completed journal reserved before schema 71 has no history, so
whether it went pending is unknown; it is listed when its completion falls in
the window, so a window from before the upgrade can still show its claims
complete. The window is inclusive Unix milliseconds; `--since` defaults to the
epoch and `--until` to the daemon's current time. Completed claims are kept
for the two-day retry window, so a window reaching further back can miss
them. One snapshot is read without the writer lock. More than 2048 matching
claims refuse with `RESOURCE_LIMIT` rather than return a partial list.

The CLI prints `as_of`, `since`, `until`, the `listed`, `pending`,
`complete` and `abandoned` counts, and `claims`. Each claim has `claim_id`,
`watch`, `state`, `relative_path_hex`, `first_seen`, `age_ms` (from first
seen to `as_of`, pending claims only), `attempts`, `last_attempt`,
`last_pending_at`, `last_pending_reason` and `finished_at`, the completion or
retirement time. Absent times are null.

```sh
sparrow SOCKET watch claims --since 2026-11-09T00:00:00Z
```

Add `--watch WATCH --path-hex HEX` together to restrict the listing to one watch
and relative path. Encode the raw Unix path bytes as lowercase hexadecimal. In
this mode the window also includes successful first-attempt claims that
completed within it. The CLI requires the daemon to echo the exact selector.
Use a returned `claim_id` as the import ID for `ingest-get` to inspect the
claim's original acceptance.

### Removed online backup

Sparrow backs up nothing except the archive age-out to GTS files on the NAS. The online store
backup was removed, with `sparrow-backup`, the restore, and the `backup_root` and
`backup_keep` configuration keys. The server file refuses unknown fields, so a file that still
names either key fails to load with the parser's `unknown field` error.

The wire stays additive-only, so no ordinal moved. `backup @53` stays in the schema and the
server answers a call with `UNSUPPORTED` ("the online store backup was removed"), except that a
query-only daemon answers `READ_ONLY` and the ingest socket and anonymous TCP refuse it like other
non-producer operations; the `sparrow`
CLI has no `backup` command. `Status.backup @55` stays too, and the daemon always reports it as
before for a daemon without a backup: `phase` `unconfigured`, an empty `root` and no `failure`.
`BackupStatus` and `BackupPhase` remain in the schema for those two. CLI and MCP status no longer
render a `backup` object.

### Retiring an unrecoverable claim

A consume claim whose source moved into the private `.sparrow-inflight/`
directory and then vanished before publication can never complete: recovery
needs that exact claimed generation and never republishes a replacement. It
stays in `pending_claims`; `watchClaims` lists it as pending with the reason
"unpublished claimed source is missing", and its watch's `failure` names the
claim with that text until a later failure of a claim replaces it. A failure
that names no claim is kept beside it, and status shows the claim's failure
first. `watchClaimRetire` (CLI `watch retire-claim WATCH_ID CLAIM_ID REASON`,
MCP `watch_claim_retire`) lets an administrator retire such a claim. It is an
admin operation: anonymous TCP and the ingest socket refuse it, and a
query-only daemon refuses it as a write. The watch's own claim owner
checks, holding its private claim directory, that the private source is
missing, and the store refuses unless the claim is active, belongs to that
watch, was claimed and has no recorded publication. A claim whose private
source exists, whose source never moved, or whose publication is recorded is
refused with `CONFLICT`, as is a second retirement of the same claim. One write
batch moves the claim out of the active journal set into a retired record that
keeps the journal with the time, the caller and the reason. If the claim's
staged import had begun, the same batch ends its staging lease; the next import
reclaim pass then frees its staged chunks, private preparation and import slot
through the ordinary expired-lease removal. Retiring a claim or completing it
clears the watch failure only when that claim's recovery set it. Another claim's failure
stays until that claim resolves. A failure that names no claim (discovery,
reservation, drain) is kept apart from a claim's failure, so neither hides the
other in status, and clears when any claim completes, not when one is retired.
The caller is the connection's administrator as the daemon identified it:
`unix uid=U pid=P` on the private socket, `tcp-chap peer=ADDRESS` on a CHAP
session. The claim leaves `pending_claims`; `status` and `watch list` list it
under `retired_claims` with state `retired-unrecoverable`, and `ingest_get`
reports its deletion as `retired_unrecoverable`. The daemon logs one line,
`sparrowd: watch=W claim=ID retired-unrecoverable caller=… reason=… path=…`.
A store keeps at most 1024 retired claims, which are never removed
(`MAX_RETIRED_CONSUMPTION_CLAIMS`). The retirement itself frees the claim's
journal slot in the same write batch, so a stuck claim holds one of the 16
slots only until an operator retires it. The bound exists because every status
and watch listing reads all retired rows through one iterator and sends them on
the wire. A row is at most 8 KiB stored, so the bound is 8 MiB of rows. On the
wire a row is at most about 3.2 KiB (2048 path bytes, 512 caller, 512 reason and
the claim ID), so 1024 rows are about 3.2 MiB against the 64 MiB message limit,
and about 5.5 MiB as MCP JSON, where the path is hex. Both an administrator's
retirement and the consume worker's quarantine of a refused source add a row
(see below), so the bound fills without anyone acting. A retirement past it is
refused with `RESOURCE_LIMIT` and leaves the claim pending; no retired row is
dropped, and no supported step ages them out. The store-wide count and the
bound are `Status.retiredClaimCount` and `Status.maxRetiredClaims`; each watch's
rows are its `retired_claims`. Folding the oldest rows into a summary, which would remove the
refusal, needs a stored-format change and is not part of this bound.

### Quarantining a permanently refused source

The consume worker retries every failed publication with backoff except one: the
daemon's refusal of the input itself, a non-retryable `INVALID_ARGUMENT` or
`RESOURCE_LIMIT` (a bound on the input, such as more records than one
publication holds). The client class decides: a refusal the daemon sent has class
`Unclassified`, and one the client built to say a claim is pending has class
`Local` and is never permanent. Retrying identical bytes cannot change the
daemon's answer, so the worker stops uploading the claim. Occupancy, the
free-space floor, transport failures, deadline expiry, a refusal the client built
and a non-retryable `STORAGE_FAILURE` keep retrying. Only a claim with no
recorded publication is quarantined.

The worker renames the claim's private source into `ROOT.sparrow-quarantine/`,
a directory of mode 0700 beside the watch root, created on first use, as
`CLAIM_ID`, with `CLAIM_ID.refusal` holding the code, the message and the
original relative path. It then retires the claim with caller
`sparrowd consume worker` and the reason `non-retryable CODE: MESSAGE; source
kept as ROOT.sparrow-quarantine/CLAIM_ID`, cut to the 512-byte reason bound. The
claim leaves `pending_claims` and its journal slot is freed. The retirement is
the same record an administrator's retirement writes, and it counts toward the
same 1024-row bound. The daemon logs one line, `sparrowd: watch=W claim=ID
quarantined caller=… reason=… path=…`.

What shows it:

- `status` and `watch list` list the claim under the watch's `retired_claims`,
  with state `retired-unrecoverable`, the caller, the reason (the refusal) and the
  original path in hex.
- `watch claims` lists it in `claims` with state `abandoned` and the time it
  finished. That listing carries the journal's history, including
  `last_pending_reason` from the last attempt, and not the retirement caller or
  reason; read those in `status` or `watch list`.

The move is a rename on one filesystem, so the source has one name at every
instant and is never copied or deleted. Configuration validation and `watch put`
refuse a watch root containing `..`, and refuse a root, `data_dir`, archive root
or other path the daemon writes that is, contains or lies inside another root's
quarantine directory, whichever of the two is configured first. The worker also
refuses to move a source into a directory that is, by device and inode, the same
directory as any configured root, which covers a bind mount. So the daemon never
reads a quarantine as input. A
stop between the move and the retirement is finished from the refusal file on the
next failed attempt of that claim. A stop after the refusal file is written and
before the move leaves that `CLAIM_ID.refusal` in the quarantine directory with
no source beside it; the claim is uploaded again, and if it then publishes, the
file stays. It is a note, never read as input, and an operator may remove it.
A source found in both the quarantine and the private claim directory is never
retired: the claim stays pending and the watch `failure` names it, until an
operator reconciles the two.

When the quarantine cannot be written (a read-only or unwritable parent, no
space, a root that is a mount point) or the retired record is full, the source
stays in `.sparrow-inflight/` if the rename has yet to happen. If storage pressure
refuses retirement after the move, the bytes and refusal file stay in quarantine.
Either failure leaves the claim pending, with the watch `failure` set to
`claim ID: non-retryable CODE: MESSAGE; quarantine failed: CAUSE`. The worker
retries on the ordinary backoff without uploading the source. After the move it
retries only retirement. After a restart it tries to upload a claim still in
`.sparrow-inflight/` again.

At the 1024-row bound no claim can be retired, by the worker or by an
administrator. Each refused claim parks in place and holds one of the 16 journal
slots; with 16 parked claims no watch claims a new file, and a restart does not
change that. `status` reports `retired_claim_count` and `max_retired_claims`
(`Status.retiredClaimCount` and `Status.maxRetiredClaims`, schema 71, additive),
and the daemon logs once per start when the count reaches three quarters of the
bound (768, which leaves 256 retirements to act in) and once at the bound, saying
what follows. No supported step frees the rows. Ageing retired claims out needs a
stored-format change, which is not yet part of the contract. A parked claim that a configured limit
refused (such as `max_records`) clears when the setting is raised and the daemon
restarts, because its one upload after the restart then publishes.

To recover a quarantined source, read the refusal in `retired_claims` or the
refusal file, fix the cause (for example split the file below the record bound),
and move the fixed file into the watch root, where it is consumed as a new file
with its own claim. Parts of a split file that the daemon accepted before the
refusal stay stored: a claim's part request IDs derive from a hash of its watch,
path, file generation and directories, and a moved or changed file has a new
generation (its change time differs), so the new claim sends every part again and
the earlier parts are duplicated. Sparrow never removes anything from the
quarantine directory.

The default scan budget is 10,000 (maximum 100,000) records and pin collections;
aggregate native catalog construction defaults to and is capped at 32 MiB.
MCP accepts integer `scan_budget` / `catalog_bytes`; CLI accepts `--scan-budget` /
`--catalog-bytes`. Over-budget reads fail without a partial summary. SDK status
messages are capped at 64 KiB and certified for identity, count, phase and current
durability-fence agreement. CLI and MCP share that certificate and renderer.
Reads never append, prepare, publish, renew, remove sources or flush writes.
Ordinary expired leases, unknown identities and wrong stores fail explicitly.
The SDK's `get_import_progress` and resumable upload still share the native
`importGet` checkpoint decoder.

Schema 42 adds `resultRelease(ResultReleaseQuery) -> Result(ResultReleased)`.
The query contains store ID, current schema version and snapshot ID, never a
page cursor. The receipt certifies the same store/snapshot and `released`: true
when an active retained capture was removed, false when expired, unknown,
single-page (not retained), already released or from a previous store owner.
This is an ephemeral state-idempotent operation; retries can change true to
false and do not have a durable request journal. Wrong store or inadmissible
identity refuses before retirement. Storage/registry failures remain failures.

The shared registry owner covers records, text, keys, values, artifacts, sources
and pin discovery/member pages. Existing replay and its original expiry stay
valid until explicitly released. Subsequent continuation after release returns
`RESULT_EXPIRED`; a request that already staged an owned page may finish.
Evidence, retention deadlines, pin membership and all disk budgets are unchanged.
The SDK certifies exact receipt identity and discovery compatibility. CLI and
MCP use that same SDK operation and renderer:

```text
sparrow ENDPOINT result-release STORE_ID SNAPSHOT_ID
result_release {"store_id":"STORE_ID","snapshot_id":"SNAPSHOT_ID"}
```

Consumers that need replay must keep the lease. Consumers finished with an
investigation page set may explicitly release its `snapshot_id` to immediately
reclaim capture admission. CLI does not silently release snapshots during page
traversal. MCP marks this operation as an idempotent mutation that destroys the
ephemeral replay result. It does not delete stored evidence. The schema changes
to 42; storage format and helper-census/runtime dependency revisions are unchanged.

The implemented client takes an optional `--secret-file PATH` and then an endpoint:
a Unix socket path or `tcp://IP:PORT`. TCP clients can use the
[producer operations](#producer-contract-sparrow-producer1) without a secret.
Numeric IPv4 and bracketed IPv6 addresses use the SDK's
native endpoint parser. CLI operations and both MCP transports use the same SDK
client constructor, discovery certification and typed query implementation.
HTTP terminates at the local adapter.

```text
sparrow /path/to/rpc.sock status
sparrow --secret-file ~/.config/sparrow/tcp.secret tcp://192.0.2.4:518 status
sparrow --secret-file ~/.config/sparrow/tcp.secret tcp://192.0.2.4:518 records --source SOURCE
sparrow --secret-file ~/.config/sparrow/tcp.secret tcp://192.0.2.4:518 mcp --stdio
sparrow ENDPOINT pin REQUEST_ID STORE_ID NAME DAYS EVIDENCE_ID...
sparrow ENDPOINT pin-release REQUEST_ID STORE_ID PIN_ID
```

CLI `pin` and `pin-release` use the same mutation request owner and receipt
renderers as MCP `pin` and `pin_release`. Each concrete target must identify a
record or artifact in the supplied store; there are one to 10,000 targets and
positive integer days. The daemon owns durable protection, request retry and
conflict semantics. A stable request replay returns the original receipt;
changing arguments refuses. Release takes the immutable pin ID rather than a
name that could identify a replacement collection. Neither command changes
ordinary evidence retention or opens another database writer. No schema or
storage-format change is needed for these existing typed operations.

Completed import publication transfers its dependencies into accepted evidence
and saves an independent durable retry receipt. Maintenance now reclaims those
published staging chunks, layout pages and prepared catalog copies immediately,
without waiting for the staging lease to expire. It does not retire evidence,
alter occurrence IDs, renew retention, cancel consumption authority, or shorten
the durable retry window. `importGet`, begin and publish retries retain their
original accepted receipt through the existing receipt owner. Canceling published
evidence still refuses, including after staging cleanup.

The journal ceiling remains 16. Unpublished recovery leases remain intact until
their original expiry or explicit cancellation; active consumption staging keeps
its source-recovery authority. Each maintenance call retains the 128-unit ceiling
and expensive private retirement admits at most one prepared record. Published
catalog copies receive finite shares across journals so one large completed file
cannot monopolize reclamation of smaller completed uploads. Admission can still
refuse while reclamation is pending; completion does not imply an unbounded upload
queue. This uses the existing store representation and schema 42 wire contract.

File input/output and immutable-intent preparation use the client's filesystem.
Producer-finish/handoff preparation therefore requires access to the actual
producer file; saved-intent replay and progress queries do not recapture paths.
MCP keeps its bounded framing, four-call admission, cancellation and 30-second
tool deadline over both transports. Connection refusal produces a failed tool
result with `RPC_FAILURE`. CLI argument/RPC/storage refusals exit nonzero without
a result. A governed query failure can emit its typed failed receipt on stdout
and also exit nonzero; consumers must inspect the receipt and exit status.

CLI `ingest` uploads over its own connection to the same endpoint. When that
connection is lost, for example to a transport deadline or a daemon
restart, it reconnects, waiting up to 30 seconds for the daemon to accept
connections again, and resumes the same request from its durable checkpoint for
as long as each attempt advances the received bytes, seal, layout or
preparation. A failure that is not retryable, or an attempt that advances
nothing, cancels the staging journal with `importCancel`, so the daemon's bounded
reclamation releases its import slot instead of holding it for the 48-hour retry
window. Until then, retrying the canceled request ID fails with `IMPORT_EXPIRED`.
If the cancellation also fails, the CLI reports `IMPORT_ABANDONED` with both
causes. A cancellation answered `CONFLICT` means the publication committed although
its reply was lost, and the receipt is returned. The SDK `import_file(endpoint, ...)` is
this implementation.

The SDK upload paths over a held connection (`Client::ingest` and
`ingest_with_durability` above the inline bound, `Client::import_file`,
`Client::import_open_file` and the free `import_open_file`) share the cancellation
rule but never reconnect or resume: any error ends the attempt. A hold
(`STORAGE_PRESSURE`, `SHUTTING_DOWN`) or a lost connection is returned unchanged and
cancels nothing: the journal stays staged and a retry under the same request ID
resumes it. Any other attempt that fails after its journal began cancels the journal
over the same connection, so a refused import does not hold an import slot for the
retry window. A cancellation answered `CONFLICT` retries the upload once: the publication committed, or the
daemon's file watcher owns the staging and its journal stays intact. When the
connection is lost before the cancellation arrives, for example at a transport
deadline, or the daemon refuses the cancellation with a retryable hold
(free-space floor, restart, busy admission), the error is the retryable
`IMPORT_RESUMABLE` naming the import and keeping the refusal's class. A retry under
the same request ID resumes the journal if it is still staged. If the cancellation
committed and its reply was lost, that ID answers `IMPORT_EXPIRED` until reclamation
has removed the journal, then begins afresh. When the cancellation
fails for good, for example `PERMISSION_DENIED`, the caller receives
`IMPORT_ABANDONED` naming the import, and its slot stays occupied until the retry
window ends.

A producer states what it requires of the daemon with an `Expect`: a `RequiredRole`
(`Production` or `Scratch`; `unspecified` cannot be required) and optionally a store id.
The crate checks it against `Discovery.instance_role` and `Discovery.store_id` on every
connection it makes, before any import call: `Client::connect_endpoint_expecting`, each
replacement connection and the cancellation connection of `import_file_expecting(endpoint,
&Expect, ...)`, and the cancellation connection of a part set uploaded over such a client.
A daemon that reports another role, including a store with no role row (`unspecified`), or
another store id fails closed with the non-retryable `INSTANCE_MISMATCH`, which names the
required and the reported role and store id. The free `import_file(endpoint, ...)` and the
CLI require nothing. A journal staged before a daemon fails the check stays staged, and the error names it: the
cancellation would have to reach the refused daemon. In `import_file_expecting`, a
cancellation connection that fails the check ends as `IMPORT_ABANDONED`; the part-set draft
cancellation returns `INSTANCE_MISMATCH` itself. `Expect::require(&Discovery)` serves a caller that holds a
bare `Connection`, which fetches no discovery itself.

A request ID names one item for its whole life. The free `import_file` and `import_file_expecting` retry a retryable error themselves
while an attempt advances the checkpoint; the held-connection paths return it without retrying. After a terminal failure it cancels, and the same
ID answers `IMPORT_EXPIRED` until reclamation has removed the journal; the caller then
begins again under the same ID, with bounded backoff. An input-bound refusal is not resent:
`RESOURCE_LIMIT` for more than 32,768 records in one publication or for RDF write staging
over 64 MiB fails the same way on the same bytes, so the daemon answers it non-retryable and the
caller cuts the input (see
"The staging bound and senders" under [Cruft](#cruft) for the split and the permitted opaque
resend). The 32,768-record bound is checked while the layout is prepared, before
any record is prepared.

`sparrow-client` is the producer SDK. Install it from crates.io with
`cargo add sparrow-client@0.3.0`. The [SDK guide](../crates/sparrow-client/README.md)
covers console output, local spooling and bulk imports. The package
includes the Cap'n Proto schemas and builds with the host `capnp` compiler and
Rust 1.101.0 on Linux, independently of Sparrow storage. The ingest socket admits the
[producer operations](#producer-contract-sparrow-producer1). A producer that writes its own client speaks
the same schema and owns every rule the crate holds: resuming from the durable checkpoint,
canceling on terminal failure and checking receipts.

The binaries are `sparrowd` for the daemon and `sparrow` for its client.
Every client invocation takes an optional `--secret-file PATH` and then an
endpoint, either a Unix socket path or `tcp://IP:PORT`. TCP reads and
administration require the secret. Commands emit JSON envelopes through the same owners as MCP.
Byte reads save the exact range to an exclusively created output file and return
its JSON receipt. Errors and diagnostics go to stderr.

```bash
sparrowd --config /etc/sparrow/config.toml
ENDPOINT="--secret-file $HOME/.config/sparrow/tcp.secret tcp://127.0.0.1:518"
sparrow $ENDPOINT capabilities
sparrow $ENDPOINT status

sparrow $ENDPOINT ingest REQUEST_ID SOURCE jsonl /srv/dumps/run.jsonl
sparrow $ENDPOINT watch list
sparrow $ENDPOINT watch put REQUEST_ID 0 completed-watch.toml
sparrow $ENDPOINT watch put REQUEST_ID CURRENT_REVISION updated-watch.toml
sparrow $ENDPOINT watch remove REQUEST_ID WATCH_ID CURRENT_REVISION
sparrow $ENDPOINT watch handoff-prepare REQUEST_ID WATCH_ID CURRENT_REVISION RELATIVE_PATH INTENT.capnp
sparrow $ENDPOINT watch handoff INTENT.capnp
sparrow $ENDPOINT watch handoff-status INTENT.capnp
sparrow $ENDPOINT watch retire-claim WATCH_ID CLAIM_ID "REASON"
# Save intents outside consumption roots; retry the same intent after uncertain delivery.
# For a producer-finished tail, append TAIL_GENERATION_ID to handoff-prepare.

sparrow $ENDPOINT records --source SOURCE --text timeout --page-size 100
sparrow $ENDPOINT context STORE_ID RECORD_ID --before 2 --after 2
sparrow $ENDPOINT bytes STORE_ID RECORD_ID 0 BYTE_LENGTH evidence.bin

sparrow $ENDPOINT pin REQUEST_ID STORE_ID problem_investigation_1 10 RECORD_ID
sparrow $ENDPOINT pin ANOTHER_REQUEST_ID STORE_ID problem_investigation_1 10 ARTIFACT_ID
sparrow $ENDPOINT pin-get STORE_ID --name problem_investigation_1
sparrow $ENDPOINT pin-renew REQUEST_ID STORE_ID PIN_ID 10 EXPECTED_REVISION
sparrow $ENDPOINT pin-release REQUEST_ID STORE_ID PIN_ID

sparrow $ENDPOINT sparql investigation.json
sparrow $ENDPOINT mcp --stdio
```

Uppercase IDs, clocks, paths and lengths above are caller-supplied values from
the applicable receipts/configuration. Use a fresh request ID per mutation and
preserve it for retries; the CLI does not generate one. Pin create/add use the
`pin` union-and-extension
operation; an existing name is reported in the receipt, not silently replaced.
The SPARQL request file is the JSON object documented above, including store,
query text and optional scope/bindings/limits; its path is a local client input.

## 7. Rust client and logging integration

Tokio producers start with `Delivery::start_async(config).await?`. Clone the
handle across tasks, offer events with `try_send`, and await
`flush_async(timeout)` or `shutdown_async(timeout)` for a remote durability
watermark. These methods share the synchronous barriers' single control slot.
Cancelling a wait releases the slot and preserves its unreported gaps.
Starting shutdown closes admission even if the wait is cancelled. Another
shutdown can finish draining. The worker owns its RPC runtime.

For direct ingestion, open `Client::connect_producer(&endpoint)` and use
`ingest`, `events`, `import_file` or `flush` on the connected client.
The delivery worker retains its pending event on a daemon that lacks
`sparrow-producer/1`. It exposes the missing profile as
`last_transient_failure` and retries discovery every 30 seconds.
An explicit flush or shutdown can wake the retry early. Admission stays
bounded while the daemon upgrades. The memory worker prepares a singleton before
its first successful discovery and batches subsequent events within the
advertised ceilings.

`DeliveryConfig::configured_local(source)` selects `/run/sparrow-ingest/ingest.sock`
and a bounded private disk spool.
Supply a Unix path or TCP endpoint in Rust, or load a producer TOML file with
`DeliveryConfig::from_file(path).await?`. A file requires `source`; omitting
`endpoint` selects the local ingest socket. Relative paths resolve beside the
file. Unknown keys fail at load. This example targets a production daemon
over authenticated TCP.

```toml
source = "example.worker"
endpoint = "tcp://192.0.2.10:518"
expected_role = "production"
secret_file = "tcp.secret"
mode = "lossless"
spool_dir = "spool"
```

`expected_role` accepts `production` or `scratch`. `expected_store` takes the
store id from discovery. Either or both can be set. Discovery checks them on
every connection before sending events. A mismatch holds the pending batch
until the required daemon returns. An unrecognized future role can satisfy
a store-id-only expectation. It fails a role expectation with the actual
wire ordinal in the diagnostic. `Discovery.unknown_instance_role` preserves
that ordinal for SDK callers. `secret_file` selects authenticated TCP
and uses the same private-file rules as the CLI. Other optional keys are
`quarantine_dir`, `max_queued_events`, `max_queued_bytes`, `batch_events`,
`batch_bytes`, `flush_interval_ms`, `rpc_timeout_ms`, `retry_interval_ms`,
`retry_max_interval_ms`, and `max_concurrent_adoptions`. All bounds and defaults come
from `DeliveryConfig`. `max_concurrent_adoptions` (default 4, 1 to 16) caps the orphaned
spool drains that the start path runs at once.

`rpc_timeout_ms` (default 5,000, at most 60,000) limits each wait of an attempt for the daemon: one
for the connection and its discovery, and one for the durable answer to the batch. The time that the
producer's own disk takes to seal the batch is in neither. The daemon can store a batch and answer
later than the limit, for example while its disk is busy; an instance with a segment store then holds
one copy for each attempt it stored. After an attempt that ran out of time, the next one gets twice
the time, at most 60 seconds. An accepted batch restores the configured limit. A daemon that does not
answer can therefore hold one attempt for up to 60 seconds in each wait. A flush or a shutdown does
not end a running attempt early; its own deadline still applies.

### Startup destination discovery

`DeliveryConfig::discover(source).await?` returns an optional configuration.
`Console::install_auto(source).await?` starts the same bounded console in both
modes and attaches a delivery worker when discovery selects a destination.
Resolution runs once during setup on Tokio's blocking pool.

1. `SPARROW_CLIENT_CONFIG` selects a required TOML file. A relative path resolves
   from the process working directory.
2. Otherwise, look for `$XDG_CONFIG_HOME/sparrow/client.toml`. If the variable is
   absent, empty or relative, use `$HOME/.config/sparrow/client.toml` when
   `HOME` is absolute.
3. With no selected file, inspect the directory entry for
   `/run/sparrow-ingest/ingest.sock`. A Unix socket selects the default spooled
   producer. A stale socket, or a missing one in an existing directory, selects the
   same spooled producer and the delivery worker retries on demand. A missing
   directory selects standalone display.

Discovery inspects metadata without opening a connection. Standalone display
starts no delivery worker, creates no spool and emits no connection warning.
A selected file must be regular and valid. Unreadable configuration or credentials,
a dangling selected link and an unexpected socket file type produce setup errors.
The config file may specify an endpoint whose server is down. To buffer from
startup on a host without the ingest socket's directory, place an empty
`client.toml` at the selected location or explicitly use
`DeliveryConfig::configured_local(source)`.

A discovered file may omit `source`. The caller's source then determines
the default spool directory. A `source` or `spool_dir` in the file overrides
that default, so give simultaneous producers distinct spool directories.
Direct `DeliveryConfig::from_file(path)` requires a source in the file.
Explicit console and typed delivery constructors bypass discovery.

### Configured spool

Use `DeliveryConfig::configured(endpoint, source)` for Unix or TCP, or
`DeliveryConfig::lossless(endpoint, source, SpoolConfig::new(directory))` to
select the spool directory. The default lives under
`sparrow-client/spool/<source-digest>` in the state directory. The state directory is
`$XDG_STATE_HOME` when absolute, else the first absolute entry of `STATE_DIRECTORY`,
else `$HOME/.local/state` when `HOME` is absolute. systemd sets `STATE_DIRECTORY` for a unit
with `StateDirectory=`, and the programs that the unit starts inherit it. Concurrent processes
sharing a source require separate spool directories. Each directory holds
an exclusive lock and binds one persistent producer instance to its source.

| Call | What success establishes |
| --- | --- |
| `try_send(event)` | `Admission::Queued` assigns a sequence and transfers the event to bounded RAM without file or socket I/O. While the spool recovers the sequence is `None`: it is assigned when the event is written. |
| `send(event).await` or `send_with_token(event, cursor).await` | `Emitted::Spooled` means a local disk sync covers the event and its optional application cursor of up to 256 bytes, even offline. `Emitted::Queued` means the spool is recovering and the event is held in memory, not yet durable. |
| `offer_spooled(event).await` in `lossy_spooled` mode | `Ok(Some(Emitted::Spooled(receipt)))` confirms local disk sync. `Ok(Some(Emitted::Queued))` is held during recovery. `Ok(None)` counts one drop when the encoded frame exceeds the remaining disk budget. |
| `ready().await` | Recovery has ended and every event held during it is sequenced behind the recovered backlog. It returns the failure of a producer that could not recover. |
| `flush_local(timeout).await` | Recovery has ended and all admitted events through the captured sequence have reached synchronized local disk. |
| `close_local(timeout).await` | Local flush completes and both workers stop. Release other producer handles before reopening its directory. |
| `flush_async(timeout).await` or `shutdown_async(timeout).await` | Sparrow has durably acknowledged the captured prefix. Shutdown also closes admission and stops delivery. An event of the program after that is a loss; a line that the client itself logs while it closes a spooled producer is not. |

Read `accepted_token()` for the synchronized local cursor and
`confirmed_token()` for the remotely acknowledged cursor. Both survive restart
and segment cleanup. A fast offer can be lost on process death before the disk
worker appends it. A host failure can lose unsynchronized writes. The confirmed
send returns the original event in `SendError::Refused` if admission fails.
`SendError::Uncertain` names the assigned sequence if a disk acknowledgement
was lost. Recover the cursor before resuming that input. Cancelling an
already queued send leaves its append running.

#### Spool recovery

`Delivery::start` and `start_async` return once the spool directory is locked
and its checkpoint is read. They do not read segments. A background task scans
the backlog of unconfirmed events, publishes the recovered checkpoint and then
reclaims confirmed segments. `Delivery::state()` and `DeliveryStats::producer`
report `Recovering` until that task ends, then `Ready`, or `Failed` with the
cause. A caller binds its own service at once; the scan's duration depends only
on the unconfirmed backlog, not on the confirmed segments still on disk.
Sending begins when recovery ends, so a damaged spool is found before anything of it is sent.
A large backlog delays the first delivery by the time of the scan.
`DeliveryStats::spool` reports the checkpoint's counters until recovery ends.

- Events emitted while `Recovering` wait in one FIFO in memory, bounded by the
  spool byte budget (`spool_max_bytes`). A confirmed send returns
  `Emitted::Queued`; `try_send` returns `Admission::Queued { sequence: None }`.
  When recovery ends the task writes them in arrival order behind the backlog,
  assigning sequences then. An emit after `Ready` returns `Emitted::Spooled`.
- A queued event is not durable. A process crash, or a recovery failure, loses
  it. A failure counts each such event in `DropReason::Failed`. Await `ready()`
  and then `flush_local` to make the queued events durable. A queued event that
  no longer fits the space the recovered spool leaves is refused and counted as
  `SpoolFull`.
- An emit that would take the held events past the budget fails. A confirmed
  send returns `SendError::RecoveryQueueFull` carrying the bound and the
  event. `try_send` returns a `SpoolFull` refusal (a `SpoolFull` drop in
  `lossy_spooled` mode). Nothing is dropped silently.
- `flush`, `shutdown`, `flush_local` and `close_local` wait for recovery to end
  within their timeout before they capture the sequences they cover.
  `accepted_token()` fails until recovery ends, because the cursor of the last
  appended event is known only after the scan. Await `ready()` before reading it.
- Recovery validates only segments at or after the confirmed cursor. It does not
  read the frames of a confirmed segment: the sequence check for confirmed events
  is dropped. Damage to a confirmed segment is found only by the frame checksums
  when that segment is opened for replay. Confirmed segments are deleted after
  the checkpoint that confirmed them is durable, so damage in one is not
  detected before deletion.
- The producer logs when recovery starts, with the spool directory, segments and bytes, and
  when it finishes, with its duration, the replayed batches, the replayed events and the age of
  the oldest one. A replayed batch is one that was sealed for sending, so there is at most one.
  Recovery can run before the console listens. `Console::install` and `install_auto`
  therefore log its state once at their start when the spool had a backlog, so one recovery
  can appear twice. A drain or an adoption of another spool logs neither line.
- A recovery failure (a corrupt frame, a gap in the segments, a checkpoint past
  the recoverable data) moves the producer to `Failed`. The cause is reported
  as an error event through the console, in `DeliveryStats::terminal_failure`
  and in `ready()`. A failure in the scan or its checks changes nothing on disk:
  the scan and its checks run first, and only a recovery that passes them cuts
  back an incomplete final append. An I/O error after the checks pass can leave
  the spool partly changed. Every emit fails with the cause
  (`SendError::Failed`, or a `SpoolFailed` refusal from `try_send`), barriers
  return `FlushError::Delivery`, and the process keeps running.

The private `sparrow-spool/1` layout uses `LOCK` for exclusive ownership,
`HEADER` for the checksummed Cap'n Proto checkpoint and
`seg-<20-digit-index>` files for checksummed, length-framed Cap'n Proto events.
The checkpoint records the producer identity, span epoch, confirmed cursor,
artifact identity and any in-flight seal. Writers synchronize the replacement
checkpoint and its directory before reclaiming segment files.

Use `sparrow ENDPOINT spool-drain ABSOLUTE_DIRECTORY [--store STORE_ID] [--timeout-secs SECONDS]`
to drain an inactive spool. The command acquires the existing directory's
writer lock, reads its verified checkpoint and uses producer-profile discovery.
It replays the original source, producer instance and sealed requests on the
recorded store. For an offline spool that has never bound a store, `ENDPOINT`
selects the first destination. Producer TOML role and store expectations live
outside the checkpoint. Reopen with the producer's original `DeliveryConfig`
to enforce those expectations. Release all producer handles first. A missing
journal, corrupt checkpoint or active writer fails with a diagnostic and a
nonzero exit.

Success prints one JSON object with the hexadecimal `client_instance` and the
decimal strings `required_sequence`, `durable_sequence` and `durable_events`.
The sequences and durable count include progress from earlier runs.
The remote wait defaults to 30 seconds
after local recovery. A timeout preserves pending bytes and reports the last
known delivery refusal when available. Repeating a completed drain returns
its existing watermark.

`--store STORE_ID` delivers a spool whose recorded store no longer exists to the
store it names. The command first requires that `ENDPOINT` answers as that store
within the timeout. Another store is refused with `INSTANCE_MISMATCH`. Any failure
of this check leaves the spool unchanged.
The timeout applies to this check and then again to the drain, so the command can run
for about twice the value.
One checkpoint write then binds the spool to that store and releases a sealed
batch, and the drain delivers every unconfirmed event with its original sequence.
A sealed batch is one whose outcome is unknown: if the recorded store accepted it,
its events are in both stores. A spool already bound to the named store keeps its
sealed batch, so a repeat after a timeout sends the same batch again. A segment
store [keeps one copy of it](#segment-receipt-read-back-and-context-schemas-75-and-76), within
the limits stated there. The binding
to the earlier store is not kept. In Rust, call `Delivery::drain_spool_to`.

File configuration selects `mode = "lossless"` by default. Fast offers report
`Admission::Refused` on capacity or other admission failures. In
`"lossy_spooled"` they report counted drops and successful admissions follow
the same disk path. Select that policy in Rust with
`DeliveryConfig::lossy_spooled(endpoint, source, spool)`. For valid input
and a healthy spool, `offer_spooled` waits for RAM and temporary disk
reservations. A disk capacity drop increments `DropReason::SpoolFull`
and consumes no sequence. Invalid input, shutdown and disk failures return
typed errors. `"memory"` enables bounded RAM delivery and quarantine.
`spool_max_bytes` defaults to 1 GiB of segment bytes and
`spool_segment_bytes` to 16 MiB. Leave filesystem space for the checkpoint,
lock and filesystem metadata. `spool_sync_interval_ms` defaults to 1,000 for
ordinary offers. `spool_max_wait_ms` defaults to 20 for obtaining memory
intake capacity on a confirmed send. Disk sync time is additional. A full
spool refuses new confirmed sends immediately.

The sender groups entries within the configured and discovered ceilings and
syncs the exact batch identity, range, store and deadline before its first
transmission. Reconnect and process restart preserve them while the store stays the
same. Receipt
certification and a synchronized local checkpoint precede segment removal.
After a certified reply, the sender retains the receipt in memory and retries
a failed local checkpoint even if the daemon goes offline.
An incomplete final append is truncated on recovery. Interior corruption
fails recovery and leaves the producer `Failed`. A missing compatible daemon, a permanent
input refusal or an uncertain receipt retains the prefix on disk.
Connection and discovery failures retry on backoff and appear in
`last_transient_failure`. A permanent refusal stops transmission until an explicit
retry. `stats().held` identifies the cause and `spool.next_batch` identifies the
request. The producer logs one `error` line when a hold begins, naming the cause, the
spool directory and the remedy. A retry that meets the same refusal logs nothing
further, and a different refusal is logged as a new hold. Local intake
continues while space remains. Inspect the spool statistics for byte
and segment counts, progress, pending cleanup, oldest event time and sealed
batch number. `retry_held()` wakes the sender after remediation.

A producer's spool follows the store that answers its socket. When that store is not the
one the spool is bound to, the producer binds the spool to it, logs one `warn` line that
names both stores, and delivers. The socket decides the destination, so a producer that
must not change store sets `expected_store`. Another store is then refused with
`INSTANCE_MISMATCH`, and the spool is unchanged.

The replaced store may hold a sealed batch, because its reply never arrived. The producer
sends its events again to the store that answers, under the next batch number, so they
can be in both stores.
In the `warn` line, `uncertain_batch` is the number the batch had in the replaced store.

Adoption of an orphaned spool follows the same rule: the spool moves to the store that answers,
and with `install_auto` the `expected_store` of the adopting producer applies to it. A spool with
no `HEADER` and no segment has accepted no record: its producer exited while it created the
directory. Adoption removes it without a daemon. The search for orphaned spools passes over it
until the directory is unchanged for a minute, because a process can still be creating it. A
spool with a segment and no `HEADER` stays, and each start names it. A drain by
hand does not follow. `spool-drain` refuses another store with `STORE_MISMATCH`, and `spool-drain --store`
moves the spool to the store it names. Never remove or rename the directory under a running
producer: later events would be acknowledged and lost. End the name of a directory set
aside by hand in a suffix that is not a number, such as `.held`: a directory named as the
spool with only a process number added is adopted as the spool of an exited producer.

When the default spool is under `STATE_DIRECTORY` and `HOME` is set too, `install_auto` also
adopts what the same source left under `$HOME/.local/state`, the default of earlier releases:
its spool and each `<spool>.<pid>`. A spool that is confirmed there is removed. A spool that a
running process holds stays. A home that the unit cannot read is passed over without a message.
Before the first start with the new directory:

- Stop every process of the source that runs an earlier release. One that starts while its spool
  is removed can write to the removed directory and lose those records.
- A program that resumes its input from `accepted_token()` or `confirmed_token()` reads the
  cursor of the old spool and keeps it. The new spool starts without a cursor.

Quarantined batches and the receipts of interrupted file imports are not moved. An interrupted
import starts again, so the store can hold its finished parts twice. To resume it, set
`XDG_STATE_HOME` to the old state home for that run.

A program that starts its delivery itself, without `install_auto`, gets no adoption at its start.
It calls `adopt_spool` for the old directory of its source and `adopt_orphaned_spools` for the
`<spool>.<pid>` directories beside it. The same applies to a program that changes a configured
`spool_dir`: `install_auto` never looks in a directory that the configuration named before.

### Disk-free lossy delivery

Use `DeliveryConfig::lossy(endpoint, source)` or TOML `mode = "lossy"`
when the application requires immediate admission and can lose diagnostics.
`try_send` assigns a checked sequence before validation or queue access.
The configured count and byte quotas include detached and in-flight events.
A background worker sorts each batch by sequence, holds uncertain requests
across retries and counts permanent refusals before continuing.

| Drop reason | When it occurs |
| --- | --- |
| `Full` | The next event exceeds the remaining RAM quota. |
| `Contended` | Another thread holds the queue lock. |
| `Invalid` | Event validation or capture fails. |
| `Closed` | Shutdown or a terminal local failure closes admission. |
| `Refused` | The daemon permanently refuses a batch, or a changed destination awaits rebinding. |
| `Late` | A delayed offer arrives behind a sequence already dispatched. |
| `CounterExhausted` | The producer cannot allocate another sequence. |

`DeliveryStats.dropped_sequences` counts assigned sequences for all six
sequenced reasons. A remote window can count an interior gap once it observes
events on both sides. Leading and trailing loss, an expired window and a
registry at capacity can leave loss unobserved. `continuity_unknown` preserves
that uncertainty. Use local counters for the complete instance history. A
flush covers the captured FIFO admissions and reports new losses once, even
when concurrent producers finish admission in a different sequence order.

`last_refusal` retains the daemon code and message. On store replacement the
worker records the observed identifier in `store_mismatch`, counts all pending
input as refused and refuses subsequent offers. Verify the destination and call
`rebind(observed_store_id).await?` to resume. The original store may have
accepted a request whose reply was lost. A replacement that fails a configured
store or role expectation is refused during discovery with `INSTANCE_MISMATCH`.
The worker retains the immutable batch and retries until an eligible daemon
answers. Rebinding cannot override the configured expectation.

`producer ENDPOINT SOURCE lossy COUNT RATE TAG` exercises this mode. Each
observation carries a typed message with the tag and offer number. The example
reports the instance, admissions, named losses and maximum caller latency on
stderr and prints its final remote watermark and flush outcome on stdout.

### Memory delivery and shared event capture

The separate `sparrow-client` crate keeps producers independent of the database
or semantic engine. The public surface includes:

- A client for artifact/event ingestion, receipt inspection, and explicit flush.
- A `tracing_subscriber::Layer` that composes with the application's existing
  subscriber rather than installing a global subscriber itself.
- Structured events with client instance/sequence identities, producer event
  time, level, target, message/fields, and current span/trace context. Span
  lifecycle/context becomes typed relationships with source evidence.
- Bounded batching/retry queues and visible delivery/drop counters. With
  `DeliveryConfig::new`, `for_endpoint`, `tcp` or TOML `mode = "memory"`, the
  logging path is nonblocking and drops new events when full; it never silently
  allocates an unlimited queue or stalls a production thread on network I/O. The queue
  holds at most 1024 events and 4 MiB by default (`max_queued_events`, `max_queued_bytes`); an event past either bound is refused as `Full` and
  counted. A briefly held queue lock makes admission wait, never drop. The worker never
  stops for good: every failed attempt is either set aside or held, and a hold clears when
  its cause goes.
  - Set aside. A refusal about the batch itself (a non-retryable `INVALID_ARGUMENT`,
    `CONFLICT`, or input-bound `RESOURCE_LIMIT`, the client's own `INVALID_ARGUMENT`,
    `STORE_MISMATCH`, or any non-retryable code this client does not know) is never reduced to a number: the client
    writes the batch's canonical event lines, the refusal code and reason and the event
    count to one file in `quarantine_dir`, and only then settles the batch. The events are
    counted (`quarantined_events`, with `last_quarantine` naming the refusal), reported by
    the next barrier as not delivered (`FlushError::Dropped`, whose `quarantined_before_fence`
    counts those kept in files), and later events proceed. Status exposes `quarantine_dir`,
    `quarantine_files`, `last_quarantine_file` and `quarantine_write_failures`. The worker never
    deletes a quarantine file; its size is bounded only by the disk (a source whose time
    mapping conflicts refuses every later batch, so each becomes one file until the source's time mapping is corrected). If the file cannot be written, the batch stays pending, the failure
    is counted and reported as the transient failure, which names the refusal code and
    reason, the directory and the I/O error, and the write is retried, so that batch is not
    dropped; later events wait behind it and are refused as `Full` once the queue is full.
  - Hold. Everything else keeps the immutable pending batch and retries it on the backoff
    (1 s doubling to 30 s, restarted by an acknowledged or set-aside batch): a retryable
    refusal (a busy `RESOURCE_LIMIT`, `STORAGE_PRESSURE` including the free-space floor,
    `SHUTTING_DOWN`), a lost or refused connection, any transport, I/O, protocol or discovery
    failure, and a refusal about the daemon rather than the batch: `READ_ONLY`,
    `PERMISSION_DENIED`, `UNAUTHENTICATED`, `UNSUPPORTED` and `STORAGE_FAILURE`. A hold is visible as
    `retries` and `last_transient_failure`, which clears when a batch is acknowledged or set
    aside; the queue behind it is bounded as above. A busy refusal is never quarantined.
  - Replaced store. `STORE_MISMATCH` (the store behind the socket changed) is set aside, not
    held: whether the old store holds the pending batch is unknown, and the batch must not
    reach another store unrecorded, so it goes to a quarantine file with the refusal. The
    worker then adopts the store now behind the socket and later batches are delivered there;
    nothing stays in memory only and no restart is needed. On replay, the original store must supply an exact
    retained receipt for the uncertain batch. A missing receipt keeps the file intact.
  - Local failure. Only a local invariant failure (a poisoned lock, an exhausted counter, a
    worker panic) ends the worker: `terminal_failure` is set, later events are refused as
    `Failed`, and the pending batch and queued events are written to quarantine files. While
    such a write fails, `held_unsaved_events` counts the events held only in memory and the
    worker retries the write on the backoff until it succeeds; they are never counted
    delivered.
  - Replay. Run `sparrow ENDPOINT quarantine-replay FILE` or call
    `sparrow_client::replay_quarantine(client, path)`. One replay holds the quarantine
    directory lock through completion. An interrupted writer may leave its temporary hard
    link beside the published file. Replay verifies the matching names and inode, syncs
    the directory and removes that temporary link. The client verifies that decoding the event lines
    reproduces their exact bytes. Version 2 files distinguish never-submitted input,
    definitive input refusals and an original submission with an unknown outcome. A file
    retains the original store identifier when known. A lost original reply can be
    recovered only from a matching receipt on the same store. A zero-deadline request
    obtains that receipt without authorizing publication.
  - Previously unsent or definitively refused events use derived identities so the
    producer can continue logging while an operator recovers an older sequence. Before
    sending the first part, the client records the destination and stable partition.
    Each part appends a synchronized attempt with a fresh server deadline, then a
    synchronized certified receipt. A torn final checkpoint leaves the previous
    complete checkpoint authoritative. An invalid interior checkpoint stops replay.
    After a refusal the client folds progress into the header for inspection. A retry
    verifies the saved prefix and retains the deadline of any uncertain attempt.
    A definitive refusal of a part's first attempt allows a fresh deadline after the
    cause clears. Expired uncertain attempts keep their input. A refusal is recorded in `last_replay_code`, `last_replay_reason` and
    `replay_attempts`. Removal follows certification of every part.
  - Version 1 files lack an original destination and submission history. Select the
    intended store and the original intake account. The client checks for the original
    receipt and for the stable historical derived receipts. Missing or expired
    evidence leaves the file intact. A payload match alone cannot establish occurrence
    identity, producer position or caller provenance.
  - Barriers. `flush` and `shutdown` report the drops and quarantines first seen since the
    previous barrier that returned a watermark or `Dropped`, so a fence that reported them is
    clean for later input without a restart. `DeliveryStats` keeps the running totals
    (`dropped_by_reason`, `quarantined_events`).
  - Tracing layer. The layer does not return admission results to the subscriber, which has
    no caller to tell; every refusal is nevertheless visible in `DeliveryStats` and at the
    next barrier.
- Explicit buffered/durable delivery selection for direct ingestion and
  `flush(durable)`/shutdown that returns the reached receipt watermark or a typed
  error. Durable flush cannot certify events already dropped before enqueue.

Use stable client request/batch identities across retries. Reconnection preserves
pending event identity. A memory producer starts a new instance on restart.
The spool recovers its instance and reserves a fresh span identity range. Preserve
Rust event field types through the shared wire contract without substituting
formatted JSON strings for already structured fields. A bridge from the `log`
facade can compose through tracing.
The layer follows the public [tracing subscriber layer contract](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/layer/index.html).

`DeliveryConfig::tcp(SocketAddr, source)` selects public Cap'n Proto for the
same bounded logging worker; `DeliveryConfig::new(path, source)` selects Unix.
The explicit `endpoint: Endpoint` field selects Unix, anonymous TCP or
CHAP-authenticated TCP. Producers using `secret_file` or `Endpoint::with_secret_file`
reread their private credential
on every connection. Replace the file atomically with the current server secret.
Authentication or permission refusals hold the pending request while the worker
reconnects on backoff. A directly constructed
`Endpoint::AuthenticatedTcp(address, TcpSecret::read(path)?)` uses the supplied
snapshot for its lifetime. Logging producers
only ingest, so anonymous TCP suffices. Direct clients and workers share discovery, retries,
store identity checks and native field preservation. Both examples use the
shared `Endpoint::parse` spelling, `tcp://IP:PORT` or a Unix path. The tracing
example can therefore send to `tcp://192.0.2.4:518`.

`sparrow_client::TracingLayer::new(delivery.clone())` composes through
`SubscriberExt::with`; it never sets a global subscriber. The layer delivers events
only, each with its span context. `TracingLayer::with_span_records()` turns on the
span lifecycle records: creation, update, enter, exit, close and follows-from. It
applies to `console.layer()` too; `Console::install` and `Console::install_auto`
deliver events only. One Sparrow layer per
subscriber uses bounded extension snapshots (1024 live spans, 16 KiB conservative
charge per snapshot). Text/binary field capture and debug/error rendering each
refuse values over 4 KiB; ordered field capture refuses over 128 fields or 16 KiB
of captured field charge. Context traversal stops at 32 spans and checks byte
admission before cloning each ancestor. Refusal drops the complete observation,
increments the delivery counters, and makes a later flush return an explicit
drop watermark. Oversized or contended span updates invalidate the snapshot;
subsequent context capture refuses rather than emitting stale values.
An event in a span that the layer did not capture is delivered with the context of
the captured spans in its scope. A filter that hides the span from the layer, the
live span limit, or a field over its bound when the span is created leaves a span
without a capture. The parent of a captured span is its nearest captured ancestor. A
span refused at the limit or for a field still counts as a capture failure.

Primitive visitors preserve signed/unsigned 64/128-bit values, booleans, strings,
bytes and exact float bits. Debug/error renderings are distinct wire variants.
The span lifecycle records are typed observations;
explicit root/parent bindings use the subscriber's declared context. Subscribers
sharing a worker allocate span identities through `Delivery::next_span_id`, so
independent registries cannot collide within the producer instance. Direct typed
span producers sharing that instance must use the same allocator. Subscribers
that remap cloned span IDs are refused visibly rather than silently rewriting
identities. The normal Registry preserves IDs. Application formatters and the
subscriber's own bookkeeping remain application-controlled; the layer bounds its
own buffers and uses nonblocking access to its snapshot and delivery state.
### Developer console

Install the automatically configured console with `Console::install_auto(source).await?`.
Applications that own their subscriber can call `DeliveryConfig::discover(source)`,
start any selected delivery with `Delivery::start_async`, and attach `console.layer()`.
Use `Console::start(None)` for explicitly local output or
`Console::start(Some(delivery.clone()))` to send the same structured observations to
Sparrow. Standalone operation opens stdout and stderr for display and starts one output
thread. All socket, spool and retry activity belongs to a configured delivery handle.
`install_auto` writes one stderr line naming the ingest socket on a host without the
socket's directory, and that process stays local-only for its whole life.
The application owns its subscriber and selects its filters.

Discovery runs once per process. With no `client.toml` and no `SPARROW_CLIENT_CONFIG`,
it selects default spooled delivery on a host that has the directory of the default ingest
socket, `/run/sparrow-ingest`. The host creates that directory at boot, before the daemon
and without it. A process that starts while the socket is absent keeps its records in its
spool and delivers them once the daemon binds the socket. The spool keeps its bound, 1 GiB
by default. At the bound new records are refused and counted, and nothing is deleted.
The bound applies to each spool, not to the host. On a host without the directory,
discovery returns `None`: the process writes no spool and runs without delivery for its
whole life.

A spooled source whose spool another live process holds takes over a free
`<spool>.<pid>` left by an exited process. It creates its own `<spool>.<pid>` only when
none is free, so these directories are bounded by concurrent starts. A spool taken over
resumes its records and sequence.

`sparrow_client::adopt_orphaned_spools(endpoint, spool)` drains every orphaned `<spool>.<pid>`
beside a spool root for an application that builds its own subscriber. It returns one outcome per
orphan, in discovery order, and runs at most four drains at once. A spool is removed only when its
watermark confirms every required sequence, or when it has no `HEADER` and no segment; any other
outcome keeps the directory. `install_auto`
drains through the same runner.

The next start of a source collects the spools its exited processes left, and nothing else does.
`install_auto` does this and writes one stderr line with their number. An application that builds
its own subscriber calls `adopt_orphaned_spools` at start. That function takes no expectation, so
an application that sets `expected_store` checks the endpoint before it calls. The check does not
cover a store that is replaced later. Each adoption runs
for at most 60 seconds and ends when the process exits; the spool keeps its progress and the next
start continues it. The spools of a source that never starts again stay on disk until
`spool-drain --store` delivers them.

A delivered spool stays while another process holds it or while it has an unconfirmed record. An
interrupted removal can leave `<spool>.<pid>.delivered`. It holds confirmed records only, nothing
collects it, and it is safe to delete.

```rust
use sparrow_client::{Console, sparrow_eprintln};
let console = Console::install_auto("build.worker").await?;
let files = 12;
sparrow_eprintln!("Reading {files} files");
tracing::info!(files, bytes = 847216_u64, "Import complete");
let local = console.flush().await?;
```

`console.flush().await` waits for local output. A configured console exposes its
handle through `console.delivery()` for spool or remote acknowledgement barriers.

Both installation methods set the application's global tracing subscriber.
An existing subscriber returns `AlreadyExists`. Compose `console.layer()` with
an existing subscriber during application setup. The process logger is a separate choice.

Each log line on stderr shows its time in UTC, aligned severity, target, message,
ordered fields and the current span name. On a terminal it starts with the time
of day, such as `13:41:09`. On a redirected stderr it is plain text and starts
with date and time, such as `2026-12-25T13:41:09Z`. `Console::with_writers`
writes the first form with `color` and the second without. Multiline messages
indent their continuations below the target. A nonempty `NO_COLOR` disables
terminal styling and keeps the time of day. Control characters in formatted fields are escaped.
The formatter runs after capture and its styling is local. The namespaced
`sparrow_eprintln!` macro emits an INFO event with a `stream` field of
`stderr` and accepts Rust format strings with captured identifiers.

To collect the Rust `log` facade, register a clone of the console with
`log::set_boxed_logger` and select a level with `log::set_max_level`.
Use one logger for facade events. Enabling tracing's `log-always` feature mirrors
tracing observations into `log` even with an active subscriber. Applications
that install both Sparrow adapters must leave that mirroring disabled to keep
one stored and displayed observation per tracing call. The visitor preserves
integer widths, signedness, floating-point bits, booleans and strings.
Facade records and explicit writes inside a span inherit the context of this
console's layer on a `tracing_subscriber::Registry`. Tracing events use their
subscriber's own declared parent and span context.

Log callbacks enqueue bounded observations. The local output queue holds up to
64 items, each subject to the producer's event bound. A slow terminal can fill
this queue. `Console::stats` reports successful writes, local queue refusals,
invalid captures and write errors. Remote admission proceeds independently and
has its own counters. `Console::flush().await` drains earlier admitted local
output, flushes both streams and returns the local counts or the output error.
Use the producer's barrier for remote receipts.

`Console::writer(ConsoleStream::Stdout)` and the stderr equivalent implement
`std::io::Write`. They forward original bytes to the named local stream as they
arrive, including a prompt without a newline. Structured capture produces
one record per newline or 4096-byte fragment. The message holds exact text or,
for invalid UTF-8, the original binary field. The newline belongs to the
record. The fragment keeps the event time and span context of its first accepted
byte across later writes, a context change, flushing and queue backpressure.
A full queue returns `WouldBlock` before taking more input.
Flush the writer to finish a partial line and check the outcome.
`Console::result_writer(ConsoleStream::Stdout)` and the stderr equivalent
forward bytes through the same ordered local queue but capture nothing. A
producer writes its program output, such as results that may hold private text,
through a result writer so that no record of it reaches the store.
A synchronous writer flush encountering an active checked fence returns
`WouldBlock`. Concurrent asynchronous flushes await their turn.

A caller can end a wait when a local stream stops accepting bytes.
`Console::stream_state(stream)` answers for stdout or stderr:

- **Blocked since:** `blocked_since` is the monotonic time at which the waiting write began, while
  the stream accepts no bytes. It is `None` while the stream accepts bytes.
- **Queued:** `queued` counts the log lines and raw fragments accepted for the stream and not yet
  written.

Two calls of `ConsoleWriter` wait on the same fact and return a `ConsoleWait`. `Complete` means that
the wait ended as asked. `Blocked` names the stream that accepts no bytes and the time its write began.

- `flush_unless_blocked` waits until every earlier line is written. When it ends with `Blocked`, the
  accepted lines stay queued and are written once the stream accepts bytes again. It waits beside a
  flush of another caller, and both can return the same output error. A later error that arises before
  either caller has it is then only counted in `write_errors`.
- `write_unless_blocked` waits for room in a full queue. When it ends with `Blocked`, it accepted
  nothing. A queue with room accepts the bytes even while a stream is blocked.

One worker writes both streams in order, so a blocked stdout also holds the lines for stderr. Either
call then names stdout.

The stream itself refuses the bytes, and the console applies no time limit. A pipe without room for them
is blocked until its reader takes bytes, even when the reader is only slow. `blocked_since` tells the
caller how long the present wait has lasted, and starts again at the next one.

| Stream | Reports blocked |
| --- | --- |
| Pipe or socket, such as the journal's | Yes, when it has no room for the bytes |
| Terminal or named pipe | Yes, when it is not ready as the write begins. One that stops within a write of up to 4096 bytes does not report it. |
| Regular file | Never: it always accepts bytes |
| Writer given to `Console::with_writers` | Never: it cannot report a refusal |

A named pipe is ready only while it has a free page, so a line that would fit in its last page waits
too. A pipe that was opened by a path, as `>/dev/stderr` does in a shell, counts as a named pipe. The
console leaves each stream in its blocking mode, because the mode belongs to every process that
shares it.

Write to stdout and stderr through the console alone in a program that uses these calls. The console
first flushes what `print!` left in the process's own buffer, and it waits for a `println!` or
`eprintln!` that is still writing. On a full stream those waits are not reported. A line that the stream
takes in parts can also be mixed with such output, and a line can appear within output that the program
writes under `stdout().lock()`.

For pipes, `Console::tee` awaits capacity while reading. `tee_child` drains
a child's selected piped stdout and stderr concurrently to EOF. The caller
retains the child process and reads its exit status. The
`sparrow-client --example console` example runs with zero arguments for local
display or an explicit endpoint for delivery.

### Tracing relationship observations (schema 59)

Source schema 59 adds occurrence-owned tracing RDF to typed producer records.
It reads the existing native ordered JSON facts for the explicit
`sparrow.events/1` source profile. It uses the original native scalar codecs and
RDF builder; it does not parse event JSON again or replace the typed client's
event validation. Ordinary byte uploads do not acquire producer authority by
claiming this profile. Original fields, repeated names and lexical source spans
remain available through the unchanged JSON projection and byte operations.

Record metadata carries `tracingProfile="sparrow-tracing-rdf/1"` and
`tracingState`: `complete`, `not_applicable`, `projection_unavailable`, or
`invalid_observation`. Invalid/ambiguous claimed observations expose a
`tracingDiagnostic` and no relationship prefix. Corrupt stored projection facts
and missing required migration inputs remain operational failures.
Graph coverage and native query certainty do not replace this interpretation
state: relationship queries must account for records without a complete tracing
interpretation before claiming absence or complete producer history.

Complete observations expose `eventKind`, `eventName`, `eventTarget`,
`eventLevel`, `clientInstance`, optional `observedSpan` and `followsFromSpan`.
The observing Record is the evidence subject; its existing receipt/event clocks,
producer sequence, parent artifact and byte range remain queryable.
Span identities are `urn:sparrow:span:<32 lowercase instance hex>:<nonzero ID>`
with class `Span`, `clientInstance` and typed `spanIdentity`. A process instance
separates reused span IDs. These are declared producer identities, not proof of
authentication or a global distributed trace identity.

Each `spanContext` object is an occurrence-specific context entry, with
`contextIndex`, `observedSpan`, optional `declaredParentSpan`, `eventName`,
`eventTarget`, and exact original `sourceByteStart`/`sourceByteEnd` for that
native context object. Context entries are identified by record ID and ordinal;
the same span observed twice remains two evidence observations. Parent and
follows-from claims stay on their observing entry/record. They do not establish
an inferred global parent or causal ordering. Span lifecycle kinds preserve the
original `span_new`, `span_record`, `span_enter`, `span_exit`, `span_close` and
`span_follows_from` observations; no missing lifecycle event is invented.

These facts share the existing record metadata graph and lifetime. A record pin
retains its observation after parent/producer-window expiry; it does not pin
other observations or span history. Removing metadata from the selected RDF
layers hides the tracing view too. Existing native SPARQL RPC, CLI/MCP, frozen
scopes and continuations query this view without a second execution path.

Writer formats 77..87 add tracing to the corresponding provenance authority
families 66..76. A bounded durable startup job replaces one producer record's
metadata graph per atomic page through the original RDF dictionary/refcount
owner. It reuses persisted native JSON facts, retains raw bytes and occurrence
clocks, and refuses missing inputs or admission exhaustion. Its 128 MiB page
accounts encoded/decoded input at the existing 65x input-plus-decoding law;
native RDF staging and disk maintenance admission remain independently bounded.
Older writers refuse the new format; every later authority transition preserves
the tracing fence. The running version is recorded separately in Development
runtime.

Run `cargo run --release -p sparrow-client --example tracing -- SOCKET SOURCE`
for application-owned scoped subscriber composition and an explicit durable
shutdown. The worker and its queue/receipt/retry implementation are shared with
direct producer events. Schema 12 adds explicit buffered/durable direct artifact
and event-batch ingestion plus server WAL fences; the delivery worker retains
its durable acknowledgment law.

### Server WAL acceptance and synchronization

Schema 17 adds typed `Status.pressureStatus`, shared by CLI and MCP status.
It distinguishes physical disk admission from buffered WAL queue pressure.
Its phases are `ready`, `requested`, `awaitingReclamation` and `blocked`, with
`awaitingArchive` added by schema 63;
integer fields report the outstanding write estimate, session-local retirement
totals and sampled native activity. The last logical pass includes an explicit
exhausted/record-limit/scan-budget/payload-budget frontier. Retirement counts do
not assert physical space freed. Writes are retried with their original request
identity and their own full physical admission check. A batch larger than the
entire data allowance is a `RESOURCE_LIMIT`, rather than a reclamation request (a producer's
event batch gets the non-retryable `INVALID_ARGUMENT` for it, see "Source time mapping on
the event route").

Schema 18 extends the last logical pass with `catalogBudget` and `continuation`.
The session-local traversal resumes after complete scan/catalog prefixes and
restarts when effective pin protection changes or earlier time-index evidence
is published. Each pass revalidates active pins. Parent manifest cleanup resumes
at its unfinished ownership; hard failures leave the position unchanged.
Exhausted traversal is reused only while protection and publication remain
unchanged. Continuation and retirement counts do not certify physical recovery.

Schema 19 merges record and recordless-artifact eviction timelines by receipt
time and stable evidence ID. `EvictionPass.recordlessArtifacts` counts reclaimed
empty artifact catalogs, also included in its total `artifacts` count.
`PressureStatus.evictedRecordlessArtifacts` is a cumulative session-local count.
The former record-only frontier is named `unitLimit`: one new record or one
recordless artifact consumes one retirement unit. Protected counts include
whole-artifact protection of empty inputs. Reclaimed empty artifacts return
`NOT_FOUND` on metadata/byte reads; accepted request/import retries still return
their original receipt identities and cannot recreate the retired catalog.

`Ingest.durability` and `eventsIngest`'s durability argument default to `buffered`; a caller requests `durable` explicitly for a durable receipt.
Buffered mode publishes the same atomic catalog/payload/index batch with WAL
enabled, without promising synchronization. Its artifact receipt carries
`bufferedThrough` with persistent store ID, fresh opened-session ID and native
sequence. Durable receipts carry no buffered fence. Inspection/retry can upgrade
a buffered acknowledgment to durable without changing occurrence IDs. Durability
mode is not part of the original payload/request identity.

The SDK exposes `ingest_with_durability`, `events_with_durability` and `flush`;
CLI `flush STORE_ID SESSION_ID SEQUENCE` and MCP `flush` share the same typed
client implementation. The MCP tool is a mutation and takes decimal-string
`sequence`, `store_id` and `session_id`; its result identifies the reached fence.
Flushing can cover later accepted writes while holding the serialized writer.
Foreign stores, older sessions and future sequences are refused. After reopening,
inspect the original artifact or retry the stable request to learn recovered
state; a numeric sequence from another session cannot prove its survival.

The durability ledger admits at most 256 unsynchronized atomic writes and 64 MiB
of atomic batch byte charge. At either limit, new buffered acceptance refuses
with retryable `STORAGE_PRESSURE` before publication. Default intended WAL sync is
2000 ms, configurable from 1..60000 ms. Status exposes session, accepted/durable
sequences, pending count/bytes, age, interval, lag and latched storage uncertainty.
Any synchronized control write covers earlier WAL writes; empty control batches
use explicit synchronization. A write or WAL sync failure latches uncertainty. Writes and
fences receive retryable `STORAGE_PRESSURE`, and artifact reads report their pending fences
when the writer lock is usable. The maintenance worker owns durability proofs. It leaves a
latched store alone while free space is below RocksDB's recovery buffer or cannot be
measured. It proves once space has been adequate for 15 s, and spaces further proofs
30 s then 60 s apart. Each proof writes
every memtable to a synchronized table file and then synchronizes the WAL. If the writer is
poisoned, maintenance reloads its catalog state before the proof and clears poison after the
proof succeeds. The worker logs each failed proof and its backoff. A latch that
still stands 120 s after space became adequate requests a new store session.
While the original media is unavailable, the daemon retries the existing-store
open with a bounded backoff. It synchronizes replayed data before starting the
new session and logs every pending buffered occurrence that is absent after
replay. A request through an old watermark receives `STALE_WATERMARK` after
reconnecting. Status counts session-local latches, in-place recoveries and
writer-lock recoveries (`latches`, `recoveries`, `writerRecoveries`). Fences
certify storage durability within that session.

## 8. Errors and compatibility

Producer discovery checks the named ingestion profile. An absent or empty
`producerProfiles` list gives `UNSUPPORTED` naming `sparrow-producer/1`.
The access CLI and MCP open connections with the exact query schema. This
includes the CLI's `ingest` command. Cross-schema ingest is available to SDK
callers that select the producer connection, including the delivery worker.

Typed errors carry `code`, a concise `message`, `retryable`, `request_id` when
applicable, and bounded `details`. An error does not include a successful query
prefix after an operational failure. Refusals do not silently select a smaller
scope, shorter pin, altered datatype, or unrelated source generation. The wire
`Failure` also carries a `class` (additive): `freeSpaceFloor` marks a retryable
`STORAGE_PRESSURE` made by the free-space floor, and `unclassified` is every other
refusal and every refusal of an older daemon.

| Code | Meaning |
| --- | --- |
| `INVALID_ARGUMENT` | Invalid IDs, ranges, scopes, durations, or names.  |
| `NOT_FOUND` | Unknown or reclaimed evidence/handle. |
| `EVIDENCE_UNAVAILABLE` | Known expired, evicted, or incomplete complete-file representation. |
| `PIN_NOT_ACTIVE` | Expired/released collection cannot be renewed or used as an active scope. |
| `CONFLICT` | Retry identity reuse, revision mismatch, or conflicting source generation. |
| `EVIDENCE_INCOMPLETE` | A `require_complete_index` read selected evidence whose interpretation is permanently unknown or failed at ingest (a failed projection, unknown captured diagnostics, a recordless artifact under a diagnostic filter, a reclaimed parent's unknown origin). Not retryable; no online migration causes it. |
| `RESULT_EXPIRED` | Bounded snapshot/result lease ended. |
| `RESOURCE_LIMIT` / `RESULT_TOO_LARGE` | Host admission/output refusal. `RESOURCE_LIMIT` is retryable when transient occupancy caused it (a full import journal table, a busy admission queue, a held read slot) and not retryable when a bound on the input itself caused it (more than 32,768 records in one publication, RDF write or dictionary staging over its cap, an input over the record, batch or whole-budget bound); the wire `retryable` flag says which and the message names the bound. Native certified governor outcomes retain their read receipts. |
| `STORAGE_PRESSURE` | Insufficient safe write capacity, with retry state. |
| `STORAGE_FAILURE` | Typed I/O, integrity, or commit failure; retryability follows the actual cause. |
| `RANDOMNESS_UNAVAILABLE` | The operating system random source failed to generate a CHAP nonce. The refusal carries the cause and has `retryable = false`. |
| `ARCHIVE_WATERMARK` | Publication at or behind the archive watermark. Not retryable as sent. |
| `UNSUPPORTED` | Unsupported format operation, query capability, or mutation on the read surface. Raw artifact preservation can still succeed independently of projection support. |
| `READ_ONLY` | A write sent to a query-only daemon (schema 67). Not retryable against that daemon. |
| `PERMISSION_DENIED` | A source binding refuses the caller class or UID, an import belongs to another account, or the ingest socket refuses a non-producer operation. The failure is nonretryable on that connection. |

`ARCHIVE_WATERMARK` is a publication at or behind the archive watermark: a clock
regression, or a datagram stamped with its read instant that waited past the
watermark. It is not retryable as sent. The UDP syslog publisher restamps a
datagram it refuses, as described with the UDP hold; a TCP syslog frame it refuses is held
and offered again, as a `STORAGE_FAILURE` is. The watch worker records either code against the
claim or watch it hit and retries; neither ends the worker. `STORAGE_FAILURE` also covers retirement reaching unarchived evidence.
`INVALID_ARGUMENT` covers an invalid `[archive]` table.

Expose API, store-format, codec/profile, and governor identities in discovery.
Changes to filtering, certainty, retention, identity, or pin semantics require
explicit versioning. Existing raw evidence must remain reconstructible through
supported migrations. Transport adapters share contract fixtures for scope,
pagination, pin receipts, certainty, and errors; CLI and MCP must produce the
same domain result for the same snapshot and operation.

### Schema 40 retained complete-file byte reads

`ReadBytes` has a typed target union: its existing `evidence` branch is an
artifact/record reference, and `fileGeneration` is a store-scoped
`TailGenerationQuery` with the current discovered schema. The same `bytesRead`
method, SDK `Client::bytes`, CLI `bytes`, and MCP `bytes_read` serve all targets.
CLI/MCP accept `file-generation:` IDs; offsets are relative to the original file.
Each response certifies the requested store and exact length through one SDK path.

A generation target requires a complete, gap-free terminal checkpoint and its
entire original contiguous byte cover to remain eligible under retention or
explicit artifact/record pins. Checking only the requested subrange is insufficient.
The serialized storage owner validates index/record identity, original declaration,
ordered nonoverlapping positions, final offset and record count. It reuses the
existing checked chunk reader and returns no successful prefix on refusal.
Missing, expired or evicted cover gives `EVIDENCE_UNAVAILABLE`; contradictory
catalog/index provenance gives `STORAGE_FAILURE`. Surviving records remain
independently readable. An empty completed file supports an exact zero-length
read until its terminal metadata deadline.

The range ceiling remains 1 MiB with strict offset/length bounds. Cover admission
has 100,000 pin/range visits, a 64 MiB streaming record catalog byte ceiling and
64 KiB maximum record row. Pin decoding reuses the existing conservative capture
charge with 64 MiB admission and 1 MiB maximum encoded pin row. Exceeding admission
returns `RESOURCE_LIMIT`, never a partial cover certificate. Rows are decoded and
discarded incrementally; only requested bytes are assembled. The read does not
pin evidence, refresh clocks, create occurrences, or consult current source files.
A multi-call download can lose eligibility between calls; retain explicit pins
on the constituent artifacts/records when the investigation requires it.

Generation metadata's `complete` still denotes the original terminal checkpoint,
not current byte availability. A successful zero-length file read can probe full
cover under the same admission. A readable generation grants no source-removal
authority; source retirement requires the explicit handoff below.

### Schema 41 completed-tail source retirement

`WatchHandoff.tailGenerationId` names an existing producer-finished tail
generation. The intent still binds store, request, original watch revision, raw
relative path, and the exact final descriptor observation, including nanosecond
modification and change clocks. An active-file watch requires this target;
an ordinary completed-file watch requires it absent. A close, idle interval,
readable byte range, or retain-watch definition alone grants no retirement.

Admission requires the original complete, gap-free producer checkpoint and
matching final observation. The journal seals that checkpoint, including original
acceptance/completion clocks, before the rooted filesystem claim. The claim
worker acknowledges the existing checkpoint instead of uploading the file again.
It then removes only the private exact claimed generation, after directory
synchronization. Replacements at the original path remain independent inputs.
Pending ownership survives bounded checkpoint-registry expiry without refreshing
record retention or pinning bytes.

The receipt retains `reserved`, `claimed`, `published`, and `removed` phases.
For a tail target, `artifactId` is absent throughout; `tailGenerationId` is absent
until publication and then equals the original target. Ordinary handoff retains
its artifact receipt and no tail publication identity. The SDK certifies the
original intent, durable phase, and matching publication kind before reporting
progress. Only `removed` confirms synchronized source retirement.

CLI preparation adds the target as a final positional argument:

```text
sparrow SOCKET watch handoff-prepare REQUEST WATCH REVISION RELATIVE_PATH INTENT.capnp GENERATION_ID
sparrow SOCKET watch handoff INTENT.capnp
sparrow SOCKET watch handoff-status INTENT.capnp
```

Preparation checks the original terminal producer finish against the current
file observation and saves the immutable Cap'n Proto intent outside watch roots.
Retries use that saved file rather than capturing a replacement path. Existing
ordinary intent files continue to decode with no tail target.

MCP `watch_handoff` and `watch_handoff_get` use the same SDK operation and receipt
renderer. Arguments are `store_id`, `request_id`, `watch`, `watch_revision`
(decimal string), `relative_path_hex` (canonical raw Unix path bytes), `observed`
(the same exact descriptor fields as `file_finish`), and optional
`tail_generation_id`. Mutation is marked destructive; progress lookup is read
only. Unknown fields and oversized/noncanonical raw paths are refused.

## Bounded logical retention metrics

Schema 50 adds `retentionMetrics` through the certified SDK
`get_retention_metrics`, CLI `retention-metrics STORE_ID` and read-only MCP
`retention_metrics`. The query requires the discovered store/schema identity.
Optional admission is `max_visits` (default 10,000, maximum 100,000),
`catalog_bytes` (default/maximum 32 MiB), and `payload_bytes` (default 64 MiB,
maximum 1 GiB). CLI spells those as `--max-visits`, `--catalog-bytes` and
`--payload-bytes`. Integer values must be positive and within their limits;
unknown fields, null limits and repeated CLI options refuse. No partial account,
lease or successful prefix is returned when admission is insufficient.

One serialized read counts eligible published records and complete artifacts,
including empty inputs and evidence protected past ordinary expiry. It reports
the oldest eligible receipt clock and elapsed `retained_window_ms`; both are
independent of source event time. An empty live catalog has absent
`oldest_received_at` and a zero window. Active pins can extend this observed
window beyond thirty days; early eviction can shorten it. The window describes
the oldest surviving occurrence, not uninterrupted coverage of every instant.

Raw payload accounting follows native reference counters and the current
artifact-manifest retirement checkpoint. Each chunk is content-verified once
and counted once, even if multiple records/files share it. `owned_payload_bytes`
covers all chunks with native payload reference counters. `live_payload_bytes`
covers any eligible published owner. `pin_held_payload_bytes` covers any actively
pinned eligible owner and overlaps live bytes, including bytes whose ordinary
retention remains active. `retirable_payload_bytes` covers chunks exclusively
owned by ineligible published artifacts/records. A pinned/live/private owner
prevents a shared chunk from entering that count. `unclassified_payload_bytes`
covers chunks with additional native references outside the published catalogs,
such as private preparation, and may overlap live bytes. These are not additive
categories. Encoded upload staging, projections, indexes, WAL, compression and
physical files are excluded; physical usage remains a separate status sample.

`pinned_records` and `pinned_artifacts` count eligible occurrences under explicit
active protection. `payload_chunks` is the number of unique referenced chunks;
`visits` counts admitted catalog rows, payload ownership references and terminal
pin seeks. Catalog construction and ownership maps are charged before ownership;
payload admission is checked before hashing borrowed native input. Missing or
contradictory reference counts, corrupt payloads and invalid catalog identities
produce `STORAGE_FAILURE`. Cancellation shares the connection/caller read lifetime
and preserves worker admission through retirement. The SDK checks store identity,
wire size, counts, ownership bounds and clock/window agreement before agents
render the result. `UInt64` counters use decimal strings in CLI/MCP JSON.

While the owner summary is incomplete, the account comes from the owner entries
(the entry walk). Each artifact row is read twice: once for its identity, deadlines
and retirement state, then again to fold its chunk identities after the retired
position, so an artifact's retired chunks are never counted. The row is charged
once while it is read, and each distinct digest in the ownership map is charged
256 catalog bytes, a worst-case bound. A walk that answers is exact and counts
every chunk its rows own. It never undercounts. Its visits are one per pin seek,
one per artifact or record row, one per chunk occurrence in an artifact or record
row, and one per `ref:` row. Each bound that does not fit makes the walk refuse
with `RESOURCE_LIMIT` and publish no account, and the message names that bound:
`retention metrics exceed max_visits` for `max_visits`,
`retention ownership map exceeds catalog_bytes` and
`manifest retirement exceeds catalog admission` for `catalog_bytes`, and
`payload verification exceeds operation admission` for `payload_bytes`. The
refusal is deterministic: the same store at the same limits refuses again until
the store or the limits change.

With R record rows, A chunk occurrences in artifact rows, B chunk occurrences in
record rows, D `ref:` rows and P pin seeks, the visits are 1 + R + A + B + D + P
(the 1 is the artifact row). An artifact of N distinct chunks with no record row
needs 2N + 1 visits, so it answers only while 2N + 1 fits `max_visits`: up to
49,999 chunks at the maximum of 100,000, and up to 4,999 at the default of 10,000.
That 49,999 figure is the no-record case. An artifact whose records hold N chunk
occurrences in total, as ingested evidence does, needs 3N + R + 1 visits and so
reaches fewer chunks. The payload bytes bound applies as well: at full 64 KiB
chunks the 1 GiB maximum `payload_bytes` cap refuses at 16,385 chunks.

**Store kinds.** On an instance without a segment store the account covers the database
catalogs as stated above. On an instance with a segment store it covers those catalogs,
which hold no segment record, and every record in the segments on the store's own disk,
the open segment included:

- `live_records` is their exact number. A record is live while its segment is held, also
  past its retention. A segment that retention deleted is not counted, although a record
  search reads its archived copy.
- `oldest_received_at` is their least receipt time.
- `owned_payload_bytes` and `live_payload_bytes` are the sum of their lengths. Records
  in segments share no payload, so equal records each count. `payload_chunks` has one
  for each 64 KiB of a record or part of it. No segment record is in the pinned,
  retirable or unclassified figures.
- `visits` has one for the segment store and one for each segment, whatever it holds. The
  default `max_visits` admits at most 9,999 segments and its maximum at most 99,999.
  `live_records`, `payload_chunks` and the payload figures can therefore be more than
  `visits`.
- `payload_bytes` does not bound segment payload. It bounds the payload that is
  content-verified, and segment records are counted without that verification, so
  `owned_payload_bytes` can be more than `payload_bytes`.
- `as_of` is the receipt time of the newest record counted when that is later than the
  server clock at the start of the read. Intake continues during the read.

An empty segment store gives an account of zero: no records, no bytes, an absent
`oldest_received_at`, a zero window and one visit. A segment store that exceeds
`max_visits` is refused with `RESOURCE_LIMIT` and no account, before a segment is read.
The message names the segment store, the segments it holds and the limit.

The daemon reads each closed segment once after a start and keeps its sums in memory. A
`sources` listing keeps and uses the same sums, so one read serves both. No segment is
read for an account before the first request for one. That request starts the read on a
thread of its own, and later requests share it. The daemon waits up to 5 seconds for the
read, outside the reader permit, and asks again. An account that is still not built is
refused with a retryable `RESOURCE_LIMIT` whose message says that the account is not yet
built and how many closed segments are read. The read goes on without a caller, and the
progress is kept, so a later request answers. A segment that closes after the account is
built is read by the next account in the same way, so that account can be refused until
the segment is read. Once a read is complete, an account reads only the open
segment and any segment that closed since.

A segment that is damaged, holds less than the store published or is lost gives `STORAGE_FAILURE`, and
so does a catalogued segment that is not local when no archive can be read to confirm
it. The account does not detect the loss of a segment whose file is already gone when
the store opens, because the open drops it from the catalogue that the account checks.
An account does not see damage to a segment after its sums were kept, unless the length
of the file changed. `catalog_bytes` does not bound the segment read, which holds one
segment file in memory at a time.

This read does not advance intake, synchronize buffered writes, retire evidence,
renew pins or run compaction. Logical retirement eligibility never certifies
physical bytes freed or recovery of storage admission. Forced bounded physical
reclamation and sustained operational qualification remain separate requirements.

</details>
