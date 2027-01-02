<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Segment store

## Shard lifecycle

The shard release uses the [page format](segment-format.md#shard-pages).
Allocate a unique sequence before writing. Bound both queue memory and the
time a partial batch waits. Append batches and share syncs across requests.
Readers snapshot a complete prefix and the catalogue without holding up
the writer. A live tail also covers accepted records awaiting a roll.

Roll on whichever comes first, configured age or stored size. Finish the
current complete unit, close with the GTS index and locator, and publish
the sealed identity before exposing the file to [archival](archive-format.md#shard-retention).
Keep roll and index work bounded. If sealing fails, retain the file and
report the failure. Never catalogue an incomplete file as sealed.

On restart, lock the directory, validate identities and recover the complete
readable prefix of the active shard. Report the discarded tail and any
uncertain interval. Preserve damaged closed files, mark their coverage
unavailable and rebuild missing catalogue entries from verified files.
Reconcile local and remote copies by identity before resuming transfers.
A catalogue failure cannot turn a missing interval into an empty answer.

The scratch store below supplies reusable mechanisms. Its provisional limits
and deployment restrictions describe the current binary.

---

## Current scratch store

<details>
<summary>Expand the reference for the current build</summary>

The segment store is a directory of live segments written by one writer thread.
`SegmentStore` in `sparrow-core` takes requests from any number of
`StoreAppender` handles through a bounded queue, appends them to the one open
segment with `SegmentWriter`, and rolls the segment on records, bytes, pages or age. A sync
thread syncs the open segment on a timer, and the writer thread closes each rolled
segment itself. This document is the contract of the store. The stored format of each
segment is in [Segment format](segment-format.md); the [glossary](glossary.md)
defines the terms segment store, queue, sync thread and sequence
allocation by reference to this document.

## 1. Status

The stored format is fixed. A daemon of any role configured with `segment_store_path` takes
its inline intake through this store alone: every record is appended here and none is written
to the database. Its `sequenceRead` method reads from this store. A daemon without the key takes
intake through the database. A repeated producer batch is answered as section 6 states; any other
retried request is appended again.

The database holds control state only, never records: source time profiles, which intake reads
to assign each record's source time, and tail checkpoints. Intake reads a source's profile from a
database snapshot and takes no writer lock for it. Tail checkpoints are described below.

Tail origins are the one exception to the no-database-write rule. The tail checkpoint is one
shared database row that the tail reader and the replay check read, and the file forwarders
carry most of the traffic, so a tail batch is appended to the segment store first and its
checkpoint row is written to the database after the append, buffered: the row is not synced by
its request and becomes durable on the buffered flush interval. A batch the checkpoint refuses,
a replay among them, is refused with `CONFLICT` before anything is appended.

A crash before the buffered flush leaves the stored checkpoint at its last durable row, so the
file is read again from that row. The records read since that row can be stored a second time:
the duplicate is at most the records read since the last durable row. When no row of a file
was ever durable, the whole file is read again from its start. No record is lost by this path,
and the stored format does not change. The in-memory count of unrecorded tails does not survive
a restart, so a restart does not report these duplicates.

A scratch daemon answers `recordsSearch` by a scan of its segment store, one
segment at a time, with no content index. The scan leaves out each closed segment whose
catalogued receipt range (section 4.1) misses the receipt interval. It also leaves out a segment
whose [roll-set entry](segment-store.md#42-roll-set-catalogue) shows that every record of it has a source time outside
the event interval; the event coverage does not count the records of such a segment as evaluated. Of each segment it visits
whose rows are not [kept](#kept-rows), it reads the file, verifies the links, commits and parity
frames, and decodes the rows that describe its pages. It decodes only the pages whose source and receipt time the query selects.
A search need not report damage in the bytes of a page it leaves out, a damaged page whose
bytes another page of the segment also stores, or a missing commit or parity frame. Any other
damage that the whole read refuses fails the queries that read it, except as stated for kept rows.
The scan checks before each segment and each
page whether its caller is still there, and ends
with `CANCELLED` when it is not, so an abandoned search gives its reader place back. A record's
identity is `segment:<sequence>:<ordinal>`, the
sequence as 20 decimal digits. The query text is an exact byte literal verified within each
record; every field constraint must hold on the same record, and one without a path holds when any
JSON value of the record equals it ([Finding an identifier](#finding-an-identifier)); the receipt interval
and sources select records; an event interval selects by the record's source time, half-open
in milliseconds. A record with no source time never matches an event interval and is never placed
by its receipt time: the answer counts it as unknown in the event coverage and is incomplete
while any is in scope. Intake takes a record's source time from the time profile bound to its
source when it arrives; a source without a profile, a record the profile cannot read and every
segment written before this field have none. Equal source times are ordered by record identity. A matched row with a source time reports it as a known event time with the profile's
identity; its `occurrence`, `sourceStart` and `sourceEnd` are unset, not observed, because the
segment keeps the time and not the evidence span, so zero there is not a span. A parent binding, a selection
other than the live store, a diagnostic scope filter, `require_complete_index`, artifact
grouping are refused with `INVALID_ARGUMENT`. The scope's limit, at most 1000,
caps the rows; a result over it is cut at the limit, and the page's next cursor then resumes at the
first record over the limit. The next cursor is what states that more records
match. A cut page is complete for the records it covers, so its execution is `complete` and
its certainty is `exact` unless a gap or an unknown source time makes it incomplete. The scan
stopped at the cut, so the qualified and eligible counts are unknown, `knownEligibleRecords`
is the number of records visited, and the diagnostic membership is not complete. The search
reads no scan budget, so no answer of it is `limited`. A request that repeats the scope and the query with that cursor resumes at
that record, reads no segment below its sequence and continues the earlier answer without
repeating or skipping a record. The cursor holds the position of that record, the end of the store at
the first page, and a digest of the scope and the query. The end is a position and not a time: a sequence
increases also when the clock is set back, so a record accepted later is after it. The exception is a
store whose local segment files were removed by hand: when its clock is also behind the highest archived segment,
a new segment can sort before the end, and a later page can hold its records. The scan reads
no segment past the end. [Interfaces](interfaces.md) states what a cursor is bound to and
when it is refused. The text section names the match:
profile `literal`, analyzer `byte-literal`. `bytesRead` of an artifact identity of the form
`segment:<sequence>:<ordinal>` returns a range of that record's bytes; the range must lie
within the record. That read, `sequenceRead` and the records of a `payloadLookup` decode the
pages that hold the records under the same rules as a search: they need not report the same damage,
and they take the whole read for the same files.
A daemon without a segment store answers from the database.

#### Segments in the archive

A segment that retention deleted is read from its archived copy, at its place in the order. This
holds for `recordsSearch`, `recordsContext`, `bytesRead` and `sequenceRead`, so a record identity, a
cursor and an answer stay the same when a segment moves. Retention can delete a segment while a
search or a context read runs; the read then takes the copy.

A search leaves out an archived segment that cannot hold a record of the requested receipt times.
The store takes a sequence and the receipt times from one clock, so the times of a segment lie
between its sequence and the next one, unless the clock was set back. The search therefore reads
each segment less than an hour outside the requested times, and each one whose sequence is adjacent
to another, which shows a clock that was behind. A record is missed only when the clock was set back
by more than an hour while its segment was open. The receipt sidecar is not used, because it can
lack a batch.

Each archived segment that a search opens is read whole from the share the first time. Give a search
of old records a narrow time window.

The answer's `archiveCoverage` states what was searched:

| Archive | `origin` | Gap |
| --- | --- | --- |
| Configured and read | `local+archive` | None. |
| Configured and not read | `local` | The whole request. The gap of a request without an end stops at 9999-12-31T23:59:59.999Z, the last receipt time that a segment can hold. |
| Not configured | `local` | From the start of the request to the retention floor `segment_retention_floor_ms`. |

An archive is not read when its directory does not exist, is not on its own mount or does not answer
within 5 s; the daemon logs the reason. The store keeps no record of the segments it deleted, and can
delete a segment while it keeps an older one. The clock can have been set back after a deleted segment
was written, so its records can have been received later than the records of the newest local segment.
The gap therefore covers the whole request, also when nothing was deleted, and the local segments in it
were searched. An answer with a gap is incomplete. An archived segment that a search needs and cannot
read, or that is gone, is [damaged](#damaged-segments).

A context read has the same coverage. When the archive is not read,
the earlier direction of the anchor has a gap, and so has the later direction unless the anchor is in
the newest local segment. The gap covers the whole request, as for search, because
receipt times do not increase along the segments. A direction that found its count in the anchor's own
segment has no gap. An anchor that is not local needs the archive, and the read fails with
`STORAGE_FAILURE` when the archive cannot be read.

`keysList`, `valuesSearch`, `textSearch`, `sparqlQuery`, `sparqlExplain` and `correlate` read the
database, which holds no record of a segment store. On an instance with a segment store they are
refused with `UNSUPPORTED`, so that no empty answer reads as a store without records.

#### Damaged segments

A search, a context read and a source listing go on past a segment that they cannot read in full,
keep what they can read of it and of every other segment, and name it. A segment is damaged when
one of these holds:

- Its file, or a page that the read selects, cannot be read or parsed.
- Its file holds fewer records than the store published for it. The count of a closed local segment
  is the one in the state file. The count of a retired segment is the one in its
  [roll-set entry](#42-roll-set-catalogue).
- It is an archived copy without a published count and it does not end at a commit.
- The state file or the roll-set catalogue lists it, and it is neither
  local nor in the archive directory, which can be listed. The state file drops a segment whose
  file is gone when the store opens, and the daemon reads the roll-set catalogue before it accepts
  requests. A segment that neither lists is not known to be missing.

The open segment has no published count. A torn tail in it is left to crash recovery
([section 3](#3-sequence-allocation) and the recovery at open) and is not damage. A retired segment
with no roll-set entry has no published count either: whether its copy holds every record is
unknown, and a copy cut just after a commit is not detected. A catalogue that is rebuilt from the
files takes their counts.

A search and a context read name damaged segments in `archiveCoverage.damaged`, and their gap
covers the receipt times published for them, or the whole request for a segment with none. The
answer is incomplete. A search names the damaged segments that the page of its answer opened.

A source listing without a receipt interval names damaged segments in `damaged` and counts them in
`damagedTotal`. It reads the local segments, so it names a segment that is in neither place only
while the state file lists it. A listing of a receipt interval names each damaged segment once:

- One that was read and holds fewer records than published, or that is a copy without a commit at its
  end, is in `damaged`. Its records are counted.
- One that could not be read or parsed, or is in neither place, is in `gaps.inaccessible`.

Such a listing decodes no page, so it does not find damage in the bytes of a page. The CLI and MCP
show a listing with a damaged segment in `damaged` as partial and incomplete.

A context read fails when it cannot read the anchor itself. A read fails when a segment is not local
and the archive cannot be read or its directory cannot be listed. `bytesRead`, `sequenceRead` and
`payloadLookup` have no coverage field: they fail for a segment or page that does not parse, and
serve what a short segment holds.

The replay of a [resumed live tail](interfaces.md#resume-a-live-tail) does not go on past damage, because its
caller must not miss a record. It ends with `STORAGE_FAILURE` at a segment that is in neither place,
cannot be read or parsed, or holds fewer records than published. A copy without a published count that
does not end at a commit is not known to have lost a record, and the replay reads what it holds.

#### Finding an identifier

To find every record that carries a request or attempt identifier, search for the exact value in a
time window. Put the value in a file and give no path, because a producer event holds its fields as
a list, where the place of a field differs from event to event:

```sh
printf '[{"kind": "string", "decoded": "%s"}]' "$REQUEST_ID" > wanted.json
sparrow SOCKET records --where-file wanted.json --received-from FROM --received-before BEFORE
```

- The value matches a whole JSON string, in every source. Only a record that is JSON can match; for
  other text use `--text`. A longer identifier that contains it does
  not match. Add `--source` for one producer.
- `decoded` also finds a value that a record spells with escapes. `lexical` in its place, without
  quotes in the value, compares the spelling in the record.
- A second entry in the file must hold on the same record, such as the attempt identifier.
- `--received-from` and `--received-before` select by the time the store received the record, so a
  late record needs a later end. `--event-from` and `--event-before` select by the time the producer
  wrote; the answer counts the records without such a time in `event_coverage`.
- Repeat the search with `--cursor` and the value of `page.next_cursor` while `page.has_more` is true.
- An older record is found in the archive. `archive_coverage.gap` names an interval in which
  records can be missing, and is `null` when there is none.

The scan holds one segment file at a time, with its rows and one decoded page, and releases
the file and the page before the next. The peak grows with the largest segment file and its rows,
and with the kept rows up to their limit, not with the decoded text, the number of segments or the
result. A file that ends inside a frame, that
PurRDF compacted or that is damaged outside the bytes of its pages takes the whole read
instead, which decodes every page.
On four segments of 24 to 64 MB that hold 3.8 GB of text, a release build reached a peak of
157 MB, both for one source and for every record. A whole read of the same files reached
1,707 MB. The search for one source took between a third and a half of the time of the whole
read.

<a id="kept-rows"></a>
**Kept rows.** The store keeps in memory the rows of the segments that searches and reads of
single records opened last, with the place of each page and the payload digest its frame
declares. All kept rows together hold at most about 64 MiB, and the ones unused for longest go
first. An answer in progress can hold the rows of one more segment. A later read of the segment
then reads only the frames of the pages it needs. Each frame must declare the payload digest that
was verified when the rows were read, and its payload must have that digest.

Kept rows serve only a file with the same inode, length and modification time. The rows of a file
modified less than a second before the read, and of a file that takes the whole read, are not
kept. Damage that leaves the modification time alone, such as a fault of the disk, is found in the
pages an answer needs. Elsewhere in the file it is found by the next read of the whole file, and
a search answered from kept rows does not report it.

A context read walks outward from the anchor's segment in each direction, one segment file at a
time. It opens the segments that a search of the same receipt interval opens, and uses and adds kept
rows as a search does. The anchor's segment is read once for both directions. Every record of a page
shares its source and receipt time, so the walk selects whole pages, decodes only those and copies
only the records it returns. Each direction reads at most the scope's scan budget of segment files,
archived ones included. Its memory is bounded by the largest segment file with its rows, one decoded
page and the returned records, and its reads by the budget, not by the size of the store.

The segment route's wire contract, including its at-least-once
acceptance, is in [Interfaces](interfaces.md#segment-receipt-read-back-and-context-schemas-75-and-76). The
default bounds in section 10 are provisional.
The store keeps a catalogue of its closed segments, with pins, archive marks and
retention (section 4). The closed and open segments are held to a byte budget: a flush past it is
refused as retryable pressure, and retention makes room before that.

## 2. Directory and lock

- A store owns one directory. The directory must exist. It holds segment files
  `<sequence>.gts`, the sequence as exactly 20 decimal digits, one lock file named
  `lock`, and the state file `state` of section 4. A save writes the temporary file
  `state.tmp` and renames it over `state`; `open` removes a `state.tmp` a crash left.
  `open` refuses a directory that holds any other entry, naming the entry, before it
  creates anything in it. A directory, or a file whose name is not exactly
  `<20 digits>.gts` or `<20 digits>.receipts` and is not `lock`, `state` or `state.tmp`, is
  another entry.
- `open` creates the lock file if it is missing and takes an exclusive, non-blocking
  lock on it. A second store on the same directory is refused with an error naming
  the directory. The store holds the lock until shutdown, which closes the segment
  and then releases the lock explicitly.
- `open` creates no segment file. The first flush creates the first segment, so a
  store that receives no record leaves only the lock file.

### 2.1 Receipt sidecar

Each segment may have a receipt sidecar `<sequence>.receipts` that records the identity of
each batch the segment holds. The segment's records are unchanged by it: they carry no
request identifier, digest or producer attempt, and no index is kept.

- **Layout.** The header is the 8 bytes `SPRRCPT1` and a `u32` little-endian version, now 1.
  An entry follows for each batch, appended in flush order: a `u32` little-endian body
  length, the body, and a check of 8 bytes, the first 8 bytes of the BLAKE3 hash of the body.
  The body holds, little-endian, the segment sequence, the receipt time in Unix
  milliseconds, the first and end ordinals of the batch (`u64` each), an attempt flag
  (`u8`; when 1, the 16-byte producer instance and the first and last producer sequence of
  the batch as `u64`), the request identifier (`u16` length and UTF-8 bytes), and the
  32-byte BLAKE3 digest of the batch's record bytes. A request identifier over 65535 bytes
  is not recorded.
- **Attempt.** Only the producer-stream intake path supplies an attempt. Every other path
  records none, and a lookup by attempt never matches it.
- **Known batches.** At open, the store reads the sidecar of the highest segment for the last
  batch of each producer instance (section 6). It leaves out an entry whose ordinals pass the
  records of the recovered segment, because a crash can cut records whose entry stays.
- **Advisory.** The segment is complete without its sidecar. A flush writes the entries of a
  request before the receipt is returned and issues no sync for them. A sidecar that cannot
  be created or written is reported in a warning and the request is still accepted. After a
  failed write the sidecar takes no further entry, because that write can leave part of an
  entry, and a reader stops there. The counters of section 9 count each batch whose receipt is left out. A
  missing sidecar, a header that is absent or of another version, and a torn final entry
  leave the segment readable. A reader keeps the entries before a torn or failing entry.
- **Life.** The sidecar is archived next to its segment, by the same partial, sync, rename
  and read-back steps, and its failure does not stop the segment's archive record. Retention
  removes the sidecar with its segment.
- **Lookup.** `find_receipts` finds the batches whose digest, request identifier or attempt
  matches, among those received in an optional window. Closed segments whose receipt range
  lies outside the window are not opened. When the archive directory is given, the sidecar of
  each archived segment that is no longer local is read, and the records of a match come from
  the archived copy. An archived segment without a sidecar is unread, whatever the window. The
  lookup ends with `CANCELLED` when its caller is gone. The answer counts the entries read and
  names the segments whose sidecar is missing or torn. A match returns with `complete` stating whether every part of the scope was read.
  A lookup that matches nothing while any part of its scope was unread refuses with
  `LOOKUP_INCOMPLETE`, naming the unread segments and whether the archive was read. The
  archive is part of the scope only when one is configured: with none configured, a miss
  over fully read local segments is a complete empty page; with one configured but not
  mounted, its archive is unread and a miss refuses. An identity is reported as absent only
  when the lookup is complete. Segments written before
  the receipt sidecars existed have no sidecar, so a lookup into them refuses.

## 3. Sequence allocation

A segment's sequence is the greater of the clock's reading in Unix milliseconds and
one more than the highest sequence the store has seen. The store has seen the
sequences in the directory at open and every sequence it has allocated, including
one whose create failed, so a failed attempt consumes its sequence. An increment that
would overflow `u64` is an error, not a wrap. Sequences therefore rise with creation
time, and the highest file is the open one. A clock that reads behind the highest
sequence still yields a higher sequence.

## 4. Recovery at open

- `open` checks the segment of the highest sequence with one frame of the file held at a
  time, and decodes its pages one at a time. It holds the rows of every page until the end, so
  the memory it takes follows the largest frame and the number of pages and records, and not
  the bytes of the pages. The page bound limits that memory: a segment holds at most one flush
  more than 65,536 pages. [Start time](deployment.md#start-time) gives measurements. Damage,
  other than a torn tail, goes to the segment reader, which holds the file and every page and
  names the damage. A cut record that itself holds a whole GTS frame goes to the segment reader
  too. A segment that the state file does not describe is read in the same way, and so is the
  file in the recovery of a torn tail. The highest
  segment is the one that was open when the last store stopped. The next flush
  creates a new segment of a higher sequence.
- The check verifies every link, commit and payload, also of a page that another page repeats
  and of a page without rows. It does not compare the shards of a parity frame with the frames
  they cover, and it does not check the spacing of commits and parity frames that the stream
  profile states.
- `open` reads each other segment only when the state file does not describe it (section
  4.1). A segment that the state file describes is not read at open.
- A segment that ends in a torn tail is recovered at open. The tail is a torn frame, a
  header prefix, a zero-filled tail (the bytes a filesystem leaves when its size grew
  before its data reached disk), or units whose envelope frame was never written. The
  recovery truncates the segment to its last whole page and to the commit that directly
  follows it, and syncs the file. A page is whole when the frame that carries its
  envelope is whole. The dropped bytes are not kept and nothing is written beside the
  segment.
- The recovery reports the bytes kept and dropped, the bytes after the last whole frame
  and the units dropped. A unit is the data of one page whose envelope was never
  written; the envelope carries the record count, so the count of units is a lower bound
  on the records lost, and the records in a cut frame are not counted.
- A frame before the cut that fails its payload, link, commit or unit-digest check
  refuses the recovery, and `open` fails with the file's path. The file is unchanged.
- A damaged length can make a frame claim the bytes behind it, which looks like a torn
  tail. A whole frame behind the place of the cut that links to the frame before it
  shows that damage, and `open` refuses the segment in the same way. Without such a
  frame the damage cannot be told from a torn tail, and the tail is dropped. A cut inside
  a stored record that itself holds linked GTS frames is refused too.
- The highest segment is recovered whether or not the state file describes it; its
  catalogued length becomes its length after the truncate. The record count of an entry whose
  durability is known is not lowered: a closed segment that holds fewer records is
  [damaged](#damaged-segments), and stays so after a restart. A segment that the state file
  describes and that is not the highest is not read at open, so its tail is not
  truncated. A failed close recorded at seal time does not truncate a tail; the segment
  is recovered only if it is the highest segment at a later open.
- `open` logs the records read from whole pages and the recovery's report. The
  unknown-durability counters are per process and are not persisted. A restart
  therefore does not count the records of receipts acknowledged before their sync that
  a power loss took. Section 5 defines the receipt contract: a receipt acknowledges the
  write, and durability follows the next sync.
- A segment the reader refuses for any other reason fails `open` with the reader's error
  and the file's path. The store neither removes nor rewrites it. A damaged segment is
  evidence, so it blocks intake until an operator moves it out of the directory.

### 4.1 Catalogue and state file

- The catalogue holds one entry for each closed segment: the file length, the record
  count, the least and greatest receipt time of its records, whether it is pinned,
  whether its durability is known, and its archive mark if any. The open segment has no
  entry.
- The state file `state` holds a header line, `sparrow-segment-state 2`, and then one
  line per entry of ten space-separated fields: `segment`, sequence, file length,
  records, least and greatest receipt time (`-` when there is no record), pin (`0` or
  `1`), durability (`0` when unknown, otherwise `1`), archive length and archive digest
  (`-` for both when absent). A state file with another header is refused. The file is saved
  at each close, pin, archive mark and deletion: the store writes `state.tmp`, syncs it,
  renames it over `state` and syncs the directory. A `state.tmp` left by a crash is
  removed at open.
- `open` refuses a state file it cannot parse, naming the file and the line. It drops an
  entry whose file is gone. It reads and records each closed segment that has no entry.
  Before it records a segment read at open, it syncs the segment's file. A sync that
  succeeds at open does not prove the bytes survived an earlier failed sync (section 4.1),
  so an entry recorded this way is durable only if its segment's own close did not fail.
  `open` is refused when that sync fails; the error names the file, and the segment stays
  in place.
- A close that fails is recorded from its segment file. When the close reports a failed
  sync, or covers fewer records than it wrote, the entry records unknown durability: the
  file is read but not synced, because a failed fsync leaves no later sync that
  establishes the segment's bytes. Such a segment counts in `catalog_bytes`, has no archive
  mark, and is never eligible for archive; retention never deletes it. The store has no
  operation that clears unknown durability.
- The unknown mark reaches the state file only through the save that follows the close. If
  that save fails, or the process stops before it, the next open cannot tell the segment
  from one whose close succeeded, and records it as durable. The failed save is logged.
  A close that reports another failure with every record covered is recorded as durable.
  Otherwise
  the file is synced before it is recorded; a segment whose sync fails is not recorded,
  and the next open reads it and syncs it again. A close that panics is not recorded; the
  next open reads it. A state save that fails is
  logged and the catalogue stays dirty: the next save retries it, and the next open reads
  any segment the state file misses. The writer keeps appending through a failed save.
- `pin` and `unpin` take a sequence of a closed segment. `record_archive_copy` records the
  length and digest of an archive copy that the caller has verified; the store does not
  verify the archive itself. The digest is one non-empty ASCII token without whitespace,
  and it is not `-`, which a state line reserves for an absent value. `record_archive_copy`
  refuses a segment of unknown durability.

### 4.2 Roll-set catalogue

The daemon keeps one [PF-rollset](https://github.com/Blackcat-Informatics/gmeow-gts/blob/main/docs/v2/PF-rollset.md)
file, `segments.rollset.gts`, in its data directory, outside the segment directory. It lists each
closed segment, local or archived, under the name `urn:sparrow:segment:<sequence>`:

| Property | Value |
| --- | --- |
| Receipt range | The least and greatest receipt time of its records, in Unix milliseconds |
| Source time range | The least and greatest source time, when every record has one |
| Records | Their number |
| Identity | The BLAKE3 digest of the whole file and the identifier of its last frame |

- The file is derived from the segments, and holds no fact that they do not. A file that is missing,
  cut or damaged is written again from them. The daemon reads it before it serves requests, so a listed
  segment that was lost while the daemon was stopped is known to be missing. A file that cannot be read
  does not stop the daemon: the failure is logged as a warning, the catalogue has no entries, and each
  cycle of the archive worker tries the file again. Until one reads it, a segment that only the
  catalogue lists is not known to be missing. The file can be deleted while the
  daemon is stopped. A daemon that does not know it does not read it.
- It names no location and no pin, and no deletion depends on it. The state file is the authority for both.
- The archive worker writes it after its copies, on its own thread. Intake never waits for it. An
  entry needs one read of the whole segment, and no page is decoded. One cycle reads at most 64 MiB of
  segments, or one segment when that is larger, so a long rebuild takes many cycles. A daemon without an archive
  keeps no catalogue; its segments are all local, and the state file has their receipt ranges.
- A segment with no record, or one that is not a whole segment of the writer, has no entry.

A read leaves a segment out by its entry only after the daemon has compared the file with the entry
since it started, and while the file still has the same length, inode and modification time. The comparison
covers the digest of the whole file and decodes no page, so a segment of any size is compared, and the
memory it takes is bounded by the file, not by its decoded graph. A segment without an entry, one that
is not compared yet, one whose file changed, and the open segment are read. A changed file is logged,
and is never left out. The other direction needs no comparison: an archived segment that the entry
places in the receipt interval is read
although its sequence does not suggest it, which finds records received while the clock was set back.

### 4.3 Retention

- `retain` deletes a closed segment whole when all of these hold: it is unpinned; it has
  an archive mark whose length equals the file's current length; and it is expired. A
  segment is expired when its least receipt time plus the retention (section 10) is
  not after the clock's reading. Its younger records go with it and are read from the archive.
  A segment with no record is expired.
- Before it deletes a file, `retain` looks for the copy in the archive directory by its name and
  length and digest. A segment whose copy is gone or differs from the verified copy stays and loses its archive mark, so
  the pass copies it again or reports the conflict. A segment whose copy cannot be read stays with its
  mark, the pass reports the failure, and the next oldest segment makes the room in its place. When
  the archive directory cannot be listed, `retain` fails and deletes nothing. It does not hold the catalogue lock while it looks, so a slow
  archive does not hold intake at a roll; a segment pinned in that time is kept.
- `retain` also makes room for intake. When the closed segments hold more than the byte budget
  less the file length of two full segments (section 10), it deletes the oldest unpinned archived
  segments, expired or not, until they do not. A small budget gives up at most a quarter in place
  of the two segments. One of the two is the open segment, and the other closes before the next
  pass. The records of a segment deleted this way are read from the archive.
- A segment without an archive mark is never deleted to make room. When such segments, or pinned
  ones, fill the budget, each flush is refused with the retryable `STORAGE_PRESSURE` until the
  archive has their copies and `retain` runs. The daemon warns before that
  ([Deployment](deployment.md#storage-warnings)).
- The segment store's own pin keeps a segment local until it is released; no daemon interface sets it. A
  read that has opened the file reads on from its descriptor. A listing or read that uses the archive and
  finds the file gone reads the archive copy. An unscoped `sourcesList` reads local segments only: a
  segment that retention deletes during its walk is left out.
- The [roll-set catalogue](#42-roll-set-catalogue) takes no part in retention. Its entries are derived and can be
  missing or not compared yet, so they decide only which files a read leaves out. What may be deleted
  comes from the state file and from the copy read in the archive.
- A segment of unknown durability has no archive mark, so it is never deleted.
- The highest catalogued segment is never deleted. Its sequence is the floor that keeps
  sequences from being reused after a restart (section 3), so the store keeps it until a
  higher segment closes.
- A deletion unlinks the file, syncs the directory, drops the entry and saves the state.
  A failure stops `retain`; the deletions made before it stay made, and the sequences
  deleted are logged with the failure.
- The bytes of a deleted segment return to the disk when its last descriptor closes. The
  sync thread holds the handle of the last rolled segment until the next segment is
  created (section 7), so those bytes return then rather than at the deletion.
- `catalog_bytes` is the sum of the file lengths of the catalogued closed segments. It
  excludes the open segment and a rolled segment whose close has not yet recorded it. It
  measures disk use. `held_bytes` gives the same sum, the part of it without an archive mark, the
  length of the open segment, the oldest receipt times and the two limits. It reads no file and never
  waits on the catalogue. A segment that closes is counted as open or as closed, never as both.

### 4.4 Archive copy

An archive pass runs `retain` first and after each recorded copy, so a full store gets room before
a long backlog is copied. It copies each closed segment whose archive copy is missing or no longer matches
its length. The copy is written as `<name>.partial` in the archive directory, synced, read back, and
checked against the length and BLAKE3 digest of the source. Only a partial that matches is renamed to
`<name>`; another is removed, the pass reports the failure, and the next pass copies the segment again.
After the rename the directory is synced and the copy is recorded with its length and digest. Retention
then deletes the local segment once it has expired or the store needs its room, and reads the
file under `<name>` whole before it does. An archive file that already holds the same bytes is adopted without a second copy.
An archive file with different bytes is a conflict: neither file is changed and the segment stays
local. A `.partial` file from an interrupted copy is overwritten by the next pass. A pass refuses
to run when the archive directory is not on its own mount, and then copies and deletes nothing.
A scratch-role daemon runs the pass into `segments/<store id>` under its archive directory.

### 4.5 Intake contracts

The tail of a file keeps one fact per file: how far it has read. The offset is stored beside
the tail's own state and is written only after the segment write that covers it. It is not part
of the segment format. A restart reads from the last written offset, so a line may be stored
again; a log store accepts that.

Each page carries its source label, and a search can filter on it. The label names the
receiving path: a syslog listener's source, a tail watch's source, a journal instance or an
SDK source. A record's host is the one its own bytes name, such as the syslog `HOSTNAME` or
the journal's `_HOSTNAME`. No other provenance is stored: no peer address, no peer
credentials, no producer or receiver position and no chain of custody.

A record is stamped with its receipt time at admission. The archive fence is not part of the
intake path, so a record is never refused or restamped for the archive's state.

A syslog packet is stored exactly as received and is not interpreted at admission, so a
segment acceptance adds nothing to a listener's interpretation failures. A listener's accepted
count equals the records it appended. A UDP datagram that is not accepted is counted in the
listener's kernel drops where the kernel reports them, or as lost at shutdown when the listener
stops with it read. A TCP frame cut by its sender is stored as the bytes that arrived and counted as a
framing failure.

## 5. Queue and appender

- `StoreAppender` is cloneable. `append` takes the owned batches of one request (a
  source, a format, the record bytes and the end offset of each record) and blocks
  until the flush that holds them is written and handed to the kernel. It returns the
  segment's sequence, the receipt time and the ordinal range of each batch, in the
  request's order. A request that holds no record writes nothing and creates no
  segment: its receipt has no sequence and empty ranges. A receipt acknowledges the
  write, not durability; durability follows the next sync.
- Each batch is checked by the segment writer's own input check before the request is
  queued, so a refused request fails only itself, with `INVALID_ARGUMENT` for
  inconsistent record ends and `RESOURCE_LIMIT`, not retryable, for a record over the
  record bound of the segment format. Each request refused for the record bound is
  counted once in `refused_over_limit`. A request never reaches a flush it could fail.
- The queue is bounded by the number of requests and by the bytes of their records. A
  full queue holds the caller for at most `admit_wait` (default 5 s). When the wait
  ends the request is refused with `RESOURCE_LIMIT`, which is retryable, and counted in
  `refused_overloaded`; none of its records is stored and the requests behind it keep
  their order. A request larger than the byte bound joins an empty queue.
  Requests are admitted in arrival order, so a smaller request does not pass a waiting
  larger one.
- Control messages between the threads are not held behind these bounds. The writer
  thread waits for the fsync of a rolled segment, described in section 7, and at
  shutdown.
- A request after shutdown returns `SHUTTING_DOWN`, which is retryable. A request
  that is queued when the writer thread stops for any reason receives an error.

## 6. Writer thread

- One thread owns the open `SegmentWriter`. It waits on the queue. The wait ends at
  the next request or at the open segment's age deadline, whichever is first, and the
  thread reads the clock again on every wake. A request that arrives is taken at once.
- The thread takes the oldest queued requests as one flush, up to a bound of records
  and bytes. One request larger than the flush bound is a flush of its own. It appends
  the flush's batches in the requests' order and answers each request.
- The thread keeps the source, range, digest and receipt of the last accepted batch of each
  producer instance, for at most 4,096 instances. Before it appends a flush it takes out each request
  that is one producer batch with the source and range of that batch. Equal bytes are answered with the
  kept receipt, and other bytes with `CONFLICT`. A repeat in the same flush as its first attempt shares
  the outcome of that attempt. When the close of a segment fails, the thread forgets the batches of
  that segment. [Interfaces](interfaces.md#segment-receipt-read-back-and-context-schemas-75-and-76)
  states the contract for a producer.
- The writer thread stamps the whole flush with the clock's reading as its receipt
  time. A reading past the last receipt time of the format, 9999-12-31T23:59:59.999Z,
  fails the requests of that flush with `STORAGE_FAILURE`, with the message that the
  clock reads past the format's limit. The segment stays open and is not aged by that
  reading. The next flush is stamped again.
- A segment's age runs from the receipt time of its first flush. A clock reading
  earlier than that is an age of zero. A segment with no record does not roll.
- Roll: when its records, its file length or its pages reach their bounds after a flush, or
  its age reaches its bound at any wake, the writer thread closes the segment itself. The
  next flush creates the next segment. The answers to a flush go out before the roll's
  fsync. The writer thread waits for that fsync before it takes the next request, so
  intake stops for its length; this cost is accepted only once the measured stall at a
  roll is on record. `roll_time` counts the time the writer thread spends closing each
  rolled segment.
- A segment whose counter would pass its range returns `Exhausted`. The store closes
  the segment and appends the flush to the next one. Any other refusal of a gathered
  flush breaks an invariant of the store: its requests receive the error and the
  segment stays open.
- Shutdown stops admission, appends what is queued, closes the segment, stops the sync
  thread, releases the lock and returns the final counters with the result of the
  close. The counters, with the count of records of unknown durability, are returned
  whether or not the close succeeds.

### 6.1 Live tail

`SegmentStore::subscribe(capacity)` returns a `Subscription` that receives each flush
the writer appends after the subscription exists, in ordinal order, with the bytes
accepted. The writer hands a flush to every live subscriber before it answers the
flush's requests; it never waits for a subscriber. Records are copied only while a
subscriber is present.

A subscriber holds at most `capacity` records, at least one, and 64 MiB of record bytes,
the default bound on the record bytes in the queue. When a flush would exceed
either, the subscriber drops its oldest flushes first. A flush larger than the whole
capacity or the byte bound drops everything held and itself. The records dropped since
the last delivery arrive as one `Delivery::Gap { dropped }` before the flushes that remain. Shutdown ends
every subscription after it has delivered what it holds. A dropped `Subscription`
stops being offered flushes. `Subscription::close` ends a subscription from another
thread at once: it discards what it holds, takes no more flushes and releases a thread
waiting in `recv`. `subscribe_counting` adds each record a subscription drops to a
caller's counter at the moment it is dropped, so the count includes records the
subscriber ends without taking as a gap.

The tail does not replay records from an earlier position. The `tailFollow` method
serves it over RPC (see the interfaces document): the daemon subscribes once per follow
with a bounded capacity, filters each flush on a thread of its own and hands the matching
records to the caller's callback. A callback that stalls leaves that thread waiting, so
the follow's subscription fills and drops; the publish path never waits on it.

## 7. Sync thread and roll close

- The sync thread owns the sync handle of the open segment. Every `sync_interval` (two
  seconds by default) it syncs the segment through the handle. On a roll, the writer
  thread hands it the next segment's handle when that segment is created, and the
  thread drops the old handle then. The old segment is closed by the writer thread through the segment's own file, so
  dropping the handle does not end the close.
- A sync that fails is reported to the writer thread as a failure of that segment. The
  sync thread makes no further fsync of that segment's file. A report about a segment
  that is not the open one is ignored: that segment has rolled and is closed or closing.
- The syncs of one segment, through the handle and in `close`, run one at a time;
  an append never waits for a sync.
- Recording a close writes the state file under the catalogue lock: the segment's fsync,
  then the state file's fsync, rename and directory sync. Retention holds that lock across
  its unlinks and their directory sync. The writer thread records each close itself, so a long save
  or retention holds intake at a roll.
- A close that reports a failed sync, or covers fewer records than it wrote, is recorded
  with unknown durability (section 4.1). It is never eligible for archive, however the
  close reports its records.
- The writer thread closes each rolled segment, in the order the segments were rolled.
  A writer holds an encoder that cannot move between threads, so the thread that built a
  writer closes it. Closing a segment syncs it and waits for any sync in flight on its
  handle. The writer thread waits for that fsync before it takes the next request. A
  rolled segment is not reported sealed, durable or eligible for archive until that
  close completes without a failure of its own fsync. A receipt-holder never observes a
  durability point beyond a rolled segment whose fsync is pending or failed.
- Shutdown closes the open segment on the writer thread, so the final close is
  synchronous.

## 8. Failures

- A failed write or encoding fails the open segment. The writer cuts the flush back
  out of the file. The requests of that flush receive `STORAGE_PRESSURE`, which is
  retryable. The writer thread closes the segment and logs the close report, then takes its next
  request. The next flush
  creates a new segment.
- A failed fsync of a rolled segment fails that segment and no request. The failure is
  counted and logged on the writer thread, as a failed sync, with the segment's records
  of unknown durability. It is not retried: the writer thread makes one close, and no fsync of that segment's file is made after it.
- A close that panics is caught. The segment is counted as a failed
  sync, all of its written records are counted as unknown durability, and the panic is
  logged. The writer thread continues with the next request.
- A failed sync fails the open segment and no request. On the report, the writer
  thread closes the segment before it takes another request. A flush that the failed
  segment refuses with the standing sync failure wrote nothing, so the writer thread
  appends it to the next segment, and its request succeeds. A flush moves once: a
  second refusal fails its requests with `STORAGE_PRESSURE`.
- The records of unknown durability of a closed segment are its written records less
  the records its close report covers, whichever failure the report names. The store
  adds them to a counter once, when the segment closes, and logs the sequence, the
  covered counts and that count. Receipts are not retracted.
- The failed-sync counter counts segments whose close report names a sync failure or
  covers fewer records than the segment wrote. An error the handle returns for a
  segment that already failed is not counted.
- A segment that cannot be created, or whose sync handle cannot be made, is not used.
  A file the attempt left is closed and stays as written. Each request of the waiting
  flush receives `STORAGE_PRESSURE`, retryable, and the next flush allocates a new
  sequence. A direct caller of `SegmentWriter` receives `STORAGE_FAILURE` for the same
  failures; see [Segment format, section 11](segment-format.md#11-errors).

## 9. Counters

`stats` returns a snapshot of: the requests, records and record bytes appended; the
flushes; the pages written; the most records in one flush; the segments closed before
shutdown by cause (records, bytes, pages, age, exhausted, failure); the roll time, which is
the time the writer thread spends closing rolled segments, as section 6 states; the syncs and their total time; the requests
refused for a record over the record bound; the segments
failed by a write or an encoding; the segments counted as failed syncs; the records
of unknown durability; and the batches whose receipt is not known to be in the sidecar of
their segment, with the segment, the receipt time and the cause of the latest one.

The daemon reports the last count as `Status.receiptFailures`. A batch without an identity,
or of a flush that holds no record, is not counted, because no receipt is due for it. A failed
write counts each batch in it, so the count is an upper bound. While it is above zero, a
complete miss of a lookup does not show that a batch is absent. The count starts at zero with
each start of the daemon, so a zero says nothing about the segments written before that start.

## 10. Clock and bounds

- The store reads time only from the `Clock` its caller supplies, in Unix
  milliseconds: for receipt times, sequences and segment age. Timed waits and the
  durations in the counters use the monotonic clock. A test supplies a clock it sets.
- Every bound must be positive. The defaults are provisional.

| Bound | Default |
| --- | --- |
| records in a segment | 4,194,304 |
| file length of a segment | 256 MiB |
| pages in a segment | 65,536 |
| age of a segment | 1 hour |
| retention of a closed segment after its least receipt time | 30 days |
| sync interval | 2 seconds |
| requests in the queue | 256 |
| record bytes in the queue | 64 MiB |
| wait for room in the queue | 5 s |
| records in a flush | 65,536 |
| record bytes in a flush | 16 MiB |
| record bytes one subscriber holds | 64 MiB |

## 11. What the store does not do

- It does not make a receipt wait for durability.
- It does not gather records of quiet sources across flushes. A flush takes what is
  queued, so a quiet source costs small pages. `store_bench` reports pages per record.
- It does not archive segments or verify an archive copy; the caller verifies a copy
  before it marks one. Its daemon paths are the scratch
  inline intake in section 1 and the `sequenceRead` method, which reads its segments.

## 12. Compatibility, migration and rollback

- Compatibility: the segments are the live segment format of
  [Segment format](segment-format.md), which is fixed. The store adds no stored
  format to the segments: its directory holds `<sequence>.gts`, the lock file `lock` and
  the state file `state`.
- Migration: none. Scratch segments are disposable and are not migrated.
- Rollback: remove the store module and delete the state file. An artifact row that names
  a segment location carries the `segment` member, which a binary before schema 76 rejects,
  so rolling back discards the scratch store with those rows. The segment writer and
  reader stay as they are.

</details>
