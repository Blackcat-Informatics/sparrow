<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Segment format

## Shard pages

The shard release writes one GTS v2 file per shard. Append complete log
records to pages grouped by provider, host and format. Allow different
timestamps within a page. Flush on byte, count or latency bounds. A large
admitted record occupies a page alone. Refuse an over-limit record explicitly
and count it. Never split a record across independently searched units.

| Layer | Contents |
| --- | --- |
| Record | Original bytes with unambiguous framing and compact per-record time offsets, clock basis and severity when available |
| Page | One GTS binary unit with complete records, compressed through GTS. One RDF subject identifies the page by store, shard and page ordinal. |
| Page metadata | Qualified unit digest, provider, host, format, first ordinal, count and inclusive extrema for receipt and effective event times |
| Shard | Ordered pages, commits, GTS closing index, verified bounds and stable identity |

Keep record payloads distinct from framing when matching. Preserve duplicate
occurrences even when two pages have the same digest. Identify a record by
store, shard and ordinal. Scope all page statements to their unique subjects
so the PurRDF segment set stays disjoint. Emit no shared vocabulary declarations
in each shard. Keep individual JSON fields and log text out of the RDF graph.

Use the GTS `string_index` frame on eligible clear units, covering the full
decoded unit. Limit access to the same audience as the logs. A missing filter
changes only the cost of [search](query-streaming.md#shard-search). Select
sizes and compression from the [replay](../PLAN.md#measurement-contract).

A shard cut at any byte by a crash recovers to its whole pages. `recover_pages`
verifies the file frame by frame, and through PurRDF's forward reader where that finds more
than one cut item at the end. It keeps every
page whose envelope frame is whole and ends its row group, and the commit that directly follows it. PurRDF splits a row group into `Quads` frames of at most 4,095 rows, so a frame of 4,095 rows ends its group only when a frame that is not a `Quads` frame follows it, and
truncates and syncs the file after them. It reports the bytes kept and dropped, the
units written whole whose envelope was cut, and the bytes after the last whole
frame. An envelope carries the record count of its page, so the records in a
dropped unit cannot be counted: the report states a lower bound of one record per
unit. A frame before the cut that fails its payload, link, commit or unit-digest
check refuses recovery and leaves the file unchanged. So does a whole frame behind
the place of the cut that links to the frame before it: a damaged length can claim
the frames that follow it.

The scratch format below describes the experimental writer in the current build.

---

## Current scratch format

<details>
<summary>Expand the reference for the current build</summary>

A live segment is one file of accepted records written through PurRDF as GTS v2.
`SegmentWriter` in `sparrow-core` appends flushes to one file and `read_segment`
returns the pages of one file's bytes. The [segment store](segment-store.md) is the
writer of its segments: it allocates their sequences, queues the requests, rolls and
syncs. This document is the contract of the stored format. The [glossary](glossary.md) defines the terms live segment, page, flush,
ordinal and envelope by reference to it. The archive's files are a different
format; see [Archive format](archive-format.md).

## 1. Status

The format is fixed. The envelope per page is the part that is costly to change
once data exists. Only a scratch-role daemon writes segments in this format, through
the segment store; a production daemon writes none. Nothing stored depends on the format
outside scratch segments. The only shared piece is the closed set of format
labels in `sparrow_core::format`, which the ingestion path parses through.

## 2. File

- One segment is one file named `<sequence>.gts`. The sequence is a `u64` the
  caller supplies, written as 20 decimal digits in the file name and in every page
  subject. The writer requires only that no file of that name exists. Uniqueness of
  sequences and their order belong to the caller.
- The writer is PurRDF's stream-profile writer, `SegmentWriter::new_live`: GTS v2,
  registry version 3, stream profile. It writes the segment header, the frames of
  each flush and a commit that ends each flush. PurRDF also writes a commit after
  every 200 non-commit frames and a parity frame after each 4 MiB span.
- The writer compresses frame payloads at zstd level 3, through PurRDF's
  `FrameCompression::level`. PurRDF stores a payload compressed only when it is at
  least 64 bytes and the compressed frame saves more than 16 bytes; parity frames and
  empty payloads are stored plain. Compression is a choice of the writer and not part
  of the file's contract: a reader reads a segment the same at any level or with none.
- The reader refuses a file whose stream-profile check fails. The check covers two
  things: more than 200 frames without a valid commit, and a due 4 MiB span without
  usable parity once a later ordinary frame follows it. A file cut before a cadence
  commit or a parity frame has no later frame that is owed one, so it reads as its
  prefix, including a cut at any byte inside a parity frame. A file with a later
  frame and the commit or the parity missing or damaged is refused. A search need not
  refuse a file for a missing commit or parity frame.
- Creating a segment writes the header to the file, syncs the file and then syncs
  the directory. A created segment is never an empty file.

## 3. Flush and row groups

A flush is the set of records one `append` call stores. The writer encodes the
whole flush in memory and writes it to the file with one write.

A flush is written as one or more row groups and ends with one commit. A row group
is the `Blob` frames of at most 372 whole pages followed by one fold that holds
exactly those pages' rows. A page has at most 11 rows: `digest`, `source`, `format`,
`receivedFrom`, `receivedTo`, `eventFrom`, `eventTo`, `first`, `records`, `lengths`
and `sourceTimes`. A fold therefore holds at most 372 x 11 = 4,092 rows, and PurRDF
writes it as one `Quads` frame. PurRDF starts a second `Quads` frame for a fold of
more than 4,095 rows. That is observed behaviour, measured on purrdf-gts 5.1.1 and
confirmed on 5.1.4 by the test that writes 372 pages of 11 rows as one frame and 373
as two; no constant in PurRDF states it. A file cut inside a flush therefore never
holds a page with some of its rows.

## 4. Page

A page is the concatenated exact bytes of whole records of one source and one
format, from one flush. Its records may differ in receipt time and event time. Its
blob has no media type.

- The page key is the source and the format. Records that share
  a key in a flush are laid out together, the keys in order of first appearance,
  each batch's records contiguous and in input order. A record's page is therefore
  not determined by the order of the batches in the flush.
- A page holds at least one record, at most 16,384 records and at most the page
  byte bound, 1,048,576 bytes. One record longer than the bound is a page of its
  own.
- Several pages may hold identical bytes and name one digest.

The page byte bound is 1,048,576 bytes. The bound sets the density of the stored
file: a JSON Lines export of 5,000 journald records writes 273.3 bytes per record
at 16,384 bytes and 149.7 bytes per record at 1,048,576 bytes. The writer stores each
page as one whole `Blob` frame, so a page is one GTS unit at any bound.

| Bound (bytes) | Pages | File bytes |
| --- | --- | --- |
| 16,384 | 411 | 1,366,615 |
| 65,536 | 100 | 984,640 |
| 262,144 | 25 | 813,497 |
| 1,048,576 | 7 | 748,435 |

A whole read decodes every page, so its cost follows the decoded text of the file and
does not depend on the bound; the smaller file is the gain. A search reads the file and its
rows and decodes the pages of the sources and the receipt interval it selects. The store keeps
the rows of the segments read last, in at most 64 MiB of memory. The next answer of the search,
and a read of single records, then read only the frames of the pages they need. [The segment store](segment-store.md#kept-rows) states
when kept rows serve a file. Within the selected pages a
substring search decodes every page until the `string_index` filter lets it read only
candidate units.

A flush shorter than the bound writes shorter pages, so the bound caps a page and
does not fill one. Canonical compaction stores a page longer than 16,384 bytes as
content-defined chunks. The compacted segment reads back to the same pages, but
no unit carries the digest of such a page.

## 5. Envelope

Each page has one subject, `urn:sparrow:page:<sequence>:<page>`, with the sequence
as 20 and the page as 10 decimal digits. Every row is a quad of the default graph
and every predicate is under `urn:sparrow:vocab:`.

| Predicate | Object | Presence |
| --- | --- | --- |
| `digest` | 32 octets, the unit digest of the page's blob | always |
| `source` | `xsd:string` literal, the source label | always |
| `format` | IRI `urn:sparrow:vocab:format:<label>` | always |
| `receivedFrom` | time value, millisecond precision, not before the epoch: the least receipt time of the page's records | always |
| `receivedTo` | time value of the same kind: the greatest receipt time, not before `receivedFrom` | always |
| `eventFrom` | time value of the same kind: the least source time of the page's records, rounded down to a millisecond | with `eventTo`, when at least one record has a source time |
| `eventTo` | time value of the same kind: the greatest source time, rounded down to a millisecond, not before `eventFrom` | with `eventFrom` |
| `first` | unsigned, the ordinal of the page's first record | always |
| `records` | unsigned, the number of records in the page, at least one | always |
| `lengths` | octets, the record lengths as unsigned little-endian base-128 integers | see section 6 |
| `sourceTimes` | octets, the source time of each record in page order as eight bytes, little-endian, two's complement: UTC nanoseconds since the Unix epoch, or `i64::MIN` for a record with none | with `eventFrom` and `eventTo` |

A source time is a record's own time, as the source stamped it. The writer refuses a
batch that holds a present source time before the epoch, with the typed `SourceTime`
error, and never stores such a time as absent. A caller with no valid time passes
`i64::MIN`, the absent value. The greatest present time is `i64::MAX` nanoseconds, in
the year 2262, inside the range of a time value. `eventFrom` and
`eventTo` are the least and greatest present source time of the page, each divided by
1,000,000 with the remainder dropped. The `sourceTimes` row has exactly eight bytes
per record, at least one source time in it is present, every present source time is
at least zero, and the extrema of the present values agree with `eventFrom` and
`eventTo`; a reader refuses a page whose row breaks one of these rules, or that has
the row without the event range. A page with no `sourceTimes` row, as every page
written before the row existed, has no source time for any of its records, whatever
event range it states.

## 6. Framing

A page of one record has no `lengths` row and its record is the whole blob. A page
of two or more records has no `lengths` row when every record ends in a line feed
and holds no other. Any other page of two or more records has a `lengths` row.

A reader decides from the rows alone, in this order:

1. With a `lengths` row, `records` is at least two, the value decodes to exactly
   `records` integers in shortest form with no bytes left over, and the integers
   sum to the length of the blob.
2. Without a `lengths` row and with `records` equal to one, the record is the blob.
3. Without a `lengths` row otherwise, the blob ends in a line feed and holds
   exactly `records` line feeds, and each record ends at one.

The reader enforces these rules and not the writer's page bounds of section 4.

## 7. Formats and bounds

- The format labels are `jsonl`, `log`, `json`, `markdown`, `opaque` and `syslog`.
  `sparrow_core::format::Format` is the closed type for them. A reader refuses a
  format IRI outside the set.
- A source label is 1 to 512 bytes.
- A record is at most 64 MiB. PurRDF's default read capacity admits 2^26 stored
  bytes in one frame, and the writer never stores a record its reader refuses. The
  bound is narrower than the 128 MiB atomic artifact bound of the present store.
- The receipt time is Unix milliseconds, from 0 to 253,402,300,799,999
  (9999-12-31T23:59:59.999Z), the last instant PurRDF's `xsd:dateTime` writer
  formats. The writer refuses a batch with a later receipt time. A time value is
  stored as seconds and nanoseconds, and a reader refuses a value finer than a
  millisecond.

## 8. Record identity

A record is identified by `(sequence, ordinal)`. The writer numbers pages from zero
in the order it writes them and records from zero in page order. The page number is
stored in the subject and the ordinal of a page's first record in `first`. Frame
order in the file carries no identity. Within a flush, ordinals follow the layout of
section 4, and receipt times need not rise with ordinals.

`append` returns, for each batch in input order, the range of ordinals its records
received.

## 9. Writer

- `append` takes one flush: an ordered list of batches, each a source, a format, a
  receipt time, bytes and the end offset of each record in the bytes. Record ends
  are non-decreasing and the last equals the length of the bytes. A batch may
  also give one source time per record in UTC nanoseconds since the Unix epoch, or
  `i64::MIN` for a record whose time is unknown; the count must equal the record
  count and each present time is at least zero. A batch with no
  bytes and no ends adds no record and receives an empty range. An empty flush
  writes nothing.
- An input that breaks these rules, the record bound, the source bound or the
  receipt-time range of section 7 is refused before any write. No ordinal is assigned and the writer stays usable.
- After a write error the writer is failed. It sets the file's length back to the
  length after the last complete flush, and every later `append` returns the first
  failure without writing. If the cut fails, a later read can return the failed
  flush; the error says so when the write failure is the first failure, and the
  cut's failure is logged when an earlier failure stands. A failure while PurRDF
  encodes a flush also fails the writer and leaves the file unchanged.
- `sync_handle` returns a handle over a duplicate of the file descriptor that syncs
  from another thread. The writer and the handle share the file length and record
  count of the complete flushes, and the length and count the last successful sync
  covered. A sync reads the written counts before it syncs and returns them as
  covered on success. The syncs of one segment, through any handle and in
  `close`, run one at a time: a sync waits for the one in flight, so the sync that
  receives a write-back error records it before another begins. An `append` does
  not wait for a sync.
- A failed sync is not a failed write. Nothing is cut back. Records written since
  the last successful sync were acknowledged with unknown durability, and the
  failure carries the covered counts and the count of those records. The failure
  fails the writer: the next `append` writes nothing and returns it, and so does
  the next sync, each with the count at that call. A later successful sync does
  not change the unknown durability: after one failed sync the covered counts
  never advance, also when a write failure stood first and is the failure
  returned.
- `close` syncs the file and returns the sequence, the record count, the page
  count, the file length and the least and greatest receipt time. Every successful
  `append` ends in a commit, so a segment with a flush ends at a valid commit, and a
  segment with none is the header alone with zero counts and no receipt times. A
  failed writer closes with its failure: after a write failure with the counts of
  the last complete flush, covered when the closing sync succeeds and no sync has
  failed, and after a sync failure with the written and the covered counts, never
  claiming the difference durable. A `sync_all` that fails in `close` on a
  healthy writer is a failed sync with the same report.
- The writer reports its record count and byte length so that a caller can decide
  to start a new segment.

## 10. Reader

- `read_segment` takes the bytes of a segment file and its sequence. It returns the
  pages in page-number order, each with its source, format, receipt time range,
  event time range if any, first ordinal, record count, records and the source time of
  each record (none for a record without one), the least and
  greatest receipt time, and the
  end of the file: PurRDF's end state, the trailing bytes and the number of blobs
  whose digest no returned page names.
- A reader finds a page's bytes by its digest and never by blob position, so it
  reads a segment compacted by PurRDF to the same pages and records. Records borrow
  from the supplied bytes in a live segment and are owned where PurRDF rebuilds or
  decompresses them.
- A reader returns every row group whose `Quads` frame is complete, committed or
  not. A file cut inside a flush returns the leading row groups of that flush and
  not the rest. Every returned page is whole. The records of a cut flush were never
  acknowledged.
- A file that is a proper prefix of the header the writer emits, the empty file
  included, is a segment whose creation was cut. It reads as no pages with all its
  bytes reported as trailing. Any other file shorter than the header is damaged.
- The reader names the page and the fact when it refuses: a row outside the
  envelope or not a default-graph quad; a page with a missing or repeated row; an
  object of the wrong kind or value; a `records` of zero; a digest with no blob; a
  framing rule of section 6 that does not hold; page numbers or ordinals that are
  not contiguous from zero; a page subject of another sequence.
- The reader also refuses what PurRDF reports: an end state of not read or
  undelimitable; an item refusal or a recovery refusal; any resynchronization or
  parity recovery; a count of left-out items other than zero for a file with no torn
  tail or other than one for a file with one; a read that is not generation 2 or
  holds more than one segment; a rebuild that is not verified; a frame failure; an
  opaque item; a failed profile check; an invalid commit.
- Before PurRDF reads a file, the reader strips the zero bytes at its end. The stripped
  run is reported as trailing bytes together with any torn bytes before it.

## 11. Errors

Segment failures convert to the crate's error with their retry semantics.

| Failure | Code |
| --- | --- |
| a failed write, sync or encoding, or an exhausted counter | `STORAGE_PRESSURE`, retryable: the store starts a new segment and the same request can succeed |
| a failed create or descriptor duplication | `STORAGE_FAILURE` from a direct caller of the writer; `STORAGE_PRESSURE`, retryable, from the store, which does not use the segment and answers the next request with a new sequence |
| a refused input | `INVALID_ARGUMENT` |
| a record over the bound | `RESOURCE_LIMIT` as an input bound, not retryable |
| a damaged or unreadable file | `EVIDENCE_UNAVAILABLE` |

A failed sync reports the number of acknowledged records of unknown durability,
counted when the failure is handed out, so a flush that completes after the sync
failed is included.

## 12. What the format does not carry

- Artifact boundaries: they survive only as the ranges `append` returns.
- Intake identity, the syslog receiver observation, and producer and tail
  positions.
- A receipt time per record: a record has the receipt range of its page. Host,
  severity and trace identifier are read from record bytes.
- The byte extent of each page in the file.
- A substring filter per page. The shard target places a GTS `string_index` frame
  over each clear page, as stated under [Shard pages](#shard-pages). The pinned
  PurRDF has the operations that write and probe one. The segment writer adds none, so a
  substring search decodes and scans every page.

A fact that belongs to a page and not to a record needs a new predicate and joins
the page key.

## 13. Compatibility, migration and rollback

- Compatibility: PurRDF GTS v2, stream profile. The writer emits registry version 3, which
  PurRDF emits from 5.1.3. The reader, the check at start and recovery accept a file of
  registry version 3 and one of version 1, which PurRDF emits up to 5.1.2. Recovery
  accepts no other header. A store can hold files of both versions, and an old file keeps its
  header.
- An image that is compiled with PurRDF 5.1.2 or earlier does not support version 3. Observed on
  an image with 5.1.2: it opens a store with whole files of version 3 and reads their records. When
  the newest file is cut inside a write, it refuses to start, because its recovery accepts the
  header of version 1 only. The refusal changes nothing in the file, and an image that supports
  version 3 recovers it.
- A file written before the `sourceTimes` predicate reads under the current reader with
  every source time absent. A reader built before the predicate refuses a file that has
  the row, by the rule of section 14.
- The reader does not check the page byte bound, so a file written at an earlier
  bound reads under the current reader.
- Migration: none. Scratch segments are disposable and are not migrated.
- Rollback: the way back to an image of the earlier header ends with the first segment of
  version 3, and the deploy scripts refuse it. The way back is a copy of the closed store, taken before the first start of the newer
  image. See "Rollback" in [Recovery](../deploy/RECOVERY.md#rollback).

## 14. Rule for change

A changed meaning takes a new predicate IRI. A reader refuses a predicate it does
not know.

</details>
