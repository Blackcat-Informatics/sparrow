<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Segment store

The segment store is a directory of live segments written by one writer thread.
`SegmentStore` in `sparrow-core` takes requests from any number of
`StoreAppender` handles through a bounded queue, appends them to the one open
segment with `SegmentWriter`, and rolls the segment on records, bytes or age. A sync
thread syncs the open segment on a timer, and a seal thread closes each rolled
segment. This document is the contract of the store. The stored format of each
segment is in [Segment format](segment-format.md); the [glossary](glossary.md)
defines the terms segment store, queue, sync thread, seal thread and sequence
allocation by reference to this document.

## 1. Status

The store is provisional until the stored format is agreed. It has no daemon
caller: only its tests and the `store_bench` example write through it, and no daemon
data is written in this format. The default bounds in section 10 are provisional.
Retention, pins, the catalogue and the disk budget are not part of the store.

## 2. Directory and lock

- A store owns one directory. The directory must exist. It holds segment files
  `<sequence>.gts`, the sequence as exactly 20 decimal digits, and one lock file
  named `lock`. `open` refuses a directory that holds any other entry, naming the
  entry, before it creates anything in it. A directory, or a file whose name is not
  exactly `<20 digits>.gts`, is another entry.
- `open` creates the lock file if it is missing and takes an exclusive, non-blocking
  lock on it. A second store on the same directory is refused with an error naming
  the directory. The store holds the lock until shutdown, which closes the segment
  and then releases the lock explicitly.
- `open` creates no segment file. The first flush creates the first segment, so a
  store that receives no record leaves only the lock file.

## 3. Sequence allocation

A segment's sequence is the greater of the clock's reading in Unix milliseconds and
one more than the highest sequence the store has seen. The store has seen the
sequences in the directory at open and every sequence it has allocated, including
one whose create failed, so a failed attempt consumes its sequence. An increment that
would overflow `u64` is an error, not a wrap. Sequences therefore rise with creation
time, and the highest file is the open one. A clock that reads behind the highest
sequence still yields a higher sequence.

## 4. Recovery at open

- `open` reads only the segment of the highest sequence, with the segment reader. It
  is the segment that was open when the last store stopped. It is left as written: a
  header prefix or a torn tail stays in place and is never appended to. The next
  flush creates a new segment of a higher sequence.
- Older segments are checked by name and sequence only; `open` does not read them. The
  store detects damage in them only when the archive verifies a segment, which the store
  does not yet do.
- A highest segment the reader refuses fails `open` with the reader's error and the
  file's path. The store neither removes nor rewrites it. A damaged segment is
  evidence, so it blocks intake until an operator moves it out of the directory.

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
  record bound of the segment format. A request never reaches a flush it could fail.
- The queue is bounded by the number of requests and by the bytes of their records. A
  full queue blocks the caller: that is the store's back pressure, and neither bound
  refuses a request. A request larger than the byte bound joins an empty queue.
  Requests are admitted in arrival order, so a smaller request does not pass a waiting
  larger one.
- Control messages between the threads are not held behind these bounds. The writer
  thread waits on the seal thread only at the bound of pending seals, described in
  section 7, and at shutdown.
- A request after shutdown returns `SHUTTING_DOWN`, which is retryable. A request
  that is queued when the writer thread stops for any reason receives an error.

## 6. Writer thread

- One thread owns the open `SegmentWriter`. It waits on the queue. The wait ends at
  the next request or at the open segment's age deadline, whichever is first, and the
  thread reads the clock again on every wake. A request that arrives is taken at once.
- The thread takes the oldest queued requests as one flush, up to a bound of records
  and bytes. One request larger than the flush bound is a flush of its own. It appends
  the flush's batches in the requests' order and answers each request.
- The writer thread stamps the whole flush with the clock's reading as its receipt
  time. A reading past the last receipt time of the format, 9999-12-31T23:59:59.999Z,
  fails the requests of that flush with `STORAGE_FAILURE`, with the message that the
  clock reads past the format's limit. The segment stays open and is not aged by that
  reading. The next flush is stamped again.
- A segment's age runs from the receipt time of its first flush. A clock reading
  earlier than that is an age of zero. A segment with no record does not roll.
- Roll: when its records or its file length reach their bounds after a flush, or its
  age reaches its bound at any wake, the writer thread hands the segment to the seal
  thread. A roll only hands over: the next flush creates the next segment. The answers
  to a flush go out before the roll's fsync. The writer thread waits only while
  `MAX_PENDING_SEALS` rolled segments await their seal; it then takes intake again.
  `roll_time` counts the time the seal thread spends closing each rolled segment, and
  the closes the writer thread runs itself when a segment cannot be handed over.
- A segment whose counter would pass its range returns `Exhausted`. The store closes
  the segment and appends the flush to the next one. Any other refusal of a gathered
  flush breaks an invariant of the store: its requests receive the error and the
  segment stays open.
- Shutdown stops admission, appends what is queued, closes the segment, stops the sync
  thread, releases the lock and returns the final counters with the result of the
  close. The counters, with the count of records of unknown durability, are returned
  whether or not the close succeeds.

## 7. Sync and seal threads

- The sync thread owns the sync handle of the open segment. Every `sync_interval` (two
  seconds by default) it syncs the segment through the handle. On a roll, the writer
  thread hands it the next segment's handle when that segment is created, and the
  thread drops the old handle then. The old segment may still await its seal; the seal
  closes it through the segment's own file, so dropping the handle does not end the seal.
- A sync that fails is reported to the writer thread as a failure of that segment. The
  sync thread makes no further fsync of that segment's file. A report about a segment
  that is not the open one is ignored: that segment has rolled and is awaiting or has
  completed its seal.
- The syncs of one segment, through the handle and in `close`, run one at a time;
  an append never waits for a sync.
- The seal thread closes each rolled segment, in the order the segments were rolled.
  Closing a segment syncs it and waits for any sync in flight on its handle. A rolled
  segment is not reported sealed, durable or eligible for archive until that close
  completes without a failure of its own fsync. A receipt-holder never observes a
  durability point beyond a rolled segment whose fsync is pending or failed.
- At most `MAX_PENDING_SEALS` (two) rolled segments await their seal. The writer thread
  waits before it hands over another, so intake is held at that bound and the queue's
  bounds apply behind it.
- Shutdown closes the open segment on the writer thread, so the final close is
  synchronous. Shutdown ends after the seal thread has sealed every rolled segment.

## 8. Failures

- A failed write or encoding fails the open segment. The writer cuts the flush back
  out of the file. The requests of that flush receive `STORAGE_PRESSURE`, which is
  retryable. The writer thread hands the segment to the seal thread and takes its next
  request; the seal thread closes the segment and logs the close report. The next flush
  creates a new segment.
- A failed fsync of a rolled segment, made by the seal thread, fails that segment and no
  request. The failure is counted and logged on the seal thread, as a failed sync, with
  the segment's records of unknown durability. It is not retried: the seal thread makes
  one close, and no fsync of that segment's file is made after it.
- A close that panics on the seal thread is caught. The segment is counted as a failed
  sync, all of its written records are counted as unknown durability, and the panic is
  logged. The seal thread continues with the next rolled segment.
- A failed sync fails the open segment and no request. On the report, the writer
  thread hands the segment to the seal thread before it takes another request. A flush that the failed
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
shutdown by cause (records, bytes, age, exhausted, failure); the roll time, which is
the time spent closing rolled segments, as section 6 states; the seal wait, which is the
time the writer thread spends in admission before it hands over a segment, including
the lock overhead when it does not wait; the syncs and their total time; the segments
failed by a write or an encoding; the segments counted as failed syncs; and the records
of unknown durability.

## 10. Clock and bounds

- The store reads time only from the `Clock` its caller supplies, in Unix
  milliseconds: for receipt times, sequences and segment age. Timed waits and the
  durations in the counters use the monotonic clock. A test supplies a clock it sets.
- Every bound must be positive. The defaults are provisional.

| Bound | Default |
| --- | --- |
| records in a segment | 4,194,304 |
| file length of a segment | 256 MiB |
| age of a segment | 1 hour |
| sync interval | 2 seconds |
| rolled segments awaiting their seal | 2 |
| requests in the queue | 256 |
| record bytes in the queue | 64 MiB |
| records in a flush | 65,536 |
| record bytes in a flush | 16 MiB |

## 11. What the store does not do

- It does not make a receipt wait for durability.
- It does not gather records of quiet sources across flushes. A flush takes what is
  queued, so a quiet source costs small pages. `store_bench` reports pages per record.
- It does not keep a catalogue, pins, retention or a disk budget, and it has no
  daemon, intake or wire path.

## 12. Compatibility, migration and rollback

- Compatibility: the segments are the live segment format of
  [Segment format](segment-format.md), which is provisional. The store adds no stored
  format: its files are `<sequence>.gts` and an empty lock file.
- Migration: none. No daemon data exists in this format.
- Rollback: remove the store module. No stored data depends on it, and the segment
  writer and reader stay as they are.
