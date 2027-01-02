<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Changelog

## Unreleased

### Added

- `deploy/check.sh` fails when `status` reports a failure of the archive, such as a share that is not
  mounted, and names its code, start and cause.

- The console of `sparrow-client` reports a local stream that accepts no bytes.
  `ConsoleWriter::flush_unless_blocked` and `ConsoleWriter::write_unless_blocked` wait for the worker and
  end when the stream stops accepting bytes, and `Console::stream_state` gives the time since then and the
  lines that wait.

- `deploy/source-list.py` saves the sources of a store before it is replaced, and names each one that has no
  record in the new store. A source that stopped sending at the replacement was not reported before.

### Changed

- `make install-bin` builds the kept images in the `image` Cargo profile, with thin link-time optimization and
  one codegen unit, whatever a host sets for its release builds.
- A segment closes at 65,536 pages, besides its limits on records, bytes and age, so that the start-up
  check of the newest segment holds a limited number of page rows. `StoreConfig::segment_pages` sets the
  limit, and `RollCounts::pages` counts the segments closed by it.
- The console of `sparrow-client` waits on two kinds of stream where it did not wait before. On a named
  pipe, or a pipe opened by a path such as `/dev/stderr`, a line waits for a free page even when the last
  page has room for it, so `flush` can wait for the reader up to one page earlier. On a pipe, socket or
  terminal that another process set to non-blocking mode, lines wait for room; they were lost with an
  error.
- The console no longer holds the lock of the process's stdout while it writes a line to a pipe, a socket
  or a terminal. A program that also prints directly can see such a line within its own locked output.

### Fixed

- `deploy/start.sh` and `deploy/restart.sh` refuse a configuration that the selected image does not accept,
  before they stop or install anything. An unknown key stopped a healthy daemon before, and the way back
  failed on the same file.
- `sparrowd --check-config` also refuses storage limits that no store opens with, and a configuration
  without an `[archive]` table. Both passed the check and failed the start. A daemon that waits for space
  and reads its limits again keeps the old ones when the new ones are impossible, and names the cause.
- The AppArmor profile lets the daemon read the block size of the store's disk, which RocksDB does at each
  start. `deploy/check.sh` reports AppArmor denials as not checked, and exits 2, when the kernel can have
  dropped audit lines since the start. It reported no denials then.
- The deploy scripts that take `--rev` accept the full commit of a kept image, not only the abbreviation in
  its name. A longer form that is not the image's commit in the repository is refused.
- The start-up check of the newest segment, and the recovery of its torn tail, hold one frame of the file
  at a time and the rows of its pages, and no longer the file and its decoded pages. For a segment of 267 MB
  with 804 pages the check raises the peak memory by 53 MB and not by 803 MB. With 152,504 pages it is
  525 MB and not 1,147 MB.
- A segment store keeps one copy of a producer batch that is sent again because its answer was lost. The
  repeat is answered with the segment receipt of the first acceptance. Other bytes under the same sequences
  are refused with `CONFLICT`. The store knows the last batch of each producer instance, also after a restart
  when that batch is in its newest segment.
- A synchronous flush of the `sparrow-client` console no longer hangs in a tokio task that writes and
  flushes many times without an `.await`.
- A `sources` listing of a segment store keeps the counts of each closed segment after its first read. A
  listing whose cursor was not followed in time no longer loses its work, and a listing after the first
  one reads only the open segment and the segments that closed since. The wait for a listing holds no
  reader slot and no operation permit, and no longer logs `operation permit held past 1 s`.
- `retention_metrics` answers for a segment store of any number of records. It takes one visit for each
  segment, not one for each record, and `payload_bytes` no longer bounds segment payload. An account waits
  up to 5 seconds for the closed segments that are not yet read, once after a start and again when a
  segment closes. If they are still not read, it is refused as not yet built, with a retryable
  `RESOURCE_LIMIT`; the progress is kept. A `sources` listing shares that read. A client of 0.7.1 or
  earlier refuses an account whose records, chunks or payload exceed its limits, so update the client
  with the daemon.
- A tail watch no longer stores the lines of a file twice when it looks at the file during an append. An
  append shows its new modification time before its new length, and the watch took that for an edit in
  place: it recorded `read_gap` and read the file again from offset 0. A change at an unchanged length
  now waits one second for growth before it is a `read_gap`, so an edit in place is declared about one
  second later. Lines that an earlier daemon stored twice stay in the store.

- `deploy/restart.sh` starts the image that ran before when the old daemon does not stop cleanly, when
  the image links cannot be switched, and when the image that `--rollback` selects does not come up.
  These cases left the service stopped or on the failed image. They exit with 3 when the old image
  serves again. An old image that does not serve in time stays under systemd and is no longer stopped.
  After the stop, Ctrl-C, a lost terminal and a closed output pipe no longer end the script. A restart of the image that already runs
  goes on after a stop that was not clean.

## 0.7.1 - 2026-12-31

### Changed

- This release carries the contents of 0.7.0 under a version that the release workflow can publish. The 0.7.0 tag run failed in its release tests before it published anything, so crates.io served 0.6.0 and no 0.7.0 crate was published. The code of the crate is the same as in 0.7.0.

## 0.7.0 - 2026-12-30

### Added

- A live tail resumes after a record the store holds. `TailQuery.after` takes the record's identity, and
  the follow delivers the matching records after it, `replayed`, and then the live ones, each once. A
  position that is not held is refused. `TailStarted.resumedAfter` repeats the position; an earlier daemon
  leaves it absent and starts at the live edge, so a client must check it.
- The `tail` command streams a live tail as JSON lines, and the MCP tool `records_tail` returns it in
  bounded windows. Both take the follow's filter and a position to resume after.
- `Status.segmentStore` reports what the segment store holds on its own disk against its limits: closed,
  open and unarchived bytes, the oldest receipt time, the oldest one without an archive copy, and the writes
  refused for space. Status read no figure for the lag of the archive.
- A roll-set catalogue of the closed segments, `segments.rollset.gts` in the data directory. A search by
  source time leaves out the segments it shows to hold nothing for it. It is derived: a
  damaged or missing one is written again, and an earlier daemon does not read it.
- `sourcesList` takes a receipt interval on a segment store: `sources --received-from --received-before`
  counts the records of each source in it, over local and archived segments, and names the segments it
  could not read. Its 2 MiB capture holds the sources of the interval only.

### Changed

- **Default of `sparrow-client`:** the tracing layer delivers events only. It delivered a record for each
  span creation, update, enter, exit, close and follows-from as well, about six for one HTTP request of an
  instrumented client. `TracingLayer::with_span_records()` turns them on, also for `console.layer()`. Events keep
  their span context. A producer that needs the span records must add the call; `Console::install` and
  `Console::install_auto` have no setting for it.
- The tracing layer of `sparrow-client` delivers an event inside a span that it did not capture, for example one that a
  filter hides from it or one created with a field over 4 KiB, with the context of the captured spans. It dropped the
  event.
- A record search, a context read and a source listing on a segment store go on past a segment that is
  damaged, short of its published record count or gone from the archive, and name it. A short segment
  was answered as complete, and one that did not parse failed the whole read. `ArchiveCoverage` gains `damaged` and
  `damagedTotal`, and `SourceListPage` gains the same two fields. A source listing
  with either set is partial and incomplete.
- The cursor of a record search on a segment store is bound to its scope and query and to the records held at
  the first page. A changed query is refused, a record accepted between two pages is in neither, and a
  cursor whose record is gone answers `RESULT_EXPIRED`. It was a bare record position, so a changed query
  continued from it without a word. A cursor from an earlier release is refused; repeat the search.
- `recordsContext` on a segment store reads the segments that retention deleted from their archived copies.
  It read local segments only and could step over a deleted one, and still called its answer exact.
  `archiveCoverage` names what was not read, and `stop` tells a spent budget from an archive gap.
- On a segment store whose archive cannot be read, `archiveCoverage` names the whole request as the gap of
  a search or a context, and `sourcesList` names no earlier end of what it did not read. The gap ended
  where the newest local segment begins. After the clock was set back, a deleted record could lie past
  that end, and an answer without it was called exact.
- Retention looks for the archive copy of a segment, by name, length and digest, before it deletes the local
  file. A segment whose copy is gone stays and is copied again. One whose copy differs from the verified
  copy stays and is reported as a conflict, and one whose copy cannot be read stays and is reported as a
  failure. It trusted the record of the copy.
- A copy gets the name of its segment in the archive only after it was read back under its `.partial` name and
  its length and digest match. It was renamed first, so a copy that did not verify could hold the name
  until it was removed.
- A segment expires when its oldest record does. It expired with its newest one, so a record could stay
  on the local disk for longer than the retention, by up to the time its segment was open.
- The example configuration has a `disk_budget` of 50,000,000,000 bytes. An installed
  `server.toml` keeps its own value.
- The example configuration and the deployment documents write the archive directory as the
  placeholder `/<archive-dir>`. `deploy/install.sh --archive DIR` puts the real one in a new `server.toml`.

### Fixed

- `retention_metrics` on a segment store reports the records, the oldest receipt time and the payload
  bytes of its segments, and an account of zero when it is empty. It read the database only and failed with
  `PROTOCOL_FAILURE`. A segment store over `max_visits` or `payload_bytes` is refused with
  `RESOURCE_LIMIT`, and the message names the segment store.
  A damaged, short or lost segment, and a catalogued segment that is not local while no archive can
  be read, give `STORAGE_FAILURE` and no account.

## 0.6.0 - 2026-12-28

### Added

- A query-only Unix socket for one group: `query_socket_path`, `query_socket_gid` and
  `max_query_connections`. Its members read the store without root, and every write and
  administrative operation is refused with `PERMISSION_DENIED`. The socket holds at most 16
  live tails open. `install.sh` creates the
  `sparrow-query` group and the socket's directory.
- A segment store keeps a receipt sidecar per segment that records, for each batch, its
  request identifier, the digest of its bytes and the producer attempt where the producer
  stream supplied one. `payloadLookup` on a segment store finds a batch by payload id,
  request identifier or attempt, in an optional receipt-time window, and returns its
  records. The query and page gain fields after the last existing ordinal; schema 77 is
  unchanged. The CLI `payload` takes `--request-id`, `--attempt`, `--from-ms` and
  `--to-ms`, and the MCP `payload_lookup` tool takes the same fields.
- `Status.refusals` counts the error answers of the daemon by operation, code and retryable flag since
  it started. The journal gets the new counts in one line, at most once a minute, and the rest at a stop.
  Status had a few totals, and no count for each operation.
- `Status.receiptFailures` counts the accepted batches whose receipt could not be written to the
  sidecar of their segment, and names the latest segment and the cause. `deploy/check.sh` fails
  while the count is above zero. Such a batch was only logged, or not reported at all, and a
  lookup could miss it.
- `tools/compare-source.py` compares the events of one source in a store with the console log its
  producer wrote, line by line for whole seconds, and exits 1 when they differ. With `--unit` it
  compares the entries of a system unit with the journal. It also searches for one of the events and
  checks that the newest one that is due is stored.
- `expected_store_id` in `server.toml` names the one store the daemon opens. A start with an empty
  `data_dir` or with another store is refused; it creates no store and changes no record. An earlier
  image refuses a configuration with this key.
- The daemon warns in its journal before storage pressure stops intake: when free space falls under
  twice `min_free_bytes`, when segments without an archive copy hold over half of the segment
  budget, and when retention makes no room in a full store, for example because the archive does not
  answer. It repeats a warning once an hour while it lasts, and reports its end.
- `deploy/activate-sources.sh` enables the producers of a group one after the other and waits for a
  record of each source in the store. It stops at the first source that has none, names it, and starts
  no later unit.

### Changed

- Sparrow uses thin-rust for BLAKE3, hexadecimal encoding and decoding,
  length framing, TCP secret buffers, and deterministic test data.
- The dependency lock updates Tokio to 1.55.1 and replaces yanked releases of Serde and
  `pin-project-lite`. The RocksDB build uses Zstandard 1.5.7.

- A new client gets its discovery from a daemon in which ordinary work holds every operation permit.
  Discovery waited for such a permit, so a client could time out before its first answer. It now has
  places of its own, as many as status has, and waits up to 3 seconds for one.
- `recordsSearch` on a segment store takes a field constraint without a path, which holds when any
  JSON value of the record equals it, and takes several constraints that must hold on one record. A
  request identifier in a producer event is now found by its exact value; its place in the event
  differs, and a path was required.
- An exact search for a decoded value decodes a record only when it holds the value, or an escape that
  can spell a character of it. Each record with a backslash was decoded, so a search over all sources
  took many times longer than one for the same value as `lexical`.
- `keysList`, `valuesSearch`, `textSearch`, `sparqlQuery`, `sparqlExplain` and `correlate` are refused
  with `UNSUPPORTED` on an instance with a segment store. They read the database, which holds none
  of its records, and answered as if no record matched.
- `recordsSearch`, `bytesRead` and `sequenceRead` read a segment that retention deleted from its
  archived copy. A search reports the archive as covered (`local+archive`), and an archive that cannot
  be read as a gap up to the newest local segment. It read no archive, and reported a gap only
  before a configured `segment_retention_floor_ms`.
- The answers of one search, and reads of single records, no longer read and check a whole segment
  file each time. The store keeps the rows of the segments read last, in at most 64 MiB, and reads
  only the frames of the pages an answer needs.
- Sparrow uses PurRDF 5.1.5, which fixes queries that merge graphs with FROM and retains EXISTS
  preparations through evaluation. From 5.1.3 a query that a ceiling
  stops comes back from PurRDF as an incomplete answer and no longer as an error. Sparrow gives it
  the same stopped form as before, never a complete one. A ceiling on intermediate cells can stop a
  UNION before its later arms start, and the partial answer of a stopped UNION can hold more rows.
- **Stored format:** new segment files have the GTS header of registry version 3, which PurRDF writes
  from 5.1.3. Sparrow reads, checks and recovers files of version 1 and of version 3. An image with
  PurRDF 5.1.2 or earlier does not support version 3: it refuses to start when a crash has cut the
  newest file. `start.sh` and `restart.sh` therefore refuse such an image once the store holds a
  file of version 3. Copy the closed store before the first start.
- A start checks the newest segment one page at a time and keeps no decoded page. For a segment of
  64 MB that holds 991 MB of text, the check takes 10 MB beyond the file itself instead of 1,000 MB,
  and 2.3 seconds instead of 1.3. It refuses the same damage and recovers the same torn tails.
- A start refuses a segment in which a damaged length looks like a cut end and whole frames follow.
  It took the damage for a cut and dropped the accepted records behind it, usually up to about 4 MiB
  of the file. The file now stays as it is, and the message names it.
  A cut segment with many zero bytes at its end is recovered; more than 4,096 of them could stop
  the start.
- A producer gives a batch more time after an attempt that timed out: twice the limit before, up to
  60 seconds. While the daemon's disk was slower than `rpc_timeout`, each attempt was stored and none was
  confirmed, so later events waited and a segment store took a copy with each attempt.
- `sparrow-ship-files` ships a new file that was given the inode of a deleted one from its first byte.
  Under the same name it skipped the bytes below the old checkpoint. The request identity of a chunk
  now carries the creation time of its file. The checkpoints are on disk
  before they replace the earlier ones, so a host crash no longer leaves an empty file that sends every
  kept file again.
- `sparrow-ship-files` goes on with the other files and sources when it cannot read one, and exits
  nonzero with the names of the sources that failed. It ended the pass there, so the sources after
  that one were not delivered until the cause was corrected. After a pass that stops at
  `max_pass_bytes`, the next one starts with the source that is due.
- A search of a segment store decodes only the pages of the sources and the receipt interval it
  selects, one at a time. On four segments that hold 3.8 GB of text its peak memory falls from
  about 1.7 GB to 157 MB, and a search for one source takes less than half the time. A search need
  not report damage in the bytes of a page it leaves out.
- A segment search that goes on from a cursor does not decode the pages before it. It decoded every
  selected page of the cursor's segment again: a walk of 28 answers over 648 pages decoded 3,433
  pages and now decodes 675.
- `bytesRead` of a segment record, `sequenceRead` and `payloadLookup` on a segment store decode only
  the pages that hold the records. They decoded the whole segment for each read. They need not
  report damage in the bytes of another page.
- A whole read of a segment holds each decoded page once. It held a second copy of every
  compressed page, so one 54 MB segment needed 1,976 MB of memory and now needs 1,095 MB.
- The console of `sparrow-client` starts a line of a redirected stderr with date and time in UTC,
  such as `2026-12-25T13:41:09Z`, in place of the time of day `13:41:09`. The further lines of a
  message are indented to match. A program that reads these lines by position must read the new
  form. A terminal keeps the time of day, and the record delivered to the store is unchanged.
  `Console::with_writers` without `color` writes the new form.
- The minimum supported Rust version is 1.101.0.
- `artifactsList` refuses with `UNSUPPORTED` on an instance with a segment store. It answered an
  empty page as complete, although the store held records.
- `deploy/restart.sh` waits until the ingest socket accepts a connection. When the new image does
  not come up, it goes back to the old image of the same schema and exits 3. A daemon that reports
  another store identity is stopped. A daemon that waits for free space, or that can still be
  upgrading the store to a higher schema, keeps running.
- `deploy/restart.sh` and `deploy/stop.sh` end with status 1 and name the state of the unit when
  `systemctl stop` fails. They ended with the status of `systemctl` and did not name the state.
- `deploy/check.sh` compares the installed image with the kept one and with the running process,
  and checks the mode, the group and a connection of the ingest socket.
- The census gate uses `cargo-raf-census` 0.10.1.
- `sparrow-client`: the default state directory is `XDG_STATE_HOME`, then `STATE_DIRECTORY`, then
  `$HOME/.local/state`. `HOME` came before `STATE_DIRECTORY`. A program that has both now keeps
  its spool, quarantine and import receipts in the unit's directory. `install_auto` delivers the
  spools of the same source that are still under the home, and removes them. Quarantined batches
  and the receipts of interrupted imports stay there.
- The examples of the user units keep spools, cursors and checkpoints in `/var/lib/sparrow-user/ACCOUNT`,
  outside the home directory. `deploy/README.md` gives the steps that move existing state. A unit
  installed without them reads its whole retained journal again.
- `sparrow-ship-files` waits up to five seconds at its end for the delivery of its own log. It
  ended before the confirmation, so its lines stayed in the spool and reached the store hours late.
- `deploy/install.sh` writes the access rule of `/run/sparrow-ingest` for the directory only. The rule
  was recursive, so each time the host applied its folder rules, the producer account lost write
  access to the running ingest socket. The installer also reads the access list of a running socket
  and refuses when the account cannot write to it.
- `recordsSearch` on a segment store does not read a closed segment whose receipt range misses
  the receipt interval of the query. It read such segments before.
- `recordsSearch`, `recordsContext` and `payloadLookup` on a segment store end when their caller
  disconnects or gives up. They ran to their end before and kept their reader place, so a few
  abandoned searches refused every other read with `RESOURCE_LIMIT`.
- `payloadLookup` names an archived segment whose receipt sidecar was not archived as unread, so a
  miss refuses with `LOOKUP_INCOMPLETE`. Such a segment was left out, and the miss read as complete.
- `sparrow-client`: a shutdown during the recovery of the spool no longer reports the client's own
  log line as a dropped event.
- `sparrow-journal` reads `forward_units`, the exact names of units to forward although
  `exclude_units` covers them. An older image refuses a configuration with this key.
- `sparrow-journal` skips an entry it cannot read or map, counts it as `unreadable` and logs its
  cursor and the reason once. Such an entry no longer ends the process, which met it again at
  each restart. A break in the export framing still ends it.
- `sparrow-client`: a producer that starts while the ingest socket is absent keeps its events in
  its spool and delivers them when the socket appears. The directory `/run/sparrow-ingest`
  selects this; on a host without it the producer stays local and writes no spool.
- `sparrow-client`: a producer's spool moves to the store that answers its socket when that store
  replaced its own. A batch of uncertain delivery is sent again there. Set `expected_store`
  to refuse another store. `Delivery::rebind` applies to disk-free delivery only.
- `sparrow-client`: adoption of the spools that exited processes left delivers a spool of a
  replaced store to the store that answers. It refused such a spool at every start before.
  With `install_auto`, `expected_store` applies to adopted spools too, and each start that finds
  such spools writes one stderr line with their number.
- `sparrow-client`: `Console::install` and `install_auto` log a spool recovery that ran before
  the console listened. Adoption and `spool-drain` no longer log a recovery for each spool.
  `RecoveryProgress` gains `replayed_events` and `duration`.
- `sparrow-client`: adoption removes the spool directory of a producer that exited before it wrote
  a `HEADER`. Every start named such a directory before, and none removed it.
- `sparrow-client`: adoption removes a delivered spool while it holds the spool's lock. A process
  that took the spool over in between could lose the records it wrote there.
- `sparrow-client` declares `SCHEMA_VERSION` 77. `RecordsResults.archiveCoverage` reports
  the origin of a segment-route answer, the daemon's retention floor and the receipt interval
  before the floor that no search covered. Version 0.5.0 declares 76; a client on 0.5.0 is
  refused by a daemon on 77.
- A segment-route `recordsSearch` that is cut at the limit returns the identity of the first
  record over it as the next cursor, and `bytesRead` reads a range of a record by its
  `segment:` artifact identity.
- On a segment store, status `live_records` includes the segment records and its counts are
  exact once seeded, and `sources` lists each source's segment records and bytes instead of
  refusing. No wire field changes.
- A full segment-route `recordsSearch` page with more matches reports `execution` `complete`,
  and `certainty` `exact` unless a gap or an unknown source time makes it incomplete. It was
  `limited` and `incomplete`. Its `eligible_records` is unknown. A caller that read `limited`
  as "more rows exist" uses `has_more` or the next cursor. No wire field changes.
- The agent's `records_search` output renders `archive_coverage`, and its ingest output renders
  `segment_receipt`. Both were on the wire and not printed. Consumers that read the JSON see two
  new keys; no wire field or schema version changes.

## 0.5.0 - unreleased

### Changed

- `sparrow-client` starts a spooled producer once the spool is locked and its
  checkpoint is read. A background task scans the unconfirmed backlog while the
  producer is `Recovering`; emits wait in a FIFO bounded by the spool byte budget
  and report `Emitted::Queued`. A failure in the scan or its checks changes nothing
  on disk and fails every emit with the cause. Recovery no longer reads confirmed segments.
  `send`, `send_with_token` and `offer_spooled` return `Emitted`,
  `Admission::Queued` carries an optional sequence, and `SendError` gains
  `RecoveryQueueFull` and `Failed`. Await `Delivery::ready` before reading
  `accepted_token`. `DeliveryStats::recovery` reports the scan's progress
  (`RecoveryProgress`: segments and bytes read of those it covers) without taking
  the spool's lock.

- `sparrow-client` declares `SCHEMA_VERSION` 76 and carries the scratch read-back
  (`payloadLookup` segment locations and `sequenceRead`). Version 0.4.0 declares 74;
  a client on 0.4.0 is refused by a daemon on 76.
- `tailFollow` (schema 76, method 59) follows the records a scratch instance accepts, with
  a filter on source, host, severity floor, text term and one JSON field equality. Records
  the follow loses to its bound arrive in-band as a gap, and `status.tailFollow` reports
  the cumulative loss.

## Unreleased

### Added

- `sparrow-core` delivers each appended flush to live-tail subscribers. A subscriber
  holds a bounded number of records, drops its oldest flushes when behind and receives
  the count of records it lost in order. Subscriptions end at shutdown.
- `sparrow-core` writes and reads live segments: GTS v2 stream-profile files that
  hold the exact bytes of accepted records in pages, with one envelope per page.
  A file cut at any byte reads back every page whose rows are complete. The
  [segment format](docs/segment-format.md) is fixed; only scratch-role intake writes it.
- `sparrow-core` has a segment store: a directory of live segments written by one
  thread behind a bounded queue, with sequence allocation, a lock, recovery of the
  highest segment at open, roll on records, bytes or age, a timed sync thread, and
  counters, including records of unknown durability after a failed sync. The
  `store_bench` example measures sustained paced append. A rolled segment is closed
  on a seal thread, so the writer thread does not wait for its fsync; at most two
  rolled segments await their seal before intake is held. The
  [segment store](docs/segment-store.md) has provisional bounds; only scratch-role
  intake uses it.
- `sparrow-core` store catalogue: closed segments carry their size, receipt
  range, pin and archive mark in a `state` file replaced atomically. Retention
  deletes an expired, archived, unpinned segment whole. The
  [segment store](docs/segment-store.md) describes the contract.

### Changed

- A writable daemon refuses to start without an `[archive]` table naming its archive
  destination. Without one, retention and pressure eviction delete nothing and the
  store fills its disk budget, after which every write is refused.
- A store fenced for archiving opens without an `[archive]` table, as query-only,
  `--no-intake` and `--private-intake` daemons open a copy, with archiving held:
  its watermark stays in force and only evidence the archive holds can retire.

### Fixed

- A segment store no longer stops intake at its budget while its segments have their archive
  copies. Retention deletes the oldest archived segments when the room of two full segments is not
  free. It began only above the budget, which a flush could not pass, so writes were
  refused until the oldest segment was 30 days old.
- The daemon's own warnings reach its journal. Only those of the storage library did, so a failed or
  unmounted segment archive was shown in `status` alone, and an operation that held its place for more
  than one second was not shown at all.
- A producer whose spool is on a slow disk sends a batch once. The time limit for an answer also
  covered the sync of the spool, so a sync longer than the limit made the batch leave and time out
  at once. The producer then sent it again, and a segment store held it twice.
- `tools/compare-source.py` compares an event once when the store holds it twice after a retry, and
  states the number of such events. It reported them as a difference and exited 1.
- An archive segment of many records no longer exhausts its read's byte ceiling and
  halves. Each dictionary term read is charged by its own length rather than the
  store's largest term, which had charged up to 64 KiB for every term. The source
  admission profile is now `sparrow-rdf-source-v5`.
- A prepare that halved its range starts later prepares from the cap it found until
  the watermark passes the range that failed, instead of halving the full selection
  again on every pass.

## 0.4.0 - 2026-12-06

Only `sparrow-client` moves to 0.4.0; the other workspace crates stay at 0.3.0.

### Changed

- The daemon names the deadline that closed a connection under its lease, and the
  client reports it as `LEASE_EXPIRED` (retryable) rather than a generic
  `RPC_FAILURE` disconnect.
- Bulk-import and file-part journal state is stored as PurRDF N-Quads. A journal
  written in the previous TOML format is converted on its first read, and its TOML
  file is removed.
- The producer SDK reads its configuration and any previous-format journal state
  through PurRDF's TOML model and no longer depends on the `toml` crate.

## 0.3.0 - 2026-12-05

All workspace crates move to 0.3.0. `sparrow-client` and `sparrow-limits` are the
published crates.

### Added

- Linux daemon, command-line client and stdio MCP adapter for ingesting and
  querying operational logs and artifacts.
- Exact-byte reads, structured record queries, ranked text search and governed
  SPARQL using PurRDF.
- Expiring pins, archive-gated retirement and offline GTS verification and
  extraction.
- Rust producer SDK with console output, durable spool replay, explicit lossy
  delivery and bulk imports. The SDK is available separately on crates.io.
- Systemd deployment examples and a local quickstart.
- User-unit host deployment: the descriptor-limit drop-in, the image switch that
  stops and restarts the shipper timer and can keep a copy of the closed store,
  the katamari journal spool and its unit, and an uninstall script.

### Changed

- Event-window record queries read every record whose event time is in the
  window within the scan budget. A walk that exhausts the budget returns the
  matches found so far as an incomplete page with a continuation cursor, and the
  next page resumes strictly after the last visited receipt.
- A direct staged syslog import above the 64 KiB packet limit is refused at
  begin, before any byte is staged, as a non-retryable input bound that names
  the consume-root remedy.
- `sparrow-archive list` and `verify` select segments by store and receipt range
  with `--store`, `--from` and `--until`. Damaged segments and binding refusals
  are reported whatever the selection, `verify` reports an intact duplicate
  segment separately from corruption, and it rejects a segment outside the
  directory of the store its root names.
- The archive reader keeps a derived payload index and looks up an archived
  artifact by its payload identity. Archive segments with inconsistent records
  or conflicting duplicates are refused with a named reason.
- Retention metrics walk owner manifests as a stream, so they answer on stores
  holding many ceiling-sized artifacts. Pins are admitted against the joint
  retirement capture budget.
- Unix RPC admission is separate from public admission and renews the lease of a
  progressing connection. The import journal registry admits up to 20 journals
  by opt-in setting, with private admission reserved.
- The daemon refuses a malformed record RDF manifest on store open and at
  retirement, clears orphan mirrors at the owner-graph writer fence, and
  validates store compatibility before it adds column families.
- Store conversion to no-copy-on-write is atomic and pre-copies the store before
  a restart. The daemon defers missing-tail reconciliation while free space is
  low and refuses a restart while the unit is transitioning.
- The system journal forwarder, the unit spool and the katamari journal spool
  deliver journal lines with the manager spool. The install guide for a unit
  spool verifies arrival by the store's exact source totals.
- The confined system unit can bind the optional ingest socket, and the server
  example documents its settings.

### Fixed

- A spooled record with a bad priority is kept, and each record is synced
  before its cursor moves.
- Consume claims flush on the blocking pool, completed files hash on the
  blocking pool, and a deadline names the phase it reached.
- The archive coordinator restarts after a worker exit and is joined when its
  worker is dropped.
- CHAP nonce randomness failures are reported, and daemon failures retry with
  bounded backoff.

### Dependencies

- PurRDF 5.1.0, `toml` 1.2, `capnp` 0.28.4, `hyper` 1.13 and `tokio-util` 0.7.20.
- The census gate uses `cargo-raf-census` 0.10.0.
