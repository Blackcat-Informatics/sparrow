<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Installing Sparrow on Linux

## Shard deployment

Use the [clean installation procedure](../MIGRATION.md) for the shard release.
Put all runtime writes outside home directories. Use dedicated local state
storage for active and sealed shards, catalogue state, producer spools,
shipper checkpoints, caches and temporary files. Isolate each service's
writable directories by identity. Send diagnostics to the system journal.
Keep secrets and configuration separate from disposable data.

Check mount identity, free space, permissions and the archive destination
before starting writers. Avoid writing to the underlying local mount point
when the NAS is absent. Exercise status on a fresh connection during intake
pressure. Alert on increasing spool age, refusals, gaps and unverified copies.
Use the [archive failure policy](archive-format.md#shard-retention).

The examples below configure the database release only. Do not use its
upgrade, recovery or file-consumption procedures for the reset.

### Installed account and unit

The installed daemon is the system unit `sparrow.service`, running as the
`sparrow` account (uid 943) under the AppArmor profile in
`deploy/apparmor/sparrow`. The ingest directory `/run/sparrow-ingest` is created by
`/etc/tmpfiles.d/sparrow-ingest.conf` with owner `sparrow` and group `sparrow-ingest`,
so the daemon's uid owns it as the [ingest socket](#ingest-only-group-socket) requires.
The account keeps runtime writes out of a home directory, as the
[shard deployment](#shard-deployment) rule requires.

A user unit (`~/.config/systemd/user/sparrow.service`) is a development daemon only.
It cannot own the system ingest directory and does not bind the ingest socket. It is
retired when the installed system unit takes over.

---

## Current binary reference

<details>
<summary>Expand the reference for the current build</summary>

The example deployment lives in [`deploy/`](../deploy/README.md): a system
unit, `sparrow.service`, running as the `sparrow` user, with its store and private socket under `/mnt/xfs-2/sparrow/store-live`,
its consume roots under `/mnt/xfs-2/sparrow/intake-live` and its configuration in
`/etc/sparrow`. `deploy/README.md` walks from a scratch clone to a running,
verified service, `deploy/RECOVERY.md` covers failures and rollback,
and `deploy/MANUAL.md` runs the daemon by hand. This document explains the
configuration and the behavior those procedures rely on.

## Kept images

Install the helper census with `make install-census`. Run the gate from the
checkout being qualified. Choose a new log under the canonical checkout's
`.stage/` and create its parent directory first.

```sh
tools/run-gate.sh /path/to/main/.stage/build-check.log -- make check
```

The runner takes the shared Cargo lock and logs the working directory, commit,
UTC time, command and output. Its final `EXIT=` line and its process status
both report the gate command's exit status.
Commit through the normal verification hook and run `make install-bin`.
It builds the daemon, CLI, recovery probe and role stamp through cargo, in the `image` profile
of `Cargo.toml` (the release profile with thin link-time optimization and one codegen unit), and copies them into `./bin` with
`cp --reflink=auto` under revision-qualified names:
`bin/sparrowd-schemaN-REV`, `bin/sparrow-schemaN-REV`,
`bin/sparrow-recovery-schemaN-REV` and `bin/sparrow-stamp-schemaN-REV` (the
offline role stamp), where `N` is the client schema version and
`REV` the short commit. It also copies the five native CBOR lexicons, with
their provenance manifest, notices and licenses, from the PurRDF revision the
lockfile resolves into `bin/lexicons-PURRDF_REV/`. It refuses an uncommitted
tree and never overwrites a kept name with other bytes. `./bin` is ignored by
Git, and a kept image survives the automatic cull of `target/`. The copy is a
reflink only when `target/` and the checkout share a filesystem; otherwise
`./bin` holds full copies (about the size of the images).
`deploy/install.sh` and `deploy/start.sh` install from `./bin` into
`/usr/local/libexec/sparrow` with `cp --reflink=auto`, so every deployed image
has a kept source copy, and never overwrite an executing image.

## Configuration

Configuration supplies the store/socket paths, disk budget, maintenance reserve,
operation ceilings and intake definitions. `deploy/config/server.toml.example`
is the deployment template; `config/development.toml.example` (store under
`/srv/sparrow-dev`) is an example for owned synthetic intake, not a production
configuration; copy it to the gitignored `config/development.toml` to use it. Copy the
lexicon bundle from `./bin` into a revision-qualified directory (install.sh
does this under `/usr/local/share/sparrow/`) and configure `text_lexicon_dir`
to that installed bundle; the daemon's native analyzer resolver verifies the
required artifact identities before serving. Runtime configuration must not
depend on an editable sibling checkout. Preserve an existing store's
configuration and catalog watch revisions during migration. Consume entries
seed only a missing catalog; typed watch administration controls later
changes. Never add production sample directories as destructive watches merely
because they were sample inputs.

Configure producer spools on local storage outside every consume root.
Each writer requires its own private directory (mode `0700`). Size
`spool_max_bytes` for the expected offline interval and retain free space for
metadata and checkpoint replacement. Resume with the same source and spool
directory. The SDK drains and removes confirmed segments automatically.
For an explicit drain, run the `sparrow-client` example
`producer ENDPOINT SOURCE lossless SPOOL_DIR 0 1 drain` after the previous
writer releases the directory. Inspect its final JSON progress and exit code.

Schema 74 rebuilds the derived source summaries in resumable pages. Opening
a store selects writer family 572 through 626 without a sealed receipt
watermark, or 627 through 681 with one. The first eligible sealed request
activates the watermark and advances the writer family within those ranges.
During the rebuild, source listings combine rebuilt rows with totals from the
remaining catalog entries. See [publication and durability](architecture.md#61-publication-and-durability).

The image schema guard refuses a previous daemon with a lower schema before
stopping the service. To use an older daemon after the format upgrade, restore
a compatible pre-upgrade store snapshot.

Upgrade the CLI with the daemon when the wire schema changes. Producers that
support `sparrow-producer/1` can connect across compatible schema versions.
Upgrade producers built before profile negotiation with the daemon. The live
store's writer format is independent of its wire schema. [Producer contract](interfaces.md#producer-contract-sparrow-producer1)

`instance_role` (`"production"` or `"scratch"`, optional) fixes the role of a
store when the daemon creates it, and `discover` and `status` report it as
`instanceRole` (`unspecified` for a store with no role). At startup a configured
role that differs from the stored one stops the daemon with a message naming both
values. A configured role on a store that has none also stops it; that message
names only the configured role and offers two remedies: remove the key, or stamp
the store as a separate administrative step (see [Stamp the role](#stamp-the-role)). The
role never changes after creation, and the daemon does not stamp an existing store.
Leave the key out of a configuration for a store that has no role row.

`expected_store_id` (an identity such as `status` reports in `store_id`, optional) names the one
store the daemon opens. A `data_dir` without a store then stops the start with `NOT_FOUND`, and
one that holds another store with `STORE_MISMATCH`. The daemon creates no store and changes no record
in either case, and it checks at every start, also after a boot or a failure. The service manager
tries the first case again, because a mount can still come up, and not the second (exit status 78). Without the key, an empty
`data_dir`, such as the directory below a missing mount, gives a new store that takes intake. For a
new installation, start once without the key, read the identity with `sparrow SOCK status`, add the
key and restart. An image built before the key exists refuses a configuration that has it, so remove
the key before a rollback to such an image.

`segment_store_path` (a directory, optional) names the segment store that a
daemon of any role appends its intake to instead of the database: the SDK, the journal
forwarders, the syslog listeners and the tail watches. The daemon creates the directory
(mode 0700) when it is absent; it holds the segment files beside the store's `lock` and `state`
files. Without the key the daemon takes intake through the database. The system unit's layout
is `/mnt/xfs-2/sparrow/store-live/segments`: the configuration template sets it, and it lies inside the store directory that the unit's `ReadWritePaths` and the
AppArmor profile grant.
`segment_retention_floor_ms` (an integer in Unix milliseconds, default 0, read only with
`segment_store_path`) is the receipt time before which segment records were retired to the
archive. A search that reads the archive ignores it. Without an archive to read, a search that
starts before it reports the interval before the floor as an unsearched gap.

#### Stamp the role

`bin/sparrow-stamp-schemaN-REV DATA_DIR production|scratch`, installed by
`make install-bin` beside the other images, writes the one `instance_role` row into
a stopped store that has none. It runs only with the daemon stopped: the daemon
holds the store's lock while it runs, so a running daemon makes the tool refuse
(`CONFLICT`). It opens the existing store without the daemon's open path, so no
format upgrade, fence or migration runs, and writes the single row with a synced
write. It writes nothing else and changes no format. It prints `store_id` and
`instance_role`, which the administrator records. It refuses, leaving the store
unchanged, a store that already has a role row (`CONFLICT`, naming it; a stored
role never changes), a store at a format this build does not know
(`UNSUPPORTED`; run it from the build that opens the store) and a directory that is
not a Sparrow store (`INVALID_ARGUMENT`).

After the stamp, start the daemon with the key set to the stamped word or absent;
`sparrow SOCK discover` reports the role. Running the tool against the live store is
a lifecycle act for the administrator; no procedure runs it unasked.

`deploy/test-instance.sh` writes `instance_role = "scratch"` into the scratch
configuration it generates, together with an ingest socket for senders, a disk
budget and a free-space floor sized for a test load, and the `archive` table for the
directory `SPARROW_TEST_ARCHIVE_DIR` names, which setup requires.
A scratch store created before roles existed has no role row, so the daemon
refuses to start on it; `test-instance.sh setup` detects it and asks for
`test-instance.sh purge` followed by a fresh `setup`. `deploy/README.md`,
"Test instance", gives the paths and teardown steps.

`max_concurrent_requests` admits simultaneous storage work, including intake
workers (1..64). `max_rpc_connections` admits private Unix RPC streams
(1..256, default 16). The group ingest socket has its own ceiling. An idle
capability holds a transport lease without consuming a storage permit. The
daemon takes a Unix connection slot before accepting a peer, so excess peers
wait in the kernel backlog until a slot frees. Public TCP uses an independent
acceptance path. It closes silent peers after 10 seconds. Positive reads renew
the 60-second idle lease, and every connection closes by 10 minutes after
admission. The daemon names the deadline that closed a connection to the peer
([RPC connection admission and leases](interfaces.md#rpc-connection-admission-and-leases)).
The idle deadline runs from the last byte the peer sent, so a query whose reply takes
longer than 60 seconds, such as a `records` walk with a large `--scan-budget`, ends in
that named close; a smaller budget or a narrower window keeps it within the lease.

An intake operation (ingest, events, imports,
flush, pins) that finds every storage permit taken waits for one, in
arrival order, for at most 3 seconds, then receives the retryable
`RESOURCE_LIMIT`. About a quarter of the permits (rounded up, none when there is
only one) are reserved: queries and status reads may hold the rest, so a query
storm cannot starve ingest, and a read beyond its share is refused at once. These
are separate finite resource budgets. Discovery takes no storage permit. It has places of its own,
and one more waits for one for at most 3 seconds. `status` reports each wait.

Identify the installed daemon without touching it. Resolve the `sparrowd` link
to its revision-qualified image name, compare `sha256sum` of that image with the
kept build copy of the same name in the build checkout's `./bin` (`make
install-bin` never overwrites a kept name with other bytes), and test the revision
against main with `git merge-base --is-ancestor REV main`. A revision that is not an ancestor of
main, or whose lease wording differs from `transport.rs`, does not have main's
behavior. An image changes only when an operator installs a later one.

`max_import_journals` defaults to 16. Set it to 20 to make four additional
slots available to private Unix, group ingest, CHAP and consume. Anonymous
TCP can start a journal while total occupancy is below 16. `status` reports
the limits and occupied slots under `import_journals`. Use the current writer
to drain the registry before rolling back to an older image.
[Import journal rollback](../deploy/RECOVERY.md#roll-back-expanded-import-journal-admission)

Sparrow has no configurable per-artifact byte limit. A large artifact ingests
through the staged import within `disk_budget` and `min_free_bytes`, up to one
fixed bound: an import above 8515420160 bytes (about 7.93 GiB) is refused before
upload with a non-retryable `INVALID_ARGUMENT` (advertised as
`Discovery.maxImportBytes`). That is the largest artifact whose catalog row one
expiry or eviction pass can read, and it is below what one atomic publication can
carry. A single document above
128 MiB is stored as consecutive raw records, so within the bound expiry and
eviction retire it in bounded passes. Pin rows and their members share a
separate retirement budget. Creating or extending a pin beyond that budget
returns `RESOURCE_LIMIT` with the current totals. Releasing a pin frees its
charge.

A consume watch splits an over-bound file into ordered parts when the daemon
advertises the required limits. The watch keeps the claim and names the
refusal in status if those limits are unavailable. The shipper may refuse an
over-bound non-line file before it reaches the watch.
[Part sets](interfaces.md#part-sets-for-consume-roots)

`min_free_bytes` (default 4 GiB) is a floor on free space in the filesystem
that holds `data_dir`. `disk_budget` bounds only the store's own bytes, while
other programs on the host can fill the same disk. A write that fails because
the disk is full latches durability uncertain, and writes are refused until the proof of
durability succeeds or the store is reopened. To avoid that, every write is checked first: below the floor it is refused with a
retryable `STORAGE_PRESSURE`, and buffered writes that were already accepted
are still synchronized. The daemon checks free space every second. Below the
floor it keeps accepting Unix, ingest and TCP connections, including syslog TCP
connections. Unix connection ceilings and transport deadlines still apply.
It answers every write with the retryable `STORAGE_PRESSURE` carrying the
`freeSpaceFloor` class, so a producer knows the floor is the cause and holds
(the Rust client keeps its batch and retries), and it serves reads, with the
disk a query stages limited to 32 MiB in total, within the free space above half the floor.
It claims no consumed files and runs only WAL synchronization; consume and tail
watches keep their files. A syslog TCP frame is held and its sender waits.
Syslog UDP datagrams that still arrive are read and queued by each UDP listener,
up to its `hold_bytes` (default 64 MiB; the sum over listeners at most 512 MiB), and
published in order when writes resume. Beyond that the reader stops and the kernel
buffer takes the arrivals, and the kernel counts the datagrams it drops. A crash
or forced kill loses the queue and kernel buffer without reporting those losses.
Size `hold_bytes` against
`MemoryHigh` and see `docs/interfaces.md` for what a clean stop counts.
Status reports `floorPause` counters (connections accepted, writes refused, reads
served while paused). The daemon logs a line when a pause begins, one a minute while
it lasts and one when it ends. A daemon-side file spool is not built; UDP is held in
the daemon's memory and then the kernel buffer only. At startup it waits for the maintenance
reserve plus the write-ahead log an unclean stop left (the open replays it) before opening the store, so a restart on a full disk does not use up the
unit's bounded restarts; below the floor alone it opens and serves reads. If a write
still fails with durability uncertain, for example because another program
filled the disk between checks, writes are refused with the retryable
`STORAGE_PRESSURE`. The maintenance worker leaves the store alone while free space is
below RocksDB's 32 MiB recovery buffer, proves durability once space has been adequate for
15 seconds, and clears the latch in place when the proof succeeds. If it still
cannot establish durability after 120 seconds of adequate space, the daemon
replaces the storage session in the same process. Writes and old RPC
capabilities are fenced during the transition. Watch for the named recovery
state and the matching store identity when it resumes.
[Session replacement](interfaces.md#daemon-teardown)

Each UDP syslog socket asks for an 8 MiB receive buffer. The kernel clamps the
request to `net.core.rmem_max` (stock 212992) and stores twice the result; the
unit cannot force more, so raise the sysctl on the host if status shows a small
grant. The unit sets `ProcSubset=pid`, which hides `/proc/sys`, so the daemon
cannot read `rmem_max`: status reports the granted size read back from the
socket. The daemon reads the socket's kernel drop count from
`/proc/self/net/udp`, which stays visible under that setting.

Public TCP requires `rpc_tcp_secret_file`. Generate a random secret with mode
0600, for example `sudo sh -c 'umask 077; head -c 32 /dev/urandom > /etc/sparrow/tcp.secret'`,
and do not use a passphrase: an observer of one CHAP exchange can test guesses
offline. The unit passes it to the daemon as a systemd credential, so
`rpc_tcp_secret_file` names `/run/credentials/sparrow.service/tcp.secret`.
Copy the same file privately to each remote agent host and pass it with
`sparrow --secret-file PATH tcp://ADDRESS:518 COMMAND`. A producer can use the
[producer operations](interfaces.md#producer-contract-sparrow-producer1) without
the shared secret. CHAP does not encrypt traffic or authenticate the server,
so restrict the listener to trusted networks.

Port 518 is below 1024. The unit grants `CAP_NET_BIND_SERVICE` as an ambient
capability and holds nothing else in its bounding set; no file capability is
set on any image, and copying an image therefore needs no `setcap`. The client
needs no capability.

The private Unix socket is `rpc.sock` directly inside `data_dir`. The daemon
sets `data_dir` to mode 0710 at start and the socket to 0660 each time it binds it (at
start, and again when the name was removed while it ran), so
members of the daemon's group can connect and cannot list or read the store;
store files stay owner-only under the unit's `UMask=0077`. Only the administrator and the shipper's user
belong to that group, for the CLI and administration. Producers ingest
through the ingest-only group socket below, not this socket.

### Storage warnings

The daemon writes a warning to its journal before storage pressure stops intake. It checks each
second, warns when a condition begins, repeats the warning once an hour while it lasts, and writes
one line when it ends.

| Condition | Warns | Ends | Writes are refused |
| --- | --- | --- | --- |
| Free space on the filesystem of `data_dir`, and on that of `segment_store_path` when it is another one | under twice `min_free_bytes` | at two and a half times `min_free_bytes` | under `min_free_bytes` |
| Closed segments without an archive copy | over half of the segment budget | at three eighths of it | when the segments fill the budget |
| Closed segments hold more than an archive pass leaves | after ten minutes | when a pass made room | when the segments fill the budget |

The segment budget is `disk_budget` less `maintenance_reserve`. With the configuration in
`deploy/config/server.toml.example` the first warning comes under 8 GiB of free space and the second
over 24.9 GB of segments without a copy. While writes are refused because of the free space of
`data_dir`, the lines of that pause replace the first warning for it. The thresholds have no configuration key.

Archived segments do not fill the budget. Retention deletes the oldest of them when less than the
size of two full segments, 512 MiB, is free in it. Only a segment with a verified archive copy is
deleted, and only after the pass has seen that copy at its name, length and digest again. When no segment has its copy, nothing can be deleted, and the daemon refuses writes with the
retryable `STORAGE_PRESSURE` when the budget is full. The second warning names that case.

While the archive is not mounted, a pass copies and deletes nothing, also no segment that has its
copy. A store that is at its budget then has room for at most 512 MiB. An archive that does not
answer has the same effect. The third warning names both cases after ten minutes. When that time
starts, the room can be down to 256 MiB, so a store that takes 256 MiB in ten minutes can refuse
writes first. With a `check_secs` of ten minutes or more, the warning also comes between two
healthy passes. The journal also has a warning for each
pass that ends with a refusal or a failure of the archive, and `status` names the last one. A pass that
waits for an archive that does not answer has no such line.

To recover, restore the archive or free space on the named filesystem. Intake goes on by itself.

### Syslog TCP listener install steps

A `[[syslog]]` listener with `transport = "tcp"` keeps the frames it holds at a stop in
`/mnt/xfs-2/sparrow/syslog-spill`, beside the store: a frame the store still refuses for pressure when the
daemon stops is written there and published at the next start (`docs/interfaces.md`, syslog TCP).
The shipped unit, profile and tmpfiles entry do not grant that directory, so the host needs these
steps before the first such listener is configured, and the daemon refuses to start with an error
naming the directory when it cannot write there:

1. Add `d /mnt/xfs-2/sparrow/syslog-spill 0700 sparrow sparrow -` to `/etc/tmpfiles.d/sparrow.conf` and run
   `systemd-tmpfiles --create sparrow.conf`.
2. Add `/mnt/xfs-2/sparrow/syslog-spill` to the unit's `ReadWritePaths=` and run `systemctl daemon-reload`.
3. Add `/mnt/xfs-2/sparrow/syslog-spill/ rw,` and `/mnt/xfs-2/sparrow/syslog-spill/** rwk,` to
   `/etc/apparmor.d/sparrow` and reload the profile with `apparmor_parser -r`.
4. Restart the daemon on the new unit.

These write permissions are required only for TCP listeners. Startup still scans
the spill directory even when no syslog listener is configured. If it names a
file without a matching TCP listener, restore that listener to replay the file
or move the file out of the spill directory by hand.

### Ingest-only group socket

Daemons that run as other accounts log into Sparrow through a second Unix
socket. It admits the [producer operations](interfaces.md#producer-contract-sparrow-producer1)
and refuses read and administrative operations with `PERMISSION_DENIED`.
Sparrow records the caller's uid, gid and pid on every accepted artifact
and record, using the kernel's connection credentials (`SO_PEERCRED`).

1. Create the group and add each producer account to it:

   ```bash
   sudo groupadd --system sparrow-ingest
   sudo usermod -aG sparrow-ingest PRODUCER_ACCOUNT
   ```

2. Install the tmpfiles entry, which creates `/run/sparrow-ingest` owned by the
   daemon's account, group `sparrow-ingest`, mode 2750, at every boot:

   ```bash
   sudo install -m 0644 packaging/tmpfiles/sparrow-ingest.conf /etc/tmpfiles.d/
   sudo systemd-tmpfiles --create /etc/tmpfiles.d/sparrow-ingest.conf
   ```

   Edit the owner in the entry if the daemon runs as another account.

3. Set the three keys above the first table in `server.toml` and restart:

   ```toml
   ingest_socket_path = "/run/sparrow-ingest/ingest.sock"
   ingest_socket_gid = 1001         # getent group sparrow-ingest | cut -d: -f3
   max_ingest_connections = 16      # optional; 1..256, default 16
   ```

The socket's directory must be outside `data_dir`. At startup the daemon
refuses to start unless that directory is a real directory, not a symbolic
link, owned by the daemon's uid, with group `ingest_socket_gid` and mode exactly
2750. After binding, the socket must have that group, inherited from the setgid
directory, and the daemon sets mode 0660; a mismatch also stops startup. The
daemon's own account does not need to be in the group: it owns the directory,
and the setgid bit, not its membership, gives the socket the group.

The shipped system unit grants write access to `/run/sparrow-ingest` when
the tmpfiles entry creates it. The AppArmor profile allows only
`/run/sparrow-ingest/ingest.sock` in that directory. Configure a corresponding
unit drop-in and profile rule if using another socket path.

`max_ingest_connections` is a ceiling separate from `max_rpc_connections`, so
producers cannot use up the connections the CLI and MCP need. Over it, a
producer connection waits in the kernel backlog until a slot frees and is not
reset. A connection whose credentials the kernel cannot report is refused and
logged. `status` lists the socket's path, group, ceiling, active connections,
refused connections, ceiling waits and lease expiries. An import is bound
to the account that began it; another account's attempt to continue it is
refused with `PERMISSION_DENIED`. A query-only daemon refuses
`ingest_socket_path`.

### Query-only group socket

An account that investigates logs reads the store through a third Unix socket,
without root and without a secret. The socket serves every read of the private
socket: record search, context, `sources`, `status` and live tail. It refuses
each write and administrative operation with `PERMISSION_DENIED`. Its members
read every record in the store, whatever its source. `importGet` names no
producer class here, so it is refused for a source that a `[[source_bindings]]`
rule covers.

1. `deploy/install.sh` creates the group `sparrow-query` and the directory
   `/run/sparrow-query`, owned by `sparrow` with mode 2750. Add each account:

   ```bash
   sudo usermod -aG sparrow-query ACCOUNT
   ```

   The account logs in again for the membership to apply.

2. Set the keys above the first table in `server.toml` and restart:

   ```toml
   query_socket_path = "/run/sparrow-query/query.sock"
   query_socket_gid = 1002          # getent group sparrow-query | cut -d: -f3
   max_query_connections = 16       # optional; 1..256, default 16
   ```

3. Query the store as that account:

   ```bash
   sparrow /run/sparrow-query/query.sock records --text "connection refused"
   ```

The directory and the socket obey the rules of the ingest socket, with
`query_socket_gid`. The two sockets have different paths. The daemon journals
the socket, its group and its ceiling at start; `status` does not list them.
`max_query_connections` is a ceiling separate from those of the other sockets.
Reads on this socket share `max_concurrent_requests` with every other
operation. A query-only daemon and a no-intake daemon accept
`query_socket_path`.

The socket holds at most 16 live tails open over all its connections, and refuses
the next with a retryable `RESOURCE_LIMIT`.

An image without this socket refuses a configuration that names its keys.
Remove the three keys before rolling back to such an image.

Validate the unit files, and their security exposure, without loading them.
Before `install.sh` has run, `verify` reports that
`/usr/local/libexec/sparrow/sparrowd` is missing; that line is expected, and
only the exposure score is meaningful then:

```bash
systemd-analyze verify deploy/systemd/sparrow.service
systemd-analyze security --offline=yes deploy/systemd/sparrow.service
```

For a migration, capture the current typed status, image identity, unit and
configuration, and follow `deploy/README.md`, "Moving a running service". Stop
the old Sparrow unit through its SIGINT shutdown path and verify it is
terminal, with its Unix socket removed. Never open two owners on one store.
Verify store identity, schema/format, retained counts, watches, byte reads and
saved mutation retries over Unix and TCP after adoption. Stop the new unit
before reverting an image/configuration; reverting a binary alone cannot undo a
store-format upgrade.

## Producer source bindings

Use `[[source_bindings]]` in `server.toml` to restrict which RPC producers
can write a source. Use `prefix = true` for a literal prefix. The daemon
refuses overlapping selectors and empty permission lists at startup.
A single rule can allow multiple caller classes.

```toml
[[source_bindings]]
source = "worker."
prefix = true
allow = [
    { class = "private-unix", uid = 1000 },
    { class = "ingest-socket", uid = 1001 },
]

[[source_bindings]]
source = "remote"
allow = [{ class = "chap" }]
```

The Unix classes use the connecting account's kernel-reported UID.
`chap` grants the source to authenticated TCP sessions and
`anonymous-tcp` grants it to TCP peers using the anonymous capability.
Unbound sources keep their endpoint's ordinary access. See
[producer source admission](interfaces.md#producer-source-admission).

## Comparing a source with its log

A producer that logs through `sparrow-client` and also writes a console log holds the same events
twice. `tools/compare-source.py` shows whether the store holds what the producer wrote:

```sh
python3 -I tools/compare-source.py --cli "sudo /usr/local/bin/sparrow" \
    --socket /var/lib/sparrow/rpc.sock --source worker.log \
    --log /path/to/worker.log --from 2026-01-02T03:04:05Z --max-events 40
```

It reads the events received from `--from` on, byte for byte, renders each as the client writes it
to the console and compares both sides for whole seconds. The window lasts `--minutes`, by default
ten. The command writes nothing to the store.

An event must reach the store within `--delay` minutes, by default two, and the command runs only
when this time after the window has passed. After an outage of the store, give the time that the
delivery from the spool can take: a later event shows as missing from the store.

Each event costs one read of its segment file, so the command reads at most `--max-events`. When
the store holds more, the comparison ends `--delay` minutes before the receipt of the last event read.
The output names the seconds compared, the counts of both sides and the lines that only one side
holds. For each producer process it gives the range of client sequence numbers read and how many
are missing between.

A producer sends a batch again when the answer to it is uncertain. A segment store answers the
repeat of a batch it holds as an acceptance, with the first receipt, and stores no second copy; the
[interfaces](interfaces.md#segment-receipt-read-back-and-context-schemas-75-and-76) list the cases in
which a repeat is stored again. An earlier `sparrow-client` also sends a batch again when its own disk
takes longer than its `rpc_timeout_ms` to seal the batch, and its repeat is stored under the same rules. The command compares such an event once and states how many events
were stored again. A repeat has the producer process, the sequence number and the content of the first
copy; it is not a difference.

A log line starts with date and time in UTC. A line of an earlier `sparrow-client` starts
with the time of day only, and one file can hold both forms. The command takes the date of such a
line from the next event line, or from the last write to the file, so give it the file the producer
writes and not a later copy. The time from the line to that one must be less than 23 hours 59
minutes. At most the last 64 MiB are read, and they must start before the window.

Lines that do not have the form of an event line, such as printed text or lines of other writers,
are counted and not compared. The command exits 0 when both sides hold the
same event lines, at least one, and the two checks below pass. It exits 1 when any of this fails, and
2 when it cannot compare.

For the entries of a system unit, give `--unit` in place of `--log`, and the source of the journal
forwarder:

```sh
python3 -I tools/compare-source.py --cli "sudo /usr/local/bin/sparrow" \
    --socket /var/lib/sparrow/rpc.sock --source journal.system \
    --unit worker.service --from 2026-01-02T03:04:05Z --max-events 1000
```

The command compares the entries whose field `_SYSTEMD_UNIT` is that unit, by the cursor and the
message of the journal. An entry of another unit that quotes the name does not count. The account
that runs the command must be able to read the system journal. The output holds no message text.

These entries make the command exit 1, because the store does not hold them as the journal does: one
whose message the forwarder shortened, one with more than one `MESSAGE` field, and one the forwarder
leaves out, such as an entry of an excluded unit or one that is too large. The output counts the
shortened ones.

Two checks follow each comparison. The command searches for the text of one compared event, and the
event must be found with the same bytes. The store must hold an event as new as the newest one in the
log that is at least `--delay` minutes old.

## Recovery qualification

For isolated recovery qualification, work on a disposable copy of a store, made while its
daemon is stopped, in a separate empty directory, and copy the deployment configuration with
`data_dir` and `socket_path` changed to that directory. Keep the source immutable. The recovery
example uses the existing configuration/store readers directly, without starting
listeners, maintenance or saved watch workers:

```bash
bin/sparrow-recovery-schemaN-REV restored.toml EXPECTED_STORE RFC3339 EVIDENCE_ID...
```

`make install-bin` keeps the probe in `./bin`; without it, build it with
`cargo build --locked --release -p sparrow-server --example recovery` and run
`target/release/examples/recovery` instead.

Supply explicit artifact, record or finished file-generation IDs from captured
discovery pages, following every continuation. The example admits at most 1024
distinct targets and 1 GiB of aggregate reads, with 1 MiB byte calls. It checks
store identity, retained/complete-byte eligibility and native byte integrity;
streams native BLAKE3 over each target; compares full artifacts with their
catalog payload identity; and reports existing native RDF inspection for records.
Compare target bytes/hashes and RDF inspection with independently captured
evidence. The output is one native JSON report after all checks; a failure has
nonzero exit status and no successful stdout prefix. Missing dependencies,
unfinished generations and expired evidence are failures, not skipped targets.

This is a selected-evidence recovery probe, not a whole-engine integrity scrub or
a query-performance qualification. Its target report defines its coverage. A
missing blob may not affect a small inline target, so include all required
evidence when qualifying a copy. Opening a store can perform required format
upgrades; always work on a disposable copy. A live store is protected
by the existing single-owner database lock. The example never activates its
saved source paths, even when the copied watch catalog names original roots.

## Unit behavior

The unit uses SIGINT because the daemon implements worker drain and WAL fencing
on that signal. It gives shutdown 120 seconds and reports failure if the process
cannot exit. It restarts on failure, including host OOM kills, after 10 seconds.
Startup takes the store's exclusive lock before it removes a refused stale Unix
socket, so a restart never creates a second writer. Five failed starts within
ten minutes stop the unit for diagnosis, such as missing dependencies or a
refused store open. Never remove a socket by hand until the prior owner is
proven terminal. As a system unit enabled under `multi-user.target`, it starts
at boot without a login session.

The kernel protects 1 GiB of the daemon's memory from reclaim (`MemoryLow`),
throttles it above 2 GiB (`MemoryHigh`) and kills it at 4 GiB (`MemoryMax`), so
a leak cannot deepen host-wide memory pressure. The daemon runs at nice
-20 with best-effort IO priority 0, so other work yields to it under
contention. `CPUQuota=100%` holds the daemon to one core and
`IOWeight=20` makes it yield disk to the host's other services: a
sustained deep-JSON backlog can saturate a host's CPU and disk, and under
these limits ingest slows instead. A user unit runs at `CPUQuota=300%` (three
cores) from the drop-in `deploy/systemd/user/sparrow.service.d/cpu.conf` while it is the
development daemon; the system unit keeps `CPUQuota=100%`.

`LimitNOFILE=65536` gives the store its descriptors. At open the store reads
its soft `RLIMIT_NOFILE`, keeps 1024 descriptors for sockets, connections,
logs, the WAL, intake and archive files, and gives the rest to RocksDB's
table cache (`max_open_files`), which closes the least recently used table
file instead of exceeding it. Below a soft limit of 2048 the store refuses to
open, naming `LimitNOFILE=65536`. Size the descriptor limit for the Unix
ceilings, public TCP traffic and one descriptor per watched directory at the
configured coverage. The
startup line ends `nofile=N max_open_files=M`. Tests and `make check` open
stores too, so they need a shell whose `ulimit -Sn` is at least 2048. A unit
that sets no limit inherits the manager's soft 1024, which a store of about 900 table
files exhausts. Journal output is available through `journalctl -u sparrow.service`.

### Start time

The daemon logs one `sparrowd: start_ms` line when it begins serving. It gives the
cumulative milliseconds from entry to each step: `config`, `store_open`, `prepare`,
`bind_local`, `bind_ingest`, `bind_query`, `syslog` and `serving`. The `store_open`
step dominates. Its cost has two parts:

- loading the standard text analyzer from `text_lexicon_dir`, about 1 to 1.5 s in a
  release build;
- checking the highest segment, which reads the whole file and decodes its pages to
  count records and to find a torn tail. Its cost follows the number of pages and records
  more than the size of the file. The recovery of a torn tail then walks the file once more.

The check holds one frame of the file at a time and the rows of every page: about 3 kB for
each page, and about 28 bytes more for each record with a source time. These are measurements
of a release build with the allocator settings of the unit, for three files of 267 MB, which
is near the ceiling of the segment size:

| Pages | Records | Rise of the peak memory | Time |
| --- | --- | --- | --- |
| 804 | 1,883,772 | 53 MB | 5.0 s |
| 152,504 | 1,525,040 | 525 MB | 13.4 s |
| 651,392 | 651,392 | 1,879 MB | 35.9 s |

The last file has one record of 256 bytes on each page, which is the shape of many sources that
send single records. The daemon does not write such a file: a segment closes at 65,536 pages, and
only its last flush can pass that, by at most one page for each of its records. A release without
this limit could write one, so the first start after an upgrade from it can still cost as much.
A file of 275 MB with a last flush of 65,536 pages, which has 131,071 pages and 4,194,241 records
that all have a source time, raised the peak memory by 582 MB. The check took 13.2 s on a busy host.

A damaged segment is read whole, so that the refusal names the damage. That read holds the file,
its decoded pages and its rows. With one changed byte in the last page it raised the peak memory
by 1.3 GB, 1.9 GB and 3.8 GB for the three files above, and by 5.8 GB for a file of 267 MB that
holds 2.6 GB of JSON lines. The page bound does not limit this: a file of 105 MB with 65,536 pages
and 2.3 GB of JSON lines raised it by 4.9 GB. This can exceed the `MemoryMax` of 4 GiB in the
unit; the system then ends the daemon before it logs the damage. When a start ends that way,
suspect the highest segment.

A debug build takes about three times as long. The check reads the whole open segment
on purpose: it is the step that establishes the record count and the valid length
before any write or query, so a start of this length is not a fault.

The system unit filters system calls: `SystemCallFilter=@system-service`, then
`~@privileged @resources`, then `sched_setscheduler setpriority`. systemd applies
the entries in order, the first sets the default and each later one adds or
removes calls, so the last entry returns exactly those two calls from the
denied `@resources` group and leaves the rest of it denied. RocksDB's
low-priority pool calls them: the store lowers that pool's CPU priority so
compactions yield to intake and to flushes, which run in the high-priority pool
at unchanged priority (this holds write stalls to 0.1 percent of the time,
against 6.5 percent without it). Each low-pool thread makes
`sched_setscheduler(SCHED_OTHER)` and `setpriority(PRIO_PROCESS, 19)` once,
before its first job. A filter without the entry kills the daemon with SIGSYS
and a core dump at the first low-pool job, usually a compaction, shortly after
start, and the unit restarts into the same death. The two calls only lower
priority here: the unit keeps no capability but `CAP_NET_BIND_SERVICE`, sets
`NoNewPrivileges=yes`, and with `RestrictRealtime=yes` and the kernel's own
checks refuses real-time policies; `SCHED_OTHER` is not one. `ioprio_set`, also in
`@resources`, stays denied because the store never lowers I/O priority.
`deploy/install.sh` installs `deploy/systemd/sparrow.service` as
`/etc/systemd/system/sparrow.service`; `deploy/test-instance.sh` renders the
test unit from the same file, so both carry the entry.

After a release that changes the table options profile, the daemon rewrites
older table files once in the background. `sparrow SOCKET status` reports it as
`recompression`: `running`, `paused` with a `waiting` reason, or `complete`,
with the older tables' `remaining_bytes` and any latched `failure`. RocksDB's
own periodic compaction does the work one file at a time, below
size-triggered compaction. The daemon turns it off while pressure maintenance
is outstanding or a job's 1 GiB of headroom would not fit the data allowance
or the free-space floor. The rewrite resumes after a restart, and a running
job is aborted when the store closes, so shutdown does not wait for it.

The first open of a store written before schema 69 serves at once and runs the
owner-to-graph index build and the other online migrations in the
background (see "Online store migrations" in the interfaces). `status` reports
them under `migrations` with `done`, `total`, `watermark` and any `failure`, and
the journal logs a progress line every 64 pages and a completion line per
migration. A restart resumes after the last committed page.

Schema 70 and later images first seed the store counters, the `store-counters`
migration, ahead of the others. Until it completes, `status` reports
`counts=pending` and every migration's `total` as `counting`; `live_records`
and the two unique counts then cover only the keys seeded so far and are not
totals. Every consumer of those counts says so rather than printing a partial
number as a total: the closing line logs `unique_payload_chunks=pending`.
`tools/install-bin.sh` names the pair from `SCHEMA_VERSION`, so a
schema N build installs as `sparrowd-schemaN-REV` and `sparrow-schemaN-REV`.

## Shipping files from producers that keep them

`sparrow-ship-files` (crate `sparrow-ship`) reads producer directories and delivers each complete
record to the daemon's producer socket. It only reads the originals, except that a source with
`delete_acknowledged = true` deletes its finished files in two passes ([Deleting acknowledged
files](#deleting-acknowledged-files)). Each `[[source]]` in its TOML configuration (see `deploy/config/ship-files.toml.example`)
names the source label records carry, the directory, a file-name pattern with at most one `*`, the
format and one finishing rule:

- `daily`: dated files; the newest name may still be appended to, so each file is followed by
  byte offset.
- `sealed`: rotated segments, finished once `NAME.manifest.json` exists and the file is quiet.
- `settled`: written-once documents, finished once the file has been quiet for `settle_seconds`.

`settle_seconds` is required for `sealed` and `settled` and is not read for `daily`. Checkpoints are kept in
`state_dir`, which must lie outside every source directory; the shipper refuses a configuration that places it under one.

Line formats (`jsonl`, `log`, `text`, `syslog`) are sent in chunks of at most `max_chunk_bytes` and
`max_chunk_lines`, each ending on a record boundary. `max_chunk_bytes` is at most 64 MiB, the largest
inline request the production route accepts (one segment record at the record bound); a larger value is
refused at startup. An instance without a segment store accepts 16 MiB inline, so its shipper's
`max_chunk_bytes` must not exceed 16 MiB. A pass reads a line-format file
one `max_chunk_bytes` window at a time, up to the size the file had when the pass listed it, so its
memory stays bounded by one window. A partial last line of a followed file waits for its newline, and a
finished file's unterminated last record ships with it. A record longer than `max_chunk_bytes` is never
cut and never sent: the pass records its file, offset and length in the checkpoints, moves past it, and
counts it in `lines_held`. The file keeps the bytes, and it is not set aside or deleted while any record
in it is held. On each later pass a held record whose length now fits `max_chunk_bytes` is offered once, as
one request of its exact bytes under its original identity; it leaves the held list only when intake accepts
it, and the pass counts it in `held_released`. A refused one stays held. The shipped example sets 64 MiB.
A segment-store instance refuses a staged import outright and refuses an inline request above 64 MiB with a
named reason, so Sparrow stores no record above that bound. The stage-4 `lillith-refusal-evidence` documents, up to 270 MB, are
above it: the producer keeps each one, the shipper holds it in place and reports it, and it is not stored on a
segment-store instance.

Document formats (`json` and the others) ship whole, as one inline request, once the file is finished. A
document at most `max_chunk_bytes` long is read into one request and acknowledged by the daemon's receipt; a
document above it is never sent. It is held in place, counted in `documents_held`, and its file is kept. Once
`max_chunk_bytes` reaches its length, the held document is released by the rule for held records.
A document that grows after it was shipped is shipped again whole as a new document, since its tail alone is
not one.

`max_pass_bytes` is required. A pass stops before the next window or document once it has shipped that
many bytes, sets `budget_reached` in its log line, and leaves the rest to the next pass. A pass can exceed
the budget by one window or one document. Sources run in the order of the configuration. After a pass that
stopped at the budget, the next one starts with the source that is due and wraps around, so a source that always
has more than the budget to ship does not keep the others waiting. `state_dir` keeps the name of that source.

The shipper keeps one checkpoint per file in `state_dir`: the
file's device, inode and creation time, and the first byte the intake has not accepted. The checkpoint moves past a
chunk only after the intake accepts it, so a refused chunk is offered again on the next pass under
the same request identity. The checkpoints reach the disk before they replace the earlier ones.

What a change to a file ships, for a line format:

| Change since the last pass | What ships |
| --- | --- |
| The file grew | The complete records after its checkpoint. |
| Another file has the name, also one that was given the inode of the deleted file | The new file from its first byte. |
| The file is shorter than its checkpoint | The file from its first byte, counted in `truncations`. |

Limits:

- A checkpoint holds for its file name. A file renamed to another name the pattern admits, as rotation from `app.log` to
  `app.log.1` does under `app.log*`, ships again from its first byte. Use names that do not change, such as dated ones.
- A file renamed to a name the pattern does not admit is no longer read, so records written after its last pass do not
  ship.
- A new file with the inode of a deleted one is recognized by its creation time. On a file system that records none, and
  for a checkpoint an earlier release wrote, such a file under the same name passes for the old one.
- A file truncated and then written past its checkpoint before the next pass looks like a file that grew. The records
  below the checkpoint do not ship.

**Uncertain retries.** A chunk is uncertain when the shipper stops, or its connection ends, after the store accepted the
chunk and before the checkpoint is saved. The next pass sends that chunk again under the same request identity,
`SOURCE:DEVICE:INODE:CREATED:FROM-TO`, where `CREATED` is the creation time in nanoseconds and is left out when it is not
known. A segment store keeps both copies, so the records of that one chunk are there twice and `Status` counts them twice.
The stop repeats no other chunk and loses none. `sparrow ENDPOINT payload STORE_ID --request-id ID` lists both receipts.
Two matches with the same `payload_id` are a repeat, from an uncertain chunk or from a rename within the pattern. Two with
different ones are a file that was truncated and written again or, where the creation time is not known, a new file on
the inode of a deleted one. An earlier release sent no creation time, so a chunk that is uncertain across the upgrade is sent again
under a new identity.

**Host crash.** The segment store acknowledges a chunk before it syncs it, and the checkpoint is synced after each chunk.
Records the store accepted after its last sync can therefore be lost in a host crash while the checkpoint is past them.
They are not sent again. A crash can also bring back the checkpoints from before the last chunks, and those chunks are
sent again. When a crash cuts the unsynced end off a log, the file can be shorter than its checkpoint: it then ships
again from its first byte, or, when it grew past the checkpoint before the next pass, as the last limit states.

`delete_acknowledged` is refused with `rule = "daily"`, whose newest file is still appended to.

#### Deleting acknowledged files

On the pass where a finished file's checkpoint names its identity and its offset equals the
file's size, the shipper renames the file to `.reaping-NAME` in the same directory and moves its
checkpoint with it. An empty file needs no checkpoint and is set aside the same way. No file is
deleted on the pass that first sets it aside. While a `.reaping-NAME` exists, a new `NAME` waits.

At the start of each source on a later pass, the shipper settles every set-aside file:

- If its identity and size still match its checkpoint, it is deleted with its checkpoint, and
  the pass counts the delete in `files_deleted`.
- If it has grown, its bytes past the checkpoint ship under its source once it is finished by the
  source's rule, and the checkpoint moves past each accepted chunk. It is deleted on a later pass by
  the same two checks. This holds whether or not `NAME` exists again.
- If it has no checkpoint, which a stop between the rename and the checkpoint's save leaves, it gets
  its name back by a hard link that never replaces another file, ships from its checkpoint under
  `NAME` (or from its first byte when it has none), and is set aside again. If another file holds
  `NAME`, it stays and a warning names it on each pass.

A source whose directory does not exist is skipped with a warning naming it, and counted in the
pass's `sources_skipped`; the other sources still run.

A directory or a file that cannot be read, renamed or deleted is logged with its source and path and counted in
`read_failures`. The other files and the other sources still run. The pass then exits nonzero and names each source
with a failure, so the unit shows it, and the next pass tries them again. A file that its producer deletes after
the listing and before its turn is no failure: a warning gives the offset of the last checkpoint of
that name, and bytes past it are lost. A pass that cannot save its checkpoints
ends at once, because a record that intake accepts without a saved checkpoint is sent again.

Two losses remain. A writer that holds the old inode open across both passes can append after the
second check to a file that is then deleted; nothing counts that loss, since `files_deleted` counts
deletes, not appends. A writer that reopens its file by name after the rename creates a new file,
which ships whole. The delete follows the intake's receipt, and the segment store syncs on an
interval, so a host crash inside that interval can lose the last interval of bytes already shipped;
the daemon's count of records of unknown durability is the only account of that loss.

`reserved_roots` lists the daemon's consume roots; the shipper refuses a source that lies under one,
so no record reaches the store twice. `sparrow-ship-files --check CONFIG` validates a configuration
and exits nonzero on any refusal, before anything ships. Each pass logs one `shipping pass finished`
line with `chunks_sent`, `bytes_sent`, `chunks_refused`, `truncations`,
`lines_held`, `files_deleted`, `sources_skipped` and `read_failures`. The shipper also delivers its log to the store, as the source
`sparrow.ship`. It waits up to five seconds at its end for that delivery. Lines that are not delivered then stay in its
spool for the next run, and do not change the exit status.

The shipper runs as the user unit `sparrow-ship-files.service`, started by
`sparrow-ship-files.timer` five minutes after boot and five minutes after each run. A run that exits nonzero leaves
the unit in the state `failed`, and the timer starts the next run in the same way. The unit has no `Restart=` and no
`OnFailure=`.
`deploy/install-ship-files.sh` installs the binary. The unit sets `XDG_STATE_HOME` to the account's state root, so
the spool of the shipper's own log is there and not in the home directory. Shipped data arrives when its producer finishes
a file, or for a `daily` source at the next pass.

### Consume roots

The daemon's consume watches remain: a consume watch owns its root and deletes each file after
publication, so never make a producer's own directory a consume root. No shipper in this
repository writes to a consume root. `sparrowd` refuses a consume or tail watch root that equals,
contains or lies inside `data_dir`, `socket_path`, `ingest_socket_path`, `query_socket_path` or
`archive.dir`, naming the watch and both paths. It applies the rule to the `consume` seeds in `server.toml` when it loads
them, to the stored catalog at startup, and to every `watch put`. The check is lexical.
`server.toml` names no log file, so the daemon cannot check where its standard error is redirected;
keep any such file outside every watch root. The consume worker moves a file the daemon refuses at
an input bound into a quarantine directory beside the watch root and retires its claim (see
[Quarantining a permanently refused source](interfaces.md#quarantining-a-permanently-refused-source)).
Every other failed publication retries without limit, backing off from five seconds to one attempt
every 15 minutes. A consume publication has a 45-second deadline.

### Spooling one unit's journal lines

`deploy/libexec/sparrow-unit-spool UNIT SPOOL_DIR CURSOR_FILE` follows the default system journal
for one unit and writes JSON Lines in ten-minute files, `SPOOL_DIR/unit-spool-YYYYMMDDTHHMM.jsonl`.
The file name is a transport grouping, not the time of the entry: a record carries its own `time` and
`realtime_usec`. A line that arrives after a newer bucket exists joins the newest bucket while that file is open.
A bucket closes once its file has gone unwritten for 600 seconds (`SPOOL_QUIET_SECONDS`). A closed file is never
appended to: a line that is not newer than it starts the bucket of the current time, or the bucket after the newest
one when the clock is behind it.

Every shipper source that reads these files must settle at least 300 seconds after the spool's quiet period:
`settle_seconds` of 900 or more, with `rule = "settled"`. Then a file is shipped only after it has closed, and an
accepted file does not change. `deploy/tests/spool-settle.sh SHIP_CONFIG` checks a shipper configuration and exits 1
for a source that breaks this. Without an argument it checks its own fixtures.
Each record carries `source`, `unit`, `time`, `realtime_usec`, `priority`, `message`, and `manager` when the
entry names a command. A `PRIORITY` that is not a number leaves `priority` out of that record; the record is kept. Lines the service manager writes about the unit (stops, exits, OOM kills) have
`"source":"systemd-manager"`. The unit's own process lines are dropped by default. With
`SPARROW_UNIT_SPOOL_OWN_LINES=keep`, they are kept with `"source":"systemd-unit"`, which a unit that logs through
stdout or stderr to the default journal needs. The unit name is exact: a unit whose name extends another's is not
that unit's line.

`SPARROW_UNIT_SPOOL_NAMESPACE=NAME` reads the named journal namespace instead of the default journal, for a unit
that logs to its own namespace. The namespace holds only the unit's own lines, so the setting requires
`SPARROW_UNIT_SPOOL_OWN_LINES=keep`; without it the program refuses to start. Manager lines stay in the default
journal and are not spooled from a namespace.

The cursor file is written after each record is appended, so it never runs ahead of the spool.
Across a process crash, a record appended before the cursor write is spooled again on the next run: the spool
is at-least-once. Each record's bucket file is synced to disk before the cursor moves past the record, so a host
crash or power loss cannot leave the cursor ahead of record bytes that did not reach the disk. The first record a
process writes to a bucket also syncs the spool directory, so the bucket's directory entry reaches the disk too. A crash during the
backfill spools the whole backfill again. A start syncs the parent directories of the spool directory and the cursor
file. A first start with no cursor and no `SPARROW_UNIT_SPOOL_SINCE` spools the unit's entire retained
journal.

One program spools one unit. `sparrow-unit-spool` is the program for a system unit, and
`deploy/libexec/katamari-journal-spool` is the program for a unit in the `katamari` journal namespace, whose records
also carry the vault fields. Two programs, or two instances, that spool the same lines of one unit store them twice.
Each unit has its own spool directory and cursor file, so a stop or a restart of one spool changes neither the
records nor the cursor of another.

For a new store, remove the unit's spool files, its cursor file and the checkpoints of its source in the shipper's
`state_dir` while the spool and the shipper are stopped, and set
`SPARROW_UNIT_SPOOL_SINCE` to the time of the reset for the first start. The spool then holds only lines from that
time on, also when that start is interrupted and runs again. `deploy/tests/unit-spool-isolation.sh` checks that
two units stay apart and that a spool started at a reset holds no earlier line.

The commands in this section use placeholders: `UNIT` is the unit's name without `.service`, `REPO` the checkout,
`NAME` the source name, `SOURCE` the name of an existing source whose files are appended to after they settle. A
host's literal commands belong in that host's install document, not here, because this document carries generic
examples (AGENTS.md).

The spool account must be able to read the system journal. A spool for one unit uses its own directory and
cursor file, both under the account's state root (`/var/lib/sparrow-user/ACCOUNT/unit-spool`), which is outside its home
directory ([State of the user units](../deploy/README.md#state-of-the-user-units)). Install the tracked
program under its own name, `sparrow-unit-spool`, beside any spool program the host already runs. The template
unit never changes or replaces another file in `~/.local/libexec/sparrow`, such as the program an existing spool
unit runs: that unit keeps running its own program until it moves to the tracked program in a separate change.

One template, `deploy/systemd/user/sparrow-spool@.service`, serves every unit. Its instance is the unit's name
without `.service`, so `sparrow-spool@UNIT.service` spools `UNIT.service`. The template reads the instance with
`%i`, which keeps it verbatim. The unescaping specifier `%I` would turn the hyphens of a name such as
`example-sync-nightly` into slashes, so the template does not use it. The test renders the template and runs the
program with a hyphenated instance.

Find a unit's lines with the unit name:

```sh
jq -c 'select(.unit == "UNIT.service")' /var/lib/sparrow-user/ACCOUNT/unit-spool/UNIT.service/*.jsonl
```

#### The shipper

The shipper is `~/.local/libexec/sparrow/sparrow-ship-files`, run by the user timer `sparrow-ship-files.timer` with the
configuration `~/.config/sparrow/ship-files.toml`. It delivers to the daemon's producer socket, so a spool source needs
no consume root and no watch.

- Configuration: the shipper reads its configuration at the start of each run, so a new `[[source]]` takes effect at the
  next run without a restart. A configuration that `sparrow-ship-files --check` refuses fails the whole run, not only
  the new source, so every change is made on a candidate and checked before it is renamed into place.
- In flight: a run moves a file's checkpoint only past chunks the intake accepted. A stop between an accepted chunk and
  the checkpoint save offers that chunk again on the next run under the same request identity. Neither loses a record.
- Deletion: each spool source sets `delete_acknowledged = true`, so the shipper deletes a bucket in two passes once the
  intake has acknowledged its last byte ([Deleting acknowledged files](#deleting-acknowledged-files) states what that
  delete can lose).
- Waiting: nothing on the write path waits on the shipper. The sync writes to the journal whether or not the spool
  or shipper runs. The journal keeps unread lines only within its own retention limits, so a spool that stays
  stopped longer than that loses the lines it has not read.
- A silent or stopped unit: the spool does not fail. `journalctl --follow` waits for new entries of the unit, so the
  spool idles and writes nothing.
- Latency in normal running: the shipper ships a bucket `settle_seconds` after its last write, plus one shipper run.
  The required `settle_seconds` is 900, so a line reaches the store about 15 minutes after its bucket's last write.
  A stopped unit's last bucket therefore ships within 15 minutes of its final line.

#### Install

[Install a unit spool](../deploy/install-unit-spool.md) gives the steps, each with its check and undo: install the
program and the template, start the instance, and add the source to the shipper configuration through a checked
candidate. The source entry is:

```toml
[[source]]
name = "NAME"
dir = "/var/lib/sparrow-user/ACCOUNT/unit-spool/UNIT.service"
pattern = "unit-spool-*.jsonl"
rule = "settled"
format = "jsonl"
settle_seconds = 900
delete_acknowledged = true
```

#### Arrival check

After the source is added, expect nothing in the store for the first minutes. A bucket reaches the store
`settle_seconds` (900) after its last write, plus one shipper run, so the first arrival takes about 15 minutes. Silence
in that time is not a failure.

- In the spool, for one unit's lines: `jq -c 'select(.unit == "UNIT.service")' /var/lib/sparrow-user/ACCOUNT/unit-spool/UNIT.service/*.jsonl`
- In the store: `sparrow SOCKET records --text UNIT.service`. Its `total_items` grows as lines arrive. A stored
  record's Sparrow `source` is the shipper source name. Read one record back with `bytes`: the spool line inside it
  has `"source":"systemd-unit"` for the unit's own lines and `"unit":"UNIT.service"`.
- In the shipper's journal: `journalctl --user -u sparrow-ship-files.service` shows each run's `shipping pass finished`
  line; `files_deleted` counts the buckets deleted after acknowledgment.

#### Moving an existing spool unit to the tracked program

An existing spool unit may run an untracked copy of an earlier program that reads the journal with
`journalctl --cursor-file=CURSOR --follow`. journalctl writes that cursor file when it ends by SIGTERM or SIGINT, and
when its output pipe closes while SIGPIPE is ignored, as a systemd service has it by default. It writes nothing on
SIGKILL. Entries journalctl has printed but the spool has not
appended when it ends this way are lost from the spool. A SIGKILL replays from the last written cursor instead, so
it duplicates entries rather than losing them. The `--help` and man page text say only that the cursor is written at
the end; the signal and closed-pipe cases come from running journalctl, not from its documentation. The stop step
below uses SIGTERM, so it does not depend on the closed-pipe case.

The tracked program writes its cursor after each append, so a stop or crash never skips an entry it has not
appended: the next run resumes after the last appended entry. The two programs store the same journal cursor
string, so the tracked program resumes from the existing cursor file. The move does not recover entries the
untracked copy already lost.

The move changes live state: the running unit, its unit file and the shipper source. Each step needs its own
authorization for the window in which it is run. Placeholders: `EXISTING_UNIT` is the existing unit's name with
`.service`, `UNIT_FILE` its unit file, `EXISTING_DIR` its spool directory, `EXISTING_CURSOR` its cursor file,
`OLD_PATTERN` the file pattern the untracked copy writes, `SOURCE` its shipper source name, `OLD_RULE`,
`OLD_PATTERN_IN_SOURCE` and `OLD_SETTLE` the values step 0 records, and `WINDOW` the quiet period the stop uses.

0. Record the state, read-only: `systemctl --user is-active EXISTING_UNIT`, `ls EXISTING_DIR | tail -n 3`,
   `cat EXISTING_CURSOR`, and the source's current `rule`, `pattern` and `settle_seconds` lines from the shipper configuration. Check:
   the values are recorded in the task record before step 1. Undo: none.

   Stop before step 1 if `pattern` in SOURCE matches files other than `OLD_PATTERN`, or if `EXISTING_DIR` is shared
   with another forwarder. The tracked program writes `unit-spool-*.jsonl`, which the existing pattern does not
   match, so step 5 would stop shipping those other files. That case needs a decision on the shipper configuration
   before step 1, and this move does not make it.

1. Back up the unit file and the cursor file.
   `cp -p UNIT_FILE UNIT_FILE.pre-move` and `cp -p EXISTING_CURSOR EXISTING_CURSOR.pre-move`
   Check: `cmp` of each pair prints nothing.
   Undo: `rm -f UNIT_FILE.pre-move EXISTING_CURSOR.pre-move`

2. Stop the existing unit during a WINDOW in which it has logged nothing for several minutes.
   `systemctl --user stop EXISTING_UNIT`
   Check: `systemctl --user is-active EXISTING_UNIT` prints `inactive`.
   Undo: `systemctl --user start EXISTING_UNIT`
   The quiet period keeps the set of printed-but-unappended entries empty in practice, which is the loss above. The
   journal keeps unread entries only within its retention limits.

3. Replace the unit file with the template's content for this unit: the tracked program on the same spool directory
   and cursor file, with `SPARROW_UNIT_SPOOL_OWN_LINES=keep` and `IgnoreSIGPIPE=no`, as the template sets them.
   Write the candidate beside the unit file, move it into place, and reload the user manager so that it reads the new
   definition.
   `mv -f CANDIDATE UNIT_FILE && systemctl --user daemon-reload`
   Check: `systemd-analyze --user verify UNIT_FILE` exits 0, and `systemctl --user cat EXISTING_UNIT` shows
   `sparrow-unit-spool` in `ExecStart` and `IgnoreSIGPIPE=no`.
   Undo: `mv -f UNIT_FILE.pre-move UNIT_FILE && systemctl --user daemon-reload`

4. Start the unit with the tracked program.
   `systemctl --user start EXISTING_UNIT`
   Check: `systemctl --user is-active EXISTING_UNIT` prints `active`, and the spool directory holds files named
   `unit-spool-*.jsonl` once the unit's next entry is written.
   Undo: `systemctl --user stop EXISTING_UNIT`

5. Move the source to the new file pattern, by a candidate checked with `sparrow-ship-files --check` and renamed into
   place. Set `pattern = "unit-spool-*.jsonl"`, `rule = "settled"`, `settle_seconds = 900` and
   `delete_acknowledged = true` for SOURCE in one candidate, after every file matching `OLD_PATTERN` in `EXISTING_DIR`
   has shipped. Check: `deploy/tests/spool-settle.sh CANDIDATE` prints PASS, and after a shipper run more than 900
   seconds after the first `unit-spool-*.jsonl` file's last write, that file is gone from the spool directory and the
   run's `files_deleted` is at least 1.
   Undo: write one candidate with the pattern step 0 recorded, `OLD_PATTERN_IN_SOURCE`, the rule `OLD_RULE` and
   `settle_seconds` `OLD_SETTLE`, without `delete_acknowledged`.

The undo changes the recorded lines by a candidate, never by restoring a saved whole file, so a later change to the
configuration survives.

Until step 5 is complete, the new files are not shipped; the old files are shipped by the old pattern. A file
under both names is never shipped twice, because each name is matched by one pattern only.

## Forwarding the systemd journals

`sparrow-journal@system.service` forwards the system journal as a system unit, under the daemon's
account. The [deploy guide](../deploy/README.md#journal-forwarder) states how to install, check and
stop it, and [the interface](interfaces.md#systemd-journal-forwarding) states what it sends and
what `exclude_units` leaves out. List every unit whose journal can hold private text before the
first start.

The cursor file in the instance's state directory names the last entry the daemon confirmed. The
forwarder restarts on failure after ten seconds, and it keeps spooling while the daemon is
unreachable.

## Archive and backups

Sparrow backs up nothing except the age-out to GTS files on a network share: the archive worker
(docs/interfaces.md, "Archive-before-delete gate") writes each aged-out segment under `[archive] dir`,
`/<archive-dir>` below, before the store retires it. A writable daemon refuses to start
without an `[archive]` table, because without one nothing is ever deleted and the store fills its
budget; see [Archive status](archive-format.md#archive-status). Sparrow takes no online store
backup, so the configuration keys `backup_root` and `backup_keep` do not exist. The server file refuses unknown keys, so a `server.toml` that still
names either one fails to load with the parser's `unknown field` error: delete the lines.

The archive worker also refuses to write when `[archive] dir` is not on its own mount. An
unmounted NFS share leaves its mount point as an ordinary directory on the local root disk, and
writing archives there would fill it. Two checks apply, in order: the directory's device must
differ from `/`'s, and its filesystem type must be a network filesystem (NFS, SMB/CIFS, Ceph, AFS,
9P, Lustre, NCP, Coda) or differ from `/`'s type. The second closes the case of an unmounted share
whose parent is another local mount of the root's type, such as a btrfs subvolume under `/home`.
The refusal is the named error "archive directory ... is not on its expected mount", which names
the device or filesystem type found, is journaled on the pass failure line, and writes, moves and
deletes nothing; the daemon itself starts and serves as before, and the worker retries on its next
pass. A second local btrfs disk mounted as the archive is refused too, with no override. A mount
point inside a local filesystem of a type other than `/`'s passes both checks, and when it is
empty the worker adopts it by writing `STORE_ID`, so segments would go to the local disk;
`STORE_ID` stops only a directory with content or another store's id. Set `[archive] dir` to a
directory inside the share, never to the mount
point itself: an unmounted share leaves no such subdirectory, so the root is missing and refused.

Enable the archive only after the share is mounted. Create the directory inside
the mount with read and write access for the `sparrow` service account. In a
systemd service drop-in, add `ReadWritePaths=-/<archive-dir>`
with the configured path. The leading hyphen lets the daemon start when the
mount is absent. Grant the same directory `rw` and its contents `rwk` in
AppArmor, then reload systemd and the profile. Check `archive_worker` in
status after enabling `[archive]`, and verify a committed segment with
`sparrow-archive verify`. [Offline commands](archive-format.md#10-readers)

The worker writes `STORE_ID` itself. On its first pass, a directory that is on its mount and
empty (no entry at all, apart from a `STORE_ID.partial` left by an interrupted first pass) gets a
`STORE_ID` holding this store's id and a newline, written durably (temp file, fsync, rename,
directory fsync). An existing `STORE_ID` naming this store is accepted as is; one naming another
store is refused and never overwritten. A directory that holds any other entry but no `STORE_ID`,
such as segments whose id file was lost, is refused and not adopted: write the id by hand only
once you have confirmed the directory is this store's archive.

If a filesystem operation exceeds `io_timeout_secs`, the archive worker
reports `ARCHIVE_OVERRAN` with the step and path and leaves the watermark where
it was. The filesystem worker keeps its single slot until the call returns.
Shutdown can release the store while that call remains blocked. A later pass
verifies any segment files the call left before advancing the watermark.
[Archive write protocol](archive-format.md#8-write-protocol)

## Part sets and older builds

A consume root that holds a file above the import bound is split into parts and a
manifest by this build. An older build that meets an unrecorded set claim stalls on
that claim only, loudly: the claim stays pending, the source file stays in place,
and the failure is logged and recorded; run this build to finish it. A set claim
that this build has recorded but not yet removed cannot be finished by any build
once an older build has run the expiry sweep on the store more than two days after
the manifest was accepted: the sweep deletes the manifest's receipt, which this
build needs to prove the publication before it removes the source. Do not run an
older build on a store that holds recorded set claims that are not removed. If it
has happened, follow the recovery steps below. No shipped command clears such a
claim yet; until then the claim stays
pending, the source stays in place, the stored manifest and parts remain, and the
claim holds one of the sixteen pending-claim slots (`MAX_CONSUMPTION_JOURNALS` =
16), so sixteen such claims stop all new claims on that daemon. One stuck claim
does not block the others, because the worker takes any due claim; each failed
attempt does drop the shared consume connection, so every retry costs a
reconnect. This build does not upload a stuck claim again: on each retry it records
the named failure and nothing else. An older build also lets an ingest-socket
producer write a `consumeset:` request id; this build refuses such a manifest
receipt by name. There is no stored-format fence. Clear every publish hold
(`publish_hold`, see "Publish hold") before any older build runs: an older build
refuses a catalog that carries a hold, by naming the field.

Recovery for a recorded set claim whose manifest receipt is gone:

1. Stop the older build and run this build. It protects every receipt still
   present; it does not restore a deleted one.
2. List the affected claims with `watch claims` or by ingestion status. A claim is
   affected when its pending reason or status names the missing publication
   receipt.
3. Confirm the data is published: compare the artifact ids the manifest lists
   (the manifest is the claim's `published_artifact`) with the artifacts present
   in the store. Keep the source in place under the claim's private name in the
   root's `.sparrow-inflight/`.
4. Do not delete the source by hand. A hand deletion does not clear the claim:
   recovery of a missing source still needs the proof and fails the same way.
5. Leave the claim pending. It holds a journal slot and its attempt text keeps
   naming the state. No shipped command clears it yet.

## Publish hold

A watch definition carries `publish_hold`, false unless an administrator sets it with a
watch put. A held finished-file watch still detects and claims files: each claim is
journaled and moved into the root's `.sparrow-inflight/` as an interrupted claim is,
and then it waits. Nothing is published, dropped or cancelled, and the wait has no
deadline. Clearing the hold with another watch put (a put that omits the field clears
it) lets the claims publish in pending order. A tail watch cannot be held.

The hold exists for an administrator's deliberate pause of one watch. It is not a way to refuse input: held files are still taken
from the producer, and a held claim keeps one of the sixteen pending-claim slots
(`MAX_CONSUMPTION_JOURNALS`) until the hold clears.

A hold never stops another watch or a tail. A held watch reserves at most four
files; further ready files stay in the producer's directory, unclaimed and
untouched, and are claimed in order once the hold clears and slots free. All held
watches together hold at most twelve pending claims (the sixteen slots less four), so
at least four slots stay free for unheld watches and tail generations; a held claim
that would take the total past twelve waits instead. Status names the state: `publish_hold`, `held_claims` (the watch's
pending finished-file claims) and `oldest_held_first_seen`, which is the
reservation time of the oldest of those claims. It is not the time the hold was
set, so a claim that waited before the hold shows its own age. The daemon writes
one `WARNING` line per hold at start and when a hold is set.

A catalog that carries a hold is refused by older builds, which name the
`publish_hold` field: clear every hold before an older build runs.

A held claim whose move into `.sparrow-inflight/` fails is recorded as a pending
attempt and logged once, and again only when the failure text changes.

A part of a set keeps its receipt for as long as its claim's journal exists, as the manifest
receipt does. A part sent again after an outage, even one longer than two days, with the same
cut returns its saved receipt for as long as its artifact is stored, and is not stored a second
time, so a records query over the source returns its bytes once. A part whose artifact eviction
or deletion retired is sent again from the claim's source, and its bytes come back under a new
publication time; while only some of its records are retired the claim is pending and nothing is
sent. A resumed set reads the daemon's recorded parts on every attempt and cuts only the rest
under the advertised limits as they stand, so a change of limits is absorbed. A recorded part
whose span the new limits no longer admit cannot be cut again, because later parts start where
it ends: the claim stays pending, holding its source, until limits that admit that span are
restored. No retirement removes such a claim while its source is held.

</details>
