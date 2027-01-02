<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Sparrow recovery

## Shard release

After a crash, recover the complete active prefix and reconcile sealed identities. Preserve unverified copies. Report gaps and stop activation on failure. A failed initial installation requires another empty installation. See the [reset runbook](../MIGRATION.md) and [layout](../docs/deployment.md#shard-deployment).

The commands below apply only to the database release.

---

## Current binary reference

Each entry gives the symptom, the diagnosis, the recovery and whether the
recovery is reversible. Paths and units are those of [README.md](README.md).
Commands prefixed with `sudo` need root.

## Where state lives and what is kept

Sparrow backs up nothing except the age-out to GTS files on a network share (the archive worker,
docs/interfaces.md, "Archive"). Sparrow takes no online store backup. There is
no copy of the store to restore: a lost or damaged store is not recoverable from this
directory.

| State | Location | Kept by |
| --- | --- | --- |
| Store (catalog, bytes, indexes, WAL, watch catalog, consume journals) | `/mnt/xfs-2/sparrow/store-live` | Nothing; aged-out evidence is archived to GTS files on the network share before it is retired |
| Files waiting in consume roots | `/mnt/xfs-2/sparrow/intake-live/NAME` | Nothing |
| Configuration, watch definitions, CHAP secret | `/etc/sparrow` | Nothing; the watch definitions applied are also in the store's catalog |
| Images and lexicons | `/usr/local/libexec/sparrow`, `/usr/local/share/sparrow` | The kept previous pair (`.previous`); everything else is rebuilt from the repository into `./bin` |
| Units, profile, layout | `/etc/systemd/system`, `/etc/apparmor.d`, `/etc/{sysusers,tmpfiles}.d` | This directory (`install.sh`) |

## Verify health

```bash
sudo deploy/check.sh
systemctl status sparrow.service
journalctl -u sparrow.service -b --no-pager | tail -50
sparrow /mnt/xfs-2/sparrow/store-live/rpc.sock status
```

In `status`, `pressure.phase` is `ready`, `durability.failure` is `null` and
every watch in `consume_watches` names a root that exists.

## A shared filesystem fills and durability latches

A full filesystem can cause RocksDB to fail a write or WAL sync. The daemon
then refuses writes with retryable `STORAGE_PRESSURE`, and `durability.failure`
names the cause. The configured `disk_budget` accounts for store bytes.
Other writers on the filesystem can consume the remaining space.

Restore space on the store filesystem and observe the daemon's recovery.
Below `min_free_bytes`, new writes receive a floor-labelled refusal and reads
remain available. Consume watches keep their files. At startup, the open floor
also includes space for replaying the WAL left by an unclean stop.
[Free-space behavior](../docs/interfaces.md#the-free-space-pause)

## Store latched: durability uncertain

The maintenance worker retries proof of durability after adequate space has
been available for 15 seconds. Success clears the latch in place. After
120 seconds of adequate space without proof, the daemon drains the old
session and reopens the original store in the same process.

During the transition, the listeners stay bound. Existing sessions are retired
and clients can receive a retryable refusal or disconnect. The journal and
systemd status identify close, reopen and retry phases. A repairable refusal
continues on a bounded retry schedule. A terminal refusal ends recovery
with the cause recorded.

After recovery, check the store identity, durability status and confirmed
payloads. A fence from the retired session returns `STALE_WATERMARK`.
Inspect the original request or retry with its stable ID. Check the journal
for buffered occurrence IDs reported missing or still unverified.
[Session replacement](../docs/interfaces.md#daemon-teardown)

## Full disk

The journal warns before this state. [Storage warnings](../docs/deployment.md#storage-warnings)

- Symptom: the journal shows `free space is below the floor` (writes paused
  below `min_free_bytes`; connections are still accepted and reads served),
  write clients get `STORAGE_PRESSURE` with the floor class and hold, `status`
  shows a nonzero `floorPause.pausedSince`, or, only when free space is below
  the maintenance reserve (capped at `min_free_bytes`) plus every byte of the
  write-ahead log a stop left behind, the unit waits at startup with
  `waiting to open the store` (nothing can answer then, so `check.sh` cannot
  connect). Above that amount a restart opens the store and serves reads.
- Diagnose: `df -h /mnt/xfs-2 /home`, then find what grew:
  `sudo du -xsh /home/* /mnt/xfs-2/sparrow/* | sort -h | tail`.
- Recover: free space on the filesystem (another program's files, a read-only
  pre-move copy once approved). No backup is kept on it. The daemon
  resumes by itself within a second of crossing the floor; nothing needs a
  restart. Do not lower `min_free_bytes` to get past it.
- Reversible: yes, unless the space came from deleting something.

## Start waiting

- Symptom: the unit is `active (running)` but nothing answers, and the journal
  holds a line `sparrowd: waiting to <what>: <reason>; checking again every N s`,
  repeated each minute while the reason stands. The daemon waits inside the
  running process for these conditions:
  - `open the store`: free space below the maintenance reserve plus the
    write-ahead log left in `data_dir` (checked each second); an open that
    failed with no space left on the device, or with `STORAGE_PRESSURE` because
    a pending upgrade (the owned RDF metadata backfill) needs more data-write
    allowance than `disk_budget` leaves (attempted again every 30 s); or
    another process (an offline `sparrow` command, a daemon still stopping)
    holds the store's `LOCK` file (attempted again each second). Find the
    holder with `sudo fuser -v <data_dir>/LOCK`.
  - `bind the public TCP address`, `bind the local endpoint`, `bind the ingest
    socket`, `bind the syslog listeners`: a departing owner still holds the
    address or socket name (tried each second). Find it with
    `sudo ss -ltnp 'sport = :518'`. The wait ends after 150 s, and the start
    fails with the holder named by process ID and command (Unix socket paths
    only; a TCP or syslog holder is reported as not determined). The unit then
    retries under its `RestartSec=10s`. The limit is longer than the unit's
    `TimeoutStopSec=120`, so a departing owner releases inside it.
- Recover: free the space, or raise `disk_budget` in `/etc/sparrow/server.toml`
  (the wait reads `disk_budget`, `maintenance_reserve` and `min_free_bytes` from
  the file again before each attempt that follows a refused open and journals
  the change), or stop the
  process that holds the address or the store's lock. The daemon proceeds by itself and journals
  `the condition cleared after N s; proceeding`. No restart is needed.
- Where it shows: the journal lines above, and `systemctl show -p StatusText
  sparrow.service` (`waiting to open the store: only N bytes free ...`; the
  daemon sets it through `NotifyAccess=main`, and it reads `serving` once the
  daemon serves). Nothing answers during a wait: the Unix socket needs the
  store's lock, which the open takes, and the sockets a later bind wait holds
  accept nothing until the daemon serves.
- During a switch: `restart.sh` gives up after 120 s, reads the same `StatusText` and leaves the
  waiting daemon running. Run `sudo deploy/check.sh` when the condition has cleared.
- Stop: `systemctl stop` sends SIGINT, which ends the wait at once. The
  unit stays `active (running)` through a wait because it is `Type=exec`: a
  readiness gate would hold the unit in `activating` and its start timeout
  would kill a wait that is meant to last as long as the condition.
- Not a wait: a condition named as deterministic, which cannot pass without a
  change of configuration, image or store: a bad argument,
  configuration key or secret file; a store format (`UNSUPPORTED`), a
  store other than `expected_store_id`, or a segment directory of another store
  or role (`STORE_MISMATCH`); a role, analyzer, lexicon, profile or archive
  policy refusal (`INVALID_ARGUMENT`); a normal daemon without an `[archive]` table; a watch
  configuration that contradicts a pending claim; a socket name that is not a socket, an ingest socket
  directory or socket with the wrong owner or mode. The daemon journals
  `sparrowd: refused to start: <reason>` and exits with status 78, which the
  unit lists in `RestartPreventExitStatus=`. The unit remains `failed` with
  `status=78/CONFIG`. Correct the cause (restore the image, lexicon or
  configuration that wrote the store, see [Refused open](#refused-open)), then
  `sudo systemctl reset-failed sparrow.service && sudo deploy/start.sh`.
  Any other failure before the daemon serves (corruption or an I/O error at the
  open, a descriptor limit, a mount that has not come up) is not classified as
  permanent: the daemon journals `sparrowd: start failed: ...; not classified as
  permanent` and exits 1. The unit retries with the crash recovery delay.
- Reversible: yes.

## Crash recovery

The unit automatically retries ordinary failures. The restart delay starts
at 10 seconds and increases over six steps to two minutes. Retries continue
at the maximum delay. Use `journalctl -u sparrow.service -b --no-pager` to
see each failed exit and scheduled restart. `systemctl status sparrow.service`
shows the current state and the most recent service messages. After the cause
clears, the next attempt can start the service. A start after a crash or a stop that was not clean
replays the write-ahead log before the daemon serves.

To switch images during a retry loop, stop the unit with `sudo deploy/stop.sh`
before running `deploy/restart.sh`. Stopping cancels the pending retry.

## Unit start-limit hit

An installed unit with a locally configured start limit can report
`start-limit-hit`. The deployment scripts preserve that state until the
operator diagnoses it and resets the unit.

- Diagnose: the cause is in the failed runs' output:
  `journalctl -u sparrow.service -b --no-pager | tail -100`. Common causes are
  an AppArmor denial, a crash, an out-of-memory kill, or a worker that ended
  (`... worker terminated unexpectedly`).
- Recover: fix the cause, then
  `sudo systemctl reset-failed sparrow.service && sudo deploy/start.sh`.
- Reversible: yes.

## AppArmor denial

- Symptom: a start fails with permission denied on a path the configuration
  names, or `check.sh` reports denials.
- Diagnose: `sudo journalctl -k -b --no-pager | grep 'apparmor="DENIED"' | grep 'profile="sparrow"'`.
  Each line names the operation, the path (`name=`) and the requested access.
  `sudo aa-status | grep sparrow` shows whether the profile is loaded and in
  enforce mode.
- Incomplete log: the kernel logs at most 10 audit lines in 5 seconds and drops the rest when
  another profile causes many. `check.sh` then reports the denials as not checked. A line with
  `callbacks suppressed` in `journalctl -k` gives the number, under the name of any function, and
  only with a later message. A denial that the log does hold still fails the check.
- Recover: a new path the daemon must use (a new syslog listener, a moved
  archive) belongs in `apparmor/sparrow`; commit it and run
  `sudo deploy/install.sh`, which reloads the profile, then restart. An exec
  denial is the profile working: the daemon runs nothing. To diagnose a
  denial you do not understand, `sudo aa-complain /etc/apparmor.d/sparrow`
  logs instead of refusing; return to enforce with
  `sudo aa-enforce /etc/apparmor.d/sparrow` before leaving the host.
- Not loaded: the unit refuses to start while the profile is not loaded.
  `sudo apparmor_parser -r -W /etc/apparmor.d/sparrow`.
- Reversible: yes.

## Refused open

- Symptom: the unit fails at once and the journal shows one of
  `UNSUPPORTED: unsupported store format; migration required`,
  `UNSUPPORTED: text analyzer identity changed; explicit index migration required`,
  `UNSUPPORTED: RDF profile changed; explicit projection/index migration required`,
  `UNSUPPORTED: RDF profile changed and the store holds N Markdown projection(s) ...`,
  a refusal naming the archive table on a store that has been fenced for
  archiving, or
  `STORAGE_FAILURE: log time interpretation law and writer fence disagree`
  on a store with a log time profile.
  The `UNSUPPORTED` and archive refusals end the start with status 78; the
  `STORAGE_FAILURE` one exits 1 and follows the crash recovery delay.
- Diagnose: which image runs (`readlink /usr/local/libexec/sparrow/sparrowd`),
  which image last opened the store (the receipts and the journal), and
  whether `text_lexicon_dir` changed (`grep text_lexicon_dir /etc/sparrow/server.toml`).
- Recover: an unsupported format means an image older than the store; return
  to the image that last opened it (`sudo deploy/restart.sh --rev REV`). On a
  log time store an older image reports the law and fence disagreement because
  it does not know the newer fence identity. Cancel any pending retry with
  `sudo deploy/stop.sh` before switching back.
  An analyzer change means the lexicon bundle differs from the one the store was
  built with; point `text_lexicon_dir` back at that bundle. A Markdown
  count means the store still holds Markdown projections from before PurRDF
  a PurRDF revision that advances the RDF profile: return to the previous image (`sudo deploy/restart.sh
  --rollback`) until those records retire. The newer image advances the
 profile itself once none remains. The plain profile refusal on an
  image built before that revision means a newer image has already advanced the
  profile: see "Rollback". A normal daemon needs its `[archive]` table
  restored. Never delete or rebuild the
  store to get past a refusal.
- Reversible: yes; a refused open changes nothing.

## Newest segment damaged

- Symptom: the unit does not come up after a crash or a disk fault, and systemd starts it again and again. The
  journal has `sparrowd: start failed:` with one of these, and both end in `move it out of the directory to
  open the store`:
  - `EVIDENCE_UNAVAILABLE`, `the highest segment PATH is refused and stays in place`;
  - `STORAGE_FAILURE`, `could not recover the torn tail of PATH`.
- A large damaged file can need more memory at the start than `MemoryMax`. The kernel then kills the daemon
  before it names the file: `systemctl show -p Result sparrow.service` gives `oom-kill`. An intact newest
  segment of the largest size that the daemon writes raised the peak by under 600 MB, so look at this file
  first. One that an image without the page limit wrote can need about 1.9 GB
  ([Start time](../docs/deployment.md#start-time)).
- Effect: the daemon does not serve. Producers with a spool keep their records.
- Diagnose: the file is the one with the highest number in `segment_store_path`:
  `sudo ls /mnt/xfs-2/sparrow/store-live/segments | grep 'gts$' | sort | tail -1`. When the journal names a file, it
  must be the same one.
- Recover: stop the unit, then move that file and the `.receipts` file of the same number out of the
  directory. Keep both: the file is the only copy of its records unless the archive has it. Start the image
  that ran before.

  ```bash
  sudo deploy/stop.sh
  sudo install -d -m 0700 -o sparrow -g sparrow /mnt/xfs-2/sparrow/damaged
  sudo mv /mnt/xfs-2/sparrow/store-live/segments/NUMBER.gts \
      /mnt/xfs-2/sparrow/store-live/segments/NUMBER.receipts /mnt/xfs-2/sparrow/damaged/
  sudo deploy/start.sh --rev REV
  sudo deploy/check.sh
  ```

- After an `oom-kill` nothing has confirmed the damage. If the start fails in the same way without the file,
  stop the unit, put both files back before any start succeeds, and look for another cause.
- The store then serves every other segment and takes new records. **It does not report the loss of a segment that
  was open at the crash:** a search over its time finds nothing and names no gap. Record the number of the
  file and its time range. The number is a time in Unix milliseconds, at or shortly before the first record. A
  segment that was closed and is in the catalogue is reported as damaged.
- Keep the file, and do not put it back after a start without it. The store then refuses it at any
  position, and the daemon is down again.

## Rollback

Before rolling back to an image that predates expanded import admission,
complete the [journal drain](#roll-back-expanded-import-journal-admission).

- When: a new image misbehaves after `restart.sh`. `restart.sh` itself starts the image that ran
  before when the old daemon does not stop cleanly, when the image links cannot be switched, and
  when the selected image does not come up within one schema, with `--rollback` too. Its last line
  names the state it leaves (`deploy/README.md`, "Upgrades and rollback").
- If the old image does not serve in time either, the links name it. systemd keeps a daemon that
  runs, and retries one that crashed. It can still be replaying its log: read
  `systemctl status sparrow.service` and the journal before any stop. A daemon that refuses the
  store exits with 78, which systemd does not retry, and the service is down
  ([Refused open](#refused-open)). When the new image changed the store, go forward with
  `sudo deploy/restart.sh --rev REV` and the revision of the new image; `--rollback` moves further
  back.
- If the last line says that the daemon is `waiting to` do something, the daemon runs and does not
  serve. Clear the named condition; do not restart it ([Start waiting](#start-waiting)).
- These outcomes leave the unit stopped, because no start is safe or possible:
  - A daemon reports another store identity. Compare `data_dir` in the configuration and its mount
    with the store that is expected before any start.
  - The new image cannot run, and the old image cannot read what it can have written: a store of a
    higher schema, or a segment file of a newer version. Correct the cause and start the new image
    with `sudo deploy/start.sh`, or install a corrected image with
    `sudo deploy/restart.sh --rev REV`.
  - The image links can be neither switched nor restored. Correct the cause, such as a read-only
    filesystem, then name the image with `sudo deploy/start.sh --rev REV`.
- A unit that was stopped before `restart.sh` stays stopped when the switch fails.
- From the stop of the old daemon on, `restart.sh` runs to its outcome. Ctrl-C, a lost connection and
  a closed output pipe do not interrupt it. If the output is lost, read the state with
  `sudo deploy/check.sh`.
- If the unit is between automatic retries, stop it with `sudo deploy/stop.sh`.
  See [Crash recovery](#crash-recovery).
- Do: `sudo deploy/restart.sh --rollback`. It verifies the previous pair runs,
  stops through the drain, swaps the links (the bad pair becomes `.previous`),
  starts and checks the store identity.
- Limit: an image cannot undo a store-format upgrade its successor made (the store fence).
  `start.sh` and `restart.sh` therefore refuse an image whose schema number
  (`sparrowd-schemaN-REV`) is lower than the current image's, before stopping
  anything. There is no backup to restore: a format-changing upgrade has no undo, so stay on
  the new image and fix forward. The one exception is a copy of the closed store taken with
  `deploy/copy-on-write.sh copy SOURCE DEST` before the switch (`deploy/README.md`, "Upgrades and rollback"). The kept previous image and the link swap are all an
  upgrade relies on: an older image refuses a store a newer schema has opened.
- Limit without a schema change: a move to a PurRDF revision can keep the
  schema but advance the store's RDF profile at the first open. An image
  built before it then refuses with `RDF profile changed`, and the schema
  check does not catch this. `restart.sh --rollback` then returns to the image that ran before
  and exits with 3.
  The same holds for the segment files: an image with PurRDF 5.1.3 or later writes a header
  that an image with 5.1.2 or earlier does not support. Such an image refuses to start when a
  crash has cut the newest file, where the newer image repairs it
  ([Segment format](../docs/segment-format.md#13-compatibility-migration-and-rollback)).
  `start.sh` and `restart.sh` read the versions of the files and refuse such a rollback, with
  the running daemon unchanged. Take the copy of the closed store before the first start of the
  newer image.
- Reversible: yes; `--rollback` again swaps forward.

### Roll back expanded import journal admission

The earlier writer rejects `max_import_journals` during config parsing and
refuses reclamation with more than sixteen journal rows. Drain with the current
writer. Finish ordinary imports or cancel them as their owning caller. Finish
or reconcile managed consume claims through the consume workflow, then let
reclamation release the slots.

Quiesce new import starts while draining, or restart the current image with
`max_import_journals = 16` to enforce the lower admission limit. Verify
`import_journals.active` in `sparrow SOCKET status` is at most sixteen while
new starts are quiesced or the lower limit is active. Omit
`max_import_journals` from the config before starting the older image.

## Forwarder image

`deploy/journal-switch.sh` moves `sparrow-journal@system.service` to a kept forwarder image, and back.
`restart.sh` does not move it, so after a daemon switch the forwarder keeps its image until this script runs.

- When: the forwarder runs an image other than the one a switch names, or a forwarder image misbehaves.
- What it does: it verifies the image, places it under `/usr/local/libexec/sparrow`, stops the unit, points
  `sparrow-journal` at the new image and `sparrow-journal.previous` at the old one, and starts the unit, also
  when the unit was stopped or failed before. It does not write the cursor or the spool under the `state_dir`
  of `/etc/sparrow/journal.toml`; the forwarder does.
- What it accepts: the forwarder stays up on one process until its second report of its counts, about a minute
  after the start and at most 120 seconds. That report has `"held":null` and more confirmed entries
  than the first one. The cursor is at or after the position before the switch. The script
  prints the counts and, when there is a cursor, the last forwarded entry.
- Before a switch: the daemon must run and take entries. Without it no image is accepted, the old one included.
- Exit 0: the requested image runs. Exit 3: the switch failed, and the old image runs again. The last line gives
  the reason. A line about `sparrow-journal.previous` before it means that the rollback link was not put back.
  Exit 1: refused before the stop, or the last line states what is left.
- After exit 3: `journalctl -u sparrow-journal@system.service -b --no-pager | tail -50` shows why the new image
  failed. Correct the cause, then run `sudo deploy/journal-switch.sh --rev REV` again.
- After exit 1 with the unit named in the last line: `systemctl status sparrow-journal@system.service` and
  `readlink /usr/local/libexec/sparrow/sparrow-journal` show the state and the image. Correct the cause that
  the line names, such as a full or read-only file system. When the link names the wrong image, run
  `sudo deploy/journal-switch.sh --rev REV` with the image that worked; it also starts a stopped unit. When the
  link names the right image, run `sudo systemctl start sparrow-journal@system.service`.
- A cursor behind its earlier position makes the forwarder send entries again. The script returns to the old
  image and does not correct the cursor. When the old image is refused for the same reason, it still runs.
- Reversible: yes; `sudo deploy/journal-switch.sh --rollback` returns to the previous forwarder image.

## Store in the old layout

Restart refuses a store whose directory lacks the no-copy-on-write attribute, or that holds a file
with copy-on-write. It stops before the daemon is stopped and changes nothing. Restart does not
convert a store, and no script in this repository converts one.

Do not set the attribute or rewrite files in the store by hand while the daemon runs. A store in
the old layout is changed only under an authorized window, by its owner.

## Watch root missing, replaced or unreadable

- Symptom: the journal names `configured consume root changed`,
  `watch root was replaced`, or
  `claim directory must be owned by the daemon and mode 0700`, `watch list`
  shows a `failure` on that watch alone, or files stay in a root without being
  consumed. The daemon and the other watches keep running, and the watch is
  retried every minute at most. A root missing when the daemon starts is the same
  case: the daemon starts and serves, reports that watch, and the watch begins
  when the root appears.
- Diagnose: `sparrow /mnt/xfs-2/sparrow/store-live/rpc.sock watch list`;
  `ls -la /mnt/xfs-2/sparrow/intake-live/NAME /mnt/xfs-2/sparrow/intake-live/NAME/.sparrow-inflight`;
  `getfacl /mnt/xfs-2/sparrow/intake-live/NAME`. A file the daemon cannot read is mode 0600
  or not in the `sparrow` group.
- Recover: no restart is needed: the watch resumes by itself within a minute
  of the exact root being restored. Recreate a missing root with plain `mkdir`
  as a member of `sparrow`. A replaced root with pending claims must be restored to the
  original directory (the claim binds its inode); never discard
  `.sparrow-inflight`. A root that lost group access: `sudo systemd-tmpfiles
  --create sparrow.conf` restores the parent; fix the root itself with
  `sudo chmod 0770 DIR` followed by
  `sudo setfacl -m g:sparrow:rwx,m::rwx,d:u::rwx,d:g::---,d:g:sparrow:rwx,d:m::rwx,d:o::--- DIR`
  (no setgid bit: the claim directory must stay exactly 0700). Make an unreadable waiting file
  readable with `sudo chgrp sparrow FILE && sudo chmod 0640 FILE`.
- Reversible: yes.

After a store is replaced, a watch refused with `reconciliation required` because its root's `.sparrow-inflight` holds claims of the discarded store is recovered by moving that directory by literal path to a sibling outside the watched root, registering the watch again, and deleting the moved directory once its first publish completes.

## Stale socket

- Symptom: `rpc.sock` exists while the unit is stopped.
- Do nothing by hand. The next start takes the store's exclusive lock first and
  only then removes a socket nobody listens on. Never remove the socket until
  the previous owner is proven terminal.

## Archive share unavailable

- Symptom: the journal has `sparrowd: archive pass failed; the watermark did not move`
  followed by an I/O error, a missing archive directory, a `STORE_ID` naming another store or a
  directory with content but no `STORE_ID`, or "archive directory ... is not on its expected
  mount".
- Effect: none on ingestion. The archive worker runs on its own thread and the daemon starts and
  serves without the share; the store keeps what it could not archive and the watermark does not
  move, so nothing is retired before it is archived. The disk budget and the free-space floor
  then apply as usual.
- "Not on its expected mount" means the archive directory is on the same device as `/`, or on a local
  filesystem of the same type as `/`'s (the message names which): the share is not mounted and
  its mount point is an ordinary local directory. The worker wrote, moved and
  deleted nothing. Never create the archive on the local disk instead.
- Diagnose: `findmnt -T /<archive-dir>` must show `nfs4` from
  `nas.example:/export/archive`.
- Recover: restore the mount. The next pass retries by itself. The default
  unit and profile need explicit access to the configured archive path.
  [Archive configuration](../docs/deployment.md#archive-and-backups)

## Exposure

`systemd-analyze security` scores `sparrow.service` 1.6, under the target of
2.0.
Each remaining item and why it stays:

| Unit | Item | Why |
| --- | --- | --- |
| all | `RootDirectory=`/`RootImage=` | The daemon and helpers use the host's libraries; `ProtectSystem=strict` makes the host read-only to them instead. |
| all | `RestrictAddressFamilies=~AF_UNIX` | The private socket and the journal are Unix sockets. |
| all | `PrivateUsers=` | The daemon's port 518 needs the bind capability in the host's user namespace, and every unit reads or writes files whose real owners must stay mapped (the store, the roots, the producers' files). |
| all | `DeviceAllow=char-rtc:r` | Added by `ProtectClock=yes` itself; read-only clock access. |
| `sparrow` | `PrivateNetwork=`, `RestrictAddressFamilies=~AF_(INET\|INET6)`, `IPAddressDeny=` | The public Cap'n Proto listener on 0.0.0.0:518 serves remote agents on any trusted network; CHAP guards it. |
| `sparrow` | `AmbientCapabilities=`, `CAP_NET_BIND_SERVICE` | Binding port 518; the bounding set holds nothing else. |
| `sparrow` | `RestrictSUIDSGID=` | systemd implements it with a seccomp rule that cannot inspect `openat2`'s mode, so it refuses `openat2` outright, and the daemon needs `openat2` to open files beneath a consume root without following symlinks. `NoNewPrivileges=yes` makes a setuid file inert, and the daemon creates every file with a fixed mode. |

Hardening settings that the units do not use, and why:
`StateDirectory=`, `RuntimeDirectory=`, `CacheDirectory=` and `LogsDirectory=`
on `sparrow.service`, because the store is `/mnt/xfs-2/sparrow/store-live`, the
daemon keeps no runtime or cache files and it logs to the journal; `WatchdogSec=`, because the
daemon does not implement the systemd notification protocol (`Type=exec`).
