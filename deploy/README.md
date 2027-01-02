<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Deploying Sparrow

## Shippers

One shipper runs: `sparrow-ship-files` (`bin/sparrow-ship-files-schemaN-REV`, installed by
`deploy/install-ship-files.sh`), a user unit started by `sparrow-ship-files.timer`. It reads the
sources in `~/.config/sparrow/ship-files.toml`, the unit-spool and Katamari spool directories among
them, and delivers each complete record to the daemon's producer socket. Its `reserved_roots` list
names the daemon's consume roots; `sparrow-ship-files --check` refuses a source that lies under
one, so no record reaches the store twice.

A source with `delete_acknowledged = true` deletes a finished file in two passes once the intake has
acknowledged its last byte; no file, empty or not, is deleted on the pass that first sets it aside.
A writer that keeps the old file open across both passes can lose an append that the shipper does
not count. The delete follows the intake's receipt, and the segment store syncs on an interval, so a
host crash inside that interval can lose the last interval of bytes already shipped; the daemon's
count of records of unknown durability is the only account of that loss. A source whose directory
does not exist is skipped and counted in the pass's `sources_skipped`. The mechanism is stated in
[docs/deployment.md](../docs/deployment.md#deleting-acknowledged-files). A spool is never the only
copy: the journal keeps each line until it rotates.

## Journal forwarder

`sparrow-journal@system.service` sends the system journal to the daemon under the source
`journal.system` ([contract](../docs/interfaces.md#systemd-journal-forwarding)). It carries the
output of every unit on the host except those in `exclude_units`, less the exceptions in
`forward_units`. Before the first start, list there
every unit whose journal can hold private text: what is sent cannot be recalled. The template carries a
placeholder in that list, and the forwarder refuses to start until it is replaced. It runs as the daemon's account, because the ingest socket
refuses the diagnostic mapping that it defines and that account reaches the private socket.
It starts at the tail of the journal and imports no earlier history. `install.sh` copies the unit;
the image, the configuration and the start are separate steps:

```bash
sudo install -m 0755 bin/sparrow-journal-schemaN-REV /usr/local/libexec/sparrow/
sudo ln -sfn sparrow-journal-schemaN-REV /usr/local/libexec/sparrow/sparrow-journal
sudo install -m 0640 -g sparrow deploy/config/journal.toml.example /etc/sparrow/journal.toml
sudo install -m 0644 deploy/systemd/sparrow-journal@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now sparrow-journal@system.service
```

Edit `exclude_units` in the installed file before the last command. Set `socket` there when the daemon's `data_dir` differs. Once a minute the unit
logs its counts: `confirmed` rises and `held` is null while it delivers. To stop it, run
`sudo systemctl disable --now sparrow-journal@system.service`. The cursor and the spool stay in
`/var/lib/sparrow-journal`, so a later start resumes where it stopped. The daemon needs no restart
in either direction.

The forwarder keeps its image when the daemon switches. `sudo deploy/journal-switch.sh --rev REV` moves it to a
kept image and keeps the old one as the rollback; `--rollback` moves it back. Its cursor and spool are kept.
See RECOVERY.md, "Forwarder image". `tests/journal-switch.sh` checks the script with stub images.

## Window: first start on an empty segment store

The window starts the installed system daemon, `sparrow.service`, on a new segment store beside the
existing one. It stops the development user unit first and restarts it on the way back. It does not
install or enable the file shipper.

When the new store replaces one that producers send to, save its sources first
([Replacing a store](#replacing-a-store)).

`deploy/window-start.sh --rev REV --store DIR --archive DIR [--rehearse]` requires:

- `--store DIR`: an absent directory on the state volume, `/mnt/xfs-2/sparrow/store-live` for the
  live store. The installed unit grants that path (`ReadWritePaths=`), and the start refuses any other
  store the unit does not grant. The store is the daemon's `data_dir`, owned by the `sparrow` account,
  and its private socket is `DIR/rpc.sock`. Linux allows a Unix socket path of 107 bytes, so the start
  refuses a `DIR` that makes `DIR/rpc.sock` longer.
- `--archive DIR`: a directory on an NFS mount, written to the `[archive]` table. The start creates it
  when absent, as the `sparrow` account with mode 0700, and checks that it is owned by that account.
- `--rev REV`: the commit whose `bin/` candidates `make install-bin` built; the tree must be clean.
- `--rehearse`: runs every check, prints each as `PASS` or `FAIL`, and changes nothing.

Every check runs before the first change. A check that fails refuses the start with its `FAIL` line.
The checks cover the candidate images, the one release lexicon bundle installed under
`/usr/local/share/sparrow`, the new store and socket path, the NFS archive, the groups `sparrow` and
`sparrow-ingest`, the generated configuration (it passes the candidate's `sparrowd --check-config`),
the links the start may move, and that `sparrow.service` is stopped.

The configuration is generated from `deploy/config/server.toml.example`, with the new store, the new
archive, the installed lexicons and the ingest socket endpoint in group `sparrow-ingest`. It has no
development consume watches and no TCP endpoint. It is installed at `/etc/sparrow/server.toml`,
owned `root:sparrow` with mode 0640.

A live start then runs its privileged steps under `sudo`. It stops the development unit, installs the
configuration and the store directory, and runs `deploy/start.sh --rev REV`, which installs the images
under their stable names and starts `sparrow.service`. It then checks `status` over the socket and that
the unit is active. Before its first change, the start records the development unit's state, the
configuration (kept as a root-owned backup beside the record), and every link it may move, in
`~/.local/state/sparrow-window/window-REV.state`.

Any failure after the first change runs `deploy/window-revert.sh --rev REV`. It stops
`sparrow.service`, restores the configuration and links, removes the candidate images for REV, and
restarts the development unit when it was running at the start. It runs on any exit, so no failed step
leaves both daemons down. The new store is kept.

`deploy/tests/window-rehearsal.sh` runs the rehearsal, the two refusals and the way back against stub
images, a stub `systemctl`, `findmnt` and `sudo`, and a scratch prefix and HOME. It does not run the
live start, which needs root.

## Shard release

Install matching binaries and provision separate local state and NAS roots. Verify fresh identities and log coverage before enabling sources. See the [reset runbook](../MIGRATION.md) and [layout](../docs/deployment.md#shard-deployment).

The commands below apply only to the database release.

---

## Current binary reference

This directory holds example material for running Sparrow on a Linux host: the
systemd units, the AppArmor profile, configuration templates, the helper
scripts and these documents. Treat every path, user name and address as a default
to review and adapt. On a fresh host, this directory and a clone of the repository
are enough to deploy the service (the store itself is not recovered by them: Sparrow keeps
no backup of it). To build new images, and for the lexicon bundle and the recovery probe, step 2
needs the build prerequisites of step 1 and network access to the PurRDF
source that `Cargo.lock` names, or a copy of another host's `./bin`. Secrets are never kept here; [Secrets](#secrets) names where each one
lives.

| Path | Contents |
| --- | --- |
| `README.md` | This guide: from a scratch clone to a running, verified service. |
| `RECOVERY.md` | Failure modes, how to diagnose and recover each, rollback, exposure. |
| `MANUAL.md` | Running the daemon by hand without systemd, with the unit's environment. |
| `install.sh` | Idempotent install of everything below onto the host; prints what changed. |
| `start.sh`, `stop.sh`, `restart.sh` | The lifecycle scripts; `restart.sh --rollback` swaps back. |
| `uninstall.sh` | Removes what `install.sh` installed and gives the store and intake to the account that runs a user unit. |
| `user-unit-upgrade.sh` | The image switch of a host that runs Sparrow as user units ([User-unit hosts](#user-unit-hosts)). |
| `journal-switch.sh` | The image switch of the journal forwarder; `--rollback` swaps back. |
| `check.sh` | Post-deploy verification. |
| `activate-sources.sh` | Activation of producers, one source after the other, each proven by a record in the store. |
| `source-list.py` | The sources of a store, saved before [its replacement](#replacing-a-store) and compared after it. |
| `test-instance.sh` | A disposable unprivileged test instance for rehearsing the scripts. |
| `lib.sh` | Code shared by the scripts above. |
| `systemd/` | `sparrow.service`, `sparrow-journal@.service`. |
| `systemd/user/` | User units: `sparrow-ship-files.{service,timer}`, `sparrow-spool@.service`, `katamari-journal-spool.service`, and the `sparrow.service.d/limits.conf` drop-in. |
| `apparmor/sparrow` | The daemon's AppArmor profile, enforce mode. |
| `config/` | Templates: server, shipper (`ship-files.toml.example`), journal forwarder (`journal.toml.example`), watch, sysusers and tmpfiles configuration. |
| `libexec/` | `sparrow-unit-spool` and `katamari-journal-spool`, the journal spools. |
| `tests/` | Checks of the deploy scripts that need no host state; each prints PASS or names its failure. |

The units are the source of truth. The scripts are thin wrappers over them
and over the kept images in `./bin`.

## Deployment requirements

- `sparrow.service` is a system unit running as the `sparrow` user and group.
- The live store is on the state volume: the store is `/mnt/xfs-2/sparrow/store-live` and its
  socket `/mnt/xfs-2/sparrow/store-live/rpc.sock`. The segment store is `/mnt/xfs-2/sparrow/store-live/segments`,
  inside the store directory that the unit and the AppArmor profile grant. The live intake is
  `/mnt/xfs-2/sparrow/intake-live`. `deploy/config/tmpfiles-sparrow.conf` lays out both, and
  `deploy/lib.sh` names them for `install.sh` and `uninstall.sh`. Their parent `/mnt/xfs-2/sparrow`
  must be owned by root with group `sparrow` and mode 0750: `systemd-tmpfiles` refuses to create the store
  and intake under a parent that an unprivileged account owns ("unsafe path transition"), and `install.sh`
  refuses with that reason. An account that needs the parent, such as one that runs a user-unit
  store beside it, gets `setfacl -m u:ACCOUNT:rwx` on it.
- Sparrow is not real time. It runs ahead of ordinary work on the host: nice -20,
  best-effort IO priority 0, OOM score adjustment -900, real-time scheduling
  refused.
- The public Cap'n Proto listener on port 518 stays. The unit grants the bind
  capability as an ambient capability; no file capability is set on images.
- Only the administrator reaches the private socket, for the CLI and administration, through a
  group, with filesystem ACLs where they help.
  An account that only queries the store is a member of `sparrow-query` and uses the query
  socket ([Query socket](../docs/deployment.md#query-only-group-socket)).
  Producers ingest through the ingest-only group socket
  ([Ingest socket](../docs/deployment.md#ingest-only-group-socket)), never the private socket; this
  directory does not configure it.
- Sparrow backs up nothing except the age-out to GTS files on a network share: the archive worker
  writes aged-out segments under `[archive] dir` (`/<archive-dir>` below) and
  never to a local disk; no Sparrow backup is ever written to a local disk. Sparrow takes no online
  store backup. The daemon refuses to start without an `[archive]` table, and the shipped
  configuration has the placeholder `/<archive-dir>`: set `dir` to a directory inside the mounted
  share and grant it in the unit and profile before the first start (see
  [Archive status](../docs/archive-format.md#archive-status)). The worker refuses a directory that
  is on the root filesystem's device, or on a local filesystem of the root's type (an unmounted
  share), and one whose `STORE_ID` names another store or which holds content but no `STORE_ID`.
  It writes `STORE_ID` itself into an empty directory on its first pass. A file naming another
  store means `dir` is that store's archive or the wrong mount. `dir` must be a directory inside
  the share, never the mount point itself.

## Layout

The system unit's store has copy-on-write off. `install.sh`
sets the btrfs no-copy-on-write attribute on the store while it is empty, so every file
created in it inherits it. Restart refuses a store in the old layout, one that lacks the attribute or
holds files with copy-on-write. It does not convert the store
([RECOVERY.md](RECOVERY.md#store-in-the-old-layout)). The store gives up
btrfs checksums and compression; its own digests and compression cover both.

A user-unit store keeps copy-on-write, and the user-unit switch does not require
either state. The measured comparison of the two states on the same load found
no difference in bytes on disk, and no consistent difference in write time: on
1,500 JSONL records (192 MB apparent), allocated bytes agreed within 17 KB, and write
time was 127 s with copy-on-write and between 188 s and 454 s without. The switch
records the attribute at start, and a store that keeps copy-on-write is copied byte
by byte for `--keep-copy`.

| Path | Owner, mode | Contents |
| --- | --- | --- |
| `/usr/local/libexec/sparrow/sparrowd-schemaN-REV` | root, 0755 | Daemon images, one per revision, never overwritten: `N` is the client schema version, `REV` the short Sparrow commit. |
| `/usr/local/libexec/sparrow/sparrowd` | link | The selected daemon image; `sparrowd.previous` is the rollback. |
| `/usr/local/libexec/sparrow/sparrow` | link | The matching CLI image; `sparrow.previous` is the rollback. |
| `/usr/local/bin/sparrow` | link | The CLI on `PATH`, through the link above. |
| `/usr/local/share/sparrow/lexicons-PURRDF_REV/` | root, 0755 | The five native CBOR lexicons; `PURRDF_REV` is the full PurRDF commit the images were built against. |
| `/usr/local/share/doc/sparrow/deploy/` | root, 0644 | Copies of these documents. |
| `/etc/sparrow/server.toml` | root:sparrow, 0640 | The daemon's configuration. |
| `/etc/sparrow/watches/` | root:sparrow, 0750 | The applied watch definitions. |
| `/etc/sparrow/tcp.secret` | root, 0600 | The CHAP secret (see [Secrets](#secrets)). |
| `/mnt/xfs-2/sparrow` | root:sparrow, 0750, with an ACL entry for any other account that needs it; not managed by `install.sh`, which refuses until it is root's | The parent of the store and intake. |
| `/mnt/xfs-2/sparrow/store-live` | sparrow, 0710, laid out by tmpfiles, no copy-on-write on an xfs volume | The store and `rpc.sock` (0660). |
| `/mnt/xfs-2/sparrow/store-live/segments` | sparrow, 0700, created by the daemon | The segment store: segment files and their `identity`, `lock` and `state` files. |
| `/mnt/xfs-2/sparrow/intake-live` | sparrow, 0770, default ACL `group:sparrow:rwx`, laid out by tmpfiles | The parent of the consume roots. |
| `/mnt/xfs-2/sparrow/intake-live/NAME` | the member who made it (plain `mkdir`), 0770, ACL `group:sparrow:rwx` | One consume root per watch. |
| `/run/sparrow-query` | sparrow:sparrow-query, 2750, laid out by tmpfiles | The query socket `query.sock` (0660), when configured. |
| `/mnt/xfs-2/sparrow/syslog-spill` | sparrow, 0700; only for a TCP syslog listener, see [the install steps](../docs/deployment.md#syslog-tcp-listener-install-steps) | The frames a TCP syslog listener held at a stop. |
| `/<archive-dir>` | on the network share (NFSv4), 0700; create it once, owned by the daemon's user | The archive worker's per-store directories and the `STORE_ID` file. |
| `/etc/systemd/system/sparrow*.service` | root, 0644 | The units, from `systemd/`. |
| `/etc/apparmor.d/sparrow` | root, 0644 | The profile, from `apparmor/`. |
| `/etc/sysusers.d/sparrow.conf`, `/etc/tmpfiles.d/sparrow.conf` | root, 0644 | The user, groups and layout, from `config/`. |

When the store's volume shares a device with other trees (for example `/home` on the same
btrfs device), filling them fills the store's device
([RECOVERY.md](RECOVERY.md#a-shared-filesystem-fills-and-durability-latches)).

## Secrets

- The shipped unit loads no credential, and the shipped configuration has no TCP
  listener. To enable the public listener on a host, put the CHAP secret at
  `/etc/sparrow/tcp.secret` (root, 0600, 32 random bytes), add a unit drop-in
  `/etc/systemd/system/sparrow.service.d/tcp.conf` with
  `LoadCredential=tcp.secret:/etc/sparrow/tcp.secret`, and uncomment
  `rpc_tcp_address` and `rpc_tcp_secret_file` in `/etc/sparrow/server.toml`. systemd
  then hands the daemon the credential `/run/credentials/sparrow.service/tcp.secret`
  (mode 0400, owned by `sparrow`). The daemon refuses a secret file with any group or
  other permission bit, so it cannot be shared through a group or an ACL.
- Every remote agent host keeps its own private copy, mode 0600, passed with
  `sparrow --secret-file PATH tcp://ADDRESS:518 COMMAND`. The administrator's copy is
  `~/.config/sparrow/tcp.secret`.
- Custody: the secret is generated on the host, never committed, never kept in
  this directory, and never passed on a command line. Rotating it means
  replacing the file, restarting the service and replacing every remote copy.
  Anonymous peers can use the [producer operations](../docs/interfaces.md#producer-contract-sparrow-producer1).
  TCP reads and administrative operations require a CHAP session.

No other credential exists. The Unix socket admits members of the `sparrow`
group without a secret, and the query socket admits members of `sparrow-query`.

## Permissions

The modes, ACLs and the writers' umasks are designed together, because an
explicit `chmod` or a umask can cancel an ACL grant. The rules:

- The store `/mnt/xfs-2/sparrow/store-live` and its socket are reached through the owning
  group. The daemon sets the store to 0710 and the socket to 0660 every time
  it starts, so a member of `sparrow` can connect and cannot list or read the
  store. The unit's `UMask=0077` keeps every store file owner-only. There is no
  ACL on the store: the daemon's own `chmod` would reset the ACL mask and cancel
  it.
- The segment store `/mnt/xfs-2/sparrow/store-live/segments` is the daemon's alone: it creates the
  directory 0700 inside the store. Reads of its records go through the socket.
- Membership of `sparrow` is full local administration of Sparrow: the Unix
  socket admits every operation. The administrator (`config/sysusers-sparrow.conf`) is the
  member, for the CLI and administration. Do not add a
  producer to the group: producers belong on the ingest-only group socket
  ([Ingest socket](../docs/deployment.md#ingest-only-group-socket)).
- Membership of `sparrow-query` grants reads of every record in the store and no change to it.
  The daemon refuses each write and administrative operation on
  `/run/sparrow-query/query.sock`. Add an account that investigates logs to this group, and not
  to `sparrow`.
- `/mnt/xfs-2/sparrow/intake-live` carries a default ACL with a named entry for the `sparrow`
  group. A root made with plain `mkdir` by any member therefore grants the
  group `rwx` whatever that member's umask, and the daemon can claim and
  delete its files. Never make a root with `install -d` or `mkdir -m`: their
  explicit mode resets the ACL mask and takes the daemon's access away. The roots
  carry no setgid bit, because the daemon's claim directory
  (`.sparrow-inflight`) must be exactly 0700 and a setgid parent would pass
  the bit on. The daemon creates that directory and its lock (0600) with
  explicit modes, which the inherited ACL's mask follows, so its ownership
  checks still pass.
- `/run/sparrow-ingest` gives the account of `--producer-account` entry to the directory, and
  carries a default ACL that gives it read and write access to each socket the daemon binds there.
  The entry in `/etc/tmpfiles.d/sparrow-ingest.conf` has the type `a`, which sets the ACL of the
  directory only. Never change it to `A`: that type is recursive, and each time the host applies
  its folder rules it takes write access to the running socket away. `install.sh` reads the access
  list of a running socket and refuses when the account cannot write to it.
- `systemd-tmpfiles` re-asserts the modes, owners and ACLs of the store and the
  intake parent at
  boot from `/etc/tmpfiles.d/sparrow.conf`. Each root keeps what `mkdir` and
  the inherited ACL gave it.

## Priority

Sparrow runs at nice -20, best-effort IO priority 0 and OOM score adjustment -900, with
real-time scheduling refused, so under contention other work slows and Sparrow does not;
when Sparrow is idle nothing is taken from other work. It keeps `IOWeight=20` and
`CPUQuota=100%`, so an ingest backlog cannot crowd out the host's other services; a user unit
has `CPUQuota=300%` from the drop-in `systemd/user/sparrow.service.d/cpu.conf`, which the stopped
window installs. To place it
in a slice with its own weights, add `Slice=` in a drop-in; the unit sets none. The shipper's
user unit is bounded at 512 MiB (`MemoryMax=`).

## From a scratch clone to a running service

Every command below is run from the repository root unless it says otherwise.
Commands prefixed with `sudo` need root.

### 1. Host prerequisites

- Linux with systemd 256 or newer, AppArmor enabled (`aa-enabled` prints
  `Yes`) and cgroup v2. btrfs is preferred, because images are reflinks.
- Packages: `git` 2.54 or newer (for `make install-hooks`), `b3sum`, `tar`, `capnp` (Cap'n Proto compiler), `python3` 3.11 or
  newer, `util-linux` (`flock`, `setpriv`), `acl`, `apparmor`, a C/C++ compiler
  and `clang` (RocksDB and bindgen), and Rust 1.101.0 or newer through `rustup`
  for the helper census and build.
### 2. Clone and build the kept images

Clone Sparrow and the sibling PurRDF repository. Cargo uses its locked
registry packages. The checks and lexicon bundle use the PurRDF revision in
`registry/compatibility.toml`.

```bash
git clone https://github.com/Blackcat-Informatics/sparrow.git
cd sparrow
git clone https://github.com/Blackcat-Informatics/purrdf ../purrdf
make install-census
make install-hooks
make check
make install-bin
ls -l bin/
```

`make install-bin` refuses an uncommitted tree. It builds the daemon,
CLI and recovery probe in the `image` profile of `Cargo.toml` and copies them into `./bin` as
`sparrowd-schemaN-REV`, `sparrow-schemaN-REV` and
`sparrow-recovery-schemaN-REV`, with the lexicon bundle as
`bin/lexicons-PURRDF_REV/`. `./bin` is ignored by Git. A cold release build
takes several minutes (docs/deployment.md, "Kept images"); `make check`
takes longer. The recovery probe stays in `./bin`; RECOVERY.md
uses it from there.

### 3. Install

```bash
sudo deploy/install.sh --archive /<archive-dir>
```

`--archive DIR` names the archive directory: it is written into a new
`/etc/sparrow/server.toml`, and the install grants it through a unit drop-in and
the AppArmor local include `/etc/apparmor.d/local/sparrow`. The drop-in,
`/etc/systemd/system/sparrow.service.d/archive.conf`, is rendered from
`config/archive.conf.example` by `render_archive_dropin` in `lib.sh`, which replaces
its `/<archive-dir>` placeholder with DIR. `tests/archive-dropin.sh` checks the rendering. DIR must be an absolute
path inside the mounted share. An existing configuration must already name it.

It creates the `sparrow` user and group, the `sparrow-query` group,
lays out the store and intake with their modes and ACLs, creates `/etc/sparrow` and
installs the configuration templates where no file exists, then installs the
units, loads the AppArmor profile, installs the images, lexicons and
these documents, reloads systemd and enables the service. It
starts nothing. A repeat install changes only what differs and prints what
it changed. Stop the daemon through its drain before installing a changed
AppArmor profile. Move an existing store layout to the example
paths before installing these units and profile. See [Moving a store](#moving-a-store).
Add the administrator to the group (`sudo usermod -aG sparrow ADMIN`) and log in again so the
membership applies.

Every check that can refuse runs before the first change: the image pair and
lexicon bundle in `./bin`, an installed image or bundle of the same name that
differs, the installed layout, the daemon state before a profile replacement,
and the secret's owner and mode. A
refusal lists every problem and changes nothing. A failure after that point
lists what had changed.

### 4. Configure

Generate the CHAP secret, once per host, when the TCP listener is enabled:

```bash
sudo sh -c 'umask 077; head -c 32 /dev/urandom > /etc/sparrow/tcp.secret'
sudo stat -c '%U %a' /etc/sparrow/tcp.secret
```

Skip this step while the TCP listener is off, which is the shipped configuration.
When it is on, expect `root 600`. Then edit `/etc/sparrow/server.toml`: replace `REV` in
`text_lexicon_dir` with the installed bundle's suffix (`ls
/usr/local/share/sparrow`), and review the budgets. A configuration that `install.sh` created
sets `segment_store_path = "/mnt/xfs-2/sparrow/store-live/segments"`, so intake takes the segment route. Add that
line to a configuration that predates it; `install.sh` names the missing key, and refuses any
other `segment_store_path`, because the unit and profile grant no directory outside the store. The server file refuses the removed
`backup_root` and `backup_keep` keys; Sparrow takes no online backup.

### 5. Intake roots and watches

For each producer that hands over finished files, choose a name, make its
consume root and apply its watch:

```bash
mkdir /mnt/xfs-2/sparrow/intake-live/NAME
sudo install -m 0640 -g sparrow deploy/config/watch.toml.example /etc/sparrow/watches/NAME.toml
sudoedit /etc/sparrow/watches/NAME.toml
```

Run the `mkdir` as an administrator (a member of `sparrow`), not as root, and
without `-m`. Set `id`, `root`, `source` and `format` in the watch definition. Watches are applied once
the service runs (step 7).

### 6. Start

```bash
sudo deploy/start.sh
```

It installs the newest image pair from `./bin` (if `install.sh` has not),
verifies that both images run on this host and that the configuration names a
socket inside the store and the five lexicons, points the links at the pair,
starts `sparrow.service` and waits until the daemon answers on its socket. It
ends with a receipt: unit state, process, images, store identity, schema,
pressure phase, durability and the number of watches.

### 7. Apply watches, verify

```bash
for watch in /etc/sparrow/watches/*.toml; do
    sparrow /mnt/xfs-2/sparrow/store-live/rpc.sock watch put "$(basename "$watch" .toml)-$(date -u +%Y%m%dT%H%M%SZ)" 0 "$watch"
done
sudo deploy/check.sh
```

Run this as the administrator in a new login session, so that the `sparrow` group
membership from step 3 applies; `sparrow` is on `PATH` through the
`/usr/local/bin/sparrow` link that `install.sh` made. The first argument after
`put` is a fresh request ID; keep it if the call must be retried. `check.sh` exits 0 when every
check passes: the unit, the installed image against the kept one and the running process, a
connection to the ingest socket, socket and store modes, pressure, durability, no batch stored
without its receipt since the daemon started, store identity, each watch's root, the unit's
security exposure and AppArmor confinement with no denials.
Exit 2 means that nothing failed but a check could not be made: it needed root, or the kernel can
have dropped audit lines since the start, so that its log does not show that there was no denial.

### 8. Activate the sources

Activate the producers in groups, the first one small. Name each source with the unit that delivers it:

```bash
sudo deploy/activate-sources.sh journal.system=sparrow-journal@system.service
deploy/activate-sources.sh --user --socket /run/sparrow-query/query.sock \
    app-events=sparrow-ship-files.timer app-reports=sparrow-ship-files.timer
```

For each source in turn it enables and starts the unit, then waits until the store holds a record of
that source received since that start. A unit that runs is no proof, because a producer can run
and deliver nothing. At the first source without a record it stops and exits 1: it names the source and
the state of its unit, which it leaves as it is, and the sources it did not activate. Correct the cause and run
the command again for that source and the ones after it. It tries each search before it starts the
first unit, so a wrong socket or unit name exits 2 with nothing started. A record does not name the unit
that sent it: when a second producer writes under the same source name, its record passes too.

A source must write a record within `--wait` seconds, by default 600. For a quiet one, make its program
write a line. The shipper sends a `daily` file as it grows and any other file only when its rule says it is
finished, so give such a source a finished file it has not sent yet, or a `--wait` longer than its settle
time and one pass of the timer.

### 9. Remote agents

Copy `/etc/sparrow/tcp.secret` privately to each agent host (mode 0600) and
verify from there:

```bash
sparrow --secret-file ~/.config/sparrow/tcp.secret tcp://SERVER_ADDRESS:518 status
```

## Upgrades and rollback

Build, then switch images:

```bash
git pull && make check && make install-bin
sudo deploy/restart.sh && sudo deploy/check.sh
```

Sparrow keeps no backup of the store, so an upgrade relies on the kept previous image and the
link swap, and nothing else. `restart.sh` installs and verifies the newest pair while the old
daemon still runs, records the store identity, stops through the drain, points the links at
the new pair (the old pair becomes `.previous`) and starts. The new daemon must answer
status within 120 s (`SPARROW_READY_SECONDS`), the ingest socket must accept a connection
within a further 60 s (`SPARROW_INGEST_SECONDS`), and the store identity must be unchanged.
`sudo deploy/restart.sh --rev REV` selects another
kept pair; `sudo deploy/restart.sh --rollback` swaps back to the previous pair.

When the new daemon does not get there, `restart.sh` leaves one of these states and names it in
its last line. The first row that matches applies:

| Case | State left | Exit |
| --- | --- | --- |
| systemd cannot stop the old daemon | The old daemon runs, and the links name the old image | 1 |
| The image links cannot be switched, and the daemon link cannot be returned to the old image | The unit is stopped | 1 |
| The daemon reports another store identity | The unit is stopped, and nothing is started | 1 |
| The daemon waits for a condition such as free space ([Start waiting](RECOVERY.md#start-waiting)) | The daemon runs, and serves when the condition clears | 1 |
| A restart of the image that already ran | The unit as systemd holds it: the script does not switch again | 1 |
| The new image has a higher schema, and its daemon runs without serving | The daemon runs: it can still be upgrading the store | 1 |
| The new image has a higher schema, and its daemon ended | The unit is stopped, and the links name the new image | 1 |
| The old image does not support a segment file that the new image wrote, and the new daemon runs without serving | The new daemon runs, and the links name the new image | 1 |
| The old image does not support a segment file that the new image wrote, and the new daemon ended | The unit is stopped, and the links name the new image | 1 |
| The unit was stopped before the restart | The links name the old image, and the unit is stopped | 1 |
| The old image serves again, after a stop that is not clean, a link switch that fails, or a new image that does not come up | The old image runs, and `.previous` names what it named before the switch | 3 |
| The old image does not serve in time either | The links name the old image. systemd keeps a daemon that runs and retries one that crashed. A daemon that refused to start stays down | 1 |

`start.sh` and `restart.sh` require the unit to be active, inactive, or failed
before installing images. Wait for a transitioning unit to settle before retrying.

A newer image may upgrade the store's format, and an older image then refuses
to open it (the store fence). The scripts enforce this by the schema number in the image names
(`sparrowd-schemaN-REV`), not by reading the store: `start.sh` and `restart.sh`
refuse an image with a lower number than the current one. A format-changing upgrade
therefore has no undo: after the new image has opened the store, the way out is forward.
The store's actual format is `store_format` in the daemon's status.

Images of one schema can differ in the segment files they read. `start.sh`, `restart.sh` (with
`--rollback` too) and `user-unit-upgrade.sh` compare the registry version in the header of each
file in `segment_store_path` with the versions that the image names in its usage line. They refuse
an image that does not name one of them, and state the version. The running daemon stays as it is.

`start.sh` and `restart.sh` (with `--rollback` too) also run the selected image with `--check-config` on
`/etc/sparrow/server.toml`, and refuse when it does not accept the file. Both images read the same file, so
after a stop the way back would fail on it too. The check opens no store and reaches no mount: an archive
directory that the running unit cannot write shows only after the switch.

`sudo deploy/stop.sh` stops the service through the drain and reports what it
still held.

`deploy/copy-on-write.sh copy SOURCE DEST` copies a closed store for a restart that
changes the store without switching images; that copy is the way back from a format-changing
change. Before a restart that switches images, `SPARROW_CONFIG` must not set the removed
`backup_root` or `backup_keep` keys: the image refuses a file that has them, so delete those
two lines first.

## User-unit hosts

A host can run the daemon as the user unit `sparrow.service` of one account (`systemctl --user`)
instead of the system unit. Its layout is the account's: images in `~/.local/libexec/sparrow`, the
CLI link `~/.local/bin/sparrow`, the configuration `~/.config/sparrow/server.toml` with
`ship-files.toml` beside it, and the store at the configuration's `data_dir`. The shipper runs as
the user timer `sparrow-ship-files.timer`. The installed paths of the files this repository supplies for
such a host:

| Source | Installed path | Installed by |
| --- | --- | --- |
| `systemd/user/sparrow.service.d/limits.conf` | `~/.config/systemd/user/sparrow.service.d/limits.conf` | `user-unit-upgrade.sh`, in its stopped window |
| `libexec/katamari-journal-spool` | `~/.local/libexec/sparrow/katamari-journal-spool` | the account, `install -D -m 0755` |
| `systemd/user/katamari-journal-spool.service` | `~/.config/systemd/user/katamari-journal-spool.service` | the account, `install -D -m 0644` |
| `bin/sparrow-ship-files-schemaN-REV` | `~/.local/libexec/sparrow/sparrow-ship-files` | `make install-ship-files` (`install-ship-files.sh`), which refuses a dirty tree, a missing candidate and a configuration the candidate's `--check` rejects, and keeps the revision-qualified copy and any previous image beside it |
| `user-unit-upgrade.sh`, `uninstall.sh` | run from the checkout | not installed |

### State of the user units

The spools, cursors and checkpoints of the user units are in one directory for each account, outside its home
directory. In a user unit the specifier `%S` and the setting `StateDirectory=` name a directory inside the home
directory, so the units name the path in full. Create it one time, before the first start of a unit:

```sh
sudo install -d -m 0711 -o root -g root /var/lib/sparrow-user
sudo install -d -m 0700 -o ACCOUNT -g ACCOUNT /var/lib/sparrow-user/ACCOUNT
```

| Path below `/var/lib/sparrow-user/ACCOUNT` | Written by |
| --- | --- |
| `ship-files/checkpoints.toml` | `sparrow-ship-files`, at the `state_dir` of its configuration |
| `sparrow-client/` | `sparrow-ship-files`, for the spool of its own log, through `XDG_STATE_HOME` in its unit |
| `unit-spool/UNIT.service/` and `unit-spool/UNIT.service.cursor` | `sparrow-spool@UNIT.service` |
| `katamari-journal/` and `katamari-journal-ns.cursor` | `katamari-journal-spool.service` |

A directory on a dedicated volume can take the place of `/var/lib/sparrow-user`, through a mount or a symbolic link.
Without the directory a program cannot create its files, and its unit fails.

The shipper logs through its spool also when a person runs it. Set `XDG_STATE_HOME` to the directory of the account
for each `sparrow-ship-files --check`, or that log goes to a spool in the home directory.

#### Moving the state out of the home directory

An account whose units keep their state below `~/.local/state/sparrow` moves it while the units are stopped. OLD is
that directory and NEW is `/var/lib/sparrow-user/ACCOUNT`. Each step changes live state.

1. Stop the spool units. Let the shipper run until each spool directory is empty. It deletes a file in two passes
   after the intake has acknowledged it, and only for a source with `delete_acknowledged = true`. Set that for each
   spool source first; without it the directory never becomes empty.
2. Stop `sparrow-ship-files.timer`, and wait until `sparrow-ship-files.service` is inactive.
3. Deliver the spool of the shipper's own log. It is not below OLD: a unit without `XDG_STATE_HOME` keeps it in
   `~/.local/state/sparrow-client/spool/DIGEST`, and the new unit does not look there. The lines `producer spool
   recovery` in `journalctl --user -u sparrow-ship-files.service` name the directory. Run
   `sparrow SOCKET spool-drain DIRECTORY`, with the `socket` of `ship-files.toml`. Check that it exits 0 and that the
   directory holds no `seg-*` file.
4. Create NEW with the two commands above.
5. Copy the cursor files and the checkpoints with `cp -p`: `OLD/unit-spool/*.cursor` to `NEW/unit-spool/`,
   `OLD/katamari-journal-ns.cursor` to `NEW/`, and `OLD/ship-files/checkpoints.toml` to `NEW/ship-files/`. Create the
   directories with mode 0700. Check each copy with `cmp`.
6. Write a candidate of `ship-files.toml` with the new `state_dir` and the new `dir` of each spool source. Check it
   with `XDG_STATE_HOME=NEW sparrow-ship-files --check CANDIDATE`, and rename it into place. A check without that
   variable writes its own log to the old spool of step 3.
7. Install the units, run `systemctl --user daemon-reload`, and start the spool units and the timer.
8. Check that the first pass of the shipper sends no file a second time, and that each spool continues after its
   cursor.

A spool unit without its cursor file reads the whole retained journal again, and a shipper without its checkpoints
sends every file again. The way back is to stop the units, restore the old units and configuration, and start them:
the old files stay in place until a person removes them. A record that the new units delivered is then delivered a
second time. Before that start, deliver the spool below `NEW/sparrow-client/spool` as in step 3, because the old unit
does not look there.

The store may sit on a separate volume. Point `data_dir` at a directory on that volume and keep
the path that clients already use with a symlink to it, so `rpc.sock` keeps its client path. Add
a drop-in with `RequiresMountsFor=MOUNT_POINT` so the unit refuses to start while the volume is
not mounted. The archive directory is a separate, empty directory of its own for the store's
identity; the archive worker writes the identity file into it on its first pass.

Consume watches are part of the store, so a replaced store starts with none. Keep a copy of each
watch definition outside the store, under the account's configuration directory, so that the
watches can be registered again on the new store.

The drop-in sets `LimitNOFILE=65536`. A user manager's default soft limit is 1024, and the store
refuses to open below 2048 ([Unit behavior](../docs/deployment.md#unit-behavior)), so the daemon
does not start without it. `deploy/tests/user-unit-limits.sh` checks the drop-in against the
store's floor.

Switch images with `deploy/user-unit-upgrade.sh --from DAEMON_IMAGE --to DAEMON_IMAGE`, run as the
account, after `make install-bin` and after the `--to` pair has been copied into
`~/.local/libexec/sparrow` and given `cap_net_bind_service`. Every refusal comes before any
change. It stops `sparrow-ship-files.timer` and waits for a running shipper, stops the unit, installs
the drop-in and checks `LimitNOFILESoft` after `daemon-reload`, switches the links, starts the
unit, checks the store identity and schema, and starts the timer again. For an image that
changes the store's format, `--keep-copy DIR` copies the closed store to DIR after the stop and
before the new image opens it. The way back after that image has opened the store is to put the
copy in the store's place while the unit is stopped; without one the way out is forward.
`--help` prints the preconditions and the recovery at each step.
`tools/user-unit-upgrade-timers-check.sh SCRATCH_DIR` runs the script against stubs in a scratch
directory on btrfs; run it after changing the script.

`katamari-journal-spool.service` follows `katamari-stored.service` in the `katamari` journal
namespace and writes JSON Lines to
`/var/lib/sparrow-user/ACCOUNT/katamari-journal/katamari-stored-STAMP.jsonl`,
one file per ten minutes of entry time, with the fields `event`, `vault`, `vault_name`,
`priority`, `realtime_usec`, `time`, `unit` and `message`. Its cursor is
`/var/lib/sparrow-user/ACCOUNT/katamari-journal-ns.cursor`. At each start the unit creates the spool
directory (`ExecStartPre=mkdir -p`) and removes nothing; the shipper deletes a file once the intake has acknowledged
it ([Retention of spool files](#retention-of-spool-files)). The program needs `jq` and read access
to that journal namespace. The `katamari.stored` source in the account's `ship-files.toml` reads the
directory.

Which spool serves `katamari.stored`: `katamari-journal-spool`, the program above. It has no quiet period. It appends
an entry to the ten-minute file named by the entry's own timestamp, whenever the entry arrives, and it never closes a
file. The shipper closes a file for shipping only by its settle rule, so `katamari.stored` requires
`settle_seconds = 900` with `rule = "settled"`, as described in [The `katamari.stored` source](#the-katamaristored-source).
Under a shorter settle, a file that still receives entries ships before its last entries arrive.
`sparrow-unit-spool` (closes a bucket after 600 seconds, writes `unit-spool-*.jsonl`) is a different program with
different records. The two are not interchangeable, and no step in this document replaces `katamari-journal-spool`
with it.
`deploy/tests/katamari-journal-spool.sh` checks the program and its unit against a recorded fixture.
`deploy/tests/spool-settle.sh` checks only `unit-spool` sources; the settle of `katamari.stored` is stated below.

### The `katamari.stored` source

The `[[source]]` block named `katamari.stored` in `~/.config/sparrow/ship-files.toml` reads
`/var/lib/sparrow-user/ACCOUNT/katamari-journal` with `rule = "settled"`, `settle_seconds = 900` and
`delete_acknowledged = true`. A bucket ships about 900 seconds after its last write, plus one
shipper run. To change the setting, edit a copy of the file, run
`~/.local/libexec/sparrow/sparrow-ship-files --check COPY`, and rename the copy into place only
when the check exits 0. The shipper reads the file at the start of each run, so the next timer
activation uses it.

#### Retention of spool files

The installed spool units remove nothing. The shipper deletes a file of a source with
`delete_acknowledged = true` in two passes once the intake has acknowledged its last byte
([Shippers](#shippers) states the window of that delete). A file whose bytes the intake has not
acknowledged stays.

`sudo deploy/uninstall.sh --account ACCOUNT` removes what `install.sh` installed (the system
units, the AppArmor profile, the tmpfiles entry and the CLI link), runs `daemon-reload` and gives
the store and the intake tree to ACCOUNT with mode 0700 and no ACLs, so
that account's user unit can serve a store there. It refuses root as ACCOUNT, and it refuses while
ACCOUNT's user units `katamari-journal-spool.service`, `sparrow-ship-files.timer` or
`sparrow.service` are active. It keeps `/etc/sparrow`, the user, the groups `sparrow` and
`sparrow-query`, the images, lexicons and documents. It starts and stops nothing: stop the units first.

The hand-back changes owners, modes and ACLs only. It deletes no data. Undoing it means giving the
store and intake back to `sparrow:sparrow` (`chown -R`), then reapplying the intake's ACLs. This
repository does not document the ACL commands, so restoring them is a manual step. A rerun of
`install.sh` re-owns the two directories through tmpfiles but not the files beneath them.
`deploy/tests/uninstall.sh` checks it in staging mode.

## Replacing a store

A store registers a source with its first record. A new store therefore cannot name a source that stopped
at the replacement: it has no entry that could look old. `deploy/source-list.py` carries the list of
sources over in a file.

1. After the producers have stopped sending, and while the daemon of the old store still runs, save
   its sources:

   ```bash
   sudo deploy/source-list.py save /root/sparrow-sources-before.json
   ```

   Keep the file outside every directory that the replacement clears. An existing file is not overwritten.
2. Replace the store: [MIGRATION.md](../MIGRATION.md) for an installation that is cleared, or the
   [window](#window-first-start-on-an-empty-segment-store) for a new store beside the old one.
3. When the producers have had time to send, compare:

   ```bash
   sudo deploy/source-list.py compare /root/sparrow-sources-before.json
   ```

   It prints a `SILENT` line for each saved source without a record in the new store, with the time
   before which the old store received its last one. Look into each: the producer can have stopped, be quiet, or
   hold a spool that is bound to the old store. Run the command again until each is explained.

Both commands use the private socket of the configuration. `--socket /run/sparrow-query/query.sock`
works without root. They only read the store. The first listing after a start can read segments whole, so
it can take minutes on a large store.

Exit 0 means that the list is saved, or that each saved source has a record. Exit 1 means that a source
is silent, or that an `INCOMPLETE` line states what the store could not read: a source with records only
there is missing from that list. Exit 2 means that there was no usable answer, and no file was written.

The comparison goes by source name, so it cannot show one silent process among several that send under the
same source. [Sources silent since a store
replacement](../docs/interfaces.md#sources-silent-since-a-store-replacement) lists what it can miss.

## Moving a store

The installed layout uses `/mnt/xfs-2/sparrow`. Moving the store requires a
maintenance window and coordinated changes to the daemon configuration, the tmpfiles entry and
`deploy/lib.sh`, the
systemd unit's `WorkingDirectory`, `RequiresMountsFor` and `ReadWritePaths`,
and the AppArmor store rules, and the shipper's `socket` in `ship-files.toml`. If
intake moves, update its watch roots and the shipper's `reserved_roots`.

1. Record the store identity, watch roots and pending claims. Stop the
   shipper timer, let the current shipper run finish and settle pending
   claims before moving their roots.
2. Stop the daemon through `deploy/stop.sh`. Confirm a successful drain
   and copy the closed store with `deploy/copy-on-write.sh copy OLD NEW`.
   Keep the original available for rollback.
3. Apply the path changes, verify ownership and modes, reload the unit and
   AppArmor profile, and start the daemon. Verify the same store identity,
   watch coverage, durability and payload reads before resuming the timer.
