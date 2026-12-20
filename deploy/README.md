<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Deploying Sparrow

## Shippers

Two shippers run during the transition, and their sources never overlap.

- The Python shipper, `sparrow-ship` (`libexec/sparrow-ship`), owns the unit-spool and Katamari
  spool roots, with its `ship.toml` and its `delete_acknowledged` acknowledgment.
- The Rust shipper, `sparrow-ship-files` (`bin/sparrow-ship-files-schemaN-REV`, installed by
  `deploy/install-ship-files.sh`), owns the file and journal sources in `~/.config/sparrow/ship-files.toml`.
  Its `reserved_roots` list names the Python intake roots; `sparrow-ship-files --check` refuses a
  source that lies under one, so no record ships twice.

The end state is one shipper. The spool helpers move to the Rust shipper, and the Python shipper and
its tests are then removed. That move is an open item in the project tracker, not a step of this
document.

## Window: first start on an empty segment store

The window starts the daemon alone, on a new segment store beside the existing one. It does not
install or enable the file shipper, and it does not change `sparrow.service`.

`deploy/window-start.sh --rev REV --store DIR --archive DIR [--previous IMAGE]` requires:

- `--store DIR`: an absent directory on the volume for the new store. It is the daemon's `data_dir`,
  and its private socket is `DIR/rpc.sock`. The store holds its segments in `DIR/segments`. Linux
  allows a Unix socket path of 107 bytes, so the start refuses a `DIR` that makes `DIR/rpc.sock`
  longer, before any change, and names the length. The window's `data_dir` is the path given here;
  the host's store is `/mnt/xfs-2/sparrow/store-main-REV`-style and is not fixed by this section.
- `--archive DIR`: a directory on an NFS mount, written to the `[archive]` table.
- `--rev REV`: the commit whose `bin/` candidates `make install-bin` built; the tree must be clean.
- `--previous IMAGE`: optional. It names a daemon image to keep as the previous daemon instead of
  the one installed under `~/.local/libexec/sparrow/sparrowd`.

The generated `~/.config/sparrow/server.toml` is the live file with the new `socket_path`,
`data_dir`, `segment_store_path` and `[archive] dir`, without its `[[consume]]` tables and without
`rpc_tcp_address`, `ingest_socket_path` and `ingest_socket_gid`. A user-unit daemon cannot bind
TCP 518 or the system-owned ingest directory, so the window serves the private socket only. The
generated file passes the candidate's `sparrowd --check-config` before any change.

Before its first change, the start records the pre-window state in
`~/.local/libexec/sparrow/window-REV.state`: whether a daemon image was installed, and the target of
`~/.local/bin/sparrow`, or `absent`. It keeps the configuration as `server.toml.before-REV` and any
installed image as `sparrowd.before-REV`. The start then waits up to 60 seconds for the socket
(`SPARROW_WINDOW_SOCKET_WAIT` overrides it) and checks that `sparrow.service` is active.

Any failure after the first change runs `deploy/window-revert.sh --rev REV`, so a daemon that exits at
start is stopped and the recorded state is restored without a second command.

`deploy/window-revert.sh --rev REV` restores that state: the configuration, the daemon image when one
was installed (and starts it), the sparrow link, and the failed state of `sparrow.service`. It
removes the revision-qualified candidate names the start installed. The new store is kept.

On this host today no `sparrowd` is installed under `~/.local/libexec/sparrow/`, so the record says
`daemon=absent`. The way back then leaves `sparrow.service` inactive and restores the sparrow link
to its previous target.

`deploy/tests/window-rehearsal.sh` runs four cases against stub images and a stub `systemctl`: a
daemon image installed or absent, each with a daemon that binds its socket and one that never does.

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
| `uninstall.sh` | Removes what `install.sh` installed and gives `/var/lib/sparrow` to the account that runs a user unit. |
| `user-unit-upgrade.sh` | The image switch of a host that runs Sparrow as user units ([User-unit hosts](#user-unit-hosts)). |
| `check.sh` | Post-deploy verification. |
| `test-instance.sh` | A disposable unprivileged test instance for rehearsing the scripts. |
| `lib.sh` | Code shared by the scripts above. |
| `systemd/` | `sparrow.service`, `sparrow-ship.{service,timer}`. |
| `systemd/user/` | User units: `sparrow-spool@.service`, `katamari-journal-spool.service`, and the `sparrow.service.d/limits.conf` drop-in. |
| `apparmor/sparrow` | The daemon's AppArmor profile, enforce mode. |
| `config/` | Templates: server, shipper, watch, sysusers and tmpfiles configuration. |
| `libexec/` | `sparrow-ship`, the shipper; `sparrow-unit-spool` and `katamari-journal-spool`, the journal spools. |
| `tests/` | Checks of the deploy scripts that need no host state; each prints PASS or names its failure. |

The units are the source of truth. The scripts are thin wrappers over them
and over the kept images in `./bin`.

## Deployment requirements

- `sparrow.service` is a system unit running as the `sparrow` user and group.
- The store location is `/var/lib/sparrow`: the store is `/var/lib/sparrow/store` and its
  socket `/var/lib/sparrow/store/rpc.sock`. The segment store is `/var/lib/sparrow/store/segments`,
  inside the store directory that the unit and the AppArmor profile grant.
- Sparrow is not real time. It runs ahead of ordinary work on the host: nice -20,
  best-effort IO priority 0, OOM score adjustment -900, real-time scheduling
  refused.
- The public Cap'n Proto listener on port 518 stays. The unit grants the bind
  capability as an ambient capability; no file capability is set on images.
- Only the administrator and the shipper reach the private socket, for the CLI and
  administration, through a group, with filesystem ACLs where they help.
  Producers ingest through the ingest-only group socket
  ([Ingest socket](../docs/deployment.md#ingest-only-group-socket)), never the private socket; this
  directory does not configure it.
- Sparrow backs up nothing except the age-out to GTS files on a network share: the archive worker
  writes aged-out segments under `[archive] dir` (for example `/mnt/archive/sparrow-archive`) and
  never to a local disk; no Sparrow backup is ever written to a local disk. Sparrow takes no online
  store backup. The daemon refuses to start without an `[archive]` table, and the shipped
  configuration names `/mnt/archive/sparrow-archive`: set `dir` to a directory inside the mounted
  share and grant it in the unit and profile before the first start (see
  [Archive status](../docs/archive-format.md#archive-status)). The worker refuses a directory that
  is on the root filesystem's device, or on a local filesystem of the root's type (an unmounted
  share), and one whose `STORE_ID` names another store or which holds content but no `STORE_ID`.
  It writes `STORE_ID` itself into an empty directory on its first pass. A file naming another
  store means `dir` is that store's archive or the wrong mount. `dir` must be a directory inside
  the share, never the mount point itself.

## Layout

The system unit's store has copy-on-write off. `install.sh`
sets the btrfs no-copy-on-write attribute on `/var/lib/sparrow/store` while it is empty, so every file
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
| `/usr/local/libexec/sparrow/sparrow-ship` | root, 0755 | The timer's helper, from `libexec/`. |
| `/usr/local/share/sparrow/lexicons-PURRDF_REV/` | root, 0755 | The five native CBOR lexicons; `PURRDF_REV` is the full PurRDF commit the images were built against. |
| `/usr/local/share/doc/sparrow/deploy/` | root, 0644 | Copies of these documents. |
| `/etc/sparrow/server.toml` | root:sparrow, 0640 | The daemon's configuration. |
| `/etc/sparrow/ship.toml` | root:sparrow, 0640 | The shipper's sources. |
| `/etc/sparrow/watches/` | root:sparrow, 0750 | The applied watch definitions. |
| `/etc/sparrow/tcp.secret` | root, 0600 | The CHAP secret (see [Secrets](#secrets)). |
| `/var/lib/sparrow` | root:sparrow, 0750 | The service's tree. |
| `/var/lib/sparrow/store` | sparrow, 0710, no copy-on-write (`C`) | The store and `rpc.sock` (0660). |
| `/var/lib/sparrow/store/segments` | sparrow, 0700, created by the daemon | The segment store: segment files and their `identity`, `lock` and `state` files. |
| `/var/lib/sparrow/intake/NAME` | the member who made it (plain `mkdir`), 0770, ACL `group:sparrow:rwx` | One consume root per watch. |
| `/var/lib/sparrow/syslog-spill` | sparrow, 0700; only for a TCP syslog listener, see [the install steps](../docs/deployment.md#syslog-tcp-listener-install-steps) | The frames a TCP syslog listener held at a stop. |
| `/var/lib/sparrow/ship` | sparrow-ship:sparrow, 2700 | The shipper's queue, staging, ledgers and lock. |
| `/mnt/archive/sparrow-archive` | on the network share (NFSv4), 0700; create it once, owned by the daemon's user | The archive worker's per-store directories and the `STORE_ID` file. |
| `/etc/systemd/system/sparrow*.{service,timer}` | root, 0644 | The units, from `systemd/`. |
| `/etc/apparmor.d/sparrow` | root, 0644 | The profile, from `apparmor/`. |
| `/etc/sysusers.d/sparrow.conf`, `/etc/tmpfiles.d/sparrow.conf` | root, 0644 | The user, group and layout, from `config/`. |

When `/var/lib/sparrow` shares a device with other trees (for example `/home` on the same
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
group without a secret.

## Permissions

The modes, ACLs and the writers' umasks are designed together, because an
explicit `chmod` or a umask can cancel an ACL grant. The rules:

- The store `/var/lib/sparrow/store` and its socket are reached through the owning
  group. The daemon sets the store to 0710 and the socket to 0660 every time
  it starts, so a member of `sparrow` can connect and cannot list or read the
  store. The unit's `UMask=0077` keeps every store file owner-only. There is no
  ACL on the store: the daemon's own `chmod` would reset the ACL mask and cancel
  it.
- The segment store `/var/lib/sparrow/store/segments` is the daemon's alone: it creates the
  directory 0700 inside the store. Reads of its records go through the socket.
- Membership of `sparrow` is full local administration of Sparrow: the Unix
  socket admits every operation. The shipper's user `sparrow-ship` and the administrator
  (`config/sysusers-sparrow.conf`) are the members, for the CLI and administration. Do not add a
  producer to the group: producers belong on the ingest-only group socket
  ([Ingest socket](../docs/deployment.md#ingest-only-group-socket)).
- `/var/lib/sparrow/intake` carries a default ACL with a named entry for the `sparrow`
  group. A root made with plain `mkdir` by any member therefore grants the
  group `rwx` whatever that member's umask, and the daemon can claim and
  delete its files. Never make a root with `install -d` or `mkdir -m`: their
  explicit mode resets the ACL mask and takes the daemon's access away. The roots
  carry no setgid bit, because the daemon's claim directory
  (`.sparrow-inflight`) must be exactly 0700 and a setgid parent would pass
  the bit on. The daemon creates that directory and its lock (0600) with
  explicit modes, which the inherited ACL's mask follows, so its ownership
  checks still pass.
- The shipper renames each queued item into a root, so its state lives on the
  same filesystem, in `/var/lib/sparrow/ship`. That directory is setgid `sparrow`, so
  every staged item belongs to the group, and the shipper sets each item to
  0640, because a reflink copy takes the producer's own mode.
- `systemd-tmpfiles` re-asserts the modes, owners and ACLs of `/var/lib/sparrow`, the
  store, the intake parent and the shipper's state at
  boot from `/etc/tmpfiles.d/sparrow.conf`. Each root keeps what `mkdir` and
  the inherited ACL gave it.

## Priority

Sparrow runs at nice -20, best-effort IO priority 0 and OOM score adjustment -900, with
real-time scheduling refused, so under contention other work slows and Sparrow does not;
when Sparrow is idle nothing is taken from other work. It keeps `IOWeight=20` and
`CPUQuota=100%`, so an ingest backlog cannot crowd out the host's other services; a user unit
has `CPUQuota=300%` from the drop-in `systemd/user/sparrow.service.d/cpu.conf`, which the stopped
window installs. To place it
in a slice with its own weights, add `Slice=` in a drop-in; the unit sets none. The timer's
service runs at the same nice and IO priority, but with OOM score adjustment -500: a helper is
less protected than the service it serves, so a host OOM caused by a copy job kills the job. It
is bounded too: the shipper at 512 MiB, 64 tasks and half a CPU.

## From a scratch clone to a running service

Every command below is run from the repository root unless it says otherwise.
Commands prefixed with `sudo` need root.

### 1. Host prerequisites

- Linux with systemd 256 or newer, AppArmor enabled (`aa-enabled` prints
  `Yes`) and cgroup v2. btrfs is preferred, because images and the
  shipper's copies are reflinks.
- Packages: `git` 2.54 or newer (for `make install-hooks`), `b3sum`, `tar`, `capnp` (Cap'n Proto compiler), `python3` 3.11 or
  newer, `util-linux` (`flock`, `setpriv`), `acl`, `apparmor`, a C/C++ compiler
  and `clang` (RocksDB and bindgen), and Rust 1.98.1 or newer through `rustup`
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

`make install-bin` refuses an uncommitted tree. It builds the release daemon,
CLI and recovery probe and copies them into `./bin` as
`sparrowd-schemaN-REV`, `sparrow-schemaN-REV` and
`sparrow-recovery-schemaN-REV`, with the lexicon bundle as
`bin/lexicons-PURRDF_REV/`. `./bin` is ignored by Git. A cold release build
takes several minutes (docs/deployment.md, "Kept images"); `make check`
takes longer. The recovery probe stays in `./bin`; RECOVERY.md
uses it from there.

### 3. Install

```bash
sudo deploy/install.sh --archive /mnt/archive/sparrow-archive
```

`--archive DIR` names the archive directory: it is written into a new
`/etc/sparrow/server.toml`, and the install grants it through a unit drop-in and
the AppArmor local include `/etc/apparmor.d/local/sparrow`. It must be an absolute
path inside the mounted share. An existing configuration must already name it.

It creates the `sparrow` and `sparrow-ship` users and the `sparrow` group,
lays out `/var/lib/sparrow` with its modes and ACLs, creates `/etc/sparrow` and
installs the configuration templates where no file exists, then installs the
units, loads the AppArmor profile, installs the helpers, images, lexicons and
these documents, reloads systemd and enables the service and shipper timer. It
starts nothing. A repeat install changes only what differs and prints what
it changed. Stop the daemon through its drain before installing a changed
AppArmor profile. Move an existing store or shipper layout to the example
paths before installing these units and profile. See [Moving a store](#moving-a-store).
Add the administrator to the group (`sudo usermod -aG sparrow ADMIN`) and log in again so the
membership applies. Grant `sparrow-ship` read access to each producer directory.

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
sets `segment_store_path = "/var/lib/sparrow/store/segments"`, so intake takes the segment route. Add that
line to a configuration that predates it; `install.sh` names the missing key, and refuses any
other `segment_store_path`, because the unit and profile grant no directory outside the store. The server file refuses the removed
`backup_root` and `backup_keep` keys; Sparrow takes no online backup.

### 5. Intake roots, watches and shipper sources

For each producer directory the shipper copies from, choose a name, make its
consume root, apply its watch and add its source:

```bash
mkdir /var/lib/sparrow/intake/NAME
sudo install -m 0640 -g sparrow deploy/config/watch.toml.example /etc/sparrow/watches/NAME.toml
sudoedit /etc/sparrow/watches/NAME.toml
sudoedit /etc/sparrow/ship.toml
```

Run the `mkdir` as an administrator (a member of `sparrow`), not as root, and
without `-m`. Set `id`, `root`, `source` and `format` in the watch definition,
and the matching `[[source]]` entry in `ship.toml`. Watches are applied once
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

### 7. Apply watches, start the shipper timer, verify

```bash
for watch in /etc/sparrow/watches/*.toml; do
    sparrow /var/lib/sparrow/store/rpc.sock watch put "$(basename "$watch" .toml)-$(date -u +%Y%m%dT%H%M%SZ)" 0 "$watch"
done
sudo systemctl start sparrow-ship.timer
sudo deploy/check.sh
```

Run this as the administrator in a new login session, so that the `sparrow` group
membership from step 3 applies; `sparrow` is on `PATH` through the
`/usr/local/bin/sparrow` link that `install.sh` made. The first argument after
`put` is a fresh request ID; keep it if the call must be retried. `check.sh` exits 0 when every check passes: the unit, images,
socket and store modes, pressure, durability, store identity, each watch's
root, the unit's security exposure, AppArmor confinement with no denials, the
timer. Exit 2 means a check needed root.

### 8. Remote agents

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
the new pair (the old pair becomes `.previous`), starts, and fails unless the
store identity is unchanged. `sudo deploy/restart.sh --rev REV` selects another
kept pair; `sudo deploy/restart.sh --rollback` swaps back to the previous pair.

`start.sh` and `restart.sh` require the unit to be active, inactive, or failed
before installing images. Wait for a transitioning unit to settle before retrying.

A newer image may upgrade the store's format, and an older image then refuses
to open it (the store fence). The scripts enforce this by the schema number in the image names
(`sparrowd-schemaN-REV`), not by reading the store: `start.sh` and `restart.sh`
refuse an image with a lower number than the current one. A format-changing upgrade
therefore has no undo: after the new image has opened the store, the way out is forward.
The store's actual format is `store_format` in the daemon's status.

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
`ship.toml` beside it, and the store at the configuration's `data_dir`. The shipper runs as the
user timer `sparrow-ship.timer`. The installed paths of the files this repository supplies for
such a host:

| Source | Installed path | Installed by |
| --- | --- | --- |
| `systemd/user/sparrow.service.d/limits.conf` | `~/.config/systemd/user/sparrow.service.d/limits.conf` | `user-unit-upgrade.sh`, in its stopped window |
| `libexec/katamari-journal-spool` | `~/.local/libexec/sparrow/katamari-journal-spool` | the account, `install -D -m 0755` |
| `systemd/user/katamari-journal-spool.service` | `~/.config/systemd/user/katamari-journal-spool.service` | the account, `install -D -m 0644` |
| `libexec/sparrow-ship` | `~/.local/libexec/sparrow/sparrow-ship` | `make install-shipper` (`install-shipper.sh`), which refuses a dirty tree and a configuration the tracked loader rejects, and keeps the previous copy as `sparrow-ship.pre-REV` |
| `bin/sparrow-ship-files-schemaN-REV` | `~/.local/libexec/sparrow/sparrow-ship-files` | `make install-ship-files` (`install-ship-files.sh`), which refuses a dirty tree, a missing candidate and a configuration the candidate's `--check` rejects; `window-start.sh` installs it in the window |
| `user-unit-upgrade.sh`, `uninstall.sh` | run from the checkout | not installed |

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
change. It stops `sparrow-ship.timer` and waits for a running shipper, stops the unit, installs
the drop-in and checks `LimitNOFILESoft` after `daemon-reload`, switches the links, starts the
unit, checks the store identity and schema, and starts the timer again. For an image that
changes the store's format, `--keep-copy DIR` copies the closed store to DIR after the stop and
before the new image opens it. The way back after that image has opened the store is to put the
copy in the store's place while the unit is stopped; without one the way out is forward.
`--help` prints the preconditions and the recovery at each step.
`tools/user-unit-upgrade-timers-check.sh SCRATCH_DIR` runs the script against stubs in a scratch
directory on btrfs; run it after changing the script.

`katamari-journal-spool.service` follows `katamari-stored.service` in the `katamari` journal
namespace and writes JSON Lines to `~/.local/state/sparrow/katamari-journal/katamari-stored-STAMP.jsonl`,
one file per ten minutes of entry time, with the fields `event`, `vault`, `vault_name`,
`priority`, `realtime_usec`, `time`, `unit` and `message`. Its cursor is
`~/.local/state/sparrow/katamari-journal-ns.cursor`. At each start the unit creates the spool
directory (`ExecStartPre=mkdir -p`, the one directive the installed unit does not carry, since its
directory exists) and removes nothing: this repository does not prune spool files. Retention is a
separate decision that depends on the shipper's settle rule. The program needs `jq` and read
access to that journal namespace. A shipper source in the account's `ship.toml` reads the
directory.

Which spool serves `katamari.stored`: `katamari-journal-spool`, the program above. It has no quiet period. It appends
an entry to the ten-minute file named by the entry's own timestamp, whenever the entry arrives, and it never closes a
file. The shipper closes a file for shipping only by its settle rule, so `katamari.stored` requires
`settle_seconds = 900` with `rule = "settled"`, as described in [Settling `katamari.stored`](#settling-katamaristored).
Under a shorter settle, a file that still receives entries ships partial and ships again whole each time it grows.
`sparrow-unit-spool` (closes a bucket after 600 seconds, writes `unit-spool-*.jsonl`) is a different program with
different records. The two are not interchangeable, and no step in this document replaces `katamari-journal-spool`
with it.
`deploy/tests/katamari-journal-spool.sh` checks the program and its unit against a recorded fixture.
`deploy/tests/spool-settle.sh` checks only `unit-spool` sources, so the settle check for `katamari.stored` is the
procedure below.

### Settling `katamari.stored`

This procedure sets the settle time of the `katamari.stored` source to 900 seconds. It changes only that setting.

- Change: `settle_seconds = 120` becomes `settle_seconds = 900` in the `[[source]]` block named `katamari.stored`. No
  other line changes. The block's `name`, `dir`, `pattern` and `rule` stay as they are, so the shipper's ledger for the
  source carries over.
- Runs as: the account that runs the shipper. Live: yes, through the config file only. The shipper reads its
  configuration on each run; no unit is stopped or restarted.
- Ledger: `~/.local/state/sparrow/ship/katamari.stored.ledger`. Each line is keyed by the file's inode, size and
  modification time, and the change alters no key.
- Order:
  0. Confirm the installed files are the ones this procedure was checked against. Run:
     `sha256sum ~/.local/libexec/sparrow/sparrow-ship ~/.local/libexec/sparrow/katamari-journal-spool ~/.config/systemd/user/katamari-journal-spool.service`
     Check: each digest equals the one below. These digests were read on 2026-11-29 from the installed files this
     procedure was checked against:
     - `~/.local/libexec/sparrow/sparrow-ship`: `4f89d0b7f24c1e28c1de1983fcba1bff96910a15776a4916820edaf4be460d17`
     - `~/.local/libexec/sparrow/katamari-journal-spool`: `eb9803df59e5d3f4dc9f1b11fcbf28a547cc03bc3fa2afcc0f204590237bee0c`
     - `~/.config/systemd/user/katamari-journal-spool.service`: `8784709ff2d941a9bd8194514fbb4c3186b521603d952eb68e0c3b0b146de55d`
     A different digest on any file stops the procedure before step 1. Do not change an installed file to make the
     check pass. This step does not compare the installed files with the repository: they are not the repository's
     files at this revision.
  1. Save the live configuration and the ledger:
     `cp -p ~/.config/sparrow/ship.toml ~/.config/sparrow/ship.toml.pre-settle-katamari.stored` and
     `cp -p ~/.local/state/sparrow/ship/katamari.stored.ledger ~/.local/state/sparrow/ship/katamari.stored.ledger.pre-settle`.
     Check: `cmp` of each copy against its original prints nothing.
  2. Write the candidate from the live file, changing only the `katamari.stored` block's `settle_seconds` line:

     `python3 -I -B -c 'import re,sys; src=open(sys.argv[1]).read(); parts=src.split("[[source]]"); idx=[i for i,b in enumerate(parts) if re.search(r"^name\s*=\s*\"katamari\.stored\"\s*$", b, re.M)]; assert len(idx)==1, "katamari.stored source not found exactly once"; b=parts[idx[0]]; assert len(re.findall(r"^settle_seconds\s*=\s*120[ \t]*$", b, re.M))==1, "settle_seconds = 120 not found exactly once in the source"; parts[idx[0]]=re.sub(r"^settle_seconds\s*=\s*120[ \t]*$", "settle_seconds = 900", b, flags=re.M); open(sys.argv[2],"w").write("[[source]]".join(parts))' ~/.config/sparrow/ship.toml ~/.config/sparrow/ship.toml.candidate`

     The script writes the candidate only after both assertions pass. A non-zero exit writes nothing; stop there.
     Check: `diff ~/.config/sparrow/ship.toml ~/.config/sparrow/ship.toml.candidate` shows exactly one changed line,
     `< settle_seconds = 120` and `> settle_seconds = 900`.
  3. Validate with the installed shipper's loader:
     `python3 -I -B -c 'import importlib.machinery,importlib.util,sys; l=importlib.machinery.SourceFileLoader("ship",sys.argv[1]); s=importlib.util.spec_from_loader("ship",l); m=importlib.util.module_from_spec(s); l.exec_module(m); m.load_config(sys.argv[2]); print("valid")' ~/.local/libexec/sparrow/sparrow-ship ~/.config/sparrow/ship.toml.candidate`
     Check: it prints `valid`.
  4. Rename the candidate into place: `mv -f ~/.config/sparrow/ship.toml.candidate ~/.config/sparrow/ship.toml`.
     Check: the loader of step 3, run on `ship.toml`, prints `valid`.
- Ledger check, after the next shipper run that queues a file: the bytes of the ledger saved in step 1 are a prefix of
  the live ledger. Check: `cmp -n "$(wc -c < ~/.local/state/sparrow/ship/katamari.stored.ledger.pre-settle)" ~/.local/state/sparrow/ship/katamari.stored.ledger ~/.local/state/sparrow/ship/katamari.stored.ledger.pre-settle`
  prints nothing. A mismatch means the ledger was rewritten; stop and keep the saved copies.
- Undo: write the reverse candidate, which changes only the `katamari.stored` block's `settle_seconds` line back to 120:

  `python3 -I -B -c 'import re,sys; src=open(sys.argv[1]).read(); parts=src.split("[[source]]"); idx=[i for i,b in enumerate(parts) if re.search(r"^name\s*=\s*\"katamari\.stored\"\s*$", b, re.M)]; assert len(idx)==1, "katamari.stored source not found exactly once"; b=parts[idx[0]]; assert len(re.findall(r"^settle_seconds\s*=\s*900[ \t]*$", b, re.M))==1, "settle_seconds = 900 not found exactly once in the source"; parts[idx[0]]=re.sub(r"^settle_seconds\s*=\s*900[ \t]*$", "settle_seconds = 120", b, flags=re.M); open(sys.argv[2],"w").write("[[source]]".join(parts))' ~/.config/sparrow/ship.toml ~/.config/sparrow/ship.toml.reverse`

  Check: `diff ~/.config/sparrow/ship.toml ~/.config/sparrow/ship.toml.reverse` shows exactly one changed line,
  `< settle_seconds = 900` and `> settle_seconds = 120`. Validate `ship.toml.reverse` with the loader of step 3, then
  `mv -f ~/.config/sparrow/ship.toml.reverse ~/.config/sparrow/ship.toml`. The undo does not restore the saved ledger.
  Ledger lines written since step 1 stay valid, because their keys identify the files they describe.
- Stopped run: a run stopped after step 2 or 3 leaves `ship.toml.candidate`. The shipper reads only `ship.toml`, so the
  live file is unchanged. Keep the candidate as evidence:
  `mv -n ~/.config/sparrow/ship.toml.candidate ~/.config/sparrow/ship.toml.candidate.stopped-$(date -u +%Y%m%dT%H%M%SZ)`.
  A run stopped after step 4 has the new setting live; its ledger check is the one below.
- Failed ledger check: take these steps in order, and make no other change.
  1. Keep the evidence: copy the live ledger, the saved ledger copy, the saved configuration copy and the check's output
     into a new directory `~/.local/state/sparrow/ship/evidence-katamari-settle-$(date -u +%Y%m%dT%H%M%SZ)/` with `cp -p`,
     and record `sha256sum` of each copy.
  2. Report the failed check, its output and the evidence directory to the shipper's owner.
  3. Restore the configuration from its saved copy, by the undo's candidate, loader and rename: write a candidate from
     `ship.toml.pre-settle-katamari.stored`, validate it with the loader of step 3, and rename it into place.
  4. Do not restore the ledger from its saved copy. The saved copy lacks the entries recorded after step 1, and restoring
     it would queue again the files those entries describe. The shipper's owner decides the ledger restore from the evidence.
- Leaves: the saved configuration copy and the saved ledger copy. Remove them only after a shipper run has passed with
  the new setting in place.
- Effect: a bucket ships about 900 seconds after its last write, plus one shipper run. The partial artifacts already
  accepted into the store are not removed by this procedure.

#### Retention of `katamari-journal` spool files

No step in this procedure or in the installed unit removes a spool file. A file is removed only after the shipper has
taken it and an archive copy has been verified, as the repository's deletion rule requires. Until a separate change adds a
prune that depends on that verification, spool files are retained without a limit.

`sudo deploy/uninstall.sh --account ACCOUNT` removes what `install.sh` installed (the system
units, the AppArmor profile, the tmpfiles entry and the CLI link), runs `daemon-reload` and gives
`/var/lib/sparrow`, its store and its intake tree to ACCOUNT with mode 0700 and no ACLs, so
that account's user unit can serve a store there. It refuses root as ACCOUNT, and it refuses while
ACCOUNT's user units `katamari-journal-spool.service`, `sparrow-ship.timer` or `sparrow.service`
are active. It keeps `/etc/sparrow`, the users and group, the images, helpers, lexicons and
documents, and `/var/lib/sparrow/ship`. It starts and stops nothing: stop the units first.

The hand-back changes owners, modes and ACLs only. It deletes no data. Undoing it means giving the
store and intake back to `sparrow:sparrow` (`chown -R`), then reapplying the intake's ACLs. This
repository does not document the ACL commands, so restoring them is a manual step. A rerun of
`install.sh` re-owns the three directories through tmpfiles but not the files beneath them.
`deploy/tests/uninstall.sh` checks it in staging mode.

## Moving a store

The installed example uses `/var/lib/sparrow`. Moving the store requires a
maintenance window and coordinated changes to the daemon configuration, the
systemd unit's `WorkingDirectory`, `RequiresMountsFor` and `ReadWritePaths`,
and the AppArmor store rules. Also update the shipper's socket path if it reaps
acknowledged files. If intake moves, update its watch roots and the shipper's
configuration and writable paths. Keep the shipper queue and intake roots on
the same filesystem for atomic renames.

1. Record the store identity, watch roots and pending claims. Stop the
   shipper timer, let the current shipper run finish and settle pending
   claims before moving their roots.
2. Stop the daemon through `deploy/stop.sh`. Confirm a successful drain
   and copy the closed store with `deploy/copy-on-write.sh copy OLD NEW`.
   Keep the original available for rollback.
3. Apply the path changes, verify ownership and modes, reload the unit and
   AppArmor profile, and start the daemon. Verify the same store identity,
   watch coverage, durability and payload reads before resuming the timer.
