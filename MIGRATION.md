<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Clean installation of the shard release

**Destructive reset. All existing Sparrow stores are wiped.** The replacement
starts with empty local storage, an empty Sparrow archive namespace and a new
store identity. Earlier logs cannot be recovered through Sparrow. There is no
conversion tool, format upgrade, legacy reader, replay of old queues, historical
backfill or period of dual writing.

This procedure applies only to a qualified shard release. The current database
binary cannot perform it. Publication of this guide authorizes no live action.

## Before the maintenance window

1. Complete the [qualification runs](PLAN.md#workload-checks) on scratch
   paths. Prepare matching daemon, client library, shipper, CLI and MCP builds.
   Inventory every producer, including services with private state roots.
2. Resolve configured paths, service environments, mount identities and
   ownership. Record the exact local and remote Sparrow roots and each
   producer's state paths. Separate shared directories before the reset.
   Preserve configuration, credentials, source bindings and original producer
   files. Never clear a shared mount, a system journal or another service's data.
3. Confirm the NAS is mounted at the intended destination and that every
   affected host and spool is accounted for. If identity, access or ownership
   is uncertain, stop before deletion. Obtain an explicit window for the
   destructive operation and communicate the expected gap.

## Reset and start

1. Quiesce delivery on all producers, including timers and socket activation.
   Stop shippers. While the daemon still runs, save its list of sources to a
   file outside all Sparrow data, as [Replacing a store](deploy/README.md#replacing-a-store)
   describes. Stop the daemon. Verify there are no remaining writers or
   open handles to the selected state. Record the last receipt time and
   outstanding queue counts. No drain into the replacement is performed.
2. Wipe only the inventoried Sparrow data. Verify the mounts again before
   clearing the following state and check each location is empty afterwards.

   | Owner | State to remove |
   | --- | --- |
   | Daemon | Every old database and shard store, catalogues, indexes, write logs, staging, claims, temporary data and caches |
   | Archive | All old Sparrow archive files, manifests, partial copies and store identities in the dedicated NAS namespace |
   | Shippers | Sparrow intake copies, ledgers, journals, file positions and spool cursors |
   | Producers | Sparrow client spools, quarantines, file-set journals, receipts and recorded store bindings under every service identity |

3. Install the matching builds and provision empty writable roots using the
   [deployment layout](docs/deployment.md#shard-deployment). Restore only
   reviewed configuration and access controls. Start one daemon, verify a
   fresh identity and empty catalogue, and check the CLI and MCP handshake.
   Set `expected_store_id` in `server.toml` to the fresh identity and restart,
   so that no later start opens or creates another store.
4. Establish new collection boundaries at the current journal cursor and
   existing file ends. Exclude already completed files. Start collection at
   those boundaries. Keep unavailable producers disabled until their old
   Sparrow state has also been cleared.

## Verify and recover

Send a uniquely identifiable test line. Observe it on a filtered tail and
retrieve it through both search clients. Roll a shard, verify the unchanged
NAS copy, read it through the archive path and check that it appears once.
Check all write locations and counters. Activate the [source cohorts](PLAN.md#workload-checks)
only when these checks pass, each with
[`deploy/activate-sources.sh`](deploy/README.md#8-activate-the-sources). It stops at the first
source that has no record in the store.

After activation, compare the saved list of sources with the new store. Explain
each source that it reports as silent before the window closes.

If any step fails, stop activation and report the failed step, affected
sources and time gap. Correct the installation and repeat from a clean state
under an authorized window. A partial wipe is irreversible. Never reopen an
old store with the new daemon or attach an old queue to the new identity.
