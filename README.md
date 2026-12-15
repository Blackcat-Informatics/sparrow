<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

<p align="center">
  <img src="./docs/sparrow-logo.svg" alt="Sparrow logo: a black cat gently holding a sparrow" width="128" height="128">
</p>

<h1 align="center">Sparrow</h1>

<p align="center">
  <em>One place to search and follow server logs.</em>
</p>

<p align="center">
  <a href="./LICENSING.md"><img src="https://img.shields.io/badge/runtime%20license-MIT%20OR%20Apache--2.0%20OR%20MulanPSL--2.0-blue.svg" alt="Runtime license: MIT OR Apache-2.0 OR MulanPSL-2.0"></a>
  <img src="https://img.shields.io/badge/MSRV-1.98-orange.svg" alt="MSRV 1.98">
  <a href="https://github.com/Blackcat-Informatics/purrdf"><img src="https://img.shields.io/badge/built%20on-PurRDF-111214.svg" alt="Built on PurRDF"></a>
</p>

Sparrow brings system journals, syslog, application logs and JSONL events on
one Linux host together for people and debugging agents. Use the CLI or MCP to
find a request across services, follow a busy host without noisy providers or
reconstruct a few minutes around a failure. Keep independent copies of anything
irreplaceable.

## Shard design

The [delivery plan](PLAN.md) replaces database storage with time- and
size-bounded GTS files. A page holds many log records and a small RDF
description. Search narrows the time range and providers, probes substring
indexes and checks original bytes. Closed files move unchanged to the NAS.

| Read about | Guide |
| --- | --- |
| Intake, storage and ownership | [Architecture](docs/architecture.md#shard-architecture) and [glossary](docs/glossary.md) |
| Log queries and live tail | [Interfaces](docs/interfaces.md#log-interface) and [search](docs/query-streaming.md#shard-search) |
| Writing and rotating files | [Pages](docs/segment-format.md#shard-pages) and [store](docs/segment-store.md#shard-lifecycle) |
| Local limits and historical reads | [Archive](docs/archive-format.md#shard-retention) |
| Release installation | [Destructive reset](MIGRATION.md) and [deployment](docs/deployment.md#shard-deployment) |

**Build status.** The current production binary uses RocksDB. Its GTS writer
is available on scratch instances. The shard release requires an empty
installation. The commands below exercise the current build only.

## Quickstart

Build from source on Linux with Rust 1.98 or newer, a C and C++ toolchain, Make,
`capnp` (the Cap'n Proto compiler), libclang, Git, `tar`, and Python 3.11 or
newer. Clone PurRDF beside Sparrow. The lexicon tool reads the revision pinned
in [`registry/compatibility.toml`](registry/compatibility.toml).

```bash
git clone https://github.com/Blackcat-Informatics/purrdf ../purrdf
make build-runtime
```

From the checkout root, create a disposable store and start the daemon in the
foreground. The example binds a private Unix socket and installs no service.

```bash
demo=.stage/quickstart
mkdir -p .stage
mkdir -m 700 "$demo"
lexicons="$(tools/purrdf-lexicons.sh "$PWD" "$demo/bin")/artifacts"
cat > "$demo/server.toml" <<EOF
data_dir = "$demo/store"
socket_path = "$demo/store/rpc.sock"
text_lexicon_dir = "$lexicons"
instance_role = "scratch"
disk_budget = 536870912
maintenance_reserve = 67108864
max_records = 4096
max_pin_members = 1024
max_concurrent_requests = 4
EOF
target/release/sparrowd --config "$demo/server.toml"
```

Once it reports that it is serving, open a second terminal in the checkout
and import one JSONL record.

```bash
demo=.stage/quickstart
printf '%s\n' '{"message":"Sparrow quickstart","level":"info"}' > "$demo/event.jsonl"
target/release/sparrow "$demo/store/rpc.sock" status
target/release/sparrow "$demo/store/rpc.sock" ingest demo-1 quickstart jsonl "$demo/event.jsonl"
target/release/sparrow "$demo/store/rpc.sock" records --source quickstart --limit 10
```

The last command lists the imported record. Stop the foreground daemon with
Ctrl-C. See the [deployment guide](docs/deployment.md) for a long-running
service and the [archive format](docs/archive-format.md) for retention setup.

## Contributing

Use Rust 1.98.1 or newer with rustfmt and Clippy for verification. The gate
uses Git 2.54 or newer and the same sibling PurRDF checkout as the quickstart.
`b3sum` is not a gate prerequisite: the shipper (`deploy/libexec/sparrow-ship`)
and CI (`.github/workflows/ci-lane.yaml`) use it. Install the helper census and
commit hook before running the gate.

```bash
make install-census
make install-hooks
make check
```

See [CONTRIBUTING.md](./CONTRIBUTING.md) for the gate, the PurRDF reuse rules
and the helper ledger, and [deploy/README.md](deploy/README.md) for installing
the service.

## License

Sparrow is licensed under your choice of [MIT](./LICENSE-MIT),
[Apache-2.0](./LICENSE-APACHE) or [MulanPSL-2.0](./LICENSE-MULAN). See
[LICENSING.md](./LICENSING.md) for details, documentation licensing and
contribution terms. Report vulnerabilities as described in
[SECURITY.md](./SECURITY.md).
