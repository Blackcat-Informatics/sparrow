<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->
# Contributing to Sparrow

Thanks for your interest in Sparrow. This repository holds the Rust workspace
for the single-host log service: the storage core, the server with its
Cap'n Proto RPC, CLI and stdio MCP adapter, and the producer client. The
RAF helper census guards against duplicated code. Issues and pull requests
are welcome.

Read [the delivery plan](PLAN.md), [the architecture](docs/architecture.md) and
[the interfaces](docs/interfaces.md) before changing behaviour.

## Ways to contribute

- **Report a bug or request a feature.** Open an issue with a minimal
  reproduction: a sanitized input record, the command or RPC call, and what Sparrow
  reported.
- **Fix a bug or add a feature.** Open a pull request against `main` from a
  topic branch.
- **Improve the docs.** Corrections to the README and [`docs/`](./docs/) are
  very welcome.

## Design rules that pull requests must respect

- **Reuse PurRDF.** PurRDF owns RDF semantics, codecs, JSON and Markdown
  projection, SPARQL, text analysis, scoring and query governors. Sparrow owns
  storage, retention, pins and ingestion coordination. Do not write a second
  parser, evaluator, projector, tokenizer, scoring law or utility that PurRDF
  already supplies. A missing public PurRDF seam is an upstream task, not
  permission to copy private implementation code.
- **One home per helper.** Give each local helper one implementation and route
  callers through it. Shared test scaffolding belongs in the dev-only
  `sparrow-test-support` crate, not in copied files or cross-package `#[path]`
  modules.
- **Record helpers in the ledger.** `helpers-ledger.ttl` names each helper's
  owner and its reuse rules. Add an ownership job when you introduce or adopt
  a helper. Resolve a duplicate by sharing the code or adopting PurRDF. A
  necessary independent copy needs a narrowly scoped variant or exact-member
  `Distinct` entry with a documented reason. Do not relax detectors or add
  blanket exceptions to pass the gate.
- **Fail loudly.** Missing dependencies and broken invariants must produce
  actionable errors. Do not hide them behind silent fallbacks, swallowed
  errors, stubs or partial success.
- **Keep runtime crates independent of tooling.** No runtime crate may depend
  on `sparrow-test-support`. Install the census separately with
  `make install-census`.

## Development

Prerequisites:

- Rust 1.101.0 or newer with rustfmt and Clippy
- `capnp` (the Cap'n Proto compiler) and libclang, for the RPC schema and the
  RocksDB bindings
- Git 2.54 or newer, Python 3.11 or newer, `b3sum` and `tar`
- A sibling PurRDF checkout at `../purrdf` that contains the revision pinned
  in [`registry/compatibility.toml`](registry/compatibility.toml). The tests
  read its text lexicons, which `tools/purrdf-lexicons.sh` extracts with
  `git archive` at that revision. The helper census reads the committed objects
  at that revision from the sibling checkout.

```bash
git clone https://github.com/Blackcat-Informatics/purrdf ../purrdf
git -C ../purrdf checkout "$(sed -n 's/^git_revision = "\(.*\)"/\1/p' registry/compatibility.toml)"
```

The main commands:

```bash
make install-census # install the pinned cargo-raf-census under $HOME/.cache/sparrow-census-VERSION; put its bin first on PATH
make check          # the gate: tools, fmt, release Clippy, release tests, census
make install-hooks  # run make precommit as an additive pre-commit hook
make fmt            # apply rustfmt
make census         # local duplicate baseline
make census-cross   # report policy findings against the pinned PurRDF source
make build-runtime  # release build of the server and client binaries
make test-long      # the tests excluded from make check for their run time
```

`make check` is the whole gate. It runs the checks that need no build first: the
census self-tests and pinned cross-workspace check, formatting, and the deploy
shell tests. A failure there stops the gate before any build is
admitted. The gate then checks the build with release-profile Clippy over every
target and each shipped crate with warnings denied, and runs the release test
suite. `make all` runs the same gate. Release builds of RocksDB are slow the
first time. Later runs reuse the target directory.

The test step builds the libraries, the test programs and the binaries they start, and runs the
documentation tests. It builds no example: Clippy checks the examples, and `make install-bin` links the ones
that are installed. A binary has `test = false`, so a unit test in its `main.rs` would not run. Put the
code and its tests in the library.

Tests whose run time exceeds the gate budget carry `#[ignore]` and are excluded from `make check`. `make test-long` runs every one of them by exact name in release; run it when a change touches their behaviour.

The gate builds and tests the release profile because the release profile is
what ships. The debug-profile test suite is not a gate. A test that passes in
release and fails in debug shows a timing dependence; file it and fix it
instead of ignoring it.

GitHub CI first reads the changed paths with `tools/ci-plan.sh`. When documents
alone changed, meaning Markdown files and the images in `docs/`, it builds nothing
and the `make check` status passes. Otherwise it runs the compile and census
checks and then, when they pass, the release tests, and `make check` passes only
when both succeed. When a build or a test starts to read a document, remove that
path from the documents in `tools/ci-plan.sh`.

The helper ledger, `helpers-ledger.ttl`, uses canonical RDF 1.2 Turtle. Its
`BASE` line is a digest of the ledger content, so editing a row by hand makes
`make census-check` refuse the ledger until the digest is regenerated.

To register a shared helper, add its job rows to the ledger (`jobId`,
`homeSymbol` as the owner, `entryPoint`, `specRef`, `summary`, `enforced` and
`vectorPath`), then re-seal the ledger in place from the repository root:

```bash
cargo-raf-census --workspace "$PWD" reseal --in-place
make census-check
```

`reseal` verifies every row, writes the canonical text with a `BASE` that
matches it, and refuses a row that does not verify. Without `--in-place` it
writes to standard output, or to a new file with `--out`. Check the result
with `cargo-raf-census dump-ledger --format turtle`. Commit the re-sealed
ledger with the helper.
[RAF ledger reference](https://github.com/Blackcat-Informatics/rust-agentic-foundations/blob/v0.10.1/docs/capabilities/census-ledger.md)

### Dependency guidance

`raf-skills.ttl` records the dependency skills that this repository approves and where they are
installed. It approves none: no direct dependency in `Cargo.lock` ships a skill that Census finds.
A sync installs the `raf-discovery` skill only, under `.agents/skills` and `.claude/skills`. Git
ignores both copies.

The command needs Census 0.12.0. `make install-census` installs the older version that the gate
requires, so keep 0.12.0 in a directory of its own and name it by its path:

```sh
cargo install --locked --version '=0.12.0' --root "$HOME/.local/raf-census" cargo-raf-census
RAF_CENSUS="$HOME/.local/raf-census/bin/cargo-raf-census"
"$RAF_CENSUS" discovery-skills --file PATH --task "goal"
"$RAF_CENSUS" discovery-skills --sync
```

After a change to `Cargo.lock`, run the discovery without a file. Open each skill it names by its
digest and review it before adding the digest to `raf-skills.ttl`.

### Commit hooks

Run `make install-hooks` once in each checkout. It uses Git 2.54's additive
`hook.<name>` configuration to run `make precommit` (formatting and release Clippy) before every commit, and it
preserves any hooks you already have.

**Never bypass commit verification.** Do not use the commit command's
verification-skipping options, `-n`, `SKIP=`, `HUSKY=0` or any equivalent
escape hatch. If the hook is slow, wait for it. If it fails, fix the code. If
a change cannot pass, do not commit it; say so in the pull request instead.

## Before you open a pull request

- Run `make check` and make sure it is green.
- Add or extend tests only where they protect a named behaviour, regression,
  boundary or invariant. Prefer extending an existing behavioural case.
- Update the docs when the change is user-visible, including
  [the interfaces](docs/interfaces.md) for any RPC, MCP or CLI change.
- Keep `helpers-ledger.ttl` current for any helper you added or adopted.
- Write commit subjects as a plain imperative sentence describing the
  behaviour, for example `Bound the service's CPU and disk use`.

## License

Sparrow is licensed under **MIT OR Apache-2.0 OR MulanPSL-2.0**, at your
option. Unless you explicitly state otherwise, any contribution you submit
for inclusion is licensed under the same three-way choice, without any
additional terms or conditions.

Contributors are responsible for the provenance and licensing of everything they submit, regardless of the tools, methods or assistance used in its creation.

New source files carry the SPDX header:

```text
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
```

See [LICENSING.md](./LICENSING.md) for the full terms, including the
contributor relicensing grant.

## Dependency checks

Run `cargo deny --locked check` against the workspace before preparing a
release. The policy checks the locked dependencies for advisories, license
compatibility, wildcard dependencies and unapproved sources.

## Releases

`sparrow-limits` and `sparrow-client` are the crates that publish to crates.io;
the others set `publish = false`. A release has the version that `sparrow-client`
declares. `sparrow-limits` moves to that version only when it changes.
`CHANGELOG.md` has a section headed `## VERSION - DATE` for the release, with the
date as `YYYY-MM-DD`.

To release, merge the version change and the changelog section, then push a tag
named `vVERSION` on that merge. The tag is the only publish path: a crate is
published to crates.io only by the `Release` workflow, never by a direct
`cargo publish`. The workflow does this in order and stops at the first failure:

1. It requires the tagged commit to be on main, and the tag to name the version
   `sparrow-client` declares and a changelog section.
2. It runs the compile and test lanes.
3. It packages `sparrow-client`, and `sparrow-limits` when the tag names its
   version too, once, with the Rust version that `Cargo.toml` declares as
   `rust-version`. It attests the files with build provenance.
4. It packages again in the publishing job and requires the attested bytes. It
   uploads each crate that crates.io lacks, `sparrow-limits` first, and stops
   when crates.io holds the version with other contents.
5. It requires crates.io to state and serve the attested digests
   (`tools/release-registry.sh`).
6. It creates the GitHub release from the changelog section. The release carries
   no files. An existing release must hold the same text.

After a failure, run the failed jobs again: finished uploads are recognized by
their digest and left alone. Check a published crate against its attestation with
`gh attestation verify FILE --repo Blackcat-Informatics/sparrow`.

The workflow authenticates to crates.io with trusted publishing and holds no
registry token. Each published crate needs a trusted publisher on crates.io for
this repository and the workflow file `release.yaml`. Its environment may be
blank or `crates-io`, the environment the publish job runs in. That environment
requires no approval: a pushed release tag publishes as soon as its lanes pass,
so push one only for an authorized release.

## Contributor License Agreement

Contributions are accepted under the Blackcat Informatics® Inc. Individual
Contributor License Agreement:
https://gist.github.com/paudley/9dc0e45e79ad668b4c74b6c55a93e710

CLA Assistant asks for your signature on your first pull request. One
signature covers every Blackcat Informatics® repository that refers to it.

## Conduct and security

Participation is governed by the [Code of Conduct](./CODE_OF_CONDUCT.md).
Report vulnerabilities privately as described in [SECURITY.md](./SECURITY.md),
not in a public issue.
