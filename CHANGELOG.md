<!--
SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
-->

# Changelog

## Unreleased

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
