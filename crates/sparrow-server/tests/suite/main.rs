// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The single integration-test target of `sparrow-rpc-tests`. One target links the daemon
//! and fixtures once for all of its integration tests; each former test file is one module.

#[path = "common.rs"]
#[allow(dead_code)]
mod common;

mod daemon;
mod journal_forward;
mod rpc_consume;
mod rpc_ingest;
mod rpc_producer;
mod rpc_query;
mod rpc_wire;
mod segment_archive_status;
mod segment_ingest_refusals;
mod segment_scratch_proof;
mod segment_small_providers;
mod spool_adoption;
