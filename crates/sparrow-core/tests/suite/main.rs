// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The single integration-test target of `sparrow-core`. One target links the crate once
//! for all of its integration tests; each former test file is one module.

mod archive_segment;
mod enospc;
mod payload_index;
mod segment;
mod segment_store;
mod segment_strict;
mod storage;
