// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Wall-clock reads for tests that place event times relative to the receipts they ingest.

/// The wall clock in Unix milliseconds.
///
/// # Panics
/// Panics when the system clock is before the Unix epoch, which a test host does not produce.
#[must_use]
pub fn wall_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("INVARIANT: the test host clock is after the Unix epoch")
        .as_millis() as u64
}
