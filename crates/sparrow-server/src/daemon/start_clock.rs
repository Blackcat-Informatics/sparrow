// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Step times of the start path, from the entry of [`super::run`] to the serving flag.
//!
//! Each step records the time since entry when it completes. The serving line reports every
//! mark once, so one start of the process yields one line that names where its time went.

use std::{
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

struct Clock {
    origin: Instant,
    marks: Vec<(&'static str, Duration)>,
}

static CLOCK: Mutex<Option<Clock>> = Mutex::new(None);

fn lock() -> MutexGuard<'static, Option<Clock>> {
    // A poisoned lock still holds consistent marks: each push is a single operation.
    CLOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Start the clock at the entry of a start. A later call restarts it.
pub(super) fn begin() {
    *lock() = Some(Clock {
        origin: Instant::now(),
        marks: Vec::new(),
    });
}

/// Record that the step `name` completed at the current time since [`begin`]. A call without a
/// started clock records nothing.
pub(super) fn mark(name: &'static str) {
    if let Some(clock) = lock().as_mut() {
        clock.marks.push((name, clock.origin.elapsed()));
    }
}

/// Take the marks recorded since [`begin`] and format them as the serving line. The marks are
/// cumulative milliseconds from entry, in the order the steps completed.
pub(super) fn take_serving_line() -> Option<String> {
    let clock = lock().take()?;
    let total = clock.origin.elapsed();
    let steps = clock
        .marks
        .iter()
        .map(|(name, elapsed)| format!("{name}={}", elapsed.as_millis()))
        .collect::<Vec<_>>()
        .join(" ");
    Some(format!(
        "sparrowd: start_ms total={} {steps}",
        total.as_millis()
    ))
}
