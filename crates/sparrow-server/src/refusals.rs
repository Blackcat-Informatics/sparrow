// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! How often each operation was answered with each error code since the daemon started.
//!
//! [`crate::rpc::failure`] writes every error answer except those of a SPARQL run, whose page
//! carries its own outcome; both count here. The process holds one table, which a store reopen
//! keeps. The gates in front of the service run
//! each operation inside [`Refusals::during`], which names the operation. The
//! operations and the codes are fixed names, so the table is bounded.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

/// Least time between two journal lines.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

tokio::task_local! {
    /// The operation the current call serves, and the table its refusals count in.
    static OPERATION: (Refusals, &'static str);
}

/// One row: the operation, the error code, and whether the answer says that a retry can succeed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Refused {
    pub(crate) operation: &'static str,
    pub(crate) code: &'static str,
    pub(crate) retryable: bool,
}

#[derive(Default)]
struct Table {
    /// The answers since the start, and those of them that a journal line has reported.
    rows: BTreeMap<Refused, (u64, u64)>,
    reported_at: Option<Instant>,
}

/// The table, shared by every connection's service.
#[derive(Clone, Default)]
pub(crate) struct Refusals(Arc<Mutex<Table>>);

impl Refusals {
    fn table(&self) -> std::sync::MutexGuard<'_, Table> {
        // The counts are plain integers; a poisoned lock holds nothing half-updated.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Run `call` as `operation`: an error it answers counts for that operation.
    pub(crate) async fn during<F: Future>(&self, operation: &'static str, call: F) -> F::Output {
        OPERATION.scope((self.clone(), operation), call).await
    }

    /// The counts since the daemon started, in the order of operation and code.
    pub(crate) fn snapshot(&self) -> Vec<(Refused, u64)> {
        let table = self.table();
        table
            .rows
            .iter()
            .map(|(row, (total, _))| (*row, *total))
            .collect()
    }

    /// The journal line for the answers since the last one, or `None` when there are none or the
    /// last line is less than [`REPORT_INTERVAL`] old. The line names no caller and no payload.
    pub(crate) fn report(&self, now: Instant) -> Option<String> {
        let mut table = self.table();
        if table
            .reported_at
            .is_some_and(|at| now.saturating_duration_since(at) < REPORT_INTERVAL)
        {
            return None;
        }
        let line = table.unreported()?;
        table.reported_at = Some(now);
        Some(line)
    }

    /// The journal line for the answers that no line has reported, for the end of the process.
    pub(crate) fn last_report(&self) -> Option<String> {
        self.table().unreported()
    }
}

impl Table {
    /// The line for the answers that no line has reported, which it marks as reported.
    fn unreported(&mut self) -> Option<String> {
        let mut line = String::new();
        for (row, (total, reported)) in &mut self.rows {
            if total != reported {
                // Writing to a `String` cannot fail.
                let _ = write!(
                    line,
                    " {}/{}/{}={} (total {total})",
                    row.operation,
                    row.code,
                    if row.retryable {
                        "retryable"
                    } else {
                        "permanent"
                    },
                    *total - *reported
                );
                *reported = *total;
            }
        }
        (!line.is_empty()).then(|| format!("sparrowd: error answers since the last report:{line}"))
    }
}

/// Count one error answer for the operation being served. An answer outside a gate, such as one of
/// a capability that a call returned, has no operation and is not counted.
pub(crate) fn count(code: &'static str, retryable: bool) {
    let _ = OPERATION.try_with(|(refusals, operation)| {
        let row = Refused {
            operation,
            code,
            retryable,
        };
        refusals.table().rows.entry(row).or_default().0 += 1;
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INVARIANT: each answer counts once for its operation and code, and the journal reports every
    /// one of them once: at most one line in each interval, and the rest at the end.
    #[tokio::test(start_paused = true)]
    async fn answers_count_per_operation_and_are_reported_at_a_bounded_rate() {
        let refusals = Refusals::default();
        assert_eq!(refusals.report(Instant::now()), None);
        refusals
            .during("ingest", async { count("STORAGE_PRESSURE", true) })
            .await;
        let line = refusals
            .report(Instant::now())
            .expect("the first is reported");
        assert!(
            line.contains("ingest/STORAGE_PRESSURE/retryable=1 (total 1)"),
            "{line}"
        );
        for _ in 0..3 {
            refusals
                .during("ingest", async { count("STORAGE_PRESSURE", true) })
                .await;
        }
        refusals
            .during("discover", async { count("RESOURCE_LIMIT", true) })
            .await;
        count("OUTSIDE", false);
        assert_eq!(refusals.report(Instant::now()), None);
        tokio::time::advance(REPORT_INTERVAL).await;
        let line = refusals
            .report(Instant::now())
            .expect("the interval passed");
        assert!(
            line.contains("ingest/STORAGE_PRESSURE/retryable=3 (total 4)"),
            "{line}"
        );
        assert!(
            line.contains("discover/RESOURCE_LIMIT/retryable=1 (total 1)"),
            "{line}"
        );
        let counts: Vec<u64> = refusals
            .snapshot()
            .iter()
            .map(|(_, count)| *count)
            .collect();
        assert_eq!(counts, [1, 4]);
        refusals
            .during("flush", async { count("SHUTTING_DOWN", true) })
            .await;
        let line = refusals.last_report().expect("the end reports the rest");
        assert!(line.contains("flush/SHUTTING_DOWN/retryable=1"), "{line}");
        assert_eq!(refusals.last_report(), None);
    }
}
