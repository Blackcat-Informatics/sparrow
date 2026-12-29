// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Warnings in the journal before storage pressure refuses writes.
//!
//! Three conditions lead to a refusal: a filesystem runs out of free space, segments without an
//! archive copy fill the segment store's budget, and retention makes no room in a store that is
//! at its budget, for example because the archive does not answer.

use sparrow_core::{Error, HeldBytes, SpaceFloor, Store};
use std::{os::unix::fs::MetadataExt, path::Path};

/// How often a condition that continues is reported again, in milliseconds.
const REPEAT_INTERVAL_MS: u64 = 60 * 60 * 1000;

/// How long the closed segments may hold more than a retention pass leaves before that counts as
/// retention making no room. An archive pass runs each minute by default.
const NO_ROOM_AFTER_MS: u64 = 10 * 60 * 1000;

/// One condition: it warns each time it begins, once each [`REPEAT_INTERVAL_MS`] while it lasts,
/// and once when it ends. Its caller keeps the end apart from the begin, so a figure that hovers
/// at the mark does not begin again and again.
#[derive(Debug, Default)]
struct Condition {
    /// Unix milliseconds of the last warning of the condition that stands.
    standing: Option<u64>,
}

/// What to write for one observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Report {
    Nothing,
    Warn,
    Ended,
}

impl Condition {
    fn observe(&mut self, holds: bool, now: u64) -> Report {
        match (holds, self.standing) {
            (false, None) => Report::Nothing,
            (false, Some(_)) => {
                self.standing = None;
                Report::Ended
            }
            (true, Some(last)) if now.saturating_sub(last) < REPEAT_INTERVAL_MS => Report::Nothing,
            (true, _) => {
                self.standing = Some(now);
                Report::Warn
            }
        }
    }

    /// Low free space on the filesystem of `dir`. It begins under twice `min_free` and ends at
    /// two and a half times `min_free`.
    fn low_space(&mut self, dir: &Path, free: u64, min_free: u64, now: u64) -> Option<String> {
        let hold = if self.standing.is_some() {
            min_free / 2
        } else {
            0
        };
        let mark = min_free.saturating_mul(2).saturating_add(hold);
        let dir = dir.display();
        match self.observe(free < mark, now) {
            Report::Warn => Some(format!(
                "sparrowd: warning: free space is low: {free} bytes free on the filesystem holding {dir}; writes are refused under {min_free} bytes; free space on this filesystem"
            )),
            Report::Ended => Some(format!(
                "sparrowd: free space is no longer low: {free} bytes free on the filesystem holding {dir}"
            )),
            Report::Nothing => None,
        }
    }
}

/// The conditions of one daemon. The accept loop advances them with the clock it observed.
#[derive(Debug, Default)]
pub(crate) struct StorageWarnings {
    data_space: Condition,
    segment_space: Condition,
    unarchived: Condition,
    no_room: Condition,
    /// Unix milliseconds since which the closed segments hold more than retention leaves.
    crowded_since: Option<u64>,
}

impl StorageWarnings {
    /// The journal lines that the free space and the segments of `store` call for at `now` (Unix
    /// milliseconds). While `paused`, the refusal for low space on the data directory's
    /// filesystem has begun and has its own lines, so that warning is not advanced.
    ///
    /// # Errors
    /// Fails when a filesystem cannot be measured.
    pub(crate) fn observe(
        &mut self,
        store: &Store,
        paused: bool,
        now: u64,
    ) -> Result<Vec<String>, Error> {
        let mut lines = Vec::new();
        let mut unmeasured = None;
        let floor = store.space_floor();
        if !paused {
            match floor.free() {
                Ok(free) => lines.extend(self.data_space.low_space(
                    floor.dir(),
                    free,
                    floor.min_free(),
                    now,
                )),
                Err(error) => unmeasured = Some(error),
            }
        }
        if let Some(segments) = store.segment_store() {
            lines.extend(self.segments(segments.held_bytes(), now));
            let own = segments.space_floor();
            if !same_filesystem(floor, own) {
                match own.free() {
                    Ok(free) => lines.extend(self.segment_space.low_space(
                        own.dir(),
                        free,
                        own.min_free(),
                        now,
                    )),
                    Err(error) => unmeasured = Some(error),
                }
            }
        }
        // A figure that was read is not lost to one that was not: its line comes first.
        match unmeasured {
            Some(error) if lines.is_empty() => Err(error),
            _ => Ok(lines),
        }
    }

    /// The lines for the segment store's budget. Unarchived segments warn over half of the budget
    /// and end at three eighths of it.
    fn segments(&mut self, held: HeldBytes, now: u64) -> Vec<String> {
        let HeldBytes {
            closed,
            unarchived,
            keep,
            budget,
            ..
        } = held;
        let mut lines = Vec::new();
        let mark = if self.unarchived.standing.is_some() {
            budget / 8 * 3
        } else {
            budget / 2
        };
        match self.unarchived.observe(unarchived > mark, now) {
            Report::Warn => lines.push(format!(
                "sparrowd: warning: segments without an archive copy hold {unarchived} bytes of the budget of {budget}; writes are refused when it is full; check the archive and the archive failure in `sparrow status`"
            )),
            Report::Ended => lines.push(format!(
                "sparrowd: segments without an archive copy hold only {unarchived} bytes of the budget of {budget}"
            )),
            Report::Nothing => {}
        }
        let since = if closed > keep {
            Some(*self.crowded_since.get_or_insert(now))
        } else {
            self.crowded_since = None;
            None
        };
        let no_room = since.is_some_and(|since| now.saturating_sub(since) >= NO_ROOM_AFTER_MS);
        match self.no_room.observe(no_room, now) {
            Report::Warn => lines.push(format!(
                "sparrowd: warning: retention makes no room: closed segments hold {closed} bytes of the budget of {budget}, more than the {keep} a pass leaves; writes are refused when it is full; check that the archive answers and the archive failure in `sparrow status`"
            )),
            Report::Ended => lines.push(format!(
                "sparrowd: retention made room: closed segments hold {closed} bytes of the budget of {budget}"
            )),
            Report::Nothing => {}
        }
        lines
    }
}

/// Whether both floors measure one filesystem. Directories that cannot be compared count as two,
/// which can repeat a warning and never hides one.
fn same_filesystem(one: &SpaceFloor, other: &SpaceFloor) -> bool {
    let device = |floor: &SpaceFloor| std::fs::metadata(floor.dir()).map(|found| found.dev());
    matches!((device(one), device(other)), (Ok(one), Ok(other)) if one == other)
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;
    const MINUTE: u64 = 60 * 1000;

    /// INVARIANT: low space warns before the floor refuses a write, each time it begins, once an
    /// hour while it lasts, and reports its end. A figure that hovers at the mark adds no line.
    #[test]
    fn low_space_warns_at_each_beginning_and_hourly_until_it_ends() {
        let mut low = Condition::default();
        let mut at = |free, now| low.low_space(Path::new("/data"), free, 4 * GIB, now);
        assert_eq!(at(8 * GIB, 0), None);
        let line = at(8 * GIB - 1, 1).expect("it begins above the floor");
        assert!(line.contains(&(8 * GIB - 1).to_string()) && line.contains("/data"));
        assert_eq!(at(9 * GIB, 2), None, "it hovers");
        assert_eq!(at(5 * GIB, REPEAT_INTERVAL_MS), None);
        assert!(at(5 * GIB, 1 + REPEAT_INTERVAL_MS).is_some(), "it lasts");
        let ended = at(10 * GIB, 2 + REPEAT_INTERVAL_MS).expect("it ends");
        assert!(ended.contains("no longer low"), "{ended}");
        assert!(at(5 * GIB, 3 + REPEAT_INTERVAL_MS).is_some(), "it returns");
    }

    /// INVARIANT: both ways the segment budget can fill are named while writes are still accepted:
    /// segments without a copy, and a full store in which retention makes no room. A store that
    /// goes over the mark between two passes is no cause for a warning.
    #[test]
    fn the_segment_budget_warns_of_missing_copies_and_of_retention_that_makes_no_room() {
        let held = |closed, unarchived| HeldBytes {
            closed,
            unarchived,
            keep: 47 * GIB,
            budget: 48 * GIB,
            ..HeldBytes::default()
        };
        let mut warnings = StorageWarnings::default();
        assert!(warnings.segments(held(47 * GIB, 24 * GIB), 0).is_empty());
        let lines = warnings.segments(held(47 * GIB, 24 * GIB + 1), 1);
        assert!(lines.len() == 1 && lines[0].contains("without an archive copy"));
        assert!(warnings.segments(held(47 * GIB, 20 * GIB), 2).is_empty());
        assert_eq!(warnings.segments(held(47 * GIB, 18 * GIB), 3).len(), 1);

        let mut warnings = StorageWarnings::default();
        assert!(warnings.segments(held(47 * GIB + 1, GIB), 0).is_empty());
        assert!(warnings.segments(held(47 * GIB, 0), MINUTE).is_empty());
        assert!(
            warnings
                .segments(held(47 * GIB + 1, GIB), 2 * MINUTE)
                .is_empty()
        );
        assert!(
            warnings
                .segments(held(47 * GIB + 1, GIB), 11 * MINUTE)
                .is_empty()
        );
        let lines = warnings.segments(held(47 * GIB + 1, GIB), 12 * MINUTE);
        assert!(lines.len() == 1 && lines[0].contains("retention makes no room"));
        let lines = warnings.segments(held(47 * GIB, 0), 13 * MINUTE);
        assert!(lines.len() == 1 && lines[0].contains("made room"));
    }
}
