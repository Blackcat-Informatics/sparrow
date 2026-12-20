// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The mapping from a source's rule to its collector. Every configured rule maps to exactly
//! one collector, and the journal forwarder is not one of them: it owns its own cursor.

use crate::config::Rule;

/// How a rule's files are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Collector {
    /// Read the file's new complete records by offset, following it while it grows.
    FollowFile,
    /// Read the whole file once, when it is finished.
    FinishedFile,
}

/// The collector a rule maps to.
#[must_use]
pub const fn for_rule(rule: Rule) -> Collector {
    match rule {
        Rule::Daily => Collector::FollowFile,
        Rule::Sealed | Rule::Settled => Collector::FinishedFile,
    }
}

/// Whether a finished-file collector may read a file now.
///
/// The file must have been quiet for `settle_seconds` as of `now`. A `sealed` file also needs
/// its manifest, `<name>.manifest.json`, to exist. Times are Unix seconds passed in by the
/// caller, so the decision holds for any clock.
#[must_use]
pub fn finished(rule: Rule, settle_seconds: u64, modified: u64, now: u64, manifest: bool) -> bool {
    let quiet = now.saturating_sub(modified) >= settle_seconds;
    match rule {
        Rule::Daily => true,
        Rule::Settled => quiet,
        Rule::Sealed => quiet && manifest,
    }
}

#[cfg(test)]
mod tests {
    use super::{Collector, finished, for_rule};
    use crate::config::Rule;

    #[test]
    fn every_rule_maps_to_one_collector_and_sealed_needs_its_manifest() {
        assert_eq!(for_rule(Rule::Daily), Collector::FollowFile);
        assert_eq!(for_rule(Rule::Sealed), Collector::FinishedFile);
        assert_eq!(for_rule(Rule::Settled), Collector::FinishedFile);
        assert!(!finished(Rule::Sealed, 300, 0, 1_000, false));
        assert!(finished(Rule::Sealed, 300, 0, 1_000, true));
        assert!(!finished(Rule::Settled, 600, 500, 1_000, true));
        assert!(finished(Rule::Settled, 600, 400, 1_000, false));
    }
}
