// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! File-name patterns: a literal name, or a name with one `*` standing for any run of
//! characters. Config validation refuses anything with more than one `*`.

/// Whether `name` matches `pattern`.
pub(crate) fn matches(pattern: &str, name: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == name,
        Some((prefix, suffix)) => {
            name.len() >= prefix.len() + suffix.len()
                && name.starts_with(prefix)
                && name.ends_with(suffix)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn a_star_matches_any_run_and_a_literal_matches_only_itself() {
        assert!(matches("*.jsonl", "2026-12-19.jsonl"));
        assert!(!matches("*.jsonl", "2026-12-19.json"));
        assert!(matches("app-*", "app-"));
        assert!(matches("exact.log", "exact.log"));
        assert!(!matches("exact.log", "exact.log.1"));
    }
}
