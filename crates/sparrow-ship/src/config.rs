// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The shipper's configuration, read from `ship-files.toml`.

use crate::Error;
use serde::Deserialize;
use std::path::{Path, PathBuf};

/// The rule a source's files follow. Each rule maps to one collector.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Rule {
    /// Dated files, the newest of which may still be appended to: followed by offset.
    Daily,
    /// Rotated segments, finished once `<name>.manifest.json` exists and the file is quiet.
    Sealed,
    /// Written-once documents, finished once the file has been quiet for `settle_seconds`.
    Settled,
}

/// One producer directory the shipper reads.
#[derive(Clone, Debug, Deserialize)]
pub struct Source {
    /// The source label records carry at intake. Unique within the configuration.
    pub name: String,
    /// The directory holding the producer's files.
    pub dir: PathBuf,
    /// A file-name pattern with at most one `*`, such as `*.jsonl`.
    pub pattern: String,
    /// The rule the files follow.
    pub rule: Rule,
    /// The record format at intake: `jsonl`, `log`, `json`, and the other line or document
    /// formats intake accepts. Line formats are split into chunks; other formats ship whole.
    pub format: String,
    /// Seconds a file must be quiet before a `settled` or `sealed` file is finished. Required for
    /// those rules; a `daily` source never reads it.
    pub settle_seconds: Option<u64>,
    /// File names never read.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Delete each finished file once the intake has acknowledged every byte of it. The source
    /// must not be `daily`, whose newest file is still appended to.
    #[serde(default)]
    pub delete_acknowledged: bool,
}

/// The largest inline ingest request the production route accepts, in bytes: one segment record at
/// the record bound (`SEGMENT_INLINE_BYTES` in `sparrow-core`, which this crate does not link). An
/// instance without a segment store accepts 16 MiB; a chunk above its bound is refused on every pass.
pub const INLINE_REQUEST_BYTES: usize = 64 * 1024 * 1024;

/// The shipper's configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The daemon's producer socket that every chunk is delivered to.
    pub socket: PathBuf,
    /// Where the shipper keeps its checkpoints. Created if absent.
    pub state_dir: PathBuf,
    /// Largest chunk sent at once, in bytes, for line formats. At most [`INLINE_REQUEST_BYTES`].
    /// A record longer than this is held in its file and never sent.
    pub max_chunk_bytes: usize,
    /// Largest chunk sent at once, in records, for line formats.
    pub max_chunk_lines: usize,
    /// Bytes a pass may ship before it stops. A pass stops before the next window or document
    /// once it has shipped this many bytes, so it can exceed the budget by one window. The
    /// next pass continues from the checkpoints.
    pub max_pass_bytes: u64,
    /// The daemon's consume roots. No source may lie under one, so no record reaches the store
    /// twice.
    #[serde(default)]
    pub reserved_roots: Vec<PathBuf>,
    /// The producer sources, in order.
    #[serde(rename = "source")]
    pub sources: Vec<Source>,
}

impl Config {
    /// Read and validate the configuration at `path`.
    ///
    /// # Errors
    /// [`Error::Io`] when the file cannot be read; [`Error::Config`] when it does not parse,
    /// names no source, repeats a source name, has a zero chunk bound, or gives a pattern
    /// with more than one `*`.
    pub fn read(path: &Path) -> Result<Self, Error> {
        let text = std::fs::read_to_string(path).map_err(|source| Error::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&text)
    }

    /// Parse and validate configuration text. See [`Config::read`].
    ///
    /// # Errors
    /// [`Error::Config`] for the same reasons as [`Config::read`].
    pub fn parse(text: &str) -> Result<Self, Error> {
        let config: Self =
            toml::from_str(text).map_err(|error| Error::Config(error.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), Error> {
        if self.sources.is_empty() {
            return Err(Error::Config("no [[source]] is configured".into()));
        }
        if self.max_chunk_bytes == 0 || self.max_chunk_lines == 0 {
            return Err(Error::Config("chunk bounds must be at least one".into()));
        }
        if self.max_chunk_bytes > INLINE_REQUEST_BYTES {
            return Err(Error::Config(format!(
                "max_chunk_bytes is {} and above {INLINE_REQUEST_BYTES}, the largest inline ingest request a daemon accepts; a larger chunk is refused",
                self.max_chunk_bytes
            )));
        }
        if self.max_pass_bytes == 0 {
            return Err(Error::Config("max_pass_bytes must be at least one".into()));
        }
        for (index, source) in self.sources.iter().enumerate() {
            if let Some(root) = self
                .reserved_roots
                .iter()
                .find(|root| source.dir.starts_with(root))
            {
                return Err(Error::Config(format!(
                    "source {}: directory {} lies under {}, a reserved consume root",
                    source.name,
                    source.dir.display(),
                    root.display()
                )));
            }
            if source.rule == Rule::Daily && !crate::run::is_line_format(&source.format) {
                return Err(Error::Config(format!(
                    "source {}: a daily source is followed by offset, so its format {} must be a line format",
                    source.name, source.format
                )));
            }
            if source.settle_seconds.is_none() && source.rule != Rule::Daily {
                return Err(Error::Config(format!(
                    "source {}: settle_seconds is required for a settled or sealed source",
                    source.name
                )));
            }
            if self.state_dir.starts_with(&source.dir) {
                return Err(Error::Config(format!(
                    "source {}: state_dir {} lies under the source directory {}; checkpoints are kept outside every source",
                    source.name,
                    self.state_dir.display(),
                    source.dir.display()
                )));
            }
            if source.delete_acknowledged && source.rule == Rule::Daily {
                return Err(Error::Config(format!(
                    "source {}: delete_acknowledged needs a finished-file rule, not daily",
                    source.name
                )));
            }
            if self.sources[..index]
                .iter()
                .any(|other| other.name == source.name)
            {
                return Err(Error::Config(format!(
                    "source {} is configured twice",
                    source.name
                )));
            }
            if source.pattern.matches('*').count() > 1 {
                return Err(Error::Config(format!(
                    "source {}: pattern {} has more than one `*`",
                    source.name, source.pattern
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, INLINE_REQUEST_BYTES};

    /// The shipped example is the configuration a window installs, so it must parse and validate.
    #[test]
    fn a_source_under_a_reserved_root_is_refused() {
        let text = "socket = \"/s.sock\"\nstate_dir = \"/st\"\nmax_chunk_bytes = 1\nmax_chunk_lines = 1\nmax_pass_bytes = 1\nreserved_roots = [\"/var/intake\"]\n[[source]]\nname = \"a\"\ndir = \"/var/intake/a\"\npattern = \"*\"\nrule = \"settled\"\nformat = \"json\"\nsettle_seconds = 1\n";
        assert!(Config::parse(text).is_err());
    }

    #[test]
    fn the_shipped_example_parses_and_validates() {
        let config = Config::parse(include_str!(
            "../../../deploy/config/ship-files.toml.example"
        ))
        .expect("the example configuration is valid");
        assert_eq!(config.sources.len(), 3);
    }
    /// INVARIANT: a chunk above the daemon's inline request bound is refused at startup, and a
    /// chunk at the bound is accepted, so no configured chunk is refused on every pass.
    #[test]
    fn a_chunk_bound_above_the_inline_request_limit_is_refused_at_startup() {
        let text = |bytes: usize| {
            format!(
                "socket = \"/s.sock\"\nstate_dir = \"/st\"\nmax_chunk_bytes = {bytes}\nmax_chunk_lines = 1\nmax_pass_bytes = 1\nreserved_roots = [\"/var/intake\"]\n[[source]]\nname = \"a\"\ndir = \"/var/a\"\npattern = \"*\"\nrule = \"settled\"\nformat = \"json\"\nsettle_seconds = 1\n"
            )
        };
        assert!(Config::parse(&text(INLINE_REQUEST_BYTES)).is_ok());
        assert!(Config::parse(&text(INLINE_REQUEST_BYTES + 1)).is_err());
    }
    /// The configuration text of one source with the given rule and optional settle line.
    fn one_source(state: &str, dir: &str, rule: &str, settle: &str) -> String {
        format!(
            "socket = \"/s.sock\"\nstate_dir = \"{state}\"\nmax_chunk_bytes = 1\nmax_chunk_lines = 1\nmax_pass_bytes = 1\n\
             [[source]]\nname = \"a\"\ndir = \"{dir}\"\npattern = \"*.jsonl\"\nrule = \"{rule}\"\nformat = \"jsonl\"\n{settle}"
        )
    }

    /// INVARIANT: a `daily` source is followed by offset and never reads `settle_seconds`, so it
    /// needs none; a finished-file source must state its quiet period.
    #[test]
    fn settle_seconds_is_required_only_for_a_finished_file_rule() {
        assert!(Config::parse(&one_source("/st", "/var/a", "daily", "")).is_ok());
        assert!(Config::parse(&one_source("/st", "/var/a", "settled", "")).is_err());
        assert!(Config::parse(&one_source("/st", "/var/a", "sealed", "")).is_err());
        assert!(
            Config::parse(&one_source(
                "/st",
                "/var/a",
                "settled",
                "settle_seconds = 0\n"
            ))
            .is_ok()
        );
    }

    /// INVARIANT: checkpoints are kept outside every source directory, so a configuration that
    /// places them under a source is refused at startup.
    #[test]
    fn a_state_dir_under_a_source_directory_is_refused() {
        assert!(Config::parse(&one_source("/var/a/state", "/var/a", "daily", "")).is_err());
        assert!(Config::parse(&one_source("/st", "/var/a", "daily", "")).is_ok());
    }
}
