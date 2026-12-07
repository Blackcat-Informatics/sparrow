// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The closed set of format labels the store accepts.

use std::{fmt, str::FromStr};

/// How the bytes of a record are interpreted: the closed set of labels an
/// ingestion request may name.
///
/// A label is parsed once at the boundary and rendered back with
/// [`Format::label`]. The set is closed: [`Format::from_str`] refuses any other
/// text, case included.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Format {
    /// Newline-delimited JSON, one record per line.
    Jsonl,
    /// Plain text log lines, one record per line.
    Log,
    /// One JSON document.
    Json,
    /// One Markdown document.
    Markdown,
    /// Bytes with no interpretation.
    Opaque,
    /// Syslog packets.
    Syslog,
}

impl Format {
    /// Every format, in label order of declaration.
    pub const ALL: [Self; 6] = [
        Self::Jsonl,
        Self::Log,
        Self::Json,
        Self::Markdown,
        Self::Opaque,
        Self::Syslog,
    ];

    /// The label this format is parsed from and stored under.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Jsonl => "jsonl",
            Self::Log => "log",
            Self::Json => "json",
            Self::Markdown => "markdown",
            Self::Opaque => "opaque",
            Self::Syslog => "syslog",
        }
    }
}

impl fmt::Display for Format {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// A format label outside the closed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownFormat;

impl fmt::Display for UnknownFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("format must be jsonl, log, json, markdown, opaque, or syslog")
    }
}

impl std::error::Error for UnknownFormat {}

impl FromStr for Format {
    type Err = UnknownFormat;

    /// Parse a label exactly as [`Format::label`] renders it.
    ///
    /// # Errors
    /// Returns [`UnknownFormat`] for any other text.
    fn from_str(label: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|format| format.label() == label)
            .ok_or(UnknownFormat)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INVARIANT: every label round-trips and no other text parses, so the set the
    /// store accepts is exactly the six labels.
    #[test]
    fn labels_round_trip_and_nothing_else_parses() {
        for format in Format::ALL {
            assert_eq!(format.label().parse::<Format>(), Ok(format));
        }
        for text in ["", "JSON", "Log", "json ", "text", "jsonl\n", "syslog5424"] {
            assert_eq!(text.parse::<Format>(), Err(UnknownFormat), "{text:?}");
        }
    }
}
