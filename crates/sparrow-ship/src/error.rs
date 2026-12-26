// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The shipper's typed errors.

use std::fmt;
use std::path::PathBuf;

/// A failure to read the configuration, a source or the checkpoints, or to save the checkpoints.
/// Failures to deliver one chunk are not errors: they are counted in a [`crate::Pass`] and the
/// chunk is offered again on the next pass.
#[derive(Debug)]
pub enum Error {
    /// The configuration file is missing a key, names an unsupported value, or is malformed.
    Config(String),
    /// Reading the configuration, or reading, renaming or deleting a source file, failed.
    Io {
        /// The path being read or changed.
        path: PathBuf,
        /// The operating-system error.
        source: std::io::Error,
    },
    /// Reading or saving the checkpoints failed. A pass stops here, because a record accepted
    /// without a saved checkpoint is sent again.
    State {
        /// The path being read or written.
        path: PathBuf,
        /// The operating-system error.
        source: std::io::Error,
    },
    /// A checkpoint file does not parse. It is never overwritten, so an operator can inspect it.
    Checkpoint {
        /// The checkpoint file that failed to parse.
        path: PathBuf,
        /// Why it failed.
        detail: String,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(detail) => write!(f, "invalid shipper configuration: {detail}"),
            Self::Io { path, source } => write!(f, "{}: {source}", path.display()),
            Self::State { path, source } => {
                write!(f, "shipper checkpoints, {}: {source}", path.display())
            }
            Self::Checkpoint { path, detail } => {
                write!(f, "checkpoint {} does not parse: {detail}", path.display())
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } | Self::State { source, .. } => Some(source),
            Self::Config(_) | Self::Checkpoint { .. } => None,
        }
    }
}
