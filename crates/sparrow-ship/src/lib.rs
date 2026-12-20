// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The log shipper: reads configured producer sources and sends their complete records to
//! Sparrow intake. It owns file identity, rotation and checkpoints; the daemon watches no
//! directory.

pub mod collector;
pub mod config;
pub mod cursor;
pub mod daemon;
pub mod error;
pub mod sink;

mod pattern;
mod run;
mod split;

pub use error::Error;
pub use run::{Pass, run_pass};
