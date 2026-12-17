// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Read the records a running daemon has appended to its segment store, straight from the
//! segment files, without the daemon and without its store lock.

use std::path::Path;

use sparrow_core::{SegmentSequence, read_segment};

/// One stored record: its page's source label and its exact bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRecord {
    /// The source label of the page that holds the record.
    pub source: String,
    /// The record's bytes, exactly as appended.
    pub bytes: Vec<u8>,
}

/// Every record in the segment files of `dir`, in sequence and ordinal order. A file that the
/// writer has cut mid-frame reads up to its last complete page, so the active segment of a
/// running daemon can be read while it is written.
///
/// # Panics
/// When `dir` cannot be listed or a segment file cannot be read or is damaged.
#[must_use]
pub fn segment_records(dir: &Path) -> Vec<StoredRecord> {
    let mut files: Vec<(SegmentSequence, std::path::PathBuf)> = std::fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("list {}: {error}", dir.display()))
        .map(|entry| entry.expect("segment directory entry").path())
        .filter_map(|path| {
            let digits = path.file_name()?.to_str()?.strip_suffix(".gts")?;
            let sequence = digits.parse().ok()?;
            Some((SegmentSequence::new(sequence), path))
        })
        .collect();
    files.sort_by_key(|(sequence, _)| sequence.get());
    let mut records = Vec::new();
    for (sequence, path) in files {
        let bytes =
            std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        let read = read_segment(&bytes, sequence).unwrap_or_else(|error| {
            panic!("{} is not a readable segment: {error}", path.display())
        });
        for page in &read.pages {
            let source = page.source.as_str().to_owned();
            records.extend(page.records().map(|record| StoredRecord {
                source: source.clone(),
                bytes: record.to_vec(),
            }));
        }
    }
    records
}
