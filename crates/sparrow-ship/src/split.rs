// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Splits a window of a line-oriented file into chunks that end on record boundaries.

use std::ops::Range;

/// The chunks of `window` that end on record boundaries, and how many leading bytes of the
/// window they consume.
///
/// A record is a newline-terminated line. When `final_piece` is set, an unterminated last
/// line is a record too and is consumed; otherwise it is left for a later window, because the
/// producer may still be writing it. A record is never cut. The caller holds a record that is
/// longer than `max_bytes` in its file, so a window starting on a record boundary that holds no
/// complete record is never split here.
pub(crate) fn lines(
    window: &[u8],
    max_bytes: usize,
    max_lines: usize,
    final_piece: bool,
) -> (Vec<Range<usize>>, usize) {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut end = 0;
    let mut records = 0;
    let mut position = 0;
    while position < window.len() {
        let line_end = match window[position..].iter().position(|&byte| byte == b'\n') {
            Some(newline) => position + newline + 1,
            None if final_piece => window.len(),
            None => break,
        };
        let line_bytes = line_end - end;
        if records > 0 && (end - start + line_bytes > max_bytes || records == max_lines) {
            chunks.push(start..end);
            start = end;
            records = 0;
        }
        end = line_end;
        records += 1;
        position = line_end;
    }
    if records > 0 {
        chunks.push(start..end);
    }
    (chunks, end)
}

#[cfg(test)]
mod tests {
    use super::lines;

    #[test]
    fn complete_records_chunk_on_boundaries_and_a_partial_tail_waits() {
        let window = b"a\nbb\nccc\npartial";
        let (chunks, consumed) = lines(window, 4, 10, false);
        assert_eq!(chunks, [0..2, 2..5, 5..9]);
        assert_eq!(consumed, 9);
        let (chunks, consumed) = lines(window, 100, 10, true);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], 0..window.len());
        assert_eq!(consumed, window.len());
    }

    #[test]
    fn the_line_bound_splits_chunks_and_an_oversize_record_stands_alone() {
        let (chunks, consumed) = lines(b"1\n2\n3\n", 100, 2, false);
        assert_eq!(chunks, [0..4, 4..6]);
        assert_eq!(consumed, 6);
        let (chunks, _) = lines(b"0123456789\nx\n", 4, 10, false);
        assert_eq!(chunks, [0..11, 11..13]);
    }
}
