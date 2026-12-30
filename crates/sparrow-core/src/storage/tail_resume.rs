// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The retained part of a live tail that goes on after a record its caller already has.
//!
//! The position is the identity of a held record. The caller subscribes to the store first and
//! then calls [`TailResume::replay`], which fixes the end of the replay. Every record before that
//! end is read from its segment, and every record at or after it reaches the subscription. The
//! subscription can also hold records before the end, which the caller leaves out.

use std::{ops::ControlFlow, sync::Arc};

use super::{Store, segment_search::parse_segment_record_id};
use crate::{
    Error, Ordinal, SegmentSequence, TailFlush, TailMatcher,
    segment::{ArchiveCoverage, Position, SegmentStore},
};

/// The most records of one replayed batch, as for a flush.
const BATCH_RECORDS: usize = 64 << 10;
/// The most record bytes of one replayed batch, as for a flush. A larger record is a batch of its
/// own.
const BATCH_BYTES: usize = 16 << 20;

/// A held record after which a live tail goes on.
#[derive(Debug)]
pub struct TailResume {
    segments: Arc<SegmentStore>,
    after: Position,
}

/// The held records of a tail between its position and the end of the store when it subscribed.
#[derive(Debug)]
pub struct TailReplay {
    segments: Arc<SegmentStore>,
    next: Position,
    end: Position,
}

impl Store {
    /// The position after the record `after`, a [`segment_record_id`](crate::segment_record_id).
    ///
    /// # Errors
    /// `UNSUPPORTED` when no segment store is open on this instance and when every local segment is
    /// older than the record; `INVALID_ARGUMENT` when `after` is not a segment record identity;
    /// `NOT_FOUND` when neither the store nor its archive holds the record; `STORAGE_FAILURE` when
    /// its segment cannot be read, and when a later segment is known to be lost or in an archive
    /// that cannot be read.
    pub fn tail_resume(&self, after: &str) -> Result<TailResume, Error> {
        let segments = self.segments.as_ref().ok_or_else(|| {
            Error::new(
                "UNSUPPORTED",
                "a live tail resumes only on an instance with a segment store",
            )
        })?;
        let (sequence, ordinal) = parse_segment_record_id(after).ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "a live tail resumes after a segment record identity, segment:<sequence>:<ordinal>",
            )
        })?;
        let end = ordinal.get().saturating_add(1);
        if segments
            .records_between(sequence, ordinal.get(), end)?
            .is_empty()
        {
            return Err(Error::new(
                "NOT_FOUND",
                format!(
                    "segment {sequence} holds no record {} to resume after",
                    ordinal.get()
                ),
            ));
        }
        // A new segment is numbered above the local ones only.
        if segments.end().is_none_or(|(newest, _)| newest < sequence) {
            return Err(Error::new(
                "UNSUPPORTED",
                "the record to resume after is newer than every local segment",
            ));
        }
        if let Some(lost) = segments.lost_after(sequence)? {
            return Err(Error::new(
                "STORAGE_FAILURE",
                format!(
                    "segment {lost}, after the record to resume after, is neither local nor in the archive"
                ),
            ));
        }
        Ok(TailResume {
            segments: Arc::clone(segments),
            after: (sequence, ordinal),
        })
    }
}

impl TailResume {
    /// The replay up to the end of the store now. Subscribe to the store before this call: then
    /// each record is in the replay, in the subscription, or in both.
    #[must_use]
    pub fn replay(self) -> TailReplay {
        let (sequence, ordinal) = self.after;
        let next = (sequence, Ordinal::new(ordinal.get().saturating_add(1)));
        // The record can be read a moment before the store's end counts it.
        let end = self.segments.end().map_or(next, |end| end.max(next));
        TailReplay {
            segments: self.segments,
            next,
            end,
        }
    }
}

impl TailReplay {
    /// The position of the first record that is not part of the replay.
    #[must_use]
    pub const fn end(&self) -> (SegmentSequence, Ordinal) {
        self.end
    }

    /// The next records that `matcher` passes, all in one segment, or `None` at the end of the
    /// replay. `checkpoint` runs before each segment and page that is read, and its error ends the
    /// read.
    ///
    /// # Errors
    /// As [`SegmentStore::scan_located`] and [`TailMatcher::matches`], and `STORAGE_FAILURE` when
    /// the archive was not read and can hold a segment of the replay. The records found before the
    /// failure are not returned, so none is delivered from beyond a hole.
    pub fn next_batch(
        &mut self,
        matcher: &mut TailMatcher,
        checkpoint: impl FnMut() -> Result<(), Error>,
    ) -> Result<Option<TailFlush>, Error> {
        if self.next >= self.end {
            return Ok(None);
        }
        let source = matcher.source().map(str::to_owned);
        let mut batch: Option<TailFlush> = None;
        let mut bytes = 0;
        let mut rest = self.end;
        let mut failure = None;
        let scanned = self.segments.scan_located(
            Some(&(self.next..self.end)),
            (&(0..u64::MAX), None),
            &self.segments.archive_access(),
            |held| source.as_deref().is_none_or(|source| source == held),
            checkpoint,
            |sequence, record, _| {
                match matcher.matches(record) {
                    Ok(true) => {}
                    Ok(false) => return ControlFlow::Continue(()),
                    Err(error) => {
                        failure = Some(error);
                        return ControlFlow::Break(());
                    }
                }
                let batch = batch.get_or_insert_with(|| TailFlush {
                    sequence,
                    records: Vec::new(),
                });
                bytes += record.bytes.len();
                if batch.sequence != sequence
                    || batch.records.len() == BATCH_RECORDS
                    || (bytes > BATCH_BYTES && !batch.records.is_empty())
                {
                    rest = (sequence, record.ordinal);
                    return ControlFlow::Break(());
                }
                batch.records.push(record.clone());
                ControlFlow::Continue(())
            },
        )?;
        if let Some(error) = failure {
            return Err(error);
        }
        // Every segment that was not read is older than the newest local one.
        if let ArchiveCoverage::Unread { newest, reason } = scanned.coverage
            && newest.is_none_or(|newest| self.next.0 < newest)
        {
            return Err(Error::new(
                "STORAGE_FAILURE",
                format!(
                    "the archive can hold records after the resume position and was not read: {reason}"
                ),
            ));
        }
        self.next = rest;
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::super::segment_search::roll_tests::{ingest, open};
    use crate::{TailFilter, segment_record_id};

    /// INVARIANT: a tail does not go on over a hole. A later segment that is lost refuses the
    /// position, and an archive that is not read ends the replay before any record is returned.
    /// The same position is replayed when nothing is missing, and a position after the hole too.
    #[test]
    fn a_replay_never_passes_over_a_segment_it_cannot_read() {
        let (dir, files, store) = open();
        for round in 0..3 {
            ingest(&store, round);
        }
        let segments = store.segment_store().expect("a segment store");
        let mut held = segments
            .records_received_between(0, u64::MAX)
            .expect("the held records");
        held.dedup_by_key(|record| record.sequence);
        let [first, middle, last] = held.as_slice() else {
            panic!("each round is one segment: {}", held.len());
        };
        let after = segment_record_id(first.sequence, first.ordinal);
        let read = |after: &str| {
            let mut replay = store.tail_resume(after)?.replay();
            let mut matcher = store.tail_matcher(TailFilter::default())?;
            let mut records = 0;
            while let Some(batch) = replay.next_batch(&mut matcher, || Ok(()))? {
                records += batch.records.len();
            }
            Ok::<_, crate::Error>(records)
        };
        segments
            .keep_catalogue(dir.path().join("catalogue"))
            .expect("a catalogue");
        segments.catalogue_pass().expect("the pass runs");
        assert_eq!(read(&after).expect("nothing is missing"), 39 + 40 + 40);

        std::fs::remove_file(files.path().join(middle.sequence.file_name())).expect("removed");
        let lost = read(&after).expect_err("the middle segment is lost");
        assert_eq!(lost.code, "STORAGE_FAILURE");
        assert!(
            lost.message.contains(&middle.sequence.to_string()),
            "{}",
            lost.message
        );
        let past = segment_record_id(last.sequence, last.ordinal);
        assert_eq!(read(&past).expect("the hole is before it"), 39);
    }

    /// INVARIANT: an archive that cannot be read ends the replay with a failure and no record when
    /// it can hold a segment after the position, although no segment is known to be missing.
    #[test]
    fn an_unread_archive_ends_the_replay_before_any_record() {
        let (_dir, _files, store) = open();
        ingest(&store, 0);
        ingest(&store, 1);
        let segments = store.segment_store().expect("a segment store");
        segments
            .read_archive("/nonexistent".into(), || Err("not mounted".into()))
            .expect("an archive");
        let held = segments
            .records_received_between(0, u64::MAX)
            .expect("the held records");
        let mut matcher = store
            .tail_matcher(TailFilter::default())
            .expect("a matcher");
        let mut first_batch = |at: usize| {
            let id = segment_record_id(held[at].sequence, held[at].ordinal);
            let mut replay = store.tail_resume(&id).expect("a held record").replay();
            replay.next_batch(&mut matcher, || Ok(()))
        };
        assert_eq!(first_batch(0).expect_err("unread").code, "STORAGE_FAILURE");
        let newest = first_batch(40).expect("the archive holds only older segments");
        assert_eq!(newest.expect("records").records.len(), 39);
    }
}
