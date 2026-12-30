// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The retained part of a live tail that goes on after a record its caller already has.
//!
//! The position is the identity of a held record. The caller subscribes to the store first and
//! then calls [`TailResume::replay`], which fixes the end of the replay. Every record before that
//! end is read from its segment, and every record at or after it reaches the subscription. The
//! subscription can also hold records before the end, which the caller leaves out.

use std::{collections::BTreeMap, ops::ControlFlow, sync::Arc};

use super::{Store, segment_search::parse_segment_record_id};
use crate::{
    Error, Ordinal, SegmentSequence, TailFlush, TailMatcher,
    segment::{ArchiveCoverage, Position, SegmentStore, shortened},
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
    /// The segments that the replay must find, with the least records of each.
    expected: BTreeMap<SegmentSequence, u64>,
    /// The highest segment that only the archive holds.
    archived: Option<SegmentSequence>,
}

/// The held records of a tail between its position and the end of the store when it subscribed.
#[derive(Debug)]
pub struct TailReplay {
    segments: Arc<SegmentStore>,
    next: Position,
    expected: BTreeMap<SegmentSequence, u64>,
    edge: TailEdge,
}

/// Where the replay of a tail ends and its live records begin.
#[derive(Clone, Copy, Debug)]
pub struct TailEdge {
    /// The end of the local segments. Every later append is at or after it.
    local: Position,
    /// The end of the replay. It is after `local` when the archive holds a segment above the local
    /// ones.
    end: Position,
}

impl TailEdge {
    /// Whether the record that the subscription delivers at this position is after the replay. A
    /// record before the replay's end is in the replay.
    ///
    /// # Errors
    /// `UNSUPPORTED` when the record was stored after the replay in a segment numbered below its
    /// end, so it cannot be delivered in order.
    pub fn is_live(&self, sequence: SegmentSequence, ordinal: Ordinal) -> Result<bool, Error> {
        let at = (sequence, ordinal);
        if at >= self.local && at < self.end {
            return Err(below_archive(self.end.0));
        }
        Ok(at >= self.end)
    }
}

fn below_archive(archived: SegmentSequence) -> Error {
    Error::new(
        "UNSUPPORTED",
        format!(
            "segment {archived} is in the archive only and new records can be stored below it, so they have no place after it"
        ),
    )
}

impl Store {
    /// The position after the record `after`, a [`segment_record_id`](crate::segment_record_id).
    ///
    /// # Errors
    /// `UNSUPPORTED` when no segment store is open on this instance; `INVALID_ARGUMENT` when `after`
    /// is not a segment record identity; `NOT_FOUND` when neither the store nor its archive holds
    /// the record; `STORAGE_FAILURE` when its segment cannot be read, and when a later segment is
    /// known to be lost or in an archive that cannot be read.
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
        let (expected, archived) = segments.expected_from(sequence)?;
        Ok(TailResume {
            segments: Arc::clone(segments),
            after: (sequence, ordinal),
            expected,
            archived,
        })
    }
}

impl TailResume {
    /// The replay up to the end of the store now, archived segments above the local ones included.
    /// Subscribe to the store before this call: then each record is in the replay, in the
    /// subscription, or in both. It reads no file.
    ///
    /// # Errors
    /// `UNSUPPORTED` when the archive holds a segment above every local one and the next record can
    /// be stored below it: a tail that passed that segment would never deliver such a record.
    /// `STORAGE_FAILURE` when the catalogue names records after the end of the store, so the newest
    /// segment lost its end before the store was opened.
    pub fn replay(self) -> Result<TailReplay, Error> {
        let (sequence, ordinal) = self.after;
        let next = (sequence, Ordinal::new(ordinal.get().saturating_add(1)));
        let (end, published) = self.segments.published_from(sequence);
        let mut expected = self.expected;
        for (sequence, records) in published {
            let least = expected.entry(sequence).or_default();
            *least = (*least).max(records);
        }
        let above = self
            .archived
            .filter(|archived| end.is_none_or(|(newest, _)| newest < *archived));
        let edge = if let Some(archived) = above {
            if self.segments.can_append_below(archived) {
                return Err(below_archive(archived));
            }
            TailEdge {
                local: end.unwrap_or((SegmentSequence::new(0), Ordinal::new(0))),
                end: (archived, Ordinal::new(u64::MAX)),
            }
        } else {
            // The record can be read a moment before the store's end counts it.
            let end = end.map_or(next, |end| end.max(next));
            TailEdge { local: end, end }
        };
        // The end was found from the files at open, so records that are missing there are past it, and
        // a read up to it can be empty. The archive states no count, which is no entry here.
        if let Some((sequence, least)) = expected.iter().rfind(|(_, least)| **least > 0)
            && (*sequence, Ordinal::new(*least)) > edge.end
        {
            let held = if *sequence == edge.end.0 {
                edge.end.1.get()
            } else {
                0
            };
            return Err(shortened(*sequence, held, *least));
        }
        Ok(TailReplay {
            segments: self.segments,
            next,
            expected,
            edge,
        })
    }
}

impl TailReplay {
    /// Where the live records of the tail begin.
    #[must_use]
    pub const fn edge(&self) -> TailEdge {
        self.edge
    }

    /// The next records that `matcher` passes, all in one segment, or `None` at the end of the
    /// replay. `checkpoint` runs before each segment and page that is read, and its error ends the
    /// read.
    ///
    /// # Errors
    /// As [`SegmentStore::scan_located`] and [`TailMatcher::matches`], and `STORAGE_FAILURE` when
    /// a segment of the replay is lost or holds fewer records than were published of it, and when
    /// the archive was not read and can hold a segment of the replay. The records found before the
    /// failure are not returned, so none is delivered from beyond a hole.
    pub fn next_batch(
        &mut self,
        matcher: &mut TailMatcher,
        checkpoint: impl FnMut() -> Result<(), Error>,
    ) -> Result<Option<TailFlush>, Error> {
        if self.next >= self.edge.end {
            return Ok(None);
        }
        let source = matcher.source().map(str::to_owned);
        let mut batch: Option<TailFlush> = None;
        let mut bytes = 0;
        let mut rest = self.edge.end;
        let mut failure = None;
        let scanned = self.segments.scan_published(
            &(self.next..self.edge.end),
            &self.expected,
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
    use std::sync::Arc;

    use super::super::segment_search::roll_tests::{ingest, open, open_at};
    use super::{Position, TailReplay};
    use crate::{
        Clock, Error, Ordinal, SegmentSequence, SegmentSource, SegmentStore, Store, StoreBatch,
        StoreConfig, TailFilter, format::Format, segment_record_id,
    };

    /// A store of three closed segments and the first position of each. They hold 40, 9 and 40
    /// records, and the middle one has a page for each three, so a cut of it leaves a whole page.
    fn three() -> (tempfile::TempDir, tempfile::TempDir, Store, [Position; 3]) {
        let (dir, files, store) = open();
        ingest(&store, 0);
        for part in 0..3 {
            store
                .ingest(&format!("part-{part}"), "host-a", "log", b"a\nb\nc\n", 2)
                .expect("the batch is ingested");
        }
        ingest(&store, 2);
        let segments = store.segment_store().expect("a segment store");
        let mut held = segments
            .records_received_between(0, u64::MAX)
            .expect("the held records");
        held.dedup_by_key(|record| record.sequence);
        let firsts: Vec<_> = held
            .iter()
            .map(|record| (record.sequence, record.ordinal))
            .collect();
        let firsts = firsts.try_into().expect("each round is one segment");
        (dir, files, store, firsts)
    }

    fn resume(store: &Store, after: Position) -> Result<TailReplay, Error> {
        store
            .tail_resume(&segment_record_id(after.0, after.1))?
            .replay()
    }

    /// The records of each segment that the replay delivers.
    fn drain(
        store: &Store,
        mut replay: TailReplay,
    ) -> Result<Vec<(SegmentSequence, usize)>, Error> {
        let mut matcher = store.tail_matcher(TailFilter::default())?;
        let mut read = Vec::new();
        while let Some(batch) = replay.next_batch(&mut matcher, || Ok(()))? {
            read.push((batch.sequence, batch.records.len()));
        }
        Ok(read)
    }

    /// Keep the catalogue of `store` in `dir`, as a daemon does before it serves.
    fn keep_catalogue(dir: &std::path::Path, store: &Store) -> Arc<SegmentStore> {
        let segments = store.segment_store().expect("a segment store");
        segments
            .keep_catalogue(dir.join("catalogue"))
            .expect("a catalogue");
        Arc::clone(segments)
    }

    fn cut_in_half(path: &std::path::Path) {
        let file = std::fs::OpenOptions::new().write(true).open(path);
        let file = file.expect("opened");
        let length = file.metadata().expect("a length").len();
        file.set_len(length / 2).expect("cut");
    }

    /// INVARIANT: a tail does not go on over a hole. A catalogued later segment that is lost refuses
    /// the position also after a restart, when the store has no count of it and no catalogue pass has
    /// run. The same position is replayed when nothing is missing, and a position after the hole too.
    #[test]
    fn a_replay_never_passes_over_a_catalogued_segment_that_is_lost() {
        let (dir, files, store, [first, middle, last]) = three();
        let segments = keep_catalogue(dir.path(), &store);
        segments.catalogue_pass().expect("the pass runs");
        let whole = resume(&store, first).and_then(|replay| drain(&store, replay));
        assert_eq!(
            whole.expect("nothing is missing"),
            [(first.0, 39), (middle.0, 9), (last.0, 40)]
        );

        drop((segments, store));
        std::fs::remove_file(files.path().join(middle.0.file_name())).expect("removed");
        let store = open_at(dir.path(), files.path());
        keep_catalogue(dir.path(), &store);
        let lost = resume(&store, first).expect_err("the middle segment is lost");
        assert_eq!(lost.code, "STORAGE_FAILURE");
        assert!(
            lost.message.contains(&middle.0.to_string()),
            "{}",
            lost.message
        );
        let past = resume(&store, last).and_then(|replay| drain(&store, replay));
        assert_eq!(past.expect("the hole is before it"), [(last.0, 39)]);
    }

    /// INVARIANT: the newest closed segment holds what its catalogue entry states. One that was cut
    /// while the store was stopped refuses a position before it, and the position of its last record
    /// that is left, after which nothing is held.
    #[test]
    fn a_replay_fails_when_the_newest_catalogued_segment_was_cut_before_the_start() {
        let (dir, files, store) = open();
        ingest(&store, 0);
        for part in 0..3 {
            store
                .ingest(&format!("part-{part}"), "host-a", "log", b"a\nb\nc\n", 2)
                .expect("the batch is ingested");
        }
        // Every segment is closed after a restart.
        drop(store);
        let store = open_at(dir.path(), files.path());
        let segments = keep_catalogue(dir.path(), &store);
        assert_eq!(segments.catalogue_pass().expect("the pass runs").added, 2);
        let ends = |segments: &SegmentStore| {
            let held = segments
                .records_received_between(0, u64::MAX)
                .expect("the held records");
            [held.first(), held.last()]
                .map(|record| record.map(|record| (record.sequence, record.ordinal)))
                .map(|end| end.expect("a record"))
        };
        let [_, newest] = ends(&segments);
        drop((segments, store));
        cut_in_half(&files.path().join(newest.0.file_name()));

        let store = open_at(dir.path(), files.path());
        let [first, left] = ends(&keep_catalogue(dir.path(), &store));
        assert!(left.0 == newest.0 && left.1 < newest.1, "a part is left");
        for after in [first, left] {
            let failed = resume(&store, after)
                .and_then(|replay| drain(&store, replay))
                .expect_err("the end is missing");
            assert_eq!(failed.code, "STORAGE_FAILURE");
            assert!(
                failed.message.contains(&newest.0.to_string()),
                "{}",
                failed.message
            );
        }
    }

    /// INVARIANT: a replay delivers no less than the store published. A later segment that no
    /// catalogue names and that is gone when the tail resumes, one that goes after that, and one that
    /// is cut short each end the tail with a failure that names the segment.
    #[test]
    fn a_replay_fails_when_a_segment_has_less_than_was_published() {
        type Damage = fn(&std::path::Path);
        let gone = |path: &std::path::Path| std::fs::remove_file(path).expect("removed");
        let cases: [(&str, bool, Damage); 3] = [
            ("gone before", false, gone),
            ("gone after", true, gone),
            ("cut", false, cut_in_half),
        ];
        for (case, resumed_first, damage) in cases {
            let (_dir, files, store, [first, middle, _]) = three();
            let path = files.path().join(middle.0.file_name());
            let early = resumed_first.then(|| resume(&store, first).expect("nothing is missing"));
            damage(&path);
            let failed = early
                .map_or_else(|| resume(&store, first), Ok)
                .and_then(|replay| drain(&store, replay))
                .expect_err(case);
            assert_eq!(failed.code, "STORAGE_FAILURE", "{case}");
            assert!(
                failed.message.contains(&middle.0.to_string()),
                "{case}: {}",
                failed.message
            );
        }
    }

    /// INVARIANT: a replay includes a segment that only the archive holds above the local ones. A
    /// record stored below that segment later ends the tail and is not left out, and the position is
    /// refused while the clock would number the next segment below it.
    #[test]
    fn a_replay_includes_an_archived_segment_above_the_local_ones_or_is_refused() {
        struct Ahead;
        impl Clock for Ahead {
            fn now_ms(&self) -> u64 {
                1 << 42
            }
        }
        let (dir, files, store, [first, middle, last]) = three();
        drop(store);
        let archive = tempfile::tempdir().expect("a directory");
        let name = last.0.file_name();
        std::fs::copy(files.path().join(&name), archive.path().join(&name)).expect("copied");
        std::fs::remove_file(files.path().join(&name)).expect("removed");
        let store = open_at(dir.path(), files.path());
        store
            .segment_store()
            .expect("a segment store")
            .read_archive(archive.path().to_owned(), || Ok(()))
            .expect("an archive");

        let replay = resume(&store, first).expect("the clock is after the archived segment");
        let edge = replay.edge();
        assert_eq!(
            drain(&store, replay).expect("every segment is held"),
            [(first.0, 39), (middle.0, 9), (last.0, 40)]
        );
        let start = Ordinal::new(0);
        let below = SegmentSequence::new(middle.0.get() + 1).min(last.0);
        assert!(!edge.is_live(middle.0, start).expect("replayed"));
        let refused = edge.is_live(below, start).expect_err("out of order");
        assert_eq!(refused.code, "UNSUPPORTED");
        let above = SegmentSequence::new(last.0.get() + 1);
        assert!(edge.is_live(above, start).expect("after the replay"));

        // Its number is far ahead of the clock, as after the clock was set back.
        let ahead = SegmentStore::open(archive.path(), StoreConfig::default(), Arc::new(Ahead))
            .expect("a store ahead of the clock");
        let source = SegmentSource::new("host-a").expect("a source");
        let batch = StoreBatch::new(source, Format::Log, b"one\n".to_vec(), vec![4]);
        ahead.appender().append(vec![batch]).expect("appended");
        ahead.shutdown().expect("closed");
        let refused = resume(&store, first).expect_err("new records go below it");
        assert_eq!(refused.code, "UNSUPPORTED");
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
            let mut replay = store.tail_resume(&id)?.replay()?;
            replay.next_batch(&mut matcher, || Ok(()))
        };
        assert_eq!(first_batch(0).expect_err("unread").code, "STORAGE_FAILURE");
        let newest = first_batch(40).expect("the archive holds only older segments");
        assert_eq!(newest.expect("records").records.len(), 39);
    }
}
