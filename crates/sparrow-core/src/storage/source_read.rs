// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Immutable discovery of intake keys, retained provenance and durable mappings.

use super::{
    Catalog, Error, Store, catalog_lease, diagnostic, listing_build, random_id, source_time,
};
use catalog_lease::{CAPTURE_BYTES, HANDLE_BYTES, LEASE_MS, MAX_HANDLES, MAX_ITEMS, SCAN_BYTES};
use std::{collections::BTreeMap, time::Instant};

/// Exact intake key selector. Omitted means all discoverable sources.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceSelector {
    /// The same exact key accepted by ingestion and source scope filters.
    pub source: Option<String>,
    /// List only the sources with segment records received in this half-open interval of Unix
    /// milliseconds. It needs a segment store.
    pub received: Option<(u64, u64)>,
}
impl catalog_lease::Selector for SourceSelector {
    fn capacity(&self) -> usize {
        self.source.as_ref().map_or(0, String::capacity)
    }
}

/// Source metadata capture or continuation; reading never creates investigation pins.
#[derive(Clone, Debug)]
pub struct SourceRead {
    /// Selector bound into the capture.
    pub selector: SourceSelector,
    /// Opaque cursor from the same operation and store.
    pub cursor: Option<String>,
    /// Requested upper bound, 1..1000.
    pub page_size: usize,
    /// Aggregate pin/artifact/record/profile scan admission, 1..100000.
    pub scan_budget: usize,
}

/// A bounded source declaration supplied by the runtime's validated watch owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceWatchBinding {
    /// Exact configured intake key.
    pub source: String,
    /// Durable watch identity.
    pub watch_id: String,
    /// Captured control revision.
    pub revision: u64,
    /// Whether new admission is enabled.
    pub enabled: bool,
}

/// Watch administration metadata at source capture time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceWatchInfo {
    /// Durable watch identity.
    pub watch_id: String,
    /// Captured revision.
    pub revision: u64,
    /// Whether new admission is enabled.
    pub enabled: bool,
}

/// Runtime-owned syslog binding; listener counters are process scoped, not durable continuity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceSyslogBinding {
    /// Exact configured intake key.
    pub source: String,
    /// Configured listener identity, resolved with the same source and store.
    pub listener_id: String,
}
impl Default for SourceRead {
    fn default() -> Self {
        Self {
            selector: SourceSelector::default(),
            cursor: None,
            page_size: 200,
            scan_budget: 10_000,
        }
    }
}

/// Source facts at one captured instant; equal content never collapses occurrences.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceSummary {
    /// Exact store-local intake key, also used by `Scope.sourceIds`.
    pub source_id: String,
    /// The source IRI used by native occurrence RDF metadata.
    pub rdf_iri: String,
    /// Artifact entries present and not evicted. Counts follow retirement, not the
    /// retention deadline.
    pub complete_artifacts: usize,
    /// Artifacts whose entry is retired while at least one of their records is retained.
    pub fragment_parents: usize,
    /// Exact number of records retained: database entries present and not evicted, and the
    /// records of the segment store where one is open.
    pub retained_records: usize,
    /// Logical payload bytes of complete artifacts and readable retained fragments. A listing of a
    /// receipt interval reads no payload and leaves this zero.
    pub retained_payload_bytes: u64,
    /// Declared immutable time mapping, or explicit absence.
    pub time_profile_id: Option<String>,
    /// Declared immutable diagnostic mapping, or explicit absence.
    pub diagnostic_profile_id: Option<String>,
    /// Producer stream continuity is not inferred from catalog evidence.
    pub continuity_unknown: bool,
    /// Configured watch bindings, including sources with no retained input.
    pub watches: Vec<SourceWatchInfo>,
    /// Unexpired or active descriptor-owned generation checkpoints, including empty inputs.
    pub tail_generation_ids: Vec<String>,
    /// Configured syslog listeners, including those with no retained packets.
    pub syslog_listener_ids: Vec<String>,
    /// In a listing of a receipt interval, the receipt times of the first and the last of the
    /// `retained_records`, in Unix milliseconds.
    pub received: Option<(u64, u64)>,
}

/// What a listing of a receipt interval did not read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceListingGaps {
    /// The file names of segments that can hold records of the interval and could not be read, the
    /// oldest first and at most [`SOURCE_LISTING_NAMES`].
    pub inaccessible: Vec<String>,
    /// How many such segments there are.
    pub inaccessible_total: u64,
    /// When it is not zero, the archive was not listed, and archived records received before this
    /// time in Unix milliseconds can be missing without being named.
    pub unread_before_ms: u64,
}

/// The file names of `segments`, at most [`SOURCE_LISTING_NAMES`].
fn segment_names(segments: &[crate::segment::SegmentSequence]) -> Vec<String> {
    segments
        .iter()
        .take(SOURCE_LISTING_NAMES)
        .map(|sequence| sequence.file_name())
        .collect()
}

/// The most segments a listing names in [`SourceListingGaps::inaccessible`].
pub const SOURCE_LISTING_NAMES: usize = 100;

/// The native occurrence metadata IRI for an exact intake key.
pub(super) fn source_iri(source: &str) -> String {
    format!(
        "urn:sparrow:source:{}",
        thin_rust_hex::encode(thin_rust_blake3::hash(source.as_bytes()).as_bytes())
    )
}
impl SourceSummary {
    fn new(source: String) -> Self {
        Self {
            rdf_iri: source_iri(&source),
            source_id: source,
            complete_artifacts: 0,
            fragment_parents: 0,
            retained_records: 0,
            retained_payload_bytes: 0,
            time_profile_id: None,
            diagnostic_profile_id: None,
            continuity_unknown: true,
            watches: Vec::new(),
            tail_generation_ids: Vec::new(),
            syslog_listener_ids: Vec::new(),
            received: None,
        }
    }
    fn capacity(&self) -> usize {
        512 + self.source_id.capacity() * 2
            + self.tail_generation_ids.capacity() * std::mem::size_of::<String>()
            + self.syslog_listener_ids.capacity() * std::mem::size_of::<String>()
            + self
                .tail_generation_ids
                .iter()
                .chain(self.syslog_listener_ids.iter())
                .map(String::capacity)
                .sum::<usize>()
            + self.rdf_iri.capacity()
            + self.time_profile_id.as_ref().map_or(0, String::capacity)
            + self
                .diagnostic_profile_id
                .as_ref()
                .map_or(0, String::capacity)
            + self.watches.capacity() * std::mem::size_of::<SourceWatchInfo>()
            + self
                .watches
                .iter()
                .map(|watch| watch.watch_id.capacity())
                .sum::<usize>()
    }
}

fn admit_source<'a>(
    rows: &'a mut BTreeMap<String, SourceSummary>,
    source: &str,
    capacity: &mut usize,
    capture_bytes: usize,
) -> Result<&'a mut SourceSummary, Error> {
    if !rows.contains_key(source) {
        let planned = 512 + source.len() * 2 + 128;
        if rows.len() >= MAX_ITEMS || *capacity + planned > capture_bytes {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                "source capture exceeds item/capacity admission",
            ));
        }
        let summary = SourceSummary::new(source.to_owned());
        *capacity += summary.capacity();
        rows.insert(source.to_owned(), summary);
    }
    rows.get_mut(source)
        .ok_or_else(|| Error::new("STORAGE_FAILURE", "admitted source disappeared"))
}

/// Stable intake-key-ordered page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourcePageBody {
    /// Captured source rows, including declared mappings without retained evidence.
    pub sources: Vec<SourceSummary>,
    /// What a listing of a receipt interval did not read; `None` without an interval.
    pub gaps: Option<SourceListingGaps>,
    /// Segments whose records are not all counted, at most [`SOURCE_LISTING_NAMES`] file names, the
    /// oldest first: without a receipt interval, those that could not be read or parsed in full or are
    /// gone, and with one, those that were read and hold less than the store published.
    pub damaged: Vec<String>,
    /// How many such segments there are.
    pub damaged_total: u64,
}
impl catalog_lease::PageBody for SourcePageBody {
    const PAGE_ITEMS: usize = (catalog_lease::PAGE_BYTES - 4096) / 16384;
    fn len(&self) -> usize {
        self.sources.len()
    }
    fn capacity(&self) -> usize {
        self.sources.capacity() * std::mem::size_of::<SourceSummary>()
            + self
                .sources
                .iter()
                .map(SourceSummary::capacity)
                .sum::<usize>()
            + self.gaps.as_ref().map_or(0, |gaps| {
                gaps.inaccessible
                    .iter()
                    .map(String::capacity)
                    .sum::<usize>()
            })
            + self.damaged.iter().map(String::capacity).sum::<usize>()
    }
    fn page(&self, start: usize, end: usize) -> Result<Self, Error> {
        Ok(Self {
            sources: self.sources[start..end].to_vec(),
            gaps: self.gaps.clone(),
            damaged: self.damaged.clone(),
            damaged_total: self.damaged_total,
        })
    }
}
/// Complete source capture receipt and bounded page.
pub type SourceReadPage = catalog_lease::CatalogReadPage<SourcePageBody>;
pub(super) type Reads = catalog_lease::Reads<SourceSelector, SourcePageBody>;
/// One finished source capture, ready to publish.
pub(super) type Captured = catalog_lease::Snapshot<SourceSelector, SourcePageBody>;
/// Source listing builds: each keeps the selector and limits its cursor binds.
pub(super) type Builds = listing_build::Builds<(SourceSelector, usize, usize), Captured>;
/// Identity kind of a source listing build.
pub(super) const BUILD: &str = "source-build";

impl Store {
    /// Discover retained provenance and durable mapping declarations atomically.
    /// No successful prefix is published on resource, catalog or identity failure.
    pub fn source_read(
        &self,
        query: &SourceRead,
        now: u64,
        configured: &[SourceWatchBinding],
    ) -> Result<SourceReadPage, Error> {
        self.source_read_with_syslog(query, now, configured, &[])
    }

    /// Include runtime-owned syslog bindings without inventing producer continuity.
    pub fn source_read_with_syslog(
        &self,
        query: &SourceRead,
        now: u64,
        configured: &[SourceWatchBinding],
        intakes: &[SourceSyslogBinding],
    ) -> Result<SourceReadPage, Error> {
        self.source_read_with_syslog_cancellable(
            query,
            now,
            configured,
            intakes,
            &crate::QueryCancellation::default(),
        )
    }

    /// Capture runtime and stored source declarations with the caller's cooperative lifetime.
    pub fn source_read_with_syslog_cancellable(
        &self,
        query: &SourceRead,
        now: u64,
        configured: &[SourceWatchBinding],
        intakes: &[SourceSyslogBinding],
        cancellation: &crate::QueryCancellation,
    ) -> Result<SourceReadPage, Error> {
        if intakes.len() > 4
            || intakes.iter().any(|binding| {
                binding.source.is_empty()
                    || binding.source.len() > 512
                    || binding.listener_id.is_empty()
                    || binding.listener_id.len() > 128
            })
            || intakes
                .iter()
                .map(|binding| &binding.listener_id)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != intakes.len()
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "syslog discovery requires at most four unique listener IDs (1..128 bytes) and exact source labels (1..512 bytes)",
            ));
        }
        if !(1..=1000).contains(&query.page_size)
            || !(1..=100000).contains(&query.scan_budget)
            || query
                .selector
                .source
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 512)
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "source reads require an exact 1..512 byte key, page_size 1..1000 and scan_budget 1..100000",
            ));
        }
        if let Some((from, before)) = query.selector.received
            && (from >= before || self.segments.is_none())
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a source listing of a receipt interval requires a segment store and a start before its end",
            ));
        }
        cancellation.checkpoint()?;
        if let Some(cursor) = &query.cursor {
            let parsed = catalog_lease::Cursor::parse(cursor)?;
            if listing_build::is_build(&parsed, BUILD) {
                let binding = (&query.selector, query.page_size, query.scan_budget);
                return self.source_build_poll(&parsed, Some(binding), now, cancellation);
            }
            let mut reads = self.source_reads()?;
            reads.purge(now);
            cancellation.checkpoint()?;
            return reads.resume(
                &query.selector,
                cursor,
                query.page_size,
                query.scan_budget,
                now,
            );
        }
        crate::format_instant(now)?;
        crate::format_instant(
            now.checked_add(LEASE_MS)
                .ok_or_else(|| Error::new("INVALID_ARGUMENT", "source read deadline overflow"))?,
        )?;
        let pending = super::source_summary::progress(|key| {
            self.unlocked.db.get(key.as_bytes()).map_err(Error::from)
        })? != super::source_summary::Progress::Complete;
        if !pending && self.segments.is_none() {
            let snapshot = self.source_capture(
                query,
                now,
                (configured, intakes),
                cancellation,
                CAPTURE_BYTES,
                None,
            )?;
            return self.publish_sources(snapshot, now, cancellation);
        }
        // The capture reads what an unfinished source-summary migration owes, or every segment
        // of a segment store. Either can outlast a caller's deadline, so it runs as a build.
        let (id, waiter, wait) = {
            let store = self.clone();
            let (query, configured, intakes) =
                (query.clone(), configured.to_vec(), intakes.to_vec());
            let mut builds = self.source_builds()?;
            // One live build per selector: each build holds its own capture and snapshot, so
            // concurrent builds multiply that memory. Sharing one build's cursor would end it
            // for the first caller, so a second call is refused instead.
            if builds.live_with(now, |(selector, _, _)| *selector == query.selector) {
                return Err(Error::new(
                    "RESOURCE_LIMIT",
                    "a listing of this selector is already building; retry after its first page is taken, it is released, or its lease ends",
                ));
            }
            let context = (query.selector.clone(), query.page_size, query.scan_budget);
            let (id, waiter) = builds.start(BUILD, context, now, move |worker| {
                store.source_capture(
                    &query,
                    now,
                    (&configured, &intakes),
                    &worker.cancellation(),
                    CAPTURE_BYTES,
                    Some(worker),
                )
            })?;
            (id, waiter, builds.wait())
        };
        let page = self.source_build_page(&id, &waiter, wait, now, cancellation);
        if page.is_err() {
            // The caller never learns this build's cursor: nothing can reach it.
            self.source_builds()?.remove(&id);
        }
        page
    }

    /// Follow a build cursor, binding it to the caller's selector and limits when given.
    pub(super) fn source_build_poll(
        &self,
        cursor: &catalog_lease::Cursor<'_>,
        binding: Option<(&SourceSelector, usize, usize)>,
        now: u64,
        cancellation: &crate::QueryCancellation,
    ) -> Result<SourceReadPage, Error> {
        if cursor.start() != 0 {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "cursor is not a listing build position",
            ));
        }
        let (waiter, wait) = {
            let mut builds = self.source_builds()?;
            let ((selector, page_size, scan_budget), waiter) = builds.poll(cursor.id(), now)?;
            if binding.is_some_and(|binding| binding != (selector, *page_size, *scan_budget)) {
                return Err(Error::new(
                    "CONFLICT",
                    "cursor requires its original operation, selector and limits",
                ));
            }
            (waiter, builds.wait())
        };
        self.source_build_page(cursor.id(), &waiter, wait, now, cancellation)
    }

    fn source_reads(&self) -> Result<std::sync::MutexGuard<'_, Reads>, Error> {
        self.source_reads
            .lock()
            .map_err(|_| Error::new("STORAGE_FAILURE", "source read registry poisoned"))
    }

    pub(super) fn source_builds(&self) -> Result<std::sync::MutexGuard<'_, Builds>, Error> {
        self.unlocked
            .source_builds
            .lock()
            .map_err(|_| Error::new("STORAGE_FAILURE", "source listing builds poisoned"))
    }

    /// Wait for a source listing build, at most `wait`: its first page once it has finished,
    /// otherwise a page with no rows, its cursor and its progress.
    fn source_build_page(
        &self,
        id: &str,
        waiter: &listing_build::Waiter<Captured>,
        wait: std::time::Duration,
        now: u64,
        cancellation: &crate::QueryCancellation,
    ) -> Result<SourceReadPage, Error> {
        let Some(result) = waiter.wait(wait, cancellation)? else {
            let builds = self.source_builds()?;
            let (Some((_, page_size, scan_budget)), Some(lease_expires_at)) =
                (builds.context(id), builds.expires_at(id))
            else {
                return Err(Error::new("RESULT_EXPIRED", "listing build lease ended"));
            };
            return Ok(catalog_lease::CatalogReadPage {
                store_id: self.id.to_string(),
                snapshot_id: id.to_owned(),
                as_of: now,
                lease_expires_at,
                total_items: 0,
                page_start: 0,
                next_cursor: Some(format!("{id}/0")),
                page_size: *page_size,
                scan_budget: *scan_budget,
                scanned: 0,
                build: Some(waiter.progress()),
                body: SourcePageBody {
                    sources: Vec::new(),
                    gaps: None,
                    damaged: Vec::new(),
                    damaged_total: 0,
                },
            });
        };
        let mut snapshot = match result {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.source_builds()?.remove(id);
                return Err(error);
            }
        };
        // The capture's lease starts when its first page is delivered.
        snapshot.expires_at = now
            .checked_add(LEASE_MS)
            .ok_or_else(|| Error::new("INVALID_ARGUMENT", "source read deadline overflow"))?;
        snapshot.started = Instant::now();
        // The build is retired only once its first page exists: a call that fails to publish
        // it leaves the finished build for the next call on the same cursor.
        let page = self.publish_sources(snapshot, now, cancellation)?;
        self.source_builds()?.remove(id);
        Ok(page)
    }

    fn publish_sources(
        &self,
        snapshot: Captured,
        now: u64,
        cancellation: &crate::QueryCancellation,
    ) -> Result<SourceReadPage, Error> {
        let mut reads = self.source_reads()?;
        reads.purge(now);
        reads.publish(
            snapshot,
            now,
            CAPTURE_BYTES,
            HANDLE_BYTES,
            MAX_HANDLES,
            cancellation,
        )
    }

    /// Capture every source row from one snapshot, including what the unfinished
    /// source-summary migration owes. Run as a build, it reports to `worker` each catalog
    /// entry the owed pass reads and how many it reads in all. The rows take at most
    /// `capture_bytes`.
    fn source_capture(
        &self,
        query: &SourceRead,
        now: u64,
        (configured, intakes): (&[SourceWatchBinding], &[SourceSyslogBinding]),
        cancellation: &crate::QueryCancellation,
        capture_bytes: usize,
        worker: Option<&listing_build::Worker<Captured>>,
    ) -> Result<Captured, Error> {
        let expires_at = now
            .checked_add(LEASE_MS)
            .ok_or_else(|| Error::new("INVALID_ARGUMENT", "source read deadline overflow"))?;
        // Segment records have no database row, so their counts come from the segments. The
        // scan costs the size of the store: it runs before the snapshot is taken, which it
        // would otherwise hold open, and outside the entry budget, as the owed pass does.
        let checkpoint = || {
            cancellation.checkpoint()?;
            worker.map_or(Ok(()), listing_build::Worker::checkpoint)
        };
        let wanted = query.selector.source.as_deref();
        let mut damaged = Vec::new();
        let (segment_counts, listing) = match (&self.segments, query.selector.received) {
            (Some(segments), Some((from, before))) => {
                let mut listing =
                    segments.list_sources(wanted, &(from..before), MAX_ITEMS, checkpoint)?;
                damaged = std::mem::take(&mut listing.damaged);
                (BTreeMap::new(), Some(listing))
            }
            (Some(segments), None) => {
                let (counts, unread) = segments.count_sources(wanted, MAX_ITEMS, checkpoint)?;
                damaged = unread.into_iter().map(|segment| segment.sequence).collect();
                (counts, None)
            }
            (None, _) => (BTreeMap::new(), None),
        };
        // A listing of an interval holds only the sources with records in it: what other sources
        // declare takes none of its capture.
        let listed = |source: &str| {
            wanted.is_none_or(|wanted| wanted == source)
                && listing
                    .as_ref()
                    .is_none_or(|listing| listing.sources.contains_key(source))
        };
        // The registries are single bounded rows; read them, and take the snapshot every
        // other row is read from, at one instant under the writer lock. The lock is then
        // released, so a listing never holds back ingestion while it reads. A build the
        // running migration overtakes reads them and takes its snapshot again (#176).
        let db = std::sync::Arc::clone(&self.unlocked.db);
        let live = super::store_counters::Reader::db(&db);
        let (registries, view, owed) = loop {
            let writer = self.lock()?;
            cancellation.checkpoint()?;
            let tail_registry = writer.db.get(super::tail::KEY)?.ok_or_else(|| {
                Error::new(
                    "STORAGE_FAILURE",
                    "file-generation checkpoint registry missing",
                )
            })?;
            let store_id = writer.id.clone();
            let view = db.snapshot();
            drop(writer);
            // While the source-summary migration is unfinished, the stored rows plus what its
            // remaining pages owe, read from the same snapshot, are the finished counts.
            let pass = {
                let reader = super::store_counters::Reader::snapshot(&view);
                let summary = super::source_summary::progress(|key| reader.get(key.as_bytes()))?;
                let base = super::source_summary::Base::read(&reader, &summary)?;
                if let Some(worker) = worker {
                    worker.total(super::source_summary::owed_entries(&reader, &summary)?);
                }
                super::source_summary::Completion::owed(
                    &reader,
                    &summary,
                    (0, Box::new(|_| false)),
                    &mut |entries| {
                        cancellation.checkpoint()?;
                        worker.map_or(Ok(true), |worker| {
                            worker.entry(entries, |read| base.overtaken(&live, read))
                        })
                    },
                )?
            };
            let owed = match pass {
                super::source_summary::Pass::Complete => None,
                super::source_summary::Pass::Owed(owed) => Some(owed),
                super::source_summary::Pass::Overtaken => {
                    if let Some(worker) = worker {
                        worker.rebase();
                    }
                    continue;
                }
            };
            let registries = (tail_registry, store_id);
            break (registries, view, owed);
        };
        let (tail_registry, store_id) = registries;
        // The capture's own admission time runs from here, after the owed pass.
        let started = Instant::now();
        let finished = |source: &str, stored: Option<super::source_summary::Counts>| match &owed {
            Some(owed) => owed.counts(source, stored),
            None => Ok(stored),
        };
        let mut scanned = 0;
        // The owed changes stay resident while the capture reads, so they are charged to it.
        let owed_bytes = owed
            .as_ref()
            .map_or(0, super::source_summary::Completion::bytes);
        let mut remaining = SCAN_BYTES.checked_sub(owed_bytes).ok_or_else(|| {
            Error::new(
                "RESOURCE_LIMIT",
                format!(
                    "the per-source counts the source-summary migration still owes take {owed_bytes} bytes, over the {SCAN_BYTES}-byte listing admission"
                ),
            )
        })?;
        let mut admission = catalog_lease::CaptureAdmission {
            cancellation,
            started,
            scan_budget: query.scan_budget,
            scanned: &mut scanned,
            remaining: &mut remaining,
        };
        let mut rows = BTreeMap::<String, SourceSummary>::new();
        let mut capacity = 4096;
        let mut counted = std::collections::BTreeSet::new();
        let mut count = |rows: &mut BTreeMap<String, SourceSummary>,
                         capacity: &mut usize,
                         counts: super::source_summary::Counts|
         -> Result<(), Error> {
            let wide = |value: u64| {
                usize::try_from(value).map_err(|_| {
                    Error::new("STORAGE_FAILURE", "per-source count exceeds address space")
                })
            };
            if !listed(&counts.source) {
                counted.insert(counts.source);
                return Ok(());
            }
            let row = admit_source(rows, &counts.source, capacity, capture_bytes)?;
            row.complete_artifacts = wide(counts.complete_artifacts)?;
            row.fragment_parents = wide(counts.fragment_parents)?;
            row.retained_records = wide(counts.retained_records)?;
            row.retained_payload_bytes = counts.retained_payload_bytes;
            counted.insert(counts.source);
            Ok(())
        };
        match &query.selector.source {
            // One point read.
            Some(source) => {
                let key = super::source_summary::summary_key(source);
                let stored = match view.get(&key)? {
                    Some(bytes) => {
                        admission.entry(bytes.len())?;
                        Some(super::source_summary::Counts::decode(
                            key.as_bytes(),
                            &bytes,
                        )?)
                    }
                    None => None,
                };
                if let Some(counts) = finished(source, stored)? {
                    count(&mut rows, &mut capacity, counts)?;
                }
            }
            // One walk over the summary rows, one entry each.
            None => {
                let prefix = super::source_summary::SUMMARY.as_bytes();
                let mut iterator = view.raw_iterator();
                iterator.seek(prefix);
                while iterator.valid() {
                    let key = iterator.key().ok_or_else(|| {
                        Error::new("STORAGE_FAILURE", "source counter iterator key missing")
                    })?;
                    if !key.starts_with(prefix) {
                        break;
                    }
                    let bytes = iterator.value().ok_or_else(|| {
                        Error::new("STORAGE_FAILURE", "source counter iterator value missing")
                    })?;
                    admission.entry(bytes.len())?;
                    let counts = super::source_summary::Counts::decode(key, bytes)?;
                    let source = counts.source.clone();
                    if let Some(counts) = finished(&source, Some(counts))? {
                        count(&mut rows, &mut capacity, counts)?;
                    }
                    iterator.next();
                }
                iterator.status()?;
                drop(iterator);
                // Sources the migration has not reached yet have no stored row.
                for source in owed.iter().flat_map(|owed| owed.sources()) {
                    let key = super::source_summary::summary_key(source);
                    if view.get(&key)?.is_none()
                        && let Some(counts) = finished(source, None)?
                    {
                        admission.entry(0)?;
                        count(&mut rows, &mut capacity, counts)?;
                    }
                }
            }
        }
        for (source, held) in segment_counts {
            let row = admit_source(&mut rows, &source, &mut capacity, capture_bytes)?;
            row.retained_records = usize::try_from(held.records)
                .ok()
                .and_then(|records| row.retained_records.checked_add(records))
                .ok_or_else(|| {
                    Error::new("STORAGE_FAILURE", "per-source count exceeds address space")
                })?;
            row.retained_payload_bytes += held.bytes;
        }
        if configured.len() > 8 {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                "source watch declarations exceed the runtime's eight-watch ceiling",
            ));
        }
        let mut watch_ids = std::collections::BTreeSet::new();
        for binding in intakes {
            admission.entry(binding.source.len() + binding.listener_id.len())?;
            if listed(&binding.source) {
                let row = admit_source(&mut rows, &binding.source, &mut capacity, capture_bytes)?;
                let planned = binding.listener_id.len() + std::mem::size_of::<String>();
                if capacity + planned > capture_bytes {
                    return Err(Error::new(
                        "RESOURCE_LIMIT",
                        "syslog listener references exceed source capture capacity",
                    ));
                }
                let before = row.capacity();
                row.syslog_listener_ids
                    .try_reserve_exact(1)
                    .map_err(|error| {
                        Error::new(
                            "RESOURCE_LIMIT",
                            format!("syslog listener reference allocation refused: {error}"),
                        )
                    })?;
                row.syslog_listener_ids.push(binding.listener_id.clone());
                capacity += row.capacity() - before;
                if capacity > capture_bytes {
                    return Err(Error::new(
                        "RESOURCE_LIMIT",
                        "allocated syslog listener references exceed source capture capacity",
                    ));
                }
            }
        }
        admission.entry(tail_registry.len())?;
        for generation in super::tail::decode_registry(&tail_registry)? {
            admission.entry(0)?;
            if generation.expires_at.is_none_or(|deadline| deadline > now)
                && listed(&generation.declaration.source)
            {
                let row = admit_source(
                    &mut rows,
                    &generation.declaration.source,
                    &mut capacity,
                    capture_bytes,
                )?;
                let planned = generation.id.capacity() + std::mem::size_of::<String>();
                if capacity + planned > capture_bytes {
                    return Err(Error::new(
                        "RESOURCE_LIMIT",
                        "tail generation references exceed source capture capacity",
                    ));
                }
                let before = row.capacity();
                row.tail_generation_ids
                    .try_reserve_exact(1)
                    .map_err(|error| {
                        Error::new(
                            "RESOURCE_LIMIT",
                            format!("tail generation reference allocation refused: {error}"),
                        )
                    })?;
                row.tail_generation_ids.push(generation.id);
                capacity += row.capacity() - before;
                if capacity > capture_bytes {
                    return Err(Error::new(
                        "RESOURCE_LIMIT",
                        "allocated tail generation references exceed source capture capacity",
                    ));
                }
            }
        }
        for binding in configured {
            if binding.source.is_empty()
                || binding.source.len() > 512
                || binding.watch_id.is_empty()
                || binding.watch_id.len() > 128
                || binding.revision == 0
                || !watch_ids.insert(&binding.watch_id)
            {
                return Err(Error::new(
                    "INVALID_ARGUMENT",
                    "source watch declarations require bounded identities, nonzero revisions and unique watch IDs",
                ));
            }
            admission.entry(0)?;
            if listed(&binding.source) {
                let row = admit_source(&mut rows, &binding.source, &mut capacity, capture_bytes)?;
                let planned = 256 + binding.watch_id.len();
                if capacity + planned > capture_bytes {
                    return Err(Error::new(
                        "RESOURCE_LIMIT",
                        "source watch bindings exceed capture capacity",
                    ));
                }
                capacity += planned;
                row.watches.push(SourceWatchInfo {
                    watch_id: binding.watch_id.clone(),
                    revision: binding.revision,
                    enabled: binding.enabled,
                });
            }
        }
        for prefix in [b"source-time:".as_slice(), b"source-diagnostic:".as_slice()] {
            let mut iterator = view.raw_iterator();
            iterator.seek(prefix);
            while iterator.valid() {
                let key = iterator.key().ok_or_else(|| {
                    Error::new("STORAGE_FAILURE", "source registry iterator key missing")
                })?;
                if !key.starts_with(prefix) {
                    break;
                }
                let bytes = iterator.value().ok_or_else(|| {
                    Error::new("STORAGE_FAILURE", "source registry iterator value missing")
                })?;
                admission.entry(bytes.len())?;
                let value = super::parse(bytes)?;
                let (source, id, expected) = if prefix == b"source-time:" {
                    let profile = source_time::SourceTimeProfile::decode(&value)?;
                    let expected = source_time::source_key(&profile.source);
                    (profile.source, profile.id, expected)
                } else {
                    let profile = diagnostic::DiagnosticProfile::decode(&value)?;
                    let expected = diagnostic::source_key(&profile.source);
                    (profile.source, profile.id, expected)
                };
                if expected.as_bytes() != key {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        "source declaration registry identity mismatch",
                    ));
                }
                if listed(&source) {
                    let row = admit_source(&mut rows, &source, &mut capacity, capture_bytes)?;
                    capacity += id.capacity();
                    if capacity > capture_bytes {
                        return Err(Error::new(
                            "RESOURCE_LIMIT",
                            "source mappings exceed capture capacity",
                        ));
                    }
                    if prefix == b"source-time:" {
                        row.time_profile_id = Some(id);
                    } else {
                        row.diagnostic_profile_id = Some(id);
                    }
                }
                iterator.next();
            }
            iterator.status()?;
        }
        // A source with counted entries always has its counter row; one probe of its
        // artifact index rows per listed or selected source the read did not count proves
        // it.
        let uncounted = rows
            .keys()
            .chain(query.selector.source.as_ref())
            .filter(|source| !counted.contains(*source))
            .collect::<std::collections::BTreeSet<_>>();
        for source in uncounted {
            admission.entry(0)?;
            let prefix = super::source_summary::index_prefix(source);
            let mut probe = view.raw_iterator();
            probe.seek(prefix.as_bytes());
            if probe.valid()
                && probe
                    .key()
                    .is_some_and(|key| key.starts_with(prefix.as_bytes()))
            {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    format!(
                        "source {source:?} has counted catalog entries but no per-source counter row"
                    ),
                ));
            }
            probe.status()?;
        }
        let gaps = match &listing {
            Some(listing) => {
                for (source, span) in &listing.sources {
                    let row = admit_source(&mut rows, source, &mut capacity, capture_bytes)?;
                    (row.complete_artifacts, row.fragment_parents) = (0, 0);
                    row.retained_records = usize::try_from(span.records).map_err(|_| {
                        Error::new("STORAGE_FAILURE", "per-source count exceeds address space")
                    })?;
                    row.retained_payload_bytes = 0;
                    row.received = Some((span.first_ms, span.last_ms));
                }
                Some(self.listing_gaps(listing))
            }
            None => None,
        };
        for row in rows.values_mut() {
            cancellation.checkpoint()?;
            row.tail_generation_ids.sort();
            row.syslog_listener_ids.sort();
            row.watches.sort_by(|a, b| a.watch_id.cmp(&b.watch_id));
        }
        let snapshot = catalog_lease::Snapshot {
            bytes: 0,
            id: random_id("source-read")?,
            store_id,
            selector: query.selector.clone(),
            as_of: now,
            expires_at,
            started,
            page_size: query.page_size,
            scan_budget: query.scan_budget,
            scanned,
            body: SourcePageBody {
                sources: rows.into_values().collect(),
                gaps,
                damaged: segment_names(&damaged),
                damaged_total: damaged.len() as u64,
            },
        };
        drop(view);
        Ok(snapshot)
    }

    fn listing_gaps(&self, listing: &crate::segment::SourceListing) -> SourceListingGaps {
        SourceListingGaps {
            inaccessible: segment_names(&listing.inaccessible),
            inaccessible_total: listing.inaccessible.len() as u64,
            unread_before_ms: listing.coverage.unread_before_ms(self.segment_floor_ms),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::Duration,
    };

    fn listing(cursor: Option<String>) -> SourceRead {
        SourceRead {
            selector: SourceSelector::default(),
            cursor,
            page_size: 10,
            scan_budget: 1000,
        }
    }

    /// INVARIANT: a listing whose segment count is unfinished answers with a build and no
    /// rows, its cursor delivers the counts once the count ends, and ending the builds
    /// releases every handle they hold, so the segment store can close.
    #[test]
    fn an_unfinished_segment_count_answers_with_a_build_and_releases_the_store_when_ended() {
        let dir = tempfile::tempdir().unwrap();
        let segments = tempfile::tempdir().unwrap();
        let mut store =
            Store::open(dir.path(), sparrow_test_support::storage_config!(Config)).unwrap();
        store
            .open_segment_store(segments.path(), Default::default())
            .unwrap();
        store.ingest("one", "app", "log", b"a\nb\n", 1).unwrap();
        store
            .source_builds()
            .unwrap()
            .set_wait(Duration::from_millis(1));
        let held = Arc::clone(store.segment_store().unwrap());

        let reading = held.hold_counts();
        let first = store.source_read(&listing(None), 1, &[]).unwrap();
        assert!(first.build.is_some());
        assert!(first.body.sources.is_empty());
        drop(reading);
        store
            .source_builds()
            .unwrap()
            .set_wait(Duration::from_secs(30));
        let page = store
            .source_read(&listing(first.next_cursor), 1, &[])
            .unwrap();
        assert!(page.build.is_none());
        assert_eq!(page.body.sources[0].source_id, "app");
        assert_eq!(page.body.sources[0].retained_records, 2);

        store
            .source_builds()
            .unwrap()
            .set_wait(Duration::from_millis(1));
        let reading = held.hold_counts();
        let abandoned = store.source_read(&listing(None), 1, &[]).unwrap();
        assert!(abandoned.build.is_some());
        store.end_listing_builds();
        drop(reading);
        assert_eq!(
            Arc::strong_count(&held),
            2,
            "the store's handle and this one"
        );
    }

    /// The receipt time that the test sets, in Unix milliseconds.
    #[derive(Clone, Default)]
    struct Receipt(Arc<AtomicU64>);
    impl crate::segment::Clock for Receipt {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    const T0: u64 = 1_700_000_000_000;

    /// A store with `sources` sources of two records each, one received from `T0` and one from
    /// `T0 + 1000`, a millisecond apart.
    fn filled(dir: &std::path::Path, segments: &std::path::Path, sources: u64) -> (Store, Receipt) {
        let receipt = Receipt::default();
        receipt.0.store(T0, Ordering::SeqCst);
        let mut store = Store::open(dir, sparrow_test_support::storage_config!(Config)).unwrap();
        let held = crate::segment::SegmentStore::open(
            segments,
            Default::default(),
            Arc::new(receipt.clone()),
        );
        store.segments = Some(Arc::new(held.unwrap()));
        for at in [T0, T0 + 1_000] {
            for n in 0..sources {
                receipt.0.store(at + n, Ordering::SeqCst);
                let source = format!("source-{n:02}");
                let id = format!("{source}-{at}");
                store.ingest(&id, &source, "log", b"a\n", at + n).unwrap();
            }
        }
        (store, receipt)
    }

    /// INVARIANT: the pages of an interval listing give each source of the interval once, in order,
    /// with its count and covered interval, and later arrivals do not change a page.
    #[test]
    fn an_interval_listing_pages_every_source_once_from_one_capture() {
        let (dir, segments) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (store, receipt) = filled(dir.path(), segments.path(), 20);
        let mut query = listing(None);
        query.page_size = 1000;
        query.selector.received = Some((T0 + 1_002, T0 + 1_019));
        let mut rows = Vec::new();
        let mut pages = 0;
        loop {
            let page = store.source_read(&query, T0 + 5_000, &[]).unwrap();
            assert_eq!(page.total_items, 17);
            assert!(
                page.body.sources.len() <= <SourcePageBody as catalog_lease::PageBody>::PAGE_ITEMS
            );
            assert_eq!(page.body.gaps, Some(SourceListingGaps::default()));
            rows.extend(
                page.body
                    .sources
                    .into_iter()
                    .map(|row| (row.source_id, row.retained_records, row.received)),
            );
            if pages == 0 {
                receipt.0.store(T0 + 1_010, Ordering::SeqCst);
                store
                    .ingest("late", "source-00", "log", b"a\n", T0 + 1_010)
                    .unwrap();
            }
            pages += 1;
            query.cursor = page.next_cursor;
            if query.cursor.is_none() {
                break;
            }
        }
        let expected: Vec<_> = (2..19)
            .map(|n| {
                (
                    format!("source-{n:02}"),
                    1,
                    Some((T0 + 1_000 + n, T0 + 1_000 + n)),
                )
            })
            .collect();
        assert_eq!((pages, rows), (2, expected));
    }

    /// INVARIANT: a declaration of a source without records in the interval takes none of the
    /// capture of an interval listing.
    #[test]
    fn declarations_outside_the_interval_take_no_capture() {
        let (dir, segments) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (store, _) = filled(dir.path(), segments.path(), 1);
        let idle: Vec<_> = (0..8)
            .map(|n| SourceWatchBinding {
                source: format!("{n}{}", "x".repeat(511)),
                watch_id: n.to_string(),
                revision: 1,
                enabled: true,
            })
            .collect();
        let capture = |received| {
            let mut query = listing(None);
            query.selector.received = received;
            let cancellation = crate::QueryCancellation::default();
            store.source_capture(
                &query,
                T0 + 5_000,
                (&idle, &[]),
                &cancellation,
                8 * 1024,
                None,
            )
        };
        let bounded = capture(Some((T0, T0 + 2_000))).unwrap();
        assert_eq!(bounded.body.sources.len(), 1);
        assert_eq!(bounded.body.sources[0].retained_records, 2);
        assert_eq!(capture(None).err().unwrap().code, "RESOURCE_LIMIT");
    }
}
