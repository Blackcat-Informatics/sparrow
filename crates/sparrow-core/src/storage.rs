// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Serialized catalog mutations and reference-aware payload ownership.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use purrdf_lex::json::record::{DecodeError, Record as JsonRecord};
use purrdf_lex::json::{self, Object, Value};
use rocksdb::{DB, IteratorMode, WriteBatch, WriteOptions};
use thin_rust_blake3 as blake3;
use thin_rust_hex as hex;

pub(crate) mod archive;
mod archive_encode;
pub(crate) mod archive_segment;
mod artifact_rdf;
mod event_fallback_rdf;
pub(crate) mod forced_compaction;
#[cfg(feature = "test-support")]
pub use event_fallback_rdf::store_event_fallback_rdf_for_legacy_fixture;
mod provenance_rdf;
mod tracing_rdf;
#[cfg(feature = "test-support")]
pub use artifact_rdf::retire_artifact_rdf_for_legacy_fixture;
#[cfg(feature = "test-support")]
pub use owner_summary::lower_owner_summary_for_legacy_fixture;
#[cfg(feature = "test-support")]
pub use payload_index::remove_payload_index_for_legacy_fixture;
#[cfg(feature = "test-support")]
pub use source_summary::remove_source_summary_for_legacy_fixture;
#[cfg(feature = "test-support")]
pub use store_counters::remove_store_counters_for_legacy_fixture;
pub(crate) mod artifact_read;
pub(crate) mod catalog_lease;
mod catalog_upgrade;
pub(crate) mod consumption;
pub(crate) mod context;
pub(crate) mod correlation;
pub(crate) mod diagnostic;
pub(crate) mod durability;
pub(crate) mod eviction;
pub(crate) mod expiry;
pub(crate) mod handoff;
pub(crate) mod import;
mod ingest;
pub(crate) mod ingest_status;
pub(crate) mod instance_role;
pub(crate) mod intake;
pub(crate) mod listing_build;
pub(crate) mod log_time;
mod manifest_retire;
pub(crate) mod migration;
mod owner_summary;
pub(crate) mod payload_index;
pub(crate) mod pin_read;
pub(crate) mod pressure;
pub(crate) mod producer_stream;
pub(crate) mod publication;
mod query_membership;
mod rdf_index;
mod staging_refusal;
pub use staging_refusal::{StagingObserver, StagingRefusal};
pub(crate) mod rdf_view;
pub(crate) mod receiver_stream;
pub(crate) mod recompression;
mod record_fields;
pub(crate) mod record_read;
mod record_spool;
mod scope_receipt;
pub(crate) mod space;
pub use scope_receipt::{QUERY_SCOPE_PROFILE, QUERY_SCOPE_WORKSPACE_BYTES};
pub(crate) mod open_files;
mod recordless;
pub(crate) mod result_read;
pub(crate) mod retention_metrics;
mod retire;
pub(crate) mod segment_search;
mod source_context;
pub(crate) mod source_read;
mod source_summary;
pub(crate) mod source_time;
mod store_counters;
pub(crate) mod stream_evidence;
pub(crate) mod syslog;
mod table_options;
pub(crate) mod tail;
pub(crate) mod tail_evidence;
pub(crate) mod tail_filter;
mod tail_ranges;
pub(crate) mod tail_resume;
mod temporal_index;
mod text_index;
pub(crate) mod watch_registry;
mod writer_format;
mod writer_queue;

const FORMAT: &[u8] = b"sparrow.store/33";
const DAY: u64 = 86_400_000;
const RETRY_WINDOW: u64 = 2 * DAY;
/// How long an accepted artifact and its records live, in milliseconds, unless pinned.
pub const RETENTION_MS: u64 = 30 * DAY;
pub(crate) const CHUNK: usize = 64 * 1024;
const BYTE_READ_BYTES: usize = 1024 * 1024;
/// Largest artifact accepted as one in-memory batch. Larger artifacts stream
/// through the staged import, within the disk budget and `MAX_IMPORT_BYTES`.
pub const INLINE_ARTIFACT_BYTES: usize = 16 * 1024 * 1024;
/// Largest request ingested inline on an instance with a segment store: one segment record at the
/// record bound, the longest record the segment writer accepts.
pub const SEGMENT_INLINE_BYTES: usize = crate::segment::RECORD_BYTES_MAX;
/// Largest inline request the server reads before a route checks its own bound. Every route's bound
/// is at most this value.
pub const INLINE_REQUEST_BYTES: usize = SEGMENT_INLINE_BYTES;
const CATALOG_STRING_BYTES: usize = 16 * 1024 * 1024;
const CATALOG_LIMITS: json::Limits = json::Limits {
    max_depth: 128,
    max_values: 1048576,
    max_string_bytes: CATALOG_STRING_BYTES,
    unique_members: true,
};

fn in_range(offset: u64, length: usize, size: u64) -> Result<(), Error> {
    offset
        .checked_add(length as u64)
        .filter(|end| *end <= size)
        .map(|_| ())
        .ok_or_else(|| Error::new("INVALID_ARGUMENT", "byte range is outside evidence"))
}

/// Read one record's bytes, or those of an artifact holding at most one record.
/// A record is chunked from its own start in full CHUNK pieces, so the read seeks
/// straight to the chunk holding `offset` and costs the requested range at any size.
/// Only the visited chunks are checked to be full; the skipped ones are trusted.
fn record_bytes(
    writer: &Writer,
    chunks: Vec<String>,
    offset: u64,
    length: usize,
) -> Result<Vec<u8>, Error> {
    let skip = offset / CHUNK as u64;
    let last = chunks.len().saturating_sub(1);
    let chunks = chunks
        .into_iter()
        .enumerate()
        .skip(skip as usize)
        .map(|(index, digest)| {
            let payload = writer.payload_chunk(&digest)?;
            if index != last && payload.len() != CHUNK {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    "record manifest holds a short chunk before its end",
                ));
            }
            Ok(payload)
        });
    read_chunk_range(chunks, offset - skip * CHUNK as u64, length)
}

/// Read a multi-record artifact through its ordered, contiguous record rows. A
/// binary search on `byte_start` finds the record holding `offset`; each record
/// then seeks like `record_bytes`. Beyond the requested chunks, a read decodes the
/// whole artifact row once and a logarithmic number of record rows.
fn artifact_bytes(
    writer: &Writer,
    ids: &[String],
    offset: u64,
    length: usize,
    now: u64,
    protected: &BTreeSet<String>,
) -> Result<Vec<u8>, Error> {
    let record = |index: usize| -> Result<Record, Error> {
        let record: Record = writer.get(&ids[index])?;
        if !writer.live_record(&record, now, protected) || record.byte_end < record.byte_start {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "live artifact references an unreadable record",
            ));
        }
        Ok(record)
    };
    let (mut low, mut high) = (0, ids.len());
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        if record(middle)?.byte_start <= offset {
            low = middle;
        } else {
            high = middle;
        }
    }
    let mut result = Vec::with_capacity(length);
    let mut position = offset;
    for index in low..ids.len() {
        if result.len() == length {
            break;
        }
        let record = record(index)?;
        let gap = || {
            Error::new(
                "STORAGE_FAILURE",
                "artifact records do not cover its bytes contiguously",
            )
        };
        if index != low && record.byte_start != position {
            return Err(gap());
        }
        let start = position.checked_sub(record.byte_start).ok_or_else(gap)?;
        let rest = record.byte_end.checked_sub(position).ok_or_else(gap)?;
        let take = rest.min((length - result.len()) as u64) as usize;
        if take == 0 {
            continue;
        }
        result.extend(record_bytes(writer, record.chunks, start, take)?);
        position += take as u64;
    }
    if result.len() != length {
        return Err(Error::new(
            "STORAGE_FAILURE",
            "artifact records do not cover the requested bytes",
        ));
    }
    Ok(result)
}

fn read_chunk_range(
    chunks: impl IntoIterator<Item = Result<Vec<u8>, Error>>,
    offset: u64,
    length: usize,
) -> Result<Vec<u8>, Error> {
    let end = offset
        .checked_add(length as u64)
        .ok_or_else(|| Error::new("INVALID_ARGUMENT", "byte range overflow"))?;
    let mut position = 0_u64;
    let mut result = Vec::with_capacity(length);
    for chunk in chunks {
        let chunk = chunk?;
        let next = position
            .checked_add(chunk.len() as u64)
            .ok_or_else(|| Error::new("STORAGE_FAILURE", "manifest byte count overflow"))?;
        if next > offset && position < end {
            result.extend_from_slice(
                &chunk
                    [offset.saturating_sub(position) as usize..(end.min(next) - position) as usize],
            );
        }
        position = next;
        if position >= end {
            break;
        }
    }
    if result.len() != length {
        return Err(Error::new(
            "STORAGE_FAILURE",
            "manifest does not cover the requested bytes",
        ));
    }
    Ok(result)
}

/// A bound this batch can never meet. An immutable producer batch is held by its client and
/// retried, so a retryable `RESOURCE_LIMIT` would stall the producer behind it for a cause no
/// retry changes (#227). It is answered `INVALID_ARGUMENT`, which the client quarantines.
/// Other callers keep the code `RESOURCE_LIMIT` as an input-bound refusal, which the wire
/// answers non-retryable (#397).
fn batch_bound(origin: ingest::Origin<'_>, message: impl Into<String>) -> Error {
    if origin.producer().is_some() {
        Error::new("INVALID_ARGUMENT", message)
    } else {
        Error::input_bound(message)
    }
}

/// The most one atomic ingestion write may carry.
const ATOMIC_BATCH_BYTES: usize = 128 * 1024 * 1024;

/// Refuse an atomic write over [`ATOMIC_BATCH_BYTES`], with the code `batch_bound` picks.
fn check_atomic_batch(origin: ingest::Origin<'_>, bytes: usize) -> Result<(), Error> {
    if bytes > ATOMIC_BATCH_BYTES {
        return Err(batch_bound(
            origin,
            "atomic ingestion batch exceeds 128 MiB; split the import into smaller complete artifacts",
        ));
    }
    Ok(())
}

fn validate_ingest_labels(request_id: &str, source: &str, format: &str) -> Result<(), Error> {
    if request_id.is_empty() || request_id.len() > 128 || source.is_empty() || source.len() > 512 {
        return Err(Error::new(
            "INVALID_ARGUMENT",
            "request_id and source must be bounded nonempty strings",
        ));
    }
    if format.parse::<crate::format::Format>().is_err() {
        return Err(Error::new(
            "INVALID_ARGUMENT",
            "format must be jsonl, log, json, markdown, opaque, or syslog",
        ));
    }
    Ok(())
}

fn record_ends<'a>(
    format: &str,
    bytes: &'a [u8],
    complete: bool,
) -> impl Iterator<Item = usize> + 'a {
    let lines = ["jsonl", "log"].contains(&format);
    bytes
        .iter()
        .enumerate()
        .filter_map(move |(index, byte)| (lines && *byte == b'\n').then_some(index + 1))
        .chain(
            (complete && (!lines || (!bytes.is_empty() && bytes.last() != Some(&b'\n'))))
                .then_some(bytes.len()),
        )
}

/// Typed failures from admission, evidence lifetime, and storage. A copy keeps its retry class.
#[derive(Clone, Debug)]
pub struct Error {
    /// Stable machine-readable refusal code.
    pub code: &'static str,
    /// Actionable diagnostic.
    pub message: String,
    /// The refusal is a bound on the input itself, so no retry of the same bytes changes it.
    input_bound: bool,
}

impl Error {
    /// Construct one machine-readable domain refusal with an actionable message.
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            input_bound: false,
        }
    }

    /// A `RESOURCE_LIMIT` refusal that a bound on the input itself caused. The message names
    /// the bound. Transient occupancy is raised with [`Error::new`] and stays retryable; this
    /// refusal is not, because the same bytes meet the same bound again (#397).
    pub fn input_bound(message: impl Into<String>) -> Self {
        Self {
            input_bound: true,
            ..Self::new("RESOURCE_LIMIT", message)
        }
    }

    /// This refusal with `message` in place of its own; the code and the retry class stay.
    #[must_use]
    pub(crate) fn with_message(self, message: String) -> Self {
        Self { message, ..self }
    }

    /// This refusal with `context` appended to its message.
    #[must_use]
    pub(crate) fn with_context(self, context: &str) -> Self {
        let message = format!("{self}; {context}");
        self.with_message(message)
    }

    /// Whether a client may retry the same request and expect another outcome. The wire's
    /// `retryable` flag is this value and nothing else decides it.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self.code {
            "STORAGE_PRESSURE" | "SHUTTING_DOWN" => true,
            "RESOURCE_LIMIT" => !self.input_bound,
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

impl purrdf_lex::json::record::ToJson for Error {
    fn to_json(&self) -> Value {
        Object::new()
            .with("code", self.code)
            .with("message", self.message.clone())
            .with("retryable", self.is_retryable())
            .into()
    }
}

impl From<rocksdb::Error> for Error {
    fn from(error: rocksdb::Error) -> Self {
        Self::new("STORAGE_FAILURE", error.to_string())
    }
}

impl From<purrdf_lex::allocation::StorageError> for Error {
    fn from(error: purrdf_lex::allocation::StorageError) -> Self {
        let code = match error {
            purrdf_lex::allocation::StorageError::FormattingFailed => "STORAGE_FAILURE",
            _ => "RESOURCE_LIMIT",
        };
        Self::new(code, error.to_string())
    }
}

/// Whether a store with no archive policy may retire evidence. Only a test fixture can construct
/// the permissive value, so shipped code can state the hold and cannot enable retirement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnarchivedRetirement(bool);

impl UnarchivedRetirement {
    /// The daemon's value: a store with no archive policy holds its evidence.
    pub const HOLD: Self = Self(false);

    /// A test fixture's value: the store retires evidence as if it were archived.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub const fn fixture_retires() -> Self {
        Self(true)
    }

    /// Whether unarchived evidence may be retired.
    #[must_use]
    pub const fn retires(self) -> bool {
        self.0
    }
}

/// Explicit, bounded storage admission configuration.
#[derive(Clone, Debug)]
pub struct Config {
    /// Intended WAL synchronization interval, 1000..=60000 milliseconds.
    pub buffered_flush_interval_ms: u32,
    /// Physical database budget including maintenance reserve.
    pub disk_budget: u64,
    /// Capacity withheld for compaction and control mutations.
    pub maintenance_reserve: u64,
    /// Filesystem free space that must remain before any store write.
    pub min_free_bytes: u64,
    /// Maximum records published by one ingestion operation.
    pub max_records: usize,
    /// Admission ceiling for staged import journals on this writer.
    pub max_import_journals: usize,
    /// Maximum direct members in one pin collection.
    pub max_pin_members: usize,
    /// Resolved standard native analysis law, shared across index and query callers.
    pub text_analyzer: purrdf::text::Analyzer,
    /// Archive-before-delete policy. Once a store is fenced for archiving it requires one.
    pub archive: Option<archive::ArchivePolicy>,
    /// Whether a store with no archive policy may retire evidence as if it were archived. The
    /// daemon holds it; only a test fixture can set it.
    pub retire_without_archive: UnarchivedRetirement,
    /// Role to record when the store is created, and to require of an existing store. `None`
    /// records nothing and accepts any store.
    pub instance_role: Option<instance_role::InstanceRole>,
}

/// Construction choices a store keeps for as long as it is open. The default is the
/// daemon's: the operating system measures free space, admission is sized from the
/// production retirement limits, and RocksDB synchronizes the write-ahead log.
#[derive(Clone, Debug)]
pub struct OpenOptions {
    free_space: Arc<dyn space::FreeSpace>,
    retirement: eviction::RetirementShare,
    wal: Arc<dyn durability::WalSync>,
    expected_store: Option<String>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            free_space: Arc::new(space::Statvfs),
            retirement: eviction::RetirementShare::DEFAULT,
            wal: Arc::new(durability::RocksWal),
            expected_store: None,
        }
    }
}

impl OpenOptions {
    /// Open only the existing store with the identity `id`. A path without a database fails
    /// with `NOT_FOUND` and stays absent, and another store fails with `STORE_MISMATCH` before
    /// any of its records changes. Unlike [`Store::reopen`], the open may upgrade the store.
    #[must_use]
    pub fn expect_store(mut self, id: &str) -> Self {
        self.expected_store = Some(id.to_owned());
        self
    }

    /// Measure the free-space floor with `source`. Every path measures through it.
    #[must_use]
    pub fn free_space(mut self, source: Arc<dyn space::FreeSpace>) -> Self {
        self.free_space = source;
        self
    }

    /// Synchronize the write-ahead log with `sync` on every explicit durability path.
    #[must_use]
    pub fn wal_sync(mut self, sync: Arc<dyn durability::WalSync>) -> Self {
        self.wal = sync;
        self
    }

    /// Size import admission, the retirement row budget and the pin budget from `limits`,
    /// reserving `record_reserve` catalog bytes of each pass's evidence budget for one record
    /// row. Expiry and eviction passes the caller runs must use the same `limits`.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` when a limit is outside its supported bounds or `record_reserve`
    /// leaves no part of `max_catalog_bytes`.
    pub fn retirement(
        mut self,
        limits: eviction::EvictionLimits,
        record_reserve: usize,
    ) -> Result<Self, Error> {
        limits.validate()?;
        if record_reserve >= limits.max_catalog_bytes {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "record row reserve must leave part of the evidence budget",
            ));
        }
        self.retirement = eviction::RetirementShare {
            limits,
            record_reserve,
        };
        Ok(self)
    }
}

impl Config {
    /// The retirement value a test fixture's store configuration carries. Only test-support
    /// builds have it, so shipped code cannot construct it.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[must_use]
    pub fn fixture_retirement() -> UnarchivedRetirement {
        UnarchivedRetirement::fixture_retires()
    }

    fn validate(&self) -> Result<(), Error> {
        if !(durability::MIN_FLUSH_INTERVAL_MS..=durability::MAX_FLUSH_INTERVAL_MS)
            .contains(&self.buffered_flush_interval_ms)
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "buffered_flush_interval_ms must be 1000..60000",
            ));
        }
        validate_storage_limits(
            self.disk_budget,
            self.maintenance_reserve,
            self.min_free_bytes,
            (self.max_records, self.max_pin_members),
        )?;
        if let Some(policy) = &self.archive {
            policy.validate()?;
        }
        import::validate_import_journal_limit(self.max_import_journals)?;
        Ok(())
    }
}

/// Validate the configured limits of a store before it is opened. `operations` has the most records
/// and the most pin members of one operation.
///
/// # Errors
/// `INVALID_ARGUMENT` when the reserve is under 1 MiB, the budget does not exceed the reserve, or the
/// free-space floor or an operation limit is zero.
pub fn validate_storage_limits(
    disk_budget: u64,
    maintenance_reserve: u64,
    min_free_bytes: u64,
    operations: (usize, usize),
) -> Result<(), Error> {
    if maintenance_reserve < 1024 * 1024
        || disk_budget <= maintenance_reserve
        || operations.0 == 0
        || operations.1 == 0
        || min_free_bytes == 0
    {
        return Err(Error::new(
            "INVALID_ARGUMENT",
            "supply positive operation limits, a positive free-space floor and a disk budget exceeding a maintenance reserve of at least 1 MiB",
        ));
    }
    Ok(())
}

/// A complete artifact occurrence and its source provenance.
#[derive(Clone, Debug)]
pub struct Artifact {
    /// Present only while this current-session acceptance is not synchronized.
    /// Catalog encoding excludes this ephemeral receipt state.
    pub buffered: Option<durability::DurabilityWatermark>,
    /// Stable store-local occurrence identity.
    pub id: String,
    /// Logical source label, independent of payload identity.
    pub source: String,
    /// Explicit interpretation hint.
    pub format: String,
    /// Server acceptance in Unix milliseconds.
    pub received_at: u64,
    /// Ordinary retention deadline in Unix milliseconds.
    pub expires_at: u64,
    /// Full original byte count.
    pub byte_length: u64,
    /// Full BLAKE3 digest of the original bytes.
    pub payload_id: String,
    /// Addressable records in source order.
    pub record_ids: Vec<String>,
    /// Endpoint and caller identity, present only for evidence accepted on the ingest socket.
    pub intake: Option<intake::Intake>,
    /// Where an instance with a segment store appended this acceptance's records in its segment
    /// store. Absent on every other instance.
    pub segment_receipt: Option<crate::segment::AppendReceipt>,
    chunks: Vec<String>,
    evicted: bool,
}

/// One independent record occurrence, retaining its own bytes after parent expiry.
#[derive(Clone, Debug)]
pub struct Record {
    /// Stable occurrence identity.
    pub id: String,
    /// Parent artifact identity.
    pub artifact_id: String,
    /// Original source label.
    pub source: String,
    /// Server acceptance in Unix milliseconds.
    pub received_at: u64,
    /// Ordinary retention deadline in Unix milliseconds.
    pub expires_at: u64,
    /// Half-open byte start in the original artifact.
    pub byte_start: u64,
    /// Half-open byte end, including the original delimiter.
    pub byte_end: u64,
    /// Shared, versioned native JSON search projection, or absent for other formats.
    pub projection_id: String,
    /// Shared complete native RDF graph/state identity, absent for non-projectable formats.
    pub rdf_projection_id: String,
    /// Declared source instant and evidence, or an explicit unknown diagnostic.
    pub event_time: source_time::EventTime,
    /// Immutable declared diagnostic values and their native occurrence evidence.
    pub diagnostics: diagnostic::DiagnosticSnapshot,
    /// Immutable accepted position in a producer sequence window, when declared.
    pub producer: Option<producer_stream::ProducerPosition>,
    /// Immutable durable syslog receiver observation, never a sender sequence.
    pub receiver: Option<receiver_stream::ReceiverPosition>,
    /// Immutable syslog packet interpretation; raw bytes remain authoritative.
    pub syslog: Option<syslog::SyslogSnapshot>,
    /// Immutable original file-generation byte position, when tailed.
    pub tail: Option<tail::TailPosition>,
    /// Endpoint and caller identity, present only for evidence accepted on the ingest socket.
    pub intake: Option<intake::Intake>,
    chunks: Vec<String>,
    evicted: bool,
    /// Expiry retired the record's evidence (#146). The entry stays until a day past the
    /// deadline; status `live_records` stops counting it here, in expiry's own batch.
    retired: bool,
}

/// A named, durably committed collection of concrete evidence identities.
#[derive(Clone, Debug)]
pub struct Pin {
    /// Stable identity; never reused when a name is reused.
    pub id: String,
    /// Case-sensitive UTF-8 label.
    pub name: String,
    /// Finite UTC deadline in Unix milliseconds.
    pub expires_at: u64,
    /// Monotonically increasing collection revision.
    pub revision: u64,
    /// Distinct direct artifact/record targets.
    pub members: BTreeSet<String>,
}

impl Pin {
    fn extend(&mut self, deadline: u64) -> Result<(), Error> {
        let expires_at = self.expires_at.max(deadline);
        crate::format_instant(expires_at).map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("stored pin deadline cannot be rendered: {error}"),
            )
        })?;
        self.expires_at = expires_at;
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::new("STORAGE_FAILURE", "pin revision overflow"))?;
        Ok(())
    }
}

fn pin_deadline(days: u64, now: u64) -> Result<u64, Error> {
    if days == 0 {
        return Err(Error::new(
            "INVALID_ARGUMENT",
            "pin duration must be positive integer days",
        ));
    }
    let deadline = days
        .checked_mul(DAY)
        .and_then(|duration| now.checked_add(duration))
        .ok_or_else(|| Error::new("INVALID_ARGUMENT", "pin deadline overflow"))?;
    crate::format_instant(deadline)?;
    Ok(deadline)
}

/// What a [`Store`] reads or coordinates without the writer lock (#146), shared by its
/// clones behind one `Arc`.
struct Unlocked {
    /// The writer's database, for reads that take no writer lock: `status`, migration
    /// progress and constant properties read counter rows from a snapshot of it.
    db: Arc<DB>,
    config: Config,
    query_staging: Arc<std::sync::atomic::AtomicU64>,
    /// Writers waiting for the writer lock, ahead of migration pages.
    writers: writer_queue::WriterQueue,
    migration_failures: migration::Failures,
    /// The writer's durability, pressure and table rewrite state, which status reads
    /// without the writer lock.
    durability: writer_queue::Published<durability::View>,
    pressure: writer_queue::Published<pressure::PressureStatus>,
    recompression: writer_queue::Published<recompression::RecompressionStatus>,
    /// Source and artifact listings still reading what the source-summary migration owes.
    source_builds: Mutex<source_read::Builds>,
    artifact_builds: Mutex<artifact_read::Builds>,
    /// The read of the closed segments that a retention account still needs, at most one.
    account_builds: Mutex<retention_metrics::Builds>,
    /// Wakes the maintenance worker's retention duty after an event that changes what
    /// expiry may retire: a pin release or commit and an archive commit.
    retention_waker: Arc<Mutex<Option<RetentionWaker>>>,
    /// Told, without blocking, when a reclamation commit deleted an import journal, which is
    /// the moment its slot is free (#246).
    import_slot_waker: Mutex<Option<RetentionWaker>>,
    /// Told, without blocking, when an explicit import cancel committed: the lease has ended
    /// and the reclamation duty may delete the journal now instead of at its next interval.
    import_reclaim_waker: Mutex<Option<RetentionWaker>>,
    /// The writer's pressure-request wake, shared so the owner can install it (#247).
    pressure_request_waker: Arc<Mutex<Option<RetentionWaker>>>,
    /// The one compaction a stalled pressure wait may force. Closing waits for its native handle.
    forced: Arc<forced_compaction::Forced>,
    /// Gap evidence lost to a full stream registry, counted per stream (#215).
    stream_evidence: stream_evidence::Ledger,
    source_time_evidence: stream_evidence::Ledger,
    /// Files tailed without a stored checkpoint and registry rows retired for room (#224).
    tail_evidence: tail_evidence::Ledger,
    /// The advertised import bound and the over-bound refusals counted (#280).
    import_ledger: Arc<import::ImportLedger>,
    /// RDF staging refusals counted at the write that raised them (#340).
    staging: Arc<staging_refusal::StagingLedger>,
    /// Times the writer lock was recovered after a writer panicked while holding it.
    writer_recoveries: std::sync::atomic::AtomicU64,
}

/// A non-blocking callback that asks the retention duty to run a pass now.
pub type RetentionWaker = Arc<dyn Fn() + Send + Sync>;

/// One database owner. Clones share a serialized catalog writer.
#[derive(Clone)]
pub struct Store {
    id: Arc<str>,
    role: Option<instance_role::InstanceRole>,
    /// The segment store this instance appends to. Absent when none is configured.
    segments: Option<Arc<crate::segment::SegmentStore>>,
    /// The receipt time before which segment records were retired to the archive.
    segment_floor_ms: u64,
    open_files: open_files::OpenFiles,
    space: space::SpaceFloor,
    inner: Arc<Mutex<Writer>>,
    unlocked: Arc<Unlocked>,
    pin_reads: Arc<Mutex<pin_read::Reads>>,
    rdf_read: Arc<rdf_view::ReadSlots>,
    artifact_reads: Arc<Mutex<artifact_read::Reads>>,
    source_reads: Arc<Mutex<source_read::Reads>>,
    record_reads: Arc<Mutex<record_read::Reads>>,
    sparql_reads: Arc<Mutex<rdf_view::pages::Reads>>,
    /// Each read registry's handle ledger, in pin, artifact, source, record, SPARQL order.
    /// `status` counts handles here, so it never waits on a registry a listing holds while
    /// it waits for the writer.
    lease_ledgers: Arc<[catalog_lease::Ledger; 5]>,
    open_phases: Arc<[OpenPhase]>,
    /// Archive prepares that halved their range after an encode error; clones share it.
    archive_halvings: Arc<std::sync::atomic::AtomicU64>,
    /// The entry cap a halved archive prepare found, for the range that failed; clones share it.
    archive_cap: Arc<Mutex<Option<archive_segment::ArchiveCap>>>,
}

/// Wall time of one phase of [`Store::open`], in the order the open ran them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenPhase {
    /// Stable phase name.
    pub name: &'static str,
    /// Wall time the phase took.
    pub elapsed: std::time::Duration,
}

/// Records consecutive open phases: each lap ends the previous phase.
struct OpenTimer {
    phases: Vec<OpenPhase>,
    mark: std::time::Instant,
}

impl OpenTimer {
    fn start() -> Self {
        Self {
            phases: Vec::with_capacity(8),
            mark: std::time::Instant::now(),
        }
    }

    fn lap(&mut self, name: &'static str) {
        let now = std::time::Instant::now();
        self.phases.push(OpenPhase {
            name,
            elapsed: now - self.mark,
        });
        self.mark = now;
    }
}

struct ReadLeaseStats {
    pin: (usize, usize),
    artifact: (usize, usize),
    source: (usize, usize),
    record: (usize, usize),
    sparql: (usize, usize),
}

struct Writer {
    db: Arc<DB>,
    id: String,
    config: Config,
    space: space::SpaceFloor,
    forced: Arc<forced_compaction::Forced>,
    /// Told when a refused write moves the pressure state from ready to requested, so the
    /// pass that starts relief runs at once instead of at its next scheduled time (#247).
    pressure_request_waker: Arc<Mutex<Option<RetentionWaker>>>,
    /// Set while a pressure pass commits reclamation, which the floor does not gate.
    reclaiming: std::cell::Cell<bool>,
    durability: writer_queue::Observed<durability::State>,
    pressure: writer_queue::Observed<pressure::State>,
    eviction: std::cell::RefCell<eviction::Cursor>,
    expiry: std::cell::RefCell<expiry::Cursor>,
    /// Greatest expiry among event receipts physically deleted since sealed replay was enabled.
    retry_gc_clock: std::cell::Cell<Option<u64>>,
    recompression: writer_queue::Observed<recompression::State>,
    /// Present exactly when the store archives before deleting.
    archive: Option<std::cell::RefCell<archive::ArchiveState>>,
    query_staging: Arc<std::sync::atomic::AtomicU64>,
    /// Retirement share the import bound and pin charge derive from, fixed when the store
    /// opens.
    retirement: eviction::RetirementShare,
    /// Synchronizes the write-ahead log on every explicit durability path.
    wal: Arc<dyn durability::WalSync>,
    /// Shared with `Unlocked`; counts every over-bound declaration this writer refuses.
    import_ledger: Arc<import::ImportLedger>,
    /// Shared with `Unlocked`; every intake's RDF write counts its staging refusals here.
    staging: Arc<staging_refusal::StagingLedger>,
    /// Tail generations taken while the stored registry was full and nothing could be retired.
    /// They are never written to the registry and are lost with the process (#224).
    unrecorded: std::cell::RefCell<Vec<tail::TailGeneration>>,
    /// Set once the source mapping registry was seen full (1024 rows). Mappings are never
    /// removed, so it stays set and a batch past the ceiling skips the walk (#238).
    source_time_full: std::cell::Cell<bool>,
    /// Dev-only: how many times a registry admission walked its rows.
    #[cfg(feature = "test-support")]
    registry_walks: std::cell::Cell<u64>,
}

/// The refusal of an operation that found the writer lock poisoned and could not re-validate
/// the state the panicked writer left; the next operation tries again.
fn writer_unrecovered(cause: &Error) -> Error {
    Error::new(
        "STORAGE_PRESSURE",
        format!("catalog writer poisoned and not yet recovered: {cause}"),
    )
}

fn random_id(kind: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)
        .map_err(|e| Error::new("STORAGE_FAILURE", format!("identity entropy: {e}")))?;
    Ok(format!("{kind}:{}", hex::encode(&bytes)))
}

fn parse(bytes: &[u8]) -> Result<Value, Error> {
    json::read_slice(bytes, CATALOG_LIMITS).map_err(Error::from)
}

impl From<json::Error> for Error {
    fn from(error: json::Error) -> Self {
        Self::new("STORAGE_FAILURE", format!("corrupt catalog JSON: {error}"))
    }
}

impl From<DecodeError> for Error {
    fn from(error: DecodeError) -> Self {
        Self::new(
            "STORAGE_FAILURE",
            format!("invalid catalog record: {error}"),
        )
    }
}

fn field<'a>(value: &'a Value, name: &'static str) -> Result<&'a Value, Error> {
    JsonRecord::new(value, "catalog record")?
        .raw(name)?
        .ok_or_else(|| DecodeError::missing_field(name).into())
}

fn read_field<T: purrdf_lex::json::record::FromJson>(
    value: &Value,
    name: &'static str,
) -> Result<T, Error> {
    Ok(JsonRecord::new(value, "catalog record")?.required(name)?)
}

/// The stored form of an acceptance's segment location: the segment, its receipt time and
/// the first ordinal and end of its records. An acceptance that appended no records has none.
fn segment_member(receipt: &crate::segment::AppendReceipt) -> Option<Value> {
    let sequence = receipt.sequence?;
    let range = receipt.ranges.first()?;
    Some(
        Object::new()
            .with("sequence", sequence.get().to_string())
            .with("received_at_ms", receipt.received_at_ms.to_string())
            .with("first", range.start.get().to_string())
            .with("end", range.end.get().to_string())
            .into(),
    )
}

/// Read the segment location an acceptance stored; a row without one decodes as absent.
fn segment_decode(value: &Value) -> Result<Option<crate::segment::AppendReceipt>, Error> {
    let Some(segment) = value.get("segment").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    Ok(Some(crate::segment::AppendReceipt {
        sequence: Some(crate::segment::SegmentSequence::new(integer(
            segment, "sequence",
        )?)),
        received_at_ms: integer(segment, "received_at_ms")?,
        ranges: vec![
            crate::segment::Ordinal::new(integer(segment, "first")?)
                ..crate::segment::Ordinal::new(integer(segment, "end")?),
        ],
    }))
}

fn integer(value: &Value, name: &'static str) -> Result<u64, Error> {
    Ok(
        JsonRecord::new(value, "catalog record")?.required_with(name, |value| {
            value
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| DecodeError::invalid_value(value, "decimal u64 string"))
        })?,
    )
}

/// Whether `record` is retained at `now`: not evicted, and unexpired or protected.
fn live_record(record: &Record, now: u64, protected: &BTreeSet<String>) -> bool {
    record_eligible(
        &record.id,
        &record.artifact_id,
        record.evicted,
        record.expires_at,
        now,
        protected,
    )
}

/// [`live_record`] over a record's retention scalars: the owner summary stores these, not
/// the record.
fn record_eligible(
    id: &str,
    artifact_id: &str,
    evicted: bool,
    expires_at: u64,
    now: u64,
    protected: &BTreeSet<String>,
) -> bool {
    !evicted && (now < expires_at || protected.contains(id) || protected.contains(artifact_id))
}

/// One record catalog entry by ID from `reader`, admitted against `remaining` before it is
/// decoded; `NOT_FOUND` when absent.
fn record_entry(
    reader: &store_counters::Reader<'_>,
    id: &str,
    remaining: &mut usize,
) -> Result<Record, Error> {
    let bytes = reader
        .get(id.as_bytes())?
        .ok_or_else(|| Error::new("NOT_FOUND", format!("unknown evidence {id}")))?;
    Writer::charge_catalog_shape(remaining, &bytes)?;
    Record::decode(&parse(&bytes)?)
}

/// The record a primary `time:` index entry names, read from `reader` and checked against
/// the entry.
fn time_record(
    reader: &store_counters::Reader<'_>,
    key: &[u8],
    value: &[u8],
    remaining: &mut usize,
) -> Result<Record, Error> {
    let id = std::str::from_utf8(value)
        .map_err(|e| Error::new("STORAGE_FAILURE", format!("invalid time index: {e}")))?;
    if !id.starts_with("record:") || id.len() <= "record:".len() || id.len() > 128 {
        return Err(Error::new(
            "STORAGE_FAILURE",
            "time index requires a bounded record identity",
        ));
    }
    let record = record_entry(reader, id, remaining).map_err(|error| {
        if error.code == "NOT_FOUND" {
            Error::new("STORAGE_FAILURE", "time index references a missing record")
        } else {
            error
        }
    })?;
    if record.id != id || key != format!("time:{:020}:{}", record.received_at, record.id).as_bytes()
    {
        return Err(Error::new(
            "STORAGE_FAILURE",
            "time index does not match its record",
        ));
    }
    Ok(record)
}

trait Catalog: Sized {
    fn encode(&self) -> Value;
    fn decode(value: &Value) -> Result<Self, Error>;
    fn stored(self, _writer: &Writer) -> Result<Self, Error> {
        Ok(self)
    }
}

trait EvidenceCatalog: Catalog {
    fn identity(&self) -> &str;
}

/// Decode one evidence catalog entry and check its identity against its key. Needs no
/// writer, so `status` decodes pin rows from a snapshot with it (#146); the writer's
/// [`Writer::decode_evidence`] adds the stored form.
fn decode_evidence_entry<T: EvidenceCatalog>(key: &[u8], bytes: &[u8]) -> Result<T, Error> {
    let row = T::decode(&parse(bytes)?)?;
    if row.identity().as_bytes() != key {
        return Err(Error::new(
            "STORAGE_FAILURE",
            "evidence catalog identity disagrees with its key",
        ));
    }
    Ok(row)
}

impl EvidenceCatalog for Artifact {
    fn identity(&self) -> &str {
        &self.id
    }
}

impl EvidenceCatalog for Record {
    fn identity(&self) -> &str {
        &self.id
    }
}

impl EvidenceCatalog for Pin {
    fn identity(&self) -> &str {
        &self.id
    }
}

impl purrdf_lex::json::record::ToJson for Artifact {
    fn to_json(&self) -> Value {
        self.encode()
    }
}

impl purrdf_lex::json::record::ToJson for Record {
    fn to_json(&self) -> Value {
        self.encode()
    }
}

impl purrdf_lex::json::record::ToJson for Pin {
    fn to_json(&self) -> Value {
        self.encode()
    }
}

impl Catalog for Artifact {
    fn encode(&self) -> Value {
        let object = Object::new()
            .with("id", self.id.clone())
            .with("source", self.source.clone())
            .with("format", self.format.clone())
            .with("received_at", self.received_at.to_string())
            .with("expires_at", self.expires_at.to_string())
            .with("byte_length", self.byte_length.to_string())
            .with("payload_id", self.payload_id.clone())
            .with("record_ids", self.record_ids.clone())
            .with("chunks", self.chunks.clone())
            .with("evicted", self.evicted);
        // A segment acceptance records where its records sit in the segment store. Absent
        // keeps the row of every other acceptance, and of every row written before the field.
        let object = match self.segment_receipt.as_ref().and_then(segment_member) {
            Some(segment) => object.with("segment", segment),
            None => object,
        };
        // Absent intake keeps the catalog row of evidence from every other endpoint unchanged.
        match &self.intake {
            Some(intake) => object.with("intake", intake.encode()).into(),
            None => object.into(),
        }
    }

    fn decode(v: &Value) -> Result<Self, Error> {
        Ok(Self {
            buffered: None,
            id: read_field::<String>(v, "id")?,
            source: read_field::<String>(v, "source")?,
            format: read_field::<String>(v, "format")?,
            received_at: integer(v, "received_at")?,
            expires_at: integer(v, "expires_at")?,
            byte_length: integer(v, "byte_length")?,
            payload_id: read_field::<String>(v, "payload_id")?,
            record_ids: read_field::<Vec<String>>(v, "record_ids")?,
            segment_receipt: segment_decode(v)?,
            intake: intake::decode_member(v)?,
            chunks: read_field::<Vec<String>>(v, "chunks")?,
            evicted: read_field(v, "evicted")?,
        })
    }
    fn stored(mut self, writer: &Writer) -> Result<Self, Error> {
        manifest_retire::resolve(writer, &mut self)?;
        Ok(self)
    }
}

impl Catalog for Record {
    fn encode(&self) -> Value {
        let object = Object::new()
            .with("id", self.id.clone())
            .with("artifact_id", self.artifact_id.clone())
            .with("source", self.source.clone())
            .with("received_at", self.received_at.to_string())
            .with("expires_at", self.expires_at.to_string())
            .with("byte_start", self.byte_start.to_string())
            .with("byte_end", self.byte_end.to_string())
            .with("projection_id", self.projection_id.clone())
            .with("rdf_projection_id", self.rdf_projection_id.clone())
            .with("event_time", self.event_time.encode())
            .with("diagnostics", self.diagnostics.encode())
            .with("producer", self.producer.as_ref().map(Catalog::encode))
            .with("receiver", self.receiver.as_ref().map(Catalog::encode))
            .with("syslog", self.syslog.as_ref().map(Catalog::encode))
            .with("tail", self.tail.as_ref().map(Catalog::encode))
            .with("chunks", self.chunks.clone())
            .with("evicted", self.evicted);
        // Written only once set, so an entry expiry has not retired keeps its encoding.
        let object = if self.retired {
            object.with("retired", true)
        } else {
            object
        };
        match &self.intake {
            Some(intake) => object.with("intake", intake.encode()).into(),
            None => object.into(),
        }
    }

    fn decode(v: &Value) -> Result<Self, Error> {
        let record = Self {
            id: read_field::<String>(v, "id")?,
            artifact_id: read_field::<String>(v, "artifact_id")?,
            source: read_field::<String>(v, "source")?,
            received_at: integer(v, "received_at")?,
            expires_at: integer(v, "expires_at")?,
            byte_start: integer(v, "byte_start")?,
            byte_end: integer(v, "byte_end")?,
            projection_id: read_field(v, "projection_id")?,
            rdf_projection_id: read_field(v, "rdf_projection_id")?,
            event_time: v
                .get("event_time")
                .map(source_time::EventTime::decode)
                .transpose()?
                .unwrap_or_else(|| source_time::EventTime::unknown("legacy_unprofiled", None)),
            diagnostics: v
                .get("diagnostics")
                .map(|value| {
                    diagnostic::DiagnosticSnapshot::decode(
                        value,
                        integer(v, "byte_start")?,
                        integer(v, "byte_end")?,
                    )
                })
                .transpose()?
                .unwrap_or_default(),
            producer: v
                .get("producer")
                .filter(|value| !value.is_null())
                .map(producer_stream::ProducerPosition::decode)
                .transpose()?,
            receiver: v
                .get("receiver")
                .filter(|value| !value.is_null())
                .map(receiver_stream::ReceiverPosition::decode)
                .transpose()?,
            tail: v
                .get("tail")
                .filter(|value| !value.is_null())
                .map(tail::TailPosition::decode)
                .transpose()?,
            intake: intake::decode_member(v)?,
            chunks: read_field::<Vec<String>>(v, "chunks")?,
            syslog: v
                .get("syslog")
                .filter(|value| !value.is_null())
                .map(syslog::SyslogSnapshot::decode)
                .transpose()?,
            evicted: read_field(v, "evicted")?,
            retired: match v.get("retired") {
                None => false,
                Some(_) => read_field(v, "retired")?,
            },
        };
        if let source_time::EventTime::Known {
            source_start,
            source_end,
            ..
        } = &record.event_time
            && (*source_start < record.byte_start
                || source_start > source_end
                || *source_end > record.byte_end)
        {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "source time evidence outside record",
            ));
        }
        if let Some(snapshot) = &record.syslog {
            snapshot.validate_record(&record)?;
        }
        if record.receiver.is_some()
            && (record.syslog.is_none() || record.producer.is_some() || record.tail.is_some())
        {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "receiver position disagrees with record intake kind",
            ));
        }
        if let Some(position) = &record.tail
            && (record.producer.is_some()
                || record.syslog.is_some()
                || record.source != position.declaration.source
                || position.source_end.checked_sub(position.source_start)
                    != record.byte_end.checked_sub(record.byte_start))
        {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "file-generation record provenance disagrees with its byte span or intake kind",
            ));
        }
        Ok(record)
    }
}

impl Catalog for Pin {
    fn encode(&self) -> Value {
        Object::new()
            .with("id", self.id.clone())
            .with("name", self.name.clone())
            .with("expires_at", self.expires_at.to_string())
            .with("revision", self.revision.to_string())
            .with("members", self.members.iter().cloned().collect::<Vec<_>>())
            .into()
    }

    fn decode(v: &Value) -> Result<Self, Error> {
        Ok(Self {
            id: read_field::<String>(v, "id")?,
            name: read_field::<String>(v, "name")?,
            expires_at: integer(v, "expires_at")?,
            revision: integer(v, "revision")?,
            members: read_field::<Vec<String>>(v, "members")?
                .into_iter()
                .collect(),
        })
    }
}

/// Constant-size store and admission properties from the stored `store_format`.
fn store_properties(
    format: Option<Vec<u8>>,
    id: &str,
    config: &Config,
    imports: &import::ImportLedger,
    staging: &staging_refusal::StagingLedger,
    archive_halvings: u64,
    inline_bytes: usize,
) -> Result<Object, Error> {
    let (refused, last) = staging.snapshot();
    let last = last.unwrap_or(StagingRefusal {
        limit: "",
        source: String::new(),
        graph: String::new(),
        bytes: 0,
    });
    let format = format.ok_or_else(|| Error::new("STORAGE_FAILURE", "store format missing"))?;
    Ok(Object::new()
        .with("store_id", id.to_owned())
        .with(
            "store_format",
            std::str::from_utf8(&format)
                .map_err(|e| Error::new("STORAGE_FAILURE", e.to_string()))?,
        )
        .with("rdf_profile", rdf_index::profile_identity()?)
        .with(
            "text_analyzer",
            hex::encode(&config.text_analyzer.fingerprint()),
        )
        .with("text_profile", crate::text::PROFILE)
        .with("retry_window_seconds", (RETRY_WINDOW / 1000).to_string())
        .with("retention_seconds", (RETENTION_MS / 1000).to_string())
        .with("disk_budget", config.disk_budget.to_string())
        .with("max_inline_artifact_bytes", inline_bytes.to_string())
        .with("max_records_per_artifact", config.max_records.to_string())
        .with("max_import_bytes", imports.bound().to_string())
        .with("import_over_bound_refusals", imports.refusals().to_string())
        .with("staging_refusals", refused.to_string())
        .with("staging_refused_last_limit", last.limit)
        .with("staging_refused_last_source", last.source)
        .with("staging_refused_last_graph", last.graph)
        .with("staging_refused_last_bytes", last.bytes.to_string())
        .with("archive_halvings", archive_halvings.to_string())
        .with("max_raw_record_bytes", imports.raw_split().to_string())
        .with("retire_row_budget", imports.row_budget().to_string())
        .with(
            "retire_chunk_charge",
            import::RETIRE_CHUNK_CHARGE.to_string(),
        )
        .with(
            "retire_record_charge",
            import::RETIRE_RECORD_CHARGE.to_string(),
        )
        .with("max_pin_members", config.max_pin_members.to_string())
        .with(
            "maintenance_reserve",
            config.maintenance_reserve.to_string(),
        ))
}

impl Writer {
    /// Re-validate the state a writer that panicked while holding the writer lock left.
    ///
    /// Every catalog change is one atomic batch, so the database holds no half-applied write;
    /// only the writer's working state may be half updated. Each part that derives from the
    /// database is loaded again, as an open loads it: the pressure, table rewrite and archive
    /// states, and the session-local eviction and expiry cursors.
    fn revalidate(&self) -> Result<(), Error> {
        *self.pressure.borrow_mut() = pressure::State::load(&self.db)?;
        *self.recompression.borrow_mut() = recompression::State::load(&self.db)?;
        if let Some(state) = &self.archive {
            let reloaded = archive::prepare_open(&self.db, self.config.archive.as_ref())?
                .finish(&self.db)?
                .ok_or_else(|| {
                    Error::new("STORAGE_FAILURE", "archive state missing on re-validation")
                })?;
            *state.borrow_mut() = reloaded;
        }
        *self.eviction.borrow_mut() = eviction::Cursor::default();
        *self.expiry.borrow_mut() = expiry::Cursor::default();
        self.reclaiming.set(false);
        Ok(())
    }

    fn payload_chunk(&self, digest: &str) -> Result<Vec<u8>, Error> {
        Ok(self.payload_chunk_view(digest, None)?.to_vec())
    }

    fn payload_chunk_view(
        &self,
        digest: &str,
        remaining: Option<&mut u64>,
    ) -> Result<rocksdb::DBPinnableSlice<'_>, Error> {
        let cf = self
            .db
            .cf_handle("payload")
            .ok_or_else(|| Error::new("STORAGE_FAILURE", "payload family missing"))?;
        let bytes = self
            .db
            .get_pinned_cf(cf, digest)?
            .ok_or_else(|| Error::new("STORAGE_FAILURE", "referenced payload missing"))?;
        if bytes.is_empty() || bytes.len() > CHUNK {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "invalid native payload chunk size",
            ));
        }
        if let Some(remaining) = remaining {
            *remaining = remaining.checked_sub(bytes.len() as u64).ok_or_else(|| {
                Error::new(
                    "RESOURCE_LIMIT",
                    "payload verification exceeds operation admission",
                )
            })?;
        }
        if hex::encode(blake3::hash(&bytes).as_bytes()) != digest {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "payload size or digest mismatch",
            ));
        }
        Ok(bytes)
    }
    /// Keep the proposed pin catalog within one retirement pass's byte and visit
    /// budgets. Expired rows count until expiry deletes them. Release never
    /// passes through this admission check.
    fn admit_pins(
        &self,
        pins: usize,
        members: usize,
        current_pins: usize,
        current_members: usize,
    ) -> Result<(), Error> {
        let limits = self.retirement.limits;
        let charge = eviction::pin_capture_charge(pins, members);
        if pins > limits.scan_budget || charge > limits.max_pin_catalog_bytes {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                format!(
                    "pin catalog admission allows {} charged bytes and {} row visits. The proposal charges {charge} bytes and {pins} rows, and the store holds {current_pins} rows with {current_members} members. Release pins or wait for expiry.",
                    limits.max_pin_catalog_bytes, limits.scan_budget
                ),
            ));
        }
        Ok(())
    }

    fn commit_pin(&self, key: &str, arguments: Value, pin: &Pin, now: u64) -> Result<(), Error> {
        let receipt: Value = Object::new()
            .with("arguments", arguments)
            .with(
                "expires_at",
                now.checked_add(RETRY_WINDOW)
                    .ok_or_else(|| Error::new("INVALID_ARGUMENT", "retry deadline overflow"))?
                    .to_string(),
            )
            .with("receipt", pin.encode())
            .into();
        let mut batch = WriteBatch::default();
        put(&mut batch, &pin.id, pin);
        batch.put(key, json::write_compact(&receipt));
        self.commit(batch)
    }

    fn commit(&self, batch: WriteBatch) -> Result<(), Error> {
        self.apply(batch, None, None).map_err(Error::from)
    }

    fn get<T: Catalog>(&self, key: &str) -> Result<T, Error> {
        let mut remaining = usize::MAX;
        self.get_limited(key, &mut remaining)
    }

    fn get_limited<T: Catalog>(&self, key: &str, remaining: &mut usize) -> Result<T, Error> {
        self.get_admitted(key, |bytes| Self::charge_catalog_shape(remaining, bytes))
    }

    /// Decode one pinned catalog value only after the caller's admission succeeds.
    fn get_admitted<T: Catalog>(
        &self,
        key: &str,
        admit: impl FnOnce(&[u8]) -> Result<(), Error>,
    ) -> Result<T, Error> {
        self.read_catalog(key, |bytes| {
            admit(bytes)?;
            T::decode(&parse(bytes)?)?.stored(self)
        })
    }

    fn read_catalog<T>(
        &self,
        key: &str,
        read: impl FnOnce(&[u8]) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let bytes = self
            .db
            .get_pinned(key)?
            .ok_or_else(|| Error::new("NOT_FOUND", format!("unknown evidence {key}")))?;
        read(&bytes)
    }

    fn charge_catalog(remaining: &mut usize, bytes: usize) -> Result<(), Error> {
        *remaining = remaining
            .checked_sub(bytes.saturating_mul(64))
            .ok_or_else(|| {
                Error::new(
                    "RESOURCE_LIMIT",
                    "catalog capture exceeds operation admission",
                )
            })?;
        Ok(())
    }

    /// Reserve native tree construction, typed decoding and retirement encoding
    /// before any owned tree is built. Native events borrow the encoded input.
    /// Aggregate query capture retains its separate opaque-row admission law.
    fn charge_catalog_shape(remaining: &mut usize, bytes: &[u8]) -> Result<(), Error> {
        let refusal = || {
            Error::new(
                "RESOURCE_LIMIT",
                "catalog capture exceeds operation admission",
            )
        };
        // Eight copies of encoded bytes cover decoded strings/numbers, typed
        // clones and re-encoding. Per-event charge covers Value/member/vector
        // and uniqueness-set scaffolding, including simultaneous parse/decode
        // owners. The fixed allowance covers the bounded native reader stack.
        let strings = bytes
            .len()
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(8192))
            .ok_or_else(refusal)?;
        let mut available = remaining.checked_sub(strings).ok_or_else(refusal)?;
        let mut reader = json::Reader::from_slice(bytes, CATALOG_LIMITS)?;
        loop {
            match reader.next_event()? {
                json::Event::End => break,
                json::Event::EndObject { .. } | json::Event::EndArray { .. } => {}
                _ => available = available.checked_sub(1024).ok_or_else(refusal)?,
            }
        }
        *remaining = available;
        Ok(())
    }

    fn time_record(
        &self,
        key: &[u8],
        value: &[u8],
        remaining: &mut usize,
    ) -> Result<Record, Error> {
        time_record(&store_counters::Reader::db(&self.db), key, value, remaining)
    }

    fn retry(&self, key: &str, now: u64) -> Result<Option<Value>, Error> {
        self.retry_admitted(key, now, None)
    }

    fn retry_admitted(
        &self,
        key: &str,
        now: u64,
        remaining: Option<&mut usize>,
    ) -> Result<Option<Value>, Error> {
        let Some(bytes) = self.db.get_pinned(key)? else {
            return Ok(None);
        };
        if let Some(remaining) = remaining {
            Self::charge_catalog_shape(remaining, &bytes)?;
        }
        let value = parse(&bytes)?;
        Ok((integer(&value, "expires_at")? > now).then_some(value))
    }

    fn optional_catalog_value(
        &self,
        key: &str,
        remaining: &mut usize,
    ) -> Result<Option<Value>, Error> {
        self.db
            .get_pinned(key)?
            .map(|bytes| {
                Self::charge_catalog_shape(remaining, &bytes)?;
                parse(&bytes)
            })
            .transpose()
    }

    fn release_batch(&self, id: &str, batch: &mut WriteBatch) -> Result<(), Error> {
        if !id.starts_with("pin:") {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "release requires stable pin ID",
            ));
        }
        let _: Pin = self.get(id)?;
        batch.delete(id);
        Ok(())
    }

    fn catalog<'a, T: EvidenceCatalog + 'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = Result<T, Error>> + 'a {
        self.db
            .prefix_iterator(prefix)
            .take_while(move |entry| match entry {
                Ok((key, _)) => key.starts_with(prefix.as_bytes()),
                Err(_) => true,
            })
            .map(|entry| {
                let (key, bytes) = entry?;
                self.decode_evidence(&key, &bytes)
            })
    }

    fn decode_evidence<T: EvidenceCatalog>(&self, key: &[u8], bytes: &[u8]) -> Result<T, Error> {
        decode_evidence_entry::<T>(key, bytes)?.stored(self)
    }

    fn count_prefix(&self, prefix: &str) -> Result<u64, Error> {
        let mut total = 0;
        for row in self.db.prefix_iterator(prefix) {
            if !row?.0.starts_with(prefix.as_bytes()) {
                break;
            }
            total += 1;
        }
        Ok(total)
    }

    fn protected(&self, now: u64) -> Result<BTreeSet<String>, Error> {
        self.protected_matching(now, |_| true, || Ok(()), None, None)
    }

    fn protected_matching<R>(
        &self,
        now: u64,
        include: impl Fn(&str) -> bool,
        admit: impl FnMut() -> Result<R, Error>,
        maximum: Option<usize>,
        remaining: Option<&mut usize>,
    ) -> Result<BTreeSet<String>, Error> {
        self.capture_pins(now, include, admit, maximum, remaining, None)
    }

    /// Capture live pin members, optionally collecting the keys of expired pin rows
    /// and the earliest live deadline so expiry can delete and schedule them.
    fn capture_pins<R>(
        &self,
        now: u64,
        include: impl Fn(&str) -> bool,
        mut admit: impl FnMut() -> Result<R, Error>,
        maximum: Option<usize>,
        mut remaining: Option<&mut usize>,
        mut sweep: Option<&mut expiry::PinSweep>,
    ) -> Result<BTreeSet<String>, Error> {
        let mut protected = BTreeSet::new();
        for entry in self.db.prefix_iterator("pin:") {
            let (key, bytes) = entry?;
            if !key.starts_with(b"pin:") {
                break;
            }
            // Admission is charged for each pin row read, never for the probe that ends
            // the range.
            let _admission = admit()?;
            if maximum.is_some_and(|maximum| bytes.len() > maximum) {
                return Err(Error::new(
                    "RESOURCE_LIMIT",
                    "pin catalog entry exceeds operation admission",
                ));
            }
            if let Some(remaining) = remaining.as_deref_mut() {
                Self::charge_catalog_shape(remaining, &bytes)?;
            }
            let pin: Pin = self.decode_evidence(&key, &bytes)?;
            if pin.expires_at > now {
                if let Some(sweep) = sweep.as_deref_mut() {
                    sweep.live(pin.expires_at);
                }
                protected.extend(pin.members.into_iter().filter(|member| include(member)));
            } else if let Some(sweep) = sweep.as_deref_mut() {
                sweep.expired.push(key);
            }
        }
        Ok(protected)
    }

    fn live_record(&self, record: &Record, now: u64, protected: &BTreeSet<String>) -> bool {
        live_record(record, now, protected)
    }

    fn live_artifact(&self, artifact: &Artifact, now: u64, protected: &BTreeSet<String>) -> bool {
        Self::artifact_eligible(
            &artifact.id,
            artifact.evicted,
            artifact.expires_at,
            now,
            protected,
        )
    }

    fn artifact_eligible(
        id: &str,
        evicted: bool,
        expires_at: u64,
        now: u64,
        protected: &BTreeSet<String>,
    ) -> bool {
        !evicted && (now < expires_at || protected.contains(id))
    }

    fn physical_bytes(&self) -> Result<u64, Error> {
        Ok(self.linked_physical_bytes()?.saturating_add(
            self.query_staging
                .load(std::sync::atomic::Ordering::Relaxed),
        ))
    }

    fn linked_physical_bytes(&self) -> Result<u64, Error> {
        linked_physical_bytes(&self.db)
    }
}

/// The bytes the store occupies: every file under the database directory except
/// the ones RocksDB no longer references. Obsolete table and blob files and
/// write-ahead logs normally vanish as soon as they become obsolete; while RocksDB
/// holds them they must not count against the disk budget, or the store would
/// refuse writes and evict evidence. Table and blob files therefore count at most
/// the bytes every family's versions still reference, and logs below the oldest
/// one recovery needs do not count.
pub(super) fn linked_physical_bytes(db: &DB) -> Result<u64, Error> {
    /// RocksDB deletes obsolete WAL and SST files while the walk runs. A file
    /// removed between listing and inspection no longer occupies space, so it
    /// counts as zero; only a missing database directory is a failure.
    fn entries(path: &Path, root: &Path) -> Result<Vec<(std::ffi::OsString, u64)>, Error> {
        let listing = match std::fs::read_dir(path) {
            Ok(listing) => listing,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && path != root => {
                return Ok(Vec::new());
            }
            Err(error) => {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    format!("{}: {error}", path.display()),
                ));
            }
        };
        let mut sizes = Vec::new();
        for entry in listing {
            let entry = entry.map_err(|e| Error::new("STORAGE_FAILURE", e.to_string()))?;
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        format!("{}: {error}", entry.path().display()),
                    ));
                }
            };
            let bytes = if metadata.is_dir() {
                total(&entries(&entry.path(), root)?)?
            } else {
                metadata.len()
            };
            sizes.push((entry.file_name(), bytes));
        }
        Ok(sizes)
    }
    fn total(sizes: &[(std::ffi::OsString, u64)]) -> Result<u64, Error> {
        sizes.iter().try_fold(0_u64, |sum, (_, bytes)| {
            sum.checked_add(*bytes)
                .ok_or_else(|| Error::new("STORAGE_FAILURE", "disk accounting overflow"))
        })
    }
    let property = |family: &rocksdb::ColumnFamily, name: &str| {
        db.property_int_value_cf(family, name)?.ok_or_else(|| {
            Error::new(
                "STORAGE_FAILURE",
                format!("RocksDB reports no {name} property"),
            )
        })
    };
    let mut referenced = 0_u64;
    // Every family the database has: a family it lacks holds no table to count.
    for family in FAMILIES.iter().filter_map(|name| db.cf_handle(name)) {
        for name in [
            "rocksdb.total-sst-files-size",
            "rocksdb.total-blob-file-size",
        ] {
            referenced = referenced.saturating_add(property(family, name)?);
        }
    }
    let oldest_log = db
        .property_int_value("rocksdb.min-log-number-to-keep")?
        .ok_or_else(|| {
            Error::new(
                "STORAGE_FAILURE",
                "RocksDB reports no rocksdb.min-log-number-to-keep property",
            )
        })?;
    let mut tables = 0_u64;
    let mut other = Vec::new();
    for (name, bytes) in entries(db.path(), db.path())? {
        let text = name.to_string_lossy();
        if text.ends_with(".sst") || text.ends_with(".blob") {
            tables = tables.saturating_add(bytes);
        } else if !text
            .strip_suffix(".log")
            .and_then(|number| number.parse::<u64>().ok())
            .is_some_and(|number| number < oldest_log)
        {
            // Everything but an obsolete write-ahead log, which recovery no longer reads.
            other.push((name, bytes));
        }
    }
    total(&other)?
        .checked_add(tables.min(referenced))
        .ok_or_else(|| Error::new("STORAGE_FAILURE", "disk accounting overflow"))
}

/// Every column family. Flushes and native maintenance checks cover all of them:
/// a log file is released only after every family with data in it flushes.
pub(super) const FAMILIES: [&str; 3] = ["default", "payload", rdf_index::REVERSE_FAMILY];

pub(super) fn family_handles(db: &DB) -> Result<Vec<&rocksdb::ColumnFamily>, Error> {
    FAMILIES
        .iter()
        .map(|name| {
            db.cf_handle(name)
                .ok_or_else(|| Error::new("STORAGE_FAILURE", format!("{name} family missing")))
        })
        .collect()
}

/// Whether any key starts with `prefix`.
fn any_key(db: &DB, prefix: &[u8]) -> Result<bool, Error> {
    match db.prefix_iterator(prefix).next() {
        Some(row) => Ok(row?.0.starts_with(prefix)),
        None => Ok(false),
    }
}

fn put<T: Catalog>(batch: &mut WriteBatch, key: &str, value: &T) {
    batch.put(key, json::write_compact(&value.encode()));
}

/// Whether this build opens a store at `format`; any other identity needs a migration.
fn is_known_format(format: &[u8]) -> bool {
    format == FORMAT
        || format == consumption::FORMAT
        || format == watch_registry::FORMAT
        || format == handoff::FORMAT
        || format == consumption::TAIL_FORMAT
        || format == pressure::FORMAT
        || format == pressure::WATCH_FORMAT
        || format == receiver_stream::FORMAT
        || format == receiver_stream::WATCH_FORMAT
        || format == manifest_retire::FORMAT
        || format == manifest_retire::WATCH_FORMAT
        || recordless::legacy_format(format).is_some()
}

impl Store {
    /// Actual single-writer database location, for excluding it from intake roots.
    pub fn data_path(&self) -> Result<std::path::PathBuf, Error> {
        Ok(self.lock()?.db.path().to_path_buf())
    }

    /// Open a single-writer RocksDB store with an explicit disk budget and the default
    /// [`OpenOptions`].
    pub fn open(path: impl AsRef<Path>, config: Config) -> Result<Self, Error> {
        Self::open_with(path, config, OpenOptions::default())
    }

    /// Open a single-writer RocksDB store with the construction choices in `options`.
    ///
    /// # Errors
    /// The same errors as [`Store::open`].
    pub fn open_with(
        path: impl AsRef<Path>,
        config: Config,
        options: OpenOptions,
    ) -> Result<Self, Error> {
        Self::open_store(path.as_ref(), config, None, options)
    }

    /// Reopen the expected persistent store after the previous session has closed.
    /// Both the database and its column families must already exist.
    ///
    /// # Errors
    /// `NOT_FOUND` means the path holds no RocksDB database. `STORE_MISMATCH` means its
    /// persisted identity differs. A matching store must pass the ordinary open checks.
    pub fn reopen(
        path: impl AsRef<Path>,
        config: Config,
        expected_store_id: &str,
    ) -> Result<Self, Error> {
        Self::reopen_with(path, config, expected_store_id, OpenOptions::default())
    }

    /// Reopen the expected persistent store with the construction choices in `options`.
    ///
    /// # Errors
    /// The same errors as [`Store::reopen`].
    pub fn reopen_with(
        path: impl AsRef<Path>,
        config: Config,
        expected_store_id: &str,
        options: OpenOptions,
    ) -> Result<Self, Error> {
        Self::open_store(path.as_ref(), config, Some(expected_store_id), options)
    }

    fn open_store(
        path: &Path,
        config: Config,
        expected_store_id: Option<&str>,
        open: OpenOptions,
    ) -> Result<Self, Error> {
        let mut timer = OpenTimer::start();
        config.validate()?;
        // The Rust binding creates the directory before the native open even when both
        // native creation options are off. A missing store should not create that directory.
        let exists = path.join("CURRENT").try_exists().map_err(|error| {
            Error::new(
                "STORAGE_FAILURE",
                format!("cannot inspect the database at {}: {error}", path.display()),
            )
        })?;
        let expected = expected_store_id.or(open.expected_store.as_deref());
        if let Some(expected) = expected
            && !exists
        {
            return Err(Error::new(
                "NOT_FOUND",
                format!("store {expected} is unavailable at {}", path.display()),
            ));
        }
        let space = space::SpaceFloor::with_source(
            path,
            config.min_free_bytes,
            Arc::clone(&open.free_space),
        );
        let open_files = open_files::OpenFiles::from_process()?;
        let options = table_options::database(open_files.max_open_files, !exists)?;
        let mut descriptors = table_options::descriptors();
        if exists && expected_store_id.is_none() {
            let present = DB::list_cf(&options, path)?;
            descriptors.retain(|family| present.iter().any(|name| name == family.name()));
        }
        let mut db = DB::open_cf_descriptors(&options, path, descriptors)?;
        timer.lap("rocksdb");
        let format = writer_format::read(&db)?;
        let persisted_id = if expected.is_some() || format.as_deref().is_some_and(is_known_format) {
            db.get("store_id")?
        } else {
            None
        };
        if let Some(expected) = expected
            && persisted_id.as_deref() != Some(expected.as_bytes())
        {
            let found = persisted_id
                .as_deref()
                .map_or_else(|| "no store identity".into(), String::from_utf8_lossy);
            return Err(Error::new(
                "STORE_MISMATCH",
                format!(
                    "expected store {expected} at {}, found {found}",
                    path.display()
                ),
            ));
        }
        source_time::validate_log_fence(&db)?;
        let fingerprint = hex::encode(&config.text_analyzer.fingerprint());
        let rdf_fingerprint = rdf_index::profile_identity()?;
        let id = match format {
            Some(format) if is_known_format(&format) => {
                if recordless::requires_watch_registry(&format)
                    != db.get("watch_registry")?.is_some()
                {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        "store format and durable watch registry disagree; restore the original catalog and its writer fence",
                    ));
                }
                let id = persisted_id
                    .ok_or_else(|| Error::new("STORAGE_FAILURE", "store identity missing"))?;
                String::from_utf8(id).map_err(|e| Error::new("STORAGE_FAILURE", e.to_string()))?
            }
            Some(_) => {
                return Err(Error::new(
                    "UNSUPPORTED",
                    "unsupported store format; migration required",
                ));
            }
            None => {
                if expected_store_id.is_some() {
                    return Err(Error::new(
                        "STORAGE_FAILURE",
                        "restore the original catalog to recover the missing store writer format",
                    ));
                }
                if db.iterator(IteratorMode::Start).next().is_some() {
                    return Err(Error::new("STORAGE_FAILURE", "nonempty unversioned store"));
                }
                let id = random_id("store")?;
                let mut batch = WriteBatch::default();
                batch.put("store_format", b"sparrow.store/5");
                batch.put("store_id", &id);
                batch.put("text_analyzer", &fingerprint);
                batch.put("rdf_profile", &rdf_fingerprint);
                // A new store writes every table under the current options.
                batch.put(recompression::PROFILE_KEY, table_options::PROFILE);
                batch.put("rdf:term-count", 0_u64.to_be_bytes());
                batch.put("rdf:max-encoded", 0_u64.to_be_bytes());
                batch.put("rdf:next", 0_u64.to_be_bytes());
                if let Some(role) = config.instance_role {
                    batch.put(instance_role::KEY, role.as_str());
                }
                let mut write = WriteOptions::default();
                write.set_sync(true);
                db.write_opt(batch, &write)?;
                id
            }
        };
        let role = instance_role::resolve(&db, config.instance_role)?;
        match db.get("text_analyzer")? {
            Some(stored) if stored != fingerprint.as_bytes() => {
                return Err(Error::new(
                    "UNSUPPORTED",
                    "text analyzer identity changed; explicit index migration required",
                ));
            }
            Some(_) => {}
            None => {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    "store text analyzer identity missing; inspect or restore the catalog",
                ));
            }
        }
        let terms = rdf_index::required_counter(&db, "rdf:term-count")?;
        let maximum = rdf_index::required_counter(&db, "rdf:max-encoded")?;
        let next = rdf_index::required_counter(&db, "rdf:next")?;
        if maximum > 65536 || (terms > 0 && maximum == 0) || next < terms {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "RDF read control counters inconsistent",
            ));
        }
        let advance_rdf_profile = match db.get("rdf_profile")? {
            Some(stored) if stored == rdf_fingerprint.as_bytes() => false,
            Some(stored) if rdf_index::previous_profile_advances(&db, &stored)? => true,
            Some(_) => {
                return Err(Error::new(
                    "UNSUPPORTED",
                    "RDF profile changed; explicit projection/index migration required",
                ));
            }
            None => {
                return Err(Error::new(
                    "STORAGE_FAILURE",
                    "store RDF profile identity missing",
                ));
            }
        };
        let archive = archive::prepare_open(&db, config.archive.as_ref())?;
        timer.lap("identity");
        rdf_index::validate_record_manifests(&db)?;
        timer.lap("record_manifests");
        // The same open handle owns the store throughout validation and upgrades.
        for name in FAMILIES {
            if db.cf_handle(name).is_none() {
                db.create_cf(name, &table_options::family(name))?;
            }
        }
        rdf_index::upgrade_reverse(&db, config.disk_budget, config.maintenance_reserve)?;
        recordless::upgrade(&db)?;
        diagnostic::fence_format(&db)?;
        tail_ranges::upgrade(&db)?;
        artifact_rdf::upgrade(&db, config.disk_budget, config.maintenance_reserve)?;
        provenance_rdf::upgrade(&db, config.disk_budget, config.maintenance_reserve)?;
        tracing_rdf::upgrade(&db, config.disk_budget, config.maintenance_reserve)?;
        timer.lap("upgrades");
        // Schema 69's backfills and a stale source-context cache's rebuild run online, one
        // page per maintenance admission.
        migration::fence(&db)?;
        let retry_gc = writer_format::retry_watermark(&db)?;
        timer.lap("migration_fence");
        let archive = archive.finish(&db)?;
        if advance_rdf_profile {
            // After the upgrades and fences, so their refusals leave the profile unchanged; the
            // synchronization below makes it durable.
            db.put("rdf_profile", &rdf_fingerprint)?;
        }
        timer.lap("archive");
        // Recovered buffered writes are certified only after a real synchronization.
        durability::sync_wal(open.wal.as_ref(), &db)?;
        timer.lap("wal_sync");
        let durability = writer_queue::Observed::new(durability::State::new(
            random_id("session")?,
            db.latest_sequence_number(),
        ));
        manifest_retire::features(&db)?;
        let pressure = writer_queue::Observed::new(pressure::State::load(&db)?);
        let recompression = writer_queue::Observed::new(recompression::State::load(&db)?);
        timer.lap("state");
        let db = Arc::new(db);
        let query_staging = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (pin_reads, artifact_reads, source_reads, record_reads, sparql_reads) = (
            pin_read::Reads::default(),
            artifact_read::Reads::default(),
            source_read::Reads::default(),
            record_read::Reads::default(),
            rdf_view::pages::Reads::default(),
        );
        let retention_waker = Arc::new(Mutex::new(None));
        let forced = forced_compaction::Forced::new(Arc::clone(&retention_waker));
        let pressure_request_waker = Arc::new(Mutex::new(None));
        let import_ledger = Arc::new(import::ImportLedger::new(open.retirement));
        let staging = Arc::new(staging_refusal::StagingLedger::default());
        let mut store = Self {
            id: Arc::from(id.as_str()),
            role,
            segments: None,
            segment_floor_ms: 0,
            open_files,
            space: space.clone(),
            unlocked: Arc::new(Unlocked {
                db: Arc::clone(&db),
                config: config.clone(),
                query_staging: Arc::clone(&query_staging),
                writers: writer_queue::WriterQueue::default(),
                migration_failures: migration::Failures::default(),
                durability: durability.published(),
                pressure: pressure.published(),
                recompression: recompression.published(),
                source_builds: Mutex::default(),
                artifact_builds: Mutex::default(),
                account_builds: Mutex::default(),
                retention_waker,
                import_slot_waker: Mutex::new(None),
                import_reclaim_waker: Mutex::new(None),
                pressure_request_waker: Arc::clone(&pressure_request_waker),
                forced: Arc::clone(&forced),
                stream_evidence: stream_evidence::Ledger::default(),
                source_time_evidence: stream_evidence::Ledger::default(),
                tail_evidence: tail_evidence::Ledger::default(),
                import_ledger: Arc::clone(&import_ledger),
                staging: Arc::clone(&staging),
                writer_recoveries: std::sync::atomic::AtomicU64::new(0),
            }),
            inner: Arc::new(Mutex::new(Writer {
                retry_gc_clock: std::cell::Cell::new(retry_gc),
                db,
                id,
                config,
                space,
                forced,
                pressure_request_waker,
                reclaiming: std::cell::Cell::new(false),
                durability,
                pressure,
                eviction: std::cell::RefCell::new(eviction::Cursor::default()),
                expiry: std::cell::RefCell::new(expiry::Cursor::default()),
                recompression,
                archive: archive.map(std::cell::RefCell::new),
                query_staging,
                retirement: open.retirement,
                wal: Arc::clone(&open.wal),
                import_ledger,
                staging,
                unrecorded: std::cell::RefCell::new(Vec::new()),
                source_time_full: std::cell::Cell::new(false),
                #[cfg(feature = "test-support")]
                registry_walks: std::cell::Cell::new(0),
            })),
            lease_ledgers: Arc::new([
                pin_reads.ledger(),
                artifact_reads.ledger(),
                source_reads.ledger(),
                record_reads.ledger(),
                sparql_reads.ledger(),
            ]),
            pin_reads: Arc::new(Mutex::new(pin_reads)),
            rdf_read: Arc::default(),
            artifact_reads: Arc::new(Mutex::new(artifact_reads)),
            source_reads: Arc::new(Mutex::new(source_reads)),
            record_reads: Arc::new(Mutex::new(record_reads)),
            sparql_reads: Arc::new(Mutex::new(sparql_reads)),
            open_phases: Arc::new([]),
            archive_halvings: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            archive_cap: Arc::new(Mutex::new(None)),
        };
        let writer = store.lock()?;
        tail::registry(&writer)?;
        drop(writer);
        timer.lap("registries");
        store.open_phases = timer.phases.into();
        Ok(store)
    }

    /// Cancel the listing builds and the read for a retention account, and wait until their
    /// threads have released their handles on this store. A build that reads segments ends after
    /// the segment it is reading. Call once
    /// admission is closed: until then a new listing can start another build. A store whose
    /// segment store must close at its own drop needs this first, because each build holds a
    /// handle of its own.
    pub fn end_listing_builds(&self) {
        catalog_lease::lock_whole(&self.unlocked.source_builds).cancel_and_wait();
        catalog_lease::lock_whole(&self.unlocked.artifact_builds).cancel_and_wait();
        catalog_lease::lock_whole(&self.unlocked.account_builds).cancel_and_wait();
    }

    /// Close a drained session and return the buffered occurrence identities to check after
    /// replay. Call after dropping all external store clones and ending admitted work.
    /// Blocks until detached listing builds and forced compaction release their native handles.
    #[must_use]
    pub fn close_for_reopen(self) -> Vec<String> {
        self.end_listing_builds();
        self.unlocked.forced.wait_finished();
        self.pending_durability_occurrences()
    }

    /// Return the bounded identities awaiting a durability proof in this session.
    /// Use after draining admitted work when reporting an unverified terminal stop.
    #[must_use]
    pub fn pending_durability_occurrences(&self) -> Vec<String> {
        // Closing a stopped session observes pending writes without recovering a poisoned
        // writer or attempting another durability proof.
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .durability
            .borrow()
            .pending_occurrences()
    }

    /// Wall time of each phase of the open that produced this store, in order. A stale
    /// source-context cache is reset inside `migration_fence` and rebuilt online afterwards.
    #[must_use]
    pub fn open_phases(&self) -> &[OpenPhase] {
        &self.open_phases
    }

    /// Return the immutable identity validated at open, without waiting for a writer.
    pub fn store_id(&self) -> Result<String, Error> {
        Ok(self.id.to_string())
    }

    /// The instance role fixed at creation, `None` for a store with no role row.
    #[must_use]
    pub fn instance_role(&self) -> Option<instance_role::InstanceRole> {
        self.role
    }

    /// Open the segment store in `dir`. Once it is open, every intake of this instance
    /// appends to it instead of the database.
    ///
    /// # Errors
    /// Fails when a segment store is already open and when the directory cannot be opened
    /// as a segment store.
    pub fn open_segment_store(
        &mut self,
        dir: &std::path::Path,
        config: crate::segment::StoreConfig,
    ) -> Result<(), Error> {
        if self.segments.is_some() {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "a segment store is already open on this instance",
            ));
        }
        let store =
            crate::segment::SegmentStore::open(dir, config, Arc::new(crate::segment::SystemClock))?;
        let role = self
            .role
            .map_or("unspecified", instance_role::InstanceRole::as_str);
        store.adopt_identity(&self.id, role)?;
        self.segments = Some(Arc::new(store));
        Ok(())
    }

    /// Set the receipt time, in Unix milliseconds, before which segment records were retired
    /// to the archive. A segment search that does not read the archive reports a request that
    /// starts before it as having an unsearched gap. Zero, the default, states that nothing was retired.
    pub fn set_segment_retention_floor(&mut self, floor_ms: u64) {
        self.segment_floor_ms = floor_ms;
    }

    /// The segment store this instance appends to, if one is open.
    #[must_use]
    pub fn segment_store(&self) -> Option<&Arc<crate::segment::SegmentStore>> {
        self.segments.as_ref()
    }

    /// The records of one segment whose ordinals lie in `first..end`, read from the segment
    /// store this instance holds.
    ///
    /// # Errors
    /// Fails with `INVALID_ARGUMENT` when no segment store is open on this instance, and with
    /// the segment store's error when the segment cannot be read.
    pub fn segment_records(
        &self,
        sequence: crate::segment::SegmentSequence,
        first: u64,
        end: u64,
    ) -> Result<Vec<(crate::segment::Ordinal, Vec<u8>)>, Error> {
        let segments = self.segments.as_ref().ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "no segment store is open on this instance",
            )
        })?;
        segments.records_between(sequence, first, end)
    }

    /// Accept one request into the segment store. Except for a tail batch, no database
    /// row is read or written and the writer lock is not taken. The receipt returns once the flush that
    /// holds the records is written to the operating system; the sync thread makes it
    /// durable on its own interval, shared across requests. The artifact names the
    /// segment, the receipt time and the ordinals the records received; it has no
    /// record identities because no record row exists. The last batch of a producer instance that is
    /// sent again is answered with the receipt of its first acceptance and is not appended; any other
    /// retry appends the records again (at-least-once). The receiver positions of the origin are not
    /// kept.
    ///
    /// A tail batch is the one exception: its checkpoint is a single shared database row
    /// that the existing reader and replay check use, so the batch is appended first and
    /// the checkpoint is committed after the append. A batch the checkpoint would refuse
    /// is refused before anything is appended. A crash between the append and the commit
    /// leaves the checkpoint behind the segment, and the retry appends the records again.
    ///
    /// # Errors
    /// `INVALID_ARGUMENT` for a tail batch that is not an exact complete prefix, `CONFLICT`
    /// when the checkpoint refuses the batch or when the sequence range of the last batch of a
    /// producer instance comes again with other bytes, `RESOURCE_LIMIT` for a request over the
    /// inline bound or a record over the record bound, a retryable `RESOURCE_LIMIT` when
    /// the segment store's queue stays full, and the segment store's other errors.
    fn ingest_segment(
        &self,
        request: SegmentRequest<'_>,
        origin: ingest::Origin<'_>,
        intake: Option<intake::Intake>,
        now: u64,
    ) -> Result<Artifact, Error> {
        let SegmentRequest {
            request_id,
            source,
            format,
            bytes,
        } = request;
        if bytes.len() > SEGMENT_INLINE_BYTES {
            return Err(batch_bound(
                origin,
                "inline ingestion carries at most 64 MiB on an instance with a segment store",
            ));
        }
        if let Some(input) = origin.tail()
            && (input.offset.checked_add(bytes.len() as u64) != Some(input.end)
                || (!input.complete && bytes.last() != Some(&b'\n')))
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "tail checkpoint requires an exact complete byte prefix",
            ));
        }
        let ends: Vec<usize> = origin.layout().map_or_else(
            || record_ends(format, bytes, true).collect(),
            |layout| layout.ends.clone(),
        );
        let tail = origin.tail();
        if let Some(input) = tail {
            // Read-only: a batch the checkpoint refuses is refused before it is appended.
            let writer = self.lock()?;
            tail::prepare(&writer, source, format, input, ends.len(), now)?;
        }
        let records = ends.len();
        let identity = crate::segment::receipts::Identity {
            request_id: request_id.to_owned(),
            attempt: attempt_of(&origin),
            digest: *blake3::hash(bytes).as_bytes(),
        };
        let receipt = self.append_records(source, format, bytes, ends, identity)?;
        if let Some(input) = tail {
            self.commit_tail_checkpoint(source, format, input, records, bytes.len(), now)?;
        }
        Ok(Artifact {
            buffered: None,
            id: random_id("artifact")?,
            source: source.to_owned(),
            format: format.to_owned(),
            received_at: receipt.as_ref().map_or(now, |r| r.received_at_ms),
            expires_at: now.checked_add(RETENTION_MS).ok_or_else(|| {
                Error::new(
                    "INVALID_ARGUMENT",
                    "acceptance timestamp overflows retention deadline",
                )
            })?,
            byte_length: bytes.len() as u64,
            payload_id: format!("blake3:{}", hex::encode(blake3::hash(bytes).as_bytes())),
            record_ids: Vec::new(),
            intake,
            segment_receipt: receipt,
            chunks: Vec::new(),
            evicted: false,
        })
    }

    /// Advance the tail checkpoint after the batch is appended: one database batch holding
    /// the registry row, or the in-memory row of a generation the registry has no room for.
    fn commit_tail_checkpoint(
        &self,
        source: &str,
        format: &str,
        input: tail::Append<'_>,
        records: usize,
        bytes: usize,
        now: u64,
    ) -> Result<(), Error> {
        let writer = self.lock()?;
        let prepared = tail::prepare(&writer, source, format, input, records, now)?;
        if let Some(encoded) = prepared.encoded {
            let mut batch = WriteBatch::default();
            batch.put(tail::KEY, encoded);
            writer.admit_import_batch(&batch)?;
            // Buffered: the row reaches the WAL without a sync and becomes durable on the
            // buffered flush interval. A crash before that flush leaves the stored checkpoint at
            // its last durable row, so the file is read again from there and some records are
            // stored a second time. A restart does not report that duplicate.
            let pending = random_id("tail-checkpoint")?;
            writer
                .apply(batch, Some(&pending), None)
                .map_err(Error::from)?;
        }
        if let Some(row) = prepared.unrecorded {
            self.unlocked.tail_evidence.published(
                &row.declaration.watch,
                &row.declaration.path,
                records as u64,
                bytes as u64,
            );
            writer.keep_unrecorded(row);
        }
        Ok(())
    }

    /// Append one accepted request to the segment store, split into the records `ends`
    /// marks. Without a segment store, nothing is appended and no receipt is returned.
    fn append_records(
        &self,
        source: &str,
        format: &str,
        bytes: &[u8],
        ends: Vec<usize>,
        identity: crate::segment::receipts::Identity,
    ) -> Result<Option<crate::segment::AppendReceipt>, Error> {
        let Some(segments) = &self.segments else {
            return Ok(None);
        };
        let format = format.parse::<crate::format::Format>().map_err(|_| {
            Error::new(
                "INVALID_ARGUMENT",
                "the format is not one the store accepts",
            )
        })?;
        let source = crate::segment::SegmentSource::new(source)?;
        let times = self.segment_source_times(source.as_str(), format, bytes, &ends)?;
        let batch = crate::segment::StoreBatch::new(source, format, bytes.to_vec(), ends)
            .with_source_times(times)
            .with_identity(identity);
        Ok(Some(segments.appender().append(vec![batch])?))
    }

    /// The identity of the time profile bound to `source`, if any, read from a snapshot.
    fn segment_time_profile_id(&self, source: &str) -> Result<Option<String>, Error> {
        let snapshot = self.unlocked.db.snapshot();
        Ok(
            source_time::time_profile(&store_counters::Reader::snapshot(&snapshot), source)?
                .map(|profile| profile.id),
        )
    }

    /// The source time of each record of an acceptance, in Unix nanoseconds, as the source's
    /// bound time profile reads it from the record as it arrives. A record with no time, or a
    /// source with no profile, has [`NO_SOURCE_TIME_NS`](crate::NO_SOURCE_TIME_NS). The
    /// profile is read from a snapshot, so no writer lock is taken.
    fn segment_source_times(
        &self,
        source: &str,
        format: crate::format::Format,
        bytes: &[u8],
        ends: &[usize],
    ) -> Result<Vec<i64>, Error> {
        let snapshot = self.unlocked.db.snapshot();
        let profile =
            source_time::time_profile(&store_counters::Reader::snapshot(&snapshot), source)?;
        let Some(profile) = profile else {
            return Ok(vec![crate::NO_SOURCE_TIME_NS; ends.len()]);
        };
        let json = if profile.log_capture.is_none()
            && matches!(
                format,
                crate::format::Format::Jsonl | crate::format::Format::Json
            ) {
            Some(crate::projection::json_profile()?)
        } else {
            None
        };
        let name = format.to_string();
        let mut start = 0;
        ends.iter()
            .map(|&end| {
                let record = &bytes[start..end];
                start = end;
                let length = record.len() as u64;
                let facts = json
                    .as_ref()
                    .map(|json| {
                        crate::projection::json_facts(Some(record), length, "segment", json)
                            .map(|(facts, _)| facts)
                    })
                    .transpose()?;
                let time = source_time::capture(
                    Some(&profile),
                    facts.as_ref(),
                    (name.as_str(), Some(record)),
                    0,
                    length,
                )?;
                Ok(time
                    .millis()
                    .and_then(|millis| i64::try_from(millis).ok()?.checked_mul(1_000_000))
                    .unwrap_or(crate::NO_SOURCE_TIME_NS))
            })
            .collect()
    }

    /// The descriptor limit at open and the table cache bound derived from it.
    #[must_use]
    pub fn open_files(&self) -> open_files::OpenFiles {
        self.open_files
    }

    /// The free-space floor every write checks, readable without the writer lock.
    #[must_use]
    pub fn space_floor(&self) -> &space::SpaceFloor {
        &self.space
    }

    /// Take the writer lock as a writer: while it waits, migration pages defer to it.
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Writer>, Error> {
        let arrival = self.unlocked.writers.arrive()?;
        let writer = self.lock_uncounted();
        drop(arrival);
        writer
    }

    /// Take the writer lock for one page of a long background read that takes it again and
    /// again (the archive's selection batches and record reads). The mutex is not fair, so a
    /// page that asks again at once can win it back from a writer already waiting, page after
    /// page; it first defers to waiting writers, as a migration page does, and does not
    /// register as one.
    fn lock_page(&self) -> Result<std::sync::MutexGuard<'_, Writer>, Error> {
        self.unlocked.writers.defer_page();
        let started = std::time::Instant::now();
        let guard = self.lock_uncounted()?;
        let waited = started.elapsed();
        if waited >= std::time::Duration::from_secs(1) {
            tracing::warn!(
                waited_ms = waited.as_millis() as u64,
                "background page waited on the writer lock past 1 s"
            );
        }
        Ok(guard)
    }

    /// Take the writer lock without registering as a waiting writer: migration pages,
    /// which defer to registered writers before they ask. A lock a panicked writer poisoned
    /// is recovered here (see [`Writer::revalidate`]).
    fn lock_uncounted(&self) -> Result<std::sync::MutexGuard<'_, Writer>, Error> {
        let poisoned = match self.inner.lock() {
            Ok(writer) => return Ok(writer),
            Err(poisoned) => poisoned,
        };
        let writer = poisoned.into_inner();
        writer.durability.borrow().check()?;
        self.recover_unlatched_writer(&writer)?;
        Ok(writer)
    }

    /// Recover a poisoned writer that has no known durability failure. Its ledger may lack a
    /// write that reached the WAL before the panic, so synchronize before clearing poison.
    fn recover_unlatched_writer(&self, writer: &Writer) -> Result<(), Error> {
        writer
            .revalidate()
            .and_then(|()| writer.synchronize())
            .map_err(|error| writer_unrecovered(&error))?;
        self.note_writer_recovered();
        Ok(())
    }

    fn note_writer_recovered(&self) {
        self.inner.clear_poison();
        self.unlocked
            .writer_recoveries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Recover unlatched poison before reporting observed state. While a durability latch
    /// stands, diagnostics use their snapshots and published values until maintenance proves it.
    pub(crate) fn recover_poisoned(&self) -> Result<(), Error> {
        if self.inner.is_poisoned()
            && self.durability_failure().is_none()
            && let Err(poisoned) = self.inner.lock()
        {
            let writer = poisoned.into_inner();
            if writer.durability.borrow().check().is_ok() {
                self.recover_unlatched_writer(&writer)?;
            }
        }
        Ok(())
    }

    /// Times the writer lock was recovered after a writer panicked while holding it.
    pub(crate) fn writer_recoveries(&self) -> u64 {
        self.unlocked
            .writer_recoveries
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Durably ingest one bounded complete artifact, preserving every original byte.
    /// JSONL and log formats create records including their original line delimiters.
    /// A stable request identity returns its original receipt on retry.
    pub fn ingest(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        bytes: &[u8],
        now: u64,
    ) -> Result<Artifact, Error> {
        self.ingest_with_durability(
            request_id,
            source,
            format,
            bytes,
            None,
            now,
            durability::Durability::Durable,
        )
    }

    /// Accept a complete atomic artifact at an explicit WAL boundary with optional intake.
    #[expect(
        clippy::too_many_arguments,
        reason = "the ingest request, its intake provenance and its WAL boundary"
    )]
    pub fn ingest_with_durability(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        bytes: &[u8],
        intake: Option<intake::Intake>,
        now: u64,
        mode: durability::Durability,
    ) -> Result<Artifact, Error> {
        self.ingest_input(
            request_id,
            source,
            format,
            bytes,
            ingest::Origin::Ordinary,
            intake,
            now,
            mode,
        )
    }

    /// Accept a batch on the daemon's event route using [`Store::ingest_producer`] semantics with
    /// the source's `/event_time` (Unix milliseconds) mapping bound on first use. A full source
    /// registry never refuses the batch (#227): it is stored with unknown time (`no_profile`),
    /// and the records without a mapping are counted per source in
    /// [`Store::source_time_evidence_loss`].
    #[expect(
        clippy::too_many_arguments,
        reason = "the event batch, its intake provenance and its WAL boundary"
    )]
    pub fn ingest_events(
        &self,
        request_id: &str,
        source: &str,
        bytes: &[u8],
        producer: &producer_stream::ProducerBatch,
        intake: Option<intake::Intake>,
        now: u64,
        mode: durability::Durability,
    ) -> Result<Artifact, Error> {
        self.ingest_events_before(request_id, source, bytes, producer, intake, now, mode, None)
    }

    /// Server-clock upper bound on first submission, strictly inside receipt retention.
    #[must_use]
    pub fn sealed_event_deadline(now: u64) -> u64 {
        now.saturating_add(RETRY_WINDOW / 2)
    }

    /// Accept an exact retry, or publish for the first time only within the sealed deadline.
    #[expect(
        clippy::too_many_arguments,
        reason = "event provenance, WAL boundary and immutable retry deadline"
    )]
    pub fn ingest_events_before(
        &self,
        request_id: &str,
        source: &str,
        bytes: &[u8],
        producer: &producer_stream::ProducerBatch,
        intake: Option<intake::Intake>,
        now: u64,
        mode: durability::Durability,
        deadline: Option<u64>,
    ) -> Result<Artifact, Error> {
        producer.validate()?;
        self.ingest_input(
            request_id,
            source,
            "jsonl",
            bytes,
            ingest::Origin::Event(producer, deadline),
            intake,
            now,
            mode,
        )
    }

    /// Accept typed events, producer positions and optional intake in one WAL batch.
    #[expect(
        clippy::too_many_arguments,
        reason = "the event batch, its intake provenance and its WAL boundary"
    )]
    pub fn ingest_producer(
        &self,
        request_id: &str,
        source: &str,
        bytes: &[u8],
        producer: &producer_stream::ProducerBatch,
        intake: Option<intake::Intake>,
        now: u64,
        mode: durability::Durability,
    ) -> Result<Artifact, Error> {
        producer.validate()?;
        self.ingest_input(
            request_id,
            source,
            "jsonl",
            bytes,
            ingest::Origin::Producer(producer),
            intake,
            now,
            mode,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one shared artifact publication path with optional producer provenance"
    )]
    fn ingest_input(
        &self,
        request_id: &str,
        source: &str,
        format: &str,
        bytes: &[u8],
        origin: ingest::Origin<'_>,
        intake: Option<intake::Intake>,
        now: u64,
        mode: durability::Durability,
    ) -> Result<Artifact, Error> {
        validate_ingest_labels(request_id, source, format)?;
        if request_id.starts_with("consume:") {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "consumption requests require the durable staged import path",
            ));
        }
        if request_id.starts_with(consumption::SET_PREFIX) && intake.is_some() {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                consumption::SET_INTAKE_REFUSAL,
            ));
        }
        if self.segments.is_some() {
            if origin.tail().is_some() && mode != durability::Durability::Durable {
                return Err(Error::new(
                    "INVALID_ARGUMENT",
                    "tail checkpoint requires durable publication",
                ));
            }
            let request = SegmentRequest {
                request_id,
                source,
                format,
                bytes,
            };
            return self.ingest_segment(request, origin, intake, now);
        }
        let writer = self.lock()?;
        if bytes.len() > INLINE_ARTIFACT_BYTES {
            return Err(batch_bound(
                origin,
                "inline ingestion carries at most 16 MiB; stage a larger artifact through import_begin",
            ));
        }
        if let Some(input) = origin.tail()
            && (input.offset.checked_add(bytes.len() as u64) != Some(input.end)
                || (!input.complete && bytes.last() != Some(&b'\n'))
                || mode != durability::Durability::Durable)
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "tail checkpoint requires an exact complete byte prefix and durable publication",
            ));
        }
        let payload_id = format!("blake3:{}", hex::encode(blake3::hash(bytes).as_bytes()));
        if let Some(receipt) = writer.accepted_ingest(
            request_id,
            source,
            format,
            bytes.len() as u64,
            &payload_id,
            origin,
            intake.as_ref(),
            now,
        )? {
            return writer.receipt(receipt, mode);
        }
        if let ingest::Origin::Event(_, Some(deadline)) = origin {
            if now.max(writer.retry_gc_clock.get().unwrap_or(0)) >= deadline
                || deadline > Self::sealed_event_deadline(now)
            {
                return Err(Error::new(
                    "UNCERTAIN_DELIVERY",
                    "no exact retained event receipt at the sealed submission deadline",
                ));
            }
            if writer.retry_gc_clock.get().is_none() {
                writer_format::activate_sealed(&writer.db)?;
                writer.retry_gc_clock.set(Some(0));
            }
        }
        if writer.db.get(import::import_id(request_id))?.is_some() {
            return Err(Error::new(
                "CONFLICT",
                "request has a staged import; resume it through import_start",
            ));
        }
        if intake.is_some() {
            intake::fence(&writer)?;
        }
        // Refusals that depend only on the input come before the mapping bind: a batch that is
        // refused must not leave a mapping row behind that spends one of the 1024 slots.
        let ends: Vec<usize> = origin.layout().map_or_else(
            || record_ends(format, bytes, true).collect(),
            |layout| layout.ends.clone(),
        );
        let record_count = ends.len();
        let producer = origin.producer();
        if producer.is_some_and(|input| input.sequences.len() != record_count) {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "producer sequence count differs from normalized record count",
            ));
        }
        if record_count > writer.config.max_records {
            return Err(batch_bound(
                origin,
                format!(
                    "artifact exceeds the configured max_records of {}",
                    writer.config.max_records
                ),
            ));
        }
        let mut source_time_profile = writer.time_profile(source)?;
        let mut source_time_lost = false;
        if origin.maps_event_time() {
            // Binds an absent mapping, checks an existing one (a different mapping conflicts).
            // A full registry never refuses the log (#227): the records carry unknown time.
            let wanted = source_time::SourceTimeProfile::new(
                source,
                "/event_time",
                source_time::TimeRepresentation::UnixMillis,
            )?;
            source_time_profile = writer.bind_time_profile(wanted)?;
            source_time_lost = source_time_profile.is_none();
        }
        let diagnostic_profile = writer.diagnostic_profile(source)?;
        let expires_at = now.checked_add(RETENTION_MS).ok_or_else(|| {
            Error::new(
                "INVALID_ARGUMENT",
                "acceptance timestamp overflows retention deadline",
            )
        })?;
        let stream_id = producer
            .map(|input| {
                input.validate()?;
                Ok::<_, Error>(input.stream_id(source))
            })
            .transpose()?;
        let receivers = origin
            .receiver()
            .map(|input| {
                if format != "syslog" || mode != durability::Durability::Durable {
                    return Err(Error::new(
                        "INVALID_ARGUMENT",
                        "receiver observation requires durably published syslog packets",
                    ));
                }
                (0..record_count)
                    .map(|_| input.next_position(source))
                    .collect::<Result<Vec<_>, Error>>()
            })
            .transpose()?;
        let mut tail_checkpoint = origin
            .tail()
            .map(|input| tail::prepare(&writer, source, format, input, record_count, now))
            .transpose()?;
        let id = random_id("artifact")?;
        let mut prepared = ingest::RecordBatch::new(&writer)?;
        let mut records = Vec::new();
        let mut start = 0;
        for (ordinal, end) in ends.iter().copied().enumerate() {
            let record = prepared.record(ingest::RecordInput {
                id: random_id("record")?,
                artifact_id: &id,
                source,
                format,
                byte_start: start as u64,
                payload: ingest::RecordPayload::Buffered(&bytes[start..end]),
                received_at: now,
                expires_at,
                source_time_profile: &source_time_profile,
                diagnostic_profile: diagnostic_profile.as_ref(),
                producer: producer.zip(stream_id.as_ref()).map(|(input, stream_id)| {
                    producer_stream::ProducerPosition {
                        stream_id: stream_id.clone(),
                        sequence: input.sequences[ordinal],
                    }
                }),
                receiver: receivers.as_ref().map(|all| all[ordinal].clone()),
                tail: tail_checkpoint
                    .as_ref()
                    .map(|checkpoint| tail::TailPosition {
                        generation_id: checkpoint.id.clone(),
                        declaration: checkpoint.declaration.clone(),
                        source_start: checkpoint.offset + start as u64,
                        source_end: checkpoint.offset + end as u64,
                    }),
                intake,
            })?;
            put(&mut prepared.batch, &record.id, &record);
            prepared.batch.put(
                format!("time:{now:020}:{}", record.id),
                record.id.as_bytes(),
            );
            records.push(record.id);
            start = end;
        }
        let artifact = Artifact {
            buffered: None,
            id,
            source: source.to_owned(),
            format: format.to_owned(),
            received_at: now,
            expires_at,
            byte_length: bytes.len() as u64,
            payload_id,
            record_ids: records,
            intake,
            segment_receipt: None,
            chunks: Vec::new(),
            evicted: false,
        };
        let (mut batch, artifact, estimate) = prepared.finish_artifact(artifact)?;
        put(&mut batch, &artifact.id, &artifact);
        recordless::publish(&mut batch, &artifact)?;
        writer.ingest_receipt(&mut batch, request_id, &artifact, origin, now)?;
        if let Some(encoded) = tail_checkpoint
            .as_mut()
            .and_then(|checkpoint| checkpoint.encoded.take())
        {
            batch.put(tail::KEY, encoded);
        }
        check_atomic_batch(origin, batch.size_in_bytes())?;
        writer
            .apply(
                batch,
                (mode == durability::Durability::Buffered).then_some(artifact.id.as_str()),
                Some(estimate),
            )
            .map_err(|refusal| {
                // `apply` admits the larger of this estimate and the joined batch (source
                // context and authority metadata included). A write over the whole data
                // allowance can never fit, so a producer is told so and does not retry.
                match refusal {
                    pressure::WriteRefusal::Ceiling { .. } => {
                        batch_bound(origin, Error::from(refusal).message)
                    }
                    pressure::WriteRefusal::Other(error) => error,
                }
            })?;
        if let Some(row) = tail_checkpoint.and_then(|checkpoint| checkpoint.unrecorded) {
            self.unlocked.tail_evidence.published(
                &row.declaration.watch,
                &row.declaration.path,
                record_count as u64,
                bytes.len() as u64,
            );
            writer.keep_unrecorded(row);
        }
        if source_time_lost {
            self.unlocked.source_time_evidence.record(
                stream_evidence::LostStreamKind::SourceTime,
                source,
                "",
                record_count as u64,
            );
        }
        writer.receipt(artifact, mode)
    }

    /// Stream evidence lost since the store opened, per stream and bounded; it takes no
    /// writer lock. No producer or receiver registry exists, so nothing is recorded.
    #[must_use]
    pub fn stream_evidence_loss(&self) -> stream_evidence::StreamEvidenceLoss {
        self.unlocked.stream_evidence.report()
    }

    /// Records stored with unknown time because the source mapping registry was full, per
    /// source and bounded, since the store opened; it takes no writer lock (#227).
    #[must_use]
    pub fn source_time_evidence_loss(&self) -> stream_evidence::StreamEvidenceLoss {
        self.unlocked.source_time_evidence.report()
    }

    /// Dev-only: how many times a source registry admission walked its rows this session.
    #[cfg(feature = "test-support")]
    pub fn registry_walks(&self) -> Result<u64, Error> {
        Ok(self.lock()?.registry_walks.get())
    }

    /// Files tailed without a stored checkpoint and finished registry rows retired for room
    /// since the store opened, bounded; it takes no writer lock (#224).
    #[must_use]
    pub fn tail_registry_evidence(&self) -> tail_evidence::TailRegistryEvidence {
        self.unlocked.tail_evidence.report()
    }

    /// Read artifact metadata, including known expired or evicted artifacts.
    pub fn artifact(&self, id: &str) -> Result<Artifact, Error> {
        if !id.starts_with("artifact:") {
            return Err(Error::new("INVALID_ARGUMENT", "wrong evidence kind"));
        }
        let writer = self.lock()?;
        writer.receipt(writer.get(id)?, durability::Durability::Buffered)
    }

    /// Read record metadata, including minimal parent provenance.
    pub fn record(&self, id: &str) -> Result<Record, Error> {
        if !id.starts_with("record:") {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "record metadata requires a record: identity",
            ));
        }
        let writer = self.lock()?;
        let record = writer.get(id)?;
        writer.validate_event_record(&record)?;
        Ok(record)
    }

    /// Capture currently eligible record membership at an explicit server instant.
    pub fn records(&self, now: u64) -> Result<Vec<Record>, Error> {
        let writer = self.lock()?;
        let protected = writer.protected(now)?;
        writer
            .catalog::<Record>("record:")
            .filter(|row| match row {
                Ok(record) => writer.live_record(record, now, &protected),
                Err(_) => true,
            })
            .collect()
    }

    /// Query persistent native JSON facts in a bounded temporal catalog scan.
    /// The serialized writer gives one eligible membership instant for the read.
    pub fn json_query(
        &self,
        scope: &crate::QueryScope,
        query: &crate::JsonQuery,
        now: u64,
    ) -> Result<Value, Error> {
        self.json_query_stage(scope, query, now, None)
    }

    fn json_query_stage(
        &self,
        scope: &crate::QueryScope,
        query: &crate::JsonQuery,
        now: u64,
        mut stage: Option<&mut record_spool::Builder>,
    ) -> Result<Value, Error> {
        let capture = stage.is_some();
        if let Some(stage) = stage.as_deref() {
            stage.checkpoint()?;
        }
        let row_limit = if capture {
            record_read::disk_capture_items(None, scope.scan_budget)
        } else {
            scope.limit
        };
        scope.validate()?;
        let predicate = query.predicate()?;
        predicate.validate()?;
        let writer = self.lock()?;
        let protected = writer.protected(now)?;
        let mut visited = 0_usize;
        let mut eligible = 0_u64;
        let mut failed = 0_u64;
        let mut not_applicable = 0_u64;
        let mut decoding_failures = 0_u64;
        let mut diagnostics = diagnostic::DiagnosticCoverage::default();
        let mut limit = None;
        let mut rows = Vec::new();
        let mut keys = BTreeMap::<(String, String), (u64, u64, String)>::new();
        let mut key_bytes = 0_usize;
        let mut value_visits = 0_usize;
        let mut response_bytes = 0_usize;
        let mut matched_values = 0_usize;
        let captured = writer.query_candidates(scope, now, &protected)?;
        if let Some(stage) = stage.as_deref_mut() {
            stage.scope = Some(captured.scope);
        }
        for record in captured.records {
            if let Some(stage) = stage.as_deref() {
                stage.checkpoint()?;
            }
            let record = record?;
            if record.received_at >= scope.received_before {
                break;
            }
            if visited >= scope.scan_budget {
                limit = Some((
                    "record_visit_budget",
                    scope.scan_budget,
                    "narrow source/time/evidence scope or raise scan_budget (at most 100000)",
                ));
                break;
            }
            visited += 1;
            if !writer.live_record(&record, now, &protected)
                || !scope.matches_source(&record.source)
                || !writer.matches_diagnostic_scope(
                    scope,
                    &record,
                    &mut diagnostics,
                    scope.require_complete_index,
                )?
            {
                continue;
            }
            eligible += 1;
            if record.projection_id.is_empty() {
                not_applicable += 1;
                continue;
            }
            let bytes = writer
                .db
                .get_pinned(&record.projection_id)?
                .ok_or_else(|| Error::new("STORAGE_FAILURE", "live record projection missing"))?;
            let facts = parse(&bytes)?;
            if read_field::<String>(&facts, "state")? != "complete" {
                failed += 1;
                if scope.require_complete_index {
                    return Err(Error::new(
                        "EVIDENCE_INCOMPLETE",
                        "selected JSON projection unavailable",
                    ));
                }
                continue;
            }
            decoding_failures += integer(&facts, "decoding_failures")?;
            let values = field(&facts, "values")?.as_array().ok_or_else(|| {
                Error::new("STORAGE_FAILURE", "projection values must be an array")
            })?;
            for fact in values {
                if let Some(stage) = stage.as_deref() {
                    stage.checkpoint()?;
                }
                if value_visits == scope.scan_budget {
                    limit = Some((
                        "json_occurrence_budget",
                        scope.scan_budget,
                        "narrow source/time/evidence scope or raise scan_budget (at most 100000)",
                    ));
                    break;
                }
                value_visits += 1;
                if !predicate.matches(fact)? {
                    continue;
                }
                let path: String = read_field(fact, "path")?;
                let kind: String = read_field(fact, "kind")?;
                match query {
                    crate::JsonQuery::Keys { .. } => {
                        if !keys.contains_key(&(path.clone(), kind.clone())) {
                            key_bytes = key_bytes
                                .saturating_add(path.len() + kind.len() + record.id.len() + 256);
                            if (capture && keys.len() >= row_limit)
                                || key_bytes > catalog_lease::SCAN_BYTES
                            {
                                return Err(Error::new(
                                    "RESOURCE_LIMIT",
                                    "key capture exceeds admission; narrow scope",
                                ));
                            }
                        }
                        let entry = keys.entry((path, kind)).or_default();
                        entry.0 += 1;
                        if entry.2 != record.id {
                            entry.1 += 1;
                            entry.2.clone_from(&record.id);
                        }
                    }
                    crate::JsonQuery::Values { .. } => {
                        if matched_values == row_limit {
                            limit = Some((
                                "result_item_budget",
                                row_limit,
                                "narrow source/time/evidence scope",
                            ));
                            break;
                        }
                        let row = Value::from(
                            Object::new()
                                .with("record_id", record.id.clone())
                                .with("artifact_id", record.artifact_id.clone())
                                .with("source", record.source.clone())
                                .with("received_at", crate::format_instant(record.received_at)?)
                                .with(
                                    "source_start",
                                    (record.byte_start + integer(fact, "start")?).to_string(),
                                )
                                .with(
                                    "source_end",
                                    (record.byte_start + integer(fact, "end")?).to_string(),
                                )
                                .with("value", fact.clone()),
                        );
                        if let Some(stage) = stage.as_deref_mut() {
                            stage.push(&row, None)?;
                            matched_values += 1;
                            continue;
                        }
                        response_bytes =
                            response_bytes.saturating_add(json::write_compact(fact).len() + 2048);
                        if response_bytes > catalog_lease::CAPTURE_BYTES {
                            limit = Some((
                                "response_byte_budget",
                                catalog_lease::CAPTURE_BYTES,
                                "narrow source/time/evidence scope",
                            ));
                            break;
                        }
                        rows.push(row);
                        matched_values += 1;
                    }
                }
            }
            if limit.is_some() {
                break;
            }
        }
        if let Some((reason, ceiling, action)) = limit.filter(|_| capture) {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                format!("JSON capture exhausted {reason}={ceiling}; {action}; no page published"),
            ));
        }
        let mut limited = limit.is_some();
        if matches!(query, crate::JsonQuery::Keys { .. }) {
            limited |= keys.len() > row_limit;
            for row in
                keys.into_iter()
                    .take(row_limit)
                    .map(|((path, kind), (occurrences, records, _))| {
                        Value::from(
                            Object::new()
                                .with("path", path)
                                .with("kind", kind)
                                .with("occurrences", occurrences.to_string())
                                .with("records", records.to_string()),
                        )
                    })
            {
                if let Some(stage) = stage.as_deref_mut() {
                    stage.push(&row, None)?;
                } else {
                    rows.push(row);
                }
            }
        }
        Ok(Object::new()
            .with("rows", Value::array(rows))
            .with("store_id", writer.id.clone())
            .with("membership_at", crate::format_instant(now)?)
            .with("time_basis", "received_at")
            .with("execution", if limited { "limited" } else { "complete" })
            .with(
                "certainty",
                if !diagnostics.complete(limited) || failed > 0 || decoding_failures > 0 {
                    "incomplete"
                } else {
                    "exact"
                },
            )
            .with(
                "coverage",
                diagnostics.encode(
                    visited as u64,
                    eligible,
                    [failed, not_applicable, decoding_failures],
                    limited,
                ),
            )
            .into())
    }

    /// Return active pin collections at an explicit UTC instant.
    pub fn pins(&self, now: u64) -> Result<Vec<Pin>, Error> {
        self.lock()?
            .catalog::<Pin>("pin:")
            .filter(|row| match row {
                Ok(pin) => pin.expires_at > now,
                Err(_) => true,
            })
            .collect()
    }

    /// Return complete artifacts eligible for exact-byte retrieval at this instant.
    pub fn artifacts(&self, now: u64) -> Result<Vec<Artifact>, Error> {
        let writer = self.lock()?;
        let protected = writer.protected(now)?;
        writer
            .catalog::<Artifact>("artifact:")
            .filter(|row| match row {
                Ok(artifact) => writer.live_artifact(artifact, now, &protected),
                Err(_) => true,
            })
            .map(|artifact| writer.receipt(artifact?, durability::Durability::Buffered))
            .collect::<Result<Vec<_>, _>>()
    }

    /// Read an exact bounded range of artifact, record, or complete retained file bytes.
    pub fn bytes(&self, id: &str, offset: u64, length: usize, now: u64) -> Result<Vec<u8>, Error> {
        if length > BYTE_READ_BYTES {
            return Err(Error::input_bound("byte reads are bounded to 1 MiB"));
        }
        if id.starts_with("segment:") {
            return self.segment_bytes(id, offset, length);
        }
        let writer = self.lock()?;
        if id.starts_with("file-generation:") {
            return tail_ranges::bytes(&writer, id, offset, length, now);
        }
        let protected = writer.protected(now)?;
        if id.starts_with("artifact:") {
            let artifact: Artifact = writer.get(id)?;
            if !writer.live_artifact(&artifact, now, &protected) {
                return Err(Error::new(
                    "EVIDENCE_UNAVAILABLE",
                    "complete artifact expired or was evicted",
                ));
            }
            in_range(offset, length, artifact.byte_length)?;
            if artifact.record_ids.len() <= 1 {
                return record_bytes(&writer, artifact.chunks, offset, length);
            }
            return artifact_bytes(
                &writer,
                &artifact.record_ids,
                offset,
                length,
                now,
                &protected,
            );
        }
        if !id.starts_with("record:") {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "bytes target must be an artifact or record",
            ));
        }
        let record: Record = writer.get(id)?;
        if !writer.live_record(&record, now, &protected) {
            return Err(Error::new(
                "EVIDENCE_UNAVAILABLE",
                "record expired or was evicted",
            ));
        }
        in_range(offset, length, record.byte_end - record.byte_start)?;
        record_bytes(&writer, record.chunks, offset, length)
    }

    /// Create or extend a collection atomically; every target must be live.
    pub fn pin(
        &self,
        request_id: &str,
        name: &str,
        targets: &[String],
        days: u64,
        now: u64,
    ) -> Result<Pin, Error> {
        if request_id.is_empty()
            || request_id.len() > 128
            || name.is_empty()
            || name.len() > 128
            || name.chars().any(char::is_control)
            || targets.is_empty()
            || days == 0
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "pin requires bounded request/name, concrete targets, and positive integer days",
            ));
        }
        let deadline = pin_deadline(days, now)?;
        let writer = self.lock()?;
        let retry_key = format!("request:pin:{request_id}");
        let targets: BTreeSet<_> = targets.iter().cloned().collect();
        let arguments: Value = Object::new()
            .with("name", name)
            .with("targets", targets.iter().cloned().collect::<Vec<_>>())
            .with("days", days.to_string())
            .into();
        if targets.len() > writer.config.max_pin_members {
            return Err(Error::input_bound(format!(
                "pin input exceeds the configured max_pin_members of {}",
                writer.config.max_pin_members
            )));
        }
        if let Some(previous) = writer.retry(&retry_key, now)? {
            if field(&previous, "arguments")? != &arguments {
                return Err(Error::new(
                    "CONFLICT",
                    "pin request_id reused with different arguments",
                ));
            }
            return Pin::decode(field(&previous, "receipt")?);
        }
        let protected = writer.protected(now)?;
        for target in &targets {
            let live = if target.starts_with("artifact:") {
                writer.live_artifact(&writer.get::<Artifact>(target)?, now, &protected)
            } else if target.starts_with("record:") {
                writer.live_record(&writer.get::<Record>(target)?, now, &protected)
            } else {
                return Err(Error::new(
                    "INVALID_ARGUMENT",
                    "pin target must be artifact or record",
                ));
            };
            if !live {
                return Err(Error::new(
                    "EVIDENCE_UNAVAILABLE",
                    "pin cannot resurrect expired or evicted evidence",
                ));
            }
        }
        let (found, pins, members) = writer.catalog::<Pin>("pin:").try_fold(
            (None, 0_usize, 0_usize),
            |(found, pins, members), pin| -> Result<_, Error> {
                let pin = pin?;
                let total = members + pin.members.len();
                let found =
                    found.or_else(|| (pin.name == name && pin.expires_at > now).then_some(pin));
                Ok((found, pins + 1, total))
            },
        )?;
        let extended = found.is_some();
        let mut pin = match found {
            Some(pin) => pin,
            None => Pin {
                id: random_id("pin")?,
                name: name.to_owned(),
                expires_at: deadline,
                revision: 0,
                members: BTreeSet::new(),
            },
        };
        let before = pin.members.len();
        pin.members.extend(targets);
        if pin.members.len() > writer.config.max_pin_members {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                "pin exceeds direct membership limit",
            ));
        }
        writer.admit_pins(
            pins + usize::from(!extended),
            members - before + pin.members.len(),
            pins,
            members,
        )?;
        pin.extend(deadline)?;
        writer.commit_pin(&retry_key, arguments, &pin, now)?;
        self.wake_retention();
        Ok(pin)
    }

    /// Durably extend a stable active collection without changing its members.
    /// An identical retry returns its original receipt even after release/expiry.
    pub fn renew_pin(
        &self,
        request_id: &str,
        id: &str,
        days: u64,
        expected_revision: Option<u64>,
        now: u64,
    ) -> Result<Pin, Error> {
        if request_id.is_empty()
            || request_id.len() > 128
            || !id.starts_with("pin:")
            || id.len() <= 4
            || id.len() > 128
        {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "renewal requires bounded request_id and stable pin ID",
            ));
        }
        let deadline = pin_deadline(days, now)?;
        let writer = self.lock()?;
        let key = format!("request:renew:{request_id}");
        let arguments: Value = Object::new()
            .with("pin_id", id)
            .with("days", days.to_string())
            .with(
                "expected_revision",
                expected_revision
                    .map(|value| Value::from(value.to_string()))
                    .unwrap_or(Value::Null),
            )
            .into();
        if let Some(previous) = writer.retry(&key, now)? {
            if field(&previous, "arguments")? != &arguments {
                return Err(Error::new(
                    "CONFLICT",
                    "renewal request_id reused with different arguments",
                ));
            }
            return Pin::decode(field(&previous, "receipt")?);
        }
        let mut pin = writer.get::<Pin>(id).map_err(|error| {
            if error.code == "NOT_FOUND" {
                Error::new("PIN_NOT_ACTIVE", "pin is unknown, released, or reclaimed")
            } else {
                error
            }
        })?;
        if pin.id != id {
            return Err(Error::new(
                "STORAGE_FAILURE",
                "pin catalog identity does not match its key",
            ));
        }
        if pin.expires_at <= now {
            return Err(Error::new(
                "PIN_NOT_ACTIVE",
                "expired collection cannot be renewed",
            ));
        }
        if expected_revision.is_some_and(|revision| revision != pin.revision) {
            return Err(Error::new(
                "CONFLICT",
                "pin revision does not match expected_revision",
            ));
        }
        if pin.members.len() > writer.config.max_pin_members {
            return Err(Error::new(
                "RESOURCE_LIMIT",
                "pin exceeds current direct membership limit",
            ));
        }
        pin.extend(deadline)?;
        writer.commit_pin(&key, arguments, &pin, now)?;
        self.wake_retention();
        Ok(pin)
    }

    /// Remove only this stable collection's protection; other pins remain active.
    pub fn release(&self, id: &str) -> Result<(), Error> {
        let writer = self.lock()?;
        let mut batch = WriteBatch::default();
        writer.release_batch(id, &mut batch)?;
        writer.commit(batch)?;
        self.wake_retention();
        Ok(())
    }

    /// Durably release a pin with a bounded stable retry receipt.
    pub fn release_retry(&self, request_id: &str, id: &str, now: u64) -> Result<Value, Error> {
        if request_id.is_empty() || request_id.len() > 128 {
            return Err(Error::new(
                "INVALID_ARGUMENT",
                "release requires a bounded nonempty request_id",
            ));
        }
        let writer = self.lock()?;
        let key = format!("request:release:{request_id}");
        if let Some(previous) = writer.retry(&key, now)? {
            if read_field::<String>(&previous, "pin_id")? != id {
                return Err(Error::new(
                    "CONFLICT",
                    "release request_id reused with a different pin",
                ));
            }
            return Ok(field(&previous, "receipt")?.clone());
        }
        let receipt: Value = Object::new()
            .with("request_id", request_id)
            .with("pin_id", id)
            .with("released_at", crate::format_instant(now)?)
            .with("durability", "durable")
            .into();
        let saved: Value = Object::new()
            .with("pin_id", id)
            .with("receipt", receipt.clone())
            .with(
                "expires_at",
                now.checked_add(RETRY_WINDOW)
                    .ok_or_else(|| Error::new("INVALID_ARGUMENT", "retry deadline overflow"))?
                    .to_string(),
            )
            .into();
        let mut batch = WriteBatch::default();
        writer.release_batch(id, &mut batch)?;
        batch.put(key, json::write_compact(&saved));
        writer.commit(batch)?;
        self.wake_retention();
        Ok(receipt)
    }

    /// Synchronize accepted writes and flush every column family.
    pub fn flush(&self) -> Result<(), Error> {
        let writer = self.lock()?;
        writer.synchronize()?;
        writer.db.flush_cfs_opt(
            &family_handles(&writer.db)?,
            &rocksdb::FlushOptions::default(),
        )?;
        Ok(())
    }

    /// Tell RocksDB to abort its background flushes and compactions, for the daemon's
    /// teardown only. It returns at once; dropping the last `Store` handle then waits for the
    /// aborted jobs, which stop at their next key and leave their inputs live. Call it after
    /// the final [`Store::flush`] and after the intake and maintenance workers have joined:
    /// the flush makes the write-ahead log durable and writes the memtables as table files, so
    /// nothing acknowledged depends on a background job. Reads still work afterwards. RocksDB
    /// schedules no further flush or compaction, so a later write lands in the write-ahead log
    /// or, once its memtables fill and writes stall, fails with a shutdown error.
    pub fn cancel_background_work(&self) {
        self.unlocked.db.cancel_all_background_work(false);
    }

    /// The largest inline ingest request this instance's route accepts: one segment record on an
    /// instance with a segment store, and `INLINE_ARTIFACT_BYTES` otherwise.
    fn inline_bytes(&self) -> usize {
        if self.segments.is_some() {
            SEGMENT_INLINE_BYTES
        } else {
            INLINE_ARTIFACT_BYTES
        }
    }

    /// Read constant-size store and admission properties without scanning evidence or
    /// taking the writer lock. Does not measure physical bytes or count records, pins,
    /// references or projections.
    pub fn properties(&self) -> Result<Value, Error> {
        Ok(store_properties(
            self.unlocked.db.get("store_format")?,
            &self.id,
            &self.unlocked.config,
            &self.unlocked.import_ledger,
            &self.unlocked.staging,
            self.archive_halvings(),
            self.inline_bytes(),
        )?
        .into())
    }

    /// Install the callback told of every RDF staging refusal as it happens (#340). It runs
    /// on the refused writer, so it must not block. A second observer is refused.
    pub fn observe_staging_refusals(&self, observer: StagingObserver) -> Result<(), Error> {
        if self.unlocked.staging.observe(observer) {
            Ok(())
        } else {
            Err(Error::new(
                "INVALID_ARGUMENT",
                "a staging refusal observer is already installed",
            ))
        }
    }

    /// Install, or with `None` remove, the callback that wakes the retention duty. The
    /// callback runs on the thread that released a pin, committed a pin or committed an
    /// archive segment, so it must not block.
    pub fn set_retention_waker(&self, waker: Option<RetentionWaker>) {
        if let Ok(mut slot) = self.unlocked.retention_waker.lock() {
            *slot = waker;
        }
    }

    /// Install, or with `None` remove, the callback run when a reclamation commit deletes an
    /// import journal and so frees one of its slots. It runs on the reclaiming thread, so it
    /// must not block.
    pub fn set_import_slot_waker(&self, waker: Option<RetentionWaker>) {
        if let Ok(mut slot) = self.unlocked.import_slot_waker.lock() {
            *slot = waker;
        }
    }

    /// Install, or with `None` remove, the callback run when an explicit import cancel has
    /// committed, so the reclamation duty runs at once for the ended lease. It runs on the
    /// cancelling thread after the writer lock is released, so it must not block. An import
    /// whose lease merely expires has no event; the duty's interval observes that.
    pub fn set_import_reclaim_waker(&self, waker: Option<RetentionWaker>) {
        if let Ok(mut slot) = self.unlocked.import_reclaim_waker.lock() {
            *slot = waker;
        }
    }

    /// Install, or with `None` remove, the callback run when a refused write requests a
    /// pressure pass (the state moves from ready to requested). It runs on the writing
    /// thread under the writer lock, so it must not block.
    pub fn set_pressure_request_waker(&self, waker: Option<RetentionWaker>) {
        if let Ok(mut slot) = self.unlocked.pressure_request_waker.lock() {
            *slot = waker;
        }
    }

    fn wake_import_reclaim(&self) {
        let waker = self
            .unlocked
            .import_reclaim_waker
            .lock()
            .ok()
            .and_then(|slot| slot.clone());
        if let Some(waker) = waker {
            waker();
        }
    }

    fn wake_import_slot(&self) {
        let waker = self
            .unlocked
            .import_slot_waker
            .lock()
            .ok()
            .and_then(|slot| slot.clone());
        if let Some(waker) = waker {
            waker();
        }
    }

    fn wake_retention(&self) {
        let waker = self
            .unlocked
            .retention_waker
            .lock()
            .ok()
            .and_then(|slot| slot.clone());
        if let Some(waker) = waker {
            waker();
        }
    }

    /// Drop every expired read handle, so a lease duty frees their snapshots.
    pub fn purge_read_leases(&self, now: u64) -> Result<(), Error> {
        fn purge<S: catalog_lease::Selector, B: catalog_lease::PageBody>(
            registry: &Mutex<catalog_lease::Reads<S, B>>,
            now: u64,
        ) -> Result<(), Error> {
            registry
                .lock()
                .map_err(|_| Error::new("STORAGE_FAILURE", "read registry poisoned"))?
                .purge(now);
            Ok(())
        }
        purge(&self.pin_reads, now)?;
        purge(&self.artifact_reads, now)?;
        purge(&self.source_reads, now)?;
        purge(&self.record_reads, now)?;
        purge(&self.sparql_reads, now)?;
        // An abandoned listing build ends here at the latest: dropping it cancels its thread,
        // which then drops its snapshot.
        self.unlocked
            .source_builds
            .lock()
            .map_err(|_| Error::new("STORAGE_FAILURE", "source listing builds poisoned"))?
            .purge(now);
        self.unlocked
            .artifact_builds
            .lock()
            .map_err(|_| Error::new("STORAGE_FAILURE", "artifact listing builds poisoned"))?
            .purge(now);
        Ok(())
    }

    fn read_lease_stats(&self, now: u64) -> ReadLeaseStats {
        let [pin, artifact, source, record, sparql] = &*self.lease_ledgers;
        ReadLeaseStats {
            pin: catalog_lease::read_stats(pin, now),
            artifact: catalog_lease::read_stats(artifact, now),
            source: catalog_lease::read_stats(source, now),
            record: catalog_lease::read_stats(record, now),
            sparql: catalog_lease::read_stats(sparql, now),
        }
    }

    /// Count stored payload chunks, the `unique_payload_chunks` of status, from its counter
    /// row without the writer lock. It changes only when evidence is ingested or retired.
    /// `None` while the store counters seed (status `counts` is `pending`): the counter row
    /// then holds only the chunks below the seeding watermark, which is not the total.
    pub fn unique_payload_chunks(&self) -> Result<Option<u64>, Error> {
        self.recover_poisoned()?;
        let snapshot = self.unlocked.db.snapshot();
        let reader = store_counters::Reader::snapshot(&snapshot);
        let positions = store_counters::Positions::read(|key| reader.get(key.as_bytes()))?;
        if !positions.seeded() {
            return Ok(None);
        }
        Ok(Some(
            store_counters::values(&reader)?[&store_counters::Counter::PayloadChunks],
        ))
    }

    /// Report measured database bytes, the store counters and active pins. It never takes
    /// the writer lock: every count comes from one snapshot, so a migration page or a write
    /// in progress does not delay it, and it recovers an unlatched poisoned writer. `counts` is
    /// `pending` while the store counters seed;
    /// `live_records`, `unique_payload_chunks` and `unique_json_projections` are then exact
    /// only through the seeding watermark, not totals. `live_records` includes the records of
    /// the segment store, which its published counts give. Its cost does not grow with the
    /// records held.
    pub fn status(&self, now: u64) -> Result<Value, Error> {
        self.status_report(now).map(|(status, _)| status)
    }

    /// [`Store::status`] and [`Store::migrations`] from one snapshot, as the status RPC
    /// reports them.
    pub fn status_report(
        &self,
        now: u64,
    ) -> Result<(Value, Vec<migration::MigrationStatus>), Error> {
        self.status_counted(now).map(|(report, _)| report)
    }

    /// [`Store::status_report`] and the number of keys it read from its snapshot: a fixed
    /// number plus one per pin row, bounded by the pin catalog charge, whether or not the counters
    /// are seeded.
    fn status_counted(
        &self,
        now: u64,
    ) -> Result<((Value, Vec<migration::MigrationStatus>), u64), Error> {
        self.recover_poisoned()?;
        let ReadLeaseStats {
            pin: (pin_handles, pin_bytes),
            artifact: (artifact_handles, artifact_bytes),
            source: (source_handles, source_bytes),
            record: (record_handles, record_bytes),
            sparql: (sparql_handles, sparql_bytes),
        } = self.read_lease_stats(now);
        let snapshot = self.unlocked.db.snapshot();
        let reader = store_counters::Reader::snapshot(&snapshot);
        let positions = store_counters::Positions::read(|key| reader.get(key.as_bytes()))?;
        let counters = store_counters::values(&reader)?;
        let failures = self.failures()?.clone();
        let migrations = migration::report(&reader, &positions, &counters, &failures)?;
        let mut active_pins = 0_u64;
        reader.scan(b"pin:", None, |key, bytes| {
            let pin = decode_evidence_entry::<Pin>(key, bytes)?;
            active_pins += u64::from(pin.expires_at > now);
            Ok(true)
        })?;
        let physical_bytes = linked_physical_bytes(&self.unlocked.db)?.saturating_add(
            self.unlocked
                .query_staging
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        let status = store_properties(
            reader.get(b"store_format")?,
            &self.id,
            &self.unlocked.config,
            &self.unlocked.import_ledger,
            &self.unlocked.staging,
            self.archive_halvings(),
            self.inline_bytes(),
        )?
        .with("source_read_handles", source_handles.to_string())
        .with("source_read_bytes", source_bytes.to_string())
        .with(
            "max_source_read_handles",
            catalog_lease::MAX_HANDLES.to_string(),
        )
        .with(
            "max_source_read_bytes",
            catalog_lease::HANDLE_BYTES.to_string(),
        )
        .with("source_read_lease_ms", catalog_lease::LEASE_MS.to_string())
        .with("sparql_read_handles", sparql_handles.to_string())
        .with("sparql_read_bytes", sparql_bytes.to_string())
        .with(
            "max_sparql_read_handles",
            catalog_lease::MAX_HANDLES.to_string(),
        )
        .with(
            "max_sparql_read_bytes",
            catalog_lease::HANDLE_BYTES.to_string(),
        )
        .with("sparql_read_lease_ms", catalog_lease::LEASE_MS.to_string())
        .with("record_read_handles", record_handles.to_string())
        .with("record_read_bytes", record_bytes.to_string())
        .with(
            "max_record_read_handles",
            catalog_lease::MAX_HANDLES.to_string(),
        )
        .with(
            "max_record_read_bytes",
            catalog_lease::HANDLE_BYTES.to_string(),
        )
        .with("record_read_lease_ms", catalog_lease::LEASE_MS.to_string())
        .with("pin_read_handles", pin_handles.to_string())
        .with("pin_read_bytes", pin_bytes.to_string())
        .with("max_pin_read_handles", pin_read::MAX_HANDLES.to_string())
        .with("max_pin_read_bytes", pin_read::HANDLE_BYTES.to_string())
        .with("pin_read_lease_ms", pin_read::LEASE_MS.to_string())
        .with("artifact_read_handles", artifact_handles.to_string())
        .with("artifact_read_bytes", artifact_bytes.to_string())
        .with(
            "max_artifact_read_handles",
            artifact_read::MAX_HANDLES.to_string(),
        )
        .with(
            "max_artifact_read_bytes",
            artifact_read::HANDLE_BYTES.to_string(),
        )
        .with(
            "artifact_read_lease_ms",
            catalog_lease::LEASE_MS.to_string(),
        )
        .with(
            "unique_json_projections",
            counters[&store_counters::Counter::JsonProjections].to_string(),
        )
        .with("physical_bytes", physical_bytes.to_string())
        .with(
            "live_records",
            (counters[&store_counters::Counter::RetainedRecords]
                + self
                    .segments
                    .as_ref()
                    .map_or(0, |segments| segments.record_count()))
            .to_string(),
        )
        .with(
            "unique_payload_chunks",
            counters[&store_counters::Counter::PayloadChunks].to_string(),
        )
        .with("active_pins", active_pins.to_string())
        .with(
            "counts",
            if positions.seeded() {
                "exact"
            } else {
                "pending"
            },
        )
        .into();
        Ok(((status, migrations), reader.keys()))
    }
}

#[cfg(test)]
mod atomic_bound_tests {
    use super::{ATOMIC_BATCH_BYTES, check_atomic_batch, ingest::Origin, producer_stream};

    /// INVARIANT (#227): an atomic write over 128 MiB can never be accepted, so a producer batch
    /// is told `INVALID_ARGUMENT` (not retryable) and any other caller keeps `RESOURCE_LIMIT`;
    /// exactly 128 MiB still passes. A producer batch cannot reach this size through the public
    /// entries (16 MiB inline, 256 records), so the bound is checked at its own function.
    #[test]
    fn a_write_over_128_mib_is_permanent_for_a_producer_and_a_limit_for_others() {
        let batch = producer_stream::ProducerBatch {
            instance: [1; 16],
            sequences: vec![1],
        };
        check_atomic_batch(Origin::Producer(&batch), ATOMIC_BATCH_BYTES).unwrap();
        let producer = check_atomic_batch(Origin::Event(&batch, None), ATOMIC_BATCH_BYTES + 1);
        assert_eq!(producer.unwrap_err().code, "INVALID_ARGUMENT");
        let other = check_atomic_batch(Origin::Ordinary, ATOMIC_BATCH_BYTES + 1);
        assert_eq!(other.unwrap_err().code, "RESOURCE_LIMIT");
    }
}

#[cfg(test)]
mod catalog_admission_tests {
    #[test]
    fn dense_shape_refusal_and_malformed_input_do_not_spend_admission() {
        let dense = super::json::write_compact(&super::Value::array(vec![0_u64; 1000]));
        let mut remaining = 64 * 1024;
        assert_eq!(
            super::Writer::charge_catalog_shape(&mut remaining, dense.as_bytes())
                .unwrap_err()
                .code,
            "RESOURCE_LIMIT"
        );
        assert_eq!(remaining, 64 * 1024);
        assert_eq!(
            super::Writer::charge_catalog_shape(&mut remaining, b"[null,]")
                .unwrap_err()
                .code,
            "STORAGE_FAILURE"
        );
        assert_eq!(remaining, 64 * 1024);
    }
}

/// The fields of one request a segment-store append takes: its identifier, its source and
/// format, and its record bytes.
struct SegmentRequest<'a> {
    request_id: &'a str,
    source: &'a str,
    format: &'a str,
    bytes: &'a [u8],
}

/// The producer attempt a batch came from, when the producer-stream path supplied it: the
/// producer instance and the first and last sequence of the batch. Plain ingest has none.
fn attempt_of(origin: &ingest::Origin<'_>) -> Option<crate::segment::receipts::Attempt> {
    let (ingest::Origin::Producer(producer) | ingest::Origin::Event(producer, _)) = origin else {
        return None;
    };
    Some(crate::segment::receipts::Attempt {
        instance: producer.instance,
        first: *producer.sequences.first()?,
        last: *producer.sequences.last()?,
    })
}
