// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Persistent evidence ownership and typed Sparrow operations.

/// Namespace shared by occurrence RDF generation and agent vocabulary discovery.
pub const RDF_VOCABULARY_NAMESPACE: &str = "urn:sparrow:vocab:";

pub mod format;
mod instant;
mod projection;
mod query;
mod segment;
mod storage;
mod text;

pub use instant::{format_instant, parse_instant};
pub use projection::json_profile as json_projection_profile;
pub use query::{
    EventInterval, FieldConstraint, JSON_QUERY_PATH_BYTES, JsonPredicate, JsonQuery,
    QueryAlternatives, QueryScope, QuerySelection, RECORD_QUERY_FIELDS_MAX,
    RECORD_QUERY_TEXT_BYTES, RecordQuery,
};
pub use segment::{
    AppendReceipt, ArchiveAccess, ArchiveCoverage, ArchivePass, ArchiveScope, CataloguePass, Clock,
    CompactError, CompactionBudget, CutBack, DamagedSegment, Delivery, EndsFault, FramingFault,
    HeldBytes, Lookup, NO_SOURCE_TIME_NS, Neighbor, NeighborBounds, NeighborFrontier, NeighborSide,
    Neighborhood, Ordinal, PageFault, ReceiptAttempt, ReceiptEntry, ReceiptFailure,
    ReceiptFailureCause, ReceiptKey, ReceiptMatch, RecoverError, RollCounts, RowFault,
    SUBSCRIBER_HELD_BYTES, Scanned, SegmentBatch, SegmentCloseFailure, SegmentClosed,
    SegmentDamage, SegmentEnd, SegmentEndState, SegmentError, SegmentFault, SegmentPage,
    SegmentPosition, SegmentRead, SegmentRecords, SegmentRecovery, SegmentSequence, SegmentSource,
    SegmentStore, SegmentSyncHandle, SegmentWriter, StoreAppender, StoreBatch, StoreConfig,
    StoreShutdown, StoreStats, Subscription, SyncReport, SystemClock, TailFlush, TailRecord,
    compact as compact_segment_bytes, read as read_segment, recover_pages as recover_segment_pages,
};
pub use storage::archive::{
    ARCHIVE_MAX_SEGMENT_BYTES, ARCHIVE_MIN_SEGMENT_BYTES, ARCHIVE_SEGMENT_BYTES,
    ARCHIVE_SEGMENT_QUADS, ARCHIVE_SEGMENT_RECORDS, ARCHIVE_START_FRACTION, ARCHIVE_WATERMARK,
    ARCHIVE_WORKER_ENTRY_LIMIT, ArchiveIntent, ArchivePolicy, ArchiveState,
};
pub use storage::archive_segment::{
    ArchiveHold, HoldReason, MARK_PROJECTION_FAILED, PreparedSegment, Shortened,
};
pub use storage::artifact_read::{
    ArtifactOrigin, ArtifactPageBody, ArtifactRead, ArtifactReadPage, ArtifactSelector,
    ArtifactSummary,
};
pub use storage::catalog_lease::CatalogReadPage;
pub use storage::consumption::{
    ClaimHistory, ClaimListing, ClaimState, ConsumptionDirectories, ConsumptionGeneration,
    ConsumptionJournal, ConsumptionRetirement, MAX_CONSUMPTION_JOURNALS, MAX_LISTED_CLAIMS,
    MAX_RETIRED_CONSUMPTION_CLAIMS, RetiredConsumption, SET_PREFIX, SetManifest,
    validate_consumption_path,
};
pub use storage::context::{
    CONTEXT_CAPTURE_PROFILE, Context, ContextFrontier, ContextLimits, ContextSide,
};
pub use storage::correlation::{
    CORRELATION_PROFILE, CorrelateRead, CorrelationCapture, CorrelationClock, CorrelationInterval,
    CorrelationRelation, CorrelationSelector,
};
pub use storage::diagnostic::{
    DiagnosticCoverage, DiagnosticDimension, DiagnosticProfile, DiagnosticSnapshot, DiagnosticValue,
};
pub use storage::durability::{
    DEFAULT_FLUSH_INTERVAL_MS, Durability, DurabilityStatus, DurabilityWatermark,
    MAX_BUFFERED_BYTES, MAX_BUFFERED_WRITES, MAX_FLUSH_INTERVAL_MS, MIN_FLUSH_INTERVAL_MS,
    RocksWal, Wal, WalSync,
};
pub use storage::eviction::{
    EvictionFrontier, EvictionLimits, EvictionReport, MAX_PINNED_MEMBERS, MAX_PINS,
};
pub use storage::expiry::{EXPIRY_CEILING_MS, ExpiryFrontier, ExpiryReport};
pub use storage::forced_compaction::FamilySize;
#[cfg(feature = "test-support")]
pub use storage::forced_compaction::Fault;
pub use storage::handoff::ConsumptionHandoff;
pub use storage::import::{
    DEFAULT_IMPORT_JOURNALS, IMPORT_CHUNK_BYTES, IMPORT_JOURNALS_OCCUPIED,
    IMPORT_LAYOUT_PAGE_RECORDS, ImportAdmission, ImportLayoutPage, ImportManifest, ImportOperation,
    ImportRecordSpan, ImportStart, MAX_IMPORT_BYTES, MAX_IMPORT_JOURNALS, RAW_RECORD_BYTES,
    import_journals_occupied, valid_payload_id, validate_import_journal_limit,
};
pub use storage::ingest_status::{
    IngestDeletion, IngestIndexCounts, IngestReadLimits, IngestSelector, IngestStatus, PartReceipt,
    PartReceiptState,
};
pub use storage::instance_role::{InstanceRole, stamp};
pub use storage::intake::{INGEST_SOCKET, Intake, PeerCredential};
pub use storage::listing_build::{BuildProgress, LISTING_BUILD_WAIT, ListingWait};
pub use storage::log_time::LogTimeCapture;
pub use storage::migration::{Migration, MigrationPage, MigrationStatus};
pub use storage::open_files::OpenFiles;
pub use storage::payload_index::{MAX_LOOKUP_PAGE, PayloadLookup};
pub use storage::pin_read::PAGE_BYTES as PIN_READ_PAGE_BYTES;
pub use storage::pin_read::{PinPageBody, PinRead, PinReadPage, PinSelector, PinSummary};
pub use storage::pressure::{PressurePhase, PressureStatus};
pub use storage::producer_stream::{ProducerBatch, ProducerPosition};
pub use storage::publication::{ImportPreparation, RawPreparation};
pub use storage::rdf_view::{
    NativePageBody, RDF_SOURCE_ADMISSION_PROFILE, RdfGraphLayers, RdfReadEvidence, RdfReadLimits,
    RdfScopeCoverage, ReadError as RdfReadError, STORED_TEXT_CORPUS_PROFILE,
    STORED_TEXT_RELATION_PROFILE, ScopedSparqlExplanation, ScopedSparqlResult,
    SparqlExplanationItem, SparqlExplanationPageBody, SparqlExplanationReadPage, SparqlGraphKind,
    SparqlItem, SparqlPageBody, SparqlRead, SparqlReadPage, SparqlTextCapture, SparqlTextCoverage,
    SparqlTextRelations, StoredRdfView, TEXT_RELATION_IRI_BYTES, sparql_term_node_bytes,
    sparql_term_wire_bytes,
};
pub use storage::receiver_stream::{ReceiverDiscard, ReceiverPosition, SyslogReceiver};
pub use storage::recompression::{
    RECOMPRESSION_SETTLE_SECONDS, RecompressionPhase, RecompressionStatus,
};
pub use storage::record_read::{
    JsonRead, QUERY_CAPTURE_PROFILE, QueryCancellation, RecordOperation, RecordPageBody,
    RecordRead, RecordReadPage,
};
pub use storage::result_read::ResultPage;
pub use storage::retention_metrics::{ACCOUNT_NOT_BUILT, RetentionMetrics, RetentionReadLimits};
#[cfg(feature = "test-support")]
pub use storage::retire_artifact_rdf_for_legacy_fixture;
pub use storage::segment_search::{
    ContextRow, EventWindow, SegmentContext, SegmentContextSide, SegmentMatch, SegmentSearch,
    parse_segment_record_id, segment_record_id,
};
pub use storage::source_read::{
    SOURCE_LISTING_NAMES, SourceListingGaps, SourcePageBody, SourceRead, SourceReadPage,
    SourceSelector, SourceSummary, SourceSyslogBinding, SourceWatchBinding, SourceWatchInfo,
};
pub use storage::source_time::{
    EventPlacement, EventTime, EventTimeBasis, SourceTimeProfile, TimeRepresentation,
};
pub use storage::space::{
    FLOOR_REFUSAL_PREFIX, FloorStatus, FreeSpace, PAUSED_READ_STAGING_BYTES,
    RESERVE_REFUSAL_PREFIX, ResumeSubscription, SpaceFloor, Statvfs,
};
#[cfg(feature = "test-support")]
pub use storage::store_event_fallback_rdf_for_legacy_fixture;
pub use storage::stream_evidence::{
    LostStream, LostStreamKind, MAX_NAMED_LOST_STREAMS, StreamEvidenceLoss,
};
pub use storage::syslog::{
    SYSLOG_ELEMENTS, SYSLOG_MESSAGE_BYTES, SYSLOG_PARAMETERS, SyslogDialect, SyslogElement,
    SyslogField, SyslogParameter, SyslogSnapshot, syslog_profile_id,
};
pub use storage::tail::{
    MAX_TAIL_GENERATIONS, MAX_TAIL_REGISTRY_BYTES, TailFinish, TailFinishIntent, TailGeneration,
    TailPosition, TailPublication, TailStart,
};
pub use storage::tail_evidence::{
    MAX_NAMED_UNRECORDED_TAILS, TailRegistryEvidence, UnrecordedTail,
};
pub use storage::tail_filter::{TailFilter, TailMatcher, TailSeverity};
pub use storage::tail_resume::{TailEdge, TailReplay, TailResume};
pub use storage::watch_registry::MAX_WATCH_REGISTRY_BYTES;
pub use storage::{
    Artifact, Config, Error, INLINE_ARTIFACT_BYTES, INLINE_REQUEST_BYTES, OpenOptions, OpenPhase,
    Pin, QUERY_SCOPE_PROFILE, QUERY_SCOPE_WORKSPACE_BYTES, RETENTION_MS, Record, RetentionWaker,
    SEGMENT_INLINE_BYTES, StagingObserver, StagingRefusal, Store, UnarchivedRetirement,
    validate_storage_limits,
};
#[cfg(feature = "test-support")]
pub use storage::{
    lower_owner_summary_for_legacy_fixture, remove_payload_index_for_legacy_fixture,
    remove_source_summary_for_legacy_fixture, remove_store_counters_for_legacy_fixture,
};
pub use text::resolve_text_analyzer;
