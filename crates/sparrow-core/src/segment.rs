// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! One live GTS v2 segment file, written and read through `PurRDF`.
//!
//! A segment is a file `<sequence>.gts` of whole records grouped in pages, each
//! page with an envelope of RDF rows. [`SegmentWriter`] appends flushes to one
//! file and [`read`] returns the pages of one file's bytes. The stored format is
//! in `docs/segment-format.md`.

mod archive;
mod compact;
mod envelope;
mod error;
mod layout;
mod reader;
pub(crate) mod receipts;
mod recover;
mod scan;
mod sink;
mod store;

pub(crate) use archive::digest_of;
pub(crate) use layout::RECORD_BYTES_MAX;
#[cfg(test)]
pub(crate) use store::search::SearchQuery;
pub(crate) use store::{SourceListing, find};
mod types;
mod writer;

#[cfg(test)]
mod fault;
#[cfg(test)]
mod tests;

pub use archive::ArchivePass;
pub use compact::{CompactError, CompactionBudget, compact};
pub use error::{
    CutBack, EndsFault, FramingFault, PageFault, RowFault, SegmentDamage, SegmentError, SyncReport,
};
pub use reader::{SegmentEnd, SegmentEndState, SegmentPage, SegmentRead, SegmentRecords, read};
pub use receipts::{Attempt as ReceiptAttempt, Entry as ReceiptEntry};
pub use recover::{RecoverError, SegmentRecovery, recover_pages};
pub use store::{
    AppendReceipt, ArchiveAccess, ArchiveCoverage, ArchiveScope, CataloguePass, Clock,
    DamagedSegment, Delivery, HeldBytes, Lookup, Neighbor, NeighborBounds, NeighborFrontier,
    NeighborSide, Neighborhood, ReceiptFailure, ReceiptFailureCause, ReceiptKey, ReceiptMatch,
    RollCounts, SUBSCRIBER_HELD_BYTES, Scanned, SegmentFault, SegmentStore, StoreAppender,
    StoreBatch, StoreConfig, StoreShutdown, StoreStats, Subscription, SystemClock, TailFlush,
    TailRecord,
};
pub(crate) use store::{Position, shortened};
pub use types::{
    NO_SOURCE_TIME_NS, Ordinal, SegmentBatch, SegmentPosition, SegmentSequence, SegmentSource,
};
pub use writer::{SegmentCloseFailure, SegmentClosed, SegmentSyncHandle, SegmentWriter};
