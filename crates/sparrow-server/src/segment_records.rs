// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The `recordsSearch` answer of the segment route, built from one scan.
//!
//! A segment record has no stored row, so its identity is `segment:<sequence>:<ordinal>`
//! and its artifact identity is the same string. A result over the scope's limit is cut at
//! the limit: the page is complete, its next cursor resumes at the first record over the
//! limit, and the qualified and eligible counts are unknown, because the scan stopped
//! there. The scan has no other bound, so its execution is always complete. The answer's
//! archive coverage names the origin, the retention floor and, when a deleted segment that was
//! not read can hold a record in scope, that receipt interval; such an answer is incomplete. A query
//! with an event interval counts the records in scope that have no source time as unknown and
//! never matches them; an answer with any is incomplete. When the
//! query has text, the answer's text section states the match kind: the profile `literal`,
//! the analyzer `byte-literal` and the literal as the only term, with the span of its first
//! occurrence in each record.

use crate::sparrow_capnp as wire;
use sparrow_core::{ContextRow, QueryScope, SegmentContextSide, SegmentSearch};

/// Encode `search`, answered for `scope` at `now` by the store `store_id`.
///
/// A row whose record has a source time carries it as a known event time: the instant and the
/// identity of the time profile that read it. The segment keeps the time, not the evidence
/// span, so the row's `occurrence`, `sourceStart` and `sourceEnd` are unset, not observed: a
/// zero there is not a span in the record. A row whose record has no source time is unknown,
/// with its receipt time as the fallback placement.
pub(crate) fn records_results(
    mut out: wire::records_results::Builder<'_>,
    store_id: &str,
    now: u64,
    scope: &QueryScope,
    search: &SegmentSearch,
) -> capnp::Result<()> {
    receipt(out.reborrow().init_receipt(), store_id, now, search);
    let count = search.matches.len() as u64;
    if search.truncated {
        out.reborrow().init_qualified_records().set_unknown(());
    } else {
        out.reborrow().init_qualified_records().set_known(count);
    }
    out.set_known_qualified_records(count);
    let unknown = search.event.map_or(0, |window| window.unknown);
    out.set_time_basis(if search.event.is_some() {
        wire::TimeBasis::EventTime
    } else {
        wire::TimeBasis::ReceivedAt
    });
    let mut event = out.reborrow().init_event_coverage();
    if let Some(window) = search.event {
        event.set_evaluated(window.evaluated);
        event.set_unknown(window.unknown);
        event.set_outside_interval(window.outside);
    }
    event.set_membership_complete(!search.truncated && search.gap.is_none() && unknown == 0);
    let mut page = out.reborrow().init_page();
    page.set_store_id(store_id);
    page.set_snapshot_id("segment-scan");
    page.reborrow().init_as_of().set_unix_millis(now);
    page.reborrow().init_lease_expires_at().set_unix_millis(now);
    page.set_total_items(count);
    page.set_page_start(0);
    page.set_page_size(u32::try_from(scope.limit).unwrap_or(u32::MAX));
    page.set_scan_budget(u32::try_from(scope.scan_budget).unwrap_or(u32::MAX));
    page.set_scanned(search.visited);
    match &search.next {
        Some(next) => page.reborrow().init_next_cursor().set_value(next),
        None => page.reborrow().init_next_cursor().set_absent(()),
    }
    archive_coverage(
        out.reborrow().init_archive_coverage(),
        search.archive_read,
        search.floor_ms,
        search.gap,
        &search.damaged,
    );
    let mut rows = out.reborrow().init_rows(search.matches.len() as u32);
    for (index, found) in search.matches.iter().enumerate() {
        let mut row = rows.reborrow().get(index as u32);
        row.set_record_id(&found.id);
        row.set_artifact_id(&found.id);
        row.set_source(&found.source);
        row.reborrow()
            .init_received_at()
            .set_unix_millis(found.received_at_ms);
        row.set_byte_start(0);
        row.set_byte_end(found.length);
        match &found.source_time {
            // The segment keeps the time, not the evidence span that read it, so the span
            // and occurrence are zero.
            Some((millis, profile_id)) => {
                let mut known = row.reborrow().init_event_time().init_known();
                known.reborrow().init_instant().set_unix_millis(*millis);
                known.set_profile_id(profile_id);
            }
            None => {
                let mut unknown = row.reborrow().init_event_time().init_unknown();
                unknown.set_reason(wire::UnknownTimeReason::NoProfile);
                unknown
                    .init_fallback()
                    .set_unix_millis(found.received_at_ms);
            }
        }
    }
    if let Some(literal) = &search.literal {
        let mut text = out.init_text().init_value();
        receipt(text.reborrow().init_receipt(), store_id, now, search);
        let mut ranking = text.reborrow().init_ranking();
        ranking.set_profile("literal");
        ranking.set_analyzer("byte-literal");
        ranking.set_documents(search.visited);
        ranking.set_membership_complete(!search.truncated);
        ranking.reborrow().init_terms(1).set(0, literal);
        let mut rows = text.init_rows(search.matches.len() as u32);
        for (index, found) in search.matches.iter().enumerate() {
            let mut row = rows.reborrow().get(index as u32);
            row.set_record_id(&found.id);
            row.set_artifact_id(&found.id);
            row.set_source(&found.source);
            row.reborrow()
                .init_received_at()
                .set_unix_millis(found.received_at_ms);
            row.set_score("0");
            if let Some((start, end)) = found.literal_span {
                let mut evidence = row.init_evidence(1).get(0);
                evidence.set_term(literal);
                evidence.set_source_start(start);
                evidence.set_source_end(end);
                evidence.set_basis(wire::TextBasis::RawRecord);
                let mut span = evidence.init_contributors(1).get(0);
                span.set_start(start);
                span.set_end(end);
            }
        }
    }
    Ok(())
}

fn receipt(mut out: wire::receipt::Builder<'_>, store_id: &str, now: u64, search: &SegmentSearch) {
    out.set_store_id(store_id);
    out.reborrow().init_membership_at().set_unix_millis(now);
    out.set_execution(wire::Execution::Complete);
    out.set_certainty(
        if search.gap.is_some() || search.event.is_some_and(|window| window.unknown > 0) {
            wire::Certainty::Incomplete
        } else {
            wire::Certainty::Exact
        },
    );
    let mut coverage = out.init_coverage();
    coverage.set_visited(search.visited);
    let mut eligible = coverage.reborrow().init_eligible_records();
    if search.truncated {
        eligible.set_unknown(());
    } else {
        eligible.set_known(search.visited);
    }
    coverage.set_known_eligible_records(search.visited);
    coverage
        .init_diagnostic_scope()
        .set_membership_complete(!search.truncated);
}

/// Encode where an answer was read, the retention floor, the interval that was not read and the
/// segments that were not read in full.
fn archive_coverage(
    mut out: wire::archive_coverage::Builder<'_>,
    archive_read: bool,
    floor_ms: u64,
    gap: Option<(u64, u64)>,
    damaged: &[sparrow_core::SegmentSequence],
) {
    out.set_origin(if archive_read {
        "local+archive"
    } else {
        "local"
    });
    out.reborrow().init_floor().set_unix_millis(floor_ms);
    if let Some((from, before)) = gap {
        out.set_gap(true);
        out.reborrow().init_gap_from().set_unix_millis(from);
        out.reborrow().init_gap_before().set_unix_millis(before);
    }
    out.set_damaged_total(damaged.len() as u64);
    let shown = damaged.len().min(sparrow_core::SOURCE_LISTING_NAMES);
    let mut names = out.init_damaged(shown as u32);
    for (index, sequence) in damaged.iter().take(shown).enumerate() {
        names.set(index as u32, sequence.file_name());
    }
}

/// Whether a record can be missing from `side`: its walk reached the budget, or a segment that
/// can hold a record of it was not read.
fn cut(side: &SegmentContextSide) -> bool {
    side.gap || side.frontier == sparrow_core::NeighborFrontier::ScanBudget
}

/// Encode a segment context answer for `scope`, answered at `now` by the store `store_id`.
///
/// The anchor and each neighbor are rows of the same shape as a search row. Execution is
/// limited, and the certainty incomplete, when a direction stopped at its segment budget or
/// could not read a segment that can hold a record of it.
pub(crate) fn context_results(
    mut out: wire::context::Builder<'_>,
    store_id: &str,
    now: u64,
    context: &sparrow_core::SegmentContext,
) -> capnp::Result<()> {
    let limited = cut(&context.before) || cut(&context.after);
    out.set_ordering(wire::ContextOrder::ReceivedAtRecordId);
    out.set_continuity_unknown(true);
    crate::rpc::context_capture(
        out.reborrow().init_capture(),
        &context.scope,
        &context.snapshot_id,
        now,
        &context.limits,
    )?;
    let mut receipt = out.reborrow().init_receipt();
    receipt.set_store_id(store_id);
    receipt.reborrow().init_membership_at().set_unix_millis(now);
    receipt.set_execution(if limited {
        wire::Execution::Limited
    } else {
        wire::Execution::Complete
    });
    receipt.set_certainty(if limited {
        wire::Certainty::Incomplete
    } else {
        wire::Certainty::Exact
    });
    let mut coverage = receipt.init_coverage();
    let visited = (1 + context.before.rows.len() + context.after.rows.len()) as u64;
    coverage.set_visited(visited);
    coverage
        .reborrow()
        .init_eligible_records()
        .set_known(visited);
    coverage.set_known_eligible_records(visited);
    coverage
        .init_diagnostic_scope()
        .set_membership_complete(!limited);
    row(out.reborrow().init_anchor(), store_id, &context.anchor)?;
    side(out.reborrow().init_before(), store_id, &context.before)?;
    side(out.reborrow().init_after(), store_id, &context.after)?;
    archive_coverage(
        out.init_archive_coverage(),
        context.archive_read,
        context.floor_ms,
        context.gap,
        &context.damaged,
    );
    Ok(())
}

fn side(
    mut out: wire::context_side::Builder<'_>,
    store_id: &str,
    side: &SegmentContextSide,
) -> capnp::Result<()> {
    let mut rows = out.reborrow().init_rows(side.rows.len() as u32);
    for (index, found) in side.rows.iter().enumerate() {
        row(rows.reborrow().get(index as u32), store_id, found)?;
    }
    out.set_visited(side.rows.len() as u64);
    out.set_retired(0);
    let (frontier, stop) = match side.frontier {
        sparrow_core::NeighborFrontier::RequestedCount => (
            wire::ContextFrontier::RequestedCount,
            wire::ContextStop::RequestedCount,
        ),
        sparrow_core::NeighborFrontier::ScopeBoundary => (
            wire::ContextFrontier::ScopeBoundary,
            wire::ContextStop::ScopeBoundary,
        ),
        sparrow_core::NeighborFrontier::ScanBudget => (
            wire::ContextFrontier::ScanBudget,
            wire::ContextStop::ScanBudget,
        ),
    };
    // A client that does not know `stop` takes the frontier alone for the state of this side.
    out.set_frontier(if side.gap {
        wire::ContextFrontier::ScanBudget
    } else {
        frontier
    });
    out.set_stop(stop);
    Ok(())
}

/// One record as a row: its segment identity, source, receipt time and event time.
fn row(
    mut out: wire::record::Builder<'_>,
    store_id: &str,
    found: &ContextRow,
) -> capnp::Result<()> {
    let neighbor = &found.neighbor;
    let id = sparrow_core::segment_record_id(neighbor.sequence, neighbor.ordinal);
    out.set_store_id(store_id);
    out.set_id(&id);
    out.set_artifact_id(&id);
    out.set_source(&neighbor.source);
    out.reborrow()
        .init_received_at()
        .set_unix_millis(neighbor.received_at_ms);
    // A segment record has no retention deadline of its own: the archive pass retires whole
    // segments. The required field carries the receipt time, as the interface states.
    out.reborrow()
        .init_expires_at()
        .set_unix_millis(neighbor.received_at_ms);
    out.set_byte_start(0);
    out.set_byte_end(neighbor.bytes.len() as u64);
    match &found.event {
        Some((millis, profile_id)) => {
            let mut known = out.reborrow().init_event_time().init_known();
            known.reborrow().init_instant().set_unix_millis(*millis);
            known.set_profile_id(profile_id);
        }
        None => {
            let mut unknown = out.reborrow().init_event_time().init_unknown();
            unknown.set_reason(wire::UnknownTimeReason::NoProfile);
            unknown
                .init_fallback()
                .set_unix_millis(neighbor.received_at_ms);
        }
    }
    Ok(())
}
