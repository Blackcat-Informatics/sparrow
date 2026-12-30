// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Shared typed context operation and record metadata rendering.

use super::{Options, Result, failure, fill_scope, instant, invalid, receipt, wire};
use purrdf_lex::json::{Object, Value};

pub(crate) struct Input {
    pub store: String,
    pub id: String,
    pub options: Options,
    pub before: u32,
    pub after: u32,
}

impl Input {
    pub(super) fn validate(&self) -> Result<()> {
        self.options.validate()?;
        let anchor = self.id.starts_with("record:")
            || sparrow_core::parse_segment_record_id(&self.id).is_some();
        if !anchor
            || u64::from(self.before) + u64::from(self.after) >= u64::from(self.options.limit)
        {
            return Err(invalid(
                "context requires a record or segment record ID and before + after + 1 <= limit",
            ));
        }
        Ok(())
    }

    pub(super) async fn execute(&self, client: &wire::sparrow::Client) -> Result<Value> {
        self.validate()?;
        let mut request = client.records_context_request();
        let mut query = request.get().init_query();
        let mut anchor = query.reborrow().init_anchor();
        anchor.set_store_id(&self.store);
        anchor.set_id(&self.id);
        fill_scope(query.reborrow().init_scope(), &self.options)?;
        query.set_ordering(wire::ContextOrder::ReceivedAtRecordId);
        query.set_before(self.before);
        query.set_after(self.after);
        let response = request.send().promise.await?;
        let value = match response.get()?.get_result()?.which()? {
            wire::result::Ok(value) => value?,
            wire::result::Error(error) => return Err(failure(error?)),
        };
        let ordering = match value.get_ordering()? {
            wire::ContextOrder::ReceivedAtRecordId => "received_at_record_id",
        };
        Ok(Object::new()
            .with("receipt", capture_receipt(value)?)
            .with("ordering", ordering)
            .with("continuity_unknown", value.get_continuity_unknown())
            .with("anchor", render_record(value.get_anchor()?)?)
            .with("before", render_side(value.get_before()?)?)
            .with("after", render_side(value.get_after()?)?)
            .with(
                "archive_coverage",
                super::records::archive_coverage(
                    value
                        .has_archive_coverage()
                        .then(|| value.get_archive_coverage())
                        .transpose()?,
                )?,
            )
            .into())
    }
}

pub(super) fn render_record(value: wire::record::Reader<'_>) -> Result<Value> {
    let receiver = match value.get_receiver()?.which()? {
        wire::optional_receiver_position::Absent(()) => Value::Null,
        wire::optional_receiver_position::Value(position) => {
            let position = position?;
            Object::new()
                .with("window_id", position.get_window_id()?.to_str()?)
                .with("sequence", position.get_sequence().to_string())
                .into()
        }
    };
    let producer = match value.get_producer()?.which()? {
        wire::optional_producer_position::Absent(()) => Value::Null,
        wire::optional_producer_position::Value(position) => {
            let position = position?;
            Object::new()
                .with("stream_id", position.get_stream_id()?.to_str()?)
                .with("sequence", position.get_sequence().to_string())
                .into()
        }
    };
    let intake = match value.get_intake()?.which()? {
        wire::optional_intake::Absent(()) => Value::Null,
        wire::optional_intake::Value(intake) => {
            let intake = intake?;
            let endpoint = match intake.get_endpoint()? {
                wire::IntakeEndpoint::IngestSocket => sparrow_core::INGEST_SOCKET,
            };
            Object::new()
                .with("endpoint", endpoint)
                .with("uid", intake.get_uid().to_string())
                .with("gid", intake.get_gid().to_string())
                .with("pid", intake.get_pid().to_string())
                .into()
        }
    };
    Ok(Object::new()
        .with(
            "tail",
            crate::tail_wire::render_position(value.get_tail()?)?,
        )
        .with("intake", intake)
        .with("syslog", crate::codec::render_syslog(value.get_syslog()?)?)
        .with("producer", producer)
        .with("receiver", receiver)
        .with("store_id", value.get_store_id()?.to_str()?)
        .with("record_id", value.get_id()?.to_str()?)
        .with("artifact_id", value.get_artifact_id()?.to_str()?)
        .with("source", value.get_source()?.to_str()?)
        .with("received_at", instant(value.get_received_at()?)?)
        .with("expires_at", instant(value.get_expires_at()?)?)
        .with("byte_start", value.get_byte_start().to_string())
        .with("byte_end", value.get_byte_end().to_string())
        .with(
            "diagnostics",
            crate::codec::render_diagnostic_snapshot(value.get_diagnostics()?)?,
        )
        .with(
            "event_time",
            super::source_time::event(value.get_event_time()?)?,
        )
        .into())
}

/// Why the walk of a side ended. A daemon that gives no `stop` states it in the frontier, which
/// is also `scanBudget` for a side with an archive gap.
fn stop(side: wire::context_side::Reader<'_>) -> Result<wire::ContextFrontier> {
    Ok(match side.get_stop()? {
        wire::ContextStop::Unspecified => side.get_frontier()?,
        wire::ContextStop::RequestedCount => wire::ContextFrontier::RequestedCount,
        wire::ContextStop::ScopeBoundary => wire::ContextFrontier::ScopeBoundary,
        wire::ContextStop::ScanBudget => wire::ContextFrontier::ScanBudget,
    })
}

/// Why a record can be missing from the answer: a side reached its budget, or, when none did, a
/// segment was damaged, or else the archive was not read. `None` when no record can be missing.
fn stop_reason(
    sides: [wire::context_side::Reader<'_>; 2],
    damaged: bool,
) -> Result<Option<&'static str>> {
    let mut gap = None;
    for side in sides {
        if stop(side)? == wire::ContextFrontier::ScanBudget {
            return Ok(Some("direction_scan_budget"));
        }
        if side.get_frontier()? == wire::ContextFrontier::ScanBudget {
            gap = Some(if damaged {
                "segment_damage"
            } else {
                "archive_gap"
            });
        }
    }
    Ok(gap)
}

fn render_side(value: wire::context_side::Reader<'_>) -> Result<Value> {
    Ok(Object::new()
        .with("visited", value.get_visited().to_string())
        .with("retired", value.get_retired().to_string())
        .with(
            "frontier",
            match stop(value)? {
                wire::ContextFrontier::RequestedCount => "requested_count",
                wire::ContextFrontier::ScopeBoundary => "scope_boundary",
                wire::ContextFrontier::ScanBudget => "scan_budget",
            },
        )
        .with(
            "rows",
            Value::array(
                value
                    .get_rows()?
                    .iter()
                    .map(render_record)
                    .collect::<Result<Vec<_>>>()?,
            ),
        )
        .into())
}

fn capture_receipt(value: wire::context::Reader<'_>) -> Result<Value> {
    let capture = value.get_capture()?;
    if capture.get_host_profile()?.to_str()? != sparrow_core::CONTEXT_CAPTURE_PROFILE
        || capture.get_limits()?.get_scope_receipt_bytes()
            != sparrow_core::QUERY_SCOPE_WORKSPACE_BYTES as u64
    {
        return Err(
            sparrow_client::Error::Protocol("unsupported context capture admission").into(),
        );
    }
    let mut result = receipt(value.get_receipt()?)?;
    let out = result
        .as_object_mut()
        .ok_or_else(|| invalid("context receipt must be an object"))?;
    let damaged =
        value.has_archive_coverage() && value.get_archive_coverage()?.get_damaged_total() > 0;
    let stop_reason = stop_reason([value.get_before()?, value.get_after()?], damaged)?;
    out.insert("snapshot_id", capture.get_snapshot_id()?.to_str()?);
    out.insert("as_of", instant(capture.get_as_of()?)?);
    out.insert(
        "scope",
        super::query_receipt::scope_receipt(
            capture.get_scope()?,
            capture.get_as_of()?.get_unix_millis(),
        )?,
    );
    out.insert(
        "execution_status",
        if stop_reason.is_some() {
            "partial"
        } else {
            "complete"
        },
    );
    out.insert("stop_reason", stop_reason.map_or(Value::Null, Value::from));
    out.insert(
        "native_governor",
        super::optional_value(capture.get_native_governor()?)?,
    );
    out.insert("has_more", false);
    out.insert("next_cursor", Value::Null);
    out.insert(
        "profile_ids",
        Value::array(vec![
            Object::new()
                .with("role", "host_admission")
                .with("id", capture.get_host_profile()?.to_str()?),
        ]),
    );
    let limits = capture.get_limits()?;
    out.insert(
        "limits",
        Object::new()
            .with(
                "direction_visits",
                limits.get_direction_visits().to_string(),
            )
            .with("catalog_bytes", limits.get_catalog_bytes().to_string())
            .with(
                "scope_receipt_bytes",
                limits.get_scope_receipt_bytes().to_string(),
            )
            .with("response_bytes", limits.get_response_bytes().to_string())
            .with("output_records", u64::from(limits.get_output_records()))
            .with("requested_before", u64::from(limits.get_requested_before()))
            .with("requested_after", u64::from(limits.get_requested_after()))
            .with(
                "membership_member_visits",
                limits.get_membership_member_visits().to_string(),
            )
            .with(
                "membership_record_visits",
                limits.get_membership_record_visits().to_string(),
            ),
    );
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INVARIANT: a side from a daemon that gives no `stop` is read from its frontier alone, and a
    /// side with an archive gap, whose frontier is `scanBudget` for clients that do not know
    /// `stop`, is told apart from one that reached its budget.
    #[test]
    fn a_side_is_read_with_and_without_a_stop() {
        use wire::{ContextFrontier as Frontier, ContextStop as Stop};
        for (frontier, stop, rendered, reason) in [
            (Frontier::ScopeBoundary, None, "scope_boundary", None),
            (
                Frontier::ScanBudget,
                None,
                "scan_budget",
                Some("direction_scan_budget"),
            ),
            (
                Frontier::ScanBudget,
                Some(Stop::ScanBudget),
                "scan_budget",
                Some("direction_scan_budget"),
            ),
            (
                Frontier::ScanBudget,
                Some(Stop::ScopeBoundary),
                "scope_boundary",
                Some("archive_gap"),
            ),
            (
                Frontier::RequestedCount,
                Some(Stop::RequestedCount),
                "requested_count",
                None,
            ),
        ] {
            let mut message = capnp::message::Builder::new_default();
            let mut side = message.init_root::<wire::context_side::Builder<'_>>();
            side.set_frontier(frontier);
            if let Some(stop) = stop {
                side.set_stop(stop);
            }
            let side = side.into_reader();
            assert_eq!(
                render_side(side).unwrap()["frontier"].as_str(),
                Some(rendered)
            );
            let mut other = capnp::message::Builder::new_default();
            let other = other.init_root::<wire::context_side::Builder<'_>>();
            assert_eq!(
                stop_reason([other.into_reader(), side], false).unwrap(),
                reason
            );
        }
    }
}
