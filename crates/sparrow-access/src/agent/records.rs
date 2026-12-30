// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! One generated-client operation for same-record queries in CLI and MCP.

use super::{
    Options, Result, failure, fill_scope_received, instant, invalid, kind_name, optional,
    optional_value, parse_kind, receipt, search, wire,
};
use purrdf_lex::json::{
    Object, Value,
    record::{DecodeError, Record},
};

pub(crate) struct Input {
    pub group_by_artifact: bool,
    pub options: Options,
    pub text: Option<String>,
    pub fields: Vec<sparrow_core::FieldConstraint>,
    pub event_interval: Option<sparrow_core::EventInterval>,
}

pub(super) fn interval(
    from: Option<String>,
    before: Option<String>,
) -> Result<Option<sparrow_core::EventInterval>> {
    match (from, before) {
        (None, None) => Ok(None),
        (Some(from), Some(before)) => {
            let from = sparrow_core::parse_instant(&from).map_err(|e| invalid(e.to_string()))?;
            let before =
                sparrow_core::parse_instant(&before).map_err(|e| invalid(e.to_string()))?;
            if from >= before {
                return Err(invalid("event_from must precede event_before"));
            }
            Ok(Some(sparrow_core::EventInterval { from, before }))
        }
        _ => Err(invalid(
            "event_from and event_before must be supplied together",
        )),
    }
}

pub(super) fn decode_fields(
    value: &Value,
) -> std::result::Result<Vec<sparrow_core::FieldConstraint>, DecodeError> {
    let values = value
        .as_array()
        .ok_or_else(|| DecodeError::invalid_value(value, "field constraint array"))?;
    if values.len() > 32 {
        return Err(DecodeError::custom("at most 32 field constraints"));
    }
    values
        .iter()
        .map(|value| {
            let mut fields = Record::new(value, "field constraint")?;
            let kind: Option<String> = fields.optional("kind")?;
            kind.as_deref().map(parse_kind).transpose()?;
            let result = sparrow_core::FieldConstraint {
                predicate: sparrow_core::JsonPredicate {
                    path: fields.optional("path")?,
                    kind,
                    lexical: fields.optional("lexical")?,
                    decoded: fields.optional("decoded")?,
                },
                parent_binding: fields.optional("parent_binding")?,
                parent_path: fields.optional("parent_path")?,
            };
            fields.deny_unknown()?;
            Ok(result)
        })
        .collect()
}

pub(super) fn read_fields(path: &str) -> Result<Vec<sparrow_core::FieldConstraint>> {
    decode_fields(&read_control_file(path, 8)?).map_err(|e| invalid(e.to_string()))
}

pub(super) fn read_control_file(path: &str, max_depth: usize) -> Result<Value> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(|e| invalid(e.to_string()))?;
    let metadata = file.metadata().map_err(|e| invalid(e.to_string()))?;
    if !metadata.is_file() || metadata.len() > 256 * 1024 {
        return Err(invalid(
            "query control file must be a regular file of at most 256 KiB",
        ));
    }
    let mut bytes = Vec::new();
    file.take(256 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| invalid(e.to_string()))?;
    if bytes.len() > 256 * 1024 {
        return Err(invalid("query control file grew beyond 256 KiB"));
    }
    let value = purrdf_lex::json::read_slice(
        &bytes,
        purrdf_lex::json::Limits {
            max_string_bytes: 256 * 1024,
            unique_members: true,
            max_depth,
            max_values: 4096,
        },
    )
    .map_err(|e| invalid(e.to_string()))?;
    Ok(value)
}

/// Receipt lateness, after an event's end, that the event walk reads first.
///
/// Thirty minutes covers the settle of a ten-minute bucket (up to 900 s) and the measured write
/// lateness past a bucket close, so most matches are read before the walk continues. It orders
/// the walk only: receipts after it are still read while the scan budget lasts, and the reply
/// reports the boundary as `fast_part_received_before_ms`.
pub(super) const RECEIPT_ALLOWANCE_MS: u64 = 30 * 60 * 1000;

impl Input {
    /// The receipt window the walk reads. A plain query reads the caller's receipt window.
    /// An event window reads from `RECEIPT_ALLOWANCE_MS` before its start, narrowed by the
    /// caller's receipt lower bound, to the caller's receipt upper bound. The walk is ordered by
    /// receipt, so the fast part (receipts up to the event end plus the allowance) is read first
    /// and later receipts follow while the scan budget lasts. Receipts before the lower bound are
    /// not read; the reply states that bound, so a record received earlier is never reported as
    /// absent from a complete answer.
    fn receipt_window(&self) -> Result<(u64, u64)> {
        let Some(interval) = self.event_interval else {
            return Ok((self.options.from, self.options.before));
        };
        let from = self
            .options
            .from
            .max(interval.from.saturating_sub(RECEIPT_ALLOWANCE_MS));
        let before = self.options.before;
        if from >= before {
            return Err(invalid(
                "the event window does not overlap the receipt window given",
            ));
        }
        Ok((from, before))
    }

    pub(super) async fn execute(&self, client: &wire::sparrow::Client) -> Result<Value> {
        let mut call = client.records_search_request();
        let mut input = call.get().init_query();
        input.set_group_by_artifact(self.group_by_artifact);
        let (from, before) = self.receipt_window()?;
        fill_scope_received(input.reborrow().init_scope(), &self.options, from, before)?;
        optional(input.reborrow().init_cursor(), &self.options.cursor);
        optional(input.reborrow().init_text(), &self.text);
        input.set_require_complete_index(self.options.require_complete_index);
        if let Some(interval) = self.event_interval {
            let mut interval_out = input.reborrow().init_event_interval().init_value();
            interval_out
                .reborrow()
                .init_from()
                .set_unix_millis(interval.from);
            interval_out.init_before().set_unix_millis(interval.before);
        }
        let mut fields = input.init_fields(self.fields.len() as u32);
        for (index, field) in self.fields.iter().enumerate() {
            let mut target = fields.reborrow().get(index as u32);
            optional(
                target.reborrow().init_parent_binding(),
                &field.parent_binding,
            );
            optional(target.reborrow().init_parent_path(), &field.parent_path);
            let mut target = target.init_predicate();
            optional(target.reborrow().init_path(), &field.predicate.path);
            optional(target.reborrow().init_lexical(), &field.predicate.lexical);
            optional(target.reborrow().init_decoded(), &field.predicate.decoded);
            if let Some(kind) = &field.predicate.kind {
                target
                    .init_kind()
                    .set_value(parse_kind(kind).map_err(|e| invalid(e.to_string()))?);
            }
        }
        let response = call.send().promise.await?;
        let found = match response.get()?.get_result()?.which()? {
            wire::result::Ok(value) => value?,
            wire::result::Error(error) => return Err(failure(error?)),
        };
        let basis = found.get_time_basis()?;
        let grouped = matches!(
            found.get_artifact_groups()?.which()?,
            wire::optional_artifact_match_groups::Value(_)
        );
        if grouped != self.group_by_artifact {
            return Err(sparrow_client::Error::Protocol(
                "daemon did not honor requested artifact grouping",
            )
            .into());
        }
        if (basis == wire::TimeBasis::EventTime) != self.event_interval.is_some() {
            return Err(super::AgentError { code: "UNSUPPORTED".into(), message: "daemon did not honor the requested time basis; use the matching schema-10 executable".into(), retryable: false });
        }
        let mut reply = render(found)?;
        if let Some(interval) = self.event_interval {
            let (from, before) = self.receipt_window()?;
            // A limited execution is a partial answer: the scan budget ended the receipt walk.
            // The page's next cursor resumes it.
            let possibly_missed = reply["receipt"]["execution"].as_str() == Some("limited");
            let reply = reply
                .as_object_mut()
                .ok_or_else(|| invalid("records reply is not an object"))?;
            reply.insert(
                "receipt_window",
                Value::from(
                    Object::new()
                        .with("event_from_ms", interval.from.to_string())
                        .with("event_before_ms", interval.before.to_string())
                        .with("received_from_ms", from.to_string())
                        .with("received_before_ms", before.to_string())
                        .with(
                            "fast_part_received_before_ms",
                            interval
                                .before
                                .saturating_add(RECEIPT_ALLOWANCE_MS)
                                .to_string(),
                        )
                        .with("receipt_allowance_ms", RECEIPT_ALLOWANCE_MS.to_string())
                        .with("possibly_missed", possibly_missed)
                        .with(
                            "not_covered",
                            format!(
                                "records received before received_from_ms ({from}) are not read by this window, even when their event time is inside it"
                            ),
                        ),
                ),
            );
        }
        Ok(reply)
    }
}

/// The segment route's archive coverage of a search or a context: whether the archive was read, the retention floor,
/// when a part of the scope was not searched, that receipt interval, and the segments that were not read in full.
/// `null` on the database route, which sets none.
pub(super) fn archive_coverage(
    coverage: Option<wire::archive_coverage::Reader<'_>>,
) -> Result<Value> {
    let Some(coverage) = coverage else {
        return Ok(Value::Null);
    };
    let gap = if coverage.get_gap() {
        Object::new()
            .with("from", instant(coverage.get_gap_from()?)?)
            .with("before", instant(coverage.get_gap_before()?)?)
            .into()
    } else {
        Value::Null
    };
    Ok(Object::new()
        .with("origin", coverage.get_origin()?.to_str()?)
        .with("floor", instant(coverage.get_floor()?)?)
        .with("gap", gap)
        .with(
            "damaged",
            coverage
                .get_damaged()?
                .iter()
                .map(|name| Ok(name?.to_str()?.to_owned()))
                .collect::<Result<Vec<_>>>()?,
        )
        .with("damaged_total", coverage.get_damaged_total().to_string())
        .into())
}

pub(super) fn render(found: wire::records_results::Reader<'_>) -> Result<Value> {
    let groups = match found.get_artifact_groups()?.which()? {
        wire::optional_artifact_match_groups::Absent(()) => Value::Null,
        wire::optional_artifact_match_groups::Value(groups) => {
            let mut rendered = Vec::new();
            for group in groups? {
                let indices = group.get_page_indices()?.iter().collect::<Vec<_>>();
                rendered.push(Value::from(
                    Object::new()
                        .with("artifact_id", group.get_artifact_id()?.to_str()?)
                        .with("captured_matches", group.get_captured_matches().to_string())
                        .with("page_indices", Value::array(indices)),
                ));
            }
            Value::array(rendered)
        }
    };
    let basis = found.get_time_basis()?;
    let text = match found.get_text()?.which()? {
        wire::optional_text_results::Absent(()) => Value::Null,
        wire::optional_text_results::Value(value) => Value::from(search::render(value?)?),
    };
    let rows = found
        .get_rows()?
        .iter()
        .map(|row| {
            let fields = row
                .get_fields()?
                .iter()
                .map(|field| {
                    let parent = match field.get_bound_parent()?.which()? {
                        wire::optional_occurrence::Absent(()) => Value::Null,
                        wire::optional_occurrence::Value(value) => Value::from(value.to_string()),
                    };
                    Ok(Object::new()
                        .with("predicate_index", field.get_predicate_index().to_string())
                        .with("occurrence", field.get_occurrence().to_string())
                        .with("path", field.get_path()?.to_str()?)
                        .with("kind", kind_name(field.get_kind()?))
                        .with("source_start", field.get_source_start().to_string())
                        .with("source_end", field.get_source_end().to_string())
                        .with(
                            "parent_binding",
                            optional_value(field.get_parent_binding()?)?,
                        )
                        .with("bound_parent", parent)
                        .into())
                })
                .collect::<Result<Vec<Value>>>()?;
            Ok(Object::new()
                .with("record_id", row.get_record_id()?.to_str()?)
                .with("artifact_id", row.get_artifact_id()?.to_str()?)
                .with("source", row.get_source()?.to_str()?)
                .with("received_at", instant(row.get_received_at()?)?)
                .with("byte_start", row.get_byte_start().to_string())
                .with("byte_end", row.get_byte_end().to_string())
                .with(
                    "diagnostics",
                    crate::codec::render_diagnostic_snapshot(row.get_diagnostics()?)?,
                )
                .with(
                    "event_time",
                    super::source_time::event(row.get_event_time()?)?,
                )
                .with("fields", Value::array(fields))
                .into())
        })
        .collect::<Result<Vec<Value>>>()?;
    let coverage = found.get_event_coverage()?;
    let archive = archive_coverage(
        found
            .has_archive_coverage()
            .then(|| found.get_archive_coverage())
            .transpose()?,
    )?;
    let page = super::catalog::page(found.get_page()?)?;
    Ok(Object::new()
        .with("operation", "records_search")
        .with("artifact_groups", groups)
        .with("page", page)
        .with(
            "event_coverage",
            Object::new()
                .with("evaluated", coverage.get_evaluated().to_string())
                .with("unknown", coverage.get_unknown().to_string())
                .with(
                    "outside_interval",
                    coverage.get_outside_interval().to_string(),
                )
                .with("membership_complete", coverage.get_membership_complete()),
        )
        .with("archive_coverage", archive)
        .with("receipt", receipt(found.get_receipt()?)?)
        .with(
            "time_basis",
            match basis {
                wire::TimeBasis::ReceivedAt => "received_at",
                wire::TimeBasis::EventTime => "event_time",
            },
        )
        .with("field_visits", found.get_field_visits().to_string())
        .with(
            "qualified_records",
            super::render_count(found.get_qualified_records()?)?,
        )
        .with(
            "known_qualified_records",
            found.get_known_qualified_records().to_string(),
        )
        .with(
            "event_time_fallback",
            found.get_event_time_fallback().to_string(),
        )
        .with("rows", Value::array(rows))
        .with("text", text)
        .into())
}

#[cfg(test)]
mod tests {
    use super::{Value, render, wire};

    /// Render a segment-route answer: a record that is the second page of a cut scan.
    fn rendered(fill: impl FnOnce(wire::records_results::Builder<'_>)) -> Value {
        let mut message = capnp::message::Builder::new_default();
        let mut root = message.init_root::<wire::records_results::Builder<'_>>();
        root.reborrow().init_qualified_records().set_known(0);
        root.reborrow().init_artifact_groups().set_absent(());
        root.reborrow().init_text().set_absent(());
        root.reborrow()
            .init_page()
            .init_next_cursor()
            .set_absent(());
        fill(root);
        let reader = message
            .get_root_as_reader::<wire::records_results::Reader<'_>>()
            .unwrap();
        render(reader).unwrap()
    }

    /// INVARIANT: a segment-route answer reports the interval before the retention floor that no
    /// search covered, so a record retired to the archive is a named gap and not an absence; an
    /// answer with no gap reports the floor and no interval; the database route reports none.
    #[test]
    fn a_gap_before_the_retention_floor_is_rendered_and_absence_is_not_one() {
        let gap = rendered(|mut root| {
            let mut coverage = root.reborrow().init_archive_coverage();
            coverage.set_origin("local");
            coverage.reborrow().init_floor().set_unix_millis(2000);
            coverage.set_gap(true);
            coverage.reborrow().init_gap_from().set_unix_millis(1000);
            coverage.reborrow().init_gap_before().set_unix_millis(2000);
        });
        let coverage = &gap["archive_coverage"];
        assert_eq!(coverage["origin"].as_str(), Some("local"));
        assert_eq!(coverage["floor"].as_str(), Some("1970-01-01T00:00:02Z"));
        assert_eq!(
            coverage["gap"]["from"].as_str(),
            Some("1970-01-01T00:00:01Z")
        );
        assert_eq!(
            coverage["gap"]["before"].as_str(),
            Some("1970-01-01T00:00:02Z")
        );
        let covered = rendered(|mut root| {
            let mut coverage = root.reborrow().init_archive_coverage();
            coverage.set_origin("local");
            coverage.reborrow().init_floor().set_unix_millis(2000);
        });
        assert!(covered["archive_coverage"]["gap"].is_null());
        assert!(rendered(|_| {})["archive_coverage"].is_null());
    }
}
