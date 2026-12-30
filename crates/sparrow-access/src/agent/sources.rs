// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! One source-list client and renderer shared by CLI and MCP.

use super::{Result, failure, invalid, optional, optional_value, wire};
use purrdf_lex::json::{Object, Value};

pub(crate) struct Input {
    pub store: String,
    pub query: sparrow_core::SourceRead,
}
impl Input {
    pub(super) fn parse(args: &[String]) -> Result<Self> {
        let store = args
            .first()
            .ok_or_else(|| invalid("sources requires STORE_ID"))?
            .clone();
        let mut query = sparrow_core::SourceRead::default();
        let (mut from, mut before) = (None, None);
        let mut fields = args[1..].iter();
        while let Some(flag) = fields.next() {
            let value = fields
                .next()
                .ok_or_else(|| invalid(format!("missing value for {flag}")))?;
            match flag.as_str() {
                "--received-from" => from = Some(value.clone()),
                "--received-before" => before = Some(value.clone()),
                _ if super::catalog::option(
                    flag,
                    value,
                    &mut query.selector.source,
                    &mut query.cursor,
                    &mut query.page_size,
                    &mut query.scan_budget,
                )? => {}
                _ => return Err(invalid(format!("unknown source list option: {flag}"))),
            }
        }
        query.selector.received = interval(from.as_deref(), before.as_deref())?;
        Ok(Self { store, query })
    }
    pub(super) async fn execute(&self, client: &wire::sparrow::Client) -> Result<Value> {
        sparrow_client::Discovery::fetch(client).await?;
        let mut request = client.sources_list_request();
        let mut query = request.get().init_query();
        query.set_store_id(&self.store);
        query.set_schema_version(sparrow_client::SCHEMA_VERSION);
        optional(query.reborrow().init_source(), &self.query.selector.source);
        optional(query.reborrow().init_cursor(), &self.query.cursor);
        query.set_page_size(
            u32::try_from(self.query.page_size).map_err(|_| invalid("page-size exceeds UInt32"))?,
        );
        query.set_scan_budget(
            u32::try_from(self.query.scan_budget)
                .map_err(|_| invalid("scan-budget exceeds UInt32"))?,
        );
        if let Some((from, before)) = self.query.selector.received {
            let mut window = query.init_received();
            window.reborrow().init_from().set_unix_millis(from);
            window.init_before().set_unix_millis(before);
        }
        let response = request.send().promise.await?;
        let page = match response.get()?.get_result()?.which()? {
            wire::result::Ok(value) => value?,
            wire::result::Error(error) => return Err(failure(error?)),
        };
        render(page)
    }
}

/// The receipt interval of two RFC 3339 instants, given together or not at all.
pub(super) fn interval(from: Option<&str>, before: Option<&str>) -> Result<Option<(u64, u64)>> {
    let instant =
        |text| sparrow_core::parse_instant(text).map_err(|error| invalid(error.to_string()));
    match (from, before) {
        (None, None) => Ok(None),
        (Some(from), Some(before)) => Ok(Some((instant(from)?, instant(before)?))),
        _ => Err(invalid(
            "a source listing takes received-from and received-before together",
        )),
    }
}

pub(super) fn render(page: wire::source_list_page::Reader<'_>) -> Result<Value> {
    let mut rows = Vec::new();
    for row in page.get_rows()? {
        let mut watches = Vec::new();
        for watch in row.get_watches()? {
            watches.push(Value::from(
                Object::new()
                    .with("watch_id", watch.get_watch_id()?.to_str()?)
                    .with("revision", watch.get_revision().to_string())
                    .with("enabled", watch.get_enabled()),
            ));
        }
        rows.push(Value::from(
            Object::new()
                .with(
                    "syslog_listener_ids",
                    row.get_syslog_listener_ids()?
                        .iter()
                        .map(|id| Ok(id?.to_str()?.to_owned()))
                        .collect::<Result<Vec<_>>>()?,
                )
                .with(
                    "tail_generation_ids",
                    row.get_tail_generation_ids()?
                        .iter()
                        .map(|id| Ok(id?.to_str()?.to_owned()))
                        .collect::<Result<Vec<_>>>()?,
                )
                .with("source_id", row.get_source_id()?.to_str()?)
                .with("rdf_iri", row.get_rdf_iri()?.to_str()?)
                .with(
                    "complete_artifacts",
                    row.get_complete_artifacts().to_string(),
                )
                .with("fragment_parents", row.get_fragment_parents().to_string())
                .with("retained_records", row.get_retained_records().to_string())
                .with(
                    "retained_payload_bytes",
                    super::render_count(row.get_retained_payload_bytes()?)?,
                )
                .with(
                    "time_profile_id",
                    optional_value(row.get_time_profile_id()?)?,
                )
                .with(
                    "diagnostic_profile_id",
                    optional_value(row.get_diagnostic_profile_id()?)?,
                )
                .with("continuity_unknown", row.get_continuity_unknown())
                .with(
                    "received",
                    if row.has_received() {
                        let held = row.get_received()?;
                        Object::new()
                            .with("from", super::instant(held.get_from()?)?)
                            .with("before", super::instant(held.get_before()?)?)
                            .into()
                    } else {
                        Value::Null
                    },
                )
                .with("watches", Value::array(watches)),
        ));
    }
    let gaps = if page.has_gaps() {
        let gaps = page.get_gaps()?;
        Object::new()
            .with(
                "inaccessible",
                gaps.get_inaccessible()?
                    .iter()
                    .map(|name| Ok(name?.to_str()?.to_owned()))
                    .collect::<Result<Vec<_>>>()?,
            )
            .with(
                "inaccessible_total",
                gaps.get_inaccessible_total().to_string(),
            )
            .with("unread_before", gaps.get_unread_before().to_string())
            .into()
    } else {
        Value::Null
    };
    let damaged = page
        .get_damaged()?
        .iter()
        .map(|name| Ok(name?.to_str()?.to_owned()))
        .collect::<Result<Vec<_>>>()?;
    let mut out = super::catalog::receipt(page.get_receipt()?)?;
    // A damaged or unread segment, or an unlisted archive, can hold records that no count includes.
    let unread_gap = page.has_gaps() && {
        let gaps = page.get_gaps()?;
        gaps.get_inaccessible_total() > 0 || gaps.get_unread_before() > 0
    };
    if page.get_damaged_total() > 0 || unread_gap {
        out = super::catalog::completeness(out, false, page.get_receipt()?.get_scanned());
    }
    Ok(out
        .with("gaps", gaps)
        .with("damaged", damaged)
        .with("damaged_total", page.get_damaged_total().to_string())
        .with("operation", "sources_list")
        .with("rows", Value::array(rows))
        .with("profile_ids", Value::array(["sparrow-source-catalog-v1"]))
        .into())
}
