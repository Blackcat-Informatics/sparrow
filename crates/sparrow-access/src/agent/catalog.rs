// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Shared rendering of immutable catalog receipts.

use super::{Result, instant, optional_value, wire};
use purrdf_lex::json::{Object, Value};

pub(super) fn receipt(value: wire::catalog_read_receipt::Reader<'_>) -> Result<Object> {
    let next = optional_value(value.get_next_cursor()?)?;
    // A build page is not a result: its zero total and empty rows count nothing yet.
    let built = !value.has_build();
    let object = match build(value)? {
        Some(build) => Object::new().with("build", build),
        None => Object::new(),
    };
    let object = object
        .with("store_id", value.get_store_id()?.to_str()?)
        .with("snapshot_id", value.get_snapshot_id()?.to_str()?)
        .with("as_of", instant(value.get_as_of()?)?)
        .with("lease_expires_at", instant(value.get_lease_expires_at()?)?)
        .with("total_items", value.get_total_items().to_string())
        .with("page_start", value.get_page_start().to_string())
        .with("has_more", next != Value::Null)
        .with("next_cursor", next);
    Ok(completeness(object, built, value.get_scanned())
        .with(
            "limits",
            Object::new()
                .with("page_size", u64::from(value.get_page_size()))
                .with("scan_budget", u64::from(value.get_scan_budget()))
                .with("page_bytes", sparrow_core::PIN_READ_PAGE_BYTES as u64),
        )
        .with("stop_reason", Value::Null))
}

/// State in `object` whether the answer holds everything it was asked for.
pub(super) fn completeness(object: Object, whole: bool, scanned: u64) -> Object {
    object
        .with(
            "execution_status",
            if whole { "complete" } else { "partial" },
        )
        .with(
            "answer_certainty",
            if whole { "exact" } else { "incomplete" },
        )
        .with(
            "coverage",
            Object::new()
                .with("catalog_complete", whole)
                .with("scanned", scanned.to_string()),
        )
}

/// A listing build's progress, absent on a page that carries its capture's rows (#158). A
/// page with a build has no rows; `next_cursor` resumes the same build.
fn build(value: wire::catalog_read_receipt::Reader<'_>) -> Result<Option<Value>> {
    if !value.has_build() {
        return Ok(None);
    }
    let build = value.get_build()?;
    Ok(Some(
        Object::new()
            .with("read", build.get_read().to_string())
            .with(
                "total",
                if build.get_total_pending() {
                    "counting".to_owned()
                } else {
                    build.get_total().to_string()
                },
            )
            .into(),
    ))
}

/// Pagination metadata is separate from the query's semantic certainty and coverage.
pub(super) fn page(value: wire::catalog_read_receipt::Reader<'_>) -> Result<Object> {
    let mut page = receipt(value)?;
    page.remove("execution_status");
    page.remove("answer_certainty");
    page.remove("coverage");
    Ok(page)
}

/// Parse the shared CLI options for bounded catalog captures.
pub(super) fn option(
    flag: &str,
    value: &str,
    source: &mut Option<String>,
    cursor: &mut Option<String>,
    page_size: &mut usize,
    scan_budget: &mut usize,
) -> Result<bool> {
    match flag {
        "--source" => *source = Some(value.to_owned()),
        "--cursor" => *cursor = Some(value.to_owned()),
        "--page-size" => {
            *page_size = value
                .parse()
                .map_err(|_| super::invalid("page-size requires an integer"))?
        }
        "--scan-budget" => {
            *scan_budget = value
                .parse()
                .map_err(|_| super::invalid("scan-budget requires an integer"))?
        }
        _ => return Ok(false),
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INVARIANT: a page of an unfinished listing build never reads as an exact empty catalog,
    /// and a delivered page reads as exact.
    #[test]
    fn an_unfinished_build_page_is_partial_and_incomplete() {
        for (building, status, certainty) in [
            (true, "partial", "incomplete"),
            (false, "complete", "exact"),
        ] {
            let mut message = capnp::message::Builder::new_default();
            let mut page = message.init_root::<wire::catalog_read_receipt::Builder<'_>>();
            page.reborrow().init_next_cursor().set_absent(());
            page.reborrow().init_as_of();
            page.reborrow().init_lease_expires_at();
            if building {
                page.init_build();
            }
            let reader = message
                .get_root_as_reader::<wire::catalog_read_receipt::Reader<'_>>()
                .unwrap();
            let rendered = receipt(reader).unwrap();
            let field = |name: &str| rendered.get(name).unwrap().clone();
            assert_eq!(field("execution_status").as_str(), Some(status));
            assert_eq!(field("answer_certainty").as_str(), Some(certainty));
            assert_eq!(
                field("coverage")["catalog_complete"].as_bool(),
                Some(!building)
            );
        }
    }
}
