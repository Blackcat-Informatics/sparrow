// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Schema and annotation registry for implemented operations only.

use purrdf_lex::json::{Object, Value};

const TOOLS: &[(&str, &str)] = &[
    (
        "sparql_explain",
        "Measure a native read-only SPARQL request with its typed bindings and finite governors over one immutable retained scope. Returns the original native charge profile, structured plan/node counters, estimates, physical strategies and independent source/coverage receipts. A stopped ledger is measured work, not certified query answers. Shares query result admission, result_next, result_release and the absolute one-minute lease. Remote requests are disabled.",
    ),
    (
        "correlate",
        "Run fixed native governed correlation recipes over one immutable scope: equal declared trace/span values, shared sources or co-occurrence in an explicit receipt/event-time interval. Returns both supporting record IDs, source byte spans and the original native certainty/coverage receipt. Equal identifiers and temporal co-occurrence do not establish causality or global span identity. Missing interpretations degrade coverage; strict mode refuses them. Resume with result_next without recapturing seeds.",
    ),
    (
        "sparql_query",
        "Execute native read-only SELECT, ASK, CONSTRUCT or DESCRIBE over an admitted immutable retained record scope. Typed bindings use PurRDF canonical term JSON. Native complete/certain/at-most/unknown certificates and source coverage remain separate from paging. Remote requests are disabled. Resume using result_next; reading never renews the one-minute result lease.",
    ),
    (
        "retention_metrics",
        "Read a complete admitted logical raw-payload account: oldest retained receipt, effective window, unique live/pin-held/retirable/private-owner bytes. Without a segment store the counts share one catalog instant. With a segment store, intake continues during the read: the segment records on the store's own disk are counted as they are read, not at one instant, and as_of covers the newest one counted. An account waits up to 5 seconds for the closed segments that are not yet read, and is refused with a retryable RESOURCE_LIMIT that says it is not yet built when they are not read in that time; call again. This happens after a daemon start and after a segment closes. No maintenance, pin renewal or physical reclamation is performed or certified. Admission and integrity failures return no partial account.",
    ),
    (
        "ingest_get",
        "Read one bounded catalog instant for an original upload/direct request, opaque import or producer handoff: staging, preparation, native index coverage, original acceptance and synchronized source removal. Exactly one selector is required. This read never advances intake, renews evidence or flushes buffered writes.",
    ),
    (
        "result_release",
        "Release a captured result replay lease and its memory; future continuations expire. Does not release evidence pins or remove stored records.",
    ),
    (
        "watch_handoff",
        "Admit an immutable completed source for durable claim and deletion; a tail target acknowledges its original producer-finished checkpoint without reimporting records.",
    ),
    (
        "watch_claim_retire",
        "Administration: retire one consume claim that can never complete, recording the authenticated caller, the time and the reason. Refused unless the claim is pending, its claimed private source is missing and it never published. The claim leaves pending_claims and status and watch listings keep it as retired-unrecoverable. Irreversible; the source bytes it names are already gone.",
    ),
    (
        "watch_handoff_get",
        "Read original source retirement progress using the exact saved handoff intent; only removed confirms synchronized deletion.",
    ),
    (
        "file_finish",
        "Durably admit an immutable producer assertion for a held file generation, then drain through its final size; source files remain retained and admission alone is not completion.",
    ),
    (
        "file_finish_get",
        "Read original completion progress using the unchanged admitted intent; retries never recapture files or refresh acceptance clocks.",
    ),
    (
        "file_generation_get",
        "Read a durable file-generation checkpoint and original raw path/namespace declaration; accepted prefixes do not certify whole-file capture or producer continuity.",
    ),
    (
        "syslog_listener_get",
        "Read a currently configured syslog listener under its exact store/source: framing, bounds, binding and process-scoped observed counters. Continuity and UDP kernel loss remain unknown; counters reset on restart.",
    ),
    (
        "payload_lookup",
        "Read which held artifacts carry one payload id (blake3: and the 64-hex digest of an artifact's bytes), one page by artifact id. answer_certainty is exact once the payload-index migration is complete; while it runs, every listed artifact is held and an unlisted one is unknown, not absent. An artifact leaves the index when it is evicted or its entry is deleted.",
    ),
    (
        "result_next",
        "Resume the captured operation, scope and limits from a cursor; reading never renews its lease or evidence retention. A live artifact listing reads its next page of the per-source index under a new lease.",
    ),
    (
        "sources_list",
        "Page an immutable capture of exact intake keys, retained occurrence counts from per-source counter rows, mapping IDs, file-generation checkpoint IDs and configured watch/syslog listener bindings; continuity remains explicitly unknown. While the source-summary migration runs, and on a segment store, whose counts come from a scan of the segments, a page may have no rows and a build object (read and total catalog entries): the capture is still being built, answer_certainty is incomplete, and next_cursor resumes it. Call again with next_cursor before lease_expires_at, for example every 30 seconds, until a page has no build; after RESULT_EXPIRED start again without a cursor, and the segments counted so far are not read again. With received_from and received_before, given together, a segment store lists only the sources with records received in that interval, local or archived: retained_records counts those records, received is the interval they cover, retained_payload_bytes is null, and gaps names the segments that could not be read. damaged and damaged_total name the segments that hold less than the store published and, without an interval, those that could not be read or parsed; answer_certainty is then incomplete.",
    ),
    (
        "artifacts_list",
        "Page eligible complete artifacts and surviving parent provenance: an explicit scope pages one immutable capture, and a live listing reads pages of the per-source index, ordered by source key, then original receipt, then ID, that count delivered rows until the last page. In the live listing, original receipt-time filters find reclaimed parents at their indexed receipt, without origin metadata; an explicit scope still refuses a receipt filter that meets a parent with no origin. While an online migration seeds the index or rebuilds the source timeline cache, the live listing adds the rows the migration still owes and reads reclaimed parents' records from the primary time index, so it lists the same rows as after the migration; a page may then have no rows and a build object (read and total entries) while its window of owed rows is read, and next_cursor resumes it.",
    ),
    (
        "diagnostic_define",
        "Durably bind immutable explicit JSON pointer mappings for service, host, severity and trace/span IDs; existing records are never reinterpreted.",
    ),
    (
        "diagnostic_get",
        "Read an immutable diagnostic source mapping or explicit absence.",
    ),
    (
        "flush",
        "Synchronize through a specified current-session acceptance fence; earlier sessions and future sequences are refused.",
    ),
    (
        "source_time_define",
        "Durably bind one immutable source timestamp extraction: an explicit JSON pointer or a bounded native whole-record log capture, with a declared representation. Applies to future ingestions; identical retries are idempotent and conflicting mappings are refused.",
    ),
    (
        "source_time_get",
        "Read a declared source timestamp mapping or explicit absence.",
    ),
    (
        "records_tail",
        "Follow the records a segment store accepts, in one bounded window. With after set to a held record_id, first return the matching records held after it, then live ones, each once and in store order. Pass next_after as after in the next call. Without after the window starts at the live edge, and so does the next call while next_after is null. gaps names records lost to a full buffer, and its after is the record to resume from to read them again. While replay_complete is false, records held after the last row can still match; use a longer wait_seconds or records_search. A position that is not held is refused. Read a row without data with bytes_read.",
    ),
    (
        "records_search",
        "Intersect field predicates within one record before optional native text ranking; explicit acceptance-time scope and native parent bindings.",
    ),
    (
        "pins_list",
        "List active collection metadata in bounded pages over one immutable 60-second catalog capture; cursors never renew protection.",
    ),
    (
        "pin_get",
        "Resolve exactly one collection name or stable ID and page its captured direct members/revision; later pages preserve that capture after mutations.",
    ),
    (
        "capabilities",
        "Discover running store identity, limits and implemented tools.",
    ),
    (
        "status",
        "Read current storage identity, limits, counters and online migrations. While counts is pending, live_records, unique_payload_chunks and unique_json_projections are not totals. live_records includes the records of a segment store; unique_payload_chunks and unique_json_projections count database rows, which segment records do not have. A migration total reads counting while its counters seed.",
    ),
    (
        "keys_list",
        "Discover JSON pointers and kinds in an acceptance-time scope, optionally at one exact RFC 6901 path; preserve duplicate occurrences, record presence and coverage.",
    ),
    (
        "values_search",
        "Find exact JSON pointer/kind/lexical/decoded values; predicates intersect on the same occurrence.",
    ),
    (
        "text_search",
        "Rank persisted native lexical postings matching any query term; returns ranking corpus, source spans and coverage.",
    ),
    (
        "artifact_get",
        "Read a concrete complete artifact's metadata; retained records do not substitute for an expired artifact.",
    ),
    (
        "records_context",
        "Fetch retained neighbors ordered by acceptance time and record ID, from the anchor's source for a record: identity and from every source for a segment: identity; reports observed retirement gaps and unknown producer continuity. For a segment: identity, archive_coverage.gap is the interval in which neighbors can be missing because the archive was not read or a segment is damaged, and archive_coverage.damaged and damaged_total name the damaged segments. While the source-context migration rebuilds the source timeline cache, reads the primary time index instead and returns the same neighbors.",
    ),
    (
        "rdf_inspect",
        "Inspect persisted native RDF projection state, graph references and distinct stream row counts for a retained record.",
    ),
    (
        "record_get",
        "Read one concrete record's metadata and artifact-relative byte bounds.",
    ),
    (
        "bytes_read",
        "Read at most 1 MiB of exact artifact/record bytes or a completed file-generation range; whole-file reads require the entire retained cover.",
    ),
    (
        "pin",
        "Durably protect concrete artifact/record IDs for a finite duration, using a stable retry identity.",
    ),
    (
        "pin_renew",
        "Durably extend a stable active pin without changing members; optional decimal revision guards concurrent changes and retries preserve the original receipt.",
    ),
    (
        "pin_release",
        "Durably release only the named stable pin identity; other protection remains active.",
    ),
];

pub(crate) fn known(name: &str) -> bool {
    TOOLS.iter().any(|(tool, _)| *tool == name)
}

/// HTTP deliberately admits only named log inspection and search operations.
pub(crate) fn http_read(name: &str) -> bool {
    matches!(
        name,
        "status"
            | "sources_list"
            | "artifacts_list"
            | "artifact_get"
            | "records_search"
            | "records_tail"
            | "records_context"
            | "record_get"
            | "bytes_read"
            | "keys_list"
            | "values_search"
            | "text_search"
            | "sparql_query"
            | "sparql_explain"
            | "correlate"
            | "result_next"
            | "rdf_inspect"
            | "payload_lookup"
    )
}

fn string() -> Value {
    Object::new().with("type", "string").into()
}
fn integer(maximum: u64) -> Value {
    Object::new()
        .with("type", "integer")
        .with("minimum", 1_u64)
        .with("maximum", maximum)
        .into()
}

pub(crate) fn definitions() -> Value {
    definitions_for(|_| true)
}

pub(crate) fn definitions_for(allowed: impl Fn(&str) -> bool) -> Value {
    let tools = TOOLS.iter().filter(|(name, _)| allowed(name));
    Value::array(tools.map(|(name, description)| -> Value {
        if *name == "sparql_query" || *name == "sparql_explain" || *name == "correlate" {
            return Object::new()
                .with("name", *name)
                .with("description", *description)
                .with(
                    "inputSchema",
                    if *name == "correlate" {
                        super::super::correlation::schema()
                    } else {
                        super::super::sparql::schema()
                    },
                )
                .with("outputSchema", Object::new().with("type", "object"))
                .with(
                    "annotations",
                    Object::new()
                        .with("readOnlyHint", true)
                        .with("destructiveHint", false)
                        .with("idempotentHint", true)
                        .with("openWorldHint", false),
                )
                .into();
        }
        let mut properties = Object::new();
        let mut required = Vec::new();
        if [
            "file_finish",
            "file_finish_get",
            "watch_handoff",
            "watch_handoff_get",
        ]
        .contains(name)
        {
            let seconds: Value = Object::new().with("type", "integer").into();
            let nanos: Value = Object::new()
                .with("type", "integer")
                .with("minimum", 0_u32)
                .with("maximum", 999_999_999_u32)
                .into();
            properties = properties
                .with("store_id", string())
                .with("request_id", string())
                .with("watch_revision", string())
                .with(
                    "observed",
                    Object::new()
                        .with("type", "object")
                        .with("additionalProperties", false)
                        .with(
                            "required",
                            vec![
                                "device",
                                "inode",
                                "byte_length",
                                "modified_seconds",
                                "modified_nanos",
                                "changed_seconds",
                                "changed_nanos",
                            ],
                        )
                        .with(
                            "properties",
                            Object::new()
                                .with("device", string())
                                .with("inode", string())
                                .with("byte_length", string())
                                .with("modified_seconds", seconds.clone())
                                .with("modified_nanos", nanos.clone())
                                .with("changed_seconds", seconds)
                                .with("changed_nanos", nanos),
                        ),
                );
            required.extend(["store_id", "request_id", "watch_revision", "observed"]);
            if ["file_finish", "file_finish_get"].contains(name) {
                properties = properties.with("generation_id", string());
                required.push("generation_id");
            } else {
                properties = properties
                    .with("watch", string())
                    .with("relative_path_hex", string())
                    .with("tail_generation_id", string());
                required.extend(["watch", "relative_path_hex"]);
            }
        }
        if *name == "retention_metrics" {
            properties = properties
                .with("store_id", string())
                .with("max_visits", integer(100000))
                .with("catalog_bytes", integer(33554432))
                .with("payload_bytes", integer(1073741824));
            required.push("store_id");
        }
        if *name == "ingest_get" {
            properties = properties
                .with("store_id", string())
                .with("import_id", string())
                .with("request_id", string())
                .with("handoff_request_id", string())
                .with("scan_budget", integer(100000))
                .with("catalog_bytes", integer(33554432));
            required.push("store_id");
        }
        if *name == "watch_claim_retire" {
            properties = properties
                .with("store_id", string())
                .with("watch", string())
                .with("claim_id", string())
                .with("reason", string());
            required.extend(["store_id", "watch", "claim_id", "reason"]);
        }
        if *name == "file_generation_get" {
            properties = properties
                .with("store_id", string())
                .with("generation_id", string());
            required.extend(["store_id", "generation_id"]);
        }
        if *name == "syslog_listener_get" {
            properties = properties
                .with("store_id", string())
                .with("source", string())
                .with("listener_id", string());
            required.extend(["store_id", "source", "listener_id"]);
        }
        if *name == "payload_lookup" {
            properties = properties
                .with("store_id", string())
                .with("payload_id", string())
                .with("request_id", string())
                .with("attempt", string())
                .with("from_ms", string())
                .with("to_ms", string())
                .with("page_size", integer(1000))
                .with(
                    "cursor",
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            required.extend(["store_id"]);
        }
        if *name == "result_next" {
            properties = properties
                .with("store_id", string())
                .with("cursor", string());
            required.extend(["store_id", "cursor"]);
        }
        if *name == "result_release" {
            properties = properties
                .with("store_id", string())
                .with("snapshot_id", string());
            required.extend(["store_id", "snapshot_id"]);
        }
        if ["artifacts_list", "sources_list"].contains(name) {
            properties = properties
                .with("store_id", string())
                .with("page_size", integer(1000))
                .with("scan_budget", integer(100000));
            for field in ["source", "received_from", "received_before", "cursor"] {
                properties = properties.with(
                    field,
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            }
            if *name == "artifacts_list" {
                properties = properties
                    .with("scope", super::super::selection::schema())
                    .with(
                        "require_complete_index",
                        Object::new().with("type", "boolean"),
                    );
            }
            required.push("store_id");
        }
        if *name == "flush" {
            properties = properties
                .with("store_id", string())
                .with("session_id", string())
                .with("sequence", string());
            required.extend(["store_id", "session_id", "sequence"]);
        }
        if [
            "keys_list",
            "values_search",
            "text_search",
            "records_search",
            "records_context",
        ]
        .contains(name)
        {
            for field in ["source", "received_from", "received_before"] {
                properties = properties.with(
                    field,
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            }
            properties = properties
                .with("scope", super::super::selection::schema())
                .with(
                    "require_complete_index",
                    Object::new().with("type", "boolean"),
                )
                .with("limit", integer(1000))
                .with("scan_budget", integer(100000));
        }
        if [
            "records_search",
            "text_search",
            "keys_list",
            "values_search",
        ]
        .contains(name)
        {
            properties = properties.with("page_size", integer(1000)).with(
                "cursor",
                Object::new().with("type", Value::array(["string", "null"])),
            );
        }
        if *name == "records_tail" {
            for field in [
                "after",
                "source",
                "severity_floor",
                "text",
                "path",
                "kind",
                "lexical",
                "decoded",
            ] {
                properties = properties.with(
                    field,
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            }
            properties = properties
                .with("store_id", string())
                .with(
                    "hosts",
                    Object::new().with("type", "array").with("items", string()),
                )
                .with(
                    "limit",
                    integer(super::super::follow::MAX_WINDOW_RECORDS.into()),
                )
                .with(
                    "wait_seconds",
                    integer(super::super::follow::MAX_WAIT_SECONDS.into()),
                );
            required.push("store_id");
        }
        if *name == "keys_list" {
            properties = properties.with(
                "path",
                Object::new()
                    .with("type", Value::array(["string", "null"]))
                    .with("maxLength", sparrow_core::JSON_QUERY_PATH_BYTES as u64),
            );
        }
        if *name == "values_search" {
            for field in ["path", "kind", "lexical", "decoded"] {
                properties = properties.with(
                    field,
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            }
        }
        if ["diagnostic_define", "diagnostic_get"].contains(name) {
            properties = properties.with("source", string());
            required.push("source");
            if *name == "diagnostic_define" {
                let mut mapping = Object::new();
                for field in ["service", "host", "severity", "trace_id", "span_id"] {
                    mapping = mapping.with(field, string());
                }
                properties = properties.with(
                    "mappings",
                    Object::new()
                        .with("type", "object")
                        .with("additionalProperties", false)
                        .with("minProperties", 1_u64)
                        .with("properties", mapping),
                );
                required.push("mappings");
            }
        }
        if ["source_time_define", "source_time_get"].contains(name) {
            properties = properties.with("source", string());
            required.push("source");
            if *name == "source_time_define" {
                properties = properties.with("path", string()).with(
                    "representation",
                    Object::new().with("type", "string").with(
                        "enum",
                        Value::array(["rfc3339", "unix_millis", "unix_seconds"]),
                    ),
                );
                properties = properties.with(
                    "log_capture",
                    Object::new()
                        .with("type", "object")
                        .with("additionalProperties", false)
                        .with("required", vec!["pattern", "group"])
                        .with(
                            "properties",
                            Object::new()
                                .with(
                                    "pattern",
                                    Object::new()
                                        .with("type", "string")
                                        .with("maxLength", 4096_u32),
                                )
                                .with(
                                    "group",
                                    Object::new()
                                        .with("type", "integer")
                                        .with("minimum", 0_u32)
                                        .with("maximum", 32_u32),
                                )
                                .with(
                                    "flags",
                                    Object::new().with("enum", vec!["", "i", "s", "is", "si"]),
                                ),
                        ),
                );
                required.push("representation");
            }
        }
        if *name == "records_search" {
            properties =
                properties.with("group_by_artifact", Object::new().with("type", "boolean"));
            for field in ["event_from", "event_before"] {
                properties = properties.with(
                    field,
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            }
            let mut field_properties = Object::new();
            for field in [
                "path",
                "kind",
                "lexical",
                "decoded",
                "parent_binding",
                "parent_path",
            ] {
                field_properties = field_properties.with(
                    field,
                    Object::new().with("type", Value::array(["string", "null"])),
                );
            }
            properties = properties
                .with(
                    "text",
                    Object::new().with("type", Value::array(["string", "null"])),
                )
                .with(
                    "fields",
                    Object::new()
                        .with("type", "array")
                        .with("maxItems", 32_u64)
                        .with(
                            "items",
                            Object::new()
                                .with("type", "object")
                                .with("additionalProperties", false)
                                .with("properties", field_properties),
                        ),
                );
        }
        if *name == "text_search" {
            properties = properties.with("text", string());
            required.push("text");
        }
        if [
            "artifact_get",
            "record_get",
            "bytes_read",
            "pin",
            "pin_release",
            "pin_renew",
            "pin_get",
            "pins_list",
            "records_context",
            "rdf_inspect",
        ]
        .contains(name)
        {
            properties = properties.with("store_id", string());
            required.push("store_id");
        }
        if [
            "artifact_get",
            "record_get",
            "bytes_read",
            "records_context",
            "rdf_inspect",
        ]
        .contains(name)
        {
            properties = properties.with("id", string());
            required.push("id");
        }
        if *name == "records_context" {
            let count = Object::new()
                .with("type", "integer")
                .with("minimum", 0_u64)
                .with("maximum", 999_u64);
            properties = properties
                .with("before", count.clone())
                .with("after", count)
                .with(
                    "ordering",
                    Object::new()
                        .with("type", "string")
                        .with("enum", Value::array(["received_at_record_id"])),
                );
        }
        if *name == "bytes_read" {
            properties = properties
                .with(
                    "offset",
                    Object::new()
                        .with("type", "string")
                        .with("pattern", "^[0-9]+$"),
                )
                .with(
                    "length",
                    Object::new()
                        .with("type", "integer")
                        .with("minimum", 0_u64)
                        .with("maximum", 1048576_u64),
                )
                .with(
                    "encoding",
                    Object::new()
                        .with("type", "string")
                        .with("enum", Value::array(["base64", "utf8"])),
                );
            required.extend(["offset", "length"]);
        }
        if ["pin", "pin_release", "pin_renew"].contains(name) {
            properties = properties.with("request_id", string());
            required.push("request_id");
        }
        if *name == "pin" {
            properties = properties
                .with("name", string())
                .with("days", integer(u64::from(u32::MAX)))
                .with(
                    "targets",
                    Object::new()
                        .with("type", "array")
                        .with("items", string())
                        .with("minItems", 1_u64)
                        .with("maxItems", 10000_u64),
                );
            required.extend(["name", "days", "targets"]);
        }
        if ["pin_release", "pin_renew"].contains(name) {
            properties = properties.with("pin_id", string());
            required.push("pin_id");
        }
        if *name == "pin_renew" {
            properties = properties.with("days", integer(u64::from(u32::MAX))).with(
                "expected_revision",
                Object::new()
                    .with("type", "string")
                    .with("pattern", "^[0-9]+$"),
            );
            required.push("days");
        }
        if ["pin_get", "pins_list"].contains(name) {
            properties = properties
                .with(
                    "cursor",
                    Object::new().with("type", Value::array(["string", "null"])),
                )
                .with("page_size", integer(1000))
                .with("scan_budget", integer(100000));
        }
        if *name == "pin_get" {
            properties = properties.with("pin_id", string()).with("name", string());
        }
        let mut schema = Object::new()
            .with("type", "object")
            .with("properties", properties)
            .with("required", Value::array(required))
            .with("additionalProperties", false);
        if ["pin_get", "source_time_define"].contains(name) {
            let alternatives = if *name == "pin_get" {
                ["pin_id", "name"]
            } else {
                ["path", "log_capture"]
            };
            schema = schema.with(
                "oneOf",
                Value::array([
                    Value::from(Object::new().with("required", Value::array([alternatives[0]]))),
                    Value::from(Object::new().with("required", Value::array([alternatives[1]]))),
                ]),
            );
        }
        if *name == "ingest_get" {
            schema = schema.with(
                "oneOf",
                Value::array([
                    Value::from(Object::new().with("required", Value::array(["import_id"]))),
                    Value::from(Object::new().with("required", Value::array(["request_id"]))),
                    Value::from(
                        Object::new().with("required", Value::array(["handoff_request_id"])),
                    ),
                ]),
            );
        }
        Object::new()
            .with("name", *name)
            .with("description", *description)
            .with("inputSchema", schema)
            .with("outputSchema", Object::new().with("type", "object"))
            .with(
                "annotations",
                Object::new()
                    .with(
                        "readOnlyHint",
                        ![
                            "pin",
                            "pin_release",
                            "result_release",
                            "pin_renew",
                            "source_time_define",
                            "diagnostic_define",
                            "flush",
                            "file_finish",
                            "watch_handoff",
                            "watch_claim_retire",
                        ]
                        .contains(name),
                    )
                    .with(
                        "destructiveHint",
                        [
                            "pin_release",
                            "watch_handoff",
                            "result_release",
                            "watch_claim_retire",
                        ]
                        .contains(name),
                    )
                    // A second retirement of the same claim is refused, not repeated.
                    .with("idempotentHint", *name != "watch_claim_retire")
                    .with("openWorldHint", false),
            )
            .into()
    }))
}
