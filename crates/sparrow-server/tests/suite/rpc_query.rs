// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Query surfaces: artifacts, records, graphs, pages and store status.

#[path = "common.rs"]
#[allow(dead_code)]
mod common;

use common::*;

#[tokio::test(flavor = "current_thread")]
async fn event_window_reads_a_receipt_inside_the_allowance_before_its_start() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let directory = tempfile::tempdir().unwrap();
            let data = directory.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(directory.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            let endpoint = format!("tcp://{address}");
            // The window starts 10 minutes after the receipt, inside the 30-minute allowance.
            let start = wall_millis() + 10 * 60 * 1000;
            early_fixture(&endpoint, directory.path(), "early-in", start);
            let answer = early_query(&endpoint, "early-in", start);
            assert_eq!(
                walk_ids(&answer).len(),
                1,
                "the early receipt inside the allowance is read"
            );
            assert_eq!(
                answer["receipt_window"]["received_from_ms"].as_str(),
                Some((start - 30 * 60 * 1000).to_string().as_str())
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn event_window_does_not_read_a_receipt_before_the_allowance_and_says_so() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let directory = tempfile::tempdir().unwrap();
            let data = directory.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(directory.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            let endpoint = format!("tcp://{address}");
            // The window starts 2 hours after the receipt, so the receipt is before its bound.
            let start = wall_millis() + 2 * 60 * 60 * 1000;
            early_fixture(&endpoint, directory.path(), "early-out", start);
            let answer = early_query(&endpoint, "early-out", start);
            assert!(
                walk_ids(&answer).is_empty(),
                "a receipt before the bound is not read"
            );
            assert_eq!(answer["receipt"]["execution"].as_str(), Some("complete"));
            let window = &answer["receipt_window"];
            assert_eq!(
                window["received_from_ms"].as_str(),
                Some((start - 30 * 60 * 1000).to_string().as_str())
            );
            assert!(
                window["not_covered"]
                    .as_str()
                    .is_some_and(|text| text.contains("received_from_ms")),
                "the reply must say which receipts it did not read"
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn expired_cursor_names_another_store_or_a_restarted_daemon() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let directory = tempfile::tempdir().unwrap();
            let data = directory.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(directory.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let daemon = start(&config, &socket).await;
            let endpoint = format!("tcp://{address}");
            walk_fixture(directory.path(), &endpoint);
            let first = walk_query(&endpoint, "walk-target", "10", None);
            let cursor = first["page"]["next_cursor"].as_str().unwrap().to_owned();
            // A restarted daemon does not know the handle it issued.
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            let _restarted = start(&config, &socket).await;
            let restarted = cli_failure(
                &endpoint,
                &[
                    "records",
                    "--source",
                    "walk-target",
                    "--event-from",
                    "2026-10-07T03:00:00Z",
                    "--event-before",
                    "2026-10-07T03:01:00Z",
                    "--page-size",
                    "100",
                    "--scan-budget",
                    "10",
                    "--cursor",
                    cursor.as_str(),
                ],
            );
            assert!(restarted.contains("RESULT_EXPIRED"), "{restarted}");
            assert!(restarted.contains("restarted"), "{restarted}");
            // Another store's daemon never issued the handle.
            let other = directory.path().join("other");
            let other_data = other.join("store");
            let other_socket = other_data.join("rpc.sock");
            std::fs::create_dir_all(&other_data).unwrap();
            let other_config = write_server_config(&other, &other_data, &other_socket);
            let (other_address, other_reservation, _other_lease) =
                configure_tcp_listener(&other_config);
            drop(other_reservation);
            let _other_daemon = start(&other_config, &other_socket).await;
            let other_endpoint = format!("tcp://{other_address}");
            let foreign = cli_failure(
                &other_endpoint,
                &[
                    "records",
                    "--source",
                    "walk-target",
                    "--event-from",
                    "2026-10-07T03:00:00Z",
                    "--event-before",
                    "2026-10-07T03:01:00Z",
                    "--page-size",
                    "100",
                    "--scan-budget",
                    "10",
                    "--cursor",
                    cursor.as_str(),
                ],
            );
            assert!(foreign.contains("RESULT_EXPIRED"), "{foreign}");
            assert!(foreign.contains("another store"), "{foreign}");
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn correlation_cli_mcp_and_typed_pages_retain_native_certainty_and_pin_scopes() {
    use purrdf_lex::json::{self, Object};
    use sparrow_core::DiagnosticDimension;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let owner = sparrow_server::ServerConfig::read(&config)
                .unwrap()
                .open_store()
                .unwrap();
            let old = sparrow_server::now().unwrap() - 31 * 86400000;
            let mut targets = Vec::new();
            for source in ["correlate-a", "correlate-b"] {
                owner
                    .define_diagnostic_profile(
                        source,
                        [(DiagnosticDimension::TraceId, "/trace".into())]
                            .into_iter()
                            .collect(),
                    )
                    .unwrap();
                targets.push(
                    owner
                        .ingest(source, source, "jsonl", b"{\"trace\":\"shared\"}\n", old)
                        .unwrap()
                        .id,
                );
            }
            targets.push(
                owner
                    .ingest(
                        "correlate-unprofiled",
                        "correlate-unprofiled",
                        "log",
                        b"unknown trace\n",
                        old,
                    )
                    .unwrap()
                    .id,
            );
            let pin = owner
                .pin("correlate-pin", "correlation", &targets, 40, old)
                .unwrap();
            drop(owner);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            let endpoint = format!("tcp://{address}");
            let client = sparrow_client::Client::connect_endpoint(
                &test_endpoint(&endpoint),
            )
            .await
            .unwrap();
            let store = client.discovery().store_id.clone();
            let args = Object::new()
                .with("store_id", store.clone())
                .with(
                    "scope",
                    Object::new()
                        .with("kind", "pin")
                        .with("store_id", store.clone())
                        .with("pin_id", pin.id.clone()),
                )
                .with(
                    "selector",
                    Object::new()
                        .with("kind", "diagnostic")
                        .with("dimension", "trace_id")
                        .with("value", "shared"),
                )
                .with("relation", "shared_trace_id")
                .with("page_size", 1_u32);
            let path = dir.path().join("correlate.json");
            std::fs::write(&path, json::write_compact(&args.clone().into())).unwrap();
            let first = cli(&endpoint, &["correlate", path.to_str().unwrap()]);
            assert_eq!(first["operation"].as_str(), Some("correlate"));
            assert_eq!(first["execution_status"].as_str(), Some("complete"));
            assert_eq!(first["answer_certainty"].as_str(), Some("exact"));
            assert_eq!(first["coverage"]["complete"].as_bool(), Some(false));
            assert_eq!(
                first["interpretations"]["diagnostics"]["trace_id"]["unknown"].as_str(),
                Some("1")
            );
            assert_eq!(
                first["correlation"]["profile"].as_str(),
                Some(sparrow_core::CORRELATION_PROFILE)
            );
            assert!(first["interpretations"]["event_time"].get("fallback").is_none());
            assert_eq!(first["scope"]["pin"]["revision"].as_str(), Some("1"));
            assert!(first["has_more"].as_bool().unwrap());
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let captured = mcp.tool(2, "correlate", args.clone().into()).await;
            assert_eq!(captured["isError"].as_bool(), Some(false), "{captured:?}");
            let captured = &captured["structuredContent"];
            assert_eq!(captured["scope"], first["scope"]);
            assert_eq!(captured["correlation"], first["correlation"]);
            assert_eq!(captured["rows"], first["rows"]);
            let event = mcp
                .tool(
                    4,
                    "correlate",
                    args.clone()
                        .with(
                            "relation",
                            Object::new()
                                .with("kind", "cooccurs_in_interval")
                                .with(
                                    "interval",
                                    Object::new()
                                        .with("clock", "event")
                                        .with("from", sparrow_core::format_instant(old).unwrap())
                                        .with("before", sparrow_core::format_instant(old + 1).unwrap()),
                                ),
                        )
                        .with("page_size", 10_u32)
                        .into(),
                )
                .await;
            assert_eq!(event["isError"].as_bool(), Some(false), "{event:?}");
            let event_time = &event["structuredContent"]["interpretations"]["event_time"];
            assert_eq!(event_time["fallback"].as_str(), Some("3"));
            let strict = mcp
                .tool(
                    3,
                    "correlate",
                    args.clone().with("require_complete_index", true).into(),
                )
                .await;
            assert_eq!(strict["isError"].as_bool(), Some(true));
            assert_eq!(
                strict["structuredContent"]["error"]["code"].as_str(),
                Some("EVIDENCE_INCOMPLETE")
            );
            let mut partials = 0;
            for (index, fuel) in [0_u64, 1, 3, 10, 25].into_iter().enumerate() {
                let value = mcp
                    .tool(
                        10 + index as u64,
                        "correlate",
                        args.clone()
                            .with("limits", Object::new().with("fuel", fuel.to_string()))
                            .into(),
                    )
                    .await;
                assert_eq!(value["isError"].as_bool(), Some(false), "{value:?}");
                let value = &value["structuredContent"];
                assert_eq!(value["operation"].as_str(), Some("correlate"));
                assert_eq!(value["correlation"], first["correlation"]);
                if value["execution_status"].as_str() == Some("partial") {
                    partials += 1;
                    match value["answer_certainty"].as_str().unwrap() {
                        "at_most" => {
                            assert!(value.get("rows").is_none());
                            assert!(value.get("candidates").is_some());
                        }
                        "unknown" => {
                            assert!(value.get("rows").is_none());
                            assert!(value.get("candidates").is_none());
                        }
                        "certain" => assert!(value.get("rows").is_some()),
                        _ => panic!("native partial certificate required"),
                    }
                }
                if value["has_more"].as_bool() == Some(true) {
                    client
                        .release_result(value["snapshot_id"].as_str().unwrap())
                        .await
                        .unwrap();
                }
            }
            assert!(partials > 0);
            cli(
                &endpoint,
                &["pin-release", "correlate-release", &store, &pin.id],
            );
            let cursor = first["next_cursor"].as_str().unwrap();
            let second = cli(&endpoint, &["result-next", &store, cursor]);
            let replay = mcp
                .tool(
                    30,
                    "result_next",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert_eq!(replay["structuredContent"], second);
            assert_eq!(second["scope"], first["scope"]);
            assert_eq!(second["correlation"], first["correlation"]);
            assert_eq!(second["operation"].as_str(), Some("correlate"));
            client
                .release_result(first["snapshot_id"].as_str().unwrap())
                .await
                .unwrap();
            client
                .release_result(captured["snapshot_id"].as_str().unwrap())
                .await
                .unwrap();
            // Direct typed callers use the same validated store and finite governors.
            let mut call = client.capability().correlate_request();
            let mut query = call.get().init_query();
            query.set_schema_version(sparrow_client::SCHEMA_VERSION);
            query.set_store_id(&store);
            {
                let mut scope = query.reborrow().init_scope();
                scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                scope.init_received_before().set_unix_millis(u64::MAX);
            }
            let mut ids = query.reborrow().init_selector().init_evidence(1);
            let mut id = ids.reborrow().get(0);
            id.set_store_id("store:foreign");
            id.set_record("record:unknown");
            query.init_relation().set_source(());
            let response = call.send().promise.await.unwrap();
            assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(error) if error.as_ref().unwrap().get_code().unwrap().to_str().unwrap() == "STORE_MISMATCH"));
            assert_eq!(
                cli(&endpoint, &["status"])["sparql_read_handles"].as_str(),
                Some("0")
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn recordless_graph_metadata_and_independent_coverage_reach_cli_and_mcp() {
    use purrdf_lex::json::{self, Object};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            let empty = client
                .ingest("empty-graph-input", "empty-graph", wire::Format::Log, b"")
                .await
                .unwrap();
            let args = Object::new()
                .with("store_id", store.clone())
                .with(
                    "query",
                    "SELECT ?artifact WHERE { ?artifact a <urn:sparrow:vocab:Artifact> }",
                )
                .with(
                    "scope",
                    Object::new()
                        .with("kind", "selection")
                        .with("store_id", store.clone())
                        .with("artifact_ids", vec![empty.id.clone()]),
                );
            let path = dir.path().join("empty-graph.json");
            std::fs::write(&path, json::write_compact(&args.clone().into())).unwrap();
            let cli = cli(&socket, &["sparql", path.to_str().unwrap()]);
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let response = mcp.tool(2, "sparql_query", args.into()).await;
            assert_eq!(response["isError"].as_bool(), Some(false), "{response:?}");
            let mcp = &response["structuredContent"];
            assert_eq!(cli["rows"], mcp["rows"]);
            assert_eq!(cli["coverage"], mcp["coverage"]);
            assert_eq!(cli["scope"], mcp["scope"]);
            assert_eq!(cli["scope"]["selection"].as_str(), Some("evidence"));
            assert_eq!(cli["scope"]["direct_members"].as_str(), Some("1"));
            assert_eq!(cli["scope"]["expanded_records"].as_str(), Some("0"));
            assert_eq!(
                cli["coverage"]["known_selected_records"].as_str(),
                Some("0")
            );
            assert_eq!(
                cli["coverage"]["known_selected_artifacts"].as_str(),
                Some("1")
            );
            assert_eq!(
                cli["coverage"]["artifact_diagnostic_unknown"].as_str(),
                Some("0")
            );
            assert_eq!(
                cli["rows"]["native_result"]["results"]["bindings"][0]["artifact"]["value"]
                    .as_str(),
                Some(format!("urn:sparrow:{}", empty.id).as_str())
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn graph_catalog_io_profile_preserves_three_hundred_occurrences_through_cli_and_mcp() {
    use purrdf_lex::json::{self, Object};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            client
                .ingest(
                    "catalog-io-300",
                    "catalog-io",
                    wire::Format::Jsonl,
                    &b"{}\n".repeat(300),
                )
                .await
                .unwrap();
            let args = Object::new()
                .with("store_id", store)
                .with(
                    "query",
                    "SELECT (COUNT(*) AS ?count) WHERE { ?entity a <urn:sparrow:vocab:Record> }",
                )
                .with(
                    "layers",
                    Object::new()
                        .with("content", false)
                        .with("diagnostic", false),
                );
            let path = dir.path().join("catalog-io.json");
            std::fs::write(&path, json::write_compact(&args.clone().into())).unwrap();
            let expected = cli(&socket, &["sparql", path.to_str().unwrap()]);
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let response = mcp.tool(2, "sparql_query", args.clone().into()).await;
            assert_eq!(response["isError"].as_bool(), Some(false), "{response:?}");
            let result = &response["structuredContent"];
            assert_eq!(result["rows"], expected["rows"]);
            assert_eq!(
                result["rows"]["native_result"]["results"]["bindings"][0]["count"]["value"]
                    .as_str(),
                Some("300")
            );
            assert_eq!(
                result["coverage"]["known_selected_records"].as_str(),
                Some("300")
            );
            assert_eq!(
                result["coverage"]["known_selected_artifacts"].as_str(),
                Some("1")
            );
            assert_eq!(
                result["limits"]["source_profile"].as_str(),
                Some(sparrow_core::RDF_SOURCE_ADMISSION_PROFILE)
            );
            assert_eq!(result["profile_ids"], expected["profile_ids"]);
            assert!(
                result["profile_ids"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| v.as_str() == Some(sparrow_core::RDF_SOURCE_ADMISSION_PROFILE))
            );
            assert!(
                result["source_evidence"]["admitted_bytes"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
                    < 32 * 1024 * 1024
            );
            let artifact_args = args.with(
                "query",
                "SELECT (COUNT(*) AS ?count) WHERE { ?entity a <urn:sparrow:vocab:Artifact> }",
            );
            std::fs::write(&path, json::write_compact(&artifact_args.clone().into())).unwrap();
            let artifact_cli = cli(&socket, &["sparql", path.to_str().unwrap()]);
            let artifact_reply = mcp.tool(3, "sparql_query", artifact_args.into()).await;
            assert_eq!(artifact_reply["isError"].as_bool(), Some(false));
            assert_eq!(
                artifact_reply["structuredContent"]["rows"],
                artifact_cli["rows"]
            );
            assert_eq!(
                artifact_cli["rows"]["native_result"]["results"]["bindings"][0]["count"]["value"]
                    .as_str(),
                Some("1")
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_graph_pages_admit_repeated_projection_names_before_agent_rendering() {
    use purrdf_lex::json::{self, Object};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            client
                .ingest("name-price-input", "name-price", wire::Format::Json, b"{}")
                .await
                .unwrap();
            let variable = "v".repeat(5000);
            let values = (0..100)
                .map(|n| format!("<urn:row:{n}>"))
                .collect::<Vec<_>>()
                .join(" ");
            let query = format!("SELECT ?{variable} WHERE {{ VALUES ?{variable} {{ {values} }} }}");
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let first = mcp
                .tool(
                    2,
                    "sparql_query",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("query", query)
                        .with("page_size", 1000_u32)
                        .into(),
                )
                .await;
            assert_eq!(first["isError"].as_bool(), Some(false), "{first:?}");
            let mut page = first["structuredContent"].clone();
            let snapshot = page["snapshot_id"].as_str().unwrap().to_owned();
            let mut pages = 0;
            let mut actual = std::collections::BTreeSet::new();
            let mut count = 0;
            loop {
                pages += 1;
                assert!(json::write_compact(&page).len() <= 256 * 1024);
                assert_eq!(page["answer_certainty"].as_str(), Some("exact"));
                let native = purrdf::sparql::from_json(
                    json::write_compact(&page["rows"]["native_result"]).as_bytes(),
                )
                .unwrap();
                assert_eq!(native.variables, vec![variable.clone()]);
                for row in native.rows {
                    count += 1;
                    assert!(actual.insert(row.into_iter().next().unwrap().unwrap()));
                }
                let Some(cursor) = page["next_cursor"].as_str() else {
                    break;
                };
                page = cli(&socket, ["result-next", &store, cursor].as_slice());
                assert_eq!(page["snapshot_id"].as_str(), Some(snapshot.as_str()));
                assert!(pages <= 100);
            }
            assert!(
                pages > 1,
                "long native SRJ field names must affect transport page boundaries"
            );
            assert_eq!(count, 100);
            assert_eq!(
                actual,
                (0..100)
                    .map(|n| purrdf::TermValue::iri(format!("urn:row:{n}")))
                    .collect()
            );
            assert!(
                sparrow_client::release_result(client.capability(), &store, &snapshot)
                    .await
                    .unwrap()
                    .released
            );
            let status = cli(&socket, &["status"]);
            assert_eq!(status["sparql_read_handles"].as_str(), Some("0"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_graph_queries_preserve_forms_certificates_and_leases_over_tcp_cli_and_mcp() {
    use purrdf_lex::json::{self, Object, Value};
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("store"); let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(),&data,&socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config); drop(reservation);
        let _daemon = start(&config,&socket).await;
        let endpoint = format!("tcp://{address}");
        let client = sparrow_client::Client::connect_endpoint(&test_endpoint(&endpoint)).await.unwrap();
        let store = client.discovery().store_id.clone();
        client.ingest("graph-input","graph-source",wire::Format::Json,br#"{"message":"native graph"}"#).await.unwrap();
        let mut mcp = Mcp::start(&socket); mcp.initialize(1).await;
        let path = dir.path().join("graph.json");
        for (index,query) in [
            "SELECT ?record WHERE { ?record ?predicate ?payload }",
            "ASK { ?record <urn:sparrow:vocab:payload> ?payload }",
            "CONSTRUCT { ?record <urn:copy:payload> ?payload } WHERE { ?record <urn:sparrow:vocab:payload> ?payload }",
            "DESCRIBE ?record WHERE { ?record <urn:sparrow:vocab:payload> ?payload }",
        ].into_iter().enumerate() {
            let mut args = Object::new().with("store_id",store.clone()).with("query",query).with("page_size",1_u32);
            if index==0 {
                let limits = purrdf::projections::ProjectionLimits::new(1,262144,262144,262144,16).unwrap();
                let term = purrdf::projections::ProjectionTerm::from_term_value(&purrdf::TermValue::iri("urn:sparrow:vocab:payload"),limits).unwrap().to_canonical_json(limits).unwrap();
                let term = json::read_slice(&term,json::Limits::default()).unwrap();
                args = args.with("bindings",Value::array([Object::new().with("name","predicate").with("term",term)]));
            }
            let args: Value = args.into();
            std::fs::write(&path,json::write_compact(&args)).unwrap();
            let first = cli(&endpoint,&["sparql",path.to_str().unwrap()]);
            assert_eq!(first["execution_status"].as_str(),Some("complete"),"{first:?}");
            assert_eq!(first["answer_certainty"].as_str(),Some("exact"));
            assert_eq!(first["scope"]["selection"].as_str(),Some("live"));
            assert!(first["scope"]["direct_members"].is_null());
            assert!(first["scope"]["expanded_records"].is_null());
            assert_eq!(first["limits"]["scope_receipt_bytes"].as_str(),Some(sparrow_core::QUERY_SCOPE_WORKSPACE_BYTES.to_string().as_str()));
            assert_eq!(first["coverage"]["selected_records"].as_str(),Some("1"));
            assert!(first["source_evidence"]["row_visits"].as_str().unwrap().parse::<u64>().unwrap()>0);
            assert!(first["native_governor"]["resources"].as_array().unwrap().len()==8);
            if index==0 { assert_eq!(first["rows"]["native_result"]["results"]["bindings"].as_array().unwrap().len(),1); }
            if index==1 { assert_eq!(first["rows"]["native_result"]["boolean"].as_bool(),Some(true)); }
            if index>=2 { assert!(first["rows"]["native_result"]["graph"].as_str().is_some()); }
            let mut page = first.clone(); let mut pages = 1;
            while let Some(cursor) = page["next_cursor"].as_str() {
                let next = mcp.tool(10+index as u64,"result_next",Object::new().with("store_id",store.clone()).with("cursor",cursor).into()).await;
                assert_eq!(next["isError"].as_bool(),Some(false),"{next:?}");
                let replay = cli(&endpoint,&["result-next",&store,cursor]);
                page = next["structuredContent"].clone(); assert_eq!(page,replay);
                assert_eq!(page["scope"],first["scope"]);
                assert_eq!(page["snapshot_id"],first["snapshot_id"]); assert_eq!(page["native_governor"],first["native_governor"]); pages+=1; assert!(pages<100);
            }
            let released = sparrow_client::release_result(client.capability(),&store,first["snapshot_id"].as_str().unwrap()).await.unwrap(); assert_eq!(released.released,first["has_more"].as_bool().unwrap());
            if let Some(cursor) = first["next_cursor"].as_str() { assert!(sparrow_access::run_cli(&client,&["result-next".into(),store.clone(),cursor.into()]).await.is_err()); }
        }
        for (id,query,fuel,certainty) in [(30,"SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }","0","certain"),(31,"ASK { ?s ?p ?o }","0","unknown")] {
            let response = mcp.tool(id,"sparql_query",Object::new().with("store_id",store.clone()).with("query",query).with("limits",Object::new().with("fuel",fuel)).into()).await;
            assert_eq!(response["isError"].as_bool(),Some(false),"{response:?}");
            let result = &response["structuredContent"]; assert_eq!(result["answer_certainty"].as_str(),Some(certainty)); assert_eq!(result["execution_status"].as_str(),Some("partial"));
            if certainty=="unknown" { assert!(result.get("rows").is_none()); assert!(result.get("candidates").is_none()); }
            sparrow_client::release_result(client.capability(),&store,result["snapshot_id"].as_str().unwrap()).await.unwrap();
        }
        let minus = "SELECT ?r WHERE { ?r <urn:sparrow:vocab:payload> ?p MINUS { ?r <urn:sparrow:vocab:payload> ?q } }";
        let baseline = mcp.tool(39,"sparql_query",Object::new().with("store_id",store.clone()).with("query",minus).into()).await;
        assert_eq!(baseline["isError"].as_bool(),Some(false),"{baseline:?}");
        let measured = baseline["structuredContent"]["native_governor"]["resources"][0]["consumed"].as_str().unwrap().parse::<u64>().unwrap();
        assert!(measured<=1024,"tiny MINUS fixture exceeded finite fuel-cut qualification admission");
        sparrow_client::release_result(client.capability(),&store,baseline["structuredContent"]["snapshot_id"].as_str().unwrap()).await.unwrap();
        let mut saw_upper_bound = false;
        for fuel in 0..measured {
            let reply = mcp.tool(39,"sparql_query",Object::new().with("store_id",store.clone()).with("query",minus).with("limits",Object::new().with("fuel",fuel.to_string())).into()).await;
            assert_eq!(reply["isError"].as_bool(),Some(false),"{reply:?}");let receipt=&reply["structuredContent"];
            sparrow_client::release_result(client.capability(),&store,receipt["snapshot_id"].as_str().unwrap()).await.unwrap();
            if receipt["answer_certainty"].as_str()==Some("at_most") { assert!(receipt.get("rows").is_none());assert!(receipt.get("candidates").is_some());saw_upper_bound=true;break; }
        }
        assert!(saw_upper_bound,"MINUS did not expose the native at-most candidate certificate");
        let failed = mcp.tool(40,"sparql_query",Object::new().with("store_id",store.clone()).with("query","SELECT WHERE {").into()).await;
        assert_eq!(failed["isError"].as_bool(),Some(true),"{failed:?}");
        let receipt = &failed["structuredContent"]; assert_eq!(receipt["execution_status"].as_str(),Some("failed")); assert!(receipt["diagnostic"]["code"].as_str().is_some()); assert!(receipt.get("native_governor").is_some());
        sparrow_client::release_result(client.capability(),&store,receipt["snapshot_id"].as_str().unwrap()).await.unwrap();
        std::fs::write(&path,json::write_compact(&Object::new().with("store_id",store.clone()).with("query","SELECT WHERE {").into())).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture")).args(endpoint_args(&endpoint)).args(["sparql",path.to_str().unwrap()]).admitted_output().unwrap();
        assert!(!output.status.success());let output=json::read_slice(&output.stdout,json::Limits::default()).unwrap();assert_eq!(output["execution_status"].as_str(),Some("failed"));
        sparrow_client::release_result(client.capability(),&store,output["snapshot_id"].as_str().unwrap()).await.unwrap();
        let mut bad = client.capability().sparql_query_request(); let mut query=bad.get().init_query(); query.set_store_id(&store);query.set_schema_version(sparrow_client::SCHEMA_VERSION);query.set_query("SELECT ?x WHERE {}");let mut scope = query.reborrow().init_scope(); scope.set_schema_version(sparrow_client::SCHEMA_VERSION); scope.init_received_before().set_unix_millis(u64::MAX);
        let mut nodes = query.reborrow().init_terms(1); let mut triple = nodes.reborrow().get(0).init_triple();triple.set_subject(0);triple.set_predicate(0);triple.set_object(0);
        let mut binding = query.init_bindings(1).get(0);binding.set_name("x");binding.set_term(0);
        let response = bad.send().promise.await.unwrap(); match response.get().unwrap().get_result().unwrap().which().unwrap() { wire::result::Error(error)=>{ let error = error.unwrap(); assert_eq!(error.get_code().unwrap().to_str().unwrap(),"INVALID_ARGUMENT"); assert!(error.get_message().unwrap().to_str().unwrap().contains("earlier nodes")); },_=>panic!("cyclic wire term was admitted") }
        let status = client.capability().status_request().send().promise.await.unwrap(); assert_eq!(rpc_ok(status.get().unwrap().get_result().unwrap()).get_sparql_read_handles(),0);
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn stored_text_graph_relations_preserve_corpus_spans_and_explanations_over_transports() {
    use purrdf_lex::json::{self, Object, Value};
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config);
        drop(reservation);
        let _daemon = start(&config, &socket).await;
        let endpoint = format!("tcp://{address}");
        let client = sparrow_client::Client::connect_endpoint(
            &test_endpoint(&endpoint)
        ).await.unwrap();
        let store = client.discovery().store_id.clone();
        let input = br#"{"message":"nee\u0064le needle"}
{"message":"needle more words"}
"#;
        let artifact = client.ingest("text-graph", "text-graph-source", wire::Format::Jsonl, input).await.unwrap();
        client.ingest("text-outside", "outside", wire::Format::Log, b"needle needle needle\n").await.unwrap();
        let mut mcp = Mcp::start(&socket);
        mcp.initialize(1).await;
        let rank = "SELECT ?doc ?id ?score ?rank ?matched WHERE { ?doc <urn:test:rank> (\"needle\" ?id ?score ?rank ?matched); a <urn:sparrow:vocab:Record> } ORDER BY ?rank";
        let request = Object::new().with("store_id", store.clone())
            .with("source", "text-graph-source").with("query", rank)
            .with("layers", Object::new().with("metadata", true).with("diagnostic", false).with("content", false))
            .with("text_relations", Object::new().with("ranked_iri", "urn:test:rank").with("spans_iri", "urn:test:spans"))
            .with("page_size", 1_u32);
        let path = dir.path().join("text-graph.json");
        std::fs::write(&path, json::write_compact(&request.clone().into())).unwrap();
        let first = cli(&endpoint, &["sparql", path.to_str().unwrap()]);
        let response = mcp.tool(2, "sparql_query", request.clone().into()).await;
        assert_eq!(response["isError"].as_bool(), Some(false), "{response:?}");
        let other = &response["structuredContent"];
        for key in ["rows", "text_corpus", "scope", "coverage", "native_governor", "execution_status", "answer_certainty"] {
            assert_eq!(first[key], other[key], "CLI/MCP {key}");
        }
        assert_eq!(first["execution_status"].as_str(), Some("complete"), "{first:?}");
        assert_eq!(first["answer_certainty"].as_str(), Some("exact"));
        assert_eq!(first["text_corpus"]["documents"].as_str(), Some("2"));
        assert_eq!(first["text_corpus"]["coverage"]["ready"].as_str(), Some("2"));
        assert_eq!(first["text_corpus"]["membership_complete"].as_bool(), Some(true));
        assert_eq!(first["total_items"].as_str(), Some("2"));
        client.ingest("text-later", "text-graph-source", wire::Format::Log, b"needle\n").await.unwrap();
        let cursor = first["next_cursor"].as_str().unwrap();
        let next = cli(&endpoint, &["result-next", &store, cursor]);
        let replay = mcp.tool(3, "result_next", Object::new().with("store_id", store.clone()).with("cursor", cursor).into()).await;
        assert_eq!(replay["isError"].as_bool(), Some(false), "{replay:?}");
        assert_eq!(next, replay["structuredContent"]);
        for key in ["text_corpus", "scope", "coverage", "native_governor", "sequence", "lease_expires_at"] {
            assert_eq!(next[key], first[key], "frozen {key}");
        }
        assert_eq!(next["rows"]["native_result"]["results"]["bindings"][0]["rank"]["value"].as_str(), Some("2"));
        for page in [&first, other] {
            assert!(sparrow_client::release_result(client.capability(), &store, page["snapshot_id"].as_str().unwrap()).await.unwrap().released);
        }

        let spans = "SELECT ?id ?term ?start ?end ?basis ?path ?coarse WHERE { ?doc <urn:test:spans> (\"needle\" ?id ?term ?start ?end ?basis ?path ?coarse) }";
        let span_request = request.clone().with("query", spans).with("page_size", 100_u32);
        let response = mcp.tool(4, "sparql_query", span_request.into()).await;
        assert_eq!(response["isError"].as_bool(), Some(false), "{response:?}");
        let result = &response["structuredContent"];
        assert_eq!(result["text_corpus"]["documents"].as_str(), Some("3"));
        assert_ne!(result["text_corpus"]["corpus_id"], first["text_corpus"]["corpus_id"]);
        let rows = result["rows"]["native_result"]["results"]["bindings"].as_array().unwrap();
        let mut decoded = 0;
        for row in rows {
            let start = row["start"]["value"].as_str().unwrap().parse::<u64>().unwrap();
            let end = row["end"]["value"].as_str().unwrap().parse::<u64>().unwrap();
            let bytes = mcp.tool(5, "bytes_read", Object::new().with("store_id", store.clone())
                .with("id", row["id"]["value"].as_str().unwrap()).with("offset", start.to_string()).with("length", end-start).into()).await;
            assert_eq!(bytes["isError"].as_bool(), Some(false), "{bytes:?}");
            if row["basis"]["value"].as_str() == Some("decoded_json_scalar") {
                decoded += 1;
                assert_eq!(row["path"]["value"].as_str(), Some("/message"));
                if row["coarse"]["value"].as_str() == Some("true") {
                    let expected: &[u8] = if row["id"]["value"].as_str() == Some(artifact.record_ids[0].as_str()) {
                        br#"nee\u0064le needle"#
                    } else {
                        assert_eq!(row["id"]["value"].as_str(), Some(artifact.record_ids[1].as_str()));
                        b"needle more words"
                    };
                    assert_eq!(bytes["structuredContent"]["data"].as_str(), Some(purrdf::xsd::canonical_base64(expected).as_str()));
                } else {
                    assert_eq!(bytes["structuredContent"]["data"].as_str(), Some(purrdf::xsd::canonical_base64(b"needle").as_str()));
                }
            } else {
                assert_eq!(row["basis"]["value"].as_str(), Some("raw_record"));
                assert_eq!(bytes["structuredContent"]["data"].as_str(), Some(purrdf::xsd::canonical_base64(b"needle").as_str()));
            }
        }
        assert_eq!(decoded, 3);
        sparrow_client::release_result(client.capability(), &store, result["snapshot_id"].as_str().unwrap()).await.unwrap();

        std::fs::write(&path, json::write_compact(&request.clone().into())).unwrap();
        let first = cli(&endpoint, &["sparql-explain", path.to_str().unwrap()]);
        assert_eq!(first["execution_status"].as_str(), Some("measured"));
        let mut page = first.clone();
        let mut descriptors = Vec::new();
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(pages < 100);
            assert_eq!(page["text_corpus"], first["text_corpus"]);
            assert_eq!(page["explanation"]["relations"].as_array().unwrap().len(), 2);
            for item in page["explanation"]["items"].as_array().unwrap() {
                if item["kind"].as_str() == Some("relation") { descriptors.push(item.clone()); }
            }
            let Some(cursor) = page["next_cursor"].as_str() else { break; };
            let next = mcp.tool(6, "result_next", Object::new().with("store_id", store.clone()).with("cursor", cursor).into()).await;
            assert_eq!(next["isError"].as_bool(), Some(false), "{next:?}");
            assert_eq!(next["structuredContent"], cli(&endpoint, &["result-next", &store, cursor]));
            page = next["structuredContent"].clone();
        }
        assert_eq!(descriptors.len(), 2);
        for (descriptor, iri, object_arity) in [(&descriptors[0], "urn:test:rank", 5_u32), (&descriptors[1], "urn:test:spans", 8_u32)] {
            assert_eq!(descriptor["iri"].as_str(), Some(iri));
            assert_eq!(descriptor["subject_arity"], Value::from(1_u32));
            assert_eq!(descriptor["object_arity"], Value::from(object_arity));
            assert!(!descriptor["modes"].as_array().unwrap().is_empty());
        }
        assert!(sparrow_client::release_result(client.capability(), &store, first["snapshot_id"].as_str().unwrap()).await.unwrap().released);
        client.ingest("text-incomplete", "text-incomplete-source", wire::Format::Json, br#"{"message":"needle""#).await.unwrap();
        let incomplete = request.clone().with("source", "text-incomplete-source");
        let response = mcp.tool(7, "sparql_query", incomplete.clone().into()).await;
        assert_eq!(response["isError"].as_bool(), Some(false), "{response:?}");
        let result = &response["structuredContent"];
        assert_eq!(result["answer_certainty"].as_str(), Some("exact"));
        assert_eq!(result["coverage"]["complete"].as_bool(), Some(false));
        assert_eq!(result["text_corpus"]["coverage"]["failed_or_incomplete"].as_str(), Some("1"));
        assert_eq!(result["text_corpus"]["membership_complete"].as_bool(), Some(false));
        sparrow_client::release_result(client.capability(), &store, result["snapshot_id"].as_str().unwrap()).await.unwrap();
        let response = mcp.tool(8, "sparql_query", incomplete.with("require_complete_index", true).into()).await;
        assert_eq!(response["isError"].as_bool(), Some(true), "{response:?}");
        assert_eq!(response["structuredContent"]["error"]["code"].as_str(), Some("EVIDENCE_INCOMPLETE"));
        for invalid in [
            Object::new().with("ranked_iri", "urn:same").with("spans_iri", "urn:same"),
            Object::new().with("ranked_iri", "relative").with("spans_iri", "urn:spans"),
            Object::new().with("ranked_iri", "urn:rank").with("spans_iri", "urn:spans").with("invented", true),
        ] {
            let response = mcp.tool(7, "sparql_query", request.clone().with("text_relations", invalid).into()).await;
            assert_eq!(response["isError"].as_bool(), Some(true), "{response:?}");
        }
        let status = cli(&socket, &["status"]);
        assert_eq!(status["sparql_read_handles"].as_str(), Some("0"));
        assert_eq!(status["sparql_read_bytes"].as_str(), Some("0"));
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_explanation_preserves_measured_work_over_tcp_cli_mcp_and_continuation() {
    use purrdf_lex::json::{self, Object, Value};
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config);
        drop(reservation);
        let _daemon = start(&config, &socket).await;
        let endpoint = format!("tcp://{address}");
        let client = sparrow_client::Client::connect(&socket).await.unwrap();
        let store = client.discovery().store_id.clone();
        client.ingest("explain-input", "explain-source", wire::Format::Jsonl, b"{}\n{}\n").await.unwrap();
        let mut mcp = Mcp::start(&socket);
        mcp.initialize(1).await;
        let request = Object::new().with("store_id", store.clone()).with("source", "explain-source")
            .with("query", "SELECT ?record ?payload WHERE { ?record a <urn:sparrow:vocab:Record>; ?predicate ?payload FILTER(?record != <urn:absent>) }")
            .with("bindings", Value::array([Object::new().with("name", "predicate")
                .with("term", Object::new().with("kind", "iri").with("value", "urn:sparrow:vocab:payload"))]))
            .with("layers", Object::new().with("metadata", true).with("diagnostic", false).with("content", false))
            .with("page_size", 1_u32);
        let path = dir.path().join("explain.json");
        std::fs::write(&path, json::write_compact(&request.clone().into())).unwrap();
        let tcp = cli(&endpoint, &["sparql-explain", path.to_str().unwrap()]);
        let response = mcp.tool(2, "sparql_explain", request.clone().into()).await;
        assert_eq!(response["isError"].as_bool(), Some(false), "{response:?}");
        let first = &response["structuredContent"];
        for key in ["explanation", "native_governor", "coverage", "scope", "layers", "limits", "execution_status"] {
            assert_eq!(tcp[key], first[key], "CLI/MCP explanation field {key}");
        }
        assert_eq!(first["operation"].as_str(), Some("sparql_explain"));
        assert_eq!(first["execution_status"].as_str(), Some("measured"));
        assert!(first.get("answer_certainty").is_none());
        assert_eq!(first["explanation"]["items"][0]["rows"].as_str(), Some("2"), "typed predicate substitution must restrict the measured relation");
        let snapshot = first["snapshot_id"].as_str().unwrap().to_owned();
        let mut page = first.clone();
        let mut count = 0_u64;
        let mut fuel = 0_u64;
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(json::write_compact(&page).len() <= 256 * 1024);
            assert_eq!(page["scope"], first["scope"]);
            assert_eq!(page["lease_expires_at"], first["lease_expires_at"]);
            assert_eq!(page["snapshot_id"].as_str(), Some(snapshot.as_str()));
            let items = page["explanation"]["items"].as_array().unwrap();
            count += items.len() as u64;
            for item in items {
                if item["kind"].as_str() == Some("node") {
                    fuel += item["fuel_total"].as_str().unwrap().parse::<u64>().unwrap();
                }
            }
            let Some(cursor) = page["next_cursor"].as_str() else { break; };
            let next = cli(&socket, &["result-next", &store, cursor]);
            let replay = cli(&socket, &["result-next", &store, cursor]);
            assert_eq!(next, replay);
            page = next;
            assert!(pages < 100);
        }
        assert!(pages > 1);
        assert_eq!(count.to_string(), first["total_items"].as_str().unwrap());
        let resources = first["native_governor"]["resources"].as_array().unwrap();
        let native_fuel = resources.iter().find(|row| row["dimension"].as_str() == Some("fuel")).unwrap();
        assert_eq!(fuel.to_string(), native_fuel["consumed"].as_str().unwrap());
        assert!(sparrow_client::release_result(client.capability(), &store, &snapshot).await.unwrap().released);
        assert!(sparrow_client::release_result(client.capability(), &store, tcp["snapshot_id"].as_str().unwrap()).await.unwrap().released);
        let stopped = request.clone().with("limits", Object::new().with("fuel", "0"));
        let response = mcp.tool(3, "sparql_explain", stopped.into()).await;
        let stopped = &response["structuredContent"];
        assert_eq!(stopped["execution_status"].as_str(), Some("stopped"));
        assert!(stopped.get("answer_certainty").is_none());
        assert_ne!(stopped["stop_reason"], Value::Null);
        let stopped_id = stopped["snapshot_id"].as_str().unwrap();
        // An empty/single-page report need not retain a continuation handle.
        sparrow_client::release_result(client.capability(), &store, stopped_id).await.unwrap();
        let invalid = request.with("query", "INSERT DATA { <urn:s> <urn:p> <urn:o> }");
        let response = mcp.tool(4, "sparql_explain", invalid.into()).await;
        let invalid = &response["structuredContent"];
        assert_eq!(invalid["operation"].as_str(), Some("sparql_explain"));
        assert_eq!(invalid["execution_status"].as_str(), Some("failed"));
        assert!(invalid.get("answer_certainty").is_none());
        assert!(invalid.get("diagnostic").is_some());
        assert_eq!(cli(&socket, &["status"])["sparql_read_handles"].as_str(), Some("0"));
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn typed_queries_and_exact_bytes_survive_daemon_crash() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store = dir.path().join("store");
            let socket = store.join("rpc.sock");
            let config = write_server_config(dir.path(), &store, &socket);
            let daemon = start(&config, &socket).await;
            let first = exercise(&socket).await;
            let cursor = mcp_pin_pages(&socket, &first.0, &first.1, &first.2).await;
            drop(daemon); // Only this test's child is terminated.
            std::fs::remove_file(&socket).unwrap(); // Its dead test endpoint, never a live listener.
            let daemon = start(&config, &socket).await;
            let expired = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args([
                    "pin-get",
                    &first.0,
                    "--name",
                    "page-case",
                    "--page-size",
                    "1",
                    "--cursor",
                    &cursor,
                ])
                .admitted_output()
                .unwrap();
            assert!(!expired.status.success());
            assert!(expired.stdout.is_empty());
            assert!(String::from_utf8_lossy(&expired.stderr).contains("RESULT_EXPIRED"));
            assert_eq!(exercise(&socket).await, first);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn artifact_diagnostic_scope_reports_unknown_membership_through_cli_and_mcp() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let configuration = sparrow_server::ServerConfig::read(&config).unwrap();
            let owner = configuration.open_store().unwrap();
            owner
                .define_diagnostic_profile(
                    "mapped",
                    [(sparrow_core::DiagnosticDimension::Service, "/svc".into())].into(),
                )
                .unwrap();
            let clock = sparrow_server::now().unwrap();
            owner
                .ingest(
                    "wire-artifact-filter-a",
                    "mapped",
                    "jsonl",
                    b"{\"svc\":\"worker\"}\n{}\n{\"svc\":\"other\"}\n",
                    clock,
                )
                .unwrap();
            owner
                .ingest(
                    "wire-artifact-filter-unknown",
                    "mapped",
                    "jsonl",
                    b"{}\n",
                    clock,
                )
                .unwrap();
            owner
                .ingest(
                    "wire-artifact-filter-excluded",
                    "excluded",
                    "jsonl",
                    b"{}\n",
                    clock,
                )
                .unwrap();
            drop(owner);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            let scope = Value::from(
                Object::new().with("kind", "live").with(
                    "filter",
                    Object::new()
                        .with("source_ids", Value::array(["mapped"]))
                        .with("service", Value::array(["worker"])),
                ),
            );
            let scope_file = dir.path().join("scope.json");
            std::fs::write(&scope_file, purrdf_lex::json::write_compact(&scope)).unwrap();
            let path = scope_file.to_str().unwrap();
            let result = cli(&socket, &["artifacts", &store, "--scope-file", path]);
            assert_eq!(result["answer_certainty"].as_str(), Some("incomplete"));
            assert_eq!(result["known_matching_artifacts"].as_str(), Some("1"));
            assert_eq!(result["matching_artifacts"], Value::Null);
            assert_eq!(
                result["coverage"]["diagnostic_scope"]["unknown"].as_str(),
                Some("2")
            );
            assert_eq!(result["rows"][0]["retained_records"].as_str(), Some("3"));
            assert_eq!(
                result["rows"][0]["coverage"]["known_eligible_records"].as_str(),
                Some("1")
            );
            assert_eq!(
                result["rows"][0]["coverage"]["eligible_records"],
                Value::Null
            );
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let response = mcp
                .tool(
                    2,
                    "artifacts_list",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("scope", scope.clone())
                        .into(),
                )
                .await;
            assert!(!response["isError"].as_bool().unwrap());
            let payload = &response["structuredContent"];
            assert_eq!(payload["rows"], result["rows"]);
            assert_eq!(payload["coverage"], result["coverage"]);
            let strict = mcp
                .tool(
                    3,
                    "artifacts_list",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("scope", scope.clone())
                        .with("require_complete_index", true)
                        .into(),
                )
                .await;
            assert!(strict["isError"].as_bool().unwrap());
            let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args([
                    "artifacts",
                    &store,
                    "--scope-file",
                    path,
                    "--require-complete-index",
                ])
                .admitted_output()
                .unwrap();
            assert!(!output.status.success() && output.stdout.is_empty());
            assert!(String::from_utf8_lossy(&output.stderr).contains("EVIDENCE_INCOMPLETE"));
            let excluded = cli(
                &socket,
                &[
                    "artifacts",
                    &store,
                    "--scope-file",
                    path,
                    "--source",
                    "excluded",
                    "--require-complete-index",
                ],
            );
            assert_eq!(excluded["matching_artifacts"].as_str(), Some("0"));
            assert_eq!(excluded["answer_certainty"].as_str(), Some("exact"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn record_pages_share_frozen_ranked_receipts_after_pin_release_in_cli_and_mcp() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let configuration = sparrow_server::ServerConfig::read(&config).unwrap();
            let owner = configuration.open_store().unwrap();
            let clock = sparrow_server::now().unwrap();
            let old = clock - 31 * 86400000;
            let artifact = owner
                .ingest(
                    "wire-record-page-old",
                    "page-source",
                    "log",
                    b"needle a\nneedle needle b\nneedle c\nneedle needle needle d\nneedle e\n",
                    old,
                )
                .unwrap();
            let pin = owner
                .pin("wire-record-page-pin", "paged", &[artifact.id], 40, old)
                .unwrap();
            drop(owner);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            let scope = Value::from(
                Object::new()
                    .with("kind", "pin")
                    .with("store_id", store.clone())
                    .with("pin_id", pin.id.clone())
                    .with("expected_revision", pin.revision.to_string()),
            );
            let scope_file = dir.path().join("scope.json");
            std::fs::write(&scope_file, purrdf_lex::json::write_compact(&scope)).unwrap();
            let path = scope_file.to_str().unwrap();
            let first = cli(
                &socket,
                &[
                    "records",
                    "--scope-file",
                    path,
                    "--text",
                    "needle",
                    "--page-size",
                    "2",
                ],
            );
            assert_eq!(first["receipt"]["execution"].as_str(), Some("complete"));
            assert_eq!(first["page"]["total_items"].as_str(), Some("5"));
            assert_eq!(first["qualified_records"].as_str(), Some("5"));
            let frozen = &first["receipt"]["scope"];
            assert_eq!(
                frozen["profile"].as_str(),
                Some(sparrow_core::QUERY_SCOPE_PROFILE)
            );
            assert_eq!(frozen["selection"].as_str(), Some("pin"));
            assert_eq!(frozen["pin"]["id"].as_str(), Some(pin.id.as_str()));
            assert_eq!(
                frozen["pin"]["revision"].as_str(),
                Some(pin.revision.to_string().as_str())
            );
            assert_eq!(
                frozen["pin"]["expires_at_ms"].as_str(),
                Some(pin.expires_at.to_string().as_str())
            );
            assert_eq!(frozen["direct_members"].as_str(), Some("1"));
            assert_eq!(frozen["expanded_records"].as_str(), Some("5"));
            assert_eq!(
                frozen["received_before_ms"].as_str(),
                Some(u64::MAX.to_string().as_str())
            );
            assert_eq!(first["rows"].as_array().unwrap().len(), 2);
            let cursor = first["page"]["next_cursor"].as_str().unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let released = mcp
                .tool(
                    2,
                    "pin_release",
                    Object::new()
                        .with("request_id", "wire-record-page-release")
                        .with("store_id", store.clone())
                        .with("pin_id", pin.id)
                        .into(),
                )
                .await;
            assert!(!released["isError"].as_bool().unwrap());
            let second = cli(
                &socket,
                &[
                    "records",
                    "--scope-file",
                    path,
                    "--text",
                    "needle",
                    "--page-size",
                    "2",
                    "--cursor",
                    cursor,
                ],
            );
            let replay = mcp
                .tool(
                    3,
                    "records_search",
                    Object::new()
                        .with("scope", scope.clone())
                        .with("text", "needle")
                        .with("page_size", 2_u32)
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert!(!replay["isError"].as_bool().unwrap());
            assert_eq!(replay["structuredContent"], second);
            assert_eq!(first["receipt"], second["receipt"]);
            assert_eq!(first["text"]["ranking"], second["text"]["ranking"]);
            assert_eq!(first["page"]["snapshot_id"], second["page"]["snapshot_id"]);
            let third = cli(
                &socket,
                &[
                    "records",
                    "--scope-file",
                    path,
                    "--text",
                    "needle",
                    "--page-size",
                    "2",
                    "--cursor",
                    second["page"]["next_cursor"].as_str().unwrap(),
                ],
            );
            let ids = [first.clone(), second.clone(), third.clone()]
                .iter()
                .flat_map(|page| {
                    page["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|row| row["record_id"].as_str().unwrap().to_owned())
                        .collect::<Vec<_>>()
                })
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(ids.len(), 5);
            assert!(!third["page"]["has_more"].as_bool().unwrap());
            for (arguments, code) in [
                (
                    vec![
                        "records",
                        "--scope-file",
                        path,
                        "--text",
                        "needle",
                        "--page-size",
                        "2",
                    ],
                    "NOT_FOUND",
                ),
                (
                    vec![
                        "records",
                        "--scope-file",
                        path,
                        "--text",
                        "other",
                        "--page-size",
                        "2",
                        "--cursor",
                        cursor,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "records",
                        "--scope-file",
                        path,
                        "--text",
                        "needle",
                        "--page-size",
                        "1",
                        "--cursor",
                        cursor,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "records",
                        "--scope-file",
                        path,
                        "--limit",
                        "1",
                        "--page-size",
                        "2",
                    ],
                    "INVALID_ARGUMENT",
                ),
            ] {
                let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args(arguments)
                    .admitted_output()
                    .unwrap();
                assert!(!output.status.success() && output.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(code),
                    "{output:?}"
                );
            }
            let status = cli(&socket, &["status"]);
            assert_eq!(status["record_read_handles"].as_str(), Some("1"));
            assert_eq!(status["max_record_read_handles"].as_str(), Some("8"));
            assert_eq!(status["record_read_lease_ms"].as_str(), Some("60000"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn record_pages_enforce_agent_byte_ceilings_and_scan_refusal() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let key = "k".repeat(2048);
            let line = format!("{{\"{key}\":1}}\n");
            client
                .ingest(
                    "wire-record-page-bytes",
                    "page-source",
                    wire::Format::Jsonl,
                    line.repeat(20).as_bytes(),
                )
                .await
                .unwrap();
            let fields =
                Value::array((0..4).map(|_| Object::new().with("path", format!("/{key}"))));
            let where_file = dir.path().join("fields.json");
            std::fs::write(&where_file, purrdf_lex::json::write_compact(&fields)).unwrap();
            let path = where_file.to_str().unwrap();
            let first = cli(
                &socket,
                &[
                    "records",
                    "--source",
                    "page-source",
                    "--where-file",
                    path,
                    "--page-size",
                    "100",
                ],
            );
            assert!(
                purrdf_lex::json::write_compact(&first).len() <= sparrow_core::PIN_READ_PAGE_BYTES
            );
            assert!(
                first["rows"].as_array().unwrap().len() > 1
                    && first["rows"].as_array().unwrap().len() < 20
            );
            assert_eq!(first["page"]["total_items"].as_str(), Some("20"));
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let cursor = first["page"]["next_cursor"].as_str().unwrap();
            let continuation = mcp
                .tool(
                    2,
                    "records_search",
                    Object::new()
                        .with("source", "page-source")
                        .with("fields", fields.clone())
                        .with("page_size", 100_u32)
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert!(!continuation["isError"].as_bool().unwrap());
            assert!(
                purrdf_lex::json::write_compact(&continuation).len()
                    <= sparrow_core::PIN_READ_PAGE_BYTES
            );
            // A budget of one candidate exhausts the walk: the reply is a partial page that
            // names the limit and carries a cursor, not a refusal.
            let page = cli(
                &socket,
                &["records", "--source", "page-source", "--scan-budget", "1"],
            );
            assert_eq!(page["receipt"]["execution"].as_str(), Some("limited"));
            assert_eq!(page["receipt"]["certainty"].as_str(), Some("incomplete"));
            assert!(page["page"]["next_cursor"].as_str().is_some());
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn standalone_text_pages_freeze_native_ranking_and_refuse_cross_operation_cursors() {
    use purrdf_lex::json::Object;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            client
                .ingest(
                    "wire-text-page-initial",
                    "text-pages",
                    wire::Format::Log,
                    b"needle a\nneedle needle b\nneedle c\n",
                )
                .await
                .unwrap();
            let first = cli(
                &socket,
                &[
                    "text",
                    "needle",
                    "--source",
                    "text-pages",
                    "--page-size",
                    "1",
                ],
            );
            assert_eq!(first["page"]["total_items"].as_str(), Some("3"));
            assert_eq!(first["receipt"]["execution"].as_str(), Some("complete"));
            assert_eq!(first["ranking"]["documents"].as_str(), Some("3"));
            let cursor = first["page"]["next_cursor"].as_str().unwrap();
            client
                .ingest(
                    "wire-text-page-later",
                    "text-pages",
                    wire::Format::Log,
                    b"needle later\n",
                )
                .await
                .unwrap();
            let second = cli(
                &socket,
                &[
                    "text",
                    "needle",
                    "--source",
                    "text-pages",
                    "--page-size",
                    "1",
                    "--cursor",
                    cursor,
                ],
            );
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let replay = mcp
                .tool(
                    2,
                    "text_search",
                    Object::new()
                        .with("text", "needle")
                        .with("source", "text-pages")
                        .with("page_size", 1_u32)
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert!(!replay["isError"].as_bool().unwrap());
            assert_eq!(replay["structuredContent"], second);
            assert_eq!(second["ranking"], first["ranking"]);
            assert_eq!(second["receipt"], first["receipt"]);
            assert_eq!(second["page"]["snapshot_id"], first["page"]["snapshot_id"]);
            let last = cli(
                &socket,
                &[
                    "text",
                    "needle",
                    "--source",
                    "text-pages",
                    "--page-size",
                    "1",
                    "--cursor",
                    second["page"]["next_cursor"].as_str().unwrap(),
                ],
            );
            let captured_ids = [&first, &second, &last]
                .iter()
                .flat_map(|page| {
                    page["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|row| row["record_id"].as_str().unwrap().to_owned())
                        .collect::<Vec<_>>()
                })
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(captured_ids.len(), 3);
            assert!(!last["page"]["has_more"].as_bool().unwrap());
            let current = cli(&socket, &["text", "needle", "--source", "text-pages"]);
            assert_eq!(current["page"]["total_items"].as_str(), Some("4"));
            assert_ne!(
                current["ranking"]["corpus_id"],
                first["ranking"]["corpus_id"]
            );
            let record_page = cli(
                &socket,
                &[
                    "records",
                    "--text",
                    "needle",
                    "--source",
                    "text-pages",
                    "--page-size",
                    "1",
                ],
            );
            let record_cursor = record_page["page"]["next_cursor"].as_str().unwrap();
            for (arguments, code) in [
                (
                    vec![
                        "records",
                        "--text",
                        "needle",
                        "--source",
                        "text-pages",
                        "--page-size",
                        "1",
                        "--cursor",
                        cursor,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "text",
                        "needle",
                        "--source",
                        "text-pages",
                        "--page-size",
                        "1",
                        "--cursor",
                        record_cursor,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "text",
                        "other",
                        "--source",
                        "text-pages",
                        "--page-size",
                        "1",
                        "--cursor",
                        cursor,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "text",
                        "needle",
                        "--source",
                        "text-pages",
                        "--scan-budget",
                        "1",
                    ],
                    "RESOURCE_LIMIT",
                ),
                (
                    vec!["text", "needle", "--limit", "1", "--page-size", "1"],
                    "INVALID_ARGUMENT",
                ),
            ] {
                let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args(arguments)
                    .admitted_output()
                    .unwrap();
                assert!(!output.status.success() && output.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(code),
                    "{output:?}"
                );
            }
            let mut request = client.capability().text_search_request();
            let mut query = request.get().init_query();
            query.set_text("needle");
            query.init_scope().set_schema_version(28);
            let response = request.send().promise.await.unwrap();
            match response
                .get()
                .unwrap()
                .get_result()
                .unwrap()
                .which()
                .unwrap()
            {
                wire::result::Error(error) => assert_eq!(
                    error.unwrap().get_code().unwrap().to_str().unwrap(),
                    "UNSUPPORTED"
                ),
                wire::result::Ok(_) => panic!("obsolete standalone text schema admitted"),
            }
            let status = cli(&socket, &["status"]);
            assert_eq!(status["record_read_handles"].as_str(), Some("2"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn json_pages_replay_cli_mcp_counts_and_occurrences_and_bind_operations() {
    use purrdf_lex::json::Object;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            client
                .ingest(
                    "wire-json-pages",
                    "json-pages",
                    wire::Format::Jsonl,
                    br#"{"x":"a","x":"b"}
{"x":"c"}
"#,
                )
                .await
                .unwrap();
            let keys = cli(
                &socket,
                &["keys", "--source", "json-pages", "--page-size", "1"],
            );
            assert_eq!(keys["page"]["total_items"].as_str(), Some("2"));
            let kc = keys["page"]["next_cursor"].as_str().unwrap();
            let values = cli(
                &socket,
                &[
                    "values",
                    "--source",
                    "json-pages",
                    "--path",
                    "/x",
                    "--page-size",
                    "1",
                ],
            );
            assert_eq!(values["page"]["total_items"].as_str(), Some("3"));
            let vc = values["page"]["next_cursor"].as_str().unwrap();
            client
                .ingest(
                    "wire-json-pages-later",
                    "json-pages",
                    wire::Format::Json,
                    br#"{"x":"d","later":true}"#,
                )
                .await
                .unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            for (id, command, tool, first, cursor) in [
                (2, "keys", "keys_list", &keys, kc),
                (3, "values", "values_search", &values, vc),
            ] {
                let mut args = vec![
                    command,
                    "--source",
                    "json-pages",
                    "--page-size",
                    "1",
                    "--cursor",
                    cursor,
                ];
                let mut input = Object::new()
                    .with("source", "json-pages")
                    .with("page_size", 1_u32)
                    .with("cursor", cursor);
                if command == "values" {
                    args.extend(["--path", "/x"]);
                    input = input.with("path", "/x");
                }
                let page = cli(&socket, &args);
                let replay = mcp.tool(id, tool, input.into()).await;
                assert!(!replay["isError"].as_bool().unwrap());
                assert_eq!(replay["structuredContent"], page);
                assert_eq!(page["receipt"], first["receipt"]);
                assert_eq!(page["page"]["snapshot_id"], first["page"]["snapshot_id"]);
                assert_eq!(page["receipt"]["execution"].as_str(), Some("complete"));
                if command == "keys" {
                    assert_eq!(page["rows"][0]["occurrences"].as_str(), Some("3"));
                    assert_eq!(page["rows"][0]["records"].as_str(), Some("2"));
                } else {
                    let third = cli(
                        &socket,
                        &[
                            "values",
                            "--source",
                            "json-pages",
                            "--path",
                            "/x",
                            "--page-size",
                            "1",
                            "--cursor",
                            page["page"]["next_cursor"].as_str().unwrap(),
                        ],
                    );
                    let captured = [first, &page, &third]
                        .into_iter()
                        .map(|p| p["rows"][0]["decoded"].as_str().unwrap())
                        .collect::<std::collections::BTreeSet<_>>();
                    assert_eq!(captured, ["a", "b", "c"].into_iter().collect());
                    assert!(!third["page"]["has_more"].as_bool().unwrap());
                }
            }
            for (args, code) in [
                (
                    vec![
                        "keys",
                        "--source",
                        "json-pages",
                        "--page-size",
                        "1",
                        "--cursor",
                        vc,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "values",
                        "--source",
                        "json-pages",
                        "--path",
                        "/x",
                        "--page-size",
                        "1",
                        "--cursor",
                        kc,
                    ],
                    "CONFLICT",
                ),
                (
                    vec![
                        "values",
                        "--source",
                        "json-pages",
                        "--path",
                        "/later",
                        "--page-size",
                        "1",
                        "--cursor",
                        vc,
                    ],
                    "CONFLICT",
                ),
                (
                    vec!["keys", "--source", "json-pages", "--scan-budget", "1"],
                    "RESOURCE_LIMIT",
                ),
                (
                    vec!["keys", "--limit", "1", "--page-size", "1"],
                    "INVALID_ARGUMENT",
                ),
                (
                    vec!["values", "--page-size", "1", "--limit", "1"],
                    "INVALID_ARGUMENT",
                ),
            ] {
                let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args(args)
                    .admitted_output()
                    .unwrap();
                assert!(!output.status.success() && output.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(code),
                    "{output:?}"
                );
            }
            let mut request = client.capability().keys_list_request();
            request.get().init_scope().set_schema_version(29);
            let response = request.send().promise.await.unwrap();
            match response
                .get()
                .unwrap()
                .get_result()
                .unwrap()
                .which()
                .unwrap()
            {
                wire::result::Error(error) => assert_eq!(
                    error.unwrap().get_code().unwrap().to_str().unwrap(),
                    "UNSUPPORTED"
                ),
                wire::result::Ok(_) => panic!("obsolete JSON pagination schema admitted"),
            }
            let status = cli(&socket, &["status"]);
            assert_eq!(status["record_read_handles"].as_str(), Some("2"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn large_json_disk_pages_share_tcp_unix_cli_mcp_and_typed_limits() {
    use purrdf_lex::json::Object;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let text = std::fs::read_to_string(&config)
                .unwrap()
                .replace("disk_budget = 134217728", "disk_budget = 1073741824");
            std::fs::write(&config, text).unwrap();
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let (input, _) = sparrow_test_support::wide_jsonl_keys(250, 50, 200);
            let path = dir.path().join("wide.jsonl");
            std::fs::write(&path, &input).unwrap();
            let receipt = client
                .import_file("wire-wide-json", "wide-json", wire::Format::Jsonl, &path)
                .await
                .unwrap();
            let tcp = format!("tcp://{address}");
            for endpoint in [socket.to_str().unwrap(), tcp.as_str()] {
                let mut mcp = Mcp::start(endpoint);
                mcp.initialize(1).await;
                let mut request_id = 2;
                for (command, total) in [("keys", 12501), ("values", 12500)] {
                    let mut args = vec![
                        command,
                        "--source",
                        "wide-json",
                        "--page-size",
                        "1000",
                        "--scan-budget",
                        "100000",
                    ];
                    if command == "values" {
                        args.extend(["--kind", "string", "--decoded", "needle"]);
                    }
                    let first = cli(endpoint, &args);
                    assert_eq!(
                        first["page"]["total_items"]
                            .as_str()
                            .unwrap()
                            .parse::<usize>()
                            .unwrap(),
                        total
                    );
                    assert_eq!(
                        first["receipt"]["limits"]["capture_bytes"].as_str(),
                        Some("67108864")
                    );
                    assert_eq!(
                        first["receipt"]["limits"]["capture_items"].as_str(),
                        Some("100000")
                    );
                    let aggregation = &first["receipt"]["limits"]["key_aggregation_bytes"];
                    if command == "keys" {
                        assert_eq!(aggregation.as_str(), Some("33554432"));
                    } else {
                        assert!(aggregation.is_null());
                    }
                    let snapshot = first["page"]["snapshot_id"].as_str().unwrap().to_owned();
                    let mut page = first;
                    let mut count = 0;
                    let mut bytes = 0;
                    loop {
                        count += page["rows"].as_array().unwrap().len();
                        for row in page["rows"].as_array().unwrap() {
                            bytes += purrdf_lex::json::write_compact(row).len();
                        }
                        let Some(cursor) = page["page"]["next_cursor"].as_str() else {
                            break;
                        };
                        let next = cli(endpoint, &["result-next", &receipt.store_id, cursor]);
                        let resumed = mcp
                            .tool(
                                request_id,
                                "result_next",
                                Object::new()
                                    .with("store_id", receipt.store_id.clone())
                                    .with("cursor", cursor)
                                    .into(),
                            )
                            .await;
                        request_id += 1;
                        assert!(!resumed["isError"].as_bool().unwrap());
                        assert!(
                            resumed["structuredContent"] == next,
                            "MCP discovery continuation differs from CLI"
                        );
                        page = next;
                    }
                    assert_eq!(count, total);
                    assert!(bytes > 2 * 1024 * 1024);
                    let released = cli(endpoint, &["result-release", &receipt.store_id, &snapshot]);
                    assert_eq!(released["released"].as_bool(), Some(true));
                }
                mcp.close(true).await;
            }
            assert_eq!(
                cli(&socket, &["status"])["record_read_handles"].as_str(),
                Some("0")
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn result_next_cli_mcp_and_typed_union_replay_every_existing_leased_page() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let a = client
                .ingest(
                    "next-wire-a",
                    "next-source",
                    wire::Format::Jsonl,
                    br#"{"message":"needle a"}
{"message":"needle b"}
"#,
                )
                .await
                .unwrap();
            let b = client
                .ingest(
                    "next-wire-b",
                    "other",
                    wire::Format::Json,
                    br#"{"message":"needle c"}"#,
                )
                .await
                .unwrap();
            let id = a.store_id.as_str();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let ordinary = cli(
                &socket,
                &["records", "--source", "next-source", "--text", "needle"],
            );
            assert!(ordinary["artifact_groups"].is_null());
            let grouped = cli(
                &socket,
                &[
                    "records",
                    "--source",
                    "next-source",
                    "--text",
                    "needle",
                    "--group-by-artifact",
                    "true",
                    "--page-size",
                    "1",
                ],
            );
            let group = &grouped["artifact_groups"][0];
            assert_eq!(group["artifact_id"].as_str(), Some(a.id.as_str()));
            assert_eq!(group["captured_matches"].as_str(), Some("2"));
            assert_eq!(group["page_indices"], Value::array([0_u32]));
            assert_eq!(grouped["rows"][0], ordinary["rows"][0]);
            let group_cursor = grouped["page"]["next_cursor"].as_str().unwrap();
            let next_group = cli(&socket, &["result-next", id, group_cursor]);
            assert_eq!(next_group["artifact_groups"], grouped["artifact_groups"]);
            assert_eq!(next_group["rows"][0], ordinary["rows"][1]);
            let replay = mcp
                .tool(
                    50,
                    "records_search",
                    Object::new()
                        .with("source", "next-source")
                        .with("text", "needle")
                        .with("group_by_artifact", true)
                        .with("page_size", 1_u32)
                        .with("cursor", group_cursor)
                        .into(),
                )
                .await;
            assert!(!replay["isError"].as_bool().unwrap());
            assert_eq!(replay["structuredContent"], next_group);
            let rejected = mcp
                .tool(
                    51,
                    "records_search",
                    Object::new()
                        .with("source", "next-source")
                        .with("text", "needle")
                        .with("page_size", 1_u32)
                        .with("cursor", group_cursor)
                        .into(),
                )
                .await;
            assert_eq!(
                rejected["structuredContent"]["error"]["code"].as_str(),
                Some("CONFLICT")
            );
            assert!(
                client
                    .release_result(grouped["page"]["snapshot_id"].as_str().unwrap())
                    .await
                    .unwrap()
                    .released
            );
            let empty = cli(
                &socket,
                &[
                    "records",
                    "--source",
                    "does-not-exist",
                    "--group-by-artifact",
                    "true",
                ],
            );
            assert_eq!(empty["artifact_groups"], Value::array(Vec::<Value>::new()));
            assert_eq!(empty["rows"], Value::array(Vec::<Value>::new()));
            for (number, invalid) in [Value::from("true"), Value::Null, Value::from(1_u32)]
                .into_iter()
                .enumerate()
            {
                let rejected = mcp
                    .tool(
                        number as u64 + 60,
                        "records_search",
                        Object::new().with("group_by_artifact", invalid).into(),
                    )
                    .await;
                assert_eq!(
                    rejected["structuredContent"]["error"]["code"].as_str(),
                    Some("INVALID_ARGUMENT")
                );
            }
            let pin = mcp
                .tool(
                    2,
                    "pin",
                    Object::new()
                        .with("request_id", "next-wire-pin-a")
                        .with("name", "next-first")
                        .with("store_id", id)
                        .with("days", 1_u32)
                        .with("targets", Value::array([a.id.as_str(), b.id.as_str()]))
                        .into(),
                )
                .await;
            let pin_id = pin["structuredContent"]["pin_id"].as_str().unwrap();
            let second_pin = mcp
                .tool(
                    3,
                    "pin",
                    Object::new()
                        .with("request_id", "next-wire-pin-b")
                        .with("name", "next-second")
                        .with("store_id", id)
                        .with("days", 1_u32)
                        .with("targets", Value::array([b.id.as_str()]))
                        .into(),
                )
                .await;
            assert!(!second_pin["isError"].as_bool().unwrap());
            let where_file = dir.path().join("where.json");
            std::fs::write(
                &where_file,
                purrdf_lex::json::write_compact(&Value::array([Value::from(
                    Object::new()
                        .with("path", "/message")
                        .with("kind", "string"),
                )])),
            )
            .unwrap();
            let commands = [
                vec![
                    "records",
                    "--source",
                    "next-source",
                    "--page-size",
                    "1",
                    "--where-file",
                    where_file.to_str().unwrap(),
                ],
                vec![
                    "text",
                    "needle",
                    "--source",
                    "next-source",
                    "--page-size",
                    "1",
                ],
                vec!["keys", "--source", "next-source", "--page-size", "1"],
                vec![
                    "values",
                    "--source",
                    "next-source",
                    "--path",
                    "/message",
                    "--page-size",
                    "1",
                ],
                vec!["artifacts", id, "--page-size", "1"],
                vec!["sources", id, "--page-size", "1"],
                vec!["pins", id, "--page-size", "1"],
                vec!["pin-get", id, "--id", pin_id, "--page-size", "1"],
            ];
            for (index, args) in commands.into_iter().enumerate() {
                if args[0] == "artifacts" {
                    live_artifact_continuations(&socket, &client, &mut mcp, &args).await;
                    continue;
                }
                let first = cli(&socket, &args);
                let cursor = if index < 4 {
                    first["page"]["next_cursor"].as_str()
                } else {
                    first["next_cursor"].as_str()
                }
                .unwrap();
                let mut repeat = args.clone();
                repeat.extend(["--cursor", cursor]);
                let expected = cli(&socket, &repeat);
                let resumed = cli(&socket, &["result-next", id, cursor]);
                assert_eq!(resumed, expected, "{}", args[0]);
                if index < 4 {
                    let receipt = &resumed["receipt"];
                    assert_eq!(receipt["snapshot_id"], resumed["page"]["snapshot_id"]);
                    assert_eq!(receipt["as_of"], resumed["page"]["as_of"]);
                    assert_eq!(receipt["execution_status"].as_str(), Some("complete"));
                    assert!(
                        receipt["stop_reason"].is_null() && receipt["native_governor"].is_null()
                    );
                    assert_eq!(receipt["limits"]["page_size"].as_u64(), Some(1));
                    assert_eq!(
                        receipt["limits"]["capture_bytes"].as_str(),
                        Some("67108864")
                    );
                    if index == 2 {
                        assert_eq!(
                            receipt["limits"]["key_aggregation_bytes"].as_str(),
                            Some("33554432")
                        );
                    } else {
                        assert!(receipt["limits"]["key_aggregation_bytes"].is_null());
                    }
                    assert_eq!(receipt["limits"]["lease_ms"].as_str(), Some("60000"));
                    assert_eq!(
                        receipt["profile_ids"].as_array().unwrap().len(),
                        if index == 1 { 5 } else { 2 }
                    );
                    if index >= 2 {
                        assert_eq!(
                            receipt["limits"]["json_value_visits"].as_str(),
                            Some("10000")
                        );
                        assert!(receipt["limits"]["field_visits"].is_null());
                    } else if index == 1 {
                        assert_eq!(receipt["limits"]["posting_visits"].as_str(), Some("10000"));
                    } else {
                        assert_eq!(receipt["limits"]["field_constraints"].as_str(), Some("32"));
                    }
                }
                assert_eq!(
                    resumed["operation"].as_str(),
                    Some(
                        [
                            "records_search",
                            "text_search",
                            "keys_list",
                            "values_search",
                            "artifacts_list",
                            "sources_list",
                            "pins_list",
                            "pin_get",
                        ][index]
                    )
                );
                if index == 0 {
                    for reply in [&first, &resumed] {
                        let fields = reply["rows"][0]["fields"].as_array().unwrap();
                        assert_eq!(fields.len(), 1);
                        assert!(fields[0].get("operation").is_none());
                    }
                }
                let replay = mcp
                    .tool(
                        index as u64 + 4,
                        "result_next",
                        Object::new()
                            .with("store_id", id)
                            .with("cursor", cursor)
                            .into(),
                    )
                    .await;
                assert!(!replay["isError"].as_bool().unwrap());
                assert_eq!(replay["structuredContent"], expected);
                let mut call = client.capability().result_next_request();
                let mut query = call.get().init_query();
                query.set_store_id(id);
                query.set_schema_version(sparrow_client::SCHEMA_VERSION);
                query.set_cursor(cursor);
                let response = call.send().promise.await.unwrap();
                let page = match response
                    .get()
                    .unwrap()
                    .get_result()
                    .unwrap()
                    .which()
                    .unwrap()
                {
                    wire::result::Ok(page) => page.unwrap(),
                    wire::result::Error(error) => panic!("{:?}", error.unwrap().get_code()),
                };
                let kind = match page.which().unwrap() {
                    wire::result_page::Records(_) => "records",
                    wire::result_page::Text(_) => "text",
                    wire::result_page::Keys(_) => "keys",
                    wire::result_page::Values(_) => "values",
                    wire::result_page::Artifacts(_) => "artifacts",
                    wire::result_page::Sources(_) => "sources",
                    wire::result_page::Pins(_) => args[0],
                    wire::result_page::Sparql(_) => "sparql",
                };
                assert_eq!(kind, args[0]);
                let snapshot = cursor.split_once('/').unwrap().0;
                let wrong_store = mcp
                    .tool(
                        index as u64 + 100,
                        "result_release",
                        Object::new()
                            .with("store_id", "store:foreign")
                            .with("snapshot_id", snapshot)
                            .into(),
                    )
                    .await;
                assert!(wrong_store["isError"].as_bool().unwrap());
                assert_eq!(cli(&socket, &["result-next", id, cursor]), expected);
                let released = match index % 3 {
                    0 => cli(&socket, &["result-release", id, snapshot]),
                    1 => {
                        let out = mcp
                            .tool(
                                index as u64 + 200,
                                "result_release",
                                Object::new()
                                    .with("store_id", id)
                                    .with("snapshot_id", snapshot)
                                    .into(),
                            )
                            .await;
                        assert!(!out["isError"].as_bool().unwrap());
                        out["structuredContent"].clone()
                    }
                    _ => {
                        let out = client.release_result(snapshot).await.unwrap();
                        Object::new()
                            .with("store_id", out.store_id)
                            .with("snapshot_id", out.snapshot_id)
                            .with("released", out.released)
                            .into()
                    }
                };
                assert_eq!(released["store_id"].as_str(), Some(id));
                assert_eq!(released["snapshot_id"].as_str(), Some(snapshot));
                assert_eq!(released["released"].as_bool(), Some(true));
                assert!(!client.release_result(snapshot).await.unwrap().released);
                let out = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args(["result-next", id, cursor])
                    .admitted_output()
                    .unwrap();
                assert!(!out.status.success() && out.stdout.is_empty());
                assert!(String::from_utf8_lossy(&out.stderr).contains("RESULT_EXPIRED"));
            }
            for (store, cursor, code) in [
                ("store:foreign", "record-read:unknown/1", "STORE_MISMATCH"),
                (id, "not-a-cursor", "INVALID_ARGUMENT"),
                (id, "record-read:unknown/1", "RESULT_EXPIRED"),
            ] {
                let out = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args(["result-next", store, cursor])
                    .admitted_output()
                    .unwrap();
                assert!(!out.status.success() && out.stdout.is_empty());
                assert!(String::from_utf8_lossy(&out.stderr).contains(code));
            }
            let rejected = mcp
                .tool(
                    30,
                    "result_next",
                    Object::new()
                        .with("store_id", id)
                        .with("cursor", "record-read:unknown/1")
                        .with("page_size", 1_u32)
                        .into(),
                )
                .await;
            assert!(rejected["isError"].as_bool().unwrap());
            let mut call = client.capability().result_next_request();
            let mut query = call.get().init_query();
            query.set_store_id(id);
            query.set_schema_version(30);
            query.set_cursor("record-read:unknown/1");
            let response = call.send().promise.await.unwrap();
            match response
                .get()
                .unwrap()
                .get_result()
                .unwrap()
                .which()
                .unwrap()
            {
                wire::result::Error(error) => assert_eq!(
                    error.unwrap().get_code().unwrap().to_str().unwrap(),
                    "UNSUPPORTED"
                ),
                wire::result::Ok(_) => panic!("obsolete continuation schema admitted"),
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn context_capture_limits_and_byte_refusals_reach_typed_cli_and_mcp_callers() {
    use purrdf_lex::json::Object;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            let anchor = client
                .ingest(
                    "wire-context-anchor",
                    "target",
                    wire::Format::Log,
                    b"anchor\n",
                )
                .await
                .unwrap();
            client
                .ingest(
                    "wire-context-noise",
                    "target",
                    wire::Format::Log,
                    b"noise\nnoise\nnoise\n",
                )
                .await
                .unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let partial = mcp
                .tool(
                    2,
                    "records_context",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("id", anchor.record_ids[0].clone())
                        .with(
                            "scope",
                            Object::new()
                                .with("kind", "selection")
                                .with("store_id", store.clone())
                                .with(
                                    "record_ids",
                                    purrdf_lex::json::Value::array([anchor.record_ids[0].as_str()]),
                                ),
                        )
                        .with("before", 1_u32)
                        .with("after", 1_u32)
                        .with("limit", 3_u32)
                        .with("scan_budget", 1_u32)
                        .into(),
                )
                .await;
            assert_eq!(partial["isError"].as_bool(), Some(false));
            let partial = &partial["structuredContent"];
            // Three skipped same-source members guarantee at least two on one side,
            // including when acceptance times tie and opaque IDs break the tie.
            assert!(
                ["before", "after"]
                    .into_iter()
                    .any(|side| { partial[side]["frontier"].as_str() == Some("scan_budget") })
            );
            assert_eq!(
                partial["receipt"]["execution_status"].as_str(),
                Some("partial")
            );
            assert_eq!(
                partial["receipt"]["stop_reason"].as_str(),
                Some("direction_scan_budget")
            );
            assert_eq!(
                partial["receipt"]["scope"]["selection"].as_str(),
                Some("evidence")
            );
            assert_eq!(
                partial["receipt"]["scope"]["direct_members"].as_str(),
                Some("1")
            );
            assert_eq!(
                partial["receipt"]["scope"]["expanded_records"].as_str(),
                Some("1")
            );
            assert_eq!(
                partial["receipt"]["limits"]["scope_receipt_bytes"].as_str(),
                Some(
                    sparrow_core::QUERY_SCOPE_WORKSPACE_BYTES
                        .to_string()
                        .as_str()
                )
            );
            assert_eq!(partial["receipt"]["certainty"].as_str(), Some("incomplete"));
            assert!(partial["receipt"]["native_governor"].is_null());
            let source = "s".repeat(512);
            let input = client
                .ingest(
                    "wire-context-large",
                    &source,
                    wire::Format::Log,
                    &b"neighbor\n".repeat(151),
                )
                .await
                .unwrap();
            let mut ids = input.record_ids;
            ids.sort();
            let id = &ids[75];
            let mut request = client.capability().records_context_request();
            let mut query = request.get().init_query();
            let mut reference = query.reborrow().init_anchor();
            reference.set_store_id(&store);
            reference.set_id(id);
            query.set_before(40);
            query.set_after(0);
            let mut scope = query.init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            scope.set_limit(1000);
            scope.set_scan_budget(1000);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let response = request.send().promise.await.unwrap();
            let output = rpc_ok(response.get().unwrap().get_result().unwrap());
            let capture = output.get_capture().unwrap();
            assert!(
                capture
                    .get_snapshot_id()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("context-read:")
            );
            assert_eq!(
                capture.get_as_of().unwrap().get_unix_millis(),
                output
                    .get_receipt()
                    .unwrap()
                    .get_membership_at()
                    .unwrap()
                    .get_unix_millis()
            );
            assert_eq!(
                capture.get_host_profile().unwrap().to_str().unwrap(),
                sparrow_core::CONTEXT_CAPTURE_PROFILE
            );
            assert!(matches!(
                capture.get_native_governor().unwrap().which().unwrap(),
                wire::optional_text::Absent(())
            ));
            assert_eq!(
                capture.get_limits().unwrap().get_catalog_bytes(),
                32 * 1024 * 1024
            );
            assert_eq!(
                capture.get_limits().unwrap().get_response_bytes(),
                256 * 1024
            );
            assert_eq!(output.get_before().unwrap().get_rows().unwrap().len(), 40);
            let args = Object::new()
                .with("store_id", store.clone())
                .with("id", id.as_str())
                .with("before", 80_u32)
                .with("after", 80_u32)
                .with("limit", 1000_u32)
                .with("scan_budget", 1000_u32);
            let refused = mcp.tool(3, "records_context", args.into()).await;
            assert_eq!(refused["isError"].as_bool(), Some(true));
            assert_eq!(
                refused["structuredContent"]["error"]["code"].as_str(),
                Some("RESOURCE_LIMIT")
            );
            assert!(refused["structuredContent"].get("anchor").is_none());
            let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args([
                    "context",
                    &store,
                    id,
                    "--before",
                    "80",
                    "--after",
                    "80",
                    "--limit",
                    "1000",
                    "--scan-budget",
                    "1000",
                ])
                .admitted_output()
                .unwrap();
            assert!(!output.status.success() && output.stdout.is_empty());
            assert!(String::from_utf8_lossy(&output.stderr).contains("RESOURCE_LIMIT"));
            let accepted = cli(
                &socket,
                &[
                    "context", &store, id, "--before", "40", "--after", "0", "--limit", "1000",
                ],
            );
            assert!(
                purrdf_lex::json::write_compact(&accepted).len()
                    <= sparrow_core::PIN_READ_PAGE_BYTES
            );
            assert_eq!(accepted["before"]["rows"].as_array().unwrap().len(), 40);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn key_paths_share_native_counts_cursor_binding_and_typed_cli_mcp_admission() {
    use purrdf_lex::json::Object;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            client
                .ingest(
                    "wire-key-paths",
                    "key-paths",
                    wire::Format::Jsonl,
                    br#"{"a/b":1,"a/b":2,"a/b":"one","m~n":true,"":null}
{"a/b":null,"a/b":"two","m~n":false}
"#,
                )
                .await
                .unwrap();
            let mut request = client.capability().keys_list_request();
            request.get().init_path().set_value("/a~1b");
            let mut scope = request.get().init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            scope.set_limit(1);
            scope.set_scan_budget(1000);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let response = request.send().promise.await.unwrap();
            let typed = rpc_ok(response.get().unwrap().get_result().unwrap());
            assert_eq!(typed.get_page().unwrap().get_total_items(), 3);
            assert_eq!(
                typed
                    .get_rows()
                    .unwrap()
                    .get(0)
                    .get_path()
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "/a~1b"
            );
            let capture = match typed
                .get_receipt()
                .unwrap()
                .get_capture()
                .unwrap()
                .which()
                .unwrap()
            {
                wire::optional_query_capture::Value(value) => value.unwrap(),
                _ => panic!("missing key capture"),
            };
            assert!(matches!(
                capture
                    .get_limits()
                    .unwrap()
                    .get_query_path_bytes()
                    .unwrap()
                    .which()
                    .unwrap(),
                wire::optional_limit::Value(65536)
            ));
            let first = cli(
                &socket,
                &[
                    "keys",
                    "--source",
                    "key-paths",
                    "--path",
                    "/a~1b",
                    "--page-size",
                    "1",
                ],
            );
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let same = mcp
                .tool(
                    2,
                    "keys_list",
                    Object::new()
                        .with("source", "key-paths")
                        .with("path", "/a~1b")
                        .with("page_size", 1_u32)
                        .into(),
                )
                .await;
            assert_eq!(same["isError"].as_bool(), Some(false));
            assert_eq!(same["structuredContent"]["rows"], first["rows"]);
            assert_eq!(
                same["structuredContent"]["receipt"]["scope"],
                first["receipt"]["scope"]
            );
            assert_eq!(
                first["receipt"]["scope"]["selection"].as_str(),
                Some("live")
            );
            assert!(first["receipt"]["scope"]["expanded_records"].is_null());
            assert_eq!(first["page"]["total_items"].as_str(), Some("3"));
            assert_eq!(
                first["receipt"]["limits"]["query_path_bytes"].as_str(),
                Some("65536")
            );
            client
                .ingest(
                    "wire-key-paths-later",
                    "key-paths",
                    wire::Format::Jsonl,
                    b"{\"a/b\":3,\"a/b\":null}\n",
                )
                .await
                .unwrap();
            let cursor = first["page"]["next_cursor"].as_str().unwrap();
            let continued = cli(
                &socket,
                &[
                    "keys",
                    "--source",
                    "key-paths",
                    "--path",
                    "/a~1b",
                    "--page-size",
                    "1",
                    "--cursor",
                    cursor,
                ],
            );
            let generic = cli(&socket, &["result-next", &store, cursor]);
            let replay = mcp
                .tool(
                    3,
                    "result_next",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert_eq!(generic, continued);
            assert_eq!(replay["structuredContent"], continued);
            assert_eq!(continued["receipt"], first["receipt"]);
            assert_eq!(continued["rows"][0]["kind"].as_str(), Some("number"));
            assert_eq!(continued["rows"][0]["occurrences"].as_str(), Some("2"));
            assert_eq!(continued["rows"][0]["records"].as_str(), Some("1"));
            let changed = mcp
                .tool(
                    4,
                    "keys_list",
                    Object::new()
                        .with("source", "key-paths")
                        .with("path", "")
                        .with("page_size", 1_u32)
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert_eq!(changed["isError"].as_bool(), Some(true));
            assert_eq!(
                changed["structuredContent"]["error"]["code"].as_str(),
                Some("CONFLICT")
            );
            let root = cli(&socket, &["keys", "--source", "key-paths", "--path", ""]);
            assert_eq!(root["rows"].as_array().unwrap().len(), 1);
            assert_eq!(root["rows"][0]["path"].as_str(), Some(""));
            assert_eq!(root["rows"][0]["occurrences"].as_str(), Some("3"));
            let fresh = cli(
                &socket,
                &["keys", "--source", "key-paths", "--path", "/a~1b"],
            );
            assert_eq!(fresh["rows"][0]["occurrences"].as_str(), Some("2"));
            assert_eq!(fresh["rows"][1]["occurrences"].as_str(), Some("3"));
            let escaped = cli(
                &socket,
                &["keys", "--source", "key-paths", "--path", "/m~0n"],
            );
            assert_eq!(escaped["rows"].as_array().unwrap().len(), 2);
            for (index, path) in [
                "bad",
                "/a~2b",
                &format!("/{}", "x".repeat(sparrow_core::JSON_QUERY_PATH_BYTES)),
            ]
            .into_iter()
            .enumerate()
            {
                let refused = mcp
                    .tool(
                        10 + index as u64,
                        "keys_list",
                        Object::new().with("path", path).into(),
                    )
                    .await;
                assert_eq!(refused["isError"].as_bool(), Some(true));
                assert_eq!(
                    refused["structuredContent"]["error"]["code"].as_str(),
                    Some("INVALID_ARGUMENT")
                );
                assert!(refused["structuredContent"].get("rows").is_none());
                let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args(["keys", "--path", path])
                    .admitted_output()
                    .unwrap();
                assert!(!output.status.success() && output.stdout.is_empty());
                assert!(String::from_utf8_lossy(&output.stderr).contains("INVALID_ARGUMENT"));
            }
        })
        .await;
}

/// INVARIANT: a source listing reads a snapshot taken under the writer lock and releases the
/// lock before it reads any row, so an ingest issued while the listing is still reading
/// completes before the listing finishes, and the listing answers from its snapshot.
#[tokio::test(flavor = "current_thread")]
async fn sources_listing_does_not_hold_the_writer_lock() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::{Rpc, ServerConfig};
            use std::sync::{Arc, Mutex, mpsc};
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config =
                ServerConfig::read(&write_server_config(dir.path(), &data, &socket)).unwrap();
            let store = config.open_store().unwrap();
            store
                .ingest(
                    "before-listing",
                    "listed",
                    "jsonl",
                    b"{}\n",
                    sparrow_server::now().unwrap(),
                )
                .unwrap();
            let (paused, reached) = mpsc::channel();
            let (release, released) = mpsc::channel::<()>();
            let released = Mutex::new(released);
            store
                .pause_source_reads_for_tests(move || {
                    // Later listings find the channels closed and do not wait.
                    if paused.send(()).is_ok() {
                        let _ = released.lock().unwrap().recv();
                    }
                })
                .unwrap();
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let capability: wire::sparrow::Client = capnp_rpc::new_client(Rpc::new(
                store.clone(),
                Arc::new(tokio::sync::Semaphore::new(4)),
                config.max_pin_members,
            ));
            let _serving = tokio::task::spawn_local(async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    tokio::task::spawn_local(sparrow_server::serve_connection(
                        stream,
                        capability.clone(),
                    ));
                }
            });
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let mut request = client.capability().sources_list_request();
            let mut query = request.get().init_query();
            query.set_store_id(&client.discovery().store_id);
            query.set_schema_version(sparrow_client::SCHEMA_VERSION);
            query.set_page_size(200);
            query.set_scan_budget(10000);
            let listing = tokio::task::spawn_local(request.send().promise);
            tokio::task::spawn_blocking(move || reached.recv())
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(
                Duration::from_secs(30),
                client.ingest(
                    "during-listing",
                    "ingested-meanwhile",
                    wire::Format::Jsonl,
                    b"{}\n",
                ),
            )
            .await
            .expect("an ingest completes while a listing is reading")
            .unwrap();
            assert!(!listing.is_finished(), "the listing is still reading");
            release.send(()).unwrap();
            let response = listing.await.unwrap().unwrap();
            let rows = rpc_ok(response.get().unwrap().get_result().unwrap())
                .get_rows()
                .unwrap();
            let sources = rows
                .iter()
                .map(|row| row.get_source_id().unwrap().to_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            assert_eq!(sources, ["listed"], "the listing answers from its snapshot");
        })
        .await;
}

/// Value (#371): a daemon configured with `instance_role = "scratch"` reports `scratch` in both
/// `discover` and `status`, which is what a sender that must refuse the live store reads.
#[tokio::test(flavor = "current_thread")]
async fn discover_and_status_report_the_configured_instance_role() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str("instance_role = \"scratch\"\n");
            std::fs::write(&config, text).unwrap();
            let _daemon = start(&config, &socket).await;
            let connection = connect(&socket).await.unwrap();
            let client = connection.client.clone();
            let discovered = client.discover_request().send().promise.await.unwrap();
            let discovery = rpc_ok(discovered.get().unwrap().get_result().unwrap());
            assert_eq!(
                discovery.get_instance_role().unwrap(),
                wire::InstanceRole::Scratch
            );
            let status = client.status_request().send().promise.await.unwrap();
            let status = rpc_ok(status.get().unwrap().get_result().unwrap());
            assert_eq!(
                status.get_instance_role().unwrap(),
                wire::InstanceRole::Scratch
            );
        })
        .await;
}

/// INVARIANT: an inline ingest on a scratch daemon with `segment_store_path` appends
/// its records to that segment store and returns where they went as `segmentReceipt`. The
/// handler and the store it reaches are the daemon's own, so the receipt names the segment
/// holding the acceptance's records in order.
#[tokio::test(flavor = "current_thread")]
async fn a_scratch_daemon_returns_the_segment_receipt_of_an_inline_ingest() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let segments = dir.path().join("segments");
            std::fs::create_dir(&segments).unwrap();
            let config = write_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(&format!(
                "instance_role = \"scratch\"\nsegment_store_path = \"{}\"\n",
                segments.display()
            ));
            std::fs::write(&config, text).unwrap();
            let _daemon = start(&config, &socket).await;
            let connection = connect(&socket).await.unwrap();
            let client = connection.client.clone();
            let mut request = client.ingest_request();
            let mut input = request.get().init_request();
            input.set_request_id("segment-receipt-1");
            input.set_source("segment-receipt");
            input.set_format(wire::Format::Log);
            input.set_bytes(b"alpha\nbeta\n");
            let response = request.send().promise.await.unwrap();
            let artifact = rpc_ok(response.get().unwrap().get_result().unwrap());
            let receipt = match artifact.get_segment_receipt().unwrap().which().unwrap() {
                wire::optional_segment_receipt::Value(value) => value.unwrap(),
                wire::optional_segment_receipt::Absent(()) => {
                    panic!("a scratch acceptance carries its segment receipt")
                }
            };
            assert_eq!(receipt.get_first_ordinal(), 0);
            assert_eq!(receipt.get_last_ordinal(), 1);
        })
        .await;
}

/// Value: `recordsSearch` on a daemon with a segment store answers from a scan of that store
/// and `recordsSearch` on a daemon without one answers from the database. Protects: a literal
/// selects the segment records that hold it, each with a segment identity, the text section
/// names the byte-literal match, a result over the limit is reported as limited and
/// incomplete with an unknown count, and the database route keeps its record identities.
#[tokio::test(flavor = "current_thread")]
async fn records_search_answers_from_the_segment_scan_only_where_a_segment_store_is_open() {
    tokio::task::LocalSet::new()
        .run_until(async {
            async fn search(
                client: &wire::sparrow::Client,
                literal: &str,
                limit: u32,
                cursor: Option<&str>,
            ) -> capnp::capability::Response<wire::sparrow::records_search_results::Owned>
            {
                let mut request = client.records_search_request();
                let mut query = request.get().init_query();
                query.reborrow().init_text().set_value(literal);
                if let Some(cursor) = cursor {
                    query.reborrow().init_cursor().set_value(cursor);
                }
                let mut scope = query.init_scope();
                scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                scope.set_limit(limit);
                scope.init_received_before().set_unix_millis(u64::MAX);
                request.send().promise.await.unwrap()
            }
            for segmented in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let data = dir.path().join("store");
                let socket = data.join("rpc.sock");
                let segments = dir.path().join("segments");
                std::fs::create_dir(&segments).unwrap();
                let config = write_server_config(dir.path(), &data, &socket);
                let mut text = std::fs::read_to_string(&config).unwrap();
                text.push_str(if segmented {
                    "instance_role = \"scratch\"\n"
                } else {
                    "instance_role = \"production\"\n"
                });
                if segmented {
                    text.push_str(&format!(
                        "segment_store_path = \"{}\"\n",
                        segments.display()
                    ));
                    text.push_str("segment_retention_floor_ms = 1000\n");
                }
                std::fs::write(&config, text).unwrap();
                let _daemon = start(&config, &socket).await;
                let connection = connect(&socket).await.unwrap();
                let client = connection.client.clone();
                let mut request = client.ingest_request();
                let mut input = request.get().init_request();
                input.set_request_id("search-1");
                input.set_source("search");
                input.set_format(wire::Format::Log);
                input.set_bytes(b"alpha needle-1\nbeta\nneedle-1 again\n");
                let response = request.send().promise.await.unwrap();
                rpc_ok(response.get().unwrap().get_result().unwrap());

                let answer = search(&client, "needle-1", 100, None).await;
                let results = rpc_ok(answer.get().unwrap().get_result().unwrap());
                let rows = results.get_rows().unwrap();
                assert_eq!(rows.len(), 2);
                let id = rows
                    .get(0)
                    .get_record_id()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned();
                if segmented {
                    assert!(id.starts_with("segment:"), "{id}");
                    assert!(id.ends_with(":0"), "{id}");
                    let literal = match results.get_text().unwrap().which().unwrap() {
                        wire::optional_text_results::Value(value) => value.unwrap(),
                        wire::optional_text_results::Absent(()) => panic!("no match kind"),
                    };
                    assert_eq!(
                        literal
                            .get_ranking()
                            .unwrap()
                            .get_analyzer()
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        "byte-literal"
                    );
                    assert!(matches!(
                        results.get_receipt().unwrap().get_execution().unwrap(),
                        wire::Execution::Complete
                    ));
                    // The scope starts at 0 and the floor is 1000: the first thousand
                    // milliseconds are reported as a gap and the answer as incomplete.
                    let coverage = results.get_archive_coverage().unwrap();
                    assert_eq!(coverage.get_origin().unwrap().to_str().unwrap(), "local");
                    assert_eq!(coverage.get_floor().unwrap().get_unix_millis(), 1000);
                    assert!(coverage.get_gap());
                    assert_eq!(coverage.get_gap_from().unwrap().get_unix_millis(), 0);
                    assert_eq!(coverage.get_gap_before().unwrap().get_unix_millis(), 1000);
                    assert!(matches!(
                        results.get_receipt().unwrap().get_certainty().unwrap(),
                        wire::Certainty::Incomplete
                    ));
                    let cut = search(&client, "needle-1", 1, None).await;
                    let cut = rpc_ok(cut.get().unwrap().get_result().unwrap());
                    assert_eq!(cut.get_rows().unwrap().len(), 1);
                    assert!(matches!(
                        cut.get_receipt().unwrap().get_execution().unwrap(),
                        wire::Execution::Limited
                    ));
                    assert!(matches!(
                        cut.get_receipt().unwrap().get_certainty().unwrap(),
                        wire::Certainty::Incomplete
                    ));
                    assert!(matches!(
                        cut.get_qualified_records().unwrap().which().unwrap(),
                        wire::count::Unknown(())
                    ));
                    // The cut's cursor resumes at the record over the limit: the second page
                    // holds the second record and no cursor, and that record's artifact
                    // identity reads back its bytes.
                    let next = match cut.get_page().unwrap().get_next_cursor().unwrap().which() {
                        Ok(wire::optional_text::Value(value)) => {
                            value.unwrap().to_str().unwrap().to_owned()
                        }
                        _ => panic!("a cut answer carries a cursor"),
                    };
                    let resumed = search(&client, "needle-1", 1, Some(&next)).await;
                    let resumed = rpc_ok(resumed.get().unwrap().get_result().unwrap());
                    let second = resumed.get_rows().unwrap();
                    assert_eq!(second.len(), 1);
                    let second_id = second.get(0).get_artifact_id().unwrap().to_str().unwrap();
                    assert_eq!(second_id, next);
                    assert_ne!(second_id, id);
                    assert!(matches!(
                        resumed
                            .get_page()
                            .unwrap()
                            .get_next_cursor()
                            .unwrap()
                            .which(),
                        Ok(wire::optional_text::Absent(()))
                    ));
                    let (_, bytes) = sparrow_client::read_bytes(
                        &client,
                        results
                            .get_receipt()
                            .unwrap()
                            .get_store_id()
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        second_id,
                        0,
                        second.get(0).get_byte_end() as u32,
                    )
                    .await
                    .unwrap();
                    assert_eq!(bytes, b"needle-1 again\n");
                } else {
                    assert!(id.starts_with("record:"), "{id}");
                }
            }
        })
        .await;
}

/// Value (#377): `discover` answers on the ingest socket with the store id and the instance role,
/// the one guard a sender has against sending test cruft to the live store. A store created with
/// `instance_role = "scratch"` reads `scratch` there; a store with no role reads `unspecified`,
/// which a sender refuses like `production`.
#[tokio::test(flavor = "current_thread")]
async fn the_ingest_socket_discover_reports_the_instance_role_and_store() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for (configured, expected) in [(Some("scratch"), "scratch"), (None, "unspecified")] {
                let dir = tempfile::tempdir().unwrap();
                let data = dir.path().join("store");
                let socket = data.join("rpc.sock");
                let config = write_server_config(dir.path(), &data, &socket);
                let (ingest, _) = configure_ingest_socket(dir.path(), &config, 4);
                if let Some(role) = configured {
                    let base = std::fs::read_to_string(&config).unwrap();
                    std::fs::write(&config, format!("instance_role = \"{role}\"\n{base}")).unwrap();
                }
                let _daemon = start_with_ingest(&config, &socket, &ingest).await;
                let store = cli(&socket, &["status"])["store_id"].clone();
                let discovered = cli(&ingest, &["discover"]);
                assert_eq!(discovered["instance_role"].as_str(), Some(expected));
                assert_eq!(discovered["store_id"], store);
                assert_eq!(
                    discovered["producer_profiles"],
                    purrdf_lex::json::Value::array([sparrow_client::PRODUCER_PROFILE])
                );
            }
        })
        .await;
}

/// INVARIANT (#399): a caller that requires `scratch` (and a store id) is refused by a daemon
/// that reports `unspecified`, `production` or another store, before any import call reaches
/// it, and a matching scratch store passes. The check is the non-retryable `INSTANCE_MISMATCH`
/// naming what was required and what was reported, on both the free import and the client.
#[tokio::test(flavor = "current_thread")]
async fn a_required_instance_role_and_store_refuse_a_mismatched_daemon_before_any_import_call() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let scratch = sparrow_client::Expect::new(sparrow_client::RequiredRole::Scratch);
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("input.log");
            std::fs::write(&input, b"one line\n").unwrap();
            for (role, wrong_store) in [
                (None, false),
                (Some("production"), false),
                (Some("scratch"), true),
            ] {
                let (_keep, socket, _daemon) = daemon_with_role(role).await;
                let endpoint = sparrow_client::Endpoint::Unix(socket.clone());
                let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
                let expect = if wrong_store {
                    scratch.clone().with_store_id("store:another")
                } else {
                    scratch.clone()
                };
                let error = sparrow_client::import_file_expecting(
                    &endpoint, &expect, "refused", "src", wire::Format::Log, &input,
                )
                .await
                .unwrap_err();
                let reported = role.unwrap_or("unspecified");
                assert!(
                    matches!(&error, sparrow_client::Error::Domain { code, message, retryable: false, .. }
                        if code == "INSTANCE_MISMATCH"
                            && message.contains("required instance_role scratch")
                            && message.contains(&format!("reports instance_role {reported}"))
                            && message.contains(&genuine.discovery().store_id)),
                    "{error}"
                );
                let connect =
                    sparrow_client::Client::connect_endpoint_expecting(&endpoint, &expect).await;
                assert!(
                    matches!(&connect, Err(sparrow_client::Error::Domain { code, .. }) if code == "INSTANCE_MISMATCH"),
                    "client connected despite the mismatch"
                );
                assert!(
                    !import_reached(&genuine, "refused").await,
                    "an import call reached a refused daemon"
                );
            }
            let (_keep, socket, _daemon) = daemon_with_role(Some("scratch")).await;
            let endpoint = sparrow_client::Endpoint::Unix(socket.clone());
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let expect = scratch.with_store_id(genuine.discovery().store_id.clone());
            sparrow_client::import_file_expecting(
                &endpoint, &expect, "accepted", "src", wire::Format::Log, &input,
            )
            .await
            .unwrap();
            sparrow_client::Client::connect_endpoint_expecting(&endpoint, &expect)
                .await
                .unwrap();
        })
        .await;
}

/// INVARIANT (#399): a reconnect inside the free import re-checks the expectation. A daemon
/// replaced by a production store after the first attempt's retryable refusal is refused with
/// `INSTANCE_MISMATCH` naming the journal left on the first store, no import call reaches it,
/// and no cancel is attempted: the first store's journal stays staged.
#[tokio::test(flavor = "current_thread")]
async fn a_reconnect_inside_the_import_refuses_a_daemon_swapped_to_another_role() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let (dir, socket, _scratch) = daemon_with_role(Some("scratch")).await;
            let (_other_dir, other_socket, _production) =
                daemon_with_role(Some("production")).await;
            let first = sparrow_client::Client::connect(&socket).await.unwrap();
            let other = sparrow_client::Client::connect(&other_socket)
                .await
                .unwrap();
            let proxy_socket = dir.path().join("proxy.sock");
            let (state, proxy) = relay(&proxy_socket, first.capability().clone());
            state.refuse_publish.set(Some(("RESOURCE_LIMIT", true)));
            *state.swap_backend_after_refused_publish.borrow_mut() =
                Some(other.capability().clone());
            let input = dir.path().join("input.log");
            std::fs::write(&input, b"one line\n").unwrap();
            let expect = sparrow_client::Expect::new(sparrow_client::RequiredRole::Scratch)
                .with_store_id(first.discovery().store_id.clone());
            let error = sparrow_client::import_file_expecting(
                &sparrow_client::Endpoint::Unix(proxy_socket),
                &expect,
                "swapped",
                "src",
                wire::Format::Log,
                &input,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(&error, sparrow_client::Error::Domain { code, message, retryable: false, .. }
                    if code == "INSTANCE_MISMATCH" && message.contains("stays staged")),
                "{error}"
            );
            assert!(import_reached(&first, "swapped").await);
            assert!(
                !import_reached(&other, "swapped").await,
                "an import call reached the swapped daemon"
            );
            proxy.abort();
        })
        .await;
}

/// INVARIANT (#280): a declaration above the import bound answers a non-retryable
/// INVALID_ARGUMENT that names the bound and the remedy, Discovery advertises that same bound
/// before any declaration, status counts the refusal, and an in-bound import begins unchanged.
#[tokio::test(flavor = "current_thread")]
async fn an_over_bound_declaration_is_permanent_named_advertised_and_counted() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let daemon = start(&config, &socket).await;
            let connection = connect(&socket).await.unwrap();
            let client = connection.client.clone();
            let bound = sparrow_core::MAX_IMPORT_BYTES;
            let discovered = client.discover_request().send().promise.await.unwrap();
            let discovery = rpc_ok(discovered.get().unwrap().get_result().unwrap());
            assert_eq!(discovery.get_max_import_bytes(), bound);
            let mut request = client.import_begin_request();
            let mut begin = request.get().init_request();
            begin.set_request_id("over-bound");
            begin.set_source("oversized");
            begin.set_format(wire::Format::Log);
            begin.set_byte_length(bound + 1);
            begin.set_payload_id(format!("blake3:{}", "0".repeat(64)));
            let response = request.send().promise.await.unwrap();
            let result = response.get().unwrap().get_result().unwrap();
            let wire::result::Error(error) = result.which().unwrap() else {
                panic!("an over-bound declaration was admitted");
            };
            let error = error.unwrap();
            assert_eq!(
                error.get_code().unwrap().to_str().unwrap(),
                "INVALID_ARGUMENT"
            );
            assert!(!error.get_retryable());
            let message = error.get_message().unwrap().to_str().unwrap();
            assert!(
                message.contains(&format!("at most {bound} bytes")) && message.contains("split"),
                "{message}"
            );
            begin_import(&client, "in-bound", "numbered").await.unwrap();
            let response = client.status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            assert_eq!(status.get_import_over_bound_refusals(), 1);
            drop(connection);
            drop(daemon);
        })
        .await;
}

/// A log above the fixed metadata ceiling and below the configured limit publishes as
/// ordered parts and completes its claim, even when all its bytes fit in a single import.
#[tokio::test(flavor = "current_thread")]
async fn a_consume_file_above_the_metadata_record_ceiling_publishes_ordered_parts() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness_with(dir.path(), Default::default(), |config| {
                config.max_records = 40_000;
                config.disk_budget = 4 << 30;
                config.open_store().unwrap()
            })
            .await;
            assert_eq!(harness.client.discovery().max_records_per_artifact, 40_000);
            let mut input = b"a\n".repeat(32_768);
            input.extend_from_slice(b"final marker\n");
            let (manifest, claim) = harness.publish("many.log", "log", &input).await;
            let parts = harness.parts(&manifest, "log", &input);
            assert_eq!(parts.len(), 2);
            for ((format, artifact), count) in parts.iter().zip([32_768, 1]) {
                assert_eq!(format, "log");
                assert_eq!(
                    harness.store.artifact(artifact).unwrap().record_ids.len(),
                    count
                );
            }

            let now = sparrow_server::now().unwrap();
            let removed = harness.root.remove(&claim, now).await.unwrap();
            assert_eq!(
                removed.published_artifact.as_deref(),
                Some(manifest.as_str())
            );
            assert_eq!(removed.removed_at, Some(now));
            assert!(!harness.producer.join("many.log").try_exists().unwrap());
            assert!(
                !harness
                    .producer
                    .join(".sparrow-inflight")
                    .join(removed.import_id)
                    .try_exists()
                    .unwrap()
            );
            assert!(
                !dir.path()
                    .join("producer.sparrow-quarantine")
                    .try_exists()
                    .unwrap()
            );
        })
        .await;
}

/// INVARIANT (#285, condition 1): the source of a set claim stays held, and its bytes
/// are unchanged, for as long as the claim is pending: before the manifest and while it is
/// accepted and not yet recorded. With no archive configured, eviction holds at `ArchiveLag`
/// and retires no part, so the claim's parts stay stored and `publish` completes the set. Once
/// `publish` completes, removal succeeds.
#[tokio::test]
async fn a_set_claims_source_stays_held_while_the_claim_is_pending() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for manifest_accepted in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let harness = set_harness(dir.path()).await;
                let input = chunk_lines(0, 50, b'p');
                let mut claim = harness.claim("held.jsonl", "jsonl", &input).await;
                let uploaded = harness
                    .upload(
                        &harness.client,
                        &claim,
                        &sparrow_client::parts::Resume::fresh(),
                    )
                    .await;
                let journal = claim.journal().clone();
                if manifest_accepted {
                    sparrow_client::parts::ingest_manifest(
                        &harness.client,
                        &journal.request_id,
                        &journal.source,
                        sparrow_client::Format::Jsonl,
                        input.len() as u64,
                        &uploaded,
                    )
                    .await
                    .unwrap();
                } else {
                    // Eviction is offered part 0 and holds: it retires nothing.
                    harness.evict_held(1);
                    assert!(matches!(
                        harness.part_state(&claim, 0),
                        sparrow_core::PartReceiptState::Stored(_)
                    ));
                }
                let now = sparrow_server::now().unwrap();
                harness.root.remove(&claim, now).await.unwrap_err();
                assert_eq!(
                    std::fs::read(
                        harness
                            .producer
                            .join(".sparrow-inflight")
                            .join(&journal.import_id)
                    )
                    .unwrap(),
                    input,
                    "manifest_accepted {manifest_accepted}: the claimed source is unchanged"
                );
                if !manifest_accepted {
                    harness.evict_held(20);
                    harness.reclaim();
                }
                harness
                    .publish_claim(&harness.client, &mut claim)
                    .await
                    .unwrap();
                harness.root.remove(&claim, now).await.unwrap();
            }
        })
        .await;
}

/// INVARIANT (#285, condition 2, review-pr286 B1): with no archive configured, eviction
/// holds at `ArchiveLag` and retires no record of a set part, so a part is never answered as
/// evicted and never sent again. Every part keeps its original artifact, the claim publishes
/// from the stored parts, and each source line is read exactly once.
#[tokio::test]
async fn a_set_part_without_an_archive_is_held_by_eviction_and_read_exactly_once() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let input = chunk_lines(0, 50, b'p');
            let mut claim = harness.claim("held-parts.jsonl", "jsonl", &input).await;
            let first = harness
                .upload(
                    &harness.client,
                    &claim,
                    &sparrow_client::parts::Resume::fresh(),
                )
                .await;
            assert_eq!(first.len(), 3);

            // Eviction is offered every record of part 0, one at a time and all at once, and
            // holds each time: no part is evicting or evicted.
            harness.evict_held(1);
            harness.evict_held(19);
            harness.reclaim();
            for index in 0..3 {
                assert!(matches!(
                    harness.part_state(&claim, index),
                    sparrow_core::PartReceiptState::Stored(_)
                ));
            }
            let manifest = harness
                .publish_claim(&harness.client, &mut claim)
                .await
                .unwrap();
            let parts = harness.parts(&manifest, "jsonl", &input);
            assert_eq!(parts.len(), 3);
            for (part, original) in parts.iter().zip(&first) {
                assert_eq!(part.1, original.1, "a held part keeps its artifact");
            }
            harness.assert_lines_read_once(&manifest, 50);
            let now = sparrow_server::now().unwrap();
            harness.root.remove(&claim, now).await.unwrap();
        })
        .await;
}

/// INVARIANT (#285): a restarted attempt skips the parts the daemon recorded and cuts the rest
/// under the limits as they stand now. With the limits grown, even to admit the whole file in
/// one part, the claim still finishes as a set and no byte is read twice. A claim whose parts
/// are all recorded writes its manifest with no limit read.
#[tokio::test]
async fn a_restarted_attempt_under_grown_limits_skips_its_recorded_parts() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_client::parts;
            let input = chunk_lines(0, 50, b'p');
            let limits = |harness: &SetHarness| {
                parts::PartLimits::from_discovery(
                    harness.client.discovery(),
                    sparrow_core::SYSLOG_MESSAGE_BYTES as u64,
                )
                .unwrap()
            };
            for grown in [40, 60] {
                let dir = tempfile::tempdir().unwrap();
                let harness = set_harness(dir.path()).await;
                let mut claim = harness.claim("grown.jsonl", "jsonl", &input).await;
                let first = parts::next_cut(
                    &input[..],
                    input.len() as u64,
                    0,
                    0,
                    sparrow_client::Format::Jsonl,
                    &limits(&harness),
                )
                .unwrap();
                let recorded = harness.publish_prefix(&claim, &input, &[first]).await;
                harness.scale(grown);
                let wider = harness.reconnect().await;
                let manifest = harness.publish_claim(&wider, &mut claim).await.unwrap();
                let listed = harness.parts(&manifest, "jsonl", &input);
                assert_eq!(listed.len(), 2, "grown {grown}: a set, never one artifact");
                assert_eq!(listed[0].1, recorded[0], "the recorded part is skipped");
                harness.assert_lines_read_once(&manifest, 50);
            }

            // Every part recorded: the manifest needs no limit.
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let mut claim = harness.claim("all.jsonl", "jsonl", &input).await;
            let uploaded = harness
                .upload(&harness.client, &claim, &parts::Resume::fresh())
                .await;
            let parts::Frontier::Recorded(resume) =
                parts::recorded_prefix(&harness.client, &claim.journal().request_id)
                    .await
                    .unwrap()
            else {
                panic!("a recorded set continues, it is not measured");
            };
            assert_eq!(resume.parts.len(), uploaded.len());
            let missing = parts::MissingLimits {
                max_import_bytes: true,
                raw_record_bytes: true,
                retirement: true,
            };
            let journal = claim.journal().clone();
            let listed = parts::upload_parts(
                &harness.client,
                &journal.request_id,
                &journal.source,
                sparrow_client::Format::Jsonl,
                &harness.source(&claim),
                Err(missing),
                &parts::ClaimParts::default(),
                &std::sync::Arc::new(parts::PartsProgress::default()),
                &resume,
            )
            .await
            .unwrap();
            assert_eq!(listed, uploaded, "no cut was needed, so no limit was read");
            let manifest = harness
                .publish_claim(&harness.client, &mut claim)
                .await
                .unwrap();
            assert_eq!(
                harness.parts(&manifest, "jsonl", &input).len(),
                uploaded.len()
            );
        })
        .await;
}

/// INVARIANT: a publication whose acknowledgement outlasts the attempt's deadline commits
/// once. The daemon committed the artifact before the reply was withheld; the attempt is
/// dropped, as the watch's deadline drops it, and the retry sends the same request id on a new
/// connection. The daemon answers it with the first artifact, so the store holds one artifact
/// and one record, not two.
#[tokio::test]
async fn a_publication_acknowledged_after_its_deadline_is_not_published_twice() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::consumption::Recovery;
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let relay_path = dir.path().join("deadline.sock");
            let (relay_state, proxy) = relay(&relay_path, harness.client.capability().clone());
            let input = chunk_lines(0, 1, b'd');
            let mut claim = harness.claim("late.jsonl", "jsonl", &input).await;
            let import_id = claim.journal().import_id.clone();

            // The relay forwards `importPublish`, which commits, then withholds the reply. The
            // attempt is dropped once the commit has reached the relay: the deadline's effect,
            // with no clock.
            relay_state.withhold_publication.set(Some(0));
            let slow = sparrow_client::Client::connect(&relay_path).await.unwrap();
            let attempt = Default::default();
            tokio::select! {
                () = relay_state.first_accepted.notified() => {}
                result = harness.root.publish(&slow, &mut claim, &attempt) => {
                    panic!("the acknowledgement was not withheld: {result:?}");
                }
                () = tokio::time::sleep(HANG_GUARD) => panic!("no publication reached the relay"),
            }
            drop(slow);
            let first = relay_state.accepted.borrow().as_ref().unwrap().id.clone();
            let committed = harness.store.consumption_get(&import_id).unwrap();
            assert_eq!(
                committed.published_artifact.as_deref(),
                Some(first.as_str())
            );

            // The retry: the claim is recovered and sent again under the same request id.
            let Recovery::Claimed(mut retry) = harness
                .root
                .recover(&import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            else {
                panic!("a published claim whose source is not removed stays claimed");
            };
            let again = harness.reconnect().await;
            let second = harness.publish_claim(&again, &mut retry).await.unwrap();
            assert_eq!(second, first, "the retry returns the first outcome");
            let now = sparrow_server::now().unwrap();
            assert_eq!(harness.store.artifacts(now).unwrap().len(), 1);
            assert_eq!(harness.store.records(now).unwrap().len(), 1);
            assert_eq!(harness.read(&first, input.len() as u64), input);
            proxy.abort();
        })
        .await;
}

/// INVARIANT: an attempt dropped before the daemon receives its publication leaves no artifact
/// or record, and the retry under the same request id publishes the claim exactly once.
#[tokio::test]
async fn a_publication_dropped_before_the_commit_is_published_once_by_the_retry() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::consumption::Recovery;
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let relay_path = dir.path().join("undelivered.sock");
            let (relay_state, proxy) = relay(&relay_path, harness.client.capability().clone());
            let input = chunk_lines(0, 1, b'u');
            let mut claim = harness.claim("early.jsonl", "jsonl", &input).await;
            let import_id = claim.journal().import_id.clone();

            // The relay holds `importPublish` before forwarding it: the attempt is dropped with
            // nothing committed.
            relay_state.hold_publication_unforwarded.set(true);
            let slow = sparrow_client::Client::connect(&relay_path).await.unwrap();
            let attempt = Default::default();
            tokio::select! {
                () = relay_state.publish_received.notified() => {}
                result = harness.root.publish(&slow, &mut claim, &attempt) => {
                    panic!("the publication was not held: {result:?}");
                }
                () = tokio::time::sleep(HANG_GUARD) => panic!("no publication reached the relay"),
            }
            drop(slow);
            let now = sparrow_server::now().unwrap();
            assert!(harness.store.artifacts(now).unwrap().is_empty());
            assert!(harness.store.records(now).unwrap().is_empty());
            assert!(
                harness
                    .store
                    .consumption_get(&import_id)
                    .unwrap()
                    .published_artifact
                    .is_none()
            );

            // The retry: the claim is recovered and sent again under the same request id.
            relay_state.hold_publication_unforwarded.set(false);
            let Recovery::Claimed(mut retry) = harness.root.recover(&import_id, now).await.unwrap()
            else {
                panic!("an unpublished claim whose source is not removed stays claimed");
            };
            let again = harness.reconnect().await;
            let published = harness.publish_claim(&again, &mut retry).await.unwrap();
            assert_eq!(harness.store.artifacts(now).unwrap().len(), 1);
            assert_eq!(harness.store.records(now).unwrap().len(), 1);
            assert_eq!(harness.read(&published, input.len() as u64), input);
            proxy.abort();
        })
        .await;
}

/// INVARIANT (#596): a set whose second part is committed but whose acknowledgement is lost
/// is published exactly once per line. The retry recovers the claim under the same request ids,
/// and the parts the daemon already holds are not stored again.
#[tokio::test]
async fn a_set_part_committed_without_its_acknowledgement_is_not_stored_twice() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::consumption::Recovery;
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let relay_path = dir.path().join("withheld-part.sock");
            let (relay_state, proxy) = relay(&relay_path, harness.client.capability().clone());
            let lines = 50;
            let input = chunk_lines(0, lines, b'w');
            let mut claim = harness.claim("withheld.jsonl", "jsonl", &input).await;
            let import_id = claim.journal().import_id.clone();

            // The first part publication passes; the second is committed by the daemon and its
            // acknowledgement is withheld, as a lost reply would be.
            relay_state.withhold_publication.set(Some(1));
            let slow = sparrow_client::Client::connect(&relay_path).await.unwrap();
            let attempt = Default::default();
            tokio::select! {
                () = relay_state.first_accepted.notified() => {}
                result = harness.root.publish(&slow, &mut claim, &attempt) => {
                    panic!("the second part was not withheld: {result:?}");
                }
                () = tokio::time::sleep(HANG_GUARD) => panic!("no second part reached the relay"),
            }
            drop(slow);
            proxy.abort();

            // The retry: the claim is recovered and the set is published under the same request ids.
            let now = sparrow_server::now().unwrap();
            let Recovery::Claimed(mut retry) = harness.root.recover(&import_id, now).await.unwrap()
            else {
                panic!("an unpublished set claim whose source is not removed stays claimed");
            };
            let again = harness.reconnect().await;
            let published = harness.publish_claim(&again, &mut retry).await.unwrap();
            let parts = harness.parts(&published, "jsonl", &input);
            assert!(parts.len() >= 2, "the input is published as a set of parts");
            harness.assert_lines_read_once(&published, lines);
        })
        .await;
}

/// INVARIANT (#285): a draft at the frontier that the limits as they stand no longer admit, or
/// whose payload is not the file's bytes at its span, is cancelled and waited for, and the part
/// is cut again at its index under the current limits. The parts read in order are the source.
#[tokio::test]
async fn a_frontier_draft_under_shrunk_limits_is_cancelled_and_recut_at_its_index() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let input = chunk_lines(0, 50, b'p');
            // (limits after the draft, the draft's bytes for part 1)
            for (shrunk, draft) in [
                (10, chunk_lines(20, 20, b'p')),
                (20, chunk_lines(20, 20, b'q')),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let harness = set_harness(dir.path()).await;
                let mut claim = harness.claim("shrunk.jsonl", "jsonl", &input).await;
                harness
                    .publish_prefix(
                        &claim,
                        &input,
                        &[sparrow_client::parts::PartSpan {
                            index: 0,
                            start: 0,
                            length: 20 * 65_536,
                            format: sparrow_client::Format::Jsonl,
                        }],
                    )
                    .await;
                let now = sparrow_server::now().unwrap();
                stage_draft(&harness, &set_part_request(&claim, 1), &draft, now);
                harness.scale(shrunk);
                let narrower = harness.reconnect().await;
                let error = harness
                    .publish_claim(&narrower, &mut claim)
                    .await
                    .unwrap_err();
                assert!(
                    pending_text(&error)
                        .contains("part 1 waits for reclamation of its cancelled draft"),
                    "{error}"
                );
                // Still waiting while the cancelled row is not reclaimed: nothing is begun.
                let error = harness
                    .publish_claim(&narrower, &mut claim)
                    .await
                    .unwrap_err();
                assert!(
                    pending_text(&error).contains("part 1 waits for reclamation"),
                    "{error}"
                );
                assert!(matches!(
                    harness.part_state(&claim, 1),
                    sparrow_core::PartReceiptState::Absent
                ));
                harness.reclaim();
                let manifest = harness.publish_claim(&narrower, &mut claim).await.unwrap();
                harness.parts(&manifest, "jsonl", &input);
                harness.assert_lines_read_once(&manifest, 50);
            }
        })
        .await;
}

/// INVARIANT (#285): a frontier whose lapsed draft is not reclaimed yet is waited for: nothing is
/// begun while its status reports IMPORT_EXPIRED, the part begins only once the status is
/// NOT_FOUND, the pending text names the wait, and the claim completes with no operator.
#[tokio::test]
async fn a_frontier_refused_by_shrunk_limits_waits_for_reclaim_then_completes() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let input = chunk_lines(0, 50, b'p');
            let mut claim = harness.claim("lapsed.jsonl", "jsonl", &input).await;
            harness
                .publish_prefix(
                    &claim,
                    &input,
                    &[sparrow_client::parts::PartSpan {
                        index: 0,
                        start: 0,
                        length: 20 * 65_536,
                        format: sparrow_client::Format::Jsonl,
                    }],
                )
                .await;
            // A draft begun at time 1 has a lease that ended long ago.
            let request = set_part_request(&claim, 1);
            stage_draft(&harness, &request, &chunk_lines(20, 20, b'p'), 1);
            let status = |harness: &SetHarness| {
                harness
                    .store
                    .ingest_status(
                        &sparrow_core::IngestSelector::Request(request.clone()),
                        Default::default(),
                        sparrow_server::now().unwrap(),
                    )
                    .unwrap_err()
                    .code
            };
            assert_eq!(status(&harness), "IMPORT_EXPIRED");
            let error = harness
                .publish_claim(&harness.client, &mut claim)
                .await
                .unwrap_err();
            assert!(
                pending_text(&error).contains("part 1 waits for reclamation"),
                "{error}"
            );
            assert_eq!(status(&harness), "IMPORT_EXPIRED", "nothing was begun");
            harness.reclaim();
            assert_eq!(status(&harness), "NOT_FOUND");
            let manifest = harness
                .publish_claim(&harness.client, &mut claim)
                .await
                .unwrap();
            harness.parts(&manifest, "jsonl", &input);
            harness
                .root
                .remove(&claim, sparrow_server::now().unwrap())
                .await
                .unwrap();
        })
        .await;
}

/// INVARIANT (#285): a draft at index 0 never takes the single path, whatever the limits now
/// admit. A live draft that the grown limits still admit continues, and the claim finishes as a
/// set. A lapsed draft that is not reclaimed yet is waited for, and nothing is published.
#[tokio::test]
async fn a_draft_at_index_zero_never_takes_the_single_path() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let input = chunk_lines(0, 30, b'p');
            for lapsed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let harness = set_harness(dir.path()).await;
                let mut claim = harness.claim("zero.jsonl", "jsonl", &input).await;
                let now = if lapsed {
                    1
                } else {
                    sparrow_server::now().unwrap()
                };
                stage_draft(
                    &harness,
                    &set_part_request(&claim, 0),
                    &chunk_lines(0, 20, b'p'),
                    now,
                );
                harness.scale(60);
                let wider = harness.reconnect().await;
                let outcome = harness.publish_claim(&wider, &mut claim).await;
                if lapsed {
                    let error = outcome.unwrap_err();
                    assert!(
                        pending_text(&error).contains("part 0 waits for reclamation"),
                        "{error}"
                    );
                    assert!(claim.journal().published_artifact.is_none());
                    assert!(matches!(
                        harness.part_state(&claim, 0),
                        sparrow_core::PartReceiptState::Absent
                    ));
                } else {
                    let manifest = outcome.unwrap();
                    assert_eq!(harness.parts(&manifest, "jsonl", &input).len(), 2);
                    assert_eq!(
                        claim.journal().published_artifact.as_deref(),
                        Some(manifest.as_str())
                    );
                }
            }
        })
        .await;
}

/// INVARIANT (#280, OR-A): a consume file above the import bound is published as ordered
/// parts and a manifest, the claim records the manifest, and its source is removed through
/// the manifest proof; the part records are ordinary readable records.
#[tokio::test]
async fn over_bound_consume_file_is_split_into_ordered_parts_and_removed() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            // 50 lines of one chunk each: 2.5 times the 20-chunk import bound.
            let line = |index: usize| {
                let mut line = format!("{{\"line\":{index},\"pad\":\"").into_bytes();
                line.resize(65_536 - 3, b'p');
                line.extend_from_slice(b"\"}\n");
                line
            };
            let input: Vec<u8> = (0..50).flat_map(line).collect();
            let (manifest, claim) = harness.publish("big.jsonl", "jsonl", &input).await;
            let journal = claim.journal().clone();
            assert_eq!(
                journal.published_artifact.as_deref(),
                Some(manifest.as_str())
            );
            let parts = harness.parts(&manifest, "jsonl", &input);
            assert_eq!(parts.len(), 3);
            assert!(parts.iter().all(|(format, _)| format == "jsonl"));
            let now = sparrow_server::now().unwrap();
            assert!(harness.store.records(now).unwrap().len() >= 50);
            let removed = harness.root.remove(&claim, now).await.unwrap();
            assert!(removed.removed_at.is_some());
            assert!(
                !harness
                    .producer
                    .join(".sparrow-inflight")
                    .join(&journal.import_id)
                    .exists()
            );
        })
        .await;
}

/// The packaged shipper hands over the whole file even without a reachable store.
/// A real consume worker publishes the parts and manifest, and two later runs use
/// exact, held bytes before removing the spool original.
#[tokio::test(flavor = "current_thread")]
async fn shipper_reaps_an_over_bound_file_only_after_its_ordered_manifest_matches() {
    use sparrow_server::watches::{ConsumeWorker, WatchRegistry};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let spool = dir.path().join("spool");
            let intake = dir.path().join("intake");
            let root = intake.join("reports");
            let state = dir.path().join("ship");
            let socket = dir.path().join("store/rpc.sock");
            std::fs::create_dir(&spool).unwrap();
            std::fs::create_dir_all(&root).unwrap();
            let filename = "whole.json";
            let original = spool.join(filename);
            let mut input = br#"{"message":""#.to_vec();
            input.resize(20 * 65_536 + 1, b'x');
            input.extend_from_slice(br#""}"#);
            std::fs::write(&original, &input).unwrap();
            let ship_config = dir.path().join("ship.toml");
            std::fs::write(
                &ship_config,
                format!(
                    "intake_root = {intake:?}\nstate_dir = {state:?}\nmax_chunk_bytes = 1048576\n\
                     max_chunk_lines = 32768\nmax_files_per_run = 64\n\
                     max_pending_bytes = 1048576\nmax_queue_bytes = 1048576\n\
                     sparrow = {:?}\nsocket = {socket:?}\n\n\
                     [[source]]\nname = \"reports\"\ndir = {spool:?}\npattern = \"*.json\"\n\
                     rule = \"settled\"\nformat = \"json\"\nsettle_seconds = 0\n\
                     delete_acknowledged = true\n",
                    env!("CARGO_BIN_EXE_sparrow-rpc-fixture"),
                ),
            )
            .unwrap();
            let run_ship = async || {
                let config = ship_config.clone();
                let output = tokio::task::spawn_blocking(move || ship(&config))
                    .await
                    .unwrap();
                assert!(output.status.success(), "{output:?}");
                String::from_utf8(output.stdout).unwrap()
            };
            let report = run_ship().await;
            assert!(report.contains("reports: fed 1"), "{report}");
            assert!(report.contains("store unreachable"), "{report}");
            assert_eq!(std::fs::read(root.join(filename)).unwrap(), input);
            assert_eq!(std::fs::read(&original).unwrap(), input);

            let watches = WatchRegistry::default();
            let harness = set_harness_with(dir.path(), watches.clone(), |config| {
                let store = config.open_store().unwrap();
                let bounds = store
                    .scale_retirement_for_tests(set_limits(20), 1024)
                    .unwrap();
                assert!(bounds.import_bytes < input.len() as u64);
                store
            })
            .await;
            let mut definition = watch_definition(&root, "completed", 0, 16, 16);
            definition.source = "set-source".into();
            definition.format = "json".into();
            let worker = ConsumeWorker::start(
                harness.store.clone(),
                &[definition],
                socket.clone(),
                watches,
                std::sync::Arc::new(tokio::sync::Semaphore::new(4)),
            )
            .unwrap();
            watch_until(harness.client.capability(), |watch| {
                watch.get_completed_claims() == 1
            })
            .await;
            let claims = harness
                .store
                .consumption_claims_matching(
                    0,
                    sparrow_server::now().unwrap(),
                    Some(("completed", filename.as_bytes())),
                )
                .unwrap();
            assert_eq!(claims.len(), 1);
            let manifest = claims[0].journal.published_artifact.as_deref().unwrap();
            assert!(harness.parts(manifest, "json", &input).len() > 1);
            assert_eq!(std::fs::read(&original).unwrap(), input);

            // A same-length file whose bytes differ has no set acknowledgment.
            let wrong = dir.path().join("wrong.json");
            let mut other = input.clone();
            other[20] = b'y';
            std::fs::write(&wrong, other).unwrap();
            let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args(["parts", "verify", "set-source", manifest, "--match-stdin"])
                .stdin(std::fs::File::open(&wrong).unwrap())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .admitted_spawn()
                .unwrap();
            let output = tokio::time::timeout(CHILD_DEADLINE, child.wait_with_output())
                .await
                .unwrap()
                .unwrap();
            assert!(!output.status.success(), "{output:?}");
            let mismatch =
                purrdf_lex::json::read_slice(&output.stdout, purrdf_lex::json::Limits::default())
                    .unwrap_or_else(|error| panic!("{error}: {output:?}"));
            assert_eq!(mismatch["matches_input"].as_bool(), Some(false));

            let aside = spool.join(format!(".reaping-{filename}"));
            let report = run_ship().await;
            assert!(
                report.contains("deleted 0 acknowledged, set aside 1"),
                "{report}"
            );
            assert!(!original.exists());
            assert_eq!(std::fs::read(&aside).unwrap(), input);
            // A lost local receipt must restart the two-run confirmation.
            let receipt = std::fs::read_dir(&state)
                .unwrap()
                .map(|entry| entry.unwrap())
                .find(|entry| entry.file_name().to_string_lossy().starts_with(".ordered-"))
                .unwrap();
            std::fs::remove_file(receipt.path()).unwrap();
            let report = run_ship().await;
            assert!(
                report.contains("deleted 0 acknowledged, set aside 1"),
                "{report}"
            );
            assert_eq!(std::fs::read(&aside).unwrap(), input);

            let report = run_ship().await;
            assert!(
                report.contains("deleted 1 acknowledged, set aside 0"),
                "{report}"
            );
            assert!(!aside.exists());
            worker.shutdown().await.unwrap();
        })
        .await;
}

/// INVARIANT (#499): the shipped CLI retains the completed file, resumes after an
/// interrupted publication without duplicating parts, and returns one reconstructible manifest.
#[tokio::test]
async fn cli_ingest_resumes_ordered_parts_and_keeps_ordinary_receipts() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let relay_path = dir.path().join("ingest.sock");
            let (relay_state, proxy) = relay(&relay_path, harness.client.capability().clone());
            let state_dir = dir.path().join("state");
            let source = "set-source";
            let run = |socket: &Path, request: &str, format: &str, input: &Path| {
                tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(socket)
                    .args(["ingest", request, source, format])
                    .arg(input)
                    .env("XDG_STATE_HOME", &state_dir)
                    .kill_on_drop(true)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .admitted_spawn()
                    .unwrap()
            };
            let receipt = async |child: tokio::process::Child| {
                let output = tokio::time::timeout(CHILD_DEADLINE, child.wait_with_output())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                purrdf_lex::json::read_slice(&output.stdout, purrdf_lex::json::Limits::default())
                    .unwrap()
            };
            let file = dir.path().join("events.jsonl");
            let one = chunk_lines(0, 1, b'x');
            std::fs::write(&file, &one).unwrap();
            let single = receipt(run(&harness.socket, "single", "jsonl", &file)).await;
            assert_eq!(single["format"].as_str(), Some("jsonl"));
            assert_eq!(single["durability"].as_str(), Some("durable"));
            assert_eq!(
                harness.read(single["artifact_id"].as_str().unwrap(), one.len() as u64),
                one
            );

            let input = chunk_lines(0, 45, b'b');
            std::fs::write(&file, &input).unwrap();
            relay_state.withhold_publication.set(Some(1));
            let mut interrupted = run(&relay_path, "large", "jsonl", &file);
            tokio::select! {
                () = relay_state.first_accepted.notified() => {}
                result = interrupted.wait() => panic!("CLI ended before interruption: {result:?}"),
                () = tokio::time::sleep(HANG_GUARD) => panic!("no durable part reached the relay"),
            }
            interrupted.kill().await.unwrap();
            let second = relay_state.accepted.borrow().as_ref().unwrap().id.clone();
            assert_eq!(std::fs::read(&file).unwrap(), input);

            let accepted = receipt(run(&harness.socket, "large", "jsonl", &file)).await;
            let manifest = &accepted["manifest"];
            assert_eq!(manifest["durability"].as_str(), Some("durable"));
            let id = manifest["artifact_id"].as_str().unwrap();
            let parts = harness.parts(id, "jsonl", &input);
            assert_eq!(parts.len(), 3);
            assert_eq!(parts[1].1, second);
            for (part, (_, artifact)) in accepted["parts"].as_array().unwrap().iter().zip(parts) {
                assert_eq!(part["artifact_id"].as_str(), Some(artifact.as_str()));
            }
            assert_eq!(
                receipt(run(&harness.socket, "large", "jsonl", &file)).await,
                accepted
            );
            assert_eq!(std::fs::read(&file).unwrap(), input);

            let large_packet = vec![b's'; sparrow_core::SYSLOG_MESSAGE_BYTES + 1];
            std::fs::write(&file, &large_packet).unwrap();
            let published = receipt(run(&harness.socket, "packet", "syslog", &file)).await;
            let manifest = published["manifest"]["artifact_id"].as_str().unwrap();
            let parts = harness.parts(manifest, "syslog", &large_packet);
            assert_eq!(parts.len(), 2);
            assert!(parts.iter().all(|(format, _)| format == "opaque"));
            proxy.abort();
        })
        .await;
}

/// A direct CLI file set resumes a physically reclaimed, unaccepted part without
/// publishing the certified prefix again or moving the original source.
#[tokio::test]
async fn cli_ingest_reoffers_a_reclaimed_part_and_preserves_its_certified_prefix() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let relay_socket = dir.path().join("expiry.sock");
            let (relay_state, _proxy) = relay(&relay_socket, harness.client.capability().clone());
            let state = dir.path().join("state");
            let file = dir.path().join("events.jsonl");
            let input = chunk_lines(0, 45, b'p');
            std::fs::write(&file, &input).unwrap();
            let run = async |socket: &Path| {
                let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(socket)
                    .args(["ingest", "lapsed-part", "set-source", "jsonl"])
                    .arg(&file)
                    .env("XDG_STATE_HOME", &state)
                    .kill_on_drop(true)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .admitted_spawn()
                    .unwrap();
                tokio::time::timeout(CHILD_DEADLINE, child.wait_with_output())
                    .await
                    .unwrap()
                    .unwrap()
            };

            relay_state.publish_refusal_skip.set(1);
            relay_state
                .refuse_publish
                .set(Some(("RESOURCE_LIMIT", true)));
            let refused = run(&relay_socket).await;
            assert!(!refused.status.success(), "{refused:?}");
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("RESOURCE_LIMIT"),
                "{refused:?}"
            );
            let import = relay_state.refused_import.borrow_mut().take().unwrap();
            let now = sparrow_server::now().unwrap();
            let prefix = harness.store.artifacts(now).unwrap();
            assert_eq!(prefix.len(), 1, "exactly the first part was published");
            let first = &prefix[0].id;
            let before = harness.store.import_get(&import, now).unwrap();
            assert!(before.sealed && before.layout_complete && before.published_artifact.is_none());
            assert_eq!(
                harness
                    .store
                    .import_publish(&import, before.expires_at)
                    .unwrap_err()
                    .code,
                "IMPORT_EXPIRED"
            );
            for _ in 0..=before.layout_records {
                harness.store.import_reclaim(before.expires_at).unwrap();
            }
            assert_eq!(
                harness.store.import_get(&import, now).unwrap_err().code,
                "NOT_FOUND"
            );
            assert_eq!(std::fs::read(&file).unwrap(), input);

            let resumed = run(&harness.socket).await;
            assert!(resumed.status.success(), "{resumed:?}");
            let receipt =
                purrdf_lex::json::read_slice(&resumed.stdout, purrdf_lex::json::Limits::default())
                    .unwrap();
            let manifest = receipt["manifest"]["artifact_id"].as_str().unwrap();
            let parts = harness.parts(manifest, "jsonl", &input);
            assert_eq!(parts.len(), 3);
            assert_eq!(&parts[0].1, first);
            harness.assert_lines_read_once(manifest, 45);
            assert_eq!(std::fs::read(&file).unwrap(), input);
        })
        .await;
}

/// INVARIANT (#499): the shipped verifier reports each unavailable, missing or mismatched
/// member and returns a failing exit status for the set while a complete set succeeds.
#[tokio::test]
async fn the_cli_reports_the_current_availability_of_ordered_part_sets() {
    use sparrow_client::parts::{PartSpan, manifest_body};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let now = sparrow_server::now().unwrap();
            let source = "verify-parts";
            let store = &harness.store;
            let available = store
                .ingest("available", source, "opaque", b"1", now)
                .unwrap();
            let expired = store.ingest("expired", source, "opaque", b"2", 1).unwrap();
            let mismatched = store
                .ingest("mismatched", source, "opaque", b"34", now)
                .unwrap();
            let verify = async |request: &str, members: &[(&str, u64, wire::Format)]| {
                let mut end = 0_u64;
                let parts = members
                    .iter()
                    .enumerate()
                    .map(|(i, (id, length, format))| {
                        let row = (
                            PartSpan {
                                index: i as u32,
                                start: end,
                                length: *length,
                                format: *format,
                            },
                            (*id).to_owned(),
                        );
                        end += length;
                        row
                    })
                    .collect::<Vec<_>>();
                let bytes = manifest_body(request, source, wire::Format::Opaque, end, &parts);
                let manifest = store.ingest(request, source, "json", &bytes, now).unwrap();
                let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&harness.socket)
                    .args(["parts", "verify", source, &manifest.id])
                    .kill_on_drop(true)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .admitted_spawn()
                    .unwrap();
                let output =
                    tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
                        .await
                        .unwrap()
                        .unwrap();
                let value = purrdf_lex::json::read_slice(
                    &output.stdout,
                    purrdf_lex::json::Limits::default(),
                )
                .unwrap_or_else(|error| {
                    panic!(
                        "verify output did not contain a report: {error}\n{}",
                        String::from_utf8_lossy(&output.stderr)
                    )
                });
                (output.status.success(), value)
            };
            let first = (available.id.as_str(), 1, wire::Format::Opaque);
            let (success, complete) = verify("complete", &[first]).await;
            assert!(success, "{complete:?}");
            assert_eq!(complete["execution_status"].as_str(), Some("complete"));

            let missing = "artifact:00000000000000000000000000000000";
            let parts = [
                first,
                (expired.id.as_str(), 1, wire::Format::Opaque),
                (missing, 1, wire::Format::Opaque),
                (mismatched.id.as_str(), 1, wire::Format::Opaque),
            ];
            let (success, partial) = verify("partial", &parts).await;
            assert!(!success, "{partial:?}");
            assert_eq!(partial["execution_status"].as_str(), Some("failed"));
            let rows = partial["parts"].as_array().unwrap();
            assert_eq!(rows.len(), parts.len());
            for (index, ((id, _, _), status)) in parts
                .into_iter()
                .zip(["available", "unavailable", "missing", "mismatched"])
                .enumerate()
            {
                assert_eq!(
                    rows[index]["index"],
                    purrdf_lex::json::Value::from(index as u64)
                );
                assert_eq!(rows[index]["artifact_id"].as_str(), Some(id));
                assert_eq!(rows[index]["status"].as_str(), Some(status));
            }
        })
        .await;
}

/// INVARIANT (#280, OR-B): a json or syslog file above the import bound is taken, never
/// held for its format: its parts are stored opaque, so nothing parses a fragment, and the
/// manifest keeps the original format.
#[tokio::test]
async fn over_bound_non_line_consume_file_is_taken_as_opaque_parts() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for (name, format) in [("big.json", "json"), ("big.syslog", "syslog")] {
                // Each format has its own store: a published part holds one of the 16 import
                // journals until maintenance reclaims it, and no maintenance runs here. A syslog
                // file of 800 KiB is 13 parts at the packet limit, within those slots.
                let dir = tempfile::tempdir().unwrap();
                let harness = set_harness(dir.path()).await;
                let size = if format == "syslog" {
                    800 * 1024
                } else {
                    3 * 1024 * 1024
                };
                let mut input = b"{\"document\":\"".to_vec();
                input.resize(size, b'd');
                input.extend_from_slice(b"\"}");
                let (manifest, claim) = harness.publish(name, format, &input).await;
                let parts = harness.parts(&manifest, format, &input);
                // A json file is cut at the import bound; a syslog file at the packet limit.
                let expected = match format {
                    "syslog" => input.len().div_ceil(65_536),
                    _ => 3,
                };
                assert_eq!(parts.len(), expected, "{format}");
                for (stored, artifact) in &parts {
                    assert_eq!(stored, "opaque");
                    assert_eq!(harness.store.artifact(artifact).unwrap().format, "opaque");
                }
                harness
                    .root
                    .remove(&claim, sparrow_server::now().unwrap())
                    .await
                    .unwrap();
            }
        })
        .await;
}

/// INVARIANT (#282): a syslog file above the packet limit and under the import bound is not
/// refused at record preparation. It is cut into opaque parts of at most the packet limit, in
/// order; the manifest keeps the original format and each part's byte range; and the parts read
/// in manifest order are the source bytes (`harness.parts` checks both).
#[tokio::test]
async fn syslog_file_above_the_packet_limit_is_taken_as_ordered_opaque_parts() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let input: Vec<u8> = (0..102_400u32).map(|n| b'a' + (n % 26) as u8).collect();
            let (manifest, _claim) = harness.publish("hundred.syslog", "syslog", &input).await;
            let parts = harness.parts(&manifest, "syslog", &input);
            let lengths: Vec<u64> = parts
                .iter()
                .map(|(_, artifact)| harness.store.artifact(artifact).unwrap().byte_length)
                .collect();
            assert_eq!(lengths, [65_536, 36_864]);
            assert!(parts.iter().all(|(stored, _)| stored == "opaque"));
        })
        .await;
}

/// INVARIANT (#282): a syslog file at or under the packet limit keeps the single path: it is one
/// syslog artifact holding the source bytes, and no manifest is written.
#[tokio::test]
async fn syslog_file_at_the_packet_limit_keeps_the_single_path() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let input = vec![b'x'; 65_536];
            let (id, claim) = harness.publish("packet.syslog", "syslog", &input).await;
            assert_eq!(
                claim.journal().published_artifact.as_deref(),
                Some(id.as_str())
            );
            let receipt = harness.store.artifact(&id).unwrap();
            assert_eq!(receipt.format, "syslog");
            assert_eq!(receipt.byte_length, 65_536);
            assert_eq!(harness.read(&id, 65_536), input);
        })
        .await;
}

/// INVARIANT (#280, design 19b, RS4 and RS3): a recorded set claim whose manifest receipt is
/// gone is not planned again: publish fails STORAGE_FAILURE, ingests no manifest and leaves
/// the claim recorded, so no part is sent again. A recorded single-path claim is not stopped:
/// it returns its saved receipt. The part uploads themselves are not counted (the client has
/// no call hook); the guard's visible effect is that no manifest is ingested and the call
/// fails, which a re-plan would not do (each part would answer its saved receipt and the
/// manifest would be accepted again).
///
/// Not written here: the recorded single-path claim whose bound would now split the file (design
/// r7 R1 and r6). `set_harness` fixes the bound (`SET_ROW_BUDGET`, asserted at `import_bytes`
/// equal to `20 * 65_536`), so a second open cannot advertise a smaller one. The reason no split
/// is reached is `consumption.rs:713`: a recorded single-path claim (`published_artifact` Some)
/// returns `publish_single` before `PartLimits` and the bound are read (`consumption.rs:718-736`).
/// The `again == single_id` assertion below shows the saved receipt is returned.
#[tokio::test]
async fn recorded_set_claim_with_a_missing_manifest_receipt_plans_uploads_and_begins_nothing() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let line = |index: usize| {
                let mut line = format!("{{\"line\":{index},\"pad\":\"").into_bytes();
                line.resize(65_536 - 3, b'p');
                line.extend_from_slice(b"\"}\n");
                line
            };
            let input: Vec<u8> = (0..50).flat_map(line).collect();
            let (_, set_claim) = harness.publish("big.jsonl", "jsonl", &input).await;
            let (single_id, single_claim) = harness.publish("small.log", "log", b"one\n").await;
            let (set, single) = (
                set_claim.journal().clone(),
                single_claim.journal().import_id.clone(),
            );
            let SetHarness {
                store,
                client,
                root,
                _serving,
                ..
            } = harness;
            drop((set_claim, single_claim, client, root));
            _serving.abort();
            let _ = _serving.await;
            drop(store);
            let db = sparrow_test_support::catalog_db(&dir.path().join("store")).unwrap();
            db.delete(format!(
                "request:ingest:{}.manifest",
                set.request_id
                    .replacen("consume:", sparrow_core::SET_PREFIX, 1)
            ))
            .unwrap();
            drop(db);

            let harness = set_harness(dir.path()).await;
            let now = sparrow_server::now().unwrap();
            let sparrow_server::consumption::Recovery::Claimed(mut claim) =
                harness.root.recover(&set.import_id, now).await.unwrap()
            else {
                panic!("a recorded set claim is not removed");
            };
            // The store's own listing of the source's artifacts: a failed attempt that uploaded
            // nothing leaves the count where it was (the parts of the first attempt stay as they were).
            let listed = |store: &sparrow_core::Store| {
                store
                    .artifacts(now)
                    .unwrap()
                    .iter()
                    .filter(|artifact| artifact.source == "set-source")
                    .count()
            };
            let listed_before = listed(&harness.store);
            assert!(
                listed_before > 0,
                "the first attempt's parts are not listed"
            );
            for _ in 0..2 {
                let failure = harness
                    .root
                    .publish(&harness.client, &mut claim, &Default::default())
                    .await
                    .unwrap_err();
                assert!(
                    matches!(&failure, sparrow_server::consumption::Error::Storage(error)
                        if error.code == "STORAGE_FAILURE"),
                    "{failure:?}"
                );
            }
            assert_eq!(
                listed(&harness.store),
                listed_before,
                "a failed attempt published an artifact for the source"
            );
            assert!(matches!(
                harness
                    .store
                    .consumption_set_manifest(&set.import_id)
                    .unwrap(),
                sparrow_core::SetManifest::Absent
            ));
            let sparrow_server::consumption::Recovery::Claimed(mut claim) =
                harness.root.recover(&single, now).await.unwrap()
            else {
                panic!("a recorded single claim is not removed");
            };
            let again = harness
                .root
                .publish(&harness.client, &mut claim, &Default::default())
                .await
                .unwrap();
            assert_eq!(again, single_id);
        })
        .await;
}

/// INVARIANT (#280, publish hold, design 3.7A): five held watches of six finished files each,
/// beside one unheld watch and one tail watch, in one daemon. The pending claims of all held
/// watches together stay below `HELD_CLAIMS_TOTAL` (the store's sixteen journal slots less the
/// four `HELD_RESERVED_SLOTS`, so twelve), and the files past that total stay unclaimed in their
/// producers' directories, claimed in order. The unheld watch's file is claimed and published,
/// and the tail begins a generation, while the holds stand. Clearing each hold wakes its watch:
/// the files that waited are claimed and published. Fails when a held claim is taken past the
/// total, when a file past a cap is claimed out of order, or when a cleared hold does not wake
/// its watch.
#[tokio::test(flavor = "current_thread")]
async fn held_watches_share_one_total_and_waiting_files_are_claimed_in_order_when_the_hold_clears()
{
    // The held claims may stand at most `HELD_CLAIMS_TOTAL`; each watch's share is 4 (`HELD_CLAIMS_PER_WATCH`).
    const HELD_TOTAL: u32 = (sparrow_core::MAX_CONSUMPTION_JOURNALS - 4) as u32;
    const PER_WATCH: u32 = 4;
    const HELD_WATCHES: usize = 5;
    const FILES: usize = 6;
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::ProducerContract::{ActiveFilesRetain, FinishedFiles};
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let watch = |id: &str, root: &Path, producer_contract, publish_hold| {
                sparrow_server::ConsumeWatch {
                    id: id.into(),
                    root: root.into(),
                    producer_contract,
                    source: id.into(),
                    format: "jsonl".into(),
                    quiet_ms: 100,
                    max_directories: 16,
                    max_candidates: 16,
                    publish_hold,
                }
            };
            let mut held_roots = Vec::new();
            for index in 0..HELD_WATCHES {
                let id = format!("held-{index}");
                let root = dir.path().join(&id);
                std::fs::create_dir(&root).unwrap();
                for file in 0..FILES {
                    std::fs::write(root.join(format!("file-{file}.jsonl")), b"{}\n").unwrap();
                }
                append_watch_config(&config, &watch(&id, &root, FinishedFiles, true));
                held_roots.push((id, root));
            }
            let open = dir.path().join("open");
            std::fs::create_dir(&open).unwrap();
            std::fs::write(open.join("ready.jsonl"), b"{}\n").unwrap();
            append_watch_config(&config, &watch("open", &open, FinishedFiles, false));
            let tail = dir.path().join("tail");
            std::fs::create_dir(&tail).unwrap();
            std::fs::write(tail.join("active.jsonl"), b"{}\n").unwrap();
            append_watch_config(&config, &watch("tail", &tail, ActiveFilesRetain, false));

            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store_id = client.discovery().store_id.clone();
            let is_held = |watch: &WatchSeen| watch.id.starts_with("held-");

            // Until the holds have claimed all they may, and the unheld and tail watches have run.
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let seen = watches_seen(client.capability()).await;
                let held: u32 = seen.iter().filter(|w| is_held(w)).map(|w| w.held).sum();
                let open_done = seen.iter().any(|w| w.id == "open" && w.completed == 1);
                let tailed = seen
                    .iter()
                    .any(|w| w.id == "tail" && w.tail_generations != 0);
                if held == HELD_TOTAL && open_done && tailed {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "held watches never settled: {seen:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // The total holds after the passes that follow, not only at the first moment it is met.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let seen = watches_seen(client.capability()).await;
            let held: u32 = seen.iter().filter(|w| is_held(w)).map(|w| w.held).sum();
            assert_eq!(held, HELD_TOTAL, "{seen:?}");
            for (id, root) in &held_roots {
                let claimed = seen.iter().find(|w| &w.id == id).unwrap().held;
                assert!(claimed <= PER_WATCH, "{id} holds {claimed}");
                // The claimed files are the first in order; the waiting ones are the rest.
                let mut waiting: Vec<String> = std::fs::read_dir(root)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .filter(|name| !name.starts_with('.'))
                    .collect();
                waiting.sort();
                let expected: Vec<String> = (claimed as usize..FILES)
                    .map(|file| format!("file-{file}.jsonl"))
                    .collect();
                assert_eq!(
                    waiting, expected,
                    "{id}: the waiting files are not the rest in order"
                );
            }

            // Clearing each hold wakes its watch: the files that waited are claimed and published.
            for (id, root) in &held_roots {
                let revision = seen.iter().find(|w| &w.id == id).unwrap().revision;
                let file = dir.path().join(format!("{id}-clear.toml"));
                let definition = toml::to_string(&watch(id, root, FinishedFiles, false)).unwrap();
                std::fs::write(&file, definition).unwrap();
                cli(
                    &socket,
                    &[
                        "watch",
                        "put",
                        &format!("clear-{id}"),
                        &revision.to_string(),
                        file.to_str().unwrap(),
                    ],
                );
            }
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let seen = watches_seen(client.capability()).await;
                let done = seen
                    .iter()
                    .filter(|w| is_held(w))
                    .all(|w| w.completed == FILES as u64 && w.pending == 0);
                if done {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "cleared holds never finished: {seen:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let sources = cli(&socket, &["sources", &store_id]);
            let expected = FILES.to_string();
            for (id, _) in &held_roots {
                let row = sources["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["source_id"].as_str() == Some(id.as_str()))
                    .unwrap();
                assert_eq!(
                    row["complete_artifacts"].as_str(),
                    Some(expected.as_str()),
                    "{id}"
                );
            }
        })
        .await;
}

/// INVARIANT (#280, F2): the client's cut, built only from the daemon's advertised limits,
/// makes parts the daemon's layout accepts, and the first part one line beyond the cut is
/// refused RESOURCE_LIMIT by the same layout. No limit is copied into the test.
#[tokio::test]
async fn client_cut_parts_are_accepted_by_the_daemon_and_one_more_unit_is_refused() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_client::{Format, parts};
            let dir = tempfile::tempdir().unwrap();
            let harness = set_harness(dir.path()).await;
            let limits = parts::PartLimits::from_discovery(
                harness.client.discovery(),
                sparrow_core::SYSLOG_MESSAGE_BYTES as u64,
            )
            .unwrap();
            let input: Vec<u8> = (0..100)
                .flat_map(|index| format!("dense line {index:04}\n").into_bytes())
                .collect();
            let length = input.len() as u64;
            let stage = |request: &str, bytes: &[u8]| {
                let payload = format!(
                    "blake3:{}",
                    purrdf_hash::hex::encode(purrdf_hash::blake3::hash(bytes).as_bytes())
                );
                let manifest = harness
                    .store
                    .import_begin(
                        request,
                        "set-source",
                        "log",
                        bytes.len() as u64,
                        &payload,
                        0,
                    )
                    .unwrap();
                for (index, chunk) in bytes.chunks(65_536).enumerate() {
                    harness
                        .store
                        .import_append(&manifest.id, (index * 65_536) as u64, chunk, 0)
                        .unwrap();
                }
                harness.store.import_seal(&manifest.id, 0).unwrap();
                harness.store.import_prepare_layout(&manifest.id, 0)
            };
            let (mut start, mut index, mut boundary) = (0, 0, None);
            while start < length {
                let span = parts::next_cut(&input[..], length, start, index, Format::Log, &limits)
                    .unwrap();
                let bytes = &input[span.start as usize..(span.start + span.length) as usize];
                stage(&format!("cut-{index}"), bytes).unwrap();
                if span.start + span.length < length {
                    boundary = Some(span);
                }
                start += span.length;
                index += 1;
            }
            assert!(
                index > 1,
                "the joint retirement bound, not the bytes, cut this file"
            );
            let boundary = boundary.unwrap();
            let next_line = input[(boundary.start + boundary.length) as usize..]
                .iter()
                .position(|byte| *byte == b'\n')
                .unwrap() as u64
                + 1;
            let beyond = &input
                [boundary.start as usize..(boundary.start + boundary.length + next_line) as usize];
            let refused = stage("cut-beyond", beyond).unwrap_err();
            assert_eq!(refused.code, "RESOURCE_LIMIT", "{refused:?}");
        })
        .await;
}

/// Value: a record accepted by a scratch daemon reads back through `sequenceRead` by the
/// ordinal range its receipt names. Protects: the receipt names the segment and ordinals that
/// hold the accepted records, and a range read returns exactly those records' bytes in order.
#[tokio::test(flavor = "current_thread")]
async fn a_scratch_daemon_reads_a_record_back_by_ordinal() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let segments = dir.path().join("segments");
            std::fs::create_dir(&segments).unwrap();
            let config = write_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(&format!(
                "instance_role = \"scratch\"\nsegment_store_path = \"{}\"\n",
                segments.display()
            ));
            std::fs::write(&config, text).unwrap();
            let _daemon = start(&config, &socket).await;
            let connection = connect(&socket).await.unwrap();
            let client = connection.client.clone();
            let mut request = client.ingest_request();
            let mut input = request.get().init_request();
            input.set_request_id("read-back-1");
            input.set_source("read-back");
            input.set_format(wire::Format::Log);
            input.set_bytes(b"alpha\nbeta\n");
            let response = request.send().promise.await.unwrap();
            let artifact = rpc_ok(response.get().unwrap().get_result().unwrap());
            let store_id = artifact
                .get_store_id()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let receipt = match artifact.get_segment_receipt().unwrap().which().unwrap() {
                wire::optional_segment_receipt::Value(value) => value.unwrap(),
                wire::optional_segment_receipt::Absent(()) => {
                    panic!("a scratch acceptance carries its segment receipt")
                }
            };

            let location = receipt;
            assert_eq!(location.get_first_ordinal(), 0);
            assert_eq!(location.get_last_ordinal(), 1);

            let mut read = client.sequence_read_request();
            let mut range = read.get().init_query();
            range.set_store_id(&store_id);
            range.set_sequence(location.get_sequence());
            range.set_first_ordinal(0);
            range.set_end_ordinal(2);
            let response = read.send().promise.await.unwrap();
            let page = rpc_ok(response.get().unwrap().get_result().unwrap());
            let records = page.get_records().unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records.get(0).get_ordinal(), 0);
            assert_eq!(records.get(0).get_bytes().unwrap(), b"alpha\n");
            assert_eq!(records.get(1).get_ordinal(), 1);
            assert_eq!(records.get(1).get_bytes().unwrap(), b"beta\n");
        })
        .await;
}

/// INVARIANT: a context read on a daemon whose intake reaches its segment store returns the
/// records adjacent to the anchor in receipt order across every source, oldest first, with each
/// neighbor's source and event time, and the anchor's identity is the segment record identity its
/// ingest receipt named; an anchor in a segment the store does not hold answers `NOT_FOUND`.
#[tokio::test(flavor = "current_thread")]
async fn a_segment_context_returns_receipt_order_neighbors_across_sources() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let mut ids = Vec::new();
            for (index, source) in ["context-a", "context-b", "context-a"].iter().enumerate() {
                let mut request = client.capability().ingest_request();
                let mut input = request.get().init_request();
                input.set_request_id(format!("context-{index}"));
                input.set_source(source);
                input.set_format(wire::Format::Log);
                input.set_bytes(format!("line {index}\n").as_bytes());
                let response = request.send().promise.await.unwrap();
                let artifact = rpc_ok(response.get().unwrap().get_result().unwrap());
                let receipt = match artifact.get_segment_receipt().unwrap().which().unwrap() {
                    wire::optional_segment_receipt::Value(value) => value.unwrap(),
                    wire::optional_segment_receipt::Absent(()) => {
                        panic!("a segment daemon acceptance carries its receipt")
                    }
                };
                ids.push(format!(
                    "segment:{:020}:{}",
                    receipt.get_sequence(),
                    receipt.get_first_ordinal()
                ));
            }
            let store_id = client.discovery().store_id.clone();
            let mut request = client.capability().records_context_request();
            let mut query = request.get().init_query();
            let mut anchor = query.reborrow().init_anchor();
            anchor.set_store_id(&store_id);
            anchor.set_id(&ids[1]);
            query.set_before(2);
            query.set_after(2);
            let mut scope = query.init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            scope.set_limit(10);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let response = request.send().promise.await.unwrap();
            let context = rpc_ok(response.get().unwrap().get_result().unwrap());
            assert_eq!(
                context
                    .get_anchor()
                    .unwrap()
                    .get_id()
                    .unwrap()
                    .to_str()
                    .unwrap(),
                ids[1]
            );
            let rows = |side: wire::context_side::Reader<'_>| -> Vec<(String, String)> {
                side.get_rows()
                    .unwrap()
                    .iter()
                    .map(|row| {
                        (
                            row.get_id().unwrap().to_str().unwrap().to_owned(),
                            row.get_source().unwrap().to_str().unwrap().to_owned(),
                        )
                    })
                    .collect()
            };
            assert_eq!(
                rows(context.get_before().unwrap()),
                [(ids[0].clone(), "context-a".to_owned())],
                "the earlier neighbor is the first record, from another source"
            );
            assert_eq!(
                rows(context.get_after().unwrap()),
                [(ids[2].clone(), "context-a".to_owned())],
            );
            assert_eq!(
                context.get_before().unwrap().get_frontier().unwrap(),
                wire::ContextFrontier::ScopeBoundary,
                "the store holds no record before the first one"
            );
            assert_eq!(
                context.get_receipt().unwrap().get_certainty().unwrap(),
                wire::Certainty::Exact
            );

            // A segment the store does not hold is not found, not a storage failure.
            let mut request = client.capability().records_context_request();
            let mut query = request.get().init_query();
            let mut anchor = query.reborrow().init_anchor();
            anchor.set_store_id(&store_id);
            anchor.set_id(format!("segment:{:020}:0", u64::MAX - 1));
            query.set_before(1);
            query.set_after(1);
            let mut scope = query.init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            scope.set_limit(10);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let response = request.send().promise.await.unwrap();
            assert_eq!(
                rpc_error_code(response.get().unwrap().get_result().unwrap()),
                "NOT_FOUND"
            );
        })
        .await;
}
