// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Wire contracts: capability documents, log tails, TCP authentication and the RPC transports.

#[path = "common.rs"]
#[allow(dead_code)]
mod common;

use common::*;

#[path = "rpc/journal.rs"]
mod journal;
#[path = "rpc/live_tail.rs"]
mod live_tail;
#[path = "rpc/mcp_http.rs"]
mod mcp_http;
#[path = "rpc/source_binding.rs"]
mod source_binding;

#[tokio::test(flavor = "current_thread")]
async fn capability_documents_share_cli_mcp_and_typed_transport_contracts() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            // INVARIANT: the daemon's group can reach the socket and nothing else in the store.
            let mode = |path: &std::path::Path| {
                std::os::unix::fs::PermissionsExt::mode(
                    &std::fs::symlink_metadata(path).unwrap().permissions(),
                ) & 0o7777
            };
            assert_eq!(mode(&data), 0o710);
            assert_eq!(mode(&socket), 0o660);
            let baseline = cli(&socket, &["capabilities"]);
            assert_eq!(baseline["transport"].as_str(), Some("capnp"));
            assert_eq!(
                baseline["status"]["producer_profiles"],
                Value::array([sparrow_client::PRODUCER_PROFILE])
            );
            assert_eq!(
                baseline["producer_profiles"],
                baseline["status"]["producer_profiles"]
            );
            assert_eq!(baseline["transports"], Value::array(["unix", "tcp"]));
            assert_eq!(
                baseline["formats"],
                Value::array(["jsonl", "log", "json", "markdown", "opaque", "syslog"])
            );
            for format in baseline["formats"].as_array().unwrap() {
                let label = format.as_str().unwrap();
                assert_eq!(
                    sparrow_client::format_label(sparrow_client::parse_format(label).unwrap()),
                    label
                );
            }
            let namespace = baseline["vocabulary"]["occurrence_namespace"]
                .as_str()
                .unwrap();
            let payload = dir.path().join("evidence.jsonl");
            std::fs::write(&payload, b"{\"message\":\"timeout\"}\n").unwrap();
            let artifact = cli(
                &socket,
                &[
                    "ingest",
                    "capability-evidence",
                    "capability-fixture",
                    "jsonl",
                    payload.to_str().unwrap(),
                ],
            );
            let request = Object::new()
                .with("store_id", baseline["status"]["store_id"].clone())
                .with(
                    "query",
                    format!("SELECT ?record WHERE {{ ?record a <{namespace}Record> }}"),
                )
                .with(
                    "layers",
                    Object::new()
                        .with("metadata", true)
                        .with("content", false)
                        .with("diagnostic", false),
                );
            let request_file = dir.path().join("query.json");
            std::fs::write(
                &request_file,
                purrdf_lex::json::write_compact(&request.into()),
            )
            .unwrap();
            let result = cli(&socket, &["sparql", request_file.to_str().unwrap()]);
            assert_eq!(result["execution_status"].as_str(), Some("complete"));
            let rows = result["rows"]["native_result"]["results"]["bindings"]
                .as_array()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0]["record"]["value"].as_str().unwrap(),
                format!(
                    "urn:sparrow:{}",
                    artifact["record_ids"][0].as_str().unwrap()
                )
            );
            cli(
                &socket,
                &[
                    "result-release",
                    baseline["status"]["store_id"].as_str().unwrap(),
                    result["snapshot_id"].as_str().unwrap(),
                ],
            );
            assert_eq!(baseline["retention_days"].as_u64(), Some(30));
            assert_eq!(baseline["time_basis"].as_str(), Some("received_at"));
            assert_eq!(
                baseline["records_time_bases"],
                Value::array(["received_at", "event_time"])
            );
            assert_eq!(
                baseline["status"]["schema_version"].as_u64(),
                Some(u64::from(sparrow_client::SCHEMA_VERSION))
            );
            let tools = baseline["tools"].as_array().unwrap();
            let explain = tools
                .iter()
                .find(|tool| tool["name"].as_str() == Some("sparql_explain"))
                .unwrap();
            let query = tools
                .iter()
                .find(|tool| tool["name"].as_str() == Some("sparql_query"))
                .unwrap();
            assert_eq!(explain["inputSchema"], query["inputSchema"]);
            assert_eq!(
                explain["inputSchema"]["additionalProperties"].as_bool(),
                Some(false)
            );
            assert_eq!(explain["annotations"]["readOnlyHint"].as_bool(), Some(true));
            let measured = cli(&socket, &["sparql-explain", request_file.to_str().unwrap()]);
            assert_eq!(measured["operation"].as_str(), Some("sparql_explain"));
            assert_eq!(measured["execution_status"].as_str(), Some("measured"));
            assert!(measured.get("answer_certainty").is_none());
            cli(
                &socket,
                &[
                    "result-release",
                    baseline["status"]["store_id"].as_str().unwrap(),
                    measured["snapshot_id"].as_str().unwrap(),
                ],
            );
            for endpoint in [
                socket.to_str().unwrap().to_owned(),
                format!("tcp://{address}"),
            ] {
                let command = cli(&endpoint, &["capabilities"]);
                let mut mcp = Mcp::start(&endpoint);
                mcp.initialize(1).await;
                let tool = mcp.tool(2, "capabilities", Object::new().into()).await;
                assert_eq!(tool["isError"].as_bool(), Some(false));
                let list = mcp.call(3, "tools/list", Object::new().into()).await;
                assert_eq!(tool["structuredContent"]["tools"], list["result"]["tools"]);
                for document in [&command, &tool["structuredContent"]] {
                    for key in [
                        "transport",
                        "transports",
                        "tools",
                        "formats",
                        "vocabulary",
                        "retention_days",
                        "time_basis",
                        "records_time_bases",
                        "mcp_protocol",
                    ] {
                        assert_eq!(document[key], baseline[key], "{endpoint}: {key}");
                    }
                    for key in [
                        "store_id",
                        "schema_version",
                        "text_analyzer",
                        "rdf_profile",
                        "max_event_batch_bytes",
                        "max_event_batch_events",
                    ] {
                        assert_eq!(
                            document["status"][key], baseline["status"][key],
                            "{endpoint}: {key}"
                        );
                    }
                }
                let invalid = mcp
                    .tool(
                        4,
                        "capabilities",
                        Object::new().with("unsupported", true).into(),
                    )
                    .await;
                assert_eq!(invalid["isError"].as_bool(), Some(true));
                assert_eq!(
                    invalid["structuredContent"]["error"]["code"].as_str(),
                    Some("INVALID_ARGUMENT")
                );
                mcp.close(true).await;
                let invalid = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .args(endpoint_args(&endpoint))
                    .args(["capabilities", "unsupported"])
                    .admitted_output()
                    .unwrap();
                assert!(!invalid.status.success());
                assert!(invalid.stdout.is_empty());
            }
        })
        .await;
}

/// INVARIANT (#323): the same bytes ingested under two requests are both found by their
/// payload id through the CLI and the MCP tool, which share one lookup; a digest nothing holds
/// answers an exact empty page; a cursor resumes after the last artifact listed.
#[tokio::test(flavor = "current_thread")]
async fn payload_lookup_finds_every_artifact_of_a_digest_through_cli_and_mcp() {
    use purrdf_lex::json::Object;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let store = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let payload = dir.path().join("same.log");
            std::fs::write(&payload, b"held twice\n").unwrap();
            let mut ids = Vec::new();
            let mut payload_id = String::new();
            for request in ["lookup-one", "lookup-two"] {
                let artifact = cli(
                    &socket,
                    &[
                        "ingest",
                        request,
                        "lookup-source",
                        "log",
                        payload.to_str().unwrap(),
                    ],
                );
                ids.push(artifact["artifact_id"].as_str().unwrap().to_owned());
                payload_id = artifact["payload_id"].as_str().unwrap().to_owned();
            }
            ids.sort();
            let found = cli(&socket, &["payload", &store, &payload_id]);
            assert_eq!(found["answer_certainty"].as_str(), Some("exact"));
            let listed: Vec<&str> = found["artifact_ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_str().unwrap())
                .collect();
            assert_eq!(listed, ids.iter().map(String::as_str).collect::<Vec<_>>());
            assert!(found["next_cursor"].is_null());
            let first = cli(
                &socket,
                &["payload", &store, &payload_id, "--page-size", "1"],
            );
            let cursor = first["next_cursor"].as_str().unwrap();
            let rest = cli(
                &socket,
                &[
                    "payload",
                    &store,
                    &payload_id,
                    "--page-size",
                    "1",
                    "--cursor",
                    cursor,
                ],
            );
            assert_eq!(rest["artifact_ids"][0].as_str(), Some(ids[1].as_str()));
            assert!(rest["next_cursor"].is_null());
            let mut mcp = Mcp::start(socket.to_str().unwrap());
            mcp.initialize(1).await;
            let result = mcp
                .tool(
                    2,
                    "payload_lookup",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("payload_id", payload_id.clone())
                        .into(),
                )
                .await;
            assert_eq!(
                result["structuredContent"]["artifact_ids"]
                    .as_array()
                    .unwrap()
                    .len(),
                2,
                "{result:?}"
            );
            let absent = format!("blake3:{}", "0".repeat(64));
            let empty = cli(&socket, &["payload", &store, &absent]);
            assert_eq!(empty["answer_certainty"].as_str(), Some("exact"));
            assert!(empty["artifact_ids"].as_array().unwrap().is_empty());
            mcp.close(true).await;
        })
        .await;
}

/// INVARIANT: on a daemon whose intake appends to its segment store, the payload command finds
/// the accepted request by its request identifier and by the digest of its bytes, returns its
/// records exactly as accepted, and answers a request nobody sent as absent only because every
/// segment in scope had its receipts read.
#[tokio::test(flavor = "current_thread")]
async fn payload_lookup_on_a_segment_store_returns_the_records_of_a_request() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            // Startup creates the store's scope in the archive.
            let _archive = sparrow_test_support::add_mounted_archive(&config);
            let _daemon = start(&config, &socket).await;
            let store = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let payload = dir.path().join("held.log");
            std::fs::write(&payload, b"held once\nheld twice\n").unwrap();
            cli(
                &socket,
                &[
                    "ingest",
                    "segment-lookup-one",
                    "lookup-source",
                    "log",
                    payload.to_str().unwrap(),
                ],
            );
            let by_request = cli(
                &socket,
                &["payload", &store, "--request-id", "segment-lookup-one"],
            );
            let matches = by_request["segment_matches"].as_array().unwrap();
            assert_eq!(matches.len(), 1, "{by_request:?}");
            assert_eq!(
                matches[0]["records"],
                purrdf_lex::json::Value::array(["held once\n", "held twice\n"]),
            );
            let digest = format!(
                "blake3:{}",
                thin_rust_hex::encode(
                    thin_rust_blake3::hash(b"held once\nheld twice\n").as_bytes()
                )
            );
            assert_eq!(matches[0]["payload_id"].as_str(), Some(digest.as_str()));
            let by_digest = cli(&socket, &["payload", &store, &digest]);
            assert_eq!(by_digest["segment_matches"].as_array().unwrap().len(), 1);
            let absent = cli(
                &socket,
                &["payload", &store, "--request-id", "nobody-sent-this"],
            );
            assert!(absent["segment_matches"].as_array().unwrap().is_empty());
            assert_eq!(absent["receipts_read"].as_str(), Some("1"), "{absent:?}");
        })
        .await;
}

/// INVARIANT: records accepted through the segment route, which leave no database row, are
/// counted by the source listing and by status, for each source and in total. The reads that see
/// only database rows refuse and do not read as an empty store, and an exact field value finds
/// its records.
#[tokio::test(flavor = "current_thread")]
async fn a_segment_store_counts_the_records_it_holds() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let payload = dir.path().join("held.log");
            for (request, source, text) in [
                ("one", "app", "held once\nheld twice\n"),
                ("two", "web", "other\n"),
                ("three", "app", "again\n"),
            ] {
                std::fs::write(&payload, text).unwrap();
                cli(
                    &socket,
                    &["ingest", request, source, "log", payload.to_str().unwrap()],
                );
            }
            let status = cli(&socket, &["status"]);
            assert_eq!(status["live_records"].as_str(), Some("4"), "{status:?}");
            assert_eq!(status["counts"].as_str(), Some("exact"), "{status:?}");
            let store = status["store_id"].as_str().unwrap();
            let counts = |page: &purrdf_lex::json::Value| {
                page["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| {
                        ["source_id", "retained_records", "retained_payload_bytes"]
                            .map(|field| row[field].as_str().unwrap().to_owned())
                    })
                    .collect::<Vec<_>>()
            };
            let app = ["app", "3", "27"].map(str::to_owned);
            let web = ["web", "1", "6"].map(str::to_owned);
            let all = cli(&socket, &["sources", store]);
            assert_eq!(counts(&all), [app.clone(), web.clone()], "{all:?}");
            let first = cli(&socket, &["sources", store, "--page-size", "1"]);
            assert_eq!(counts(&first), [app], "{first:?}");
            let cursor = first["next_cursor"].as_str().unwrap();
            let next = cli(
                &socket,
                &["sources", store, "--page-size", "1", "--cursor", cursor],
            );
            assert_eq!(counts(&next), std::slice::from_ref(&web), "{next:?}");
            let one = cli(&socket, &["sources", store, "--source", "web"]);
            assert_eq!(counts(&one), [web], "{one:?}");
            // The artifact listing cannot see these records, so it refuses and answers no page.
            let refusal = cli_failure(socket.to_str().unwrap(), &["artifacts", store]);
            assert!(refusal.contains("UNSUPPORTED"), "{refusal}");
            assert!(refusal.contains("recordsSearch"), "{refusal}");
            let graph = dir.path().join("graph.json");
            let layers = r#"{"metadata":true,"content":false,"diagnostic":false}"#;
            let request = format!(
                r#"{{"store_id":"{store}","query":"SELECT ?s WHERE {{ ?s ?p ?o }} LIMIT 1","layers":{layers}}}"#
            );
            std::fs::write(&graph, request).unwrap();
            let graph = graph.to_str().unwrap();
            let related = dir.path().join("related.json");
            let selector = r#"{"kind":"diagnostic","dimension":"trace_id","value":"shared"}"#;
            let request = format!(
                r#"{{"store_id":"{store}","selector":{selector},"relation":"shared_trace_id"}}"#
            );
            std::fs::write(&related, request).unwrap();
            for read in [
                &["keys"][..],
                &["values"],
                &["text", "held"],
                &["sparql", graph],
                &["sparql-explain", graph],
                &["correlate", related.to_str().unwrap()],
            ] {
                let refusal = cli_failure(socket.to_str().unwrap(), read);
                assert!(refusal.contains("UNSUPPORTED"), "{read:?}: {refusal}");
                assert!(refusal.contains("recordsSearch"), "{read:?}: {refusal}");
            }

            let events = concat!(
                r#"{"fields":[{"name":"request_id","value":"req-9"}]}"#,
                "\n",
                r#"{"fields":[{"name":"n","value":"1"},{"name":"request_id","value":"req-99"}]}"#,
                "\n",
            );
            std::fs::write(&payload, events).unwrap();
            let file = payload.to_str().unwrap();
            cli(&socket, &["ingest", "four", "events", "jsonl", file]);
            let wanted = dir.path().join("wanted.json");
            std::fs::write(&wanted, r#"[{"decoded":"req-9"}]"#).unwrap();
            let found = cli(
                &socket,
                &["records", "--where-file", wanted.to_str().unwrap()],
            );
            let rows = found["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 1, "{found:?}");
            assert_eq!(rows[0]["source"].as_str(), Some("events"), "{found:?}");
        })
        .await;
}

/// INVARIANT: after a store is replaced, a source that the old store knew and that has sent nothing
/// since is named by `deploy/source-list.py`, and a source that sent again is not.
#[tokio::test(flavor = "current_thread")]
async fn a_source_silent_since_a_store_replacement_is_named() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let bin = dir.path().join("prefix/bin");
            std::fs::create_dir_all(&bin).unwrap();
            std::os::unix::fs::symlink(
                env!("CARGO_BIN_EXE_sparrow-rpc-fixture"),
                bin.join("sparrow"),
            )
            .unwrap();
            let saved = dir.path().join("sources.json");
            let source_list = |command: &str, socket: &std::path::Path| {
                let script = concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../../deploy/source-list.py"
                );
                let output = Command::new(script)
                    .env("SPARROW_PREFIX", dir.path().join("prefix"))
                    .arg(command)
                    .arg(&saved)
                    .arg("--socket")
                    .arg(socket)
                    .admitted_output()
                    .unwrap();
                let text = String::from_utf8_lossy(&output.stdout).into_owned()
                    + &String::from_utf8_lossy(&output.stderr);
                (output.status.code(), text)
            };
            let payload = dir.path().join("line.log");
            std::fs::write(&payload, b"line\n").unwrap();
            let send = |socket: &std::path::Path, source: &str| {
                let file = payload.to_str().unwrap();
                cli(socket, &["ingest", source, source, "log", file]);
            };
            let store = |name: &str| {
                let root = dir.path().join(name);
                std::fs::create_dir(&root).unwrap();
                let data = root.join("store");
                let socket = data.join("rpc.sock");
                let (config, _segments) =
                    sparrow_test_support::write_segment_server_config(&root, &data, &socket);
                let archive = sparrow_test_support::add_mounted_archive(&config);
                (config, socket, archive)
            };

            let (config, socket, _old_archive) = store("old");
            let daemon = start(&config, &socket).await;
            send(&socket, "silent");
            send(&socket, "steady");
            let (code, text) = source_list("save", &socket);
            assert_eq!(code, Some(0), "{text}");
            drop(daemon);

            let (config, socket, _new_archive) = store("new");
            let _daemon = start(&config, &socket).await;
            send(&socket, "steady");
            let (code, text) = source_list("compare", &socket);
            assert_eq!(code, Some(1), "{text}");
            assert!(text.contains("SILENT: \"silent\": no record"), "{text}");
            assert!(!text.contains("steady"), "{text}");
            send(&socket, "silent");
            let (code, text) = source_list("compare", &socket);
            assert_eq!(code, Some(0), "{text}");
        })
        .await;
}

/// INVARIANT: on a segment-store daemon whose configured archive directory is not mounted, a
/// payload lookup that matches nothing refuses with `LOOKUP_INCOMPLETE` and does not answer
/// absent, because the archived segments in its scope were not read. Protects: an unmounted
/// archive never reads as an empty page.
///
/// The archive directory is a child of a directory with mode 000, so the mount check cannot read
/// its metadata and refuses it. Nothing is created or written: the test only changes the mode of
/// its own temporary directory, and a guard restores that mode before the directory is removed.
///
/// The test needs an ordinary user: root can traverse a mode 000 directory, so it panics under
/// root rather than passing or skipping.
#[tokio::test(flavor = "current_thread")]
async fn payload_lookup_refuses_an_unmounted_archive_instead_of_answering_absent() {
    use std::os::unix::fs::PermissionsExt;
    struct RestoreMode(std::path::PathBuf);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let locked = dir.path().join("locked");
            std::fs::create_dir(&locked).unwrap();
            std::fs::create_dir(locked.join("archive")).unwrap();
            // Declared after `dir`, so it drops first and restores the mode before removal.
            let _restore = RestoreMode(locked.clone());
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
            let archive = locked.join("archive");
            assert!(
                std::fs::metadata(&archive).is_err(),
                "this test needs an ordinary user: root can read a mode 000 directory"
            );
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(&format!("archive = {{ dir = {archive:?} }}\n"));
            std::fs::write(&config, text).unwrap();
            let _daemon = start(&config, &socket).await;
            let store = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let refusal = cli_failure(
                socket.to_str().unwrap(),
                &["payload", &store, "--request-id", "nobody-sent-this"],
            );
            assert!(refusal.contains("LOOKUP_INCOMPLETE"), "{refusal}");
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn log_timestamp_profiles_share_tcp_cli_unix_mcp_and_chronological_capture() {
    use purrdf_lex::json::{self, Object};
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
            let status = cli(&endpoint, &["status"]);
            let store = status["store_id"].as_str().unwrap();
            let definition = Object::new()
                .with("source", "plain-clock")
                .with("representation", "rfc3339")
                .with(
                    "log_capture",
                    Object::new()
                        .with("pattern", "([^ ]+) .*")
                        .with("group", 1_u32)
                        .with("flags", "s"),
                );
            let file = directory.path().join("time-profile.json");
            std::fs::write(&file, json::write_compact(&definition.clone().into())).unwrap();
            let defined = cli(&endpoint, &["source-time-define", file.to_str().unwrap()]);
            assert_eq!(defined["extraction"]["kind"].as_str(), Some("log_capture"));
            assert_eq!(
                defined["extraction"]["match_steps"].as_str(),
                Some("2000000")
            );
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let repeated = mcp
                .tool(2, "source_time_define", definition.clone().into())
                .await;
            assert_eq!(repeated["isError"].as_bool(), Some(false));
            assert_eq!(repeated["structuredContent"], defined);
            let lookup = mcp
                .tool(
                    3,
                    "source_time_get",
                    Object::new().with("source", "plain-clock").into(),
                )
                .await;
            assert_eq!(
                lookup["structuredContent"],
                cli(&endpoint, &["source-time-get", "plain-clock"])
            );
            let input = directory.path().join("events.log");
            let bytes =
                b"2026-10-07T03:00:02.123Z late\r\n2026-10-07T05:00:01+02:00 early\nmissing\n";
            std::fs::write(&input, bytes).unwrap();
            let artifact = cli(
                &endpoint,
                &[
                    "ingest",
                    "plain-event-input",
                    "plain-clock",
                    "log",
                    input.to_str().unwrap(),
                ],
            );
            assert_eq!(artifact["record_ids"].as_array().unwrap().len(), 3);
            assert_eq!(
                cli(&endpoint, &["status"])["store_format"].as_str(),
                Some("sparrow.store/596")
            );
            let first = cli(
                &endpoint,
                &[
                    "records",
                    "--source",
                    "plain-clock",
                    "--event-from",
                    "2026-10-07T03:00:00Z",
                    "--event-before",
                    "2026-10-07T03:00:03Z",
                    "--page-size",
                    "1",
                ],
            );
            assert_eq!(first["time_basis"].as_str(), Some("event_time"));
            assert_eq!(first["rows"][0]["record_id"], artifact["record_ids"][1]);
            assert_eq!(first["event_coverage"]["unknown"].as_str(), Some("1"));
            // The fast part (receipts to the event end plus the allowance) orders the walk; the
            // reply names it and does not cut the walk at it.
            let window = &first["receipt_window"];
            let event_before: u64 = window["event_before_ms"].as_str().unwrap().parse().unwrap();
            assert_eq!(window["receipt_allowance_ms"].as_str(), Some("1800000"));
            assert_eq!(
                window["fast_part_received_before_ms"].as_str(),
                Some((event_before + 1_800_000).to_string().as_str())
            );
            assert!(window["received_before_ms"].as_str().is_some());
            let mirrored = mcp
                .tool(
                    4,
                    "records_search",
                    Object::new()
                        .with("source", "plain-clock")
                        .with("event_from", "2026-10-07T03:00:00Z")
                        .with("event_before", "2026-10-07T03:00:03Z")
                        .with("page_size", 1_u32)
                        .into(),
                )
                .await;
            assert_eq!(mirrored["isError"].as_bool(), Some(false));
            assert_eq!(mirrored["structuredContent"]["rows"], first["rows"]);
            assert_eq!(
                mirrored["structuredContent"]["receipt"]["scope"],
                first["receipt"]["scope"]
            );
            let cursor = first["page"]["next_cursor"].as_str().unwrap();
            let next = cli(&endpoint, &["result-next", store, cursor]);
            let replay = mcp
                .tool(
                    5,
                    "result_next",
                    Object::new()
                        .with("store_id", store)
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert_eq!(replay["structuredContent"], next);
            assert_eq!(next["rows"][0]["record_id"], artifact["record_ids"][0]);
            for id in [
                first["page"]["snapshot_id"].as_str().unwrap(),
                mirrored["structuredContent"]["page"]["snapshot_id"]
                    .as_str()
                    .unwrap(),
            ] {
                assert_eq!(
                    cli(&endpoint, &["result-release", store, id])["released"].as_bool(),
                    Some(true)
                );
            }
            let incompatible = mcp
                .tool(
                    6,
                    "source_time_define",
                    Object::new()
                        .with("source", "plain-clock")
                        .with("path", "/t")
                        .with("representation", "unix_millis")
                        .into(),
                )
                .await;
            assert_eq!(
                incompatible["structuredContent"]["error"]["code"].as_str(),
                Some("CONFLICT")
            );
            let ambiguous = mcp
                .tool(
                    7,
                    "source_time_define",
                    Object::new()
                        .with("source", "invalid-source")
                        .with("path", "/t")
                        .with(
                            "log_capture",
                            Object::new().with("pattern", "(x)").with("group", 1_u32),
                        )
                        .with("representation", "rfc3339")
                        .into(),
                )
                .await;
            assert_eq!(
                ambiguous["structuredContent"]["error"]["code"].as_str(),
                Some("INVALID_ARGUMENT")
            );
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let mut old = client.capability().source_time_get_request();
            old.get().set_source("plain-clock");
            let reply = old.send().promise.await.unwrap();
            let wire::result::Error(error) =
                reply.get().unwrap().get_result().unwrap().which().unwrap()
            else {
                panic!("unversioned profile lookup succeeded")
            };
            assert_eq!(
                error.unwrap().get_code().unwrap().to_str().unwrap(),
                "UNSUPPORTED"
            );
            let final_status = cli(&endpoint, &["status"]);
            assert_eq!(final_status["record_read_handles"].as_str(), Some("0"));
            assert_eq!(final_status["sparql_read_handles"].as_str(), Some("0"));
            mcp.close(true).await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn typed_tail_handoff_retires_original_checkpoint_over_tcp_and_replays_through_cli_mcp_and_reopen()
 {
    tokio::task::LocalSet::new().run_until(async {
        use purrdf_lex::json::Object;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("active");
        std::fs::create_dir(&root).unwrap();
        let input = root.join("finished.log");
        std::fs::write(&input, b"first\nlast").unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config);
        drop(reservation);
        append_tail_config(&config, &root, "log");
        let daemon = start(&config, &socket).await;
        let client = tcp_client(address).await.unwrap();
        watch_until(client.capability(), |watch| watch.get_tail_checkpoint_records() == 1).await;
        let status = cli(&socket, &["status"]);
        let generation = status["consume_watches"][0]["tail_generation_ids"][0].as_str().unwrap().to_owned();
        let intent_path = dir.path().join("handoff.capnp");
        let early = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture")).arg(&socket).args([
            "watch", "handoff-prepare", "tail-retire", "completed", "1", "finished.log", intent_path.to_str().unwrap(), &generation,
        ]).admitted_output().unwrap();
        assert!(!early.status.success());
        assert!(!intent_path.exists());
        assert!(!root.join(".sparrow-inflight").exists());
        let observed = sparrow_client::CompletedFileIdentity::capture(&input.metadata().unwrap());
        let finish = sparrow_client::TailFinishIntent {
            store_id: client.discovery().store_id.clone(),
            request_id: "tail-retire-finish".into(),
            generation_id: generation.clone(),
            watch_revision: 1,
            observed,
        };
        client.tail_finish(&finish).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if client.tail_finish_get(&finish).await.unwrap().finished_at.is_some() { break; }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let original_records = cli(&socket, &["records", "--source", "consume-acceptance"])["rows"].clone();
        let original_checkpoint = cli(&socket, &["file-generation", &finish.store_id, &generation]);
        let prepared = cli(&socket, &[
            "watch", "handoff-prepare", "tail-retire", "completed", "1", "finished.log", intent_path.to_str().unwrap(), &generation,
        ]);
        assert_eq!(prepared["phase"].as_str(), Some("prepared"));
        let saved = std::fs::read(&intent_path).unwrap();
        let intent = sparrow_client::CompletedHandoff::read(saved.as_slice()).unwrap();
        assert_eq!(intent.tail_generation_id.as_deref(), Some(generation.as_str()));
        assert_eq!(intent.generation, observed);
        let mut missing_target = intent.clone();
        missing_target.request_id = "tail-retire-no-target".into();
        missing_target.tail_generation_id = None;
        assert!(matches!(client.handoff(&missing_target).await, Err(sparrow_client::Error::Domain { code, .. }) if code == "CONFLICT"));
        assert!(input.exists());
        assert!(!root.join(".sparrow-inflight").exists());
        let admitted = client.handoff(&intent).await.unwrap();
        assert_eq!(admitted.request, intent);
        let deadline = Instant::now() + Duration::from_secs(5);
        let completed = loop {
            let receipt = client.handoff_get(&intent).await.unwrap();
            if receipt.phase == wire::HandoffPhase::Removed { break receipt; }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(completed.import_id, admitted.import_id);
        assert!(completed.artifact_id.is_none());
        assert_eq!(completed.tail_generation_id.as_deref(), Some(generation.as_str()));
        let ingestion = agent_ingestion_status(&socket, client.capability(), &intent.store_id, &sparrow_client::IngestSelector::Handoff(intent.request_id.clone())).await;
        assert_eq!(ingestion["deletion"].as_str(), Some("removed"));
        assert_eq!(ingestion["total_records"].as_str(), Some("0"));
        assert_eq!(ingestion["inspected_records"].as_str(), Some("0"));
        assert_eq!(ingestion["tail"]["generation_id"].as_str(), Some(generation.as_str()));
        assert!(ingestion["accepted"].is_null());
        assert!(!ingestion["removed_at"].is_null());
        assert!(!input.exists());
        assert_eq!(client.bytes(&generation, 0, 10).await.unwrap(), b"first\nlast");
        std::fs::write(&input, b"replacement stays independent").unwrap();
        let rendered = cli(&socket, &["watch", "handoff-status", intent_path.to_str().unwrap()]);
        assert_eq!(rendered["phase"].as_str(), Some("removed"));
        assert_eq!(rendered["tail_generation_id"].as_str(), Some(generation.as_str()));
        assert!(rendered["artifact_id"].is_null());
        assert_eq!(cli(&socket, &["watch", "handoff", intent_path.to_str().unwrap()]), rendered);
        let arguments = Object::new().with("store_id", intent.store_id.clone()).with("request_id", intent.request_id.clone())
            .with("watch", intent.watch.clone()).with("watch_revision", intent.watch_revision.to_string())
            .with("relative_path_hex", thin_rust_hex::encode(&intent.relative_path)).with("tail_generation_id", generation.clone())
            .with("observed", Object::new().with("device", observed.device.to_string()).with("inode", observed.inode.to_string())
                .with("byte_length", observed.length.to_string()).with("modified_seconds", observed.modified_seconds).with("modified_nanos", observed.modified_nanos)
                .with("changed_seconds", observed.changed_seconds).with("changed_nanos", observed.changed_nanos));
        let mut mcp = Mcp::start(&socket);
        mcp.initialize(1).await;
        for (number, operation) in [(2, "watch_handoff_get"), (3, "watch_handoff")] {
            let response = mcp.tool(number, operation, arguments.clone().into()).await;
            assert_eq!(response["isError"].as_bool(), Some(false));
            assert_eq!(response["structuredContent"], rendered);
        }
        let mut conflicting = intent.clone();
        conflicting.tail_generation_id = Some("file-generation:another".into());
        assert!(matches!(client.handoff(&conflicting).await, Err(sparrow_client::Error::Domain { code, .. }) if code == "CONFLICT"));
        assert_eq!(std::fs::read(&intent_path).unwrap(), saved);
        assert_eq!(cli(&socket, &["records", "--source", "consume-acceptance"])["rows"], original_records);
        assert_eq!(cli(&socket, &["file-generation", &intent.store_id, &generation]), original_checkpoint);
        drop(mcp); drop(client); drop(daemon);
        std::fs::remove_file(&socket).unwrap();
        let _daemon = start(&config, &socket).await;
        let client = tcp_client(address).await.unwrap();
        assert_eq!(client.handoff(&intent).await.unwrap(), completed);
        assert_eq!(cli(&socket, &["watch", "handoff-status", intent_path.to_str().unwrap()]), rendered);
        assert_eq!(client.bytes(&generation, 0, 10).await.unwrap(), b"first\nlast");
        assert_eq!(std::fs::read(&input).unwrap(), b"replacement stays independent");
        let status = cli(&socket, &["status"]);
        assert_eq!(status["store_format"].as_str(), Some("sparrow.store/598"));
        assert_eq!(status["live_records"].as_str(), Some("2"));
        assert_eq!(cli(&socket, &["records", "--source", "consume-acceptance"])["rows"], original_records);
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_tail_completion_preserves_partial_bytes_retry_clocks_and_retained_sources_across_reopen()
 {
    tokio::task::LocalSet::new()
        .run_until(async {
            use purrdf_lex::json::Object;
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("active");
            std::fs::create_dir(&root).unwrap();
            let input = root.join("finished.log");
            std::fs::write(&input, b"first\r\nlast").unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            append_tail_config(&config, &root, "log");
            let daemon = start(&config, &socket).await;
            let client = tcp_client(address).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 1
            })
            .await;
            let status = cli(&socket, &["status"]);
            let id = status["consume_watches"][0]["tail_generation_ids"][0]
                .as_str()
                .unwrap();
            let store = client.discovery().store_id.clone();
            assert!(matches!(client.bytes(id, 0, 1).await, Err(sparrow_client::Error::Domain { code, .. }) if code == "EVIDENCE_UNAVAILABLE"));
            let previous =
                cli(&socket, &["records", "--source", "consume-acceptance"])["rows"][0].clone();
            let intent_path = dir.path().join("finish.capnp");
            let prepared = cli(
                &socket,
                &[
                    "file-finish-prepare",
                    "producer-finish",
                    &store,
                    id,
                    input.to_str().unwrap(),
                    intent_path.to_str().unwrap(),
                ],
            );
            assert_eq!(prepared["phase"].as_str(), Some("prepared"));
            let saved = std::fs::read(&intent_path).unwrap();
            let intent = sparrow_client::TailFinishIntent::read(saved.as_slice()).unwrap();
            for destination in [intent_path.clone(), root.join("cannot-ingest-intent.capnp")] {
                let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args([
                        "file-finish-prepare",
                        "producer-finish",
                        &store,
                        id,
                        input.to_str().unwrap(),
                        destination.to_str().unwrap(),
                    ])
                    .admitted_output()
                    .unwrap();
                assert!(!output.status.success());
            }
            assert_eq!(std::fs::read(&intent_path).unwrap(), saved);
            assert!(!root.join("cannot-ingest-intent.capnp").exists());
            assert!(matches!(client.tail_finish_get(&intent).await.unwrap_err(),
            sparrow_client::Error::Domain { ref code, .. } if code == "NOT_FOUND"));
            let mut changed = intent.clone();
            changed.observed.length += 1;
            assert!(matches!(client.tail_finish(&changed).await.unwrap_err(),
            sparrow_client::Error::Domain { ref code, .. } if code == "CONFLICT"));
            let admitted = client.tail_finish(&intent).await.unwrap();
            let finished = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let receipt = client.tail_finish_get(&intent).await.unwrap();
                    if receipt.finished_at.is_some() {
                        break receipt;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(finished.admitted_at, admitted.admitted_at);
            assert_eq!(finished.offset, 11);
            assert_eq!(finished.records, 2);
            assert!(finished.gap.is_none());
            assert_eq!(client.tail_finish(&intent).await.unwrap(), finished);
            assert_eq!(client.bytes(id, 0, 11).await.unwrap(), b"first\r\nlast");
            assert_eq!(client.bytes(id, 5, 6).await.unwrap(), b"\r\nlast");
            let export = dir.path().join("whole-file-export.log");
            cli(&socket, &["bytes", &store, id, "0", "11", export.to_str().unwrap()]);
            assert_eq!(std::fs::read(&export).unwrap(), b"first\r\nlast");
            for (foreign, expected) in [(true, "STORE_MISMATCH"), (false, "UNSUPPORTED")] {
                let mut call = client.capability().bytes_read_request();
                let mut query = call.get().init_request().init_file_generation();
                query.set_store_id(if foreign { "store:foreign" } else { &store });
                query.set_id(id);
                query.set_schema_version(if foreign { sparrow_client::SCHEMA_VERSION } else { sparrow_client::SCHEMA_VERSION - 1 });
                let response = call.send().promise.await.unwrap();
                assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(error) if error.as_ref().unwrap().get_code().unwrap().to_str().unwrap() == expected));
            }
            let original_rows =
                cli(&socket, &["records", "--source", "consume-acceptance"])["rows"].clone();
            assert_eq!(original_rows.as_array().unwrap().len(), 2);
            assert!(original_rows.as_array().unwrap().contains(&previous));
            assert_eq!(std::fs::read(&input).unwrap(), b"first\r\nlast");
            assert!(!root.join(".sparrow-inflight").exists());
            let rendered = cli(
                &socket,
                &["file-finish-status", intent_path.to_str().unwrap()],
            );
            assert_eq!(rendered["complete"].as_bool(), Some(true));
            let observed = intent.observed;
            let arguments = Object::new()
                .with("store_id", store.clone())
                .with("request_id", intent.request_id.clone())
                .with("generation_id", id)
                .with("watch_revision", intent.watch_revision.to_string())
                .with(
                    "observed",
                    Object::new()
                        .with("device", observed.device.to_string())
                        .with("inode", observed.inode.to_string())
                        .with("byte_length", observed.length.to_string())
                        .with("modified_seconds", observed.modified_seconds)
                        .with("modified_nanos", observed.modified_nanos)
                        .with("changed_seconds", observed.changed_seconds)
                        .with("changed_nanos", observed.changed_nanos),
                );
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            for (number, operation) in [(2, "file_finish_get"), (3, "file_finish")] {
                let result = mcp.tool(number, operation, arguments.clone().into()).await;
                assert_eq!(result["isError"].as_bool(), Some(false));
                assert_eq!(result["structuredContent"], rendered);
            }

            let range = mcp.tool(4, "bytes_read", Object::new().with("store_id", store.clone())
                .with("id", id).with("offset", "5").with("length", 6_u64).with("encoding", "utf8").into()).await;
            assert_eq!(range["isError"].as_bool(), Some(false));
            assert_eq!(range["structuredContent"]["data"].as_str(), Some("\r\nlast"));
            drop(mcp);
            drop(client);
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            let daemon = start(&config, &socket).await;
            let client = tcp_client(address).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_coverage().unwrap() == wire::WatchCoverage::Covered
                    && watch.get_tail_descriptors() == 0
                    && watch.get_tail_checkpoint_records() == 2
            })
            .await;
            assert_eq!(client.tail_finish_get(&intent).await.unwrap(), finished);
            assert_eq!(
                cli(&socket, &["records", "--source", "consume-acceptance"])["rows"],
                original_rows
            );
            std::fs::write(&input, b"producer violated finality\n").unwrap();
            watch_until(client.capability(), |watch| {
                matches!(
                    watch.get_failure().unwrap().which().unwrap(),
                    wire::optional_text::Value(_)
                )
            })
            .await;
            assert_eq!(
                cli(&socket, &["records", "--source", "consume-acceptance"])["rows"],
                original_rows
            );
            assert_eq!(client.tail_finish_get(&intent).await.unwrap(), finished);
            assert_eq!(client.bytes(id, 0, 11).await.unwrap(), b"first\r\nlast");
            // Original admission remains recoverable after the producer independently removes the file.
            std::fs::remove_file(&input).unwrap();
            assert_eq!(client.bytes(id, 0, 11).await.unwrap(), b"first\r\nlast");
            assert_eq!(client.tail_finish(&intent).await.unwrap(), finished);
            assert_eq!(std::fs::read(&intent_path).unwrap(), saved);
            changed.observed.length = observed.length + 1;
            assert!(matches!(client.tail_finish(&changed).await.unwrap_err(),
            sparrow_client::Error::Domain { ref code, .. } if code == "CONFLICT"));
            drop(client);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn tail_worker_waits_for_the_shared_operation_budget_without_advancing_or_dropping_input() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("active");
    std::fs::create_dir(&root).unwrap();
    let input = root.join("current.log");
    std::fs::write(&input, b"n\n").unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    append_tail_config(&config, &root, "log");
    let config = sparrow_server::ServerConfig::read(&config).unwrap();
    let store = config.open_store().unwrap();
    let operations = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let mut lease = Some(operations.acquire().await.unwrap());
    let registry = sparrow_server::watches::WatchRegistry::default();
    let worker = sparrow_server::watches::ConsumeWorker::start(
        store.clone(),
        &config.consume,
        socket,
        registry.clone(),
        operations.clone(),
    )
    .unwrap();
    for waiting in [true, false] {
        let state = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let state = registry.snapshot().unwrap().pop().unwrap();
                if state.tail_admission_waiting == waiting
                    && state.tail_descriptors == 1
                    && state.tail_checkpoint_records == u64::from(!waiting)
                {
                    break state;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(state.failure.is_none());
        assert_eq!(
            store
                .tail_generation(&state.tail_generation_ids[0])
                .unwrap()
                .offset,
            if waiting { 0 } else { 2 }
        );
        assert_eq!(std::fs::read(&input).unwrap(), b"n\n");
        drop(lease.take());
    }
    worker.shutdown().await.unwrap();
    assert!(!root.join(".sparrow-inflight").exists());
}

#[tokio::test(flavor = "current_thread")]
async fn pending_tail_completion_recovers_bounded_drains_and_reports_changed_or_missing_generations()
 {
    tokio::task::LocalSet::new()
        .run_until(async {
            use std::os::unix::fs::MetadataExt;
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("active");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config_path = write_server_config(dir.path(), &data, &socket);
            append_tail_config(&config_path, &root, "log");
            let config = sparrow_server::ServerConfig::read(&config_path).unwrap();
            let store = config.open_store().unwrap();
            let store_id = store.store_id().unwrap();
            let directory = root.metadata().unwrap();
            let mut intents = Vec::new();
            for name in ["resume.log", "changed.log", "missing.log", "empty.log"] {
                let path = root.join(name);
                // 300 lines of 4 KiB need two 1 MiB tail captures to drain.
                let line = [b"accepted".as_slice(), &[b'a'; 4087], b"\n"].concat();
                let bytes = if name == "empty.log" {
                    Vec::new()
                } else {
                    let mut bytes = line.repeat(300);
                    bytes.extend_from_slice(b"final-without-newline");
                    bytes
                };
                std::fs::write(&path, &bytes).unwrap();
                let observed =
                    sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap());
                let generation = store
                    .tail_start(
                        &sparrow_core::TailStart {
                            request_id: format!("restart-start:{name}"),
                            watch: "completed".into(),
                            watch_revision: 1,
                            directories: sparrow_core::ConsumptionDirectories {
                                root_device: directory.dev(),
                                root_inode: directory.ino(),
                                parent_device: directory.dev(),
                                parent_inode: directory.ino(),
                            },
                            path: name.as_bytes().to_vec(),
                            source: "consume-acceptance".into(),
                            format: "log".into(),
                            device: observed.device,
                            inode: observed.inode,
                        },
                        sparrow_server::now().unwrap(),
                    )
                    .unwrap();
                if !bytes.is_empty() {
                    store
                        .tail_append(
                            &generation.id,
                            0,
                            &bytes[..line.len()],
                            false,
                            sparrow_server::now().unwrap(),
                        )
                        .unwrap();
                }
                let intent = sparrow_client::TailFinishIntent {
                    store_id: store_id.clone(),
                    request_id: format!("restart-finish:{name}"),
                    generation_id: generation.id.clone(),
                    watch_revision: 1,
                    observed,
                };
                store
                    .tail_finish_start(
                        &sparrow_core::TailFinishIntent {
                            request_id: intent.request_id.clone(),
                            generation_id: generation.id,
                            watch_revision: 1,
                            observed: sparrow_core::ConsumptionGeneration {
                                device: observed.device,
                                inode: observed.inode,
                                byte_length: observed.length,
                                modified: (
                                    observed.modified_seconds,
                                    observed.modified_nanos as u32,
                                ),
                                changed: (observed.changed_seconds, observed.changed_nanos as u32),
                            },
                        },
                        sparrow_server::now().unwrap(),
                    )
                    .unwrap();
                intents.push(intent);
            }
            drop(store);
            std::fs::write(root.join("changed.log"), b"changed after admission\n").unwrap();
            std::fs::remove_file(root.join("missing.log")).unwrap();
            let daemon = start(&config_path, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let receipts = tokio::time::timeout(HANG_GUARD, async {
                loop {
                    let mut receipts = Vec::new();
                    for intent in &intents {
                        receipts.push(client.tail_finish_get(intent).await.unwrap());
                    }
                    if receipts
                        .iter()
                        .all(|receipt| receipt.finished_at.is_some() || receipt.gap.is_some())
                    {
                        break receipts;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the pending tail completion was not observed before the hang guard");
            assert!(receipts[0].finished_at.is_some());
            assert_eq!(receipts[0].offset, intents[0].observed.length);
            assert_eq!(receipts[0].records, 301);
            assert_eq!(receipts[1].gap.as_deref(), Some("identity_changed"));
            assert_eq!(receipts[2].gap.as_deref(), Some("read_gap"));
            for receipt in &receipts[1..3] {
                assert_eq!(receipt.offset, 4096);
                assert!(receipt.finished_at.is_none());
            }
            assert_eq!(receipts[3].offset, 0);
            assert_eq!(receipts[3].records, 0);
            assert!(receipts[3].finished_at.is_some());
            assert_eq!(
                cli(&socket, &["status"])["live_records"].as_str(),
                Some("303")
            );
            for (intent, expected) in intents.iter().zip(&receipts) {
                assert_eq!(client.tail_finish(intent).await.unwrap(), *expected);
            }
            assert!(!root.join(".sparrow-inflight").exists());
            assert_eq!(
                std::fs::read(root.join("changed.log")).unwrap(),
                b"changed after admission\n"
            );
            drop(client);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn tail_capture_refusal_preserves_bytes_and_missing_recovery_reports_a_durable_gap() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("active");
            std::fs::create_dir(&root).unwrap();
            let outside = dir.path().join("outside.log");
            std::fs::write(&outside, b"outside\n").unwrap();
            std::os::unix::fs::symlink(&outside, root.join("alias.log")).unwrap();
            let input = root.join("current.log");
            let bytes = vec![b'x'; 1024 * 1024 + 1];
            std::fs::write(&input, &bytes).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_tail_config(&config, &root, "log");
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                matches!(
                    watch.get_failure().unwrap().which().unwrap(),
                    wire::optional_text::Value(_)
                )
            })
            .await;
            let status = cli(&socket, &["status"]);
            let watch = &status["consume_watches"][0];
            assert_eq!(watch["tail_read_bytes"].as_str(), Some("1048576"));
            assert_eq!(watch["tail_descriptors"].as_u64(), Some(1));
            assert_eq!(watch["tail_checkpoint_records"].as_str(), Some("0"));
            let first_id = watch["tail_generation_ids"][0].as_str().unwrap().to_owned();
            assert_eq!(
                cli(
                    &socket,
                    &["file-generation", &client.discovery().store_id, &first_id]
                )["offset"]
                    .as_str(),
                Some("0")
            );
            assert_eq!(std::fs::read(&input).unwrap(), bytes);
            std::fs::write(&input, b"good\n").unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 1
                    && watch.get_tail_generation_ids().unwrap().len() == 2
            })
            .await;
            let status = cli(&socket, &["status"]);
            let second_id = status["consume_watches"][0]["tail_generation_ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_str().unwrap())
                .find(|id| *id != first_id)
                .unwrap()
                .to_owned();
            drop(client);
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            std::fs::remove_file(&input).unwrap();
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_coverage().unwrap() == wire::WatchCoverage::Covered
                    && watch.get_tail_descriptors() == 0
            })
            .await;
            let old = cli(
                &socket,
                &["file-generation", &client.discovery().store_id, &second_id],
            );
            assert_eq!(old["gap"].as_str(), Some("read_gap"));
            assert_eq!(old["offset"].as_str(), Some("5"));
            assert_eq!(std::fs::read(&outside).unwrap(), b"outside\n");
            assert!(root.join("alias.log").is_symlink());
            assert!(!root.join(".sparrow-inflight").exists());
            drop(client);
            drop(daemon);
        })
        .await;
}

/// INVARIANT (#224): a daemon whose stored generation registry is full still tails a new file,
/// and status names that file with its counts, over the wire and rendered. Before #224 the
/// declaration was refused and the file's lines were never taken.
#[tokio::test(flavor = "current_thread")]
async fn a_full_generation_registry_still_tails_a_file_and_status_names_it() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("active");
            std::fs::create_dir(&root).unwrap();
            std::fs::write(root.join("current.jsonl"), b"{\"n\":1}\n").unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_tail_config(&config, &root, "jsonl");
            {
                let store = sparrow_server::ServerConfig::read(&config)
                    .unwrap()
                    .open_store()
                    .unwrap();
                for index in 0..sparrow_core::MAX_TAIL_GENERATIONS as u64 {
                    store
                        .tail_start(
                            &sparrow_core::TailStart {
                                request_id: format!("filler-{index}"),
                                watch: "filler".into(),
                                watch_revision: 1,
                                directories: sparrow_core::ConsumptionDirectories {
                                    root_device: 1,
                                    root_inode: 2,
                                    parent_device: 3,
                                    parent_inode: 4,
                                },
                                path: format!("filler{index}.log").into_bytes(),
                                source: "filler".into(),
                                format: "log".into(),
                                device: 99,
                                inode: index + 1,
                            },
                            1,
                        )
                        .unwrap();
                }
            }
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 1 && watch.get_tail_descriptors() == 1
            })
            .await;
            let response = client
                .capability()
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let evidence = status.get_tail_registry_evidence().unwrap();
            let named = evidence.get_named().unwrap();
            assert_eq!(named.len(), 1);
            let file = named.get(0);
            assert_eq!(file.get_path().unwrap().to_str().unwrap(), "current.jsonl");
            assert_eq!(
                (file.get_generations(), file.get_records(), file.get_bytes()),
                (1, 1, 8)
            );
            assert_eq!(
                (
                    evidence.get_total_generations(),
                    evidence.get_total_records(),
                    evidence.get_total_bytes()
                ),
                (1, 1, 8)
            );
            let rendered = cli(&socket, &["status"]);
            let report = &rendered["tail_registry_evidence"];
            assert_eq!(report["named"][0]["path"].as_str(), Some("current.jsonl"));
            assert_eq!(report["named"][0]["records"].as_str(), Some("1"));
            assert_eq!(report["named"][0]["bytes"].as_str(), Some("8"));
            assert_eq!(report["total_generations"].as_str(), Some("1"));
            assert_eq!(report["other_files_exact"].as_bool(), Some(true));
            drop(client);
            drop(daemon);
        })
        .await;
}

/// INVARIANT (#227, #238): a daemon whose source mapping registry is full still stores an event
/// batch from a new source, and status names that source with its counts, over the wire
/// (`sourceTimeLoss`, kind `source_time`) and rendered. The earlier test only saw the field
/// empty, so an enum or render mapping error would have passed.
#[tokio::test(flavor = "current_thread")]
#[ignore = "runs longer than the ten-second default; run it with make test-long"]
async fn a_full_source_mapping_registry_still_takes_a_batch_and_status_names_the_source() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            {
                let store = sparrow_server::ServerConfig::read(&config)
                    .unwrap()
                    .open_store()
                    .unwrap();
                for index in 0..1024 {
                    store
                        .define_time_profile(
                            &format!("mapped-{index}"),
                            "/event_time",
                            sparrow_core::TimeRepresentation::UnixMillis,
                        )
                        .unwrap();
                }
            }
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let mut event = delivery_event("past the ceiling");
            event.sequence = 1;
            let batch = sparrow_client::EventBatch {
                request_id: "past-ceiling".into(),
                source: "unmapped-source".into(),
                client_instance: [7; 16],
                events: vec![event],
            };
            let stored = client.events(&batch).await.unwrap();
            assert_eq!(stored.record_ids.len(), 1);
            let response = client
                .capability()
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let loss = status.get_source_time_loss().unwrap();
            let named = loss.get_named().unwrap();
            assert_eq!(named.len(), 1);
            let row = named.get(0);
            assert_eq!(row.get_kind().unwrap(), wire::LostStreamKind::SourceTime);
            assert_eq!(
                row.get_source().unwrap().to_str().unwrap(),
                "unmapped-source"
            );
            assert_eq!(row.get_instance().unwrap().to_str().unwrap(), "");
            assert_eq!((row.get_batches(), row.get_events()), (1, 1));
            assert_eq!((loss.get_total_batches(), loss.get_total_events()), (1, 1));
            let rendered = cli(&socket, &["status"]);
            let report = &rendered["source_time_loss"];
            assert_eq!(report["named"][0]["kind"].as_str(), Some("source_time"));
            assert_eq!(
                report["named"][0]["source"].as_str(),
                Some("unmapped-source")
            );
            assert_eq!(report["named"][0]["events"].as_str(), Some("1"));
            assert_eq!(report["total_events"].as_str(), Some("1"));
            drop(client);
            drop(daemon);
        })
        .await;
}

/// INVARIANT: a tail watch on a daemon whose intake appends to its segment store stores each
/// complete line once, exactly as written: a partial line waits for its end, a rotated file is
/// read to its end through the descriptor it was opened by, a restart resumes from the checkpoint
/// without storing a line again, and a truncated file starts a new generation.
#[tokio::test(flavor = "current_thread")]
async fn active_tail_watches_preserve_partial_lines_rotated_descriptors_and_reopened_checkpoints() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use std::io::Write;
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("active");
            std::fs::create_dir(&root).unwrap();
            let active = root.join("current.jsonl");
            let mut writer = std::fs::OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(&active)
                .unwrap();
            writer.write_all(b"{\"n\":1}\r\n{\"n\":").unwrap();
            writer.sync_all().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            append_tail_config(&config, &root, "jsonl");
            let stored = || -> Vec<Vec<u8>> {
                sparrow_test_support::segments::stored_records(&segments)
                    .into_iter()
                    .filter(|record| record.source == "consume-acceptance")
                    .map(|record| record.bytes)
                    .collect()
            };
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 1 && watch.get_tail_descriptors() == 1
            })
            .await;
            let first = cli(&socket, &["status"]);
            assert_eq!(
                first["consume_watches"][0]["definition"]["mode"].as_str(),
                Some("tail")
            );
            assert_eq!(
                first["consume_watches"][0]["tail_read_bytes"].as_str(),
                Some("1048576")
            );
            let first_id = first["consume_watches"][0]["tail_generation_ids"][0]
                .as_str()
                .unwrap()
                .to_owned();
            let checkpoint = cli(
                &socket,
                &["file-generation", &client.discovery().store_id, &first_id],
            );
            assert_eq!(checkpoint["offset"].as_str(), Some("9"));
            assert_eq!(checkpoint["complete"].as_bool(), Some(false));
            assert!(!root.join(".sparrow-inflight").exists());
            writer.write_all(b"2}\n").unwrap();
            writer.sync_all().unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 2
            })
            .await;
            let rotated = root.join("rotated.jsonl");
            std::fs::rename(&active, &rotated).unwrap();
            writer.write_all(b"{\"n\":3}\n").unwrap();
            writer.sync_all().unwrap();
            std::fs::write(&active, b"{\"n\":4}\n").unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 4 && watch.get_tail_descriptors() == 2
            })
            .await;
            let lines: Vec<Vec<u8>> = [
                b"{\"n\":1}\r\n".as_slice(),
                b"{\"n\":2}\n",
                b"{\"n\":3}\n",
                b"{\"n\":4}\n",
            ]
            .iter()
            .map(|line| line.to_vec())
            .collect();
            let mut held = stored();
            held.sort();
            assert_eq!(held, lines);
            assert_eq!(
                std::fs::read(&rotated).unwrap(),
                b"{\"n\":1}\r\n{\"n\":2}\n{\"n\":3}\n"
            );
            drop(client);
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 4 && watch.get_tail_descriptors() == 2
            })
            .await;
            let mut held = stored();
            held.sort();
            assert_eq!(held, lines, "a restart stores no line again");
            let before = cli(&socket, &["status"]);
            let generation_ids = before["consume_watches"][0]["tail_generation_ids"]
                .as_array()
                .unwrap();
            let current_id = generation_ids
                .iter()
                .map(|value| value.as_str().unwrap())
                .find(|id| *id != first_id)
                .unwrap()
                .to_owned();
            std::fs::write(&active, b"0\n").unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_tail_checkpoint_records() == 5
                    && watch.get_tail_generation_ids().unwrap().len() == 3
            })
            .await;
            let old = cli(
                &socket,
                &["file-generation", &client.discovery().store_id, &current_id],
            );
            assert_eq!(old["gap"].as_str(), Some("truncated"));
            assert_eq!(old["offset"].as_str(), Some("8"));
            assert_eq!(std::fs::read(&active).unwrap(), b"0\n");
            assert!(!root.join(".sparrow-inflight").exists());
            assert_eq!(stored().last().map(Vec::as_slice), Some(b"0\n".as_slice()));
            assert_eq!(stored().len(), 5);
            drop(client);
            drop(writer);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn file_generation_queries_preserve_raw_provenance_and_refuse_foreign_or_stale_schemas() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (store_id, generation_id, record_id, empty_id) = {
                let store = sparrow_server::ServerConfig::read(&config)
                    .unwrap()
                    .open_store()
                    .unwrap();
                let declaration = sparrow_core::TailStart {
                    request_id: "generation-wire".into(),
                    watch: "active-log".into(),
                    watch_revision: 7,
                    directories: sparrow_core::ConsumptionDirectories {
                        root_device: 1,
                        root_inode: 2,
                        parent_device: 3,
                        parent_inode: 4,
                    },
                    path: b"nested/active\xff.log".to_vec(),
                    source: "wire-tail".into(),
                    format: "log".into(),
                    device: 5,
                    inode: 6,
                };
                let generation = store
                    .tail_start(&declaration, sparrow_server::now().unwrap())
                    .unwrap();
                let mut empty = declaration.clone();
                empty.request_id = "generation-wire-empty".into();
                empty.source = "wire-empty".into();
                empty.inode += 1;
                empty.path = b"empty.log".to_vec();
                let empty = store
                    .tail_start(&empty, sparrow_server::now().unwrap())
                    .unwrap();
                let receipt = store
                    .tail_append(
                        &generation.id,
                        0,
                        b"event\r\nunfinished",
                        false,
                        sparrow_server::now().unwrap(),
                    )
                    .unwrap();
                let record = receipt.artifact.unwrap().record_ids[0].clone();
                store
                    .tail_discontinue(
                        &generation.id,
                        7,
                        "truncated",
                        sparrow_server::now().unwrap(),
                    )
                    .unwrap();
                (store.store_id().unwrap(), generation.id, record, empty.id)
            };
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let daemon = start(&config, &socket).await;
            let client = tcp_client(address).await.unwrap();
            let result = cli(&socket, &["file-generation", &store_id, &generation_id]);
            assert_eq!(result["offset"].as_str(), Some("7"));
            assert_eq!(result["records"].as_str(), Some("1"));
            assert_eq!(result["gap"].as_str(), Some("truncated"));
            assert_eq!(result["complete"].as_bool(), Some(false));
            assert_eq!(result["continuity_unknown"].as_bool(), Some(true));
            assert_eq!(
                result["declaration"]["relative_path_hex"].as_str(),
                Some("6e65737465642f616374697665ff2e6c6f67")
            );
            assert_eq!(result["declaration"]["watch_revision"].as_str(), Some("7"));
            assert_eq!(result["declaration"]["parent_inode"].as_str(), Some("4"));
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let args = purrdf_lex::json::Object::new()
                .with("store_id", store_id.clone())
                .with("generation_id", generation_id.clone())
                .into();
            let answer = mcp.tool(2, "file_generation_get", args).await;
            assert_eq!(answer["structuredContent"], result);
            let record = mcp
                .tool(
                    3,
                    "record_get",
                    purrdf_lex::json::Object::new()
                        .with("store_id", store_id.clone())
                        .with("id", record_id.clone())
                        .into(),
                )
                .await;
            let tail = &record["structuredContent"]["tail"];
            assert_eq!(tail["generation_id"].as_str(), Some(generation_id.as_str()));
            assert_eq!(tail["source_start"].as_str(), Some("0"));
            assert_eq!(tail["source_end"].as_str(), Some("7"));
            assert_eq!(tail["declaration"], result["declaration"]);
            let sources = cli(&socket, &["sources", &store_id, "--page-size", "1"]);
            assert_eq!(sources["total_items"].as_str(), Some("2"));
            assert_eq!(sources["rows"][0]["source_id"].as_str(), Some("wire-empty"));
            assert_eq!(sources["rows"][0]["retained_records"].as_str(), Some("0"));
            assert_eq!(
                sources["rows"][0]["tail_generation_ids"][0].as_str(),
                Some(empty_id.as_str())
            );
            let continuation = mcp
                .tool(
                    4,
                    "result_next",
                    purrdf_lex::json::Object::new()
                        .with("store_id", store_id.clone())
                        .with("cursor", sources["next_cursor"].as_str().unwrap())
                        .into(),
                )
                .await;
            assert_eq!(
                continuation["structuredContent"]["rows"][0]["tail_generation_ids"][0].as_str(),
                Some(generation_id.as_str())
            );
            let empty = mcp
                .tool(
                    5,
                    "file_generation_get",
                    purrdf_lex::json::Object::new()
                        .with("store_id", store_id.clone())
                        .with("generation_id", empty_id.clone())
                        .into(),
                )
                .await;
            assert_eq!(empty["structuredContent"]["offset"].as_str(), Some("0"));
            assert_eq!(empty["structuredContent"]["records"].as_str(), Some("0"));
            let mut request = client.capability().sources_list_request();
            let mut query = request.get().init_query();
            query.set_store_id(&store_id);
            query.set_schema_version(sparrow_client::SCHEMA_VERSION);
            query.set_page_size(200);
            query.set_scan_budget(10000);
            query.init_source().set_value("wire-tail");
            let response = request.send().promise.await.unwrap();
            let rows = rpc_ok(response.get().unwrap().get_result().unwrap())
                .get_rows()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows.get(0)
                    .get_tail_generation_ids()
                    .unwrap()
                    .get(0)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                generation_id
            );
            let context = cli(
                &socket,
                &[
                    "context", &store_id, &record_id, "--before", "0", "--after", "0",
                ],
            );
            assert_eq!(context["anchor"]["tail"], *tail);
            for (store, schema, id, expected) in [
                (
                    "store:foreign",
                    sparrow_client::SCHEMA_VERSION,
                    generation_id.as_str(),
                    "STORE_MISMATCH",
                ),
                (
                    store_id.as_str(),
                    sparrow_client::SCHEMA_VERSION - 1,
                    generation_id.as_str(),
                    "UNSUPPORTED",
                ),
                (
                    store_id.as_str(),
                    sparrow_client::SCHEMA_VERSION,
                    "file-generation:missing",
                    "NOT_FOUND",
                ),
            ] {
                let mut request = client.capability().tail_generation_get_request();
                let mut query = request.get().init_query();
                query.set_store_id(store);
                query.set_schema_version(schema);
                query.set_id(id);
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
                        expected
                    ),
                    _ => panic!("invalid generation query returned a successful prefix"),
                }
            }
            drop(client);
            drop(mcp);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn tcp_logging_worker_retains_pending_identity_across_outage_and_daemon_reopen() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let mut settings = sparrow_client::DeliveryConfig::tcp(address, "tcp-logging")
                .with_quarantine_dir(dir.path().join("quarantine"));
            settings.batch_events = 1;
            settings.rpc_timeout = Duration::from_millis(100);
            // Production refuses sub-second intervals; this outage test needs fast retries.
            let settings = settings.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = sparrow_client::Delivery::start(settings).unwrap();
            assert_eq!(
                admit(&delivery, delivery_event("queued before TCP listener")),
                1
            );
            assert!(matches!(
                delivery_barrier(&delivery, false, Duration::from_millis(150)).await,
                Err(sparrow_client::FlushError::TimedOut(_))
            ));
            let first_pending = delivery.pending_batch().unwrap().unwrap();
            let daemon = start(&config, &socket).await;
            let first =
                reached_delivery(delivery_barrier(&delivery, false, Duration::from_secs(5)).await);
            assert_eq!(first.durable_sequence, 1);
            assert_eq!(first.durable_events, 1);
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            assert_eq!(
                client
                    .events_with_durability(&first_pending, wire::Durability::Durable)
                    .await
                    .unwrap(),
                first.last_receipt.clone().unwrap()
            );
            drop(client);
            drop(daemon);
            assert_eq!(
                admit(&delivery, delivery_event("queued during TCP outage")),
                2
            );
            assert!(matches!(
                delivery_barrier(&delivery, false, Duration::from_millis(150)).await,
                Err(sparrow_client::FlushError::TimedOut(_))
            ));
            let second_pending = delivery.pending_batch().unwrap().unwrap();
            assert_eq!(
                first_pending.client_instance,
                second_pending.client_instance
            );
            assert_ne!(first_pending.request_id, second_pending.request_id);
            assert_eq!(second_pending.events[0].sequence, 2);
            std::fs::remove_file(&socket).unwrap();
            let daemon = start(&config, &socket).await;
            let second =
                reached_delivery(delivery_barrier(&delivery, true, Duration::from_secs(5)).await);
            assert_eq!(second.durable_sequence, 2);
            assert_eq!(second.durable_events, 2);
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            assert_eq!(
                client.events(&second_pending).await.unwrap(),
                second.last_receipt.unwrap()
            );
            assert_eq!(
                client
                    .events_with_durability(&first_pending, wire::Durability::Durable)
                    .await
                    .unwrap(),
                first.last_receipt.unwrap()
            );
            let response = client
                .capability()
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            assert_eq!(
                rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(),
                2
            );
            assert_eq!(delivery.stats().unwrap().pending_events, 0);
            drop(delivery);
            drop(client);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "runs longer than ten seconds; run by make test-long"]
async fn remote_agent_adapters_share_all_query_and_mutation_paths_and_report_connection_failure() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use purrdf_lex::json::Object;
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let daemon = start(&config, &socket).await;
            let endpoint = format!("tcp://{address}");
            let (store, artifact, _) = exercise(endpoint.as_str()).await;
            let tcp = cli(endpoint.as_str(), &["status"]);
            let unix = cli(&socket, &["status"]);
            assert_eq!(tcp["store_id"], unix["store_id"]);
            assert_eq!(tcp["live_records"], unix["live_records"]);
            assert_eq!(tcp["store_id"].as_str(), Some(store.as_str()));
            assert_eq!(
                cli(endpoint.as_str(), &["records", "--source", "synthetic-rpc"])["rows"],
                cli(&socket, &["records", "--source", "synthetic-rpc"])["rows"]
            );
            let native = sparrow_client::Client::connect(&socket).await.unwrap();
            assert_eq!(native.artifact(&artifact).await.unwrap().id, artifact);
            drop(native);
            for invalid in ["tcp://127.0.0.1:0", "tcp://hostname:518"] {
                let result = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .args([invalid, "status"])
                    .admitted_output()
                    .unwrap();
                assert!(!result.status.success());
                assert!(result.stdout.is_empty());
            }
            drop(daemon); // Reaped by the shared daemon owner before testing refusal.
            let result = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .args([&endpoint, "status"])
                .admitted_output()
                .unwrap();
            assert!(!result.status.success());
            assert!(result.stdout.is_empty());
            let mut mcp = Mcp::start(endpoint.as_str());
            mcp.initialize(1).await;
            let result = mcp.tool(2, "status", Object::new().into()).await;
            assert_eq!(result["isError"].as_bool(), Some(true));
            assert_eq!(
                result["structuredContent"]["error"]["code"].as_str(),
                Some("RPC_FAILURE")
            );
            assert_eq!(
                result["structuredContent"]["error"]["retryable"].as_bool(),
                Some(true)
            );
        })
        .await;
}

/// INVARIANT: an anonymous public TCP peer can discover and ingest but cannot read,
/// report status or administer watches; one wrong CHAP response ends authentication on
/// that connection; the right response grants the complete service; Unix runs no CHAP.
#[tokio::test(flavor = "current_thread")]
async fn public_tcp_requires_chap_for_reads_and_administration_but_not_ingestion() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("victim");
            std::fs::create_dir(&root).unwrap();
            std::fs::write(root.join("private.log"), b"must stay\n").unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let definition_file = dir.path().join("definition.toml");
            let definition = watch_definition(&root, "victim", 300, 16, 16);
            std::fs::write(&definition_file, toml::to_string(&definition).unwrap()).unwrap();
            let daemon = start(&config, &socket).await;
            let unauthenticated = |result: Result<_, sparrow_access::AgentError>| {
                assert_eq!(result.unwrap_err().code, "UNAUTHENTICATED");
            };

            let anonymous =
                sparrow_client::Client::connect_producer(&sparrow_client::Endpoint::Tcp(address))
                    .await
                    .unwrap();
            assert_eq!(
                anonymous.discovery().producer_profiles,
                [sparrow_client::PRODUCER_PROFILE]
            );
            let receipt = anonymous
                .ingest(
                    "anonymous-ingest",
                    "anonymous",
                    wire::Format::Log,
                    b"accepted\n",
                )
                .await
                .unwrap();
            assert!(matches!(
                anonymous.bytes(&receipt.id, 0, 9).await,
                Err(sparrow_client::Error::Domain { code, .. }) if code == "UNAUTHENTICATED"
            ));
            unauthenticated(sparrow_access::run_cli(&anonymous, &["status".into()]).await);
            let put = [
                "watch",
                "put",
                "anonymous-watch",
                "0",
                definition_file.to_str().unwrap(),
            ]
            .map(String::from);
            unauthenticated(sparrow_access::run_cli(&anonymous, &put).await);
            // Claim retirement is administration: refused before CHAP (D118).
            let retire = [
                "watch",
                "retire-claim",
                "completed",
                "import:0000000000000000000000000000000000000000000000000000000000000000",
                "anonymous",
            ]
            .map(String::from);
            unauthenticated(sparrow_access::run_cli(&anonymous, &retire).await);
            assert!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            assert!(root.join("private.log").exists());

            let challenge = anonymous
                .capability()
                .auth_challenge_request()
                .send()
                .promise
                .await
                .unwrap();
            assert!(
                rpc_ok(challenge.get().unwrap().get_result().unwrap())
                    .get_nonce()
                    .unwrap()
                    .len()
                    == 32
            );
            let mut wrong = anonymous.capability().authenticate_request();
            wrong.get().set_response(&[0; 32]);
            let wrong = wrong.send().promise.await.unwrap();
            assert_eq!(
                rpc_error_code(wrong.get().unwrap().get_result().unwrap()),
                "UNAUTHENTICATED"
            );
            let retry = anonymous
                .capability()
                .auth_challenge_request()
                .send()
                .promise
                .await
                .unwrap();
            assert_eq!(
                rpc_error_code(retry.get().unwrap().get_result().unwrap()),
                "UNAUTHENTICATED"
            );

            let session = tcp_client(address).await.unwrap();
            assert_eq!(
                session.bytes(&receipt.id, 0, 9).await.unwrap(),
                b"accepted\n"
            );
            let status = sparrow_access::run_cli(&session, &["status".into()])
                .await
                .unwrap();
            assert_eq!(status["store_id"].as_str(), Some(receipt.store_id.as_str()));
            assert_eq!(
                status["producer_profiles"],
                purrdf_lex::json::Value::array([sparrow_client::PRODUCER_PROFILE])
            );
            let created = sparrow_access::run_cli(&session, &put).await.unwrap();
            assert_eq!(created["watch"]["revision"].as_str(), Some("1"));
            assert_eq!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );

            let unix = sparrow_client::Client::connect(&socket).await.unwrap();
            let local = unix
                .capability()
                .auth_challenge_request()
                .send()
                .promise
                .await
                .unwrap();
            assert_eq!(
                rpc_error_code(local.get().unwrap().get_result().unwrap()),
                "UNSUPPORTED"
            );
            drop(daemon);
        })
        .await;
}

/// INVARIANT: the public TCP listener and its CHAP secret are configured together, and the
/// group ingest socket and its group likewise. A configuration with one half is refused when it
/// is read, so a listener never opens without its credential and a socket never opens with an
/// undefined group.
#[test]
fn public_tcp_and_ingest_socket_settings_are_refused_unless_complete() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let config = write_server_config(dir.path(), &data, &data.join("rpc.sock"));
    let base = std::fs::read_to_string(&config).unwrap();
    for (extra, expected) in [
        (
            "rpc_tcp_address = \"127.0.0.1:9\"\n",
            "rpc_tcp_address and rpc_tcp_secret_file must be configured together",
        ),
        (
            "rpc_tcp_secret_file = \"/nonexistent/tcp.secret\"\n",
            "rpc_tcp_address and rpc_tcp_secret_file must be configured together",
        ),
        (
            "ingest_socket_path = \"/nonexistent/ingest.sock\"\n",
            "ingest_socket_path and ingest_socket_gid must be configured together",
        ),
        (
            "ingest_socket_gid = 1\n",
            "ingest_socket_path and ingest_socket_gid must be configured together",
        ),
        (
            "query_socket_path = \"/nonexistent/query.sock\"\n",
            "query_socket_path and query_socket_gid must be configured together",
        ),
    ] {
        std::fs::write(&config, format!("{extra}{base}")).unwrap();
        let error = sparrow_server::ServerConfig::read(&config)
            .err()
            .unwrap_or_else(|| panic!("{extra:?} was accepted"));
        assert!(error.to_string().contains(expected), "{extra:?}: {error}");
    }
}

#[test]
fn tcp_test_ports_do_not_collide_across_processes() {
    use common::ProcessOutput as _;
    use common::tcp_port::{candidates, reserve};
    use std::process::Command;

    const LEASED_PORTS: &str = "SPARROW_RPC_TEST_LEASED_PORTS";
    if let Some(leased) = std::env::var_os(LEASED_PORTS) {
        let occupied = leased
            .to_str()
            .unwrap()
            .split(',')
            .map(|port| port.parse::<u16>().unwrap())
            .collect::<Vec<_>>();
        let reservations = (0..occupied.len())
            .map(|_| reserve(occupied.iter().copied().chain(candidates())))
            .collect::<Vec<_>>();
        for (listener, _) in &reservations {
            let port = listener.local_addr().unwrap().port();
            assert!(
                !occupied.contains(&port),
                "child reused leased TCP port {port}"
            );
        }
        return;
    }

    let mut leases = Vec::new();
    let mut ports = Vec::new();
    for _ in 0..3 {
        let (listener, lease) = reserve(candidates());
        ports.push(listener.local_addr().unwrap().port().to_string());
        leases.push(lease);
        drop(listener);
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tcp_test_ports_do_not_collide_across_processes"])
        .env(LEASED_PORTS, ports.join(","))
        .admitted_output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "child did not pass the port handoff check: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    drop(leases);
}
