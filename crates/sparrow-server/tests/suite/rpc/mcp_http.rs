// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Loopback HTTP MCP acceptance against a scratch daemon, and reads of a segment store on which the CLI
//! and the MCP agree.

use super::{
    Duration, HANG_GUARD, Mcp, ProcessOutput, ProcessStart, Stdio, cli, cli_failure, start, wire,
    write_server_config,
};
use purrdf_lex::json::{self, Value};
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

/// A URL-based MCP client can find a stored log while off-origin and mutating
/// requests are refused before they reach the typed operation.
#[tokio::test(flavor = "current_thread")]
async fn loopback_http_mcp_discovers_and_searches_logs() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let receipt = client
                .ingest("http-search", "http-fixture", wire::Format::Jsonl, b"{\"message\":\"needle\"}\n")
                .await
                .unwrap();
            assert_eq!(receipt.record_ids.len(), 1);

            let (mut child, address) = serve(&socket).await;

            let (status, headers, body) = exchange(
                address,
                "POST",
                &address.to_string(),
                "",
                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}}"#,
            )
            .await;
            assert_eq!(status, 200);
            assert!(headers.contains("content-type: application/json"));
            assert!(!headers.contains("mcp-session-id:"));
            let response = decode(&body);
            assert_eq!(response["id"].as_u64(), Some(1));
            assert_eq!(response["result"]["protocolVersion"].as_str(), Some("2025-11-25"));

            let host = format!("localhost:{}", address.port());
            let post = |body| exchange(address, "POST", &host, "MCP-Protocol-Version: 2025-11-25\r\n", body);
            let (status, _, body) = post(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#).await;
            assert_eq!(status, 202);
            assert!(body.is_empty());

            let list = r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#;
            let (status, _, body) = post(list).await;
            assert_eq!(status, 200);
            let response = decode(&body);
            let tools = response["result"]["tools"].as_array().unwrap();
            assert!(tools.iter().any(|tool| tool["name"].as_str() == Some("records_search")));
            assert!(tools.iter().all(|tool| tool["annotations"]["readOnlyHint"].as_bool() == Some(true)));
            assert!(!tools.iter().any(|tool| tool["name"].as_str() == Some("pin")));

            let (status, _, body) = post(
                r#"{"jsonrpc":"2.0","id":"search","method":"tools/call","params":{"name":"records_search","arguments":{"source":"http-fixture","text":"needle"}}}"#,
            )
            .await;
            assert_eq!(status, 200);
            let response = decode(&body);
            assert_eq!(response["id"].as_str(), Some("search"));
            assert_eq!(response["result"]["isError"].as_bool(), Some(false), "{response:?}");
            let rows = &response["result"]["structuredContent"]["rows"];
            let expected = cli(&socket, &["records", "--source", "http-fixture", "--text", "needle"]);
            assert_eq!(rows, &expected["rows"]);
            assert_eq!(rows.as_array().unwrap().len(), 1);

            let (status, _, body) = post(
                r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"pin"}}"#,
            )
            .await;
            assert_eq!(status, 200);
            assert_eq!(decode(&body)["error"]["message"].as_str(), Some("unknown tool: pin"));

            let untrusted = [
                ("remote.example", ""),
                (host.as_str(), "Origin: https://remote.example\r\n"),
                (host.as_str(), "Origin: null\r\n"),
                (host.as_str(), "Host: remote.example\r\n"),
            ];
            for (host, headers) in untrusted {
                assert_eq!(exchange(address, "POST", host, headers, list).await.0, 403);
            }
            let local_origin = format!("Origin: http://{host}\r\n");
            assert_eq!(exchange(address, "POST", &host, &local_origin, list).await.0, 200);
            assert_eq!(exchange(address, "GET", &host, "", "").await.0, 405);
            assert_eq!(exchange(address, "POST", &host, "MCP-Protocol-Version: invalid\r\n", list).await.0, 400);
            assert_eq!(post(&" ".repeat(128 * 1024 + 1)).await.0, 413);
            child.kill().await.unwrap();

            let refused = super::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args(["mcp", "--http", "0.0.0.0:0"])
                .admitted_output()
                .unwrap();
            assert!(!refused.status.success());
            assert!(String::from_utf8(refused.stderr).unwrap().contains("requires a loopback address"));
        })
        .await;
}

/// The CLI and the MCP records search and records context answer on the segment route as an
/// exhaustive pass over the ingested lines does. Protects: both front ends return the same
/// record ids in the same order as the exhaustive filter, the same byte-literal match kind, the
/// same explicit truncation (limited execution, incomplete certainty, unknown count) at a
/// limit, and the same context neighbors as the lines adjacent to the anchor.
#[tokio::test(flavor = "current_thread")]
async fn cli_and_mcp_records_search_and_context_agree_with_the_exhaustive_scan_on_the_segment_route()
 {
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
            // With an archive that the daemon can read, the answers are exact.
            let _archive = sparrow_test_support::add_mounted_archive(&config);
            let _daemon = start(&config, &socket).await;

            let lines: Vec<String> = (0..60)
                .map(|index| match index {
                    41 => "event id-7f3a9c failed".to_owned(),
                    index if index % 4 == 0 => format!("event {index} disk error"),
                    index => format!("event {index} ok"),
                })
                .collect();
            let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
            let connection = sparrow_server::connect(&socket).await.unwrap();
            let mut request = connection.client.ingest_request();
            let mut input = request.get().init_request();
            input.set_request_id("agree-1");
            input.set_source("agree");
            input.set_format(wire::Format::Log);
            input.set_bytes(body.as_bytes());
            let response = request.send().promise.await.unwrap();
            let artifact = super::rpc_ok(response.get().unwrap().get_result().unwrap());
            let store_id = artifact
                .get_store_id()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let sequence = match artifact.get_segment_receipt().unwrap().which().unwrap() {
                wire::optional_segment_receipt::Value(value) => value.unwrap().get_sequence(),
                wire::optional_segment_receipt::Absent(()) => panic!("no segment receipt"),
            };
            let expected = |literal: &str, limit: usize| -> Vec<String> {
                lines
                    .iter()
                    .enumerate()
                    .filter(|(_, line)| line.contains(literal))
                    .take(limit)
                    .map(|(ordinal, _)| format!("segment:{sequence:020}:{ordinal}"))
                    .collect()
            };

            let (mut child, address) = serve(&socket).await;
            let ids = |answer: &Value| -> Vec<String> {
                answer["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["record_id"].as_str().unwrap().to_owned())
                    .collect()
            };

            for (literal, limit, truncated) in [
                ("id-7f3a9c", 100, false),
                ("disk error", 100, false),
                ("disk error", 3, true),
            ] {
                let limit_text = limit.to_string();
                let cli = cli(
                    &socket,
                    &[
                        "records",
                        "--source",
                        "agree",
                        "--text",
                        literal,
                        "--limit",
                        &limit_text,
                    ],
                );
                let mcp = call(
                    address,
                    "records_search",
                    &format!(r#"{{"source":"agree","text":"{literal}","limit":{limit}}}"#),
                )
                .await;
                let want = expected(literal, limit);
                assert_eq!(ids(&cli), want, "{literal} cli");
                assert_eq!(ids(&mcp), want, "{literal} mcp");
                for answer in [&cli, &mcp] {
                    assert_eq!(
                        answer["text"]["ranking"]["analyzer"].as_str(),
                        Some("byte-literal")
                    );
                    assert_eq!(
                        answer["text"]["ranking"]["terms"][0].as_str(),
                        Some(literal)
                    );
                    assert_eq!(
                        answer["receipt"]["execution"].as_str(),
                        Some("complete"),
                        "{literal}"
                    );
                    assert_eq!(
                        answer["receipt"]["certainty"].as_str(),
                        Some("exact"),
                        "{literal}"
                    );
                    assert_eq!(
                        answer["page"]["has_more"].as_bool(),
                        Some(truncated),
                        "{literal}"
                    );
                    assert_eq!(
                        answer["page"]["next_cursor"].is_null(),
                        !truncated,
                        "{literal}"
                    );
                    assert_eq!(
                        answer["qualified_records"].is_null(),
                        truncated,
                        "{literal}"
                    );
                }
                assert_eq!(cli["rows"], mcp["rows"]);
                assert_eq!(cli["qualified_records"], mcp["qualified_records"]);
                assert_eq!(cli["receipt"]["execution"], mcp["receipt"]["execution"]);
            }

            let anchor = format!("segment:{sequence:020}:41");
            let side = |ordinals: std::ops::Range<usize>| -> Vec<String> {
                ordinals
                    .map(|ordinal| format!("segment:{sequence:020}:{ordinal}"))
                    .collect()
            };
            let cli = cli(
                &socket,
                &[
                    "context", &store_id, &anchor, "--before", "2", "--after", "2", "--limit", "5",
                ],
            );
            let mcp = call(
                address,
                "records_context",
                &format!(
                    r#"{{"store_id":"{store_id}","id":"{anchor}","before":2,"after":2,"limit":5}}"#
                ),
            )
            .await;
            for answer in [&cli, &mcp] {
                assert_eq!(
                    answer["anchor"]["record_id"].as_str(),
                    Some(anchor.as_str())
                );
                assert_eq!(ids(&answer["before"]), side(39..41));
                assert_eq!(ids(&answer["after"]), side(42..44));
                assert_eq!(answer["receipt"]["execution"].as_str(), Some("complete"));
            }
            for key in [
                "anchor",
                "before",
                "after",
                "ordering",
                "continuity_unknown",
            ] {
                assert_eq!(cli[key], mcp[key], "{key}");
            }
            child.kill().await.unwrap();
        })
        .await;
}

/// Start the HTTP MCP adapter of the daemon at `socket`, and return it with its address.
async fn serve(socket: &std::path::Path) -> (tokio::process::Child, SocketAddr) {
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .arg(socket)
        .args(["mcp", "--http", "127.0.0.1:0"])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .admitted_spawn()
        .unwrap();
    let mut ready = String::new();
    tokio::time::timeout(
        HANG_GUARD,
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut ready),
    )
    .await
    .expect("the HTTP MCP adapter never named its address")
    .unwrap();
    assert!(
        !ready.is_empty(),
        "the HTTP MCP adapter ended before it named its address"
    );
    let address = ready
        .trim()
        .strip_prefix("http://")
        .and_then(|rest| rest.strip_suffix("/mcp"))
        .unwrap()
        .parse()
        .unwrap();
    (child, address)
}

/// The answer of `tool` with `arguments`, a JSON object, from the adapter at `address`.
async fn call(address: SocketAddr, tool: &str, arguments: &str) -> Value {
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"{tool}","arguments":{arguments}}}}}"#
    );
    let headers = "MCP-Protocol-Version: 2025-11-25\r\n";
    let (status, _, body) = exchange(address, "POST", &address.to_string(), headers, &body).await;
    assert_eq!(status, 200);
    let response = decode(&body);
    assert_eq!(
        response["result"]["isError"].as_bool(),
        Some(false),
        "{response:?}"
    );
    response["result"]["structuredContent"].clone()
}

async fn exchange(
    address: SocketAddr,
    method: &str,
    host: &str,
    extra_headers: &str,
    body: &str,
) -> (u16, String, String) {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let message = format!(
        "{method} /mcp HTTP/1.1\r\nHost: {host}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}\r\n{body}",
        body.len(),
    );
    stream.write_all(message.as_bytes()).await.unwrap();
    let mut response = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        stream.read_to_string(&mut response),
    )
    .await
    .expect("HTTP MCP response timed out")
    .unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, headers.to_ascii_lowercase(), body.to_owned())
}

fn decode(body: &str) -> Value {
    json::read_slice(body.as_bytes(), json::Limits::default()).unwrap()
}

/// Value: a request identifier is found in the records of two producers by its exact value, also
/// when retention has moved the older record to the archive and the newer one arrived after that.
/// Protects: the CLI and the MCP tool give the same rows, page cursor and coverage, a longer
/// identifier that contains the value is no match, a cursor continues from the archived record to
/// the local one, and an archive that is gone is reported as a gap in an incomplete answer, also
/// for the records around one and to a client that knows only the frontier.
#[tokio::test(flavor = "current_thread")]
async fn an_identifier_is_found_across_producers_and_a_moved_segment_by_the_cli_and_mcp() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let archive = sparrow_test_support::add_mounted_archive(&config);
            let payload = dir.path().join("events.jsonl");
            let ingest = |request: &str, source: &str, identifiers: &[&str]| {
                let lines: String = identifiers
                    .iter()
                    .map(|value| {
                        format!(
                            "{{\"fields\":[{{\"name\":\"request_id\",\"value\":\"{value}\"}}]}}\n"
                        )
                    })
                    .collect();
                std::fs::write(&payload, lines).unwrap();
                let file = payload.to_str().unwrap();
                cli(&socket, &["ingest", request, source, "jsonl", file]);
            };

            let daemon = start(&config, &socket).await;
            ingest("one", "gateway", &["req-99", "req-9"]);
            let store = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            drop(daemon);
            let archived = archive.path().join("segments").join(&store);
            let mut moved = Vec::new();
            for entry in std::fs::read_dir(&segments).unwrap() {
                let path = entry.unwrap().path();
                if path
                    .extension()
                    .is_some_and(|kind| kind == "gts" || kind == "receipts")
                {
                    let name = path.file_name().unwrap().to_owned();
                    std::fs::copy(&path, archived.join(&name)).unwrap();
                    std::fs::remove_file(&path).unwrap();
                    moved.push(name.into_string().unwrap());
                }
            }
            assert_eq!(moved.len(), 2, "{moved:?}");

            let _daemon = start(&config, &socket).await;
            ingest("two", "worker", &["req-9", "xreq-9"]);
            let (mut child, address) = serve(&socket).await;
            let wanted = dir.path().join("wanted.json");
            let fields = r#"[{"kind":"string","decoded":"req-9"}]"#;
            std::fs::write(&wanted, fields).unwrap();
            // Both front ends give the same answer, which is returned.
            let find = async |cursor: Option<&str>| {
                let mut args = vec!["records", "--where-file", wanted.to_str().unwrap()];
                args.extend(["--page-size", "1"]);
                args.extend(
                    cursor
                        .map(|cursor| ["--cursor", cursor])
                        .into_iter()
                        .flatten(),
                );
                let answer = cli(&socket, &args);
                let resume = cursor
                    .map(|cursor| format!(r#","cursor":"{cursor}""#))
                    .unwrap_or_default();
                let mcp = call(
                    address,
                    "records_search",
                    &format!(r#"{{"fields":{fields},"page_size":1{resume}}}"#),
                )
                .await;
                for part in ["rows", "archive_coverage"] {
                    assert_eq!(answer[part], mcp[part], "{part}");
                }
                // The page also holds the time of the answer, which differs.
                for part in ["has_more", "next_cursor"] {
                    assert_eq!(answer["page"][part], mcp["page"][part], "{part}");
                }
                let certainty = &answer["receipt"]["certainty"];
                assert_eq!(certainty, &mcp["receipt"]["certainty"]);
                answer
            };
            let sources = |answer: &Value| -> Vec<String> {
                let rows = answer["rows"].as_array().unwrap();
                rows.iter()
                    .map(|row| row["source"].as_str().unwrap().to_owned())
                    .collect()
            };

            let first = find(None).await;
            assert_eq!(sources(&first), ["gateway"], "{first:?}");
            let id = first["rows"][0]["record_id"].as_str().unwrap();
            assert!(id.ends_with(":1"), "{id}");
            assert_eq!(first["page"]["has_more"].as_bool(), Some(true));
            let second = find(first["page"]["next_cursor"].as_str()).await;
            assert_eq!(sources(&second), ["worker"], "{second:?}");
            assert_eq!(second["page"]["has_more"].as_bool(), Some(false));
            for answer in [&first, &second] {
                let coverage = &answer["archive_coverage"];
                assert_eq!(coverage["origin"].as_str(), Some("local+archive"));
                assert!(coverage["gap"].is_null(), "{coverage:?}");
                assert_eq!(answer["receipt"]["certainty"].as_str(), Some("exact"));
            }

            // The records around the local one: both front ends read the earlier ones from the
            // archive, in their place.
            let anchor = second["rows"][0]["record_id"].as_str().unwrap();
            let around = async || {
                let answer = cli(
                    &socket,
                    &[
                        "context", &store, anchor, "--before", "5", "--after", "5", "--limit", "20",
                    ],
                );
                let mcp = call(
                    address,
                    "records_context",
                    &format!(
                        r#"{{"store_id":"{store}","id":"{anchor}","before":5,"after":5,"limit":20}}"#
                    ),
                )
                .await;
                for part in ["before", "after", "archive_coverage"] {
                    assert_eq!(answer[part], mcp[part], "{part}");
                }
                for part in ["certainty", "execution", "execution_status", "stop_reason"] {
                    assert_eq!(answer["receipt"][part], mcp["receipt"][part], "{part}");
                }
                answer
            };
            let whole = around().await;
            assert_eq!(sources(&whole["before"]), ["gateway", "gateway"]);
            assert_eq!(sources(&whole["after"]), ["worker"]);
            assert_eq!(whole["receipt"]["certainty"].as_str(), Some("exact"));
            assert!(whole["receipt"]["stop_reason"].is_null());
            assert_eq!(
                whole["archive_coverage"]["origin"].as_str(),
                Some("local+archive")
            );
            assert!(whole["archive_coverage"]["gap"].is_null());

            std::fs::remove_dir_all(archive.path()).unwrap();
            let cut = around().await;
            assert!(sources(&cut["before"]).is_empty());
            assert_eq!(sources(&cut["after"]), ["worker"]);
            assert_eq!(cut["before"]["frontier"].as_str(), Some("scope_boundary"));
            assert_eq!(cut["receipt"]["certainty"].as_str(), Some("incomplete"));
            assert_eq!(cut["receipt"]["execution_status"].as_str(), Some("partial"));
            assert_eq!(cut["receipt"]["stop_reason"].as_str(), Some("archive_gap"));
            assert!(cut["archive_coverage"]["gap"]["before"].as_str().is_some());
            // What a client that does not know `stop` or `archiveCoverage` reads.
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let mut request = client.capability().records_context_request();
            let mut query = request.get().init_query();
            query.set_before(5);
            query.set_after(5);
            let mut reference = query.reborrow().init_anchor();
            reference.set_store_id(&store);
            reference.set_id(anchor);
            let mut scope = query.init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            scope.set_limit(20);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let response = request.send().promise.await.unwrap();
            let context = super::rpc_ok(response.get().unwrap().get_result().unwrap());
            assert_eq!(
                context.get_before().unwrap().get_frontier().unwrap(),
                wire::ContextFrontier::ScanBudget
            );
            let receipt = context.get_receipt().unwrap();
            assert_eq!(receipt.get_execution().unwrap(), wire::Execution::Limited);
            assert_eq!(
                receipt.get_certainty().unwrap(),
                wire::Certainty::Incomplete
            );

            let partial = find(None).await;
            assert_eq!(sources(&partial), ["worker"], "{partial:?}");
            assert_eq!(partial["receipt"]["certainty"].as_str(), Some("incomplete"));
            let coverage = &partial["archive_coverage"];
            assert_eq!(coverage["origin"].as_str(), Some("local"));
            assert!(coverage["gap"]["before"].as_str().is_some(), "{coverage:?}");

            // A record accepted after the first page is in a new search and not in its next page,
            // and neither front end continues another query from the cursor.
            ingest("three", "late", &["req-9"]);
            let cursor = first["page"]["next_cursor"].as_str().unwrap();
            let next = find(Some(cursor)).await;
            assert_eq!(sources(&next), ["worker"], "{next:?}");
            assert_eq!(next["page"]["has_more"].as_bool(), Some(false));
            assert_eq!(find(None).await["page"]["has_more"].as_bool(), Some(true));
            let fields = r#"[{"kind":"string","decoded":"xreq-9"}]"#;
            std::fs::write(&wanted, fields).unwrap();
            let refusal = cli_failure(
                socket.to_str().unwrap(),
                &["records", "--where-file", wanted.to_str().unwrap(), "--cursor", cursor],
            );
            assert!(refusal.contains("another scope or query"), "{refusal}");
            let body = format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"records_search","arguments":{{"fields":{fields},"cursor":"{cursor}"}}}}}}"#
            );
            let headers = "MCP-Protocol-Version: 2025-11-25\r\n";
            let (_, _, body) =
                exchange(address, "POST", &address.to_string(), headers, &body).await;
            assert_eq!(decode(&body)["result"]["isError"].as_bool(), Some(true), "{body}");
            assert!(body.contains("another scope or query"), "{body}");
            child.kill().await.unwrap();
        })
        .await;
}

/// A clock that reads the time it was last set to.
struct SetClock(std::sync::atomic::AtomicU64);

impl sparrow_core::Clock for SetClock {
    fn now_ms(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Value: when the clock was set back and the archive is gone, the CLI and the MCP tool do not
/// present an answer without a deleted record as whole.
/// Protects: a deleted segment can hold a record that was received after the newest local segment
/// began, and the search and the context of its window name that window as a gap.
#[tokio::test(flavor = "current_thread")]
async fn a_deleted_record_received_after_the_newest_local_segment_began_leaves_a_gap() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let archive = sparrow_test_support::add_mounted_archive(&config);

            let start_ms = sparrow_core::Clock::now_ms(&sparrow_core::SystemClock) - 3_600_000;
            let line = b"{\"fields\":[{\"name\":\"request_id\",\"value\":\"req-9\"}]}\n";
            let mut written = Vec::new();
            // Two records a segment, because each opening of the store starts one. The clock is set
            // back after the first and the second segment.
            for received in [[0, 10], [1, 11], [2, 3]] {
                let clock = std::sync::Arc::new(SetClock((start_ms + received[0]).into()));
                let store = sparrow_core::SegmentStore::open(
                    &segments,
                    sparrow_core::StoreConfig::default(),
                    clock.clone(),
                )
                .unwrap();
                for offset in received {
                    clock
                        .0
                        .store(start_ms + offset, std::sync::atomic::Ordering::SeqCst);
                    let receipt = store
                        .appender()
                        .append(vec![sparrow_core::StoreBatch::new(
                            sparrow_core::SegmentSource::new("gateway").unwrap(),
                            sparrow_core::format::Format::Jsonl,
                            line.to_vec(),
                            vec![line.len()],
                        )])
                        .unwrap();
                    assert_eq!(receipt.received_at_ms, start_ms + offset);
                    written.push((receipt.sequence.unwrap(), receipt.ranges[0].start));
                }
                store.shutdown().unwrap();
            }
            let deleted = written[3].0;
            assert_eq!(written[2].0, deleted);
            assert!(written[1].0 < deleted && deleted < written[4].0);
            assert!(written[5].0.get() < start_ms + 10);
            std::fs::remove_file(segments.join(deleted.file_name())).unwrap();

            // Removed before the daemon starts, so that its archive pass writes nothing there.
            std::fs::remove_dir_all(archive.path()).unwrap();
            let _daemon = start(&config, &socket).await;
            let store = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let (mut child, address) = serve(&socket).await;
            let wanted = dir.path().join("wanted.json");
            let fields = r#"[{"kind":"string","decoded":"req-9"}]"#;
            std::fs::write(&wanted, fields).unwrap();
            let file = wanted.to_str().unwrap();

            // The window holds the last record of the first segment and that of the deleted one.
            let from = sparrow_core::format_instant(start_ms + 10).unwrap();
            let before = sparrow_core::format_instant(start_ms + 12).unwrap();
            let window = ["--received-from", &from, "--received-before", &before];
            let mut args = vec!["records", "--where-file", file];
            args.extend(window);
            let bounds = format!(r#""received_from":"{from}","received_before":"{before}""#);
            let found = [
                cli(&socket, &args),
                call(
                    address,
                    "records_search",
                    &format!(r#"{{"fields":{fields},{bounds}}}"#),
                )
                .await,
            ];
            for answer in &found {
                assert_eq!(answer["rows"].as_array().unwrap().len(), 1, "{answer:?}");
                assert_eq!(answer["receipt"]["certainty"].as_str(), Some("incomplete"));
                let gap = &answer["archive_coverage"]["gap"];
                assert_eq!(gap["from"].as_str(), Some(from.as_str()));
                assert_eq!(gap["before"].as_str(), Some(before.as_str()));
            }

            let anchor = sparrow_core::segment_record_id(written[1].0, written[1].1);
            let mut args = vec!["context", &store, &anchor, "--before", "5", "--after", "5"];
            args.extend(window);
            let around = [
                cli(&socket, &args),
                call(
                    address,
                    "records_context",
                    &format!(
                        r#"{{"store_id":"{store}","id":"{anchor}","before":5,"after":5,{bounds}}}"#
                    ),
                )
                .await,
            ];
            for answer in &around {
                assert!(answer["after"]["rows"].as_array().unwrap().is_empty());
                assert_eq!(answer["receipt"]["certainty"].as_str(), Some("incomplete"));
                assert_eq!(
                    answer["receipt"]["stop_reason"].as_str(),
                    Some("archive_gap")
                );
                let gap = &answer["archive_coverage"]["gap"];
                assert_eq!(gap["before"].as_str(), Some(before.as_str()));
            }

            // Without a window the gap ends at the last receipt time that a store can hold, which
            // both front ends can write.
            let whole = [
                cli(&socket, &["records", "--where-file", file]),
                call(
                    address,
                    "records_search",
                    &format!(r#"{{"fields":{fields}}}"#),
                )
                .await,
            ];
            for answer in &whole {
                assert_eq!(answer["rows"].as_array().unwrap().len(), 4, "{answer:?}");
                assert_eq!(
                    answer["archive_coverage"]["gap"]["before"].as_str(),
                    Some("9999-12-31T23:59:59.999Z")
                );
            }
            child.kill().await.unwrap();
        })
        .await;
}

/// One ingested line of the event-window fixture: the source time the profile reads from it
/// (`None` for a line it cannot read), its record identity and its bytes.
struct FixtureLine {
    time: Option<String>,
    id: String,
    bytes: Vec<u8>,
}

/// A JSON string literal for `text`.
fn json_text(text: &str) -> String {
    let mut out = String::from("\"");
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

/// The CLI and the MCP records search answer a segment-route search over an event window as an
/// exhaustive pass over the ingested lines does. Protects: the half-open event window selects
/// the lines whose source time lies in it, including ties, late lines (received after a later
/// source time), duplicate content, a JSON-escaped literal and a line the profile cannot read
/// (excluded from a window, found without one) with non-UTF-8 bytes. Both front ends return the
/// same record ids in receipt order.
#[tokio::test(flavor = "current_thread")]
async fn cli_and_mcp_records_search_agree_on_event_windows_and_edge_records_on_the_segment_route() {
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
            // The source time profile reads the RFC 3339 `t` member of each JSON line.
            let profile = cli(&socket, &["source-time", "events", "/t", "rfc3339"]);
            assert_eq!(profile["source"].as_str(), Some("events"));

            let stamp = |seconds: u64| {
                format!(
                    "2026-03-01T{:02}:{:02}:{:02}Z",
                    10 + seconds / 3600,
                    (seconds / 60) % 60,
                    seconds % 60
                )
            };
            // Sixty lines, one every 30 seconds; every tenth line repeats the previous instant
            // (a tie) and every seventh line repeats the same text (duplicate content).
            let mut first: Vec<(Option<String>, Vec<u8>)> = Vec::new();
            for index in 0..60_u64 {
                let at = if index % 10 == 9 { index - 1 } else { index };
                let time = stamp(at * 30);
                let message = if index % 7 == 3 {
                    "repeated disk error".to_owned()
                } else if index == 41 {
                    "id-7f3a9c failed".to_owned()
                } else if index % 4 == 0 {
                    format!("event {index} disk error")
                } else {
                    format!("event {index} ok")
                };
                let bytes = format!("{{\"t\":\"{time}\",\"msg\":\"{message}\"}}").into_bytes();
                first.push((Some(time), bytes));
            }
            // A JSON-escaped phrase: the literal is the raw bytes, backslashes included.
            first.push((
                Some("2026-03-01T10:29:00Z".to_owned()),
                br#"{"t":"2026-03-01T10:29:00Z","msg":"say \"disk error\""}"#.to_vec(),
            ));
            // Late lines: their source times lie in the window, and they arrive after the lines
            // above, which carry later source times.
            let late: Vec<(Option<String>, Vec<u8>)> = vec![
                (
                    Some("2026-03-01T10:27:00Z".to_owned()),
                    br#"{"t":"2026-03-01T10:27:00Z","msg":"late disk error"}"#.to_vec(),
                ),
                (
                    Some("2026-03-01T10:27:00Z".to_owned()),
                    br#"{"t":"2026-03-01T10:27:00Z","msg":"late ok"}"#.to_vec(),
                ),
            ];

            // A line the profile cannot read, with non-UTF-8 bytes around the phrase. A log
            // request reads no JSON, so the line has no source time.
            let binary: Vec<(Option<String>, Vec<u8>)> =
                vec![(None, b"\xff\xfe disk error\x80".to_vec())];

            let connection = sparrow_server::connect(&socket).await.unwrap();
            let mut lines = Vec::new();
            let requests = [
                ("edge-1", wire::Format::Jsonl, first),
                ("edge-2", wire::Format::Jsonl, late),
                ("edge-3", wire::Format::Log, binary),
            ];
            for (request_id, format, batch) in requests {
                let body: Vec<u8> = batch
                    .iter()
                    .flat_map(|(_, bytes)| bytes.iter().copied().chain(std::iter::once(b'\n')))
                    .collect();
                let mut request = connection.client.ingest_request();
                let mut input = request.get().init_request();
                input.set_request_id(request_id);
                input.set_source("events");
                input.set_format(format);
                input.set_bytes(&body);
                let response = request.send().promise.await.unwrap();
                let artifact = super::rpc_ok(response.get().unwrap().get_result().unwrap());
                let receipt = match artifact.get_segment_receipt().unwrap().which().unwrap() {
                    wire::optional_segment_receipt::Value(value) => value.unwrap(),
                    wire::optional_segment_receipt::Absent(()) => panic!("no segment receipt"),
                };
                for (index, (time, bytes)) in batch.into_iter().enumerate() {
                    lines.push(FixtureLine {
                        time,
                        id: format!(
                            "segment:{:020}:{}",
                            receipt.get_sequence(),
                            receipt.get_first_ordinal() + index as u64
                        ),
                        bytes,
                    });
                }
            }
            drop(connection);

            let (mut child, address) = serve(&socket).await;

            let windows: [Option<(&str, &str)>; 2] =
                [None, Some(("2026-03-01T10:25:00Z", "2026-03-01T10:35:00Z"))];
            let literals = [
                "disk error",
                "repeated disk error",
                r#"\"disk error\""#,
                "id-7f3a9c",
            ];
            for literal in literals {
                for window in windows {
                    let want: Vec<&str> = lines
                        .iter()
                        .filter(|line| {
                            let found = line
                                .bytes
                                .windows(literal.len())
                                .any(|bytes| bytes == literal.as_bytes());
                            let in_window = window.is_none_or(|(from, before)| {
                                line.time
                                    .as_deref()
                                    .is_some_and(|time| from <= time && time < before)
                            });
                            found && in_window
                        })
                        .map(|line| line.id.as_str())
                        .collect();

                    let mut cli_args = vec![
                        "records", "--source", "events", "--text", literal, "--limit", "100",
                    ];
                    if let Some((from, before)) = window {
                        cli_args.extend(["--event-from", from, "--event-before", before]);
                    }
                    let cli_answer = cli(&socket, &cli_args);

                    let mut arguments = format!(
                        r#""source":"events","text":{},"limit":100"#,
                        json_text(literal)
                    );
                    if let Some((from, before)) = window {
                        arguments.push_str(&format!(
                            r#","event_from":"{from}","event_before":"{before}""#
                        ));
                    }
                    let mcp_answer =
                        call(address, "records_search", &format!("{{{arguments}}}")).await;

                    let ids = |answer: &Value| -> Vec<String> {
                        answer["rows"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|row| row["record_id"].as_str().unwrap().to_owned())
                            .collect()
                    };
                    assert_eq!(ids(&cli_answer), want, "{literal} {window:?} cli");
                    assert_eq!(ids(&mcp_answer), want, "{literal} {window:?} mcp");
                }
            }
            child.kill().await.unwrap();
        })
        .await;
}

/// The CLI and the MCP records search, records context and source listing name a closed segment
/// that lost records, and answer with what the others and its surviving pages hold. Protects: a
/// damaged store never reads as a complete answer in any front end.
#[tokio::test(flavor = "current_thread")]
async fn cli_and_mcp_name_a_damaged_segment_and_keep_the_healthy_records() {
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
            let _archive = sparrow_test_support::add_mounted_archive(&config);

            // Two closed segments, the first of two pages of which the second is then cut.
            let mut written = Vec::new();
            for lines in [["event a0", "event a1"].as_slice(), &["event b0"]] {
                let store = sparrow_core::SegmentStore::open(
                    &segments,
                    Default::default(),
                    std::sync::Arc::new(sparrow_core::SystemClock),
                )
                .unwrap();
                let mut lengths = Vec::new();
                let mut sequence = None;
                for line in lines {
                    let body = format!("{line}\n").into_bytes();
                    let end = body.len();
                    let receipt = store
                        .appender()
                        .append(vec![sparrow_core::StoreBatch::new(
                            sparrow_core::SegmentSource::new("damage").unwrap(),
                            sparrow_core::format::Format::Log,
                            body,
                            vec![end],
                        )])
                        .unwrap();
                    let held = receipt.sequence.unwrap();
                    let path = segments.join(held.file_name());
                    lengths.push(std::fs::metadata(path).unwrap().len());
                    sequence = Some(held);
                }
                store.shutdown().unwrap();
                written.push((sequence.unwrap(), lengths[0]));
            }
            let (damaged, first_page) = written[0];
            let (healthy, _) = written[1];
            std::fs::OpenOptions::new()
                .write(true)
                .open(segments.join(damaged.file_name()))
                .unwrap()
                .set_len(first_page + 5)
                .unwrap();

            // The damaged segment is not the newest, so the daemon opens on it as it is.
            let _daemon = start(&config, &socket).await;
            let (mut child, address) = serve(&socket).await;
            let id = |sequence: sparrow_core::SegmentSequence| {
                format!("segment:{:020}:0", sequence.get())
            };
            let named = |names: &Value| -> Vec<String> {
                names
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| name.as_str().unwrap().to_owned())
                    .collect()
            };

            for answer in [
                cli(&socket, &["records", "--text", "event"]),
                call(address, "records_search", r#"{"text":"event"}"#).await,
            ] {
                let rows: Vec<_> = answer["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["record_id"].as_str().unwrap().to_owned())
                    .collect();
                assert_eq!(rows, [id(damaged), id(healthy)]);
                assert_eq!(answer["receipt"]["certainty"].as_str(), Some("incomplete"));
                assert_eq!(
                    named(&answer["archive_coverage"]["damaged"]),
                    [damaged.file_name()]
                );
                assert!(!answer["archive_coverage"]["gap"].is_null());
            }

            let store_id = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let anchor = id(healthy);
            let context = [
                cli(
                    &socket,
                    &[
                        "context", &store_id, &anchor, "--before", "3", "--after", "0",
                        "--limit", "5",
                    ],
                ),
                call(
                    address,
                    "records_context",
                    &format!(
                        r#"{{"store_id":"{store_id}","id":"{anchor}","before":3,"after":0,"limit":5}}"#
                    ),
                )
                .await,
            ];
            for answer in context {
                assert_eq!(
                    answer["before"]["rows"][0]["record_id"].as_str(),
                    Some(id(damaged).as_str())
                );
                assert_eq!(answer["receipt"]["certainty"].as_str(), Some("incomplete"));
                assert_eq!(
                    answer["receipt"]["stop_reason"].as_str(),
                    Some("segment_damage")
                );
                assert_eq!(
                    named(&answer["archive_coverage"]["damaged"]),
                    [damaged.file_name()]
                );
            }

            let (from, before) = ("2020-01-01T00:00:00Z", "2100-01-01T00:00:00Z");
            let interval = ["--received-from", from, "--received-before", before];
            for (answer, bounded) in [
                (cli(&socket, &["sources", &store_id]), false),
                (
                    call(
                        address,
                        "sources_list",
                        &format!(r#"{{"store_id":"{store_id}"}}"#),
                    )
                    .await,
                    false,
                ),
                (
                    cli(&socket, &[&["sources", &store_id], &interval[..]].concat()),
                    true,
                ),
            ] {
                assert_eq!(named(&answer["damaged"]), [damaged.file_name()]);
                assert_eq!(answer["damaged_total"].as_str(), Some("1"));
                assert_eq!(answer["answer_certainty"].as_str(), Some("incomplete"));
                assert_eq!(answer["execution_status"].as_str(), Some("partial"));
                assert_eq!(answer["coverage"]["catalog_complete"].as_bool(), Some(false));
                // The short segment was read, so an interval does not list it as inaccessible.
                assert_eq!(answer["gaps"].is_null(), !bounded, "{answer}");
                if bounded {
                    assert_eq!(answer["gaps"]["inaccessible_total"].as_str(), Some("0"));
                }
                assert_eq!(answer["rows"][0]["retained_records"].as_str(), Some("2"));
            }
            child.kill().await.unwrap();
        })
        .await;
}

/// Value: a restarted daemon does not present an answer without a lost segment as whole, also before
/// its archive worker has finished a cycle.
/// Protects: a segment that only the roll-set catalogue lists, removed while the daemon was stopped,
/// is named by a search and by a source listing of a receipt interval.
#[tokio::test(flavor = "current_thread")]
async fn a_catalogued_segment_removed_while_stopped_is_named_before_any_catalogue_pass() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let archive = sparrow_test_support::add_mounted_archive(&config);

            let first = start(&config, &socket).await;
            let store_id = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            drop(first);

            let open = || {
                sparrow_core::SegmentStore::open(
                    &segments,
                    Default::default(),
                    std::sync::Arc::new(sparrow_core::SystemClock),
                )
                .unwrap()
            };
            let written = ["event a\n", "event b\n"].map(|line| {
                let store = open();
                let receipt = store
                    .appender()
                    .append(vec![sparrow_core::StoreBatch::new(
                        sparrow_core::SegmentSource::new("restart").unwrap(),
                        sparrow_core::format::Format::Log,
                        line.as_bytes().to_vec(),
                        vec![line.len()],
                    )])
                    .unwrap();
                store.shutdown().unwrap();
                receipt.sequence.unwrap()
            });
            let [lost, healthy] = written;
            let store = open();
            store
                .keep_catalogue(data.join(sparrow_server::segment_archive::CATALOGUE))
                .unwrap();
            assert_eq!(store.catalogue_pass().unwrap().added, 2);
            store.shutdown().unwrap();
            std::fs::remove_file(segments.join(lost.file_name())).unwrap();

            // A FIFO where the archive worker writes its first copy holds the worker in its archive
            // pass, so it never reaches a catalogue pass.
            let archived = archive.path().join("segments").join(&store_id);
            std::fs::create_dir_all(&archived).unwrap();
            rustix::fs::mknodat(
                rustix::fs::CWD,
                archived.join(format!("{}.partial", healthy.file_name())),
                rustix::fs::FileType::Fifo,
                rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
                0,
            )
            .unwrap();

            let _daemon = start(&config, &socket).await;
            let found = cli(&socket, &["records", "--text", "event"]);
            let (from, before) = ("2020-01-01T00:00:00Z", "2100-01-01T00:00:00Z");
            let interval = ["--received-from", from, "--received-before", before];
            let listed = cli(&socket, &[&["sources", &store_id], &interval[..]].concat());
            for (answer, named) in [
                (&found, &found["archive_coverage"]["damaged"]),
                (&listed, &listed["gaps"]["inaccessible"]),
            ] {
                let named: Vec<_> = named
                    .as_array()
                    .unwrap_or_else(|| panic!("no segment is named: {answer:?}"))
                    .iter()
                    .filter_map(Value::as_str)
                    .collect();
                assert_eq!(named, [lost.file_name()], "{answer:?}");
            }
            assert_eq!(found["receipt"]["certainty"].as_str(), Some("incomplete"));
            assert_eq!(listed["answer_certainty"].as_str(), Some("incomplete"));
        })
        .await;
}

/// INVARIANT: on a segment store the retention account reports the records, the least receipt time
/// and the payload bytes that the record listing shows, through the CLI and the MCP. A store that
/// holds no record has an account of zero.
#[tokio::test(flavor = "current_thread")]
async fn the_retention_account_of_a_segment_store_agrees_with_its_record_listing() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let _archive = sparrow_test_support::add_mounted_archive(&config);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store_id = client.discovery().store_id.clone();
            let account = || cli(&socket, &["retention-metrics", &store_id]);

            let empty = account();
            assert_eq!(empty["live_records"].as_str(), Some("0"));
            assert_eq!(empty["live_payload_bytes"].as_str(), Some("0"));
            assert!(empty["oldest_received_at"].is_null(), "{empty:?}");
            assert_eq!(empty["retained_window_ms"].as_str(), Some("0"));

            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let arguments = json::Object::new().with("store_id", store_id.as_str());
            let served = mcp.tool(2, "retention_metrics", arguments.into()).await;
            assert_eq!(served["isError"].as_bool(), Some(false), "{served:?}");
            for field in ["live_records", "live_payload_bytes", "retained_window_ms"] {
                assert_eq!(served["structuredContent"][field], empty[field], "{field}");
            }
            assert!(served["structuredContent"]["oldest_received_at"].is_null());

            // The last record is longer than one 64 KiB payload chunk.
            let long = format!("{}\n", "x".repeat(70_000));
            let bodies = ["alpha\nbeta\n", "gamma\n", long.as_str()];
            for (index, body) in bodies.iter().enumerate() {
                client
                    .ingest(
                        &format!("account-{index}"),
                        &format!("account-{}", index % 2),
                        wire::Format::Log,
                        body.as_bytes(),
                    )
                    .await
                    .unwrap();
            }

            let held = account();
            let listed = cli(&socket, &["records"]);
            let rows = listed["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 4);
            assert_eq!(held["live_records"], listed["qualified_records"]);
            assert_eq!(held["oldest_received_at"], rows[0]["received_at"]);
            let bytes: usize = bodies.iter().map(|body| body.len()).sum();
            for field in ["owned_payload_bytes", "live_payload_bytes"] {
                assert_eq!(held[field].as_str(), Some(bytes.to_string().as_str()));
            }
            // One chunk for each short record and two for the long one.
            assert_eq!(held["payload_chunks"].as_str(), Some("5"));

            let arguments = json::Object::new().with("store_id", store_id.as_str());
            let served = mcp.tool(3, "retention_metrics", arguments.into()).await;
            assert_eq!(served["isError"].as_bool(), Some(false), "{served:?}");
            for field in ["live_records", "oldest_received_at", "live_payload_bytes"] {
                assert_eq!(served["structuredContent"][field], held[field], "{field}");
            }
        })
        .await;
}

/// A segment store that exceeds an admission of the retention account is refused with
/// `RESOURCE_LIMIT`, and the message names the store kind and the limit.
#[tokio::test(flavor = "current_thread")]
async fn a_segment_store_over_a_retention_limit_is_refused_by_name() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store_id = client.discovery().store_id.clone();
            client
                .ingest(
                    "limits",
                    "limits",
                    wire::Format::Log,
                    b"alpha\nbeta\ngamma\n",
                )
                .await
                .unwrap();
            let endpoint = socket.to_str().unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let failure = cli_failure(
                endpoint,
                &["retention-metrics", &store_id, "--max-visits", "1"],
            );
            let arguments = json::Object::new()
                .with("store_id", store_id.as_str())
                .with("max_visits", 1_u32);
            let served = mcp.tool(2, "retention_metrics", arguments.into()).await;
            assert_eq!(served["isError"].as_bool(), Some(true), "{served:?}");
            let error = &served["structuredContent"]["error"];
            assert_eq!(error["code"].as_str(), Some("RESOURCE_LIMIT"), "{served:?}");
            let message = error["message"].as_str().expect("a message");
            for part in ["segment store", "max_visits"] {
                assert!(message.contains(part), "{part}: {message}");
                assert!(failure.contains(part), "{part}: {failure}");
            }
            assert!(failure.contains("RESOURCE_LIMIT"), "{failure}");
            // The exact limit is one visit for the store and one for its segment. The account holds
            // more records than visits, and more payload than the verification limit, which segment
            // records do not use.
            let limits = ["--payload-bytes", "1", "--max-visits", "2"];
            let held = cli(
                &socket,
                &[&["retention-metrics", &store_id], &limits[..]].concat(),
            );
            assert_eq!(held["live_records"].as_str(), Some("3"));
            assert_eq!(held["live_payload_bytes"].as_str(), Some("17"));
            assert_eq!(held["visits"].as_str(), Some("2"));
        })
        .await;
}
