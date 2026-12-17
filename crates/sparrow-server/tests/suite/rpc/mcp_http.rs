// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Loopback HTTP MCP acceptance against a scratch daemon.

use super::{Duration, ProcessOutput, ProcessStart, Stdio, cli, start, wire, write_server_config};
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

            let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args(["mcp", "--http", "127.0.0.1:0"])
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .admitted_spawn()
                .unwrap();
            let mut ready = String::new();
            tokio::time::timeout(
                Duration::from_secs(10),
                BufReader::new(child.stdout.take().unwrap()).read_line(&mut ready),
            )
            .await
            .expect("HTTP MCP startup timed out")
            .unwrap();
            let address: SocketAddr = ready.trim().strip_prefix("http://").unwrap()
                .strip_suffix("/mcp").unwrap().parse().unwrap();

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
            let store_id = artifact.get_store_id().unwrap().to_str().unwrap().to_owned();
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

            let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args(["mcp", "--http", "127.0.0.1:0"])
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .admitted_spawn()
                .unwrap();
            let mut ready = String::new();
            tokio::time::timeout(
                Duration::from_secs(10),
                BufReader::new(child.stdout.take().unwrap()).read_line(&mut ready),
            )
            .await
            .expect("HTTP MCP startup timed out")
            .unwrap();
            let address: SocketAddr = ready.trim().strip_prefix("http://").unwrap()
                .strip_suffix("/mcp").unwrap().parse().unwrap();
            let host = address.to_string();
            let call = |tool: &'static str, arguments: String| {
                let host = host.clone();
                async move {
                    let body = format!(
                        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"{tool}","arguments":{arguments}}}}}"#
                    );
                    let (status, _, body) = exchange(address, "POST", &host, "MCP-Protocol-Version: 2025-11-25\r\n", &body).await;
                    assert_eq!(status, 200);
                    let response = decode(&body);
                    assert_eq!(response["result"]["isError"].as_bool(), Some(false), "{response:?}");
                    response["result"]["structuredContent"].clone()
                }
            };
            let ids = |answer: &Value| -> Vec<String> {
                answer["rows"].as_array().unwrap().iter()
                    .map(|row| row["record_id"].as_str().unwrap().to_owned())
                    .collect()
            };

            for (literal, limit, truncated) in [("id-7f3a9c", 100, false), ("disk error", 100, false), ("disk error", 3, true)] {
                let limit_text = limit.to_string();
                let cli = cli(
                    &socket,
                    &["records", "--source", "agree", "--text", literal, "--limit", &limit_text],
                );
                let mcp = call("records_search", format!(
                    r#"{{"source":"agree","text":"{literal}","limit":{limit}}}"#
                ))
                .await;
                let want = expected(literal, limit);
                assert_eq!(ids(&cli), want, "{literal} cli");
                assert_eq!(ids(&mcp), want, "{literal} mcp");
                for answer in [&cli, &mcp] {
                    assert_eq!(answer["text"]["ranking"]["analyzer"].as_str(), Some("byte-literal"));
                    assert_eq!(answer["text"]["ranking"]["terms"][0].as_str(), Some(literal));
                    let (execution, certainty) = if truncated { ("limited", "incomplete") } else { ("complete", "exact") };
                    assert_eq!(answer["receipt"]["execution"].as_str(), Some(execution), "{literal}");
                    assert_eq!(answer["receipt"]["certainty"].as_str(), Some(certainty), "{literal}");
                    assert_eq!(answer["qualified_records"].is_null(), truncated, "{literal}");
                }
                assert_eq!(cli["rows"], mcp["rows"]);
                assert_eq!(cli["qualified_records"], mcp["qualified_records"]);
                assert_eq!(cli["receipt"]["execution"], mcp["receipt"]["execution"]);
            }

            let anchor = format!("segment:{sequence:020}:41");
            let side = |ordinals: std::ops::Range<usize>| -> Vec<String> {
                ordinals.map(|ordinal| format!("segment:{sequence:020}:{ordinal}")).collect()
            };
            let cli = cli(&socket, &["context", &store_id, &anchor, "--before", "2", "--after", "2", "--limit", "5"]);
            let mcp = call(
                "records_context",
                format!(r#"{{"store_id":"{store_id}","id":"{anchor}","before":2,"after":2,"limit":5}}"#),
            )
            .await;
            for answer in [&cli, &mcp] {
                assert_eq!(answer["anchor"]["record_id"].as_str(), Some(anchor.as_str()));
                assert_eq!(ids(&answer["before"]), side(39..41));
                assert_eq!(ids(&answer["after"]), side(42..44));
                assert_eq!(answer["receipt"]["execution"].as_str(), Some("complete"));
            }
            for key in ["anchor", "before", "after", "ordering", "continuity_unknown"] {
                assert_eq!(cli[key], mcp[key], "{key}");
            }
            child.kill().await.unwrap();
        })
        .await;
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
