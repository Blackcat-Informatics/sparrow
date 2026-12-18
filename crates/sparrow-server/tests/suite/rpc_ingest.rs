// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Ingest paths: the ingest socket, syslog listeners, staged imports and admission.

#[path = "common.rs"]
#[allow(dead_code)]
mod common;

use common::*;

#[tokio::test(flavor = "current_thread")]
async fn pipelined_calls_on_a_refused_session_reach_no_service() {
    use capnp::capability::FromClientHook;

    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            let local = sparrow_client::Client::connect(&socket).await.unwrap();
            let receipt = local
                .ingest(
                    "pipeline-evidence",
                    "fixture",
                    wire::Format::Log,
                    b"evidence\n",
                )
                .await
                .unwrap();
            let secret =
                sparrow_client::TcpSecret::read(&config.with_file_name("tcp.secret")).unwrap();

            for accepted in [false, true] {
                let client = sparrow_client::Client::connect_producer(
                    &sparrow_client::Endpoint::Tcp(address),
                )
                .await
                .unwrap();
                let challenge = client
                    .capability()
                    .auth_challenge_request()
                    .send()
                    .promise
                    .await
                    .unwrap();
                let nonce = rpc_ok(challenge.get().unwrap().get_result().unwrap())
                    .get_nonce()
                    .unwrap()
                    .try_into()
                    .unwrap();
                let mut response = secret.respond(&receipt.store_id, &nonce);
                if !accepted {
                    response[0] ^= 1;
                }
                let mut authenticate = client.capability().authenticate_request();
                authenticate.get().set_response(&response);

                // The generated pipeline omits union getters. Follow the pointer slots
                // for AuthenticateResults.result, Result.ok and TcpSession.session.
                let authenticate = authenticate.hook.send();
                let promised = wire::sparrow::Client::new(
                    authenticate
                        .pipeline
                        .get_pointer_field(0)
                        .get_pointer_field(0)
                        .get_pointer_field(0)
                        .as_cap(),
                );
                let status = promised.status_request().send().promise;
                let mut records = promised.records_search_request();
                let mut scope = records.get().init_query().init_scope();
                scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                scope.init_received_before().set_unix_millis(u64::MAX);
                let records = records.send().promise;

                let auth = authenticate.promise.await.unwrap();
                let auth = auth
                    .get()
                    .unwrap()
                    .get_as::<wire::sparrow::authenticate_results::Reader<'_>>()
                    .unwrap()
                    .get_result()
                    .unwrap();
                if accepted {
                    rpc_ok(auth).get_session().unwrap();
                    let status = status.await.unwrap();
                    let status = rpc_ok(status.get().unwrap().get_result().unwrap());
                    assert_eq!(
                        status.get_store_id().unwrap().to_str().unwrap(),
                        receipt.store_id
                    );
                    let records = records.await.unwrap();
                    let rows = rpc_ok(records.get().unwrap().get_result().unwrap())
                        .get_rows()
                        .unwrap();
                    assert_eq!(rows.len(), 1);
                    assert_eq!(
                        rows.get(0).get_artifact_id().unwrap().to_str().unwrap(),
                        receipt.id
                    );
                } else {
                    assert_eq!(rpc_error_code(auth), "UNAUTHENTICATED");
                    assert!(status.await.is_err(), "refused session answered status");
                    assert!(
                        records.await.is_err(),
                        "refused session answered a record query"
                    );
                }
            }
        })
        .await;
}

/// INVARIANT: evidence accepted on the ingest socket carries the caller's kernel-reported
/// uid, gid and pid in its typed intake, its CLI rendering and its metadata graphs, and
/// the socket inherits the configured group with mode 0660. The first write durably fences
/// older writers before any other intake operation can change the store format.
#[tokio::test(flavor = "current_thread")]
async fn ingest_socket_records_peer_credentials_in_provenance() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (ingest, gid) = configure_ingest_socket(dir.path(), &config, 4);
            let daemon = start_with_ingest(&config, &socket, &ingest).await;
            let metadata = std::fs::metadata(&ingest).unwrap();
            assert_eq!((metadata.gid(), metadata.permissions().mode() & 0o7777), (gid, 0o660));

            let producer = sparrow_client::Client::connect(&ingest).await.unwrap();
            let artifact = producer
                .ingest("peer-ingest", "peer.ingest", wire::Format::Log, b"from a peer\n")
                .await
                .unwrap();
            let status = cli(&socket, &["status"]);
            let writer_format = status["store_format"].as_str().unwrap();
            let format_number: u32 = writer_format
                .strip_prefix("sparrow.store/")
                .unwrap()
                .parse()
                .unwrap();
            // The archiving intake family with the per-owner payload summary.
            assert!(
                (616..=626).contains(&format_number),
                "first ingest-socket write left the store at {writer_format}"
            );
            let mut event = delivery_event("from a peer");
            event.sequence = 1;
            let events = producer
                .events(&sparrow_client::EventBatch {
                    request_id: "peer-events".into(),
                    source: "peer.events".into(),
                    client_instance: [5; 16],
                    events: vec![event],
                })
                .await
                .unwrap();
            let unidentified = sparrow_client::Client::connect(&socket)
                .await
                .unwrap()
                .ingest("private-ingest", "private", wire::Format::Log, b"owner\n")
                .await
                .unwrap();
            let expected = (
                rustix::process::geteuid().as_raw(),
                rustix::process::getegid().as_raw(),
                std::process::id(),
            );
            let store = artifact.store_id.clone();
            let private = connect(&socket).await.unwrap();
            let typed = |id: String| {
                let mut request = private.client.record_get_request();
                let mut reference = request.get().init_record();
                reference.set_store_id(&store);
                reference.set_id(&id);
                async move {
                    let response = request.send().promise.await.unwrap();
                    let record = rpc_ok(response.get().unwrap().get_result().unwrap());
                    match record.get_intake().unwrap().which().unwrap() {
                        wire::optional_intake::Absent(()) => None,
                        wire::optional_intake::Value(intake) => {
                            let intake = intake.unwrap();
                            assert_eq!(
                                intake.get_endpoint().unwrap(),
                                wire::IntakeEndpoint::IngestSocket
                            );
                            Some((intake.get_uid(), intake.get_gid(), intake.get_pid()))
                        }
                    }
                }
            };
            assert_eq!(typed(unidentified.record_ids[0].clone()).await, None);
            let (uid, gid, pid) = (
                expected.0.to_string(),
                expected.1.to_string(),
                expected.2.to_string(),
            );
            for (index, receipt) in [&artifact, &events].into_iter().enumerate() {
                let record = receipt.record_ids[0].clone();
                assert_eq!(typed(record.clone()).await, Some(expected));
                let context = cli(
                    &socket,
                    &["context", &store, &record, "--before", "0", "--after", "0"],
                );
                let intake = &context["anchor"]["intake"];
                assert_eq!(intake["endpoint"].as_str(), Some("ingest-socket"));
                assert_eq!(
                    [&intake["uid"], &intake["gid"], &intake["pid"]].map(|value| value.as_str()),
                    [Some(uid.as_str()), Some(gid.as_str()), Some(pid.as_str())]
                );
                // Selecting the artifact expands to its record: the artifact graph and the
                // record's metadata graph each carry the caller, once.
                let request = purrdf_lex::json::Object::new()
                    .with("store_id", store.clone())
                    .with(
                        "scope",
                        purrdf_lex::json::Object::new()
                            .with("kind", "selection")
                            .with("store_id", store.clone())
                            .with("artifact_ids", vec![receipt.id.clone()]),
                    )
                    .with(
                        "layers",
                        purrdf_lex::json::Object::new()
                            .with("metadata", true)
                            .with("diagnostic", false)
                            .with("content", false),
                    )
                    .with(
                        "query",
                        "PREFIX sp: <urn:sparrow:vocab:> SELECT ?e ?endpoint ?uid ?gid ?pid WHERE { ?e sp:intakeEndpoint ?endpoint ; sp:peerUid ?uid ; sp:peerGid ?gid ; sp:peerPid ?pid }",
                    );
                let path = dir.path().join(format!("peer-{index}.json"));
                std::fs::write(&path, purrdf_lex::json::write_compact(&request.into())).unwrap();
                let result = cli(&socket, &["sparql", path.to_str().unwrap()]);
                let rows = result["rows"]["native_result"]["results"]["bindings"]
                    .as_array()
                    .unwrap();
                let mut subjects: Vec<_> = rows
                    .iter()
                    .map(|row| row["e"]["value"].as_str().unwrap().to_owned())
                    .collect();
                subjects.sort();
                let mut expected_subjects =
                    vec![format!("urn:sparrow:{}", receipt.id), format!("urn:sparrow:{record}")];
                expected_subjects.sort();
                assert_eq!(subjects, expected_subjects, "{result:?}");
                for row in rows {
                    assert_eq!(row["endpoint"]["value"].as_str(), Some("ingest-socket"));
                    for (name, value) in [("uid", &uid), ("gid", &gid), ("pid", &pid)] {
                        assert_eq!(row[name]["value"].as_str(), Some(value.as_str()));
                        assert_eq!(
                            row[name]["datatype"].as_str(),
                            Some("http://www.w3.org/2001/XMLSchema#nonNegativeInteger")
                        );
                    }
                }
            }
            drop(daemon);
        })
        .await;
}

/// INVARIANT: the ingest socket admits producer operations only. Reads and administration,
/// including claim retirement, return PERMISSION_DENIED, and it offers no CHAP session (UNSUPPORTED).
#[tokio::test(flavor = "current_thread")]
async fn ingest_socket_refuses_reads_and_administration() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (ingest, _) = configure_ingest_socket(dir.path(), &config, 4);
            let daemon = start_with_ingest(&config, &socket, &ingest).await;
            let producer = sparrow_client::Client::connect(&ingest).await.unwrap();
            let gate = producer.capability();
            let status = gate.status_request().send().promise.await.unwrap();
            let search = gate.records_search_request().send().promise.await.unwrap();
            let pin = gate.pin_request().send().promise.await.unwrap();
            let put = gate.watch_put_request().send().promise.await.unwrap();
            let read = gate.bytes_read_request().send().promise.await.unwrap();
            let retire = gate
                .watch_claim_retire_request()
                .send()
                .promise
                .await
                .unwrap();
            for code in [
                rpc_error_code(status.get().unwrap().get_result().unwrap()),
                rpc_error_code(search.get().unwrap().get_result().unwrap()),
                rpc_error_code(pin.get().unwrap().get_result().unwrap()),
                rpc_error_code(put.get().unwrap().get_result().unwrap()),
                rpc_error_code(read.get().unwrap().get_result().unwrap()),
                rpc_error_code(retire.get().unwrap().get_result().unwrap()),
            ] {
                assert_eq!(code, "PERMISSION_DENIED");
            }
            let mut authenticate = gate.authenticate_request();
            authenticate.get().set_response(&[0; 32]);
            let authenticate = authenticate.send().promise.await.unwrap();
            assert_eq!(
                rpc_error_code(authenticate.get().unwrap().get_result().unwrap()),
                "UNSUPPORTED"
            );
            assert_eq!(
                sparrow_access::run_cli(&producer, &["status".into()])
                    .await
                    .unwrap_err()
                    .code,
                "PERMISSION_DENIED"
            );
            drop(daemon);
        })
        .await;
}

/// INVARIANT (#246): ingest connections have their own ceiling, and a producer over it is not
/// reset: it connects, waits in the kernel backlog and is served when a slot frees, while a
/// private-socket CLI connection is served at once. The wait is counted in status.
#[tokio::test(flavor = "current_thread")]
async fn an_ingest_peer_over_the_ceiling_waits_and_is_served_when_a_slot_frees() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (ingest, gid) = configure_ingest_socket(dir.path(), &config, 1);
            let daemon = start_with_ingest(&config, &socket, &ingest).await;
            let held = sparrow_client::Client::connect(&ingest).await.unwrap();
            let over = tokio::task::spawn_local({
                let ingest = ingest.clone();
                async move { sparrow_client::Client::connect(&ingest).await }
            });
            tokio::task::yield_now().await;
            let status = cli(&socket, &["status"]);
            let reported = &status["ingest_socket"];
            assert_eq!(reported["path"].as_str(), ingest.to_str());
            assert_eq!(reported["gid"].as_u64(), Some(u64::from(gid)));
            assert_eq!(reported["max_connections"].as_u64(), Some(1));
            assert_eq!(reported["active_connections"].as_u64(), Some(1));
            assert_eq!(reported["refused_connections"].as_str(), Some("0"));
            assert_eq!(reported["ceiling_wait"]["waits"].as_str(), Some("1"));
            assert_eq!(reported["ceiling_wait"]["waiting"].as_u64(), Some(1));
            assert!(!over.is_finished(), "an over-ceiling peer was not held");
            drop(held);
            let served = over.await.unwrap().expect("the waiting peer was reset");
            assert_eq!(
                served.discovery().store_id,
                status["store_id"].as_str().unwrap()
            );
            drop(served);
            drop(daemon);
        })
        .await;
}

/// INVARIANT (#246): a seventeenth concurrent import waits for a journal slot instead of being
/// refused at once, and is served when a reclamation pass frees one (a cancelled import frees
/// its slot only when reclaimed); the wait is counted in status.
#[tokio::test(flavor = "current_thread")]
async fn a_seventeenth_import_waits_for_a_slot_and_begins_when_one_is_reclaimed() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let daemon = start(&config, &socket).await;
            let connection = connect(&socket).await.unwrap();
            let client = connection.client.clone();
            let mut ids = Vec::new();
            for index in 0..16 {
                ids.push(
                    begin_import(&client, &format!("slot-{index}"), "numbered")
                        .await
                        .unwrap(),
                );
            }
            let seventeenth = tokio::task::spawn_local({
                let client = client.clone();
                async move { begin_import(&client, "slot-16", "numbered").await }
            });
            status_until(&client, |admission| {
                let waiting = admission.get_import_slot_wait().unwrap();
                (waiting.get_waits(), waiting.get_waiting()) == (1, 1)
            })
            .await;
            assert!(
                !seventeenth.is_finished(),
                "the seventeenth import was refused instead of waiting"
            );
            let response = client.status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let store = status.get_store_id().unwrap().to_str().unwrap().to_owned();
            let mut request = client.import_cancel_request();
            upload_ref(request.get().init_import(), &store, &ids[0]);
            request.send().promise.await.unwrap();
            assert!(seventeenth.await.unwrap().is_ok());
            drop(connection);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn expanded_import_journals_reserve_private_admission_at_anonymous_capacity() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str("\nmax_import_journals = 20\n");
            std::fs::write(&config, text).unwrap();
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let _daemon = start(&config, &socket).await;
            let public =
                sparrow_client::Client::connect_producer(&sparrow_client::Endpoint::Tcp(address))
                    .await
                    .unwrap();
            let private = sparrow_client::Client::connect(&socket).await.unwrap();
            let limits = sparrow_client::ImportJournalLimits {
                total: 20,
                anonymous_threshold: 16,
            };
            assert_eq!(public.discovery().import_journal_limits, Some(limits));

            let occupancy = || async {
                let reply = private
                    .capability()
                    .status_request()
                    .send()
                    .promise
                    .await
                    .unwrap();
                let status = rpc_ok(reply.get().unwrap().get_result().unwrap());
                let journals = status.get_import_journals().unwrap();
                assert_eq!(
                    sparrow_client::ImportJournalLimits::from(journals.get_limits().unwrap()),
                    limits
                );
                journals.get_active()
            };
            let mut first = String::new();
            for index in 0..limits.anonymous_threshold {
                let id = begin_import(public.capability(), &format!("anonymous-{index}"), "public")
                    .await
                    .unwrap();
                if index == 0 {
                    first = id;
                }
            }
            assert_eq!(occupancy().await, 16);
            let over_public = tokio::task::spawn_local({
                let capability = public.capability().clone();
                async move { begin_import(&capability, "anonymous-over", "public").await }
            });
            status_until(private.capability(), |admission| {
                admission.get_import_slot_wait().unwrap().get_waiting() == 1
            })
            .await;
            begin_import(private.capability(), "private-17", "private")
                .await
                .unwrap();
            assert_eq!(occupancy().await, 17);
            assert_eq!(over_public.await.unwrap().unwrap_err(), "RESOURCE_LIMIT");
            for index in 18..=20 {
                begin_import(private.capability(), &format!("private-{index}"), "private")
                    .await
                    .unwrap();
            }
            assert_eq!(occupancy().await, 20);
            let status = cli(&socket, &["status"]);
            let discovery = cli(&socket, &["discover"]);
            assert_eq!(status["import_journals"]["active"].as_u64(), Some(20));
            assert_eq!(
                status["import_journals"]["limits"],
                discovery["import_journal_limits"]
            );
            assert_eq!(
                begin_import(public.capability(), "anonymous-0", "public")
                    .await
                    .unwrap(),
                first
            );

            let waiting = tokio::task::spawn_local({
                let capability = private.capability().clone();
                async move { begin_import(&capability, "private-21", "private").await }
            });
            status_until(private.capability(), |admission| {
                admission.get_import_slot_wait().unwrap().get_waiting() == 1
            })
            .await;
            let mut cancel = public.capability().import_cancel_request();
            upload_ref(
                cancel.get().init_import(),
                &public.discovery().store_id,
                &first,
            );
            let reply = cancel.send().promise.await.unwrap();
            rpc_ok(reply.get().unwrap().get_result().unwrap());
            assert!(waiting.await.unwrap().is_ok());
            assert_eq!(occupancy().await, 20);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn public_tcp_uses_the_same_typed_service_store_and_retry_receipts_as_unix() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let daemon = start(&config, &socket).await;
            let tcp = tcp_client(address).await.unwrap();
            let unix = sparrow_client::Client::connect(&socket).await.unwrap();
            assert_eq!(tcp.discovery().store_id, unix.discovery().store_id);
            let receipt = tcp
                .ingest(
                    "tcp-retry",
                    "public-tcp",
                    wire::Format::Jsonl,
                    b"{\"message\":\"typed public TCP\"}\n",
                )
                .await
                .unwrap();
            assert_eq!(receipt.durability, wire::Durability::Buffered);
            // The retry below must observe the durable boundary, so the buffered fence is
            // flushed explicitly instead of waiting on the flush timer.
            let fence = receipt
                .buffered_through
                .clone()
                .expect("a buffered receipt carries its fence");
            let reached = unix.flush(&fence).await.unwrap();
            assert!(reached.sequence >= fence.sequence);
            same_artifact_after_upgrade(
                &receipt,
                &unix
                    .ingest(
                        "tcp-retry",
                        "public-tcp",
                        wire::Format::Jsonl,
                        b"{\"message\":\"typed public TCP\"}\n",
                    )
                    .await
                    .unwrap(),
            );
            same_artifact_after_upgrade(&receipt, &unix.artifact(&receipt.id).await.unwrap());
            assert_eq!(
                rpc_ok(
                    tcp.capability()
                        .status_request()
                        .send()
                        .promise
                        .await
                        .unwrap()
                        .get()
                        .unwrap()
                        .get_result()
                        .unwrap()
                )
                .get_live_records(),
                1
            );
            drop(tcp);
            drop(unix);
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            let daemon = start(&config, &socket).await;
            let tcp = tcp_client(address).await.unwrap();
            same_artifact_after_upgrade(
                &receipt,
                &tcp.ingest(
                    "tcp-retry",
                    "public-tcp",
                    wire::Format::Jsonl,
                    b"{\"message\":\"typed public TCP\"}\n",
                )
                .await
                .unwrap(),
            );
            drop(tcp);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn configured_syslog_listeners_publish_exact_packets_and_report_transport_failures() {
    use tokio::io::AsyncWriteExt;
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        let mut text = std::fs::read_to_string(&config).unwrap();
        // Four independent packet publishers plus the status observer need five permits.
        assert_eq!(text.matches("max_concurrent_requests = 4").count(), 1);
        text = text.replace("max_concurrent_requests = 4", "max_concurrent_requests = 5");
        std::fs::write(&config, text).unwrap();
        let (rpc_address, reservation, _port_lease) = configure_tcp_listener(&config);
        drop(reservation);
        for (id, transport, framing) in [("octets", "tcp", Some("octet_counting")), ("datagrams", "udp", None), ("lf", "tcp", Some("lf")), ("crlf", "tcp", Some("cr_lf"))] {
            append_syslog_config(&config, id, "127.0.0.1:0", &format!("syslog-{id}"), transport, framing);
        }
        let daemon = start(&config, &socket).await;
        let client = sparrow_client::Client::connect(&socket).await.unwrap();
        let response = client.capability().status_request().send().promise.await.unwrap();
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        let listeners = status.get_syslog_listeners().unwrap();
        assert_eq!(listeners.len(), 4);
        // #215: status carries the lost-stream-evidence report and its naming bound.
        let loss = status.get_stream_evidence_loss().unwrap();
        assert_eq!(loss.get_max_named(), 16);
        assert_eq!(loss.get_total_events(), 0);
        assert!(loss.get_named().unwrap().is_empty());
        let tcp = tcp_client(rpc_address).await.unwrap();
        let endpoint = format!("tcp://{rpc_address}");
        let store_id = client.discovery().store_id.clone();
        let first = cli(&endpoint, &["sources", &store_id, "--page-size", "1"]);
        let mut discovered = first["rows"].as_array().unwrap().clone();
        let snapshot = first["snapshot_id"].as_str().unwrap().to_owned();
        let mut cursor = first["next_cursor"].as_str().unwrap().to_owned();
        let mut mcp = Mcp::start(&socket);
        mcp.initialize(1).await;
        loop {
            let page = mcp.tool(2, "result_next", purrdf_lex::json::Object::new().with("store_id", store_id.clone()).with("cursor", cursor.clone()).into()).await;
            assert_eq!(page["isError"].as_bool(), Some(false));
            let page = &page["structuredContent"];
            discovered.extend(page["rows"].as_array().unwrap().iter().cloned());
            if page["next_cursor"].is_null() { break; }
            cursor = page["next_cursor"].as_str().unwrap().to_owned();
        }
        assert_eq!(discovered.len(), 4);
        assert!(cli(&socket, &["result-release", &store_id, &snapshot])["released"].as_bool().unwrap());
        for row in &discovered {
            let source = row["source_id"].as_str().unwrap();
            let ids = row["syslog_listener_ids"].as_array().unwrap();
            assert_eq!(ids.len(), 1);
            let id = ids[0].as_str().unwrap();
            assert_eq!(row["retained_records"].as_str(), Some("0"));
            let cli_listener = cli(&endpoint, &["syslog-listener", &store_id, source, id]);
            let mcp_listener = mcp.tool(3, "syslog_listener_get", purrdf_lex::json::Object::new().with("store_id", store_id.clone()).with("source", source).with("listener_id", id).into()).await;
            assert_eq!(mcp_listener["isError"].as_bool(), Some(false));
            assert_eq!(cli_listener, mcp_listener["structuredContent"]);
            assert_eq!(cli_listener["listener"]["accepted_messages"].as_str(), Some("0"));
            assert_eq!(cli_listener["listener"]["continuity_unknown"].as_bool(), Some(true));
            let mut request = tcp.capability().syslog_listener_get_request();
            let mut query = request.get().init_query();
            query.set_store_id(&store_id);query.set_source(source);query.set_id(id);query.set_schema_version(sparrow_client::SCHEMA_VERSION);
            let response = request.send().promise.await.unwrap();
            let native = rpc_ok(response.get().unwrap().get_result().unwrap());
            assert_eq!(native.get_id().unwrap().to_str().unwrap(), id);
            assert_eq!(native.get_address().unwrap().to_str().unwrap(), cli_listener["listener"]["address"].as_str().unwrap());
        }
        for (store, source, id, schema, code) in [
            (store_id.as_str(), "syslog-octets", "octets", sparrow_client::SCHEMA_VERSION - 1, "UNSUPPORTED"),
            ("store:other", "syslog-octets", "octets", sparrow_client::SCHEMA_VERSION, "STORE_MISMATCH"),
            (store_id.as_str(), "different-source", "octets", sparrow_client::SCHEMA_VERSION, "NOT_FOUND"),
            (store_id.as_str(), "syslog-octets", "missing", sparrow_client::SCHEMA_VERSION, "NOT_FOUND"),
            (store_id.as_str(), "syslog-octets", "", sparrow_client::SCHEMA_VERSION, "INVALID_ARGUMENT"),
        ] {
            let mut request = tcp.capability().syslog_listener_get_request();let mut query = request.get().init_query();
            query.set_store_id(store);query.set_source(source);query.set_id(id);query.set_schema_version(schema);
            let response = request.send().promise.await.unwrap();
            let wire::result::Error(error) = response.get().unwrap().get_result().unwrap().which().unwrap() else { panic!("invalid listener read accepted") };
            assert_eq!(error.unwrap().get_code().unwrap().to_str().unwrap(), code);
        }
        mcp.close(true).await;
        let addresses: Vec<std::net::SocketAddr> = listeners.iter().map(|listener| {
            assert_eq!(listener.get_accepted_messages(), 0);
            assert!(listener.get_continuity_unknown());
            // UDP carries the kernel receive buffer and a drop counter that is either read or stated
            // unavailable (never a guessed zero); TCP has neither.
            if listener.get_transport().unwrap() == wire::SyslogTransport::Udp {
                assert_eq!(listener.get_rcvbuf_requested_bytes(), 8 * 1024 * 1024);
                assert!(listener.get_rcvbuf_granted_bytes() > 0);
                let state = listener.get_kernel_counter_state().unwrap();
                assert_ne!(state, wire::KernelCounterState::NotApplicable);
                assert_eq!(listener.get_kernel_drops_unknown(), state == wire::KernelCounterState::Unavailable);
            } else {
                assert!(!listener.get_kernel_drops_unknown());
                assert_eq!(listener.get_kernel_counter_state().unwrap(), wire::KernelCounterState::NotApplicable);
                assert_eq!(listener.get_rcvbuf_granted_bytes(), 0);
            }
            listener.get_address().unwrap().to_str().unwrap().parse().unwrap()
        }).collect();
        let modern = b"<34>1 2026-10-08T06:25:00.123Z host app 123 ID [id@32473 p=\"x\\]y\" p=\"\\q\"] needle\nnext";
        let mut octets = tokio::net::TcpStream::connect(addresses[0]).await.unwrap();
        for message in [modern.as_slice(), modern.as_slice(), b"<13>Oct  8 06:25:00 host daemon[123]: legacy needle", b"<999>bad needle"] {
            octets.write_all(format!("{} ", message.len()).as_bytes()).await.unwrap();
            for part in message.chunks(3) { octets.write_all(part).await.unwrap(); }
        }
        octets.write_all(b"9 short").await.unwrap(); octets.shutdown().await.unwrap();
        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        udp.send_to(modern, addresses[1]).await.unwrap();
        udp.send_to(&vec![b'x';481], addresses[1]).await.unwrap();
        let mut lf = tokio::net::TcpStream::connect(addresses[2]).await.unwrap();
        lf.write_all(b"<13>1 - host app - - - lf needle\r\n").await.unwrap(); lf.shutdown().await.unwrap();
        let mut crlf = tokio::net::TcpStream::connect(addresses[3]).await.unwrap();
        crlf.write_all(b"<13>1 - host app - - - crlf\nneedle\r\n").await.unwrap(); crlf.shutdown().await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let response = client.capability().status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let listeners = status.get_syslog_listeners().unwrap();
            if listeners.get(0).get_accepted_messages() == 5 && listeners.get(0).get_framing_failures() == 1
                && listeners.get(1).get_accepted_messages() == 2 && listeners.get(1).get_truncated_datagrams() == 0
                && listeners.get(2).get_accepted_messages() == 1 && listeners.get(3).get_accepted_messages() == 1 {
                assert_eq!(listeners.get(0).get_interpretation_failures(), 2);
                assert_eq!(status.get_live_records(), 9);
                break;
            }
            assert!(Instant::now() < deadline, "syslog publication did not reach expected counters");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut idle = tokio::net::TcpStream::connect(addresses[0]).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let response = client.capability().status_request().send().promise.await.unwrap();
            let listener = rpc_ok(response.get().unwrap().get_result().unwrap()).get_syslog_listeners().unwrap().get(0);
            if listener.get_active_connections() == 1 { break; }
            assert!(Instant::now() < deadline); tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // At the ceiling the arrival closes the longest-idle connection and is served, not refused;
        // idling between frames is no timeout.
        let excess = tokio::net::TcpStream::connect(addresses[0]).await.unwrap();
        let mut byte = [0_u8];
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), tokio::io::AsyncReadExt::read(&mut idle, &mut byte)).await.unwrap().unwrap(), 0);
        loop {
            let response = client.capability().status_request().send().promise.await.unwrap();
            let listener = rpc_ok(response.get().unwrap().get_result().unwrap()).get_syslog_listeners().unwrap().get(0);
            if listener.get_active_connections() == 1 { assert_eq!((listener.get_rejected_connections(), listener.get_timed_out_connections()), (0, 0)); break; }
            assert!(Instant::now() < deadline); tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let observed = cli(&endpoint, &["syslog-listener", &store_id, "syslog-octets", "octets"]);
        assert_eq!(observed["listener"]["accepted_messages"].as_str(), Some("5"));
        assert_eq!(observed["listener"]["interpretation_failures"].as_str(), Some("2"));
        assert_eq!(observed["listener"]["framing_failures"].as_str(), Some("1"));
        drop(idle); drop(excess); drop(tcp); drop(client); drop(daemon);
        let store = sparrow_server::ServerConfig::read(&config).unwrap().open_store().unwrap();
        let now = sparrow_server::now().unwrap();
        let rows: Vec<_> = store.records(now).unwrap().into_iter().filter(|row| row.source == "syslog-octets").collect();
        assert_eq!(rows.len(), 5);
        let window_id = rows[0].receiver.as_ref().unwrap().window_id.clone();
        assert!(window_id.starts_with("syslog-receiver:"));
        for record in rows {
            let position = record.receiver.as_ref().unwrap();
            assert_eq!(position.window_id, window_id);
            assert!((1..=5).contains(&position.sequence));
            let bytes = store.bytes(&record.artifact_id, record.byte_start, (record.byte_end-record.byte_start) as usize, now).unwrap();
            let snapshot = record.syslog.unwrap();
            if bytes == modern { assert_eq!(snapshot.structured_data[0].parameters.len(), 2); }
            else if bytes.starts_with(b"<999>") || bytes == b"9 short" { assert!(snapshot.diagnostic.is_some()); }
            else { assert_eq!(bytes, b"<13>Oct  8 06:25:00 host daemon[123]: legacy needle"); }
        }
        for (source, expected) in [("syslog-lf", b"<13>1 - host app - - - lf needle\r".as_slice()), ("syslog-crlf", b"<13>1 - host app - - - crlf\nneedle")] {
            let rows: Vec<_> = store.records(now).unwrap().into_iter().filter(|row| row.source == source).collect(); assert_eq!(rows.len(), 1);
            assert_eq!(store.bytes(&rows[0].artifact_id, 0, expected.len(), now).unwrap(), expected);
        }
    }).await;
}

/// INVARIANT: on a daemon whose intake appends to its segment store, a burst of syslog packets
/// is stored exactly as sent, and every packet is accounted for. Each UDP datagram is either
/// accepted or counted by the kernel as dropped, and the segment store holds exactly the
/// accepted ones. Each complete TCP frame is stored once, in order. A sender that disconnects
/// mid-frame loses nothing: the bytes it sent are stored as they arrived and counted as a
/// framing failure.
#[tokio::test(flavor = "current_thread")]
async fn a_syslog_burst_on_a_segment_daemon_stores_every_accepted_packet_and_counts_the_rest() {
    use tokio::io::AsyncWriteExt;
    const DATAGRAMS: u64 = 2_000;
    const FRAMES: u64 = 500;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            append_syslog_config(
                &config,
                "burst-udp",
                "127.0.0.1:0",
                "burst-udp",
                "udp",
                None,
            );
            append_syslog_config(
                &config,
                "burst-tcp",
                "127.0.0.1:0",
                "burst-tcp",
                "tcp",
                Some("octet_counting"),
            );
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let status = || async {
                let response = client
                    .capability()
                    .status_request()
                    .send()
                    .promise
                    .await
                    .unwrap();
                let status = rpc_ok(response.get().unwrap().get_result().unwrap());
                let listeners = status.get_syslog_listeners().unwrap();
                (0..listeners.len())
                    .map(|index| {
                        let listener = listeners.get(index);
                        (
                            listener.get_address().unwrap().to_str().unwrap().to_owned(),
                            listener.get_accepted_messages(),
                            listener.get_kernel_drops(),
                            listener.get_framing_failures(),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let addresses: Vec<std::net::SocketAddr> = status()
                .await
                .iter()
                .map(|(address, ..)| address.parse().unwrap())
                .collect();
            let datagram = |index: u64| format!("<13>1 - host app - - - udp burst {index}");
            let frame = |index: u64| format!("<13>1 - host app - - - tcp burst {index}");

            let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            for index in 0..DATAGRAMS {
                udp.send_to(datagram(index).as_bytes(), addresses[0])
                    .await
                    .unwrap();
            }
            let mut tcp = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
            for index in 0..FRAMES {
                let message = frame(index);
                tcp.write_all(format!("{} {message}", message.len()).as_bytes())
                    .await
                    .unwrap();
            }
            // The sender goes away part way through the next frame.
            tcp.write_all(b"100 <13>1 - host app - - - cut")
                .await
                .unwrap();
            drop(tcp);

            let deadline = Instant::now() + Duration::from_secs(30);
            let (udp_accepted, udp_dropped) = loop {
                let listeners = status().await;
                let (_, udp_accepted, udp_dropped, _) = listeners[0].clone();
                let (_, tcp_accepted, _, tcp_framing) = listeners[1].clone();
                if udp_accepted + udp_dropped == DATAGRAMS
                    && tcp_accepted == FRAMES + 1
                    && tcp_framing == 1
                {
                    break (udp_accepted, udp_dropped);
                }
                assert!(
                    Instant::now() < deadline,
                    "the burst was not accounted for: {listeners:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            drop(client);
            drop(daemon);

            let stored = sparrow_test_support::segments::stored_records(&segments);
            let held = |source: &str| -> Vec<Vec<u8>> {
                stored
                    .iter()
                    .filter(|record| record.source == source)
                    .map(|record| record.bytes.clone())
                    .collect()
            };
            let udp_held = held("burst-udp");
            assert_eq!(udp_held.len() as u64, udp_accepted, "{udp_dropped} dropped");
            let sent: std::collections::BTreeSet<Vec<u8>> = (0..DATAGRAMS)
                .map(|index| datagram(index).into_bytes())
                .collect();
            let distinct: std::collections::BTreeSet<Vec<u8>> = udp_held.into_iter().collect();
            assert_eq!(
                distinct.len() as u64,
                udp_accepted,
                "no datagram is stored twice"
            );
            assert!(
                distinct.is_subset(&sent),
                "a stored datagram is exactly one sent"
            );
            let tcp_held = held("burst-tcp");
            let mut frames: Vec<Vec<u8>> =
                (0..FRAMES).map(|index| frame(index).into_bytes()).collect();
            frames.push(b"100 <13>1 - host app - - - cut".to_vec());
            assert_eq!(
                tcp_held, frames,
                "every frame is stored once, in order, and the cut one as it arrived"
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn syslog_connection_failure_is_counted_keeps_siblings_and_reopens_exact_durable_packet() {
    use tokio::io::AsyncWriteExt;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            for id in ["failing", "idle"] {
                append_syslog_config(&config, id, "127.0.0.1:0", id, "tcp", Some("lf"));
            }
            let mut config = sparrow_server::ServerConfig::read(&config).unwrap();
            // Outlast the failure deadline: ordinary frame timeout cannot stop the sibling.
            for listener in &mut config.syslog {
                listener.read_timeout_ms = 60000;
            }
            let store = config.open_store().unwrap();
            let operations = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
            let registry = sparrow_server::syslog_listener::SyslogRegistry::default();
            let worker = sparrow_server::syslog_listener::SyslogWorker::start(
                store.clone(),
                &config.syslog,
                operations.clone(),
                registry.clone(),
                Default::default(),
                &config.syslog_spill_dir(),
            )
            .await
            .unwrap();
            // Keep the typed observer available while deliberately failing intake admission.
            let observer: wire::sparrow::Client = capnp_rpc::new_client(
                sparrow_server::Rpc::new(
                    store.clone(),
                    std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
                    100,
                )
                .with_syslog(registry),
            );
            let response = observer.status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let addresses: Vec<std::net::SocketAddr> = status
                .get_syslog_listeners()
                .unwrap()
                .iter()
                .map(|listener| {
                    listener
                        .get_address()
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .parse()
                        .unwrap()
                })
                .collect();
            let mut writer = tokio::net::TcpStream::connect(addresses[0]).await.unwrap();
            let packet = b"<13>1 - host app - - - durable before failure";
            writer.write_all(packet).await.unwrap();
            writer.write_all(b"\n").await.unwrap();
            let mut idle = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
            idle.write_all(b"partial frame").await.unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let response = observer.status_request().send().promise.await.unwrap();
                let listeners = rpc_ok(response.get().unwrap().get_result().unwrap())
                    .get_syslog_listeners()
                    .unwrap();
                if listeners.get(0).get_accepted_messages() == 1
                    && listeners.get(1).get_active_connections() == 1
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "syslog fixture did not admit both peers"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            operations.close();
            writer
                .write_all(b"<13>1 - host app - - - refused\n")
                .await
                .unwrap();
            // The failed connection is counted against its listener (#445); the listener
            // group keeps running.
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let response = observer.status_request().send().promise.await.unwrap();
                let listeners = rpc_ok(response.get().unwrap().get_result().unwrap())
                    .get_syslog_listeners()
                    .unwrap();
                if listeners.get(0).get_listener_errors() >= 1 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "failed connection was not counted"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                !worker.is_finished(),
                "one connection's failure ended the group"
            );
            // The closed budget still fails the shutdown's own publications, and says so.
            let error = worker.shutdown().await.unwrap_err().to_string();
            assert!(
                error.contains("semaphore closed"),
                "primary failure lost: {error}"
            );
            let response = observer.status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            assert_eq!(status.get_live_records(), 1);
            for listener in status.get_syslog_listeners().unwrap().iter() {
                assert_eq!(
                    listener.get_active_connections(),
                    0,
                    "sibling connection was aborted instead of joined"
                );
            }
            drop(response);
            drop(observer);
            drop(writer);
            drop(idle);
            store.flush().unwrap();
            drop(store);
            let reopened = config.open_store().unwrap();
            let now = sparrow_server::now().unwrap();
            let records = reopened.records(now).unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].source, "failing");
            assert_eq!(
                reopened
                    .bytes(&records[0].artifact_id, 0, packet.len(), now)
                    .unwrap(),
                packet
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn unix_and_tcp_admission_isolate_each_other_and_expire_silent_peers() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let original = std::fs::read_to_string(&config).unwrap();
            assert_eq!(
                sparrow_server::ServerConfig::read(&config)
                    .unwrap()
                    .max_rpc_connections,
                16
            );
            for invalid in [0, 257] {
                std::fs::write(
                    &config,
                    format!("{original}\nmax_rpc_connections = {invalid}\n"),
                )
                .unwrap();
                assert!(
                    sparrow_server::ServerConfig::read(&config)
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("max_rpc_connections must be 1..256")
                );
            }
            std::fs::write(
                &config,
                original.replace("max_concurrent_requests = 4", "max_concurrent_requests = 1")
                    + "\nmax_rpc_connections = 6\n",
            )
            .unwrap();
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let daemon = start(&config, &socket).await;
            let endpoint = sparrow_client::Endpoint::Tcp(address);
            // A typed discovery proves each connection was accepted beyond the old shared limit.
            let mut anonymous = Vec::new();
            for _ in 0..7 {
                anonymous.push(
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        sparrow_client::Client::connect_producer(&endpoint),
                    )
                    .await
                    .expect("anonymous TCP was held at the Unix ceiling")
                    .unwrap(),
                );
            }
            // Local diagnostics can still connect and answer with every former TCP slot held.
            let observer = tokio::time::timeout(
                Duration::from_secs(5),
                sparrow_client::Client::connect(&socket),
            )
            .await
            .expect("anonymous TCP prevented local admission")
            .unwrap();
            let response = observer
                .capability()
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let lease =
                sparrow_client::ConnectionLeaseLimits::from(status.get_connection_lease().unwrap());
            assert_eq!(anonymous[0].discovery().connection_lease, Some(lease));
            assert!(lease.tcp_first_input_seconds < lease.idle_seconds);
            assert!(lease.max_age_seconds > lease.idle_seconds);
            assert_eq!(
                status
                    .get_admission()
                    .unwrap()
                    .get_public_tcp_connections()
                    .unwrap()
                    .get_active_connections(),
                7,
            );

            let mut unix = Vec::new();
            for _ in 0..5 {
                unix.push(sparrow_client::Client::connect(&socket).await.unwrap());
            }
            let queued = tokio::net::UnixStream::connect(&socket).await.unwrap();
            let unix_waiter = tokio::task::spawn_local({
                let socket = socket.clone();
                async move { sparrow_client::Client::connect(&socket).await }
            });
            status_until(observer.capability(), |admission| {
                let wire::optional_connection_ceiling_status::Value(ceiling) =
                    admission.get_rpc_connections().unwrap().which().unwrap()
                else {
                    panic!("no ceiling reported")
                };
                let ceiling = ceiling.unwrap();
                assert!(ceiling.get_active_connections() <= 6);
                ceiling.get_max_connections() == 6
                    && ceiling.get_active_connections() == 6
                    && ceiling.get_ceiling_wait().unwrap().get_waiting() == 1
            })
            .await;
            assert!(
                !unix_waiter.is_finished(),
                "an extra Unix connection bypassed its ceiling"
            );

            let producer = tokio::time::timeout(
                Duration::from_secs(5),
                sparrow_client::Client::connect_producer(&endpoint),
            )
            .await
            .expect("private Unix peers prevented producer admission")
            .unwrap();
            let mut event = delivery_event("TCP admitted with the Unix ceiling full");
            event.sequence = 1;
            let receipt = producer
                .events(&sparrow_client::EventBatch {
                    request_id: "tcp-under-unix-saturation".into(),
                    source: "admission.events".into(),
                    client_instance: [9; 16],
                    events: vec![event],
                })
                .await
                .unwrap();
            assert_eq!(receipt.record_ids.len(), 1);
            drop(queued);
            drop(unix.pop());
            tokio::time::timeout(Duration::from_secs(5), unix_waiter)
                .await
                .expect("the queued Unix peer did not receive the freed slot")
                .unwrap()
                .expect("the queued Unix peer was reset");

            let mut silent = tokio::net::TcpStream::connect(address).await.unwrap();
            status_until(observer.capability(), |admission| {
                admission
                    .get_public_tcp_connections()
                    .unwrap()
                    .get_active_connections()
                    == 9
            })
            .await;
            // The daemon sends the close cause as the RPC abort reason, then ends the stream.
            let mut closing = Vec::new();
            tokio::time::timeout(
                Duration::from_secs(lease.tcp_first_input_seconds + 5),
                tokio::io::AsyncReadExt::read_to_end(&mut silent, &mut closing),
            )
            .await
            .expect("a silent TCP peer outlived the first-input deadline")
            .unwrap();
            let reason = format!("cause=idle limit_seconds={}", lease.tcp_first_input_seconds);
            assert!(
                closing
                    .windows(reason.len())
                    .any(|window| window == reason.as_bytes()),
                "the silent peer was not told why it was closed"
            );
            status_until(observer.capability(), |admission| {
                let tcp = admission.get_public_tcp_connections().unwrap();
                tcp.get_active_connections() == 8 && tcp.get_idle_expiries() == 1
            })
            .await;
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn artifact_membership_scopes_share_wire_validation_and_frozen_agent_pages() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            let a = client
                .ingest(
                    "artifact-scope-wire-a",
                    "a",
                    wire::Format::Jsonl,
                    b"{}\n{}\n",
                )
                .await
                .unwrap();
            let b = client
                .ingest("artifact-scope-wire-b", "b", wire::Format::Jsonl, b"{}\n")
                .await
                .unwrap();
            let empty = client
                .ingest(
                    "artifact-scope-wire-empty",
                    "empty",
                    wire::Format::Jsonl,
                    b"",
                )
                .await
                .unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let pin_reply = mcp
                .tool(
                    2,
                    "pin",
                    Object::new()
                        .with("request_id", "artifact-scope-wire-pin")
                        .with("name", "scope")
                        .with("days", 2_u64)
                        .with("store_id", store.clone())
                        .with(
                            "targets",
                            Value::array([
                                a.record_ids[0].as_str(),
                                b.id.as_str(),
                                empty.id.as_str(),
                            ]),
                        )
                        .into(),
                )
                .await;
            assert_eq!(pin_reply["isError"].as_bool(), Some(false));
            let pin = &pin_reply["structuredContent"];
            let scope = Value::from(
                Object::new()
                    .with("kind", "pin")
                    .with("store_id", store.clone())
                    .with("pin_id", pin["pin_id"].clone())
                    .with("expected_revision", pin["revision"].clone()),
            );
            let scope_file = dir.path().join("scope.json");
            std::fs::write(&scope_file, purrdf_lex::json::write_compact(&scope)).unwrap();
            let path = scope_file.to_str().unwrap();
            let first = cli(
                &socket,
                &[
                    "artifacts",
                    &store,
                    "--scope-file",
                    path,
                    "--page-size",
                    "1",
                ],
            );
            assert_eq!(first["total_items"].as_str(), Some("3"));
            let released = mcp
                .tool(
                    3,
                    "pin_release",
                    Object::new()
                        .with("request_id", "artifact-scope-wire-release")
                        .with("store_id", store.clone())
                        .with("pin_id", pin["pin_id"].clone())
                        .into(),
                )
                .await;
            assert_eq!(released["isError"].as_bool(), Some(false));
            let mut cursor = first["next_cursor"].as_str().unwrap().to_owned();
            let mut rows = first["rows"].as_array().unwrap().to_vec();
            for id in 4..=5 {
                let page = cli(
                    &socket,
                    &[
                        "artifacts",
                        &store,
                        "--scope-file",
                        path,
                        "--page-size",
                        "1",
                        "--cursor",
                        &cursor,
                    ],
                );
                let response = mcp
                    .tool(
                        id,
                        "artifacts_list",
                        Object::new()
                            .with("store_id", store.clone())
                            .with("scope", scope.clone())
                            .with("page_size", 1_u64)
                            .with("cursor", cursor.clone())
                            .into(),
                    )
                    .await;
                assert_eq!(response["isError"].as_bool(), Some(false));
                assert_eq!(response["structuredContent"], page);
                assert_eq!(page["snapshot_id"], first["snapshot_id"]);
                rows.extend_from_slice(page["rows"].as_array().unwrap());
                if let Some(next) = page["next_cursor"].as_str() {
                    cursor = next.to_owned();
                } else {
                    assert_eq!(id, 5);
                }
            }
            for (artifact, count) in [(&a.id, "1"), (&b.id, "1"), (&empty.id, "0")] {
                let row = rows
                    .iter()
                    .find(|row| row["artifact_id"].as_str() == Some(artifact.as_str()))
                    .unwrap();
                assert_eq!(row["retained_records"].as_str(), Some(count));
                assert_eq!(row["complete_bytes_available"].as_bool(), Some(true));
            }
            let selected = Value::from(
                Object::new()
                    .with("kind", "selection")
                    .with("store_id", store.clone())
                    .with("artifact_ids", Value::array([a.id.as_str()]))
                    .with(
                        "record_ids",
                        Value::array([a.record_ids[0].as_str(), a.record_ids[0].as_str()]),
                    ),
            );
            let response = mcp
                .tool(
                    6,
                    "artifacts_list",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("scope", selected.clone())
                        .into(),
                )
                .await;
            assert_eq!(response["isError"].as_bool(), Some(false));
            assert_eq!(
                response["structuredContent"]["total_items"].as_str(),
                Some("1")
            );
            assert_eq!(
                response["structuredContent"]["rows"][0]["retained_records"].as_str(),
                Some("2")
            );
            std::fs::write(&scope_file, purrdf_lex::json::write_compact(&selected)).unwrap();
            let changed = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args([
                    "artifacts",
                    &store,
                    "--scope-file",
                    path,
                    "--page-size",
                    "1",
                    "--cursor",
                    &cursor,
                ])
                .admitted_output()
                .unwrap();
            assert!(!changed.status.success() && changed.stdout.is_empty());
            assert!(String::from_utf8_lossy(&changed.stderr).contains("CONFLICT"));
            let missing = Value::from(
                Object::new()
                    .with("kind", "selection")
                    .with("store_id", store.clone())
                    .with(
                        "record_ids",
                        Value::array([a.record_ids[0].as_str(), "record:missing"]),
                    ),
            );
            let foreign = Value::from(
                Object::new()
                    .with("kind", "selection")
                    .with("store_id", "store:foreign")
                    .with("artifact_ids", Value::array([a.id.as_str()])),
            );
            let filtered = Value::from(Object::new().with("kind", "live").with(
                "filter",
                Object::new().with("service", Value::array(Vec::<Value>::new())),
            ));
            for (input, code) in [
                (scope, "NOT_FOUND"),
                (missing, "NOT_FOUND"),
                (foreign, "STORE_MISMATCH"),
                (filtered, "INVALID_ARGUMENT"),
            ] {
                std::fs::write(&scope_file, purrdf_lex::json::write_compact(&input)).unwrap();
                let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args([
                        "artifacts",
                        &store,
                        "--scope-file",
                        path,
                        "--source",
                        "excluded",
                    ])
                    .admitted_output()
                    .unwrap();
                assert!(!output.status.success() && output.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(code),
                    "{output:?}"
                );
            }
            let mut request = client.capability().artifacts_list_request();
            let mut query = request.get().init_query();
            query.set_store_id(&store);
            query.set_schema_version(25);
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
                wire::result::Ok(_) => panic!("obsolete artifact membership schema admitted"),
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn source_listing_exposes_declared_idle_and_occurrence_sources_through_shared_agents() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let root = dir.path().join("finished");
            std::fs::create_dir(&root).unwrap();
            append_consume_config(&config, &root, 30_000, 16, 16);
            let owner = sparrow_server::ServerConfig::read(&config)
                .unwrap()
                .open_store()
                .unwrap();
            let declared = owner
                .define_time_profile(
                    "z-declared",
                    "/t",
                    sparrow_core::TimeRepresentation::UnixMillis,
                )
                .unwrap();
            let diagnostic = owner
                .define_diagnostic_profile(
                    "a-source",
                    [(sparrow_core::DiagnosticDimension::Service, "/svc".into())].into(),
                )
                .unwrap();
            drop(owner);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            watch_until(client.capability(), |watch| {
                watch.get_coverage().unwrap() == wire::WatchCoverage::Covered
            })
            .await;
            for request in ["source-wire-a", "source-wire-b"] {
                client
                    .ingest(request, "a-source", wire::Format::Jsonl, b"{}\n{}\n")
                    .await
                    .unwrap();
            }
            let first = cli(&socket, &["sources", &store, "--page-size", "1"]);
            assert_eq!(first["total_items"].as_str(), Some("3"));
            let source = &first["rows"][0];
            assert_eq!(source["source_id"].as_str(), Some("a-source"));
            assert_eq!(source["complete_artifacts"].as_str(), Some("2"));
            assert_eq!(source["fragment_parents"].as_str(), Some("0"));
            assert_eq!(source["retained_records"].as_str(), Some("4"));
            assert_eq!(source["retained_payload_bytes"].as_str(), Some("12"));
            assert_eq!(
                source["diagnostic_profile_id"].as_str(),
                Some(diagnostic.id.as_str())
            );
            assert_eq!(source["time_profile_id"], Value::Null);
            assert_eq!(source["continuity_unknown"].as_bool(), Some(true));
            assert!(
                source["rdf_iri"]
                    .as_str()
                    .unwrap()
                    .starts_with("urn:sparrow:source:")
            );
            let artifacts = cli(
                &socket,
                &[
                    "artifacts",
                    &store,
                    "--source",
                    source["source_id"].as_str().unwrap(),
                ],
            );
            assert_eq!(artifacts["total_items"].as_str(), Some("2"));
            client
                .ingest("source-wire-later", "b-later", wire::Format::Jsonl, b"{}\n")
                .await
                .unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let mut cursor = first["next_cursor"].as_str().unwrap().to_owned();
            let mut captured = Vec::new();
            for id in 2..=3 {
                let page = cli(
                    &socket,
                    &["sources", &store, "--page-size", "1", "--cursor", &cursor],
                );
                let response = mcp
                    .tool(
                        id,
                        "sources_list",
                        Object::new()
                            .with("store_id", store.clone())
                            .with("page_size", 1_u64)
                            .with("cursor", cursor.clone())
                            .into(),
                    )
                    .await;
                assert_eq!(response["isError"].as_bool(), Some(false));
                assert_eq!(response["structuredContent"], page);
                assert_eq!(page["snapshot_id"], first["snapshot_id"]);
                assert_eq!(page["total_items"].as_str(), Some("3"));
                captured.push(page["rows"][0].clone());
                if let Some(next) = page["next_cursor"].as_str() {
                    cursor = next.to_owned();
                } else {
                    assert_eq!(id, 3);
                }
            }
            assert_eq!(
                captured[0]["source_id"].as_str(),
                Some("consume-acceptance")
            );
            assert_eq!(captured[0]["retained_records"].as_str(), Some("0"));
            assert_eq!(captured[0]["retained_payload_bytes"].as_str(), Some("0"));
            assert_eq!(
                captured[0]["watches"][0]["watch_id"].as_str(),
                Some("completed")
            );
            assert_eq!(captured[0]["watches"][0]["revision"].as_str(), Some("1"));
            assert_eq!(captured[0]["watches"][0]["enabled"].as_bool(), Some(true));
            assert_eq!(captured[1]["source_id"].as_str(), Some("z-declared"));
            assert_eq!(
                captured[1]["time_profile_id"].as_str(),
                Some(declared.id.as_str())
            );
            assert_eq!(captured[1]["complete_artifacts"].as_str(), Some("0"));
            let fresh = cli(&socket, &["sources", &store]);
            assert_eq!(fresh["total_items"].as_str(), Some("4"));
            let filtered = mcp
                .tool(
                    4,
                    "sources_list",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("source", "a-source")
                        .into(),
                )
                .await;
            assert_eq!(
                filtered["structuredContent"]["total_items"].as_str(),
                Some("1")
            );
            assert_eq!(filtered["structuredContent"]["rows"][0], *source);
            for (args, code) in [
                (vec!["sources", "foreign"], "STORE_MISMATCH"),
                (
                    vec!["sources", &store, "--scan-budget", "1"],
                    "RESOURCE_LIMIT",
                ),
                (
                    vec![
                        "sources",
                        &store,
                        "--source",
                        "changed",
                        "--page-size",
                        "1",
                        "--cursor",
                        &cursor,
                    ],
                    "CONFLICT",
                ),
                (
                    vec!["sources", &store, "--cursor", "bogus"],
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
            let mut request = client.capability().sources_list_request();
            let mut query = request.get().init_query();
            query.set_store_id(&store);
            query.set_schema_version(24);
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
                wire::result::Ok(_) => panic!("obsolete source-list schema admitted"),
            }
            let status = cli(&socket, &["status"]);
            assert_eq!(status["source_read_handles"].as_str(), Some("1"));
            assert_eq!(status["max_source_read_handles"].as_str(), Some("8"));
            assert_eq!(status["max_source_read_bytes"].as_str(), Some("8388608"));
            assert_eq!(status["source_read_lease_ms"].as_str(), Some("60000"));
        })
        .await;
}

/// Behaviour protected: artifact listing pages are typed and shared by the CLI and MCP, and an
/// artifact that is due for expiry but unarchived is held, not reclaimed. With no archive
/// policy the expiry pass retires nothing, so the listing still reports the artifact's origin,
/// its complete bytes and both retained records, and a receipt window finds it. Agent
/// refusals keep their typed codes.
#[tokio::test(flavor = "current_thread")]
async fn artifact_listing_shares_typed_pages_held_origins_and_agent_refusals() {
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
            let fragment = owner
                .ingest("wire-fragment", "wire-fragments", "jsonl", b"{}\n{}\n", old)
                .unwrap();
            owner
                .pin(
                    "wire-fragment-pin",
                    "wire-fragment",
                    &fragment.record_ids[..1],
                    40,
                    old,
                )
                .unwrap();
            // The fragment is 31 days old and due, and nothing is archived: expiry holds.
            assert_eq!(owner.expire(clock).unwrap(), 0);
            drop(owner);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            client
                .ingest(
                    "wire-list-a",
                    "wire-catalog",
                    wire::Format::Jsonl,
                    b"{}\n{}\n",
                )
                .await
                .unwrap();
            client
                .ingest(
                    "wire-list-b",
                    "wire-catalog",
                    wire::Format::Jsonl,
                    b"{}\n{}\n",
                )
                .await
                .unwrap();
            let first = cli(
                &socket,
                &[
                    "artifacts",
                    &store,
                    "--source",
                    "wire-catalog",
                    "--page-size",
                    "1",
                ],
            );
            assert_eq!(first["total_items"].as_str(), Some("1"));
            // Until the walk's final page the count covers delivered rows only.
            assert_eq!(first["has_more"].as_bool(), Some(true));
            assert_eq!(first["matching_artifacts"], Value::Null);
            assert_eq!(first["known_matching_artifacts"].as_str(), Some("1"));
            assert_eq!(first["answer_certainty"].as_str(), Some("incomplete"));
            assert_eq!(first["coverage"]["catalog_complete"].as_bool(), Some(false));
            assert_eq!(first["rows"][0]["retained_records"].as_str(), Some("2"));
            assert_eq!(
                first["rows"][0]["complete_bytes_available"].as_bool(),
                Some(true)
            );
            let cursor = first["next_cursor"].as_str().unwrap();
            client
                .ingest("wire-list-c", "wire-catalog", wire::Format::Jsonl, b"{}\n")
                .await
                .unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let second = mcp
                .tool(
                    2,
                    "artifacts_list",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("source", "wire-catalog")
                        .with("page_size", 1_u64)
                        .with("cursor", cursor)
                        .into(),
                )
                .await;
            assert!(!second["isError"].as_bool().unwrap());
            // A live continuation reads the next per-source index page under a new
            // handle, and the later artifact still lies ahead of it.
            let second = &second["structuredContent"];
            assert_ne!(second["snapshot_id"], first["snapshot_id"]);
            assert_eq!(second["total_items"].as_str(), Some("2"));
            assert_eq!(second["has_more"].as_bool(), Some(true));
            assert_eq!(second["matching_artifacts"], Value::Null);
            assert_eq!(second["answer_certainty"].as_str(), Some("incomplete"));
            assert_ne!(
                second["rows"][0]["artifact_id"],
                first["rows"][0]["artifact_id"]
            );
            let spent = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args([
                    "artifacts",
                    &store,
                    "--source",
                    "wire-catalog",
                    "--page-size",
                    "1",
                    "--cursor",
                    cursor,
                ])
                .admitted_output()
                .unwrap();
            assert!(String::from_utf8_lossy(&spent.stderr).contains("RESULT_EXPIRED"));
            let cursor = second["next_cursor"].as_str().unwrap();
            let fragments = cli(
                &socket,
                &["artifacts", &store, "--source", "wire-fragments"],
            );
            assert_eq!(
                fragments["rows"][0]["artifact_id"].as_str(),
                Some(fragment.id.as_str())
            );
            assert_ne!(fragments["rows"][0]["origin"], Value::Null);
            assert_eq!(
                fragments["rows"][0]["complete_bytes_available"].as_bool(),
                Some(false)
            );
            // Counts live records at `now`: the pinned one. The unpinned record is expired but kept.
            assert_eq!(fragments["rows"][0]["retained_records"].as_str(), Some("1"));
            // The held artifact keeps its receipt, so a receipt window finds it with its origin.
            let windowed = cli(
                &socket,
                &[
                    "artifacts",
                    &store,
                    "--source",
                    "wire-fragments",
                    "--received-from",
                    "1970-01-01T00:00:00Z",
                    "--received-before",
                    "2099-01-01T00:00:00Z",
                ],
            );
            assert_eq!(windowed["rows"].as_array().unwrap().len(), 1);
            assert_eq!(
                windowed["rows"][0]["artifact_id"],
                fragments["rows"][0]["artifact_id"]
            );
            assert_ne!(windowed["rows"][0]["origin"], Value::Null);
            assert_eq!(windowed["rows"][0]["retained_records"].as_str(), Some("1"));
            for (args, code) in [
                (
                    vec!["artifacts", &store, "--scan-budget", "1"],
                    "RESOURCE_LIMIT",
                ),
                (vec!["artifacts", "store:foreign"], "STORE_MISMATCH"),
                (
                    vec![
                        "artifacts",
                        &store,
                        "--source",
                        "changed",
                        "--page-size",
                        "1",
                        "--cursor",
                        cursor,
                    ],
                    "CONFLICT",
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
                    "{:?}",
                    output
                );
            }
            // The final page of one uninterrupted walk states the exact count.
            let last = cli(
                &socket,
                &[
                    "artifacts",
                    &store,
                    "--source",
                    "wire-catalog",
                    "--page-size",
                    "1",
                    "--cursor",
                    cursor,
                ],
            );
            assert_eq!(last["has_more"].as_bool(), Some(false));
            assert_eq!(last["matching_artifacts"].as_str(), Some("3"));
            assert_eq!(last["answer_certainty"].as_str(), Some("exact"));
            assert_eq!(last["coverage"]["catalog_complete"].as_bool(), Some(true));
            for version in [0, 23] {
                let mut request = client.capability().artifacts_list_request();
                let mut query = request.get().init_query();
                query.set_store_id(&store);
                query.set_schema_version(version);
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
                    wire::result::Ok(_) => panic!("obsolete artifact-list schema admitted"),
                }
            }
            let status = cli(&socket, &["status"]);
            assert_eq!(status["max_artifact_read_handles"].as_str(), Some("8"));
            // Delivering the final page retired the last continued handle.
            assert_eq!(status["artifact_read_handles"].as_str(), Some("0"));
        })
        .await;
}

/// Discovery and status read no record row (#146: status reads fixed counter keys), so a
/// corrupt record leaves both answering with the counted totals; a read of the record
/// itself still refuses it with `STORAGE_FAILURE` rather than concealing it.
#[tokio::test(flavor = "current_thread")]
async fn bounded_discovery_and_status_do_not_read_corrupt_evidence_and_keys_refuses_it() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let configuration = sparrow_server::ServerConfig::read(&config).unwrap();
            let owner = configuration.open_store().unwrap();
            let accepted = owner
                .ingest(
                    "discovery-corruption",
                    "producer",
                    "json",
                    br#"{"message":"needle"}"#,
                    sparrow_server::now().unwrap(),
                )
                .unwrap();
            let properties = owner.properties().unwrap();
            drop(owner);
            let db = sparrow_test_support::catalog_db(&data).unwrap();
            db.put(&accepted.record_ids[0], b"{invalid").unwrap();
            drop(db);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let discovery = sparrow_client::Discovery::fetch(client.capability())
                .await
                .unwrap();
            // Each discovery samples its own server-clock deadline. The negotiated
            // capabilities and identities are stable across both reads.
            let cached = client.discovery();
            assert!(cached.sealed_event_deadline_ms > 0 && discovery.sealed_event_deadline_ms > 0);
            assert_eq!(
                discovery,
                sparrow_client::Discovery {
                    sealed_event_deadline_ms: discovery.sealed_event_deadline_ms,
                    ..cached.clone()
                }
            );
            assert_eq!(
                Some(discovery.store_id.as_str()),
                properties["store_id"].as_str()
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
                1
            );
            let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args(["keys"])
                .admitted_output()
                .unwrap();
            assert!(!output.status.success() && output.stdout.is_empty());
            assert!(String::from_utf8_lossy(&output.stderr).contains("STORAGE_FAILURE"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn diagnostic_mappings_and_filters_share_typed_cli_and_mcp_evidence() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new().run_until(async {
        let dir=tempfile::tempdir().unwrap();let data=dir.path().join("store");let socket=data.join("rpc.sock");
        let config=write_server_config(dir.path(),&data,&socket);let daemon=start(&config,&socket).await;
        let client=sparrow_client::Client::connect(&socket).await.unwrap();let store=client.discovery().store_id.clone();
        let file=dir.path().join("mappings.json");std::fs::write(&file,br#"{"service":"/svc","severity":"/level"}"#).unwrap();
        let definition=cli(&socket,&["diagnostic-define","producer",file.to_str().unwrap()]);
        let mut mcp=Mcp::start(&socket);mcp.initialize(1).await;
        let retry=mcp.tool(2,"diagnostic_define",Object::new().with("source","producer")
            .with("mappings",Object::new().with("service","/svc").with("severity","/level")).into()).await;
        assert_eq!(retry["structuredContent"],definition);
        let artifact=client.ingest("diag-wire","producer",wire::Format::Jsonl,
            b"{\"svc\":\"worker\",\"level\":\"ERROR\",\"message\":\"needle\"}\n{\"svc\":\"worker\",\"level\":\"WARN\",\"message\":\"needle\"}\n{\"svc\":\"other\",\"level\":\"ERROR\",\"message\":\"needle\"}\n").await.unwrap();
        let anchor=artifact.record_ids[..2].iter().min().unwrap();
        let pinned=mcp.tool(3,"pin",Object::new().with("store_id",store.clone()).with("request_id","diag-pin")
            .with("name","diagnostics").with("targets",vec![artifact.id.clone()]).with("days",2_u64).into()).await;
        let pin=pinned["structuredContent"]["pin_id"].as_str().unwrap();
        let filter=Object::new().with("source_ids",vec!["producer"]).with("service",vec!["worker","worker"])
            .with("severity",vec!["ERROR","WARN"]);
        let scope_file=dir.path().join("scope.json");let mut request_id=4;
        for scope in [Object::new().with("kind","live"),Object::new().with("kind","selection").with("store_id",store.clone()).with("artifact_ids",vec![artifact.id.clone()]),
            Object::new().with("kind","pin").with("store_id",store.clone()).with("pin_id",pin)] {
            let scope:Value=scope.with("filter",filter.clone()).into();std::fs::write(&scope_file,purrdf_lex::json::write_compact(&scope)).unwrap();
            for (tool,command) in [("keys_list","keys"),("values_search","values"),("text_search","text"),("records_search","records"),("records_context","context")] {
                let mut input=Object::new().with("scope",scope.clone());let mut args=vec![command];
                if tool=="text_search" {input=input.with("text","needle");args.push("needle");}
                if tool=="values_search" {input=input.with("path","/message");args.extend(["--path","/message"]);}
                if tool=="records_context" {input=input.with("store_id",store.clone()).with("id",anchor.clone());args.extend([store.as_str(),anchor.as_str()]);}
                args.extend(["--scope-file",scope_file.to_str().unwrap()]);let cli_result=cli(&socket,&args);
                let result=mcp.tool(request_id,tool,input.into()).await;request_id+=1;
                assert_eq!(result["isError"].as_bool(),Some(false),"{tool}: {result:?}");let found=&result["structuredContent"];
                if tool=="records_context" {assert_eq!(found["anchor"],cli_result["anchor"]);assert_eq!(found["after"]["rows"].as_array().unwrap().len(),1);}
                else {assert_eq!(found["rows"],cli_result["rows"]);if tool!="keys_list" {assert_eq!(found["rows"].as_array().unwrap().len(),2);}}
            }
        }
        let rdf=cli(&socket,&["rdf",&store,&artifact.record_ids[0]]);assert_eq!(rdf["diagnostic_primary_rows"].as_str(),Some("16"));
        for version in [0,21] {
            let mut rejected=client.capability().keys_list_request();
            let mut scope=rejected.get().init_scope();scope.set_schema_version(version);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let reply=rejected.send().promise.await.unwrap();
            match reply.get().unwrap().get_result().unwrap().which().unwrap() {
                wire::result::Error(error)=>assert_eq!(error.unwrap().get_code().unwrap().to_str().unwrap(),"UNSUPPORTED"),
                wire::result::Ok(_)=>panic!("obsolete query schema was accepted"),
            }
        }
        let mut call=client.capability().record_get_request();let mut input=call.get().init_record();input.set_store_id(&store);input.set_id(&artifact.record_ids[0]);
        let reply=call.send().promise.await.unwrap();let evidence=rpc_ok(reply.get().unwrap().get_result().unwrap()).get_diagnostics().unwrap();
        assert_eq!(evidence.get_fields().unwrap().len(),2);
        match evidence.get_profile_id().unwrap().which().unwrap() {
            wire::optional_text::Value(value) => assert_eq!(value.unwrap().to_str().unwrap(),definition["profile_id"].as_str().unwrap()),
            wire::optional_text::Absent(()) => panic!("captured diagnostic mapping disappeared"),
        }
        let conflict=mcp.tool(request_id,"diagnostic_define",Object::new().with("source","producer").with("mappings",Object::new().with("service","/other")).into()).await;request_id+=1;
        assert_eq!(conflict["structuredContent"]["error"]["code"].as_str(),Some("CONFLICT"));
        client.ingest("diag-unprofiled","unprofiled",wire::Format::Json,br#"{"svc":"worker"}"#).await.unwrap();
        let uncertain=mcp.tool(request_id,"records_search",Object::new().with("scope",Object::new().with("kind","live")
            .with("filter",Object::new().with("service",vec!["worker"]))).into()).await;request_id+=1;
        assert_eq!(uncertain["structuredContent"]["receipt"]["coverage"]["diagnostic_scope"]["unknown"].as_str(),Some("1"));
        assert!(uncertain["structuredContent"]["receipt"]["coverage"]["eligible_records"].is_null());
        client.ingest("diag-missing","producer",wire::Format::Json,br#"{"svc":"worker","message":"needle"}"#).await.unwrap();
        let partial_scope:Value=Object::new().with("kind","live").with("filter",Object::new().with("service",vec!["worker"])
            .with("severity",vec!["ERROR","WARN"])).into();
        std::fs::write(&scope_file,purrdf_lex::json::write_compact(&partial_scope)).unwrap();
        for (tool,command) in [("keys_list","keys"),("values_search","values"),("text_search","text"),("records_search","records"),("records_context","context")] {
            let mut input=Object::new().with("scope",partial_scope.clone());let mut args=vec![command];
            if tool=="text_search" {input=input.with("text","needle");args.push("needle");}
            if tool=="values_search" {input=input.with("path","/message");args.extend(["--path","/message"]);}
            if tool=="records_context" {input=input.with("store_id",store.clone()).with("id",anchor.clone());args.extend([store.as_str(),anchor.as_str()]);}
            args.extend(["--scope-file",scope_file.to_str().unwrap()]);
            let cli_result=cli(&socket,&args);
            let partial=mcp.tool(request_id,tool,input.clone().into()).await;request_id+=1;
            assert_eq!(partial["isError"].as_bool(),Some(false));
            assert_eq!(partial["structuredContent"]["receipt"]["coverage"],cli_result["receipt"]["coverage"]);
            let coverage=&cli_result["receipt"]["coverage"];
            assert!(coverage["eligible_records"].is_null());
            assert_eq!(coverage["diagnostic_scope"]["unknown"].as_str(),Some(if tool=="records_context" {"1"} else {"2"}));
            assert_eq!(cli_result["receipt"]["certainty"].as_str(),Some("incomplete"));
            let strict=mcp.tool(request_id,tool,input.with("require_complete_index",true).into()).await;request_id+=1;
            assert_eq!(strict["structuredContent"]["error"]["code"].as_str(),Some("EVIDENCE_INCOMPLETE"));
            args.extend(["--require-complete-index","true"]);
            let refused=Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture")).arg(&socket).args(&args).admitted_output().unwrap();
            assert!(!refused.status.success() && refused.stdout.is_empty());
        }
        for filter in [Object::new(),Object::new().with("service",Vec::<String>::new()),Object::new().with("severity",vec![""]),Object::new().with("guess_field",vec!["worker"])] {
            let invalid=mcp.tool(request_id,"keys_list",Object::new().with("scope",Object::new().with("kind","live").with("filter",filter)).into()).await;request_id+=1;
            assert_eq!(invalid["structuredContent"]["error"]["code"].as_str(),Some("INVALID_ARGUMENT"));
        }
        mcp.close(true).await;drop(client);drop(daemon);
        std::fs::remove_file(&socket).unwrap();
        let _daemon=start(&config,&socket).await;
        assert_eq!(cli(&socket,&["diagnostic-get","producer"])["profile"],definition);
        assert_eq!(cli(&socket,&["rdf",&store,&artifact.record_ids[0]])["diagnostic_primary_rows"].as_str(),Some("16"));
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn source_arrays_are_shared_by_generated_cli_and_mcp_queries() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = &client.discovery().store_id;
            let mut artifacts = Vec::new();
            for source in ["alpha", "beta", "gamma"] {
                artifacts.push(
                    client
                        .ingest(
                            source,
                            source,
                            wire::Format::Json,
                            format!(r#"{{"message":"needle","{source}":true}}"#).as_bytes(),
                        )
                        .await
                        .unwrap(),
                );
            }
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let created = mcp
                .tool(
                    2,
                    "pin",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("request_id", "source-array-pin")
                        .with("name", "case")
                        .with(
                            "targets",
                            Value::array(artifacts.iter().map(|a| a.id.clone())),
                        )
                        .with("days", 2_u64)
                        .into(),
                )
                .await;
            assert_eq!(created["isError"].as_bool(), Some(false));
            let pin = created["structuredContent"]["pin_id"].as_str().unwrap();
            let filter = Object::new().with("source_ids", vec!["alpha", "beta", "alpha"]);
            let path = dir.path().join("scope.json");
            let mut request_id = 3;
            for scope in [
                Object::new().with("kind", "live"),
                Object::new()
                    .with("kind", "selection")
                    .with("store_id", store.clone())
                    .with(
                        "artifact_ids",
                        Value::array(artifacts.iter().map(|a| a.id.clone())),
                    ),
                Object::new()
                    .with("kind", "pin")
                    .with("store_id", store.clone())
                    .with("pin_id", pin),
            ] {
                let scope: Value = scope.with("filter", filter.clone()).into();
                std::fs::write(&path, purrdf_lex::json::write_compact(&scope)).unwrap();
                for (tool, command) in [
                    ("keys_list", "keys"),
                    ("values_search", "values"),
                    ("records_search", "records"),
                    ("text_search", "text"),
                    ("records_context", "context"),
                ] {
                    let mut input = Object::new().with("scope", scope.clone());
                    let mut args = vec![command];
                    if tool == "text_search" {
                        input = input.with("text", "needle");
                        args.push("needle");
                    }
                    if tool == "values_search" {
                        input = input.with("path", "/message");
                        args.extend(["--path", "/message"]);
                    }
                    if tool == "records_context" {
                        input = input
                            .with("store_id", store.clone())
                            .with("id", artifacts[0].record_ids[0].clone());
                        args.extend([store.as_str(), artifacts[0].record_ids[0].as_str()]);
                    }
                    args.extend(["--scope-file", path.to_str().unwrap()]);
                    let cli_result = cli(&socket, &args);
                    let result = mcp.tool(request_id, tool, input.into()).await;
                    request_id += 1;
                    assert_eq!(
                        result["isError"].as_bool(),
                        Some(false),
                        "{tool}: {result:?}"
                    );
                    let found = &result["structuredContent"];
                    if tool == "records_context" {
                        assert_eq!(found["anchor"], cli_result["anchor"]);
                        assert!(found["after"]["rows"].as_array().unwrap().is_empty());
                    } else {
                        assert_eq!(found["rows"], cli_result["rows"]);
                        if tool == "keys_list" {
                            assert!(
                                found["rows"]
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .all(|r| r["path"].as_str() != Some("/gamma"))
                            );
                        } else {
                            assert_eq!(found["rows"].as_array().unwrap().len(), 2);
                        }
                    }
                }
            }
            // Direct generated requests have the same OR semantics and typed refusal.
            for names in [vec!["alpha", "beta"], vec![], vec![""]] {
                let mut call = client.capability().keys_list_request();
                let mut scope = call.get().init_scope();
                scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                scope
                    .reborrow()
                    .init_received_before()
                    .set_unix_millis(u64::MAX);
                let mut ids = scope.init_source_ids().init_value(names.len() as u32);
                for (index, name) in names.iter().enumerate() {
                    ids.set(index as u32, name);
                }
                let response = call.send().promise.await.unwrap();
                match response
                    .get()
                    .unwrap()
                    .get_result()
                    .unwrap()
                    .which()
                    .unwrap()
                {
                    wire::result::Ok(value) => {
                        assert!(!names.is_empty());
                        assert!(matches!(
                            value
                                .unwrap()
                                .get_receipt()
                                .unwrap()
                                .get_coverage()
                                .unwrap()
                                .get_eligible_records()
                                .unwrap()
                                .which()
                                .unwrap(),
                            wire::count::Known(2)
                        ));
                    }
                    wire::result::Error(error) => {
                        assert!(names.is_empty() || names == [""]);
                        assert_eq!(
                            error.unwrap().get_code().unwrap().to_str().unwrap(),
                            "INVALID_ARGUMENT"
                        );
                    }
                }
            }
            for ids in [
                Value::array(Vec::<String>::new()),
                Value::array([""]),
                Value::array(["é".repeat(257)]),
                Value::array(vec!["alpha"; 129]),
                Value::Null,
            ] {
                let result = mcp
                    .tool(
                        request_id,
                        "records_search",
                        Object::new()
                            .with(
                                "scope",
                                Object::new()
                                    .with("kind", "live")
                                    .with("filter", Object::new().with("source_ids", ids)),
                            )
                            .into(),
                    )
                    .await;
                request_id += 1;
                assert_eq!(
                    result["structuredContent"]["error"]["code"].as_str(),
                    Some("INVALID_ARGUMENT")
                );
            }
            let excluded = mcp
                .tool(
                    request_id,
                    "records_context",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("id", artifacts[2].record_ids[0].clone())
                        .with(
                            "scope",
                            Object::new().with("kind", "live").with("filter", filter),
                        )
                        .into(),
                )
                .await;
            assert_eq!(
                excluded["structuredContent"]["error"]["code"].as_str(),
                Some("INVALID_ARGUMENT")
            );
            mcp.close(true).await;
        })
        .await;
}

/// Behaviour protected: with nothing archived (the configured destination does not exist) the
/// daemon's expiry holds at the archive gate.
/// An artifact whose records are all due is never retired: the daemon journals the held pass
/// (`archive_waiting=1`), every record stays readable by id and by bytes, and a reopened store
/// still holds every record and the pin that protected the first.
#[tokio::test(flavor = "current_thread")]
async fn daemon_expiry_holds_unarchived_evidence_at_the_archive_gate() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let settings = sparrow_server::ServerConfig::read(&config).unwrap();
            let store = settings.open_store().unwrap();
            let store_id = store.store_id().unwrap();
            let artifact = store
                .ingest(
                    "daemon-expiry-old",
                    "source",
                    "log",
                    &b"expired occurrence\n".repeat(70),
                    0,
                )
                .unwrap();
            store
                .pin(
                    "daemon-expiry-original-pin",
                    "case",
                    &artifact.record_ids[..1],
                    30000,
                    0,
                )
                .unwrap();
            drop(store);
            let mut daemon = start_with_stderr(&config, &socket, Stdio::piped()).await;
            // The daemon's first expiry pass finds the due artifact and reports it held.
            let journal = journal_lines(&mut daemon);
            await_journal(&journal, &["expiry pass", "archive_waiting=1"]);
            let connection = connect(&socket).await.unwrap();
            for id in &artifact.record_ids {
                let mut request = connection.client.record_get_request();
                let mut reference = request.get().init_record();
                reference.set_store_id(&store_id);
                reference.set_id(id);
                let response = request.send().promise.await.unwrap();
                rpc_ok(response.get().unwrap().get_result().unwrap());
            }
            let mut request = connection.client.bytes_read_request();
            let mut read = request.get().init_request();
            read.set_length(19);
            let mut evidence = read.init_evidence();
            evidence.set_store_id(&store_id);
            evidence.set_record(&artifact.record_ids[0]);
            let response = request.send().promise.await.unwrap();
            assert_eq!(
                rpc_ok(response.get().unwrap().get_result().unwrap())
                    .get_data()
                    .unwrap(),
                b"expired occurrence\n"
            );
            drop(connection);
            drop(daemon);
            let store = settings.open_store().unwrap();
            let now = sparrow_server::now().unwrap();
            // Only the pinned record is live at `now`; the expired unpinned records are hidden
            // from the listing but still retained, and each is read by id below.
            assert_eq!(store.records(now).unwrap().len(), 1);
            for id in &artifact.record_ids {
                store.record(id).unwrap();
            }
        })
        .await;
}

/// Behaviour protected: with nothing archived (the configured destination does not exist),
/// pressure never retires evidence. The worker
/// waits on the archive (`awaiting_archive`, frontier `archive_lag`, no evicted records), a
/// write over the reserve is refused with a retryable `STORAGE_PRESSURE` and refused again
/// while the ballast stays, every record stays readable, and CLI and MCP share the typed
/// status. Once space returns the same request is accepted.
#[tokio::test(flavor = "current_thread")]
async fn daemon_pressure_worker_holds_unarchived_evidence_and_shares_typed_cli_mcp_status() {
    tokio::task::LocalSet::new().run_until(async {
        use purrdf_lex::json::{Object, Value};
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        let text = std::fs::read_to_string(&config).unwrap()
            .replace("disk_budget = 134217728", "disk_budget = 16777216")
            .replace("maintenance_reserve = 8388608", "maintenance_reserve = 4194304");
        std::fs::write(&config, text).unwrap();
        let daemon = start(&config, &socket).await;
        let producer = sparrow_client::Client::connect(&socket).await.unwrap();
        let empty = producer.ingest_with_durability("pressure-empty-old", "source", wire::Format::Log, b"", wire::Durability::Durable).await.unwrap();
        let old = producer.ingest("pressure-old", "source", wire::Format::Log, b"old\n").await.unwrap();
        let protected = producer.ingest("pressure-pinned", "source", wire::Format::Log, b"pinned\n").await.unwrap();
        let mut mcp = Mcp::start(&socket);
        mcp.initialize(1).await;
        let pin = mcp.tool(2, "pin", Object::new().with("store_id", &protected.store_id)
            .with("request_id", "pressure-pin").with("name", "case")
            .with("targets", Value::array([protected.id.as_str()])).with("days", 40_u64).into()).await;
        assert_eq!(pin["isError"].as_bool(), Some(false));
        let pin_id = pin["structuredContent"]["pin_id"].as_str().unwrap().to_owned();
        let ballast = data.join("test-owned-pressure-ballast");
        std::fs::write(&ballast, vec![0_u8; 13 * 1024 * 1024]).unwrap();
        let error = producer.ingest_with_durability("pressure-retry", "source", wire::Format::Log, b"later\n", wire::Durability::Durable).await.unwrap_err();
        assert!(matches!(error, sparrow_client::Error::Domain { ref code, retryable: true, .. } if code == "STORAGE_PRESSURE"));
        let connection = connect(&socket).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let response = connection.client.status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let pressure = status.get_pressure_status().unwrap();
            assert_eq!(status.get_schema_version(), sparrow_client::SCHEMA_VERSION);
            if pressure.get_phase().unwrap() == wire::PressurePhase::AwaitingArchive {
                assert_eq!(pressure.get_evicted_records(), 0);
                assert_eq!(pressure.get_evicted_recordless_artifacts(), 0);
                assert!(pressure.get_requested_bytes() > 0);
                assert!(pressure.get_passes() >= 1);
                let wire::pressure_pass::Present(pass) = pressure.get_last_pass().unwrap().which().unwrap() else { panic!("a held pass is reported") };
                assert!(pass.unwrap().get_frontier().unwrap() == wire::EvictionFrontier::ArchiveLag);
                assert!(matches!(pressure.get_failure().unwrap().which().unwrap(), wire::optional_text::Absent(())));
                break;
            }
            assert!(Instant::now() < deadline, "owned daemon never held pressure retirement at the archive gate");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let cli_status = cli(&socket, &["status"]);
        let mcp_status = mcp.tool(3, "status", Object::new().into()).await;
        assert_eq!(cli_status["pressure"]["phase"].as_str(), Some("awaiting_archive"));
        assert_eq!(cli_status["pressure"]["evicted_records"].as_str(), Some("0"));
        assert_eq!(cli_status["pressure"]["evicted_recordless_artifacts"].as_str(), Some("0"));
        // The status says retirement is held for want of an archived copy, and where the reserve
        // line is.
        assert_eq!(cli_status["pressure"]["archive_configured"].as_bool(), Some(true));
        assert_eq!(cli_status["pressure"]["archive_held"].as_bool(), Some(true));
        assert_eq!(cli_status["pressure"]["disk_budget"].as_str(), Some("16777216"));
        assert_eq!(cli_status["pressure"]["maintenance_reserve"].as_str(), Some("4194304"));
        assert!(cli_status["pressure"]["reserve_headroom"].as_str().unwrap().starts_with('-'), "13 MiB of ballast puts the store over a 12 MiB line");
        assert_eq!(mcp_status["structuredContent"]["pressure"]["archive_held"], cli_status["pressure"]["archive_held"]);
        assert_eq!(mcp_status["structuredContent"]["pressure"]["reserve_headroom"], cli_status["pressure"]["reserve_headroom"]);
        assert_eq!(mcp_status["structuredContent"]["pressure"]["phase"], cli_status["pressure"]["phase"]);
        assert_eq!(mcp_status["structuredContent"]["pressure"]["evicted_recordless_artifacts"], cli_status["pressure"]["evicted_recordless_artifacts"]);
        assert_eq!(mcp_status["structuredContent"]["pressure"]["evicted_records"], cli_status["pressure"]["evicted_records"]);
        // A new store owes no table rewrite, and both adapters render the same status.
        assert_eq!(cli_status["recompression"]["phase"].as_str(), Some("complete"));
        assert_eq!(mcp_status["structuredContent"]["recompression"], cli_status["recompression"]);
        let retained = mcp.tool(4, "bytes_read", Object::new().with("store_id", &protected.store_id)
            .with("id", &protected.id).with("offset", "0").with("length", 7_u64).into()).await;
        assert_eq!(retained["isError"].as_bool(), Some(false));
        // The oldest evidence is held, not retired: it stays readable under the refusal.
        let held = mcp.tool(5, "bytes_read", Object::new().with("store_id", &old.store_id)
            .with("id", &old.id).with("offset", "0").with("length", 1_u64).into()).await;
        assert_eq!(held["isError"].as_bool(), Some(false));
        let refused = producer.ingest_with_durability("pressure-retry", "source", wire::Format::Log, b"later\n", wire::Durability::Durable).await.unwrap_err();
        assert!(matches!(refused, sparrow_client::Error::Domain { ref code, retryable: true, .. } if code == "STORAGE_PRESSURE"));
        let released = mcp.tool(6, "pin_release", Object::new().with("store_id", &protected.store_id)
            .with("request_id", "pressure-release").with("pin_id", &pin_id).into()).await;
        assert_eq!(released["isError"].as_bool(), Some(false));
        std::fs::remove_file(ballast).unwrap();
        let accepted = producer.ingest_with_durability("pressure-retry", "source", wire::Format::Log, b"later\n", wire::Durability::Durable).await.unwrap();
        assert_eq!(producer.ingest_with_durability("pressure-empty-old", "source", wire::Format::Log, b"", wire::Durability::Durable).await.unwrap(), empty);
        assert_eq!(producer.ingest_with_durability("pressure-retry", "source", wire::Format::Log, b"later\n", wire::Durability::Durable).await.unwrap(), accepted);
        mcp.close(true).await;
        drop(connection);
        drop(producer);
        drop(daemon);
    }).await;
}

/// Behaviour protected: with an archive configured, the daemon's expiry retires due evidence
/// only after the archive worker has written its segment. The record that the pin protects is
/// archived with the rest and stays; when expiry reports it retired the unpinned records, the
/// segment is already on the archive root, and the archive's watermark covers them.
#[tokio::test(flavor = "current_thread")]
async fn daemon_expiry_retires_evidence_only_after_its_segment_is_written() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            // The mount guard needs the archive directory on a device other than `/`'s and on a
            // network type or one unlike `/`'s; /dev/shm (tmpfs) is both.
            let shm = tempfile::tempdir_in("/dev/shm").unwrap();
            let nas = shm.path().join("nas");
            std::fs::create_dir(&nas).unwrap();
            let config = write_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(&format!("\n[archive]\ndir = {nas:?}\ncheck_secs = 1\n"));
            std::fs::write(&config, text).unwrap();
            let settings = sparrow_server::ServerConfig::read(&config).unwrap();
            let store = settings.open_store().unwrap();
            let store_id = store.store_id().unwrap();
            std::fs::write(nas.join("STORE_ID"), format!("{store_id}\n")).unwrap();
            let artifact = store
                .ingest(
                    "daemon-expiry-archived",
                    "source",
                    "log",
                    &b"expired occurrence\n".repeat(5),
                    0,
                )
                .unwrap();
            store
                .pin(
                    "daemon-expiry-archived-pin",
                    "case",
                    &artifact.record_ids[..1],
                    30000,
                    0,
                )
                .unwrap();
            drop(store);
            assert!(archived_segments(&nas, &store_id).is_empty());
            let mut daemon = start_with_stderr(&config, &socket, Stdio::piped()).await;
            let journal = journal_lines(&mut daemon);
            // Expiry retires the unpinned records: no pass held, and the segment is there.
            await_journal(&journal, &["expiry pass", "archive_waiting=0", "deleted="]);
            let segments = archived_segments(&nas, &store_id);
            assert_eq!(segments.len(), 1, "one segment holds the archived evidence");
            let bytes = std::fs::read(&segments[0]).unwrap();
            assert!(
                purrdf::gts::reader::read(&bytes, false, None)
                    .diagnostics
                    .is_empty()
            );
            assert!(
                !std::fs::read_dir(nas.join(&store_id))
                    .unwrap()
                    .any(|entry| entry
                        .unwrap()
                        .path()
                        .to_string_lossy()
                        .ends_with(".partial")),
                "no partial file is left behind"
            );
            drop(daemon);
            let store = settings.open_store().unwrap();
            let state = store.archive_state().unwrap().unwrap();
            assert!(
                state.through.is_some(),
                "the watermark covers what was retired"
            );
            let now = sparrow_server::now().unwrap();
            assert_eq!(
                store.records(now).unwrap().len(),
                1,
                "only the pinned record is live"
            );
        })
        .await;
}

/// Behaviour protected: with an archive configured, the pressure worker retires evidence only
/// once its segment is on the archive root. The store that no-archive pressure holds at
/// `awaiting_archive` evicts after the archive worker commits, and by the time the status shows
/// an evicted record the segment file exists and the status no longer reports a hold.
#[tokio::test(flavor = "current_thread")]
async fn daemon_pressure_worker_evicts_only_after_its_segment_is_written() {
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        // The mount guard needs the archive directory on a device other than `/`'s and on a
        // network type or one unlike `/`'s; /dev/shm (tmpfs) is both.
        let shm = tempfile::tempdir_in("/dev/shm").unwrap();
        let nas = shm.path().join("nas");
        std::fs::create_dir(&nas).unwrap();
        let config = write_server_config(dir.path(), &data, &socket);
        let text = std::fs::read_to_string(&config).unwrap()
            .replace("disk_budget = 134217728", "disk_budget = 16777216")
            .replace("maintenance_reserve = 8388608", "maintenance_reserve = 4194304");
        std::fs::write(&config, format!("{text}\n[archive]\ndir = {nas:?}\ncheck_secs = 1\n")).unwrap();
        // Evidence 25 days old: past the archive's 75 per cent start, not yet expired.
        let settings = sparrow_server::ServerConfig::read(&config).unwrap();
        let owner = settings.open_store().unwrap();
        let store_id = owner.store_id().unwrap();
        std::fs::write(nas.join("STORE_ID"), format!("{store_id}\n")).unwrap();
        let received = sparrow_server::now().unwrap() - 25 * 86_400_000;
        owner.ingest("pressure-archived-old", "source", "log", b"old\n", received).unwrap();
        drop(owner);
        let daemon = start(&config, &socket).await;
        let producer = sparrow_client::Client::connect(&socket).await.unwrap();
        let ballast = data.join("test-owned-pressure-ballast");
        std::fs::write(&ballast, vec![0_u8; 13 * 1024 * 1024]).unwrap();
        let error = producer.ingest("pressure-archived-retry", "source", wire::Format::Log, b"later\n").await.unwrap_err();
        assert!(matches!(error, sparrow_client::Error::Domain { ref code, retryable: true, .. } if code == "STORAGE_PRESSURE"));
        let connection = connect(&socket).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let response = connection.client.status_request().send().promise.await.unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            let pressure = status.get_pressure_status().unwrap();
            if pressure.get_evicted_records() > 0 {
                assert_eq!(pressure.get_disk_budget(), 16_777_216);
                assert!(pressure.get_archive_configured());
                assert!(!pressure.get_archive_held(), "the archive no longer holds the evidence");
                assert!(
                    !archived_segments(&nas, &store_id).is_empty(),
                    "evidence was evicted before its segment was written"
                );
                break;
            }
            assert!(Instant::now() < deadline, "the pressure worker never evicted archived evidence");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        drop(connection);
        drop(producer);
        drop(daemon);
    }).await;
}

#[test]
fn consumption_configuration_requires_explicit_contract_and_disjoint_bounded_roots() {
    use sparrow_server::ServerConfig;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("completed");
    std::fs::create_dir(&root).unwrap();
    let store = dir.path().join("store");
    let config = write_server_config(dir.path(), &store, &store.join("rpc.sock"));
    append_consume_config(&config, &root, 30_000, 1024, 4096);
    let valid = std::fs::read_to_string(&config).unwrap();
    assert_eq!(
        ServerConfig::read(&config).unwrap().consume[0].quiet_ms,
        30_000
    );
    for altered in [
        valid.replace("producer_contract = \"finished_files\"\n", ""),
        valid.replace("finished_files", "arbitrary_open_files"),
        valid.replace("max_candidates = 4096", "max_candidates = 0"),
        valid.replace("quiet_ms = 30000", "quiet_ms = 600001"),
        valid.replace("max_concurrent_requests = 4", "max_concurrent_requests = 1"),
    ] {
        std::fs::write(&config, altered).unwrap();
        assert!(ServerConfig::read(&config).is_err());
    }
    let child = root.join("nested");
    std::fs::create_dir(&child).unwrap();
    std::fs::write(&config, &valid).unwrap();
    append_consume_config(&config, &child, 30_000, 1024, 4096);
    let overlap = std::fs::read_to_string(&config).unwrap().replacen(
        "id = \"completed\"",
        "id = \"other\"",
        1,
    );
    std::fs::write(&config, overlap).unwrap();
    assert!(
        ServerConfig::read(&config)
            .err()
            .unwrap()
            .to_string()
            .contains("overlap")
    );
    assert!(!root.join(".sparrow-inflight").exists());
}
