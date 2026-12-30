// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Producer delivery: spools, relays, refusals and producer recovery.

#[path = "common.rs"]
#[allow(dead_code)]
mod common;

use common::*;

/// The longest a producer-delivery test waits for one of its events. Both tests that use it finish
/// in about five seconds when the host is idle, so a stalled run fails at this bound rather than at
/// the hang guard.
const FAST_WAIT: std::time::Duration = std::time::Duration::from_secs(9);

/// A small inline ingest whose reply is lost after the daemon accepted it: the CLI falls
/// through to the staged route under the same request ID, and the receipt it returns is the
/// one the daemon stored, not a second artifact.
#[tokio::test(flavor = "current_thread")]
async fn inline_ingest_whose_reply_is_lost_is_stored_once_by_the_staged_resume() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let input = dir.path().join("small.log");
            let mut bytes = vec![b'a'; 4095];
            bytes.push(b'\n');
            std::fs::write(&input, &bytes).unwrap();
            let relayed = dir.path().join("relayed.sock");
            let connections = std::rc::Rc::new(std::cell::Cell::new(0));
            let relay = reply_cutting_relay(&relayed, socket.clone(), connections.clone());
            let args: Vec<String> = [
                "ingest",
                "reply-lost",
                "lease",
                "log",
                input.to_str().unwrap(),
            ]
            .map(str::to_owned)
            .into();
            let receipt = tokio::task::spawn_blocking(move || {
                cli(
                    &relayed,
                    &args.iter().map(String::as_str).collect::<Vec<_>>(),
                )
            })
            .await
            .unwrap();
            relay.abort();
            assert!(connections.get() >= 2, "{} connections", connections.get());
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let stored = genuine
                .ingest("reply-lost", "lease", wire::Format::Log, &bytes)
                .await
                .unwrap();
            assert_eq!(receipt["artifact_id"].as_str(), Some(stored.id.as_str()));
        })
        .await;
}

/// A small inline ingest whose request ID already has a staged journal: the daemon answers
/// CONFLICT, the CLI falls through to the staged route, and that route resumes the journal.
/// The journal is gone afterwards and the payload is stored under the request ID once.
#[tokio::test(flavor = "current_thread")]
async fn inline_ingest_refused_by_a_staged_journal_resumes_it_once() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            // `begin_import` derives the staged payload from the request name, so the file holds
            // exactly those bytes.
            let request = "conflict-fallthrough";
            let input = dir.path().join("conflict.log");
            std::fs::write(&input, request.as_bytes()).unwrap();
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            begin_import(client.capability(), request, "conflict-source")
                .await
                .unwrap();
            let staged = cli(&socket, &["status"]);
            assert_eq!(staged["import_journals"]["active"].as_u64(), Some(1));
            let args: Vec<String> = [
                "ingest",
                request,
                "conflict-source",
                "log",
                input.to_str().unwrap(),
            ]
            .map(str::to_owned)
            .into();
            let cli_socket = socket.clone();
            let receipt = tokio::task::spawn_blocking(move || {
                cli(
                    &cli_socket,
                    &args.iter().map(String::as_str).collect::<Vec<_>>(),
                )
            })
            .await
            .unwrap();
            // The staged resume published the journal. A published journal keeps its import slot
            // until the reclamation duty deletes it on its one-second tick, and status reports it
            // active until then, so wait for that release within a bounded deadline.
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let status = cli(&socket, &["status"]);
                if status["import_journals"]["active"].as_u64() == Some(0) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "published import journal was not reclaimed: {status}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let stored = client
                .ingest(
                    request,
                    "conflict-source",
                    wire::Format::Log,
                    request.as_bytes(),
                )
                .await
                .unwrap();
            assert_eq!(receipt["artifact_id"].as_str(), Some(stored.id.as_str()));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn cli_ingest_resumes_across_lost_connections_and_cancels_a_stalled_import() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let input = dir.path().join("lease.log");
            let mut line = vec![b'x'; 1023];
            line.push(b'\n');
            std::fs::write(
                &input,
                line.repeat(8 * sparrow_core::IMPORT_CHUNK_BYTES / line.len()),
            )
            .unwrap();
            let path = input.to_str().unwrap().to_owned();
            // About two append chunks fit in each connection before it is cut.
            let resumed = dir.path().join("resumed.sock");
            let connections = std::rc::Rc::new(std::cell::Cell::new(0));
            let relay = lease_cutting_relay(
                &resumed,
                socket.clone(),
                3 * sparrow_core::IMPORT_CHUNK_BYTES as u64,
                connections.clone(),
            );
            let args = [
                "ingest".into(),
                "lease-cut".into(),
                "lease".into(),
                "log".into(),
                path,
            ];
            let receipt = tokio::task::spawn_blocking(move || {
                cli(
                    &resumed,
                    &args.iter().map(String::as_str).collect::<Vec<_>>(),
                )
            })
            .await
            .unwrap();
            assert!(connections.get() > 3, "{} connections", connections.get());
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let accepted = genuine
                .import_file("lease-cut", "lease", wire::Format::Log, &input)
                .await
                .unwrap();
            assert_eq!(receipt["artifact_id"].as_str(), Some(accepted.id.as_str()));
            relay.abort();
            // No request fits beside the first chunk: nothing advances, so the
            // client stops resuming and cancels the journal it began.
            let stalled = dir.path().join("stalled.sock");
            let relay = lease_cutting_relay(&stalled, socket.clone(), 8 * 1024, connections);
            let error = sparrow_client::import_file(
                &sparrow_client::Endpoint::Unix(stalled),
                "lease-stall",
                "lease",
                wire::Format::Log,
                &input,
            )
            .await
            .unwrap_err();
            assert!(error.retryable(), "{error}");
            // A live journal would report its staging; a canceled one has ended
            // its lease, and once reclaimed it is gone.
            let status = sparrow_client::get_ingest_status(
                genuine.capability(),
                &genuine.discovery().store_id,
                &sparrow_client::IngestSelector::Request("lease-stall".into()),
                Default::default(),
            )
            .await;
            assert!(
                matches!(&status, Err(sparrow_client::Error::Domain { code, .. })
                    if code == "IMPORT_EXPIRED" || code == "NOT_FOUND"),
                "canceled staging still holds its import slot: {:?}",
                status.err()
            );
            relay.abort();
        })
        .await;
}

/// INVARIANT (#397): a bound on the input itself reaches the SDK as a non-retryable refusal that
/// names the bound. The free `import_file` does not resume or retry it: it returns the daemon's
/// own error, not `IMPORT_RESUMABLE`, and cancels its journal once. The refusal arrives at
/// layout, before any record is prepared.
#[tokio::test(flavor = "current_thread")]
async fn an_input_over_the_publication_record_bound_is_refused_non_retryable_and_cancelled() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let text = std::fs::read_to_string(&config).unwrap();
            std::fs::write(&config, text.replace("max_records = 10000", "max_records = 100000"))
                .unwrap();
            let _daemon = start(&config, &socket).await;
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let input = dir.path().join("bound.log");
            std::fs::write(&input, b"a\n".repeat(32_769)).unwrap();
            let error = sparrow_client::import_file(
                &sparrow_client::Endpoint::Unix(socket.clone()),
                "bound-input",
                "bound",
                wire::Format::Log,
                &input,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(&error, sparrow_client::Error::Domain { code, message, retryable: false, .. }
                    if code == "RESOURCE_LIMIT" && message.contains("32768")),
                "{error}"
            );
            assert!(!error.retryable(), "{error}");
            let status = sparrow_client::get_ingest_status(
                genuine.capability(),
                &genuine.discovery().store_id,
                &sparrow_client::IngestSelector::Request("bound-input".into()),
                Default::default(),
            )
            .await;
            assert!(
                matches!(&status, Err(sparrow_client::Error::Domain { code, .. })
                    if code == "IMPORT_EXPIRED" || code == "NOT_FOUND"),
                "the refused import still holds its journal: {:?}",
                status.err()
            );
        })
        .await;
}

/// A refused import through `Client::ingest` above the inline bound cancels its staging
/// journal, so the refusal does not hold an import slot until the retry window ends (#392).
#[tokio::test(flavor = "current_thread")]
async fn refused_large_ingest_over_a_connection_cancels_its_staging_journal() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("proxy.sock");
            let (state, proxy) = relay(&proxy_socket, genuine.capability().clone());
            state.refuse_publish.set(Some(("RESOURCE_LIMIT", true)));
            let client = sparrow_client::Client::connect(&proxy_socket)
                .await
                .unwrap();
            let error = refused_large_ingest(&client, "refused-large").await;
            assert!(
                matches!(&error, sparrow_client::Error::Domain { code, .. } if code == "RESOURCE_LIMIT"),
                "{error}"
            );
            // A live journal would report its staging; a canceled one has ended its lease.
            let status = sparrow_client::get_ingest_status(
                genuine.capability(),
                &genuine.discovery().store_id,
                &sparrow_client::IngestSelector::Request("refused-large".into()),
                Default::default(),
            )
            .await;
            assert!(
                matches!(&status, Err(sparrow_client::Error::Domain { code, .. })
                    if code == "IMPORT_EXPIRED" || code == "NOT_FOUND"),
                "refused import still holds its import slot: {:?}",
                status.err()
            );
            proxy.abort();
        })
        .await;
}

/// A refused import whose cancel the daemon answers with an error returns `IMPORT_ABANDONED`
/// naming the import, and leaves its journal staged for the retry window (#392).
#[tokio::test(flavor = "current_thread")]
async fn refused_large_ingest_whose_cancel_is_refused_reports_import_abandoned() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("proxy.sock");
            let (state, proxy) = relay(&proxy_socket, genuine.capability().clone());
            state.refuse_publish.set(Some(("RESOURCE_LIMIT", true)));
            state.refuse_cancel.set(Some(("PERMISSION_DENIED", false)));
            let client = sparrow_client::Client::connect(&proxy_socket)
                .await
                .unwrap();
            let error = refused_large_ingest(&client, "abandoned-large").await;
            assert!(
                matches!(&error, sparrow_client::Error::Domain { code, message, retryable: false, .. }
                    if code == "IMPORT_ABANDONED" && message.contains("RESOURCE_LIMIT")),
                "{error}"
            );
            let status = sparrow_client::get_ingest_status(
                genuine.capability(),
                &genuine.discovery().store_id,
                &sparrow_client::IngestSelector::Request("abandoned-large".into()),
                Default::default(),
            )
            .await;
            assert!(status.is_ok(), "uncancelled journal must stay staged: {:?}", status.err());
            proxy.abort();
        })
        .await;
}

/// A large ingest over a held connection that loses the connection, as the daemon's
/// connection lease does, returns the retryable transport error without a cancel: the journal
/// is intact and the same request ID completes on a new connection (#392).
#[tokio::test(flavor = "current_thread")]
async fn large_ingest_over_a_lost_connection_is_retryable_and_resumes_under_its_request_id() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let cutting = dir.path().join("cutting.sock");
            let relay = lease_cutting_relay(
                &cutting,
                socket.clone(),
                4 * 1024 * 1024,
                std::rc::Rc::new(std::cell::Cell::new(0)),
            );
            let lossy = sparrow_client::Client::connect(&cutting).await.unwrap();
            let bytes = vec![b'x'; sparrow_core::INLINE_ARTIFACT_BYTES + 1];
            let error = lossy
                .ingest("cut-large", "large", wire::Format::Opaque, &bytes)
                .await
                .unwrap_err();
            assert!(error.retryable(), "{error}");
            assert!(
                matches!(&error, sparrow_client::Error::Transport(_)),
                "a lost connection is returned unchanged: {error}"
            );
            let fresh = sparrow_client::Client::connect(&socket).await.unwrap();
            let receipt = fresh
                .ingest("cut-large", "large", wire::Format::Opaque, &bytes)
                .await
                .unwrap();
            assert_eq!(receipt.byte_length, bytes.len() as u64);
            relay.abort();
        })
        .await;
}

/// A cancel the daemon refuses with a retryable hold (the free-space floor) leaves the journal
/// intact: the error stays retryable, names the import and keeps its class, and the same
/// request ID then completes on a fresh connection (#392).
#[tokio::test(flavor = "current_thread")]
async fn large_ingest_whose_cancel_is_held_by_the_floor_is_retryable_and_resumes() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("proxy.sock");
            let (state, proxy) = relay(&proxy_socket, genuine.capability().clone());
            state.refuse_publish.set(Some(("RESOURCE_LIMIT", true)));
            state.refuse_cancel.set(Some(("STORAGE_PRESSURE", true)));
            let client = sparrow_client::Client::connect(&proxy_socket)
                .await
                .unwrap();
            let error = refused_large_ingest(&client, "held-large").await;
            assert!(error.retryable(), "{error}");
            assert!(error.is_free_space_floor(), "{error}");
            assert!(
                matches!(&error, sparrow_client::Error::Domain { code, message, .. }
                    if code == "IMPORT_RESUMABLE" && message.contains("import:")),
                "{error}"
            );
            let bytes = vec![b'x'; sparrow_core::INLINE_ARTIFACT_BYTES + 1];
            let receipt = genuine
                .ingest("held-large", "large", wire::Format::Opaque, &bytes)
                .await
                .unwrap();
            assert_eq!(receipt.byte_length, bytes.len() as u64);
            proxy.abort();
        })
        .await;
}

/// A hold refused mid-upload over a held connection (`STORAGE_PRESSURE`) is returned unchanged
/// and cancels nothing: the journal stays staged and the same request ID then completes (#392).
#[tokio::test(flavor = "current_thread")]
async fn large_ingest_held_by_the_floor_is_returned_unchanged_and_resumes() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("proxy.sock");
            let (state, proxy) = relay(&proxy_socket, genuine.capability().clone());
            state.refuse_publish.set(Some(("STORAGE_PRESSURE", true)));
            // A cancel would answer with a different code, so reaching the daemon shows.
            state.refuse_cancel.set(Some(("PERMISSION_DENIED", false)));
            let client = sparrow_client::Client::connect(&proxy_socket)
                .await
                .unwrap();
            let error = refused_large_ingest(&client, "hold-large").await;
            assert!(
                matches!(&error, sparrow_client::Error::Domain { code, retryable: true, .. }
                    if code == "STORAGE_PRESSURE"),
                "{error}"
            );
            let bytes = vec![b'x'; sparrow_core::INLINE_ARTIFACT_BYTES + 1];
            let receipt = genuine
                .ingest("hold-large", "large", wire::Format::Opaque, &bytes)
                .await
                .unwrap();
            assert_eq!(receipt.byte_length, bytes.len() as u64);
            proxy.abort();
        })
        .await;
}

/// Live input publishes before EOF, recovers the same occurrence after losing its
/// publication reply, and leaves ordinary logs their own admission and worker.
#[tokio::test(flavor = "current_thread")]
async fn bulk_reopens_an_unacknowledged_range_and_publishes_while_input_is_open() {
    use sparrow_client::{
        Endpoint, Format,
        bulk::{BulkConfig, BulkFile, BulkImporter},
    };
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let socket = store.join("rpc.sock");
    let config = write_server_config(dir.path(), &store, &socket);
    // Start has its own readiness deadline. Begin timing replay once the socket is ready.
    let _daemon = start(&config, &socket).await;
    let test = async {
        let backend = connect(&socket).await.unwrap();
        let relay_path = dir.path().join("bulk.sock");
        let (state, proxy) = relay(&relay_path, backend.client.clone());
        state.withhold_publication.set(Some(0));
        let mut cfg = BulkConfig::new(Endpoint::Unix(relay_path), dir.path().join("bulk"));
        cfg.staged_bytes = 32;
        cfg.range_bytes = 16;
        let bulk = BulkImporter::new(cfg).unwrap();
        let mut job = bulk
            .open("input-17", "bulk-stream", Format::Log)
            .await
            .unwrap();
        let (mut write, mut read) = tokio::io::duplex(32);
        write.write_all(b"head\n\xffwait").await.unwrap();
        {
            let staging = job.stage_stream(0, &mut read);
            tokio::pin!(staging);
            tokio::select! {r=&mut staging=>panic!("input closed before publication: {r:?}"),
            ()=state.first_accepted.notified()=>{}}
        }
        let held = state.accepted.borrow().clone().unwrap();
        let delivery = sparrow_client::Delivery::start_async(
            sparrow_client::DeliveryConfig::new(&socket, "bulk-operational")
                .with_quarantine_dir(dir.path().join("quarantine")),
        )
        .await
        .unwrap();
        admit(
            &delivery,
            delivery_event("progress during bulk publication"),
        );
        assert_eq!(
            delivery
                .shutdown_async(Duration::from_secs(5))
                .await
                .unwrap()
                .durable_events,
            1
        );
        job.close().await.unwrap();
        let mut job = bulk
            .open("input-17", "bulk-stream", Format::Log)
            .await
            .unwrap();
        assert_eq!(job.progress().borrow().staged, 10);
        write.write_all(b"!").await.unwrap();
        drop(write);
        job.stage_stream(10, &mut read).await.unwrap();
        let summary = job.finish().await.unwrap();
        assert_eq!((summary.bytes, summary.ranges), (11, 2));
        let job = bulk
            .open("input-17", "bulk-stream", Format::Log)
            .await
            .unwrap();
        let first = job.receipt(0).await.unwrap();
        let second = job.receipt(1).await.unwrap();
        assert_eq!(first.artifact_id, held.id);
        assert_eq!(
            (first.start, first.end, second.start, second.end),
            (0, 5, 5, 11)
        );
        let client = sparrow_client::Client::connect(&socket).await.unwrap();
        assert_eq!(
            client.bytes(&first.artifact_id, 0, 5).await.unwrap(),
            b"head\n"
        );
        assert_eq!(
            client.bytes(&second.artifact_id, 0, 6).await.unwrap(),
            b"\xffwait!"
        );
        let r = backend
            .client
            .status_request()
            .send()
            .promise
            .await
            .unwrap();
        assert_eq!(
            rpc_ok(r.get().unwrap().get_result().unwrap()).get_live_records(),
            4
        );
        job.close().await.unwrap();
        // An unchanged completed file can be larger than the available disk credit.
        let path = dir.path().join("complete.bin");
        let data: Vec<u8> = (0..145).collect();
        std::fs::write(&path, &data).unwrap();
        let file = BulkFile {
            id: "large-input".into(),
            source: "bulk-file".into(),
            format: Format::Opaque,
            path: path.clone(),
        };
        let collection = bulk.import_files([file.clone()]);
        futures::pin_mut!(collection);
        let (_, result) = futures::StreamExt::next(&mut collection).await.unwrap();
        let result = result.unwrap();
        assert!(result.ranges > 1);
        let job = bulk
            .open(&file.id, &file.source, file.format)
            .await
            .unwrap();
        let progress = job.progress().borrow().clone();
        assert!(progress.first_local_range > 0 && progress.last_window.is_some());
        assert!(
            job.receipt(0).await.is_err(),
            "published windows release their local receipt rows"
        );
        let mut page = Some(result.artifact_id.clone());
        let mut groups = Vec::new();
        while let Some(id) = page {
            let artifact = client.artifact(&id).await.unwrap();
            let bytes = client
                .bytes(&id, 0, artifact.byte_length as u32)
                .await
                .unwrap();
            let value =
                purrdf_lex::json::read_slice(&bytes, purrdf_lex::json::Limits::default()).unwrap();
            assert_eq!(value["schema"].as_str(), Some("sparrow.bulk-window/1"));
            assert_eq!(value["complete"].as_bool(), Some(groups.is_empty()));
            let mut group = Vec::new();
            for part in value["parts"].as_array().unwrap() {
                let bytes = client
                    .bytes(
                        part["artifact"].as_str().unwrap(),
                        0,
                        part["length"].as_u64().unwrap() as u32,
                    )
                    .await
                    .unwrap();
                group.extend(bytes);
            }
            groups.push(group);
            page = value["previous"].as_str().map(str::to_owned);
        }
        let recovered: Vec<u8> = groups.into_iter().rev().flatten().collect();
        assert_eq!(recovered, data);
        assert_eq!(std::fs::read(path).unwrap(), data);
        job.close().await.unwrap();
        let offline_socket = dir.path().join("late.sock");
        let offline = BulkImporter::new(BulkConfig::new(
            Endpoint::Unix(offline_socket.clone()),
            dir.path().join("disconnected"),
        ))
        .unwrap();
        let snapshot = dir.path().join("snapshot.log");
        std::fs::write(&snapshot, b"offline input").unwrap();
        let mut job = offline
            .open("snapshot", "offline-file", Format::Log)
            .await
            .unwrap();
        job.stage_file(&snapshot).await.unwrap();
        let p = job.progress().borrow().clone();
        assert_eq!((p.eof, p.staged, p.confirmed), (true, 13, 0));
        job.close().await.unwrap();
        std::fs::write(&snapshot, b"caller changed the original").unwrap();
        let (_, late) = relay(&offline_socket, backend.client.clone());
        let proof = offline
            .import_file(&BulkFile {
                id: "snapshot".into(),
                source: "offline-file".into(),
                format: Format::Log,
                path: snapshot,
            })
            .await
            .unwrap();
        assert_eq!(
            client.bytes(&proof.artifact_id, 0, 13).await.unwrap(),
            b"offline input"
        );
        // A certified single range also finishes if EOF arrives after restart, offline.
        let mut job = offline.open("sealed", "pipe", Format::Log).await.unwrap();
        let mut progress = job.progress();
        let (mut write, mut read) = tokio::io::duplex(16);
        write.write_all(b"sole\n").await.unwrap();
        {
            let staging = job.stage_stream(0, &mut read);
            tokio::pin!(staging);
            tokio::select! {
                result = &mut staging => panic!("input ended before durable receipt: {result:?}"),
                confirmed = progress.wait_for(|p| p.confirmed == 5) => drop(confirmed.unwrap()),
            }
        }
        let receipt = job.receipt(0).await.unwrap();
        job.close().await.unwrap();
        let unavailable = BulkImporter::new(BulkConfig::new(
            Endpoint::Unix(dir.path().join("absent.sock")),
            dir.path().join("disconnected"),
        ))
        .unwrap();
        let mut job = unavailable
            .open("sealed", "pipe", Format::Log)
            .await
            .unwrap();
        job.stage_stream(5, tokio::io::empty()).await.unwrap();
        assert_eq!(job.finish().await.unwrap().artifact_id, receipt.artifact_id);
        late.abort();
        proxy.abort();
    };
    tokio::task::LocalSet::new()
        .run_until(tokio::time::timeout(Duration::from_secs(30), test))
        .await
        .expect("bulk replay timed out after daemon readiness");
}

/// The CLI immediately drains a closed producer with its persistent identity through
/// producer-profile discovery. An active journal and a misspelled directory fail closed.
#[tokio::test(flavor = "current_thread")]
async fn cli_drains_only_an_existing_inactive_producer_spool() {
    use sparrow_client::{Delivery, DeliveryConfig, Endpoint, SpoolConfig};
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let socket = store.join("rpc.sock");
        let config = write_server_config(dir.path(), &store, &socket);
        let _daemon = start(&config, &socket).await;
        let backend = connect(&socket).await.unwrap();
        let proxy_socket = dir.path().join("profile.sock");
        let (state, proxy) = relay(&proxy_socket, backend.client.clone());
        state.profile.set(Some((true, 256)));
        state.drop_first.set(false);
        let drain = |path: &Path| {
            tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&proxy_socket)
                .arg("spool-drain")
                .arg(path)
                .args(["--timeout-secs", "10"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .admitted_spawn()
                .unwrap()
        };
        let path = dir.path().join("private");
        let missing = drain(&path).wait_with_output().await.unwrap();
        assert!(!missing.status.success() && !path.exists());
        assert!(String::from_utf8_lossy(&missing.stderr).contains("cannot drain spool"));
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        std::fs::File::create(path.join("LOCK")).unwrap();
        let no_header = drain(&path).wait_with_output().await.unwrap();
        assert!(!no_header.status.success() && !path.join("HEADER").exists());
        let offline = DeliveryConfig::lossless(
            Endpoint::Unix(dir.path().join("absent.sock")),
            "cli-source",
            SpoolConfig::new(&path),
        );
        let producer = Delivery::start_async(offline).await.unwrap();
        producer.ready().await.unwrap();
        let accepted = spooled(
            producer
                .send_with_token(delivery_event("kept"), b"cursor")
                .await
                .unwrap(),
        );
        let locked = drain(&path).wait_with_output().await.unwrap();
        assert!(!locked.status.success());
        assert!(String::from_utf8_lossy(&locked.stderr).contains("already open"));
        producer.close_local(Duration::from_secs(10)).await.unwrap();
        for _ in 0..2 {
            let drained = drain(&path).wait_with_output().await.unwrap();
            assert!(drained.status.success(), "{drained:?}");
            let proof = purrdf_lex::json::read_slice(&drained.stdout, Default::default()).unwrap();
            assert_eq!(proof["durable_sequence"].as_str(), Some("1"));
            assert_eq!(
                proof["client_instance"].as_str(),
                Some(thin_rust_hex::encode(&accepted.client_instance).as_str())
            );
        }
        let calls = state.calls.borrow();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].source, "cli-source");
        assert_eq!(calls[0].client_instance, accepted.client_instance);
        proxy.abort();
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// A durable reply lost before a daemon restart keeps its sealed identity. A permanent
/// refusal then suspends retries through appends and flushes until explicit operator retry.
#[tokio::test(flavor = "current_thread")]
async fn sealed_spool_holds_across_fences_and_retries_the_original_receipt_after_restart() {
    use sparrow_client::{Delivery, DeliveryConfig, Endpoint, Error, FlushError, SpoolConfig};
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let socket = store.join("rpc.sock");
        let server = write_server_config(dir.path(), &store, &socket);
        let daemon = start(&server, &socket).await;
        let proxy_socket = dir.path().join("relay.sock");
        let backend = connect(&socket).await.unwrap();
        let (state, proxy) = relay(&proxy_socket, backend.client.clone());
        let config = DeliveryConfig::lossless(
            Endpoint::Unix(proxy_socket),
            "sealed-restart",
            SpoolConfig::new(dir.path().join("private")),
        )
        .with_test_timing(
            Duration::from_millis(20),
            Duration::from_millis(30),
            Duration::from_millis(30),
        );
        let deadline = FAST_WAIT;
        let delivery = Delivery::start_async(config.clone()).await.unwrap();
        delivery.ready().await.unwrap();
        delivery
            .send_with_token(delivery_event("lost reply"), b"one")
            .await
            .unwrap();
        tokio::time::timeout(deadline, state.first_accepted.notified())
            .await
            .expect("the first batch was not accepted before the hang guard");
        delivery.close_local(deadline).await.unwrap();
        drop(backend);
        drop(daemon);
        let _daemon = start(&server, &socket).await;
        let restarted = connect(&socket).await.unwrap();
        *state.backend.borrow_mut() = restarted.client.clone();
        state.refusals.borrow_mut().push_back(("CONFLICT", false));
        state.profile.set(Some((true, 256)));
        state.artifact_limits.set(Some((256, 1)));
        let delivery = Delivery::start_async(config.clone()).await.unwrap();
        delivery.ready().await.unwrap();
        let short = Duration::from_millis(350);
        assert!(matches!(
            delivery.flush_async(short).await,
            Err(FlushError::TimedOut(_))
        ));
        let stats = stats_where(&delivery, "the immutable batch refusal recorded", |stats| {
            matches!(stats.last_transient_failure.as_deref(), Some(Error::Unsupported(message)) if message.contains("immutable batch"))
        })
        .await;
        assert!(stats.held.is_none());
        assert_eq!(state.calls.borrow().len(), 1);
        state.artifact_limits.set(None);
        assert!(matches!(
            delivery.flush_async(short).await,
            Err(FlushError::TimedOut(_))
        ));
        stats_where(&delivery, "the CONFLICT hold recorded", |stats| {
            matches!(stats.held.as_deref(), Some(Error::Domain { code, .. }) if code == "CONFLICT")
        })
        .await;
        delivery
            .send_with_token(delivery_event("held intake"), b"two")
            .await
            .unwrap();
        assert!(matches!(
            delivery.flush_async(short).await,
            Err(FlushError::TimedOut(_))
        ));
        assert_eq!(state.calls.borrow().len(), 2);
        let checkpoint = dir.path().join("private/HEADER.new");
        *state.obstruct_checkpoint.borrow_mut() = Some(checkpoint.clone());
        delivery.retry_held();
        tokio::time::timeout(deadline, state.first_accepted.notified())
            .await
            .expect("the retried batch was not accepted before the hang guard");
        state.refuse_discovery.set(true);
        assert!(matches!(
            delivery.flush_async(short).await,
            Err(FlushError::TimedOut(_))
        ));
        stats_where(&delivery, "the obstructed checkpoint recorded", |stats| {
            matches!(stats.last_transient_failure.as_deref(), Some(Error::Io(_)))
        })
        .await;
        std::fs::remove_dir(checkpoint).unwrap();
        // Only the second batch still needs the daemon. The first checkpoints offline
        // using its already certified receipt, even when a new discovery is refused.
        assert!(matches!(
            delivery.flush_async(short).await,
            Err(FlushError::TimedOut(_))
        ));
        stats_where(&delivery, "the first batch checkpointed offline", |stats| {
            stats
                .spool
                .as_ref()
                .is_some_and(|spool| spool.confirmed_token == b"one")
        })
        .await;
        assert_eq!(delivery.confirmed_token().unwrap(), b"one");
        assert_eq!(state.calls.borrow().len(), 3);
        state.refuse_discovery.set(false);
        assert_eq!(
            delivery
                .shutdown_async(deadline)
                .await
                .unwrap()
                .durable_events,
            2
        );
        assert_eq!(delivery.confirmed_token().unwrap(), b"two");
        assert_eq!(delivery.stats().unwrap().spool.unwrap().bytes, 0);
        drop(delivery);
        let empty = Delivery::start(config.clone()).unwrap();
        assert_eq!(empty.shutdown(deadline).unwrap().durable_events, 2);
        drop(empty);
        Delivery::start(config)
            .unwrap()
            .close_local(deadline)
            .await
            .unwrap();
        let calls = state.calls.borrow();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[0], calls[1]);
        assert_eq!(calls[0], calls[2]);
        assert_eq!(
            cli(&socket, &["status"])["live_records"].as_str(),
            Some("2")
        );
        proxy.abort();
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// A daemon, its private socket and its store id.
type NamedDaemon = (Daemon, std::path::PathBuf, String);

/// Timing that keeps a producer's retries short.
fn quick(config: sparrow_client::DeliveryConfig) -> sparrow_client::DeliveryConfig {
    config.with_test_timing(
        Duration::from_secs(2),
        Duration::from_millis(20),
        Duration::from_millis(20),
    )
}

/// Two daemons and a closed spool in `dir/private` bound to the first one's store. The spool holds
/// a sealed batch of one event, which that store accepted without its reply arriving, and one
/// event that was never sent. One earlier event is confirmed.
async fn spool_of_a_replaced_store(dir: &Path) -> [NamedDaemon; 2] {
    use sparrow_client::{Delivery, DeliveryConfig, Endpoint, SpoolConfig};
    let mut daemons = Vec::new();
    for name in ["first", "second"] {
        let home = dir.join(name);
        std::fs::create_dir(&home).unwrap();
        let store = home.join("store");
        let socket = store.join("rpc.sock");
        let config = write_server_config(&home, &store, &socket);
        let daemon = start(&config, &socket).await;
        let id = cli(&socket, &["status"])["store_id"]
            .as_str()
            .unwrap()
            .to_owned();
        daemons.push((daemon, socket, id));
    }
    let proxy_socket = dir.join("relay.sock");
    let backend = connect(&daemons[0].1).await.unwrap();
    let (state, proxy) = relay(&proxy_socket, backend.client.clone());
    state.drop_first.set(false);
    let delivery = Delivery::start_async(quick(DeliveryConfig::lossless(
        Endpoint::Unix(proxy_socket),
        "producer-of-a-replaced-store",
        SpoolConfig::new(dir.join("private")),
    )))
    .await
    .unwrap();
    let send = async |text: &str, token: &[u8]| {
        delivery
            .send_with_token(delivery_event(text), token)
            .await
            .unwrap();
    };
    send("confirmed by the first store", b"one").await;
    delivery.flush_async(FAST_WAIT).await.unwrap();
    state.drop_first.set(true);
    send("accepted, reply lost", b"two").await;
    tokio::time::timeout(FAST_WAIT, state.first_accepted.notified())
        .await
        .expect("the second batch was not accepted before the hang guard");
    state.refuse_discovery.set(true);
    send("never sent", b"three").await;
    delivery.close_local(FAST_WAIT).await.unwrap();
    proxy.abort();
    daemons.try_into().ok().expect("two daemons")
}

/// INVARIANT: a producer whose store was replaced delivers to the store that answers its socket
/// without a call, with the batch of uncertain delivery sent again. A producer that names the
/// replaced store as its expected store sends nothing to the new one.
#[tokio::test(flavor = "current_thread")]
async fn a_producer_moves_its_spool_to_the_store_that_replaced_its_own() {
    use sparrow_client::{Delivery, DeliveryConfig, Endpoint, Error, Expect, SpoolConfig};
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let [(_first, _, first_id), (_second, socket, _)] =
            spool_of_a_replaced_store(dir.path()).await;
        let config = quick(DeliveryConfig::lossless(
            Endpoint::Unix(socket.clone()),
            "producer-of-a-replaced-store",
            SpoolConfig::new(dir.path().join("private")),
        ));
        let live = || {
            cli(&socket, &["status"])["live_records"]
                .as_str()
                .unwrap()
                .to_owned()
        };

        let mut pinned = config.clone();
        pinned.expect = Some(Expect::store(&first_id));
        let delivery = Delivery::start_async(pinned).await.unwrap();
        stats_where(&delivery, "the replaced store refused", |stats| {
            matches!(stats.last_transient_failure.as_deref(), Some(Error::Domain { code, .. }) if code == "INSTANCE_MISMATCH")
        })
        .await;
        delivery.close_local(FAST_WAIT).await.unwrap();
        assert_eq!(live(), "0");

        let delivery = Delivery::start_async(config).await.unwrap();
        let watermark = delivery.shutdown_async(FAST_WAIT).await.unwrap();
        assert_eq!(watermark.durable_sequence, 3);
        assert_eq!(live(), "2");
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// INVARIANT: adoption delivers the spool of an exited producer to the store that replaced the
/// spool's own, and removes it once that store confirms every record.
#[tokio::test(flavor = "current_thread")]
async fn adoption_delivers_an_orphaned_spool_of_a_replaced_store() {
    use sparrow_client::{Endpoint, SpoolAdoption, adopt_spool};
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let [_first, (_second, socket, _)] = spool_of_a_replaced_store(dir.path()).await;
        let spool = dir.path().join("private");
        let outcome = adopt_spool(Endpoint::Unix(socket.clone()), &spool)
            .await
            .unwrap();
        assert_eq!(outcome, SpoolAdoption::Removed);
        assert!(!spool.exists());
        let status = cli(&socket, &["status"]);
        assert_eq!(status["live_records"].as_str(), Some("2"));
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// INVARIANT: `spool-drain --store` moves a spool with a sealed batch from a replaced store to
/// the store it names, once per unconfirmed event and from a sequence above one. An endpoint that
/// answers as another store leaves the checkpoint as it was. A drain that names no store sends
/// nothing to another store.
#[tokio::test(flavor = "current_thread")]
async fn spool_drain_moves_a_sealed_spool_to_the_store_it_names() {
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let [(_first, first, first_id), (_second, second, second_id)] =
            &spool_of_a_replaced_store(dir.path()).await;
        let path = dir.path().join("private");

        let drain = async |options: &[&str]| {
            tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(second)
                .arg("spool-drain")
                .arg(&path)
                .args(options)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .admitted_spawn()
                .unwrap()
                .wait_with_output()
                .await
                .unwrap()
        };
        let checkpoint = std::fs::read(path.join("HEADER")).unwrap();
        let refused = drain(&["--store", first_id, "--timeout-secs", "10"]).await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("INSTANCE_MISMATCH"));
        assert_eq!(std::fs::read(path.join("HEADER")).unwrap(), checkpoint);
        let unnamed = drain(&["--timeout-secs", "1"]).await;
        assert!(!unnamed.status.success(), "{unnamed:?}");
        assert_eq!(cli(second, &["status"])["live_records"].as_str(), Some("0"));
        for _ in 0..2 {
            let drained = drain(&["--store", second_id, "--timeout-secs", "10"]).await;
            assert!(drained.status.success(), "{drained:?}");
            let proof = purrdf_lex::json::read_slice(&drained.stdout, Default::default()).unwrap();
            assert_eq!(proof["durable_sequence"].as_str(), Some("3"));
            let status = cli(second, &["status"]);
            assert_eq!(status["live_records"].as_str(), Some("2"));
        }
        // The first store holds the sealed batch too: that is the documented consequence.
        assert_eq!(cli(first, &["status"])["live_records"].as_str(), Some("2"));
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// A newer daemon can acquire the producer profile while a worker is running. Limits apply
/// before first dispatch and a lost durable reply keeps its exact request across lower limits.
#[tokio::test(flavor = "current_thread")]
async fn missing_producer_profile_resumes_with_negotiated_limits_and_immutable_retries() {
    use sparrow_client::{
        Client, Delivery, DeliveryConfig, Endpoint, Error, FlushError, PRODUCER_PROFILE,
    };
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("store");
        let socket = store_path.join("rpc.sock");
        let config = write_server_config(dir.path(), &store_path, &socket);
        let _daemon = start(&config, &socket).await;
        let backend = connect(&socket).await.unwrap();
        let proxy_socket = dir.path().join("relay.sock");
        let endpoint = Endpoint::Unix(proxy_socket.clone());
        let (state, proxy) = relay(&proxy_socket, backend.client.clone());
        state.profile.set(Some((false, 2)));
        state.refuse_discovery.set(true);
        state.drop_first.set(false);
        let mut config = DeliveryConfig::new(&proxy_socket, "profile-upgrade")
            .with_quarantine_dir(dir.path().join("quarantine"));
        config.batch_events = 4;
        config.rpc_timeout = Duration::from_millis(250);
        let config = config.with_test_timing(
            Duration::from_millis(20),
            Duration::from_millis(50),
            Duration::from_millis(50),
        );
        let delivery = Delivery::start(config.clone()).unwrap();
        for _ in 0..5 {
            admit(&delivery, delivery_event("queued across upgrade"));
        }
        let deadline = FAST_WAIT;
        tokio::time::timeout(deadline, state.discovered.notified())
            .await
            .expect("the producer did not discover the profile before the hang guard");
        let held = delivery.flush_async(Duration::from_millis(250)).await;
        assert!(matches!(held, Err(FlushError::TimedOut(_))));
        let stats = stats_where(&delivery, "the refused discovery recorded", |stats| {
            matches!(stats.last_transient_failure.as_deref(),
                Some(Error::Domain { code, .. }) if code == "INVALID_ARGUMENT")
        })
        .await;
        assert_eq!(stats.quarantined_events, 0);
        assert!(state.calls.borrow().is_empty());
        state.refuse_discovery.set(false);
        let timeout = delivery.flush_async(Duration::from_millis(250)).await;
        assert!(matches!(timeout, Err(FlushError::TimedOut(_))));
        let stats = stats_where(
            &delivery,
            "the missing producer profile recorded",
            |stats| {
                matches!(
                    stats.last_transient_failure.as_deref(),
                    Some(Error::Unsupported(PRODUCER_PROFILE))
                )
            },
        )
        .await;
        assert!(stats.terminal_failure.is_none());
        assert!(state.calls.borrow().is_empty());

        // Make the first negotiated batch lose its durable reply.
        state.drop_first.set(true);
        state.profile.set(Some((true, 2)));
        let strict = Client::connect_endpoint(&endpoint).await;
        assert!(matches!(strict, Err(Error::Unsupported(_))));
        let (watermark, first_accepted) = tokio::join!(
            delivery.flush_async(deadline),
            tokio::time::timeout(deadline, state.first_accepted.notified()),
        );
        first_accepted.expect("the first negotiated batch did not reach durable acceptance");
        assert_eq!(watermark.unwrap().durable_events, 5);
        let (initial_attempts, mut oversized) = {
            let attempts = state.calls.borrow();
            assert!(attempts.len() >= 4);
            assert_eq!(attempts[0], attempts[1]);
            let mut batches: Vec<_> = attempts.iter().collect();
            batches.dedup();
            let sizes: Vec<_> = batches.iter().map(|call| call.events.len()).collect();
            assert_eq!(sizes, [1, 2, 2]);
            (attempts.len(), (*batches[1]).clone())
        };
        let direct = Client::connect_producer(&endpoint).await.unwrap();
        let mut extra = oversized.events[1].clone();
        extra.sequence += 1;
        oversized.events.push(extra);
        assert!(matches!(
            direct.events(&oversized).await,
            Err(Error::InvalidArgument(_))
        ));
        let read = direct.bytes("artifact:example", 0, 1).await;
        assert!(matches!(read, Err(Error::Unsupported(_))));
        assert_eq!(state.calls.borrow().len(), initial_attempts);

        state.drop_first.set(true);
        for _ in 0..2 {
            admit(&delivery, delivery_event("unknown durable reply"));
        }
        tokio::time::timeout(deadline, state.first_accepted.notified())
            .await
            .expect("the first batch was not accepted before the hang guard");
        // The record cap lowers the effective count while the event cap remains two.
        state.artifact_limits.set(Some((1, u64::MAX)));
        let held = delivery.flush_async(Duration::from_secs(1)).await;
        assert!(matches!(held, Err(FlushError::TimedOut(_))));
        let stats = stats_where(&delivery, "the immutable batch refusal recorded", |stats| {
            matches!(stats.last_transient_failure.as_deref(),
                Some(Error::Unsupported(message)) if message.contains("immutable batch"))
        })
        .await;
        assert_eq!(stats.quarantined_events, 0);
        // The relay does not enforce the lowered ceiling, so the call count at the refusal is the
        // baseline: a loaded host can let the producer retry the identical batch before the ceiling
        // is set, but once the refusal is recorded the producer sends nothing more until the ceiling
        // is lifted. Every attempt is checked to be the same batch below.
        let calls_at_refusal = state.calls.borrow().len();
        assert!(calls_at_refusal > initial_attempts);
        let held = delivery.flush_async(Duration::from_secs(1)).await;
        assert!(matches!(held, Err(FlushError::TimedOut(_))));
        assert_eq!(state.calls.borrow().len(), calls_at_refusal);
        state.artifact_limits.set(None);
        let watermark = delivery.shutdown_async(deadline).await.unwrap();
        assert_eq!(watermark.durable_events, 7);
        let settled_attempts = {
            let calls = state.calls.borrow();
            let (first, retries) = calls[initial_attempts..].split_first().unwrap();
            assert!(!retries.is_empty());
            assert!(retries.iter().all(|attempt| attempt == first));
            calls.len()
        };
        let status = backend
            .client
            .status_request()
            .send()
            .promise
            .await
            .unwrap();
        assert_eq!(
            rpc_ok(status.get().unwrap().get_result().unwrap()).get_live_records(),
            7
        );
        // A pristine event whose actual JSONL exceeds the independently lowered inline
        // byte ceiling is rejected locally and saved, without an RPC.
        state.artifact_limits.set(Some((256, 1)));
        let delivery = Delivery::start(config).unwrap();
        admit(
            &delivery,
            delivery_event("larger than the artifact ceiling"),
        );
        let settled = delivery.shutdown_async(deadline).await;
        assert!(
            matches!(settled, Err(FlushError::Dropped(value)) if value.quarantined_before_fence == 1)
        );
        assert_eq!(state.calls.borrow().len(), settled_attempts);
        proxy.abort();
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

#[tokio::test(flavor = "current_thread")]
async fn opened_completed_file_upload_keeps_claimed_generation_and_replacement_path() {
    use std::io::{Read, Seek, SeekFrom};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let original = dir.path().join("producer.jsonl");
            let claimed = dir.path().join("claimed.jsonl");
            let bytes = b"{\"message\":\"opened source generation\"}\n";
            std::fs::write(&original, bytes).unwrap();
            std::fs::rename(&original, &claimed).unwrap();
            let mut file = sparrow_client::open_completed_file(&claimed).unwrap();
            let identity =
                sparrow_client::CompletedFileIdentity::capture(&file.metadata().unwrap());
            std::fs::write(&original, b"replacement generation\n").unwrap();
            file.seek(SeekFrom::Start(7)).unwrap(); // Upload must start at byte zero.
            let receipt = client
                .import_open_file(
                    "descriptor-source",
                    "descriptor",
                    wire::Format::Jsonl,
                    &mut file,
                )
                .await
                .unwrap();
            assert_eq!(receipt.byte_length, bytes.len() as u64);
            assert_eq!(receipt.durability, wire::Durability::Durable);
            assert_eq!(
                file.stream_position().unwrap(),
                7,
                "upload preserves the caller's cursor"
            );
            assert_eq!(
                receipt.payload_id,
                format!(
                    "blake3:{}",
                    thin_rust_hex::encode(thin_rust_blake3::hash(bytes).as_bytes())
                )
            );
            identity.require(&file).unwrap();
            file.seek(SeekFrom::Start(0)).unwrap();
            let mut preserved = Vec::new();
            file.read_to_end(&mut preserved).unwrap();
            assert_eq!(preserved, bytes);
            let retry = client
                .import_open_file(
                    "descriptor-source",
                    "descriptor",
                    wire::Format::Jsonl,
                    &mut file,
                )
                .await
                .unwrap();
            assert_eq!(retry, receipt);
            assert_eq!(file.stream_position().unwrap(), bytes.len() as u64);
            assert_eq!(std::fs::read(&claimed).unwrap(), bytes);
            assert_eq!(
                std::fs::read(&original).unwrap(),
                b"replacement generation\n"
            );
            let mut request = client.capability().bytes_read_request();
            let mut query = request.get().init_request();
            let mut evidence = query.reborrow().init_evidence();
            evidence.set_store_id(&receipt.store_id);
            evidence.set_artifact(&receipt.id);
            query.set_length(bytes.len() as u32);
            let response = request.send().promise.await.unwrap();
            assert_eq!(
                rpc_ok(response.get().unwrap().get_result().unwrap())
                    .get_data()
                    .unwrap(),
                bytes
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn producer_receipt_mismatch_never_certifies_or_retires_pending_input() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let genuine = sparrow_client::Client::connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("proxy.sock");
            let (state, proxy) = relay(&proxy_socket, genuine.capability().clone());
            state.drop_first.set(false);
            state.corrupt_receipt.set(true);
            let client = sparrow_client::Client::connect(&proxy_socket)
                .await
                .unwrap();
            assert!(matches!(
                client
                    .ingest("bad-direct-reply", "direct", wire::Format::Json, b"{}")
                    .await,
                Err(sparrow_client::Error::Protocol(_))
            ));
            let mut event = delivery_event("wrong receipt evidence");
            event.sequence = 1;
            let batch = sparrow_client::EventBatch {
                request_id: "bad-events-reply".into(),
                source: "events".into(),
                client_instance: [8; 16],
                events: vec![event],
            };
            assert!(matches!(
                client.events(&batch).await,
                Err(sparrow_client::Error::Protocol(_))
            ));
            let input = dir.path().join("source.json");
            std::fs::write(&input, b"{}").unwrap();
            genuine
                .ingest("bad-file-retry", "file", wire::Format::Json, b"{}")
                .await
                .unwrap();
            assert!(matches!(
                client
                    .import_file("bad-file-retry", "file", wire::Format::Json, &input)
                    .await,
                Err(sparrow_client::Error::Protocol(_))
            ));
            assert!(matches!(
                client
                    .import_file("bad-staging-reply", "file", wire::Format::Json, &input)
                    .await,
                Err(sparrow_client::Error::Protocol(_))
            ));
            assert_eq!(std::fs::read(&input).unwrap(), b"{}");
            // Mutation after the accepted-retry reply must also refuse source certification.
            std::fs::write(&input, b"initial").unwrap();
            genuine
                .ingest(
                    "late-source-change",
                    "changing-file",
                    wire::Format::Opaque,
                    b"initial",
                )
                .await
                .unwrap();
            state.corrupt_receipt.set(false);
            *state.mutate_file.borrow_mut() = Some(input.clone());
            assert!(matches!(
                client
                    .import_file(
                        "late-source-change",
                        "changing-file",
                        wire::Format::Opaque,
                        &input
                    )
                    .await,
                Err(sparrow_client::Error::InvalidArgument(_))
            ));
            assert_eq!(std::fs::read(&input).unwrap(), b"changed");
            *state.mutate_file.borrow_mut() = None;
            std::fs::write(&input, b"initial").unwrap();
            state.corrupt_publication.set(true);
            // The publication committed but its reply is unusable: the cancel is answered
            // CONFLICT, so the genuine receipt is retrieved instead of an error.
            let retrieved = client
                .import_file(
                    "bad-publication-reply",
                    "publication",
                    wire::Format::Opaque,
                    &input,
                )
                .await
                .unwrap();
            assert_eq!(std::fs::read(&input).unwrap(), b"initial");
            let committed = genuine
                .ingest(
                    "bad-publication-reply",
                    "publication",
                    wire::Format::Opaque,
                    b"initial",
                )
                .await
                .unwrap();
            assert_eq!(committed.id, retrieved.id);
            assert_eq!(committed.durability, wire::Durability::Durable);
            state.corrupt_publication.set(false);
            *state.mutate_published_file.borrow_mut() = Some(input.clone());
            assert!(matches!(
                client
                    .import_file(
                        "late-publication-change",
                        "publication-change",
                        wire::Format::Opaque,
                        &input
                    )
                    .await,
                Err(sparrow_client::Error::InvalidArgument(_))
            ));
            assert_eq!(std::fs::read(&input).unwrap(), b"changed");
            let committed = genuine
                .ingest(
                    "late-publication-change",
                    "publication-change",
                    wire::Format::Opaque,
                    b"initial",
                )
                .await
                .unwrap();
            assert_eq!(committed.durability, wire::Durability::Durable);
            *state.mutate_published_file.borrow_mut() = None;
            state.corrupt_receipt.set(true);
            // Production refuses a sub-second flush interval; this test needs a prompt batch.
            let fast = sparrow_client::DeliveryConfig::new(proxy_socket, "pending-receipt")
                .with_quarantine_dir(dir.path().join("quarantine"));
            let (retry, retry_max) = (fast.retry_interval, fast.retry_max_interval);
            let delivery = sparrow_client::Delivery::start(fast.with_test_timing(
                Duration::from_millis(10),
                retry,
                retry_max,
            ))
            .unwrap();
            admit(&delivery, delivery_event("must retain unknown body"));
            // INVARIANT (#448): a receipt that contradicts the request is a hold, not the end of
            // delivery: the batch stays pending and is retried under its identity, the failure
            // shows as the latest transient failure, and delivery completes when the daemon
            // answers truthfully again.
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                let stats = delivery.stats().unwrap();
                if stats.retries >= 2 && stats.last_transient_failure.is_some() {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "receipt mismatch must be a visible hold"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let statistics = delivery.stats().unwrap();
            assert!(statistics.terminal_failure.is_none() && statistics.running);
            assert_eq!(statistics.durable_events, 0);
            assert_eq!(statistics.pending_events, 1);
            assert!(delivery.pending_batch().unwrap().is_some());
            state.corrupt_receipt.set(false);
            let watermark = delivery_barrier(&delivery, false, Duration::from_secs(3))
                .await
                .expect("delivery completes once the receipt is truthful");
            assert_eq!(watermark.durable_events, 1);
            proxy.abort();
            let _ = proxy.await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn buffered_rpc_flush_sdk_cli_mcp_and_recovery_preserve_occurrence_identity() {
    use sparrow_client::ArtifactReceipt;

    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("store");
        let socket = store_path.join("rpc.sock");
        let config = write_server_config(dir.path(), &store_path, &socket);
        let original = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, format!("{original}\nbuffered_flush_interval_ms = 60000\n")).unwrap();
        let daemon = start(&config, &socket).await;
        let client = sparrow_client::Client::connect(&socket).await.unwrap();
        assert_eq!(client.discovery().flush_interval_ms, 60000);
        let submit = || client.ingest_with_durability(
            "buffered-rpc", "buffered-sdk", wire::Format::Json,
            br#"{"message":"explicit flush evidence"}"#, wire::Durability::Buffered,
        );
        let first = submit().await.unwrap();
        assert_eq!(first.durability, wire::Durability::Buffered);
        let fence = first.buffered_through.clone().unwrap();
        // The maintenance worker can flush between observations. Only the receipt's
        // durability and watermark may change, and only in the durable direction.
        let assert_replay = |previous: &ArtifactReceipt, next: &ArtifactReceipt| {
            let mut expected = previous.clone();
            if next.durability == wire::Durability::Durable {
                expected.durability = wire::Durability::Durable;
                expected.buffered_through = None;
            }
            assert_eq!(next, &expected);
        };
        let inspected = client.artifact(&first.id).await.unwrap();
        assert_replay(&first, &inspected);
        let replay = submit().await.unwrap();
        assert_replay(&inspected, &replay);
        let reached = client.flush(&fence).await.unwrap();
        assert!(reached.sequence >= fence.sequence);
        let durable = client.artifact(&first.id).await.unwrap();
        assert_eq!(durable.durability, wire::Durability::Durable);
        assert_replay(&replay, &durable);
        let after_flush = submit().await.unwrap();
        assert_eq!(after_flush, durable);
        let mut event = delivery_event("buffered typed event");
        event.sequence = 1;
        let batch = sparrow_client::EventBatch { request_id: "buffered-event".into(),
            source: "buffered-event-sdk".into(), client_instance: [7; 16], events: vec![event] };
        let buffered_event = client.events_with_durability(&batch, wire::Durability::Buffered).await.unwrap();
        assert_eq!(buffered_event.durability, wire::Durability::Buffered);
        let replayed_event = client.events_with_durability(&batch, wire::Durability::Buffered).await.unwrap();
        assert_replay(&buffered_event, &replayed_event);
        // The retry is the buffered receipt unchanged, or the upgraded receipt with its fence
        // cleared: a synchronized write may durably certify a pending buffered write at any
        // time, so `assert_replay` checks each outcome exactly rather than asserting one.
        let durable_event = client.events(&batch).await.unwrap();
        assert_replay(&replayed_event, &durable_event);
        let second = client.ingest_with_durability("buffered-cli", "buffered-sdk", wire::Format::Log,
            b"CLI flush evidence\n", wire::Durability::Buffered).await.unwrap();
        let token = second.buffered_through.unwrap();
        let cli = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
            .arg(&socket).args(["flush", &token.store_id, &token.session_id, &token.sequence.to_string()])
            .stdout(Stdio::piped()).stderr(Stdio::piped()).admitted_spawn().unwrap().wait_with_output().await.unwrap();
        assert!(cli.status.success(), "{}", String::from_utf8_lossy(&cli.stderr));
        assert!(String::from_utf8_lossy(&cli.stdout).contains("\"durability\":\"durable\""));
        assert_eq!(client.artifact(&second.id).await.unwrap().durability, wire::Durability::Durable);
        let third = client.ingest_with_durability("buffered-mcp", "buffered-sdk", wire::Format::Log,
            b"MCP flush evidence\n", wire::Durability::Buffered).await.unwrap();
        let token = third.buffered_through.unwrap();
        let mut mcp = Mcp::start(&socket);
        mcp.initialize(1).await;
        let operation = mcp.tool(2, "flush", purrdf_lex::json::Object::new()
            .with("store_id", token.store_id).with("session_id", token.session_id)
            .with("sequence", token.sequence.to_string()).into()).await;
        assert_eq!(operation["structuredContent"]["durability"].as_str(), Some("durable"));
        mcp.close(true).await;
        assert_eq!(client.artifact(&third.id).await.unwrap().durability, wire::Durability::Durable);
        drop(client);
        drop(daemon); // owned test process is killed/reaped, not gracefully flushed.
        std::fs::remove_file(&socket).unwrap();
        std::fs::write(&config, format!("{original}\nbuffered_flush_interval_ms = 1000\n")).unwrap();
        let restarted = start(&config, &socket).await;
        let recovered = sparrow_client::Client::connect(&socket).await.unwrap();
        assert_eq!(recovered.artifact(&first.id).await.unwrap(), durable);
        assert!(matches!(recovered.flush(&fence).await,
            Err(sparrow_client::Error::Domain { code, retryable: false, .. }) if code == "STALE_WATERMARK"));
        let next = recovered.ingest_with_durability("periodic", "buffered-sdk", wire::Format::Log,
            b"automatic WAL boundary\n", wire::Durability::Buffered).await.unwrap();
        assert_eq!(next.durability, wire::Durability::Buffered);
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if recovered.artifact(&next.id).await.unwrap().durability == wire::Durability::Durable { break; }
            assert!(Instant::now() < deadline, "periodic synchronization did not cover buffered acceptance");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        drop(recovered); drop(restarted);
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn tracing_layer_preserves_types_span_updates_and_durable_drop_accounting() {
    use sparrow_client::FieldValue;
    use tracing_subscriber::prelude::*;
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            let mut config = sparrow_client::DeliveryConfig::new(&proxy_socket, "tracing-layer")
                .with_quarantine_dir(dir.path().join("quarantine"));
            config.flush_interval = Duration::from_secs(60);
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            let output_path = dir.path().join("console.log");
            let console = sparrow_client::Console::with_writers(
                Some(delivery.clone()),
                std::io::sink(),
                std::fs::File::create(&output_path).unwrap(),
                false,
            )
            .unwrap();
            let subscriber =
                tracing_subscriber::registry().with(console.layer().with_span_records());
            let mut stdout_writer = console.writer(sparrow_client::ConsoleStream::Stdout);
            // Separate callback invocations to exercise capture rather than intentionally
            // contending the worker queue. The fence still audits every refused offer.
            let settle = || std::thread::sleep(Duration::from_millis(10));
            settle();
            tracing::subscriber::with_default(subscriber, || {
                let root = tracing::info_span!(parent: None, "root", version = 1_u64);
                settle();
                let entered = root.enter();
                settle();
                let child = tracing::info_span!("child", work = "before");
                settle();
                child.follows_from(&root);
                settle();
                let child_entered = child.enter();
                settle();
                child.record("work", "after");
                settle();
                let error = std::io::Error::other("captured error");
                let error: &(dyn std::error::Error + 'static) = &error;
                let binary: &[u8] = &[0, 255];
                for _ in 0..3 {
                    tracing::warn!(target: "typed.capture", signed = -4_i64, unsigned = u64::MAX,
                    wide_signed = i128::MIN, wide_unsigned = u128::MAX, flag = true,
                    float = f64::from_bits(0x7ff8000000000042), text = "native text",
                    binary, error, debug = ?vec![1, 2], "typed tracing observation");
                    settle();
                }
                tracing::info!(parent: None, explicit_root = true);
                settle();
                let captured = 37;
                sparrow_client::sparrow_eprintln!("console capture {captured}");
                log::Log::log(
                    &console,
                    &log::Record::builder()
                        .target("worker.facade")
                        .level(log::Level::Info)
                        .args(format_args!("Uploaded item"))
                        .key_values(&[("items", u64::MAX)])
                        .build(),
                );
                std::io::Write::write_all(&mut stdout_writer, &[0xff]).unwrap();
                drop(child_entered);
                settle();
                drop(child);
                settle();
                drop(entered);
                settle();
                drop(root);
                settle();
            });
            // Finish the same fragment after the producing span and subscriber have exited.
            std::io::Write::write_all(&mut stdout_writer, b"\n").unwrap();
            let watermark =
                reached_delivery(delivery_barrier(&delivery, true, Duration::from_secs(5)).await);
            let stats = delivery.stats().unwrap();
            assert_eq!(
                stats.offered_events,
                watermark.durable_events + watermark.dropped_before_fence
            );
            {
                let calls = state.calls.borrow();
                let events: Vec<_> = calls.iter().flat_map(|batch| &batch.events).collect();
                assert_eq!(events.len() as u64, watermark.durable_events);
                assert_eq!(
                    events
                        .iter()
                        .filter(
                            |event| event.fields.iter().any(|field| field.name == "message"
                                && field.value == FieldValue::Debug("console capture 37".into()))
                        )
                        .count(),
                    1
                );
                let facade = events
                    .iter()
                    .find(|event| event.target == "worker.facade")
                    .unwrap();
                assert_eq!(facade.context.last().unwrap().name, "child");
                assert!(
                    facade.fields.iter().any(|field| field.name == "items"
                        && field.value == FieldValue::Unsigned(u64::MAX))
                );
                let stdout = events.iter().find(|event| event.name == "stdio").unwrap();
                assert_eq!(stdout.span, facade.span);
                assert!(stdout.fields.iter().any(|field| field.name == "stream"
                    && field.value == FieldValue::Text("stdout".into())));
                assert!(stdout.fields.iter().any(|field| field.name == "message"
                    && field.value == FieldValue::Bytes(vec![0xff, b'\n'])));
                let typed = events
                    .iter()
                    .find(|event| event.target == "typed.capture")
                    .expect("captured typed event");
                assert_eq!(typed.kind, wire::EventKind::Log);
                assert_eq!(typed.level, wire::EventLevel::Warn);
                assert!(typed.event_time > 0);
                let value = |name: &str| {
                    &typed
                        .fields
                        .iter()
                        .find(|field| field.name == name)
                        .unwrap()
                        .value
                };
                assert_eq!(value("signed"), &FieldValue::Signed(-4));
                assert_eq!(value("unsigned"), &FieldValue::Unsigned(u64::MAX));
                assert_eq!(value("wide_signed"), &FieldValue::Signed128(i128::MIN));
                assert_eq!(value("wide_unsigned"), &FieldValue::Unsigned128(u128::MAX));
                assert_eq!(value("flag"), &FieldValue::Boolean(true));
                assert_eq!(value("float"), &FieldValue::Float64Bits(0x7ff8000000000042));
                assert_eq!(value("text"), &FieldValue::Text("native text".into()));
                assert_eq!(value("binary"), &FieldValue::Bytes(vec![0, 255]));
                assert_eq!(value("error"), &FieldValue::Error("captured error".into()));
                assert_eq!(value("debug"), &FieldValue::Debug("[1, 2]".into()));
                assert_eq!(typed.context.len(), 2);
                assert_eq!(typed.context[0].name, "root");
                assert_eq!(typed.context[1].name, "child");
                assert_eq!(typed.context[1].parent, Some(typed.context[0].id));
                assert_eq!(typed.span, Some(typed.context[1].id));
                assert_eq!(
                    typed.context[1].fields[0].value,
                    FieldValue::Text("after".into())
                );
                let root_event = events
                    .iter()
                    .find(|event| {
                        event
                            .fields
                            .iter()
                            .any(|field| field.name == "explicit_root")
                    })
                    .unwrap();
                assert!(root_event.context.is_empty());
                assert!(root_event.span.is_none());
                for kind in [
                    wire::EventKind::SpanNew,
                    wire::EventKind::SpanRecord,
                    wire::EventKind::SpanEnter,
                    wire::EventKind::SpanExit,
                    wire::EventKind::SpanClose,
                    wire::EventKind::SpanFollowsFrom,
                ] {
                    assert!(
                        events.iter().any(|event| event.kind == kind),
                        "missing lifecycle {kind:?}"
                    );
                }
            }
            assert_eq!(console.flush().await.unwrap().refused, 0);
            let output = std::fs::read_to_string(output_path).unwrap();
            assert_eq!(output.matches("console capture 37").count(), 1);
            assert_eq!(output.matches("typed tracing observation").count(), 3);
            assert_eq!(output.matches("Uploaded item").count(), 1);
            let response = backend
                .client
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            assert_eq!(
                rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(),
                watermark.durable_events
            );
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop(backend);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_recovers_a_lost_durable_reply_with_the_same_batch() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            let mut config =
                sparrow_client::DeliveryConfig::new(&proxy_socket, "delivery-lost-reply")
                    .with_quarantine_dir(dir.path().join("quarantine"));
            config.batch_events = 1;
            // The relay drops the first durable reply, so this timeout is only the wait before the
            // retry. A short wait lets the retry's own reply exceed it under load and adds a call.
            config.rpc_timeout = Duration::from_secs(1);
            // Production refuses sub-second intervals; this recovery test needs fast retries.
            let config = config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            let sequence = admit(&delivery, delivery_event("lost reply recovery"));
            let result = delivery_barrier(&delivery, true, Duration::from_secs(5)).await;
            let watermark = reached_delivery(result);
            assert_eq!(watermark.required_sequence, sequence);
            assert_eq!(watermark.durable_sequence, sequence);
            assert_eq!(watermark.durable_events, 1);
            assert_eq!(
                watermark.last_receipt.as_ref(),
                state.accepted.borrow().as_ref()
            );
            let stats = delivery.stats().unwrap();
            assert_eq!(stats.pending_events, 0);
            assert_eq!(stats.pending_bytes, 0);
            assert!(!stats.running);
            assert!(stats.retries >= 1);
            assert!(stats.last_transient_failure.is_none());
            {
                let calls = state.calls.borrow();
                assert_eq!(calls.len(), 2);
                assert_eq!(calls[0], calls[1]);
                assert_eq!(calls[0].client_instance, watermark.client_instance);
            }
            let response = backend
                .client
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            assert_eq!(
                rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(),
                1
            );
            let timed_config = sparrow_client::DeliveryConfig::new(&socket, "delivery-lost-reply")
                .with_quarantine_dir(dir.path().join("quarantine"));
            assert_eq!(timed_config.flush_interval, Duration::from_secs(2));
            // Production refuses a sub-second flush interval; this test needs prompt batching.
            let timed_config = timed_config.with_test_timing(
                Duration::from_millis(50),
                Duration::from_secs(1),
                Duration::from_secs(30),
            );
            let timed = sparrow_client::Delivery::start(timed_config).unwrap();
            admit(&timed, delivery_event("lost reply recovery"));
            let deadline = Instant::now() + Duration::from_secs(3);
            while timed.stats().unwrap().durable_events != 1 {
                assert!(
                    Instant::now() < deadline,
                    "automatic batching did not deliver without a flush"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let new_process =
                reached_delivery(delivery_barrier(&timed, true, Duration::from_secs(2)).await);
            assert_ne!(new_process.client_instance, watermark.client_instance);
            assert_ne!(
                new_process.last_receipt.unwrap().id,
                watermark.last_receipt.unwrap().id
            );
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop(timed);
            drop(delivery);
            drop(backend);
            drop(daemon);
        })
        .await;
}

/// INVARIANT: a daemon that stores a batch and answers later than `rpc_timeout` still
/// confirms it, because each attempt that ran out of time gives the next one longer. The later
/// events follow, and every attempt is the same batch.
#[tokio::test(flavor = "current_thread")]
async fn a_batch_answered_later_than_the_limit_is_confirmed_and_later_events_follow() {
    use sparrow_client::{Delivery, DeliveryConfig, DeliveryMode, SpoolConfig};
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("store");
        let socket = store_path.join("rpc.sock");
        let config = write_server_config(dir.path(), &store_path, &socket);
        let _daemon = start(&config, &socket).await;
        let backend = connect(&socket).await.unwrap();
        for (name, mode) in [
            ("lossy", DeliveryMode::LossyAspirational),
            (
                "spooled",
                DeliveryMode::LosslessConfirmed(SpoolConfig::new(dir.path().join("spool"))),
            ),
        ] {
            let proxy_socket = dir.path().join(name);
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            state.reply_delay.set(Duration::from_millis(500));
            let mut config = DeliveryConfig::new(&proxy_socket, name)
                .with_quarantine_dir(dir.path().join("quarantine"));
            config.mode = mode;
            config.batch_events = 1;
            config.rpc_timeout = Duration::from_millis(100);
            let config = config.with_test_timing(
                Duration::from_millis(20),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = Delivery::start_async(config).await.unwrap();
            delivery.ready().await.unwrap();
            admit(&delivery, delivery_event("answered late"));
            let first = delivery.flush_async(HANG_GUARD).await.unwrap();
            assert_eq!(first.durable_events, 1, "{name}");
            {
                let calls = state.calls.borrow();
                assert!(calls.len() > 1, "{name}: the first answer was in time");
                assert!(calls.iter().all(|call| *call == calls[0]), "{name}");
            }
            state.calls.borrow_mut().clear();
            state.reply_delay.set(Duration::ZERO);
            admit(&delivery, delivery_event("after it"));
            let last = delivery.shutdown_async(HANG_GUARD).await.unwrap();
            assert_eq!(last.durable_events, 2, "{name}");
            proxy.abort();
        }
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// INVARIANT: the time a spool takes on a slow disk is no part of the time the daemon has for its
/// answer. Otherwise the batch leaves and times out at once, and the producer sends it again.
#[tokio::test(flavor = "current_thread")]
async fn a_batch_sealed_on_a_slow_disk_is_sent_once() {
    use sparrow_client::{Delivery, DeliveryConfig, DeliveryMode, SpoolConfig};
    let test = async {
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("store");
        let socket = store_path.join("rpc.sock");
        let config = write_server_config(dir.path(), &store_path, &socket);
        let _daemon = start(&config, &socket).await;
        let backend = connect(&socket).await.unwrap();
        let proxy_socket = dir.path().join("relay.sock");
        let (state, _proxy) = relay(&proxy_socket, backend.client.clone());
        state.drop_first.set(false);
        let limit = Duration::from_secs(2);
        let mut config = DeliveryConfig::new(&proxy_socket, "slow-disk")
            .with_quarantine_dir(dir.path().join("quarantine"));
        config.mode = DeliveryMode::LosslessConfirmed(
            SpoolConfig::new(dir.path().join("spool"))
                .with_test_checkpoint_delay(limit + Duration::from_millis(200)),
        );
        config.batch_events = 1;
        config.rpc_timeout = limit;
        let delivery = Delivery::start_async(config).await.unwrap();
        delivery.ready().await.unwrap();
        admit(&delivery, delivery_event("sealed slowly"));
        let last = delivery.shutdown_async(HANG_GUARD).await.unwrap();
        assert_eq!(last.durable_events, 1);
        assert_eq!(state.calls.borrow().len(), 1, "the batch was sent again");
    };
    tokio::task::LocalSet::new().run_until(test).await;
}

/// INVARIANT: a daemon answer is not a broken connection. A busy refusal (retryable
/// `RESOURCE_LIMIT`) keeps retrying the same pending batch, and every retry reuses the one
/// healthy connection: before, each retry reconnected and so spent a slot of the daemon's
/// connection ceiling. The batch is delivered once the refusals stop and nothing is quarantined.
#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_retries_a_busy_refusal_on_the_same_connection() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            state
                .refusals
                .borrow_mut()
                .extend([("RESOURCE_LIMIT", true); 3]);
            let mut config = sparrow_client::DeliveryConfig::new(&proxy_socket, "busy-retry")
                .with_quarantine_dir(dir.path().join("quarantine"));
            config.batch_events = 1;
            let config = config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            admit(&delivery, delivery_event("busy then accepted"));
            let watermark =
                reached_delivery(delivery_barrier(&delivery, true, Duration::from_secs(5)).await);
            assert_eq!(watermark.durable_events, 1);
            let stats = delivery.stats().unwrap();
            assert_eq!(stats.retries, 3);
            assert_eq!(stats.quarantined_events, 0);
            assert_eq!(state.calls.borrow().len(), 4);
            assert_eq!(
                state.connections.get(),
                1,
                "a daemon answer must not force a reconnect"
            );
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop(delivery);
            drop(backend);
            drop(daemon);
        })
        .await;
}

/// The disk-free sender exports an interior sequence gap through the real server,
/// continues after a permanent refusal, and requires explicit consent to a new store.
#[tokio::test(flavor = "current_thread")]
async fn disk_free_delivery_reports_gaps_and_rebinds_only_to_the_observed_store() {
    use sparrow_client::{Admission, Delivery, DeliveryConfig, DropReason, Endpoint, FlushError};
    async fn queued(handle: &Delivery, text: &str) -> u64 {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match handle.try_send(delivery_event(text)) {
                    Admission::Queued {
                        sequence: Some(sequence),
                    } => return sequence,
                    Admission::Dropped {
                        reason: DropReason::Contended,
                        ..
                    } => tokio::task::yield_now().await,
                    other => panic!("unexpected loss: {other:?}"),
                }
            }
        })
        .await
        .unwrap()
    }
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let mut servers = Vec::new();
        for location in [dir.path(), other.path()] {
            let store = location.join("store");
            let socket = store.join("rpc.sock");
            let config = write_server_config(location, &store, &socket);
            let daemon = start(&config, &socket).await;
            let connection = connect(&socket).await.unwrap();
            servers.push((daemon, connection, socket));
        }
        let proxy_socket = dir.path().join("relay.sock");
        let (state, proxy) = relay(&proxy_socket, servers[0].1.client.clone());
        state.drop_first.set(false);
        let quarantine = dir.path().join("quarantine");
        let source = "disk-free-gaps";
        let mut config = DeliveryConfig::lossy(Endpoint::Unix(proxy_socket), source)
            .with_quarantine_dir(&quarantine)
            .with_test_timing(Duration::from_secs(2), Duration::from_millis(10), Duration::from_millis(30));
        config.batch_events = 1;
        config.max_queued_events = 1;
        config.rpc_timeout = Duration::from_secs(1);
        let handle = Delivery::start_async(config).await.unwrap();
        let timeout = Duration::from_secs(5);
        queued(&handle, "first observed sequence").await;
        let initial = reached_delivery(handle.flush_async(timeout).await);
        let store = initial.last_receipt.unwrap().store_id;
        state.refusals.borrow_mut().push_back(("INVALID_ARGUMENT", false));
        queued(&handle, "permanently refused").await;
        // The relay and daemon run on this LocalSet. Until we yield, the in-flight
        // singleton stays charged. Lock contention can race a worker state transition.
        loop {
            match handle.try_send(delivery_event("quota")) {
                Admission::Dropped { reason: DropReason::Full, .. } => break,
                Admission::Dropped { reason: DropReason::Contended, .. } => continue,
                other => panic!("queue must be occupied: {other:?}"),
            }
        }
        let refused = reached_delivery(handle.flush_async(timeout).await);
        assert!(refused.dropped_before_fence >= 2);
        let stats = handle.stats().unwrap();
        assert_eq!(stats.dropped_by_reason[DropReason::Refused as usize], 1);
        assert!(matches!(stats.last_refusal.as_deref(), Some(sparrow_client::Error::Domain { code, message, .. }) if code == "INVALID_ARGUMENT" && message.contains("injected refusal")));
        let last = queued(&handle, "later valid observation").await;
        let fence = reached_delivery(handle.flush_async(timeout).await);
        assert_eq!(fence.durable_events, 2);
        assert_eq!(handle.stats().unwrap().dropped_sequences, last-2);
        state.drop_first.set(true);
        queued(&handle, "unknown reply on the original store").await;
        tokio::time::timeout(timeout, state.first_accepted.notified()).await.unwrap();
        *state.backend.borrow_mut() = servers[1].1.client.clone();
        assert!(matches!(handle.flush_async(timeout).await, Err(FlushError::Dropped(_))));
        let new_store = handle.stats().unwrap().store_mismatch.unwrap();
        assert_ne!(new_store, store);
        assert!(handle.rebind(&store).await.is_err());
        assert!(matches!(handle.try_send(delivery_event("held")), Admission::Dropped { reason: DropReason::Refused, .. }));
        handle.rebind(&new_store).await.unwrap();
        queued(&handle, "after rebind").await;
        let fence = reached_delivery(handle.shutdown_async(timeout).await);
        assert_eq!(fence.last_receipt.unwrap().store_id, new_store);
        assert_eq!(fence.durable_events, 3);
        assert!(!quarantine.exists());
        proxy.abort();
    }).await;
}

/// INVARIANT (#216): a permanent refusal (a non-retryable `INVALID_ARGUMENT`: a batch that can
/// never fit) quarantines that batch into a file, with the reason, the count and every event
/// line, while a busy or capacity refusal is never quarantined. The next event is delivered
/// instead of queueing forever behind it. Before, the batch was given up as a counted drop and
/// its bytes were gone; this test fails on that behaviour because no quarantine file exists.
#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_quarantines_a_permanent_refusal_without_blocking_later_events() {
    // CONFLICT (overlapping producer sequences, a differing source time mapping) used to end
    // delivery as a terminal failure and drop every later event; it is quarantined as well.
    quarantine_permanent_refusal("INVALID_ARGUMENT").await;
    quarantine_permanent_refusal("CONFLICT").await;
}

/// INVARIANT (#216): a permanently refused batch whose quarantine file cannot be written is
/// never dropped: the write failure is counted, the batch stays the pending batch and is sent
/// again, and here the daemon then takes it. Before, the batch was given up as a counted drop
/// the moment it was refused, so the fence would report a drop and nothing would be stored.
#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_keeps_a_refused_batch_when_the_quarantine_cannot_be_written() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            state
                .refusals
                .borrow_mut()
                .push_back(("INVALID_ARGUMENT", false));
            // A regular file where the directory should be makes every quarantine write fail.
            let blocked = dir.path().join("blocked");
            std::fs::write(&blocked, b"not a directory").unwrap();
            let mut config = sparrow_client::DeliveryConfig::new(&proxy_socket, "quarantine-held")
                .with_quarantine_dir(blocked.join("quarantine"));
            config.batch_events = 1;
            let config = config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            let sequence = admit(&delivery, delivery_event("refused but never dropped"));
            let watermark = delivery_barrier(&delivery, true, Duration::from_secs(5))
                .await
                .expect("the held batch is delivered once the daemon takes it");
            assert_eq!(watermark.durable_sequence, sequence);
            let stats = delivery.stats().unwrap();
            assert_eq!(stats.quarantine_write_failures, 1);
            assert_eq!((stats.quarantined_events, stats.quarantine_files), (0, 0));
            assert_eq!(stats.durable_events, 1);
            assert_eq!(state.calls.borrow().len(), 2);
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop(delivery);
            drop(backend);
            drop(daemon);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_bounds_outage_backlog_and_reports_drops_after_recovery() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let mut delivery_config =
                sparrow_client::DeliveryConfig::new(&socket, "delivery-outage")
                    .with_quarantine_dir(dir.path().join("quarantine"));
            delivery_config.max_queued_events = 2;
            delivery_config.batch_events = 1;
            // Production refuses sub-second intervals; this outage test needs fast retries.
            let delivery_config = delivery_config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(25),
                Duration::from_millis(25),
            );
            let delivery = sparrow_client::Delivery::start(delivery_config).unwrap();
            admit(&delivery, delivery_event("before service start one"));
            admit(&delivery, delivery_event("before service start two"));
            assert!(matches!(
                delivery.try_send(delivery_event("overflow")),
                sparrow_client::Admission::Dropped { .. }
            ));
            let deadline = Instant::now() + Duration::from_secs(2);
            while delivery.pending_batch().unwrap().is_none() {
                assert!(Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let pending = delivery.pending_batch().unwrap().unwrap();
            let stats = delivery.stats().unwrap();
            assert_eq!(stats.pending_events, 2);
            assert_eq!(stats.in_flight_events, 1);
            assert!(stats.pending_bytes <= 4 * 1024 * 1024);
            assert!(matches!(
                delivery_barrier(&delivery, false, Duration::from_millis(40)).await,
                Err(sparrow_client::FlushError::TimedOut(_))
            ));
            assert_eq!(delivery.pending_batch().unwrap().unwrap(), pending);
            let daemon = start(&config, &socket).await;
            let result = delivery_barrier(&delivery, true, Duration::from_secs(5)).await;
            let watermark = match result {
                Err(sparrow_client::FlushError::Dropped(value)) => *value,
                result => panic!("outage drops must remain explicit: {result:?}"),
            };
            assert_eq!(watermark.durable_events, 2);
            assert!(watermark.dropped_before_fence >= 1);
            assert!(!delivery.stats().unwrap().running);
            let backend = sparrow_client::Client::connect(&socket).await.unwrap();
            let recovered = backend.events(&pending).await.unwrap();
            assert_eq!(recovered.record_ids.len(), 1);
            let response = backend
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
            assert!(matches!(
                delivery.try_send(delivery_event("after shutdown")),
                sparrow_client::Admission::Dropped {
                    reason: sparrow_client::DropReason::Closed,
                    ..
                }
            ));
            drop(backend);
            drop(delivery);
            drop(daemon);
        })
        .await;
}

/// Replacing a discovered store preserves the unknown batch in quarantine. With an explicit
/// store pin, the producer holds it and a cancelled async fence leaves the next fence's
/// drop report intact while the configured store is restored.
#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_refuses_store_replacement_and_retains_unknown_pending_input() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let first = dir.path().join("first");
            let second = dir.path().join("second");
            std::fs::create_dir(&first).unwrap();
            std::fs::create_dir(&second).unwrap();
            let first_store = first.join("store");
            let first_socket = first_store.join("rpc.sock");
            let second_store = second.join("store");
            let second_socket = second_store.join("rpc.sock");
            let first_config = write_server_config(&first, &first_store, &first_socket);
            let second_config = write_server_config(&second, &second_store, &second_socket);
            let first_daemon = start(&first_config, &first_socket).await;
            let second_daemon = start(&second_config, &second_socket).await;
            let first_backend = connect(&first_socket).await.unwrap();
            let second_backend = connect(&second_socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, first_backend.client.clone());
            let mut config =
                sparrow_client::DeliveryConfig::new(&proxy_socket, "store-bound-delivery")
                    .with_quarantine_dir(dir.path().join("quarantine"));
            config.batch_events = 1;
            config.rpc_timeout = Duration::from_secs(1);
            // Production refuses sub-second intervals; this test needs fast retries.
            let config = config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(100),
                Duration::from_millis(100),
            );
            let delivery = sparrow_client::Delivery::start(config.clone()).unwrap();
            admit(&delivery, delivery_event("unknown accepted delivery"));
            admit(&delivery, delivery_event("queued behind the pending batch"));
            tokio::time::timeout(Duration::from_secs(3), state.first_accepted.notified())
                .await
                .unwrap();
            *state.backend.borrow_mut() = second_backend.client.clone();
            // INVARIANT (#448): a store replaced behind the socket never ends delivery. The batch
            // that met it, whose acceptance by the old store is unknown, is set aside in a
            // quarantine file under STORE_MISMATCH and the worker adopts the store now behind the
            // socket, so later events are delivered there. Before, the worker stopped for good and
            // every later event was dropped as Failed.
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let stats = delivery.stats().unwrap();
                if stats.quarantined_events == 1 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "store replacement must set the pending batch aside"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let watermark = match delivery_barrier(&delivery, true, Duration::from_secs(5)).await {
                Err(sparrow_client::FlushError::Dropped(value)) => *value,
                result => panic!("the set-aside batch is reported once: {result:?}"),
            };
            let stats = delivery.stats().unwrap();
            assert!(stats.terminal_failure.is_none());
            assert_eq!((stats.quarantined_events, watermark.durable_events), (1, 1));
            let file = stats.last_quarantine_file.clone().unwrap();
            let saved = std::fs::read_to_string(&file).unwrap();
            assert!(
                saved.contains("STORE_MISMATCH") && saved.contains("unknown accepted delivery"),
                "{saved}"
            );
            let response = second_backend
                .client
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            assert_eq!(
                rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(),
                1,
                "the queued event reaches the store now behind the socket"
            );
            // The original store alone can certify this lost reply. A historic v1
            // file lacks a destination, so a miss there must be a read-only probe.
            let first_client = sparrow_client::Client::connect(&first_socket)
                .await
                .unwrap();
            let legacy = dir.path().join("legacy.jsonl");
            let (header,payload) = saved.split_once('\n').unwrap();
            let mut header = purrdf_lex::json::read_slice(header.as_bytes(), purrdf_lex::json::Limits::default()).unwrap().as_object().unwrap().clone();
            header.insert("profile", "sparrow.client.quarantine/1");
            header.remove("original"); header.remove("store");
            let legacy_data = format!("{}\n{payload}", purrdf_lex::json::write_compact(&header.into()));
            std::fs::write(&legacy, &legacy_data).unwrap();
            let second_client = sparrow_client::Client::connect(&second_socket).await.unwrap();
            let uncertain = sparrow_client::replay_quarantine(&second_client, &legacy).await.unwrap_err();
            assert!(matches!(uncertain, sparrow_client::Error::Domain {code, ..} if code == "UNCERTAIN_DELIVERY"));
            assert_eq!(std::fs::read_to_string(&legacy).unwrap(), legacy_data);
            assert!(sparrow_client::replay_quarantine(&second_client, &file).await.is_err());
            assert_eq!(std::fs::read_to_string(&file).unwrap(), saved);
            let historical = sparrow_client::replay_quarantine(&first_client, &legacy).await.unwrap();
            let replayed = sparrow_client::replay_quarantine(&first_client, &file)
                .await
                .unwrap();
            assert_eq!(replayed.events, 1);
            assert!(!file.exists());
            assert_eq!(
                state.accepted.borrow().clone().unwrap(), replayed.receipt
            );
            assert_eq!(historical.receipt, replayed.receipt);
            assert_eq!(cli(&first_socket, &["status"])["live_records"].as_str(), Some("1"));
            let mut pinned_config = config;
            pinned_config.expect = Some(sparrow_client::Expect::store(first_client.discovery().store_id.clone()));
            pinned_config.max_queued_events = 1;
            let pinned = sparrow_client::Delivery::start_async(pinned_config).await.unwrap();
            let before = state.calls.borrow().len();
            admit(&pinned, delivery_event("only to the first store"));
            assert!(matches!(pinned.try_send(delivery_event("full")), sparrow_client::Admission::Dropped {
                reason: sparrow_client::DropReason::Full, ..
            }));
            let mut flushing = Box::pin(pinned.flush_async(Duration::from_secs(5)));
            assert!(futures::poll!(&mut flushing).is_pending());
            assert!(matches!(pinned.flush(Duration::ZERO), Err(sparrow_client::FlushError::Busy)));
            drop(flushing);
            tokio::time::timeout(Duration::from_secs(5), async {
                while pinned.stats().unwrap().retries == 0 {
                    state.discovered.notified().await;
                }
            }).await.unwrap();
            let held = pinned.stats().unwrap();
            assert!(matches!(held.last_transient_failure.as_deref(), Some(sparrow_client::Error::Domain {code, ..}) if code == "INSTANCE_MISMATCH"));
            assert_eq!(state.calls.borrow().len(), before, "a mismatched daemon received the batch");
            *state.backend.borrow_mut() = first_backend.client.clone();
            let Err(sparrow_client::FlushError::Dropped(report)) = pinned.shutdown_async(Duration::from_secs(5)).await else {
                panic!("the restored store must receive the held batch and report the earlier drop");
            };
            assert_eq!((report.durable_events, report.dropped_before_fence, report.quarantined_before_fence), (1, 1, 0));
            pinned.flush(Duration::ZERO).unwrap();
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop(delivery);
            drop(first_client);
            drop(first_backend);
            drop(second_backend);
            drop(first_daemon);
            drop(second_daemon);
        })
        .await;
}

/// INVARIANT (#448): a refusal with a code the client does not know, marked non-retryable, is
/// set aside durably and delivery carries on; it never ends the worker. The next barrier after
/// the one that reported the quarantine is clean, with the totals kept in the statistics.
/// Before, the worker stopped for good on this code, every later event was dropped as Failed
/// and every barrier failed.
#[tokio::test(flavor = "current_thread")]
async fn producer_delivery_sets_aside_an_unknown_refusal_and_carries_on() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            state
                .refusals
                .borrow_mut()
                .push_back(("A_CODE_FROM_THE_FUTURE", false));
            let mut config = sparrow_client::DeliveryConfig::new(&proxy_socket, "unknown-refusal")
                .with_quarantine_dir(dir.path().join("quarantine"));
            config.batch_events = 1;
            let config = config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            admit(&delivery, delivery_event("refused under a new code"));
            let kept = admit(&delivery, delivery_event("delivered after the refusal"));
            let first = match delivery_barrier(&delivery, false, Duration::from_secs(5)).await {
                Err(sparrow_client::FlushError::Dropped(value)) => *value,
                result => panic!("the set-aside event must be reported once: {result:?}"),
            };
            assert_eq!(
                (first.dropped_before_fence, first.durable_sequence),
                (1, kept)
            );
            let stats = delivery.stats().unwrap();
            assert!(stats.terminal_failure.is_none() && stats.running);
            assert_eq!(
                (
                    stats.quarantined_events,
                    stats.quarantine_files,
                    stats.retries
                ),
                (1, 1, 0)
            );
            let later = admit(&delivery, delivery_event("sent after the fence"));
            let second = delivery_barrier(&delivery, false, Duration::from_secs(5))
                .await
                .expect("a barrier that reported the drop is clean again");
            assert_eq!(
                (second.dropped_before_fence, second.durable_sequence),
                (0, later)
            );
            assert_eq!(
                delivery.stats().unwrap().quarantined_events,
                1,
                "totals stay in the statistics"
            );
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop((delivery, backend, daemon));
        })
        .await;
}

/// The operator command checkpoints its accepted prefix across a refusal, then
/// sends the outstanding part once and removes the file after both receipts.
#[tokio::test(flavor = "current_thread")]
async fn quarantine_replay_removes_the_file_only_on_acknowledgment() {
    async fn command(endpoint: &Path, file: &Path) -> std::process::Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"));
        cmd.current_dir(file.parent().unwrap())
            .arg(endpoint)
            .arg("quarantine-replay")
            .arg(file.file_name().unwrap());
        tokio::task::spawn_blocking(move || cmd.admitted_output().unwrap())
            .await
            .unwrap()
    }
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            let mut config = sparrow_client::DeliveryConfig::new(&proxy_socket, "replay").with_quarantine_dir(dir.path().join("quarantine"));
            config.batch_events = 2;
            let config = config.with_test_timing(Duration::from_secs(2), Duration::from_millis(20), Duration::from_millis(20));
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            admit(&delivery, delivery_event("prime discovery"));
            delivery.flush_async(Duration::from_secs(5)).await.unwrap();
            state.refusals.borrow_mut().push_back(("INVALID_ARGUMENT", false));
            admit(&delivery, delivery_event("first quarantined observation"));
            admit(&delivery, delivery_event("second quarantined observation"));
            assert!(matches!(delivery_barrier(&delivery, false, Duration::from_secs(5)).await, Err(sparrow_client::FlushError::Dropped(_))));
            let file = delivery.stats().unwrap().last_quarantine_file.clone().unwrap();
            let stem = file.file_name().unwrap().to_str().unwrap().strip_suffix(".quarantine.jsonl").unwrap();
            let scratch = file.with_file_name(format!(".{stem}.{}.tmp", std::process::id()));
            // A producer can die after linking the published name but before unlinking its scratch.
            std::fs::hard_link(&file, &scratch).unwrap();
            state.profile.set(Some((true, 1)));
            state.refusal_after_accept.set(Some(("CONFLICT", false)));
            let refused = command(&proxy_socket, &file).await;
            let stderr = String::from_utf8(refused.stderr).unwrap();
            assert!(!refused.status.success() && stderr.contains("CONFLICT"), "{stderr}");
            let kept_text = std::fs::read_to_string(&file).unwrap();
            let header = kept_text.lines().next().unwrap();
            assert!(header.contains("\"last_replay_code\":\"CONFLICT\"") && header.contains("\"replay_attempts\":1"), "{header}");
            let json = purrdf_lex::json::read_slice(header.as_bytes(), purrdf_lex::json::Limits::default()).unwrap();
            assert_eq!(json["certificates"].as_array().unwrap().len(), 1);
            assert!(json.get("replay_attempt").is_none(), "a definitive first refusal permits a fresh deadline");
            assert!(!scratch.exists(), "recover the writer's second link");
            let calls_before_local_refusal = state.calls.borrow().len();
            state.artifact_limits.set(Some((1, 1)));
            let limited = sparrow_client::Client::connect_producer(&sparrow_client::Endpoint::Unix(proxy_socket.clone())).await.unwrap();
            assert!(matches!(sparrow_client::replay_quarantine(&limited, &file).await, Err(sparrow_client::Error::InvalidArgument(_))));
            assert_eq!(state.calls.borrow().len(), calls_before_local_refusal);
            assert_eq!(std::fs::read_to_string(&file).unwrap(), kept_text, "a local size refusal must not seal an unsent part");
            state.artifact_limits.set(None);
            // Simulate process loss while appending the next attempt. No RPC was authorized.
            use std::io::Write;
            std::fs::OpenOptions::new().append(true).open(&file).unwrap().write_all(br#"{"part":1,"attempt":"#).unwrap();
            let held = state.accepted.borrow().clone().unwrap();
            let direct = sparrow_client::Client::connect(&socket).await.unwrap();
            assert_eq!(cli(&socket, &["status"])["live_records"].as_str(), Some("2"));
            let calls = state.calls.borrow().len();
            let replayed = command(&proxy_socket, &file).await;
            let stdout = String::from_utf8(replayed.stdout).unwrap();
            assert!(replayed.status.success() && !file.exists(), "{}", String::from_utf8_lossy(&replayed.stderr));
            assert_eq!(state.calls.borrow().len(), calls+1, "only the second part was submitted on recovery");
            assert_eq!(direct.artifact(&held.id).await.unwrap(), held);
            assert_eq!(cli(&socket, &["status"])["live_records"].as_str(), Some("3"));
            eprintln!("quarantine-replay first exit={} stderr={} retained=true certified_parts=1 store_records=2", refused.status, stderr.trim());
            eprintln!("quarantine-replay second exit={} stdout={} first_artifact={} store_records=3", replayed.status, stdout.trim(), held.id);
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop((delivery, direct, backend, daemon));
        })
        .await;
}

/// A file-backed producer reauthenticates after secret rotation and certifies its
/// held sequence. An explicitly captured credential remains a static snapshot.
#[tokio::test(flavor = "current_thread")]
async fn rotating_a_tcp_credential_recovers_the_same_pending_delivery() {
    use sparrow_client::{Delivery, DeliveryConfig, Endpoint, TcpSecret};
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let socket = store.join("rpc.sock");
        let config = write_server_config(dir.path(), &store, &socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config);
        drop(reservation);
        let _daemon = start(&config, &socket).await;
        let path = dir.path().join("producer.secret");
        std::fs::copy(config.with_file_name("tcp.secret"), &path).unwrap();
        std::fs::write(&path, [17u8; 32]).unwrap();
        let frozen = Endpoint::AuthenticatedTcp(address, TcpSecret::read(&path).unwrap());
        let endpoint = Endpoint::Tcp(address).with_secret_file(&path).unwrap();
        let mut config = DeliveryConfig::for_endpoint(endpoint, "rotated-producer").with_test_timing(Duration::from_secs(1), Duration::from_millis(20), Duration::from_millis(50));
        config.batch_events = 1;
        let handle = Delivery::start_async(config).await.unwrap();
        let sequence = admit(&handle, delivery_event("held through authentication"));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(handle.stats().unwrap().last_transient_failure.as_deref(), Some(sparrow_client::Error::Domain {code, ..}) if code == "UNAUTHENTICATED") { tokio::task::yield_now().await; }
        }).await.unwrap();
        let replacement = dir.path().join("current.secret");
        std::fs::copy(dir.path().join("tcp.secret"), &replacement).unwrap();
        std::fs::rename(replacement, &path).unwrap();
        let result = handle.shutdown_async(Duration::from_secs(5)).await.unwrap();
        assert_eq!((result.durable_sequence, result.durable_events), (sequence, 1));
        assert!(matches!(sparrow_client::Client::connect_producer(&frozen).await, Err(sparrow_client::Error::Domain {code, ..}) if code == "UNAUTHENTICATED"));
        assert_eq!(cli(&socket, &["status"])["live_records"].as_str(), Some("1"));
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn killed_owner_restarts_without_socket_unlink_and_preserves_durable_evidence() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let (address, reservation, _port_lease) = configure_tcp_listener(&config);
            drop(reservation);
            let daemon = start(&config, &socket).await;
            let client = tcp_client(address).await.unwrap();
            let receipt = client
                .ingest(
                    "socket-restart",
                    "restart",
                    wire::Format::Jsonl,
                    b"{\"message\":\"first\"}\n{\"message\":\"second\"}\n",
                )
                .await
                .unwrap();
            let before = cli(&socket, &["records", "--source", "restart"]);
            let held = cli(
                &socket,
                &["records", "--source", "restart", "--page-size", "1"],
            );
            let cursor = held["page"]["next_cursor"].as_str().unwrap().to_owned();
            drop(client);
            drop(daemon); // SIGKILL and wait; deliberately leave the original socket name.
            assert!(socket.exists());
            let mut daemon = start(&config, &socket).await;
            let after = cli(&socket, &["status"]);
            assert_eq!(after["store_id"].as_str(), Some(receipt.store_id.as_str()));
            assert_eq!(after["live_records"].as_str(), Some("2"));
            assert_eq!(after["record_read_handles"].as_str(), Some("0"));
            assert_eq!(after["record_read_bytes"].as_str(), Some("0"));
            assert_eq!(
                cli(&socket, &["records", "--source", "restart"])["rows"],
                before["rows"]
            );
            let tcp = tcp_client(address).await.unwrap();
            assert_eq!(tcp.discovery().store_id, receipt.store_id);
            let old = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args(["result-next", &receipt.store_id, &cursor])
                .admitted_output()
                .unwrap();
            assert!(!old.status.success() && old.stdout.is_empty());
            assert!(
                String::from_utf8(old.stderr)
                    .unwrap()
                    .contains("RESULT_EXPIRED")
            );
            drop(tcp);
            rustix::process::kill_process(
                rustix::process::Pid::from_raw(daemon.0.id() as i32).unwrap(),
                rustix::process::Signal::INT,
            )
            .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(status) = daemon.0.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "recovered daemon shutdown stalled"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!socket.exists());
        })
        .await;
}

/// INVARIANT: below the maintenance reserve (the space an open writes into) the daemon
/// neither opens its store nor accepts connections, and an interrupt while it waits for space exits cleanly.
#[tokio::test(flavor = "current_thread")]
async fn startup_below_the_maintenance_reserve_waits_without_opening_the_store() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    let base = std::fs::read_to_string(&config).unwrap();
    let floor = "min_free_bytes = 1048576";
    assert!(base.contains(floor));
    // No filesystem holds the reserve the open needs, so the daemon waits. (Below the floor
    // alone it opens and serves reads: `daemon_starts_below_the_free_space_floor_and_serves_reads`.)
    std::fs::write(
        &config,
        base.replace(floor, "min_free_bytes = 9223372036854775807")
            .replace(
                "disk_budget = 134217728",
                "disk_budget = 9223372036854775807",
            )
            .replace(
                "maintenance_reserve = 8388608",
                "maintenance_reserve = 9223372036854775000",
            ),
    )
    .unwrap();
    // The service manager's notification socket: the wait is also its StatusText.
    let notify = dir.path().join("notify");
    let receiver = std::os::unix::net::UnixDatagram::bind(&notify).unwrap();
    receiver.set_read_timeout(Some(HANG_GUARD)).unwrap();
    sparrow_test_support::ensure_archive_destination(&config);
    let mut daemon = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
        .arg("--config")
        .arg(&config)
        .env("NOTIFY_SOCKET", &notify)
        .kill_on_drop(true)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .admitted_spawn()
        .unwrap();
    let pid = rustix::process::Pid::from_raw(daemon.id().unwrap() as i32).unwrap();
    let mut stderr = tokio::io::BufReader::new(daemon.stderr.take().unwrap());
    let mut line = String::new();
    tokio::time::timeout(HANG_GUARD, stderr.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(
        line.starts_with("sparrowd: waiting to open the store: only "),
        "{line}"
    );
    let mut status = [0_u8; 512];
    let length = receiver.recv(&mut status).unwrap();
    assert!(
        String::from_utf8_lossy(&status[..length])
            .starts_with("STATUS=waiting to open the store: only "),
        "the wait was not reported as the unit's status"
    );
    assert!(!data.exists(), "store opened below the maintenance reserve");
    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
    let status = tokio::time::timeout(HANG_GUARD, daemon.wait())
        .await
        .unwrap()
        .unwrap();
    stderr.read_to_string(&mut line).await.unwrap();
    assert!(
        status.success(),
        "waiting startup refused interrupt: {status}: {line}"
    );
    assert!(!line.contains("sparrowd: store="), "{line}");
    assert!(!data.exists(), "interrupted wait opened the store");
}

#[tokio::test(flavor = "current_thread")]
async fn interrupt_during_startup_is_retained_until_owned_teardown() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    let (address, (reserved, guard), _port_lease) = configure_tcp_listener(&config);
    drop(reserved);
    drop(guard);
    sparrow_test_support::ensure_archive_destination(&config);
    let mut daemon = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
        .arg("--config")
        .arg(&config)
        .kill_on_drop(true)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .admitted_spawn()
        .unwrap();
    let pid = rustix::process::Pid::from_raw(daemon.id().unwrap() as i32).unwrap();
    let mut stderr = tokio::io::BufReader::new(daemon.stderr.take().unwrap());
    let mut line = String::new();
    tokio::time::timeout(HANG_GUARD, stderr.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    // This actual startup announcement precedes opening the native store and workers.
    assert_eq!(
        line.trim(),
        format!("sparrowd: capnp_tcp=0.0.0.0:{}", address.port())
    );
    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
    let status = tokio::time::timeout(HANG_GUARD, daemon.wait())
        .await
        .unwrap()
        .unwrap();
    stderr.read_to_string(&mut line).await.unwrap();
    assert!(
        status.success(),
        "interrupt bypassed teardown: {status}: {line}"
    );
    assert!(
        line.contains("sparrowd: store="),
        "startup did not finish: {line}"
    );
    assert!(!socket.exists(), "owned endpoint survived interrupt");
    assert!(std::net::TcpStream::connect(address).is_err());
    // Graceful startup interruption leaves a recoverable initialized store.
    tokio::task::LocalSet::new()
        .run_until(async {
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let receipt = client
                .ingest(
                    "interrupt-reopen",
                    "source",
                    wire::Format::Log,
                    b"recovered\n",
                )
                .await
                .unwrap();
            assert_eq!(
                client.bytes(&receipt.id, 0, 10).await.unwrap(),
                b"recovered\n"
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "runs longer than the ten-second default; run it with make test-long"]
async fn typed_upload_resumes_chunks_and_native_preparation_after_daemon_crashes() {
    tokio::task::LocalSet::new().run_until(async {
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("store");
        let socket = store_path.join("rpc.sock");
        let config = write_server_config(dir.path(), &store_path, &socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config);
        let tcp = format!("tcp://{address}");
        drop(reservation);
        let daemon = start(&config, &socket).await;
        let connection = connect(&socket).await.unwrap();
        let client = &connection.client;
        let response = client.status_request().send().promise.await.unwrap();
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        assert_eq!(status.get_schema_version(), sparrow_client::SCHEMA_VERSION);
        let store = status.get_store_id().unwrap().to_str().unwrap().to_owned();
        let mut input = vec![b'a'; sparrow_core::IMPORT_CHUNK_BYTES + 16 * 1024 * 1024 + 1];
        input[sparrow_core::IMPORT_CHUNK_BYTES - 1] = b'\n';
        *input.last_mut().unwrap() = b'\n';
        input.extend_from_slice(b"last\n");
        let payload = format!("blake3:{}", thin_rust_hex::encode(thin_rust_blake3::hash(&input).as_bytes()));
        let mut request = client.import_begin_request();
        let mut begin = request.get().init_request();
        begin.set_request_id("crash-upload"); begin.set_source("streamed"); begin.set_format(wire::Format::Log);
        begin.set_byte_length(input.len() as u64); begin.set_payload_id(&payload);
        let response = request.send().promise.await.unwrap();
        let upload = rpc_ok(response.get().unwrap().get_result().unwrap());
        let progress = match upload.which().unwrap() {
            wire::import_start::Staging(value) => value.unwrap(),
            wire::import_start::Accepted(_) => panic!("new input already accepted"),
        };
        let id = progress.get_id().unwrap().to_str().unwrap().to_owned();
        assert_eq!(progress.get_received_bytes(), 0);
        let initial = agent_import_checkpoint(&tcp, client, &store, &id).await;
        assert_eq!(initial.received_bytes, 0);
        assert!(!initial.sealed && !initial.layout_complete);
        assert!(initial.published_artifact.is_none());
        let mut request = client.import_append_request();
        let mut chunk = request.get().init_request();
        upload_ref(chunk.reborrow().init_import(), &store, &id);
        chunk.set_bytes(&input[..sparrow_core::IMPORT_CHUNK_BYTES]);
        let response = request.send().promise.await.unwrap();
        assert_eq!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_received_bytes(), sparrow_core::IMPORT_CHUNK_BYTES as u64);
        let prefix = agent_import_checkpoint(&socket, client, &store, &id).await;
        assert_eq!(prefix.received_bytes, sparrow_core::IMPORT_CHUNK_BYTES as u64);
        assert_eq!(prefix.expires_at, initial.expires_at);
        drop(connection);
        drop(daemon);
        std::fs::remove_file(&socket).unwrap();
        let daemon = start(&config, &socket).await;
        let connection = connect(&socket).await.unwrap();
        let client = &connection.client;
        let mut request = client.import_get_request();
        upload_ref(request.get().init_import(), &store, &id);
        let response = request.send().promise.await.unwrap();
        assert_eq!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_received_bytes(), sparrow_core::IMPORT_CHUNK_BYTES as u64);
        assert_eq!(agent_import_checkpoint(&tcp, client, &store, &id).await, prefix);
        // Wrong-store and oversized payloads fail before private mutation.
        let mut request = client.import_append_request();
        let mut chunk = request.get().init_request();
        upload_ref(chunk.reborrow().init_import(), "store:other", &id);
        chunk.set_bytes(b"wrong");
        let response = request.send().promise.await.unwrap();
        assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(_)));
        let mut request = client.import_append_request();
        let mut chunk = request.get().init_request();
        upload_ref(chunk.reborrow().init_import(), &store, &id);
        chunk.set_bytes(&input[..sparrow_core::IMPORT_CHUNK_BYTES + 1]);
        let response = request.send().promise.await.unwrap();
        assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(_)));
        for offset in (sparrow_core::IMPORT_CHUNK_BYTES..input.len()).step_by(sparrow_core::IMPORT_CHUNK_BYTES) {
            let mut request = client.import_append_request();
            let mut chunk = request.get().init_request();
            upload_ref(chunk.reborrow().init_import(), &store, &id);
            chunk.set_offset(offset as u64);
            chunk.set_bytes(&input[offset..(offset + sparrow_core::IMPORT_CHUNK_BYTES).min(input.len())]);
            let response = request.send().promise.await.unwrap();
            rpc_ok(response.get().unwrap().get_result().unwrap());
        }
        let mut request = client.import_seal_request();
        upload_ref(request.get().init_import(), &store, &id);
        let response = request.send().promise.await.unwrap();
        assert!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_sealed());
        let mut request = client.import_layout_request();
        upload_ref(request.get().init_import(), &store, &id);
        let response = request.send().promise.await.unwrap();
        assert_eq!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_layout_records(), 3);
        let laid_out = agent_import_checkpoint(&tcp, client, &store, &id).await;
        assert_eq!(laid_out.received_bytes, input.len() as u64);
        assert!(laid_out.sealed && laid_out.layout_complete);
        assert_eq!(laid_out.layout_records, 3);
        assert!(laid_out.published_artifact.is_none());
        assert_eq!(laid_out.expires_at, initial.expires_at);
        let mut request = client.import_prepare_request();
        upload_ref(request.get().init_request().init_import(), &store, &id);
        let response = request.send().promise.await.unwrap();
        let preparation = rpc_ok(response.get().unwrap().get_result().unwrap());
        assert_eq!(preparation.get_prepared_records(), 1);
        let reserved = preparation.get_reserved_artifact_id().unwrap().to_str().unwrap().to_owned();
        let mut request = client.artifact_get_request();
        let mut reference = request.get().init_artifact();
        reference.set_store_id(&store); reference.set_id(&reserved);
        let response = request.send().promise.await.unwrap();
        assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(_)));
        let mut request = client.import_prepare_request();
        let mut prepare = request.get().init_request();
        upload_ref(prepare.reborrow().init_import(), &store, &id);
        prepare.set_expected_record(1);
        let response = request.send().promise.await.unwrap();
        let partial = rpc_ok(response.get().unwrap().get_result().unwrap());
        assert_eq!(partial.get_prepared_records(), 1);
        let raw = match partial.get_raw().unwrap().which().unwrap() {
            wire::optional_raw_preparation::Value(value) => value.unwrap(),
            wire::optional_raw_preparation::Absent(()) => panic!("oversized raw record was not checkpointed"),
        };
        assert_eq!(raw.get_prepared_chunks(), 128);
        assert_eq!(raw.get_total_chunks(), 257);
        let raw_record = raw.get_reserved_record_id().unwrap().to_str().unwrap().to_owned();
        drop(connection);
        drop(daemon);
        std::fs::remove_file(&socket).unwrap();
        let daemon = start(&config, &socket).await;
        let copied = dir.path().join("completed.log");
        std::fs::write(&copied, &input).unwrap();
        let producer = sparrow_client::Client::connect(&socket).await.unwrap();
        assert_eq!(producer.discovery().store_id, store);
        let accepted = producer.import_file("crash-upload", "streamed", wire::Format::Log, &copied).await.unwrap();
        let published = agent_import_checkpoint(&tcp, producer.capability(), &store, &id).await;
        assert_eq!(published.published_artifact.as_deref(), Some(accepted.id.as_str()));
        assert_eq!(published.expires_at, initial.expires_at);
        assert_eq!(accepted.id, reserved);
        assert_eq!(accepted.payload_id, payload);
        assert_eq!(accepted.byte_length, input.len() as u64);
        assert_eq!(accepted.record_ids[1], raw_record);
        assert_eq!(accepted.durability, wire::Durability::Durable);
        assert_eq!(producer.artifact(&reserved).await.unwrap(), accepted);
        assert_eq!(producer.import_file("crash-upload", "streamed", wire::Format::Log, &copied).await.unwrap(), accepted);
        let args = ["ingest", "crash-upload", "streamed", "log", copied.to_str().unwrap()];
        let receipt = cli(&socket, &args);
        assert_eq!(receipt["artifact_id"].as_str(), Some(reserved.as_str()));
        assert_eq!(receipt["payload_id"].as_str(), Some(payload.as_str()));
        assert_eq!(receipt["record_ids"].as_array().unwrap().len(), 3);
        assert_eq!(receipt["record_ids"].item(1).unwrap().as_str(), Some(raw_record.as_str()));
        assert_eq!(receipt, cli(&socket, &args));
        let connection = connect(&socket).await.unwrap();
        let client = &connection.client;
        let mut reconstructed = Vec::new();
        for offset in (0..input.len()).step_by(sparrow_core::IMPORT_CHUNK_BYTES) {
            let mut request = client.bytes_read_request();
            let mut read = request.get().init_request();
            let mut evidence = read.reborrow().init_evidence();
            evidence.set_store_id(&store); evidence.set_artifact(&reserved);
            read.set_offset(offset as u64); read.set_length((input.len() - offset).min(sparrow_core::IMPORT_CHUNK_BYTES) as u32);
            let response = request.send().promise.await.unwrap();
            reconstructed.extend_from_slice(rpc_ok(response.get().unwrap().get_result().unwrap()).get_data().unwrap());
        }
        assert_eq!(reconstructed, input);
        assert_eq!(std::fs::read(copied).unwrap(), input);
        let response = client.status_request().send().promise.await.unwrap();
        assert_eq!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(), 3);
        let direct = producer.ingest("producer-direct", "sdk", wire::Format::Json, b"{\"flag\":true}").await.unwrap();
        assert_eq!(producer.ingest("producer-direct", "sdk", wire::Format::Json, b"{\"flag\":true}").await.unwrap(), direct);
        let conflict = producer.ingest("producer-direct", "sdk", wire::Format::Json, b"{\"flag\":false}").await.unwrap_err();
        assert!(matches!(conflict, sparrow_client::Error::Domain { ref code, retryable: false, .. } if code == "CONFLICT"), "{conflict}");
        assert_eq!(producer.artifact(&direct.id).await.unwrap(), direct);
        drop(producer);
        drop(connection);
        drop(daemon);
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn typed_events_keep_rust_values_context_source_time_and_retry_receipts() {
    tokio::task::LocalSet::new().run_until(async {
        use sparrow_client::{EventBatch, EventField, EventSpan, FieldValue, ProducerEvent};
        let dir = tempfile::tempdir().unwrap();
        let store_path = dir.path().join("store");
        let socket = store_path.join("rpc.sock");
        let config = write_server_config(dir.path(), &store_path, &socket);
        let (address, reservation, _port_lease) = configure_tcp_listener(&config);
        drop(reservation);
        let daemon = start(&config, &socket).await;
        let producer = sparrow_client::Client::connect(&socket).await.unwrap();
        assert_eq!(producer.discovery().max_event_batch_events, 256);
        assert_eq!(producer.discovery().max_event_batch_bytes, 1024 * 1024);
        let fields = vec![
            ("message", FieldValue::Text("allocation failed\n\"quoted\" 😺".into())),
            ("flag", FieldValue::Boolean(true)),
            ("integer", FieldValue::Signed(i64::MIN)),
            ("integer", FieldValue::Unsigned(u64::MAX)),
            ("wide", FieldValue::Signed128(i128::MIN)),
            ("wide", FieldValue::Unsigned128(u128::MAX)),
            ("nan", FieldValue::Float64Bits(0x7ff8_0000_0000_0042)),
            ("zero", FieldValue::Float64Bits((-0.0_f64).to_bits())),
            ("fraction", FieldValue::Float64Bits(0.125_f64.to_bits())),
            ("bytes", FieldValue::Bytes(vec![0, 255, 128])),
            ("debug", FieldValue::Debug("Some(3)".into())),
            ("error", FieldValue::Error("disk failure".into())),
        ].into_iter().map(|(name, value)| EventField { name: name.into(), value }).collect::<Vec<_>>();
        let span = EventSpan { id: 42, parent: None, name: "request".into(), target: "application".into(),
            fields: vec![EventField { name: "request_number".into(), value: FieldValue::Unsigned(7) }] };
        let event = ProducerEvent { sequence: 1, event_time: 1_700_000_000_001, kind: wire::EventKind::SpanNew,
            level: wire::EventLevel::Info, name: "request".into(), target: "application".into(), fields: vec![],
            context: vec![], span: Some(42), follows_from: None };
        let mut log = event.clone();
        log.sequence = 2; log.event_time += 1; log.kind = wire::EventKind::Log;
        log.name = "allocation".into(); log.fields = fields; log.context.push(span.clone());
        let mut close = event.clone();
        close.sequence = 4; close.event_time += 2; close.kind = wire::EventKind::SpanClose; close.context.push(span);
        let batch = EventBatch { request_id: "typed-events-v1".into(), source: "structured-sdk".into(),
            client_instance: [9; 16], events: vec![event, log, close] };
        let mut message = capnp::message::Builder::new_default();
        batch.encode(message.init_root::<wire::event_batch::Builder<'_>>()).unwrap();
        assert_eq!(EventBatch::decode(message.get_root_as_reader().unwrap()).unwrap(), batch);
        let receipt = producer.events(&batch).await.unwrap();
        assert_eq!(receipt.record_ids.len(), 3);
        assert_eq!(receipt.durability, wire::Durability::Buffered);
        let retried = producer.events(&batch).await.unwrap();
        same_artifact_on_retry(&receipt, &retried);
        let mut request = producer.capability().record_get_request();
        let mut reference = request.get().init_record(); reference.set_store_id(&receipt.store_id); reference.set_id(&receipt.record_ids[0]);
        let response = request.send().promise.await.unwrap();
        let record = rpc_ok(response.get().unwrap().get_result().unwrap());
        let position = match record.get_producer().unwrap().which().unwrap() {
            wire::optional_producer_position::Value(value) => value.unwrap(),
            _ => panic!("accepted producer record has no typed stream position"),
        };
        assert_eq!(position.get_sequence(), 1);
        let mut mcp = Mcp::start(&socket); mcp.initialize(1).await;
        let tracing_query = purrdf_lex::json::Object::new()
            .with("store_id", receipt.store_id.clone())
            .with("source", "structured-sdk")
            .with("layers", purrdf_lex::json::Object::new().with("metadata", true).with("diagnostic", false).with("content", false))
            .with("query", "PREFIX s: <urn:sparrow:vocab:> SELECT ?kind ?span WHERE { ?record s:tracingState \"complete\" ; s:eventKind ?kind ; s:observedSpan ?span } ORDER BY ?kind");
        let tracing_path = dir.path().join("tracing-query.json");
        std::fs::write(&tracing_path, purrdf_lex::json::write_compact(&tracing_query.clone().into())).unwrap();
        let tracing_cli = cli(format!("tcp://{address}"), &["sparql", tracing_path.to_str().unwrap()]);
        let tracing_mcp = mcp.tool(91, "sparql_query", tracing_query.into()).await;
        assert_eq!(tracing_mcp["isError"].as_bool(), Some(false));
        assert_eq!(tracing_mcp["structuredContent"]["rows"], tracing_cli["rows"]);
        assert_eq!(tracing_cli["answer_certainty"].as_str(), Some("exact"));
        let tracing_rows = tracing_cli["rows"]["native_result"]["results"]["bindings"].as_array().unwrap();
        assert_eq!(tracing_rows.len(), 3);
        for (row, kind) in tracing_rows.iter().zip(["log", "span_close", "span_new"]) {
            assert_eq!(row["kind"]["value"].as_str(), Some(kind));
            assert_eq!(row["span"]["value"].as_str(), Some("urn:sparrow:span:09090909090909090909090909090909:42"));
        }
        let mut next = batch.clone(); next.request_id = "typed-events-next".into();
        next.events = vec![batch.events[1].clone()]; next.events[0].sequence = 8; next.events[0].event_time += 1000;
        let next_receipt = producer.events(&next).await.unwrap();
        same_artifact_on_retry(&receipt, &producer.events(&batch).await.unwrap());
        assert_ne!(next_receipt.id, receipt.id);
        let mut read = producer.capability().bytes_read_request();
        let mut input = read.get().init_request();
        input.set_length(receipt.byte_length.try_into().unwrap());
        let mut evidence = input.init_evidence();
        evidence.set_store_id(&receipt.store_id); evidence.set_artifact(&receipt.id);
        let response = read.send().promise.await.unwrap();
        let bytes = rpc_ok(response.get().unwrap().get_result().unwrap()).get_data().unwrap().to_vec();
        let records = bytes.split(|byte| *byte == b'\n').filter(|line| !line.is_empty())
            .map(|line| purrdf_lex::json::read_slice(line, purrdf_lex::json::Limits::default()).unwrap()).collect::<Vec<_>>();
        assert_eq!(records.len(), 3);
        let fields = &records[1]["fields"];
        assert_eq!(fields[0]["value"].as_str(), Some("allocation failed\n\"quoted\" 😺"));
        assert_eq!(fields[1]["value"].as_bool(), Some(true));
        assert_eq!(fields[2]["value"].as_number().unwrap().lexeme(), i64::MIN.to_string());
        assert_eq!(fields[3]["value"].as_number().unwrap().lexeme(), u64::MAX.to_string());
        assert_eq!(fields[4]["value"].as_number().unwrap().lexeme(), i128::MIN.to_string());
        assert_eq!(fields[5]["value"].as_number().unwrap().lexeme(), u128::MAX.to_string());
        assert_eq!(fields[6]["bits"].as_number().unwrap().as_u64(), Some(0x7ff8_0000_0000_0042));
        assert_eq!(fields[6]["nonfinite"].as_str(), Some("nan"));
        assert!(fields[6].get("value").is_none());
        assert_eq!(fields[7]["bits"].as_number().unwrap().as_u64(), Some((-0.0_f64).to_bits()));
        assert_eq!(fields[8]["value"].as_number().unwrap().as_f64(), 0.125);
        assert_eq!(fields[9]["value"].as_str(), Some("00ff80"));
        assert_eq!(fields[10]["kind"].as_str(), Some("debug"));
        assert_eq!(fields[11]["kind"].as_str(), Some("error"));
        assert_eq!(records[1]["context"][0]["id"].as_number().unwrap().as_u64(), Some(42));
        assert_eq!(records[1]["sequence"].as_number().unwrap().as_u64(), Some(2));
        for (index, id) in receipt.record_ids.iter().enumerate() {
            let mut request = producer.capability().record_get_request();
            let mut reference = request.get().init_record(); reference.set_store_id(&receipt.store_id); reference.set_id(id);
            let response = request.send().promise.await.unwrap();
            let record = rpc_ok(response.get().unwrap().get_result().unwrap());
            match record.get_event_time().unwrap().which().unwrap() {
                wire::event_time::Known(value) => {
                    let value = value.unwrap();
                    assert_eq!(value.get_instant().unwrap().get_unix_millis(), batch.events[index].event_time);
                    let span = &bytes[value.get_source_start() as usize..value.get_source_end() as usize];
                    assert_eq!(span, batch.events[index].event_time.to_string().as_bytes());
                },
                wire::event_time::Unknown(_) => panic!("typed producer time was not indexed"),
            }
            assert_eq!(record.get_received_at().unwrap().get_unix_millis(), receipt.received_at);
        }
        let query = cli(&socket, &["records", "--source", "structured-sdk", "--text", "allocation",
            "--event-from", "2023-11-14T22:13:20.002Z", "--event-before", "2023-11-14T22:13:20.003Z"]);
        assert_eq!(query["rows"].as_array().unwrap().len(), 1);
        assert_eq!(query["rows"][0]["record_id"].as_str(), Some(receipt.record_ids[1].as_str()));
        let mut changed = batch.clone(); changed.events[1].fields[6].value = FieldValue::Float64Bits(0x7ff8_0000_0000_0043);
        assert!(matches!(producer.events(&changed).await.unwrap_err(), sparrow_client::Error::Domain { ref code, .. } if code == "CONFLICT"));
        // Generated callers cannot bypass SDK cardinality or relationship admission.
        let mut request = producer.capability().events_ingest_request();
        let mut invalid = request.get().init_batch(); invalid.set_request_id("too-many-events"); invalid.set_source("invalid");
        invalid.set_client_instance(&[9; 16]); invalid.init_events(257);
        let response = request.send().promise.await.unwrap();
        assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(_)));
        let mut request = producer.capability().events_ingest_request();
        let mut invalid = request.get().init_batch();
        invalid.set_request_id("wire-byte-quota"); invalid.set_source("refused-wire-quota"); invalid.set_client_instance(&[9; 16]);
        let mut event = invalid.init_events(1).get(0);
        event.set_sequence(1);
        event.init_fields(1).get(0).set_bytes(&vec![0; 64 * 1024]);
        let response = request.send().promise.await.unwrap();
        assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(_)));
        let mut request = producer.capability().source_time_get_request();
        request.get().set_schema_version(sparrow_client::SCHEMA_VERSION);
        request.get().set_source("refused-wire-quota");
        let response = request.send().promise.await.unwrap();
        assert!(matches!(rpc_ok(response.get().unwrap().get_result().unwrap()).which().unwrap(), wire::optional_source_time_profile::Absent(())));
        let mut request = producer.capability().source_time_define_request();
        let mut definition = request.get().init_definition();
        definition.set_schema_version(sparrow_client::SCHEMA_VERSION);
        definition.set_source("incompatible-events"); definition.set_path("/timestamp"); definition.set_representation(wire::TimeRepresentation::Rfc3339);
        let response = request.send().promise.await.unwrap();
        rpc_ok(response.get().unwrap().get_result().unwrap());
        let mut incompatible = batch.clone(); incompatible.source = "incompatible-events".into(); incompatible.request_id = "incompatible-event-source".into();
        assert!(matches!(producer.events(&incompatible).await.unwrap_err(), sparrow_client::Error::Domain { ref code, .. } if code == "CONFLICT"));
        let mut invalid = batch.clone(); invalid.request_id = "invalid-order".into(); invalid.events[1].sequence = 1;
        assert!(invalid.validate().is_err());
        invalid = batch.clone(); invalid.events[1].fields[0].value = FieldValue::Text("x".repeat(16 * 1024 + 1));
        assert!(invalid.validate().is_err());
        invalid = batch.clone(); invalid.events[1].context[0].parent = Some(42);
        assert!(invalid.validate().is_err());
        drop(producer); drop(daemon); std::fs::remove_file(&socket).unwrap();
        let daemon = start(&config, &socket).await;
        let producer = sparrow_client::Client::connect(&socket).await.unwrap();
        same_artifact_after_upgrade(&receipt, &producer.events(&batch).await.unwrap());
        same_artifact_after_upgrade(&receipt, &producer.artifact(&receipt.id).await.unwrap());
        let response = producer.capability().status_request().send().promise.await.unwrap();
        assert_eq!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(), 4);
        let response = producer.capability().status_request().send().promise.await.unwrap();
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        let rendered = cli(&socket, &["status"]);
        // #224: the tail registry evidence is on the wire and in the rendered status, empty
        // while no file was tailed without a stored checkpoint.
        let tail = status.get_tail_registry_evidence().unwrap();
        assert_eq!(tail.get_max_named(), sparrow_core::MAX_NAMED_UNRECORDED_TAILS as u32);
        assert_eq!((tail.get_total_records(), tail.get_retired_terminal()), (0, 0));
        let tail = &rendered["tail_registry_evidence"];
        assert_eq!(tail["named"].as_array().map(Vec::len), Some(0));
        assert_eq!(tail["other_files_exact"].as_bool(), Some(true));
        assert_eq!(tail["total_bytes"].as_str(), Some("0"));
        // #227: the source-time loss field is on the wire and in the rendered status, empty
        // while every source got a mapping (the 1024-source ceiling is tested in sparrow-core).
        let source_time = status.get_source_time_loss().unwrap();
        assert_eq!((source_time.get_total_batches(), source_time.get_total_events()), (0, 0));
        assert!(source_time.get_other_streams_exact());
        assert_eq!(rendered["source_time_loss"]["named"].as_array().map(Vec::len), Some(0));
        assert_eq!(rendered["source_time_loss"]["total_events"].as_str(), Some("0"));
        drop(producer); drop(daemon);
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn mcp_cancellation_admission_and_partial_frames_do_not_lose_messages() {
    use purrdf_lex::json::{Object, Value};
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("unresponsive.sock");
    // An isolated fault endpoint, never the real daemon or a model backend.
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let mut mcp = Mcp::start(&socket);
    mcp.call(
        1,
        "initialize",
        Object::new()
            .with("protocolVersion", "2025-11-25")
            .with("capabilities", Object::new())
            .with(
                "clientInfo",
                Object::new()
                    .with("name", "fault-fixture")
                    .with("version", "1"),
            )
            .into(),
    )
    .await;
    mcp.send(
        Object::new()
            .with("jsonrpc", "2.0")
            .with("method", "notifications/initialized")
            .into(),
    )
    .await;
    for id in 11..=14_u64 {
        mcp.send(
            Object::new()
                .with("jsonrpc", "2.0")
                .with("id", id)
                .with("method", "tools/call")
                .with(
                    "params",
                    Object::new()
                        .with("name", "status")
                        .with("arguments", Object::new()),
                )
                .into(),
        )
        .await;
    }
    let excess = mcp
        .call(
            15,
            "tools/call",
            Object::new()
                .with("name", "status")
                .with("arguments", Object::new())
                .into(),
        )
        .await;
    assert_eq!(
        excess["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("RESOURCE_LIMIT")
    );
    mcp.input
        .as_mut()
        .unwrap()
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":99,\"method\":\"pi")
        .await
        .unwrap();
    let (peer, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(peer); // Complete one pending call while its next input frame is incomplete.
    let failed = mcp.receive().await;
    assert!((11..=14).contains(&failed["id"].as_u64().unwrap()));
    assert_eq!(
        failed["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("RPC_FAILURE")
    );
    mcp.input
        .as_mut()
        .unwrap()
        .write_all(b"ng\"}\n")
        .await
        .unwrap();
    assert_eq!(mcp.receive().await["id"].as_u64(), Some(99));
    for id in 11..=14_u64 {
        mcp.send(
            Object::new()
                .with("jsonrpc", "2.0")
                .with("method", "notifications/cancelled")
                .with("params", Object::new().with("requestId", id))
                .into(),
        )
        .await;
    }
    let ping = mcp.call(100, "ping", Object::new().into()).await;
    assert!(ping.get("error").is_none());
    mcp.close(true).await;
    let mut oversized = Mcp::start(&socket);
    let mut bytes = vec![b' '; 128 * 1024 + 1];
    bytes.push(b'\n');
    if let Err(error) = oversized.input.as_mut().unwrap().write_all(&bytes).await {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }
    let refused = oversized.receive().await;
    assert_eq!(refused["id"], Value::Null);
    assert_eq!(refused["error"]["code"].as_i64(), Some(-32700));
    oversized.close(false).await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "runs longer than the ten-second default; run it with make test-long"]
async fn direct_promises_and_mcp_notifications_cancel_captures_without_closing_the_session() {
    use purrdf_lex::json::{Object, Value};
    use sparrow_test_support::anonymous_query_files;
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
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let (line, _) = sparrow_test_support::wide_jsonl_keys(1, 1, 0);
            let path = dir.path().join("cancel.jsonl");
            std::fs::write(&path, line.repeat(8000)).unwrap();
            let receipt = client
                .import_file("mcp-cancel-corpus", "cancel", wire::Format::Jsonl, &path)
                .await
                .unwrap();
            assert_eq!(receipt.record_ids.len(), 8000);
            let tcp = format!("tcp://{address}");
            for endpoint in [socket.to_str().unwrap(), tcp.as_str()] {
                use futures::FutureExt;
                let direct = if endpoint == tcp {
                    tcp_client(address).await.unwrap()
                } else {
                    sparrow_client::Client::connect(&socket).await.unwrap()
                };
                let scope = |mut scope: wire::scope::Builder<'_>| {
                    scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                    scope.reborrow().init_source().set_value("cancel");
                    scope
                        .reborrow()
                        .init_received_before()
                        .set_unix_millis(u64::MAX);
                    scope.set_limit(1);
                    scope.set_scan_budget(100000);
                };
                for name in ["records", "values", "text", "keys"] {
                    let promise = match name {
                        "records" => {
                            let mut request = direct.capability().records_search_request();
                            scope(request.get().init_query().init_scope());
                            request
                                .send()
                                .promise
                                .map(|result| result.map(|_| ()))
                                .boxed_local()
                        }
                        "values" => {
                            let mut request = direct.capability().values_search_request();
                            scope(request.get().init_query().init_scope());
                            request
                                .send()
                                .promise
                                .map(|result| result.map(|_| ()))
                                .boxed_local()
                        }
                        "text" => {
                            let mut request = direct.capability().text_search_request();
                            let mut query = request.get().init_query();
                            query.set_text("needle");
                            scope(query.init_scope());
                            request
                                .send()
                                .promise
                                .map(|result| result.map(|_| ()))
                                .boxed_local()
                        }
                        "keys" => {
                            let mut request = direct.capability().keys_list_request();
                            scope(request.get().init_scope());
                            request
                                .send()
                                .promise
                                .map(|result| result.map(|_| ()))
                                .boxed_local()
                        }
                        _ => unreachable!(),
                    };
                    let caller = tokio::task::spawn_local(promise);
                    let deadline = Instant::now() + Duration::from_secs(10);
                    loop {
                        assert!(
                            !caller.is_finished(),
                            "direct {name} finished before cancellation"
                        );
                        let files = anonymous_query_files(daemon.0.id(), &data).unwrap();
                        if files
                            .iter()
                            .any(|file| name == "keys" || name == "text" || file.len() > 0)
                        {
                            break;
                        }
                        assert!(
                            Instant::now() < deadline,
                            "direct {name} staging was not observed"
                        );
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    // Drop only this promise. Keep the SDK and its transport alive;
                    // native Cap'n Proto Finish must cancel this caller independently.
                    caller.abort();
                    assert!(caller.await.unwrap_err().is_cancelled());
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while !anonymous_query_files(daemon.0.id(), &data)
                        .unwrap()
                        .is_empty()
                    {
                        assert!(
                            Instant::now() < deadline,
                            "direct {name} staging survived Finish"
                        );
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    let response = direct
                        .capability()
                        .status_request()
                        .send()
                        .promise
                        .await
                        .unwrap();
                    let status = rpc_ok(response.get().unwrap().get_result().unwrap());
                    assert_eq!(status.get_record_read_handles(), 0);
                    assert_eq!(status.get_record_read_bytes(), 0);
                    assert_eq!(status.get_live_records(), 8000);
                    assert_eq!(
                        status.get_store_id().unwrap().to_str().unwrap(),
                        receipt.store_id
                    );
                }
                let mut mcp = Mcp::start(endpoint);
                mcp.initialize(1).await;
                for (ordinal, name) in [
                    "records_search",
                    "values_search",
                    "text_search",
                    "keys_list",
                ]
                .into_iter()
                .enumerate()
                {
                    assert!(
                        anonymous_query_files(daemon.0.id(), &data)
                            .unwrap()
                            .is_empty()
                    );
                    let id = if ordinal % 2 == 0 {
                        Value::from(40_u64 + ordinal as u64)
                    } else {
                        Value::from(format!("cancel-{ordinal}"))
                    };
                    let mut arguments = Object::new()
                        .with("source", "cancel")
                        .with("scan_budget", 100000_u64)
                        .with("page_size", 1_u64);
                    if name == "text_search" {
                        arguments.insert("text", Value::from("needle"));
                    }
                    mcp.send(
                        Object::new()
                            .with("jsonrpc", "2.0")
                            .with("id", id.clone())
                            .with("method", "tools/call")
                            .with(
                                "params",
                                Object::new()
                                    .with("name", name)
                                    .with("arguments", arguments),
                            )
                            .into(),
                    )
                    .await;
                    let deadline = Instant::now() + Duration::from_secs(10);
                    loop {
                        let files = anonymous_query_files(daemon.0.id(), &data).unwrap();
                        // Keys/scoring stage only after their complete aggregation/membership
                        // scan, so an empty anonymous file is the admitted in-flight witness.
                        if files.iter().any(|file| {
                            name == "keys_list" || name == "text_search" || file.len() > 0
                        }) {
                            break;
                        }
                        assert!(
                            Instant::now() < deadline,
                            "capture was not observed for {name}"
                        );
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    mcp.send(
                        Object::new()
                            .with("jsonrpc", "2.0")
                            .with("method", "notifications/cancelled")
                            .with(
                                "params",
                                Object::new()
                                    .with("requestId", id)
                                    .with("reason", "qualification"),
                            )
                            .into(),
                    )
                    .await;
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while !anonymous_query_files(daemon.0.id(), &data)
                        .unwrap()
                        .is_empty()
                    {
                        assert!(
                            Instant::now() < deadline,
                            "cancelled {name} staging survived"
                        );
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    // Only the ping responds: cancellation itself and the aborted tool
                    // must not produce an unsolicited or successful-prefix response.
                    assert!(
                        mcp.call(100 + ordinal as u64, "ping", Object::new().into())
                            .await
                            .get("error")
                            .is_none()
                    );
                    let status = mcp
                        .tool(200 + ordinal as u64, "status", Object::new().into())
                        .await;
                    assert_eq!(
                        status["structuredContent"]["record_read_handles"].as_str(),
                        Some("0")
                    );
                    assert_eq!(
                        status["structuredContent"]["record_read_bytes"].as_str(),
                        Some("0")
                    );
                    assert_eq!(
                        status["structuredContent"]["live_records"].as_str(),
                        Some("8000")
                    );
                }
                let mut page = mcp
                    .tool(
                        300,
                        "records_search",
                        Object::new()
                            .with("source", "cancel")
                            .with("scan_budget", 100000_u64)
                            .with("page_size", 1000_u64)
                            .into(),
                    )
                    .await["structuredContent"]
                    .clone();
                let snapshot = page["page"]["snapshot_id"].as_str().unwrap().to_owned();
                let mut ids = std::collections::BTreeSet::new();
                let mut request_id = 301;
                loop {
                    for row in page["rows"].as_array().unwrap() {
                        assert!(ids.insert(row["record_id"].as_str().unwrap().to_owned()));
                    }
                    let Some(cursor) = page["page"]["next_cursor"].as_str() else {
                        break;
                    };
                    page = mcp
                        .tool(
                            request_id,
                            "result_next",
                            Object::new()
                                .with("store_id", receipt.store_id.clone())
                                .with("cursor", cursor)
                                .into(),
                        )
                        .await["structuredContent"]
                        .clone();
                    request_id += 1;
                }
                assert_eq!(ids, receipt.record_ids.iter().cloned().collect());
                let released = mcp
                    .tool(
                        request_id,
                        "result_release",
                        Object::new()
                            .with("store_id", receipt.store_id.clone())
                            .with("snapshot_id", snapshot)
                            .into(),
                    )
                    .await;
                assert_eq!(
                    released["structuredContent"]["released"].as_bool(),
                    Some(true)
                );
                assert!(
                    anonymous_query_files(daemon.0.id(), &data)
                        .unwrap()
                        .is_empty()
                );
                mcp.close(true).await;
            }
            assert_eq!(cli(&socket, &["status"])["active_pins"].as_str(), Some("0"));
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn event_window_late_in_a_store_answers_complete_within_budget() {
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
            walk_fixture(directory.path(), &endpoint);
            // The walk visits 34 candidates; a budget covering them answers complete, once.
            let answer = walk_query(&endpoint, "walk-target", "40", None);
            assert_eq!(answer["receipt"]["execution"].as_str(), Some("complete"));
            assert_eq!(answer["receipt"]["certainty"].as_str(), Some("exact"));
            assert_eq!(
                answer["receipt_window"]["possibly_missed"].as_bool(),
                Some(false)
            );
            assert_eq!(walk_ids(&answer).len(), 4);
            assert!(answer["page"]["next_cursor"].is_null());
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn event_window_whose_source_predicate_rejects_most_candidates_pages_to_completion() {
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
            let expected = walk_fixture(directory.path(), &endpoint);
            // Budget 10 over 34 candidates, of which 30 fail the source predicate: each page
            // stops on the budget and the next cursor resumes the walk.
            let mut seen = Vec::new();
            let mut cursor: Option<String> = None;
            let mut pages = 0;
            loop {
                let page = walk_query(&endpoint, "walk-target", "10", cursor.as_deref());
                pages += 1;
                assert!(pages <= 20, "the walk did not reach the present");
                seen.extend(walk_ids(&page));
                match page["page"]["next_cursor"].as_str() {
                    Some(next) => {
                        assert_eq!(page["receipt"]["execution"].as_str(), Some("limited"));
                        cursor = Some(next.to_owned());
                    }
                    None => {
                        assert_eq!(page["receipt"]["execution"].as_str(), Some("complete"));
                        break;
                    }
                }
            }
            assert!(
                pages > 1,
                "budget 10 must not cover 34 candidates in one page"
            );
            seen.sort();
            assert_eq!(seen, expected, "no target lost or repeated across pages");
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn exhausted_event_walk_is_marked_incomplete_and_its_cursor_resumes_without_loss() {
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
            let expected = walk_fixture(directory.path(), &endpoint);
            let first = walk_query(&endpoint, "walk-target", "10", None);
            assert_eq!(first["receipt"]["execution"].as_str(), Some("limited"));
            assert_eq!(first["receipt"]["certainty"].as_str(), Some("incomplete"));
            assert_eq!(
                first["receipt_window"]["possibly_missed"].as_bool(),
                Some(true)
            );
            let cursor = first["page"]["next_cursor"]
                .as_str()
                .expect("an exhausted walk carries a continuation")
                .to_owned();
            // The cursor is bound to its query: another source is refused with a typed error.
            let mismatch = cli_failure(
                &endpoint,
                &[
                    "records",
                    "--source",
                    "walk-bg",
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
            assert!(mismatch.contains("CONFLICT"), "{mismatch}");
            // `records` bounds its budget like its siblings: 1 to 100000.
            for budget in ["0", "100001"] {
                let refused = cli_failure(
                    &endpoint,
                    &[
                        "records",
                        "--source",
                        "walk-target",
                        "--scan-budget",
                        budget,
                    ],
                );
                assert!(refused.contains("scan-budget 1..100000"), "{refused}");
            }
            // Resuming the same query reads each target once and nothing is lost.
            let mut seen = walk_ids(&first);
            let mut next = Some(cursor);
            while let Some(cursor) = next {
                let page = walk_query(&endpoint, "walk-target", "10", Some(&cursor));
                seen.extend(walk_ids(&page));
                next = page["page"]["next_cursor"].as_str().map(str::to_owned);
            }
            seen.sort();
            assert_eq!(seen, expected);
        })
        .await;
}
