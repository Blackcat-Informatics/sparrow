// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Consumption: file watches, shipping, claims and the segment set.

#[path = "common.rs"]
#[allow(dead_code)]
mod common;

use common::*;

#[tokio::test(flavor = "current_thread")]
async fn explicit_handoff_consumes_exact_generations_and_replays_after_removal_and_restart() {
    tokio::task::LocalSet::new().run_until(async {
        use sparrow_client::{CompletedHandoff, CompletedFileIdentity, HandoffReceipt};
        use std::os::unix::ffi::OsStrExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("completed"); std::fs::create_dir(&root).unwrap();
        let data = dir.path().join("store"); let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        append_consume_config(&config, &root, 600_000, 16, 16);
        let daemon = start(&config, &socket).await;
        let client = sparrow_client::Client::connect(&socket).await.unwrap();
        let input = root.join("finished.jsonl"); let original = b"{\"message\":\"explicit handoff\"}\r\n";
        std::fs::write(&input, original).unwrap();
        let intent_file = dir.path().join("handoff.capnp");
        let prepared = cli(&socket, &["watch", "handoff-prepare", "explicit-1", "completed", "1", "finished.jsonl", intent_file.to_str().unwrap()]);
        assert_eq!(prepared["phase"].as_str(), Some("prepared"));
        assert!(input.exists());
        let intent = CompletedHandoff::read(std::fs::File::open(&intent_file).unwrap()).unwrap();
        let saved_bytes = std::fs::read(&intent_file).unwrap();
        let duplicate_prepare = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture")).arg(&socket)
            .args(["watch", "handoff-prepare", "explicit-1", "completed", "1", "finished.jsonl", intent_file.to_str().unwrap()]).admitted_output().unwrap();
        assert!(!duplicate_prepare.status.success());
        assert_eq!(std::fs::read(&intent_file).unwrap(), saved_bytes);
        let unsafe_intent = root.join("must-not-consume.capnp");
        let unsafe_prepare = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture")).arg(&socket)
            .args(["watch", "handoff-prepare", "unsafe-intent", "completed", "1", "finished.jsonl", unsafe_intent.to_str().unwrap()]).admitted_output().unwrap();
        assert!(!unsafe_prepare.status.success()); assert!(!unsafe_intent.exists());
        assert!(matches!(client.handoff_get(&intent).await, Err(sparrow_client::Error::Domain { code, .. }) if code == "NOT_FOUND"));
        for variation in 0..4 {
            let mut invalid = intent.clone(); invalid.request_id = format!("invalid-{variation}");
            match variation {
                0 => invalid.watch_revision += 1,
                1 => invalid.generation.inode += 1,
                2 => invalid.relative_path = b"../outside".to_vec(),
                _ => invalid.watch = "unregistered".into(),
            }
            assert!(matches!(client.handoff(&invalid).await, Err(sparrow_client::Error::Domain { code, .. }) if matches!(code.as_str(), "CONFLICT" | "INVALID_ARGUMENT" | "NOT_FOUND")));
            assert!(matches!(client.handoff_get(&invalid).await, Err(sparrow_client::Error::Domain { code, .. }) if matches!(code.as_str(), "INVALID_ARGUMENT" | "NOT_FOUND")));
        }
        let mut foreign = client.capability().watch_handoff_request();
        intent.encode(foreign.get().init_request()).unwrap();
        foreign.get().get_request().unwrap().set_store_id("store:foreign");
        let response = foreign.send().promise.await.unwrap();
        assert!(matches!(response.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(error) if error.as_ref().unwrap().get_code().unwrap().to_str().unwrap() == "STORE_MISMATCH"));
        let admitted = cli(&socket, &["watch", "handoff", intent_file.to_str().unwrap()]);
        assert_eq!(admitted["phase"].as_str(), Some("reserved"));
        assert_eq!(admitted["durability"].as_str(), Some("durable"));
        // Explicit producer handoff bypasses the configured ten-minute quiet interval.
        watch_until(client.capability(), |w| w.get_completed_claims() == 1 && w.get_pending_claims() == 0).await;
        let completed = client.handoff_get(&intent).await.unwrap();
        assert_eq!(completed.phase, wire::HandoffPhase::Removed);
        assert_eq!(completed.import_id, admitted["import_id"].as_str().unwrap());
        assert!(!input.exists());
        let artifact = completed.artifact_id.as_ref().unwrap();
        let ingestion = agent_ingestion_status(&socket, client.capability(), &intent.store_id, &sparrow_client::IngestSelector::Handoff(intent.request_id.clone())).await;
        assert_eq!(ingestion["deletion"].as_str(), Some("removed"));
        assert_eq!(ingestion["accepted"]["artifact_id"].as_str(), Some(artifact.as_str()));
        assert_eq!(ingestion["json"]["complete"].as_str(), Some("1"));
        assert_eq!(ingestion["rdf"]["complete"].as_str(), Some("1"));
        assert_eq!(ingestion["text"]["complete"].as_str(), Some("1"));
        assert!(!ingestion["removed_at"].is_null());
        let export = dir.path().join("original-export.jsonl");
        cli(&socket, &["bytes", &intent.store_id, artifact, "0", &original.len().to_string(), export.to_str().unwrap()]);
        assert_eq!(std::fs::read(export).unwrap(), original);
        std::fs::write(&input, b"replacement must remain\n").unwrap();
        assert_eq!(client.handoff(&intent).await.unwrap(), completed);
        let mut changed = intent.clone(); changed.generation = CompletedFileIdentity::capture(&input.metadata().unwrap());
        assert!(matches!(client.handoff(&changed).await, Err(sparrow_client::Error::Domain { code, .. }) if code == "CONFLICT"));
        // The SDK carries non-UTF8 filenames without a JSON envelope or lossy conversion.
        let raw_path = b"raw-\xff.jsonl";
        let raw_file = root.join(std::ffi::OsStr::from_bytes(raw_path));
        std::fs::write(&raw_file, original).unwrap();
        let raw_intent = CompletedHandoff { request_id: "explicit-raw".into(), relative_path: raw_path.to_vec(), generation: CompletedFileIdentity::capture(&raw_file.metadata().unwrap()), ..intent.clone() };
        client.handoff(&raw_intent).await.unwrap();
        watch_until(client.capability(), |w| w.get_completed_claims() == 2 && w.get_pending_claims() == 0).await;
        assert!(!raw_file.exists());
        let raw_completed: HandoffReceipt = client.handoff_get(&raw_intent).await.unwrap();
        assert_ne!(raw_completed.artifact_id, completed.artifact_id);
        cli(&socket, &["watch", "remove", "remove-after-handoff", "completed", "1"]);
        let mut after_remove = intent.clone(); after_remove.request_id = "after-removal".into();
        assert!(matches!(client.handoff(&after_remove).await, Err(sparrow_client::Error::Domain { code, .. }) if matches!(code.as_str(), "CONFLICT" | "NOT_FOUND")));
        assert_eq!(client.handoff(&intent).await.unwrap(), completed);
        assert!(cli(&socket, &["watch", "list"])["watches"].as_array().unwrap().is_empty());
        drop(client); drop(daemon); std::fs::remove_file(&socket).unwrap();
        let daemon = start(&config, &socket).await;
        let client = sparrow_client::Client::connect(&socket).await.unwrap();
        assert_eq!(client.handoff(&intent).await.unwrap(), completed);
        assert_eq!(client.handoff(&raw_intent).await.unwrap(), raw_completed);
        assert_eq!(cli(&socket, &["watch", "handoff-status", intent_file.to_str().unwrap()])["phase"].as_str(), Some("removed"));
        assert_eq!(std::fs::read(&input).unwrap(), b"replacement must remain\n");
        let response = client.capability().status_request().send().promise.await.unwrap();
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        assert_eq!(status.get_store_format().unwrap().to_str().unwrap(), "sparrow.store/597");
        assert_eq!(status.get_live_records(), 2);
        assert!(status.get_consume_watches().unwrap().is_empty());
        drop(client); drop(daemon);
    }).await;
}

/// INVARIANT: a `watch put` whose root lies inside a path the daemon writes (here the
/// archive directory) is refused naming both paths, because live watches come from the stored
/// catalog and `server.toml` only seeds it; a root beside those paths is still accepted.
#[tokio::test(flavor = "current_thread")]
async fn watch_put_refuses_a_root_inside_a_daemon_output_path() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let archive = dir.path().join("archive");
            let inside = archive.join("inside");
            let beside = dir.path().join("beside");
            std::fs::create_dir_all(&inside).unwrap();
            std::fs::create_dir(&beside).unwrap();
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(&format!("[archive]\ndir = {archive:?}\n"));
            std::fs::write(&config, text).unwrap();
            let _daemon = start(&config, &socket).await;
            let put = |root: &Path, request: &str| {
                let file = dir.path().join(format!("{request}.toml"));
                let definition = watch_definition(root, request, 30_000, 16, 16);
                std::fs::write(&file, toml::to_string(&definition).unwrap()).unwrap();
                Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .args(endpoint_args(&socket))
                    .args(["watch", "put", request, "0", file.to_str().unwrap()])
                    .admitted_output()
                    .unwrap()
            };
            let refused = put(&inside, "inside");
            let errors = String::from_utf8_lossy(&refused.stderr);
            assert!(!refused.status.success(), "{errors}");
            assert!(errors.contains("overlaps archive.dir"), "{errors}");
            assert!(errors.contains(&inside.display().to_string()), "{errors}");
            let accepted = put(&beside, "beside");
            assert!(
                accepted.status.success(),
                "{}",
                String::from_utf8_lossy(&accepted.stderr)
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn typed_watch_administration_is_durable_revisioned_and_does_not_resurrect_removed_authority()
{
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let definition_file = dir.path().join("definition.toml");
            let mut definition = watch_definition(&root, "completed", 30_000, 16, 16);
            std::fs::write(&definition_file, toml::to_string(&definition).unwrap()).unwrap();
            let daemon = start(&config, &socket).await;
            assert!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            let created = cli(
                &socket,
                &[
                    "watch",
                    "put",
                    "watch-create",
                    "0",
                    definition_file.to_str().unwrap(),
                ],
            );
            assert_eq!(created["durability"].as_str(), Some("durable"));
            assert_eq!(created["watch"]["revision"].as_str(), Some("1"));
            assert_eq!(created["watch"]["enabled"].as_bool(), Some(true));
            assert_eq!(
                cli(
                    &socket,
                    &[
                        "watch",
                        "put",
                        "watch-create",
                        "0",
                        definition_file.to_str().unwrap()
                    ]
                ),
                created
            );
            definition.quiet_ms = 300;
            std::fs::write(&definition_file, toml::to_string(&definition).unwrap()).unwrap();
            let updated = cli(
                &socket,
                &[
                    "watch",
                    "put",
                    "watch-update",
                    "1",
                    definition_file.to_str().unwrap(),
                ],
            );
            assert_eq!(updated["watch"]["revision"].as_str(), Some("2"));
            for (request, expected) in [("watch-create", "0"), ("stale-update", "1")] {
                let failed = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args([
                        "watch",
                        "put",
                        request,
                        expected,
                        definition_file.to_str().unwrap(),
                    ])
                    .admitted_output()
                    .unwrap();
                assert!(!failed.status.success());
                assert!(String::from_utf8_lossy(&failed.stderr).contains("CONFLICT"));
            }
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            // A missing explicit source-retirement contract never authorizes a watch.
            let mut call = producer.capability().watch_put_request();
            let mut input = call.get().init_request();
            input.set_store_id(&producer.discovery().store_id);
            input.set_request_id("no-contract");
            let mut watch = input.init_definition();
            watch.set_id("unacknowledged");
            watch.set_root(root.to_str().unwrap());
            watch.set_source("source");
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
                    "INVALID_ARGUMENT"
                ),
                wire::result::Ok(_) => panic!("unacknowledged producer contract admitted"),
            }
            // Store scoping precedes any registry mutation or filesystem action.
            let mut call = producer.capability().watch_remove_request();
            let mut input = call.get().init_request();
            input.set_store_id("store:foreign");
            input.set_request_id("foreign-remove");
            input.set_id("completed");
            input.set_expected_revision(2);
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
                    "STORE_MISMATCH"
                ),
                wire::result::Ok(_) => panic!("foreign watch mutation admitted"),
            }
            // A newly configured watch reaches the actual canonical ingestion caller.
            std::fs::write(
                root.join("accepted.jsonl"),
                b"{\"message\":\"administrative intake\"}\r\n",
            )
            .unwrap();
            watch_until(producer.capability(), |watch| {
                watch.get_completed_claims() == 1
            })
            .await;
            let result = cli(
                &socket,
                &[
                    "values",
                    "--source",
                    "consume-acceptance",
                    "--path",
                    "/message",
                    "--decoded",
                    "administrative intake",
                ],
            );
            assert_eq!(result["rows"].as_array().unwrap().len(), 1);
            assert!(!root.join("accepted.jsonl").exists());
            let removed = cli(
                &socket,
                &["watch", "remove", "watch-remove", "completed", "2"],
            );
            assert_eq!(removed["watch"]["revision"].as_str(), Some("3"));
            assert_eq!(removed["watch"]["enabled"].as_bool(), Some(false));
            assert!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            std::fs::write(
                root.join("preserved.jsonl"),
                b"preserved after administrative removal",
            )
            .unwrap();
            drop(producer);
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            // Stale startup configuration is bootstrap-only once the catalog exists.
            append_consume_config(&config, &root, 0, 16, 16);
            let _daemon = start(&config, &socket).await;
            assert!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                cli(
                    &socket,
                    &["watch", "remove", "watch-remove", "completed", "2"]
                ),
                removed
            );
            definition.quiet_ms = 30_000;
            std::fs::write(&definition_file, toml::to_string(&definition).unwrap()).unwrap();
            assert_eq!(
                cli(
                    &socket,
                    &[
                        "watch",
                        "put",
                        "watch-create",
                        "0",
                        definition_file.to_str().unwrap()
                    ]
                ),
                created
            );
            assert!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            tokio::time::sleep(Duration::from_millis(600)).await;
            assert_eq!(
                std::fs::read(root.join("preserved.jsonl")).unwrap(),
                b"preserved after administrative removal"
            );
            assert_eq!(
                cli(&socket, &["status"])["store_format"].as_str(),
                Some("sparrow.store/596")
            );
        })
        .await;
}

/// INVARIANT (#222, #214): the running watch loop keeps a claim's failure when a different claim
/// succeeds. This drives the real success path (the loop's call to `record_claim_success` after
/// a publication through the daemon's ingest socket), which the worker's unit test of the method
/// cannot pin: a loop that cleared the failure on any success would pass that test and fail
/// here. A claim whose private source is gone stays pending and fails; a file that arrives
/// after its first failed attempt is consumed; at the status that first reports that file's
/// completion, the stuck claim's failure must still be there. The stuck claim's retry is 5
/// seconds after its failure and the file completes after its quiet time, so the success is
/// observed before the retry can set the failure again.
#[tokio::test(flavor = "current_thread")]
async fn another_claims_publication_leaves_a_stuck_claims_failure_in_status() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::{ServerConfig, consumption::ClaimRoot};
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_consume_config(&config, &root, 100, 16, 16);
            let lost = {
                let store = ServerConfig::read(&config).unwrap().open_store().unwrap();
                let owner = ClaimRoot::open(store, "completed", &root).unwrap();
                let path = root.join("lost.jsonl");
                std::fs::write(&path, b"{\"name\":\"lost\"}\n").unwrap();
                let identity =
                    sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap());
                let journal = owner
                    .reserve(
                        Path::new("lost.jsonl"),
                        identity,
                        "consume-acceptance",
                        "jsonl",
                    )
                    .await
                    .unwrap();
                owner
                    .recover(&journal.import_id, sparrow_server::now().unwrap())
                    .await
                    .unwrap();
                std::fs::remove_file(root.join(".sparrow-inflight").join(&journal.import_id))
                    .unwrap();
                journal.import_id
            };
            let _daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(producer.capability(), |watch| {
                watch.get_pending_claims() == 1
                    && matches!(
                        watch.get_failure().unwrap().which().unwrap(),
                        wire::optional_text::Value(_)
                    )
            })
            .await;
            std::fs::write(root.join("fresh.jsonl"), b"{\"name\":\"fresh\"}\n").unwrap();
            let at_completion = std::cell::RefCell::new(None);
            watch_until(producer.capability(), |watch| {
                if watch.get_completed_claims() == 0 {
                    return false;
                }
                let failure = match watch.get_failure().unwrap().which().unwrap() {
                    wire::optional_text::Value(text) => {
                        Some(text.unwrap().to_str().unwrap().to_owned())
                    }
                    wire::optional_text::Absent(()) => None,
                };
                *at_completion.borrow_mut() = Some((watch.get_pending_claims(), failure));
                true
            })
            .await;
            let (pending, failure) = at_completion.into_inner().unwrap();
            assert_eq!(pending, 1, "the stuck claim is still pending");
            let failure =
                failure.expect("the stuck claim's failure vanished with another claim's success");
            assert!(failure.contains(&lost), "{failure}");
        })
        .await;
}

/// INVARIANT (D118): `watch retire-claim` retires only a claim that can never complete. A
/// claim whose private source still exists is refused; one whose private source is missing
/// leaves pending_claims, is listed as retired-unrecoverable in status and the watch listing
/// with its caller and reason, and writes one journal line. A file that arrives while a claim
/// is stuck keeps the drain a store stop waits for (waiting files plus pending claims) above
/// zero; once every claim is retired and the file is consumed it reaches zero.
#[tokio::test(flavor = "current_thread")]
async fn retire_claim_clears_only_an_unrecoverable_claim_and_lets_the_drain_reach_zero() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::{ServerConfig, consumption::ClaimRoot};
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_consume_config(&config, &root, 1_000, 16, 16);
            // Two claims whose sources moved into the private claim directory.
            let [lost, replaced] = {
                let store = ServerConfig::read(&config).unwrap().open_store().unwrap();
                let owner = ClaimRoot::open(store, "completed", &root).unwrap();
                let mut ids = Vec::new();
                for name in ["lost.jsonl", "replaced.jsonl"] {
                    let path = root.join(name);
                    std::fs::write(&path, format!("{{\"name\":\"{name}\"}}\n")).unwrap();
                    let identity =
                        sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap());
                    let journal = owner
                        .reserve(Path::new(name), identity, "consume-acceptance", "jsonl")
                        .await
                        .unwrap();
                    owner
                        .recover(&journal.import_id, sparrow_server::now().unwrap())
                        .await
                        .unwrap();
                    ids.push(journal.import_id);
                }
                <[String; 2]>::try_from(ids).unwrap()
            };
            let inflight = root.join(".sparrow-inflight");
            // One private source is gone; the other is a different file, so neither recovers.
            std::fs::remove_file(inflight.join(&lost)).unwrap();
            std::fs::remove_file(inflight.join(&replaced)).unwrap();
            std::fs::write(inflight.join(&replaced), b"not the claimed generation\n").unwrap();
            let log = dir.path().join("daemon.log");
            let daemon = start_with_stderr(
                &config,
                &socket,
                Stdio::from(std::fs::File::create(&log).unwrap()),
            )
            .await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(producer.capability(), |watch| {
                watch.get_pending_claims() == 2
                    && matches!(
                        watch.get_failure().unwrap().which().unwrap(),
                        wire::optional_text::Value(_)
                    )
            })
            .await;
            // `watch claims` names each stuck claim as pending, with the reason its latest
            // attempt stayed pending and how long since it was first seen (issue 160).
            let mut claims = cli(&socket, &["watch", "claims"]);
            let claims_deadline = Instant::now() + HANG_GUARD;
            loop {
                let rows = claims["claims"].as_array().unwrap();
                if rows.len() == 2 && rows.iter().all(|row| row["attempts"].as_u64() >= Some(1)) {
                    break;
                }
                assert!(
                    Instant::now() < claims_deadline,
                    "the stuck claims never recorded an attempt: {claims:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
                claims = cli(&socket, &["watch", "claims"]);
            }
            assert_eq!(claims["pending"].as_u64(), Some(2), "{claims:?}");
            for row in claims["claims"].as_array().unwrap() {
                assert_eq!(row["state"].as_str(), Some("pending"), "{row:?}");
                assert!(row["attempts"].as_u64() >= Some(1), "{row:?}");
                assert!(row["last_pending_reason"].as_str().is_some(), "{row:?}");
                assert!(
                    row["first_seen"].as_str().is_some() && row["age_ms"].as_str().is_some(),
                    "{row:?}"
                );
            }
            let retire = |claim: &str| {
                Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                    .arg(&socket)
                    .args([
                        "watch",
                        "retire-claim",
                        "completed",
                        claim,
                        "source deleted",
                    ])
                    .admitted_output()
                    .unwrap()
            };

            // A private source that exists is recoverable or needs reconciliation, never retiring.
            let refused = retire(&replaced);
            assert!(!refused.status.success());
            let stderr = String::from_utf8_lossy(&refused.stderr);
            assert!(
                stderr.contains("CONFLICT") && stderr.contains("still exists"),
                "{stderr}"
            );
            // MCP reaches the same operation and refusal.
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            let store_id = cli(&socket, &["status"])["store_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let refused = mcp
                .tool(
                    2,
                    "watch_claim_retire",
                    purrdf_lex::json::Object::new()
                        .with("store_id", store_id.as_str())
                        .with("watch", "completed")
                        .with("claim_id", replaced.as_str())
                        .with("reason", "source deleted")
                        .into(),
                )
                .await;
            assert_eq!(refused["isError"].as_bool(), Some(true), "{refused:?}");
            assert_eq!(
                refused["structuredContent"]["error"]["code"].as_str(),
                Some("CONFLICT"),
                "{refused:?}"
            );
            drop(mcp);

            // Reconcile the replaced private entry (set its bytes aside): both claims are now
            // unrecoverable. Which claim's failure the watch shows depends on retry timing, so
            // the keep-another-claim's-failure rule is tested in the watch worker's unit tests.
            std::fs::rename(inflight.join(&replaced), dir.path().join("set-aside")).unwrap();
            let retired = cli(
                &socket,
                &[
                    "watch",
                    "retire-claim",
                    "completed",
                    &lost,
                    "source deleted",
                ],
            );
            let claim = &retired["retired_claim"];
            assert_eq!(claim["claim_id"].as_str(), Some(lost.as_str()));
            assert_eq!(claim["state"].as_str(), Some("retired-unrecoverable"));
            assert_eq!(claim["reason"].as_str(), Some("source deleted"));
            assert!(
                claim["caller"].as_str().unwrap().starts_with("unix uid="),
                "{claim:?}"
            );
            let status = cli(&socket, &["status"]);
            let watch = &status["consume_watches"][0];
            assert_eq!(watch["pending_claims"].as_u64(), Some(1), "{watch:?}");
            assert_eq!(
                watch["retired_claims"][0]["claim_id"].as_str(),
                Some(lost.as_str())
            );
            let listed = cli(&socket, &["watch", "list"]);
            assert_eq!(
                listed["watches"][0]["retired_claims"][0]["claim_id"].as_str(),
                Some(lost.as_str())
            );
            // A second retirement of the same claim is refused, not recorded again.
            assert!(!retire(&lost).status.success());

            // A file arrives while a claim is stuck: the drain a store stop waits for
            // (waiting files plus pending claims) is not zero, because the unrecoverable
            // claim stays pending however the new file fares.
            std::fs::write(root.join("waiting.jsonl"), b"{\"waiting\":1}\n").unwrap();
            assert!(root.join("waiting.jsonl").exists());
            assert!(
                cli(&socket, &["status"])["consume_watches"][0]["pending_claims"]
                    .as_u64()
                    .unwrap()
                    >= 1
            );

            // Retiring the last stuck claim lets the waiting file drain and the drain reach
            // zero. Only retired claims ever failed, so no failure remains.
            cli(
                &socket,
                &[
                    "watch",
                    "retire-claim",
                    "completed",
                    &replaced,
                    "source deleted",
                ],
            );
            watch_until(producer.capability(), |watch| {
                watch.get_pending_claims() == 0 && watch.get_completed_claims() >= 1
            })
            .await;
            let status = cli(&socket, &["status"]);
            let watch = &status["consume_watches"][0];
            assert_eq!(watch["pending_claims"].as_u64(), Some(0), "{watch:?}");
            assert_eq!(watch["retired_claims"].as_array().unwrap().len(), 2);
            assert!(watch["failure"].is_null(), "{watch:?}");
            // Both stuck claims went pending in the window and ended abandoned; none pends.
            let claims = cli(
                &socket,
                &["watch", "claims", "--since", "2000-01-01T00:00:00Z"],
            );
            assert_eq!(claims["abandoned"].as_u64(), Some(2), "{claims:?}");
            assert_eq!(claims["pending"].as_u64(), Some(0), "{claims:?}");
            let waiting = std::fs::read_dir(&root)
                .unwrap()
                .filter(|entry| entry.as_ref().unwrap().file_name() != ".sparrow-inflight")
                .count();
            assert_eq!(waiting, 0, "no file waits in the root");
            drop(producer);
            drop(daemon);
            let journal = std::fs::read_to_string(&log).unwrap();
            assert_eq!(
                journal
                    .lines()
                    .filter(|line| line.contains("retired-unrecoverable"))
                    .count(),
                2,
                "one journal line per retirement: {journal}"
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn removed_watch_keeps_durable_claim_recovery_and_refuses_root_rebinding() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::{ServerConfig, consumption::ClaimRoot};
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            let other = dir.path().join("other");
            std::fs::create_dir(&root).unwrap();
            std::fs::create_dir(&other).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_consume_config(&config, &root, 30_000, 16, 16);
            let id = {
                let store = ServerConfig::read(&config).unwrap().open_store().unwrap();
                let owner = ClaimRoot::open(store, "completed", &root).unwrap();
                let path = root.join("unfinished.jsonl");
                std::fs::write(&path, b"{\"message\":\"original claim\"}\n").unwrap();
                let identity =
                    sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap());
                let journal = owner
                    .reserve(
                        Path::new("unfinished.jsonl"),
                        identity,
                        "consume-acceptance",
                        "jsonl",
                    )
                    .await
                    .unwrap();
                owner
                    .recover(&journal.import_id, sparrow_server::now().unwrap())
                    .await
                    .unwrap();
                journal.import_id
            };
            let private = root.join(".sparrow-inflight").join(&id);
            std::fs::write(&private, b"late writer must not be retired").unwrap();
            let daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(producer.capability(), |watch| {
                watch.get_pending_claims() == 1
                    && matches!(
                        watch.get_failure().unwrap().which().unwrap(),
                        wire::optional_text::Value(_)
                    )
            })
            .await;
            let removed = cli(
                &socket,
                &["watch", "remove", "drain-watch", "completed", "1"],
            );
            assert_eq!(removed["watch"]["enabled"].as_bool(), Some(false));
            watch_until(producer.capability(), |watch| {
                !watch.get_enabled()
                    && watch.get_pending_claims() == 1
                    && watch.get_candidates() == 0
                    && watch.get_directories() == 0
            })
            .await;
            let definition = dir.path().join("rebind.toml");
            std::fs::write(
                &definition,
                toml::to_string(&watch_definition(&other, "completed", 0, 16, 16)).unwrap(),
            )
            .unwrap();
            let failed = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .arg(&socket)
                .args([
                    "watch",
                    "put",
                    "rebind-pending",
                    "2",
                    definition.to_str().unwrap(),
                ])
                .admitted_output()
                .unwrap();
            assert!(!failed.status.success());
            assert!(String::from_utf8_lossy(&failed.stderr).contains("CONFLICT"));
            assert!(!other.join(".sparrow-inflight").exists());
            std::fs::write(
                root.join("new-input.jsonl"),
                b"new input remains outside the removed watch",
            )
            .unwrap();
            drop(producer);
            drop(daemon);
            std::fs::remove_file(&socket).unwrap();
            let _daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(producer.capability(), |watch| {
                !watch.get_enabled()
                    && watch.get_pending_claims() == 1
                    && matches!(
                        watch.get_failure().unwrap().which().unwrap(),
                        wire::optional_text::Value(_)
                    )
            })
            .await;
            assert_eq!(
                cli(
                    &socket,
                    &["watch", "remove", "drain-watch", "completed", "1"]
                ),
                removed
            );
            assert_eq!(
                std::fs::read(&private).unwrap(),
                b"late writer must not be retired"
            );
            assert_eq!(
                std::fs::read(root.join("new-input.jsonl")).unwrap(),
                b"new input remains outside the removed watch"
            );
            assert_eq!(
                cli(&socket, &["status"])["live_records"].as_str(),
                Some("0")
            );
        })
        .await;
}

/// INVARIANT: a query-only daemon on a copy of a store with a registered watch answers reads
/// as a normal daemon does, opens and claims nothing in the stored watch root, and refuses
/// writes with `READ_ONLY` before acting on them. A `--no-intake` daemon on the same copy
/// also opens and claims nothing there, yet its maintenance worker finishes the migrations.
#[tokio::test(flavor = "current_thread")]
async fn copy_daemons_claim_nothing_query_only_refuses_writes_and_no_intake_migrates() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_consume_config(&config, &root, 0, 16, 16);
            let daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let ready = dir.path().join("ready.jsonl");
            let consumed = root.join("consumed.jsonl");
            // A zero quiet interval can admit a visible file before its writer closes it.
            // Hand off this completed fixture through MOVED_TO.
            std::fs::write(&ready, b"{\"copy\":1}\n").unwrap();
            std::fs::rename(&ready, &consumed).unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_completed_claims() == 1 && watch.get_pending_claims() == 0
            })
            .await;
            assert!(!consumed.exists(), "the normal daemon owns the root");
            drop(client);
            drop(daemon);

            let copy = dir.path().join("copy");
            std::fs::create_dir(&copy).unwrap();
            let copied = copy.join("store");
            let status = Command::new("cp")
                .args(["-a", "--reflink=auto", "--"])
                .arg(&data)
                .arg(&copied)
                .status()
                .unwrap();
            assert!(status.success());
            // The copy owes the schema 69 owner index migration, the source summary migration and a
            // source timeline rebuild, which only a maintenance worker runs.
            let db = sparrow_test_support::catalog_db(&copied).unwrap();
            sparrow_test_support::pending_schema_69_migrations(&db).unwrap();
            sparrow_test_support::pending_source_summary_migration(&db).unwrap();
            sparrow_test_support::stale_source_context_cache(&db).unwrap();
            drop(db);
            let copy_socket = copied.join("rpc.sock");
            let copy_config = write_server_config(&copy, &copied, &copy_socket);
            let query = start_with(
                &copy_config,
                &copy_socket,
                Stdio::inherit(),
                &["--query-only"],
            )
            .await;
            let waiting = root.join("waiting.jsonl");
            std::fs::write(&waiting, b"{\"copy\":2}\n").unwrap();
            let client = sparrow_client::Client::connect(&copy_socket).await.unwrap();
            let store = client.discovery().store_id.clone();

            let response = client
                .capability()
                .status_request()
                .send()
                .promise
                .await
                .unwrap();
            let status = rpc_ok(response.get().unwrap().get_result().unwrap());
            assert!(status.get_query_only());
            let watches = status.get_consume_watches().unwrap();
            assert_eq!(watches.len(), 1, "the stored watch is reported");
            assert_eq!(
                watches.get(0).get_id().unwrap().to_str().unwrap(),
                "completed"
            );
            assert_eq!(
                watches.get(0).get_directories(),
                0,
                "its root is never opened"
            );
            assert_eq!(
                cli(&copy_socket, &["status"])["query_only"].as_bool(),
                Some(true)
            );
            let rows =
                cli(&copy_socket, &["records", "--source", "consume-acceptance"])["rows"].clone();
            assert_eq!(
                rows.as_array().unwrap().len(),
                1,
                "reads answer from the copy"
            );
            let record = rows[0]["record_id"].as_str().unwrap().to_owned();

            let mut ingest = client.capability().ingest_request();
            let mut input = ingest.get().init_request();
            input.set_request_id("query-only-ingest");
            input.set_source("query-only");
            input.set_format(wire::Format::Jsonl);
            input.set_bytes(b"{\"refused\":true}\n");
            let response = ingest.send().promise.await.unwrap();
            let (code, message) = rpc_failure(response.get().unwrap().get_result().unwrap());
            assert_eq!(code, "READ_ONLY");
            assert!(message.contains("query-only mode"), "{message}");

            let response = client
                .capability()
                .watch_list_request()
                .send()
                .promise
                .await
                .unwrap();
            let list = rpc_ok(response.get().unwrap().get_result().unwrap());
            let listed = list.get_watches().unwrap().get(0);
            let mut put = client.capability().watch_put_request();
            let mut input = put.get().init_request();
            input.set_store_id(&store);
            input.set_request_id("query-only-watch");
            input.set_expected_revision(listed.get_revision());
            input
                .set_definition(listed.get_definition().unwrap())
                .unwrap();
            let response = put.send().promise.await.unwrap();
            assert_eq!(
                rpc_failure(response.get().unwrap().get_result().unwrap()).0,
                "READ_ONLY"
            );

            let mut pin = client.capability().pin_request();
            let mut input = pin.get().init_request();
            input.set_request_id("query-only-pin");
            input.set_name("refused");
            input.set_days(1);
            let mut target = input.init_targets(1).get(0);
            target.set_store_id(&store);
            target.set_record(&record);
            let response = pin.send().promise.await.unwrap();
            assert_eq!(
                rpc_failure(response.get().unwrap().get_result().unwrap()).0,
                "READ_ONLY"
            );

            // The normal daemon consumed a quiet_ms = 0 file within one poll; give the copy longer.
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(
                std::fs::read(&waiting).unwrap(),
                b"{\"copy\":2}\n",
                "the copy claimed nothing"
            );
            let status = cli(&copy_socket, &["status"]);
            // A query-only open fences and serves, but never runs a migration page, so the
            // store counters stay pending: counted through the seeding start, not totals.
            // Status answers from the seeding checkpoint, in constant time (#158).
            assert_eq!(status["counts"].as_str(), Some("pending"));
            assert_eq!(status["live_records"].as_str(), Some("0"));
            let migrations = status["migrations"].as_array().unwrap();
            assert_eq!(migrations.len(), 6, "{migrations:?}");
            for migration in migrations {
                assert_eq!(migration["done"].as_str(), Some("0"), "{migration:?}");
                assert_eq!(
                    migration["total"].as_str(),
                    Some("counting"),
                    "{migration:?}"
                );
                assert_eq!(migration["watermark"].as_str(), Some("start"));
                assert!(migration["failure"].is_null());
            }
            // The selected graph lacks stored fallback facts, so the view derives them.
            let request = purrdf_lex::json::Object::new()
                .with("store_id", store.as_str())
                .with("query", "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1")
                .with(
                    "layers",
                    purrdf_lex::json::Object::new()
                        .with("metadata", true)
                        .with("content", false)
                        .with("diagnostic", false),
                );
            let request_file = copy.join("pending.json");
            std::fs::write(
                &request_file,
                purrdf_lex::json::write_compact(&request.into()),
            )
            .unwrap();
            let answer = cli(&copy_socket, &["sparql", request_file.to_str().unwrap()]);
            assert_eq!(answer["execution_status"].as_str(), Some("complete"));
            let event_time = &answer["interpretations"]["event_time"];
            assert_eq!(event_time["unknown"].as_str(), Some("1"));
            assert!(event_time.get("fallback").is_none());
            let coverage = &answer["coverage"];
            assert_eq!(
                coverage["event_fallback_pending"].as_str(),
                Some("1"),
                "{coverage:?}"
            );
            // The view derives the fallback facts, so the answer is complete (#158).
            assert_eq!(coverage["complete"].as_bool(), Some(true), "{coverage:?}");
            drop(client);
            drop(query);

            // A no-intake daemon writes and runs maintenance, but opens no stored watch root.
            let _migrating = start_with(
                &copy_config,
                &copy_socket,
                Stdio::inherit(),
                &["--no-intake"],
            )
            .await;
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            let status = loop {
                let status = cli(&copy_socket, &["status"]);
                let migrations = status["migrations"].as_array().unwrap();
                assert!(
                    migrations.iter().all(|m| m["failure"].is_null()),
                    "{migrations:?}"
                );
                if migrations.iter().all(|m| m["watermark"].is_null()) {
                    break status;
                }
                assert!(std::time::Instant::now() < deadline, "{migrations:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            assert_eq!(status["query_only"].as_bool(), Some(false));
            assert_eq!(status["counts"].as_str(), Some("exact"));
            assert_eq!(status["live_records"].as_str(), Some("1"));
            for migration in status["migrations"].as_array().unwrap() {
                assert_eq!(migration["done"], migration["total"], "{migration:?}");
            }
            let watches = status["consume_watches"].as_array().unwrap();
            assert_eq!(watches.len(), 1, "the stored watch is reported");
            assert_eq!(watches[0]["directories"].as_u64(), Some(0), "{watches:?}");
            let answer = cli(&copy_socket, &["sparql", request_file.to_str().unwrap()]);
            // The derivation is permanent (#193): the count does not fall once migrations end.
            assert_eq!(
                answer["coverage"]["event_fallback_pending"].as_str(),
                Some("1")
            );
            assert_eq!(
                std::fs::read(&waiting).unwrap(),
                b"{\"copy\":2}\n",
                "the no-intake copy claimed nothing"
            );
        })
        .await;
}

/// INVARIANT: query-only, no-intake and private-intake modes start no configured consume root,
/// public listener or archive (the first two no ingest socket either), so a configuration that
/// names one refuses startup with the conflicting key, whether a flag or the `query_only` key
/// selects the mode, before any store or socket is created. A normal daemon instead requires the
/// archive and refuses a configuration without `[archive]` at the same point.
#[test]
fn query_only_and_no_intake_refuse_conflicting_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    let base = std::fs::read_to_string(&config).unwrap();
    // `flag` selects the mode on the command line; without one the `query_only` key does.
    let refused = |extra: &str, flags: &[&str], key: &str| {
        std::fs::write(&config, format!("{base}{extra}")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"));
        command.arg("--config").arg(&config);
        command.args(flags);
        let output = command.admitted_output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(REFUSED), "{extra}: {stderr}");
        let mode = match flags.first() {
            Some(&"--no-intake") => "--no-intake",
            Some(&"--private-intake") => "--private-intake",
            _ => "query_only",
        };
        assert!(
            stderr.contains(&format!("{mode} refuses the configured `{key}`")),
            "{stderr}"
        );
        assert!(!data.exists(), "refused before opening the store");
    };
    let root = dir.path().join("completed");
    std::fs::create_dir(&root).unwrap();
    let consume = toml::to_string(&watch_definition(&root, "completed", 0, 16, 16)).unwrap();
    refused(
        &format!("\n[[consume]]\n{consume}"),
        &["--query-only"],
        "consume",
    );
    refused(
        &format!("query_only = true\n\n[[consume]]\n{consume}"),
        &[],
        "consume",
    );
    refused(
        &format!("\n[[consume]]\n{consume}"),
        &["--no-intake"],
        "consume",
    );
    let secret = dir.path().join("tcp.secret");
    std::fs::write(&secret, [7; 32]).unwrap();
    let tcp = format!(
        "rpc_tcp_address = \"127.0.0.1:9\"\nrpc_tcp_secret_file = \"{}\"\n",
        secret.display()
    );
    refused(&tcp, &["--query-only"], "rpc_tcp_address");
    refused(&tcp, &["--no-intake"], "rpc_tcp_address");
    let private = root.to_str().unwrap();
    refused(
        &format!("\n[[consume]]\n{consume}"),
        &["--private-intake", private],
        "consume",
    );
    refused(&tcp, &["--private-intake", private], "rpc_tcp_address");
    // A normal daemon writes and deletes, so it refuses to start without an archive destination.
    std::fs::write(&config, &base).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
        .arg("--config")
        .arg(&config)
        .admitted_output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(REFUSED), "{stderr}");
    assert!(
        stderr.contains("a writable daemon requires an `[archive]` table"),
        "{stderr}"
    );
    assert!(!data.exists(), "refused before opening the store");
}

/// INVARIANT (issue #148): a daemon whose soft open-file limit leaves no room for the table
/// cache beside the descriptor reserve refuses to open the store and names the unit setting,
/// instead of serving until a table read fails with EMFILE. 1024 is the user manager's default,
/// which the live user unit inherited before it crashed twice.
#[test]
fn daemon_refuses_a_soft_open_file_limit_without_room_for_the_table_cache() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    sparrow_test_support::ensure_archive_destination(&config);
    let result = Command::new("prlimit")
        .arg("--nofile=1024:1024")
        .arg(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
        .arg("--config")
        .arg(&config)
        .admitted_output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&result.stderr);
    // Not named as deterministic, so the ordinary failure status: the unit restarts it.
    assert_eq!(result.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("not classified as permanent"), "{stderr}");
    assert!(!socket.exists());
    assert!(
        stderr.contains("soft open-file limit is 1024") && stderr.contains("LimitNOFILE=65536"),
        "{stderr}"
    );
}

#[test]
fn corrupt_durable_watch_catalog_is_a_hard_startup_failure() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    let store = sparrow_server::ServerConfig::read(&config)
        .unwrap()
        .open_store()
        .unwrap();
    store
        .watch_registry_replace(None, b"invalid durable authority")
        .unwrap();
    drop(store);
    sparrow_test_support::ensure_archive_destination(&config);
    let result = Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
        .arg("--config")
        .arg(&config)
        .admitted_output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(!socket.exists());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("invalid durable watch catalog"));
    assert!(stderr.contains("not classified as permanent"), "{stderr}");
}

#[tokio::test(flavor = "current_thread")]
async fn watch_receipt_pressure_preserves_reserved_removal_capacity() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            append_consume_config(&config, &root, 30_000, 16, 16);
            let _daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            let response = producer
                .capability()
                .watch_list_request()
                .send()
                .promise
                .await
                .unwrap();
            let list = rpc_ok(response.get().unwrap().get_result().unwrap());
            let definition = list.get_watches().unwrap().get(0).get_definition().unwrap();
            let mut revision = 1;
            for index in 0..120 {
                let mut call = producer.capability().watch_put_request();
                let mut input = call.get().init_request();
                input.set_store_id(&producer.discovery().store_id);
                input.set_request_id(format!("pressure-update-{index}"));
                input.set_expected_revision(revision);
                input.set_definition(definition).unwrap();
                let response = call.send().promise.await.unwrap();
                revision = rpc_ok(response.get().unwrap().get_result().unwrap())
                    .get_watch()
                    .unwrap()
                    .get_revision();
            }
            let mut call = producer.capability().watch_put_request();
            let mut input = call.get().init_request();
            input.set_store_id(&producer.discovery().store_id);
            input.set_request_id("pressure-over-limit");
            input.set_expected_revision(revision);
            input.set_definition(definition).unwrap();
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
                    "RESOURCE_LIMIT"
                ),
                wire::result::Ok(_) => panic!("put consumed reserved watch removal capacity"),
            }
            let mut call = producer.capability().watch_remove_request();
            let mut input = call.get().init_request();
            input.set_store_id(&producer.discovery().store_id);
            input.set_request_id("pressure-remove");
            input.set_id("completed");
            input.set_expected_revision(revision);
            let response = call.send().promise.await.unwrap();
            assert!(
                !rpc_ok(response.get().unwrap().get_result().unwrap())
                    .get_watch()
                    .unwrap()
                    .get_enabled()
            );
            assert!(
                cli(&socket, &["watch", "list"])["watches"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            std::fs::write(
                root.join("preserved.jsonl"),
                b"source after pressure removal",
            )
            .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                std::fs::read(root.join("preserved.jsonl")).unwrap(),
                b"source after pressure removal"
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn configured_inotify_consumption_preserves_exact_bytes_and_defers_reopened_inputs() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use std::{io::Write, os::unix::fs::symlink};
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir_all(root.join("nested")).unwrap();
            let store = dir.path().join("store");
            let socket = store.join("rpc.sock");
            let config = write_server_config(dir.path(), &store, &socket);
            append_consume_config(&config, &root, 600, 16, 1);
            let inputs = [
                (
                    "a.jsonl",
                    "startup-a",
                    b"{\"message\":\"startup-a\"}\r\n".as_slice(),
                ),
                (
                    "b.jsonl",
                    "startup-b",
                    b"{\"message\":\"startup-b\"}\n".as_slice(),
                ),
                (
                    "nested/c.jsonl",
                    "startup-c",
                    b"{\"message\":\"startup-c\"}".as_slice(),
                ),
            ];
            for (name, _, bytes) in inputs {
                std::fs::write(root.join(name), bytes).unwrap();
            }
            let outside = dir.path().join("outside.jsonl");
            std::fs::write(&outside, b"outside evidence").unwrap();
            symlink(&outside, root.join("symlink.jsonl")).unwrap();
            rustix::fs::mknodat(
                rustix::fs::CWD,
                root.join("fifo"),
                rustix::fs::FileType::Fifo,
                rustix::fs::Mode::from_raw_mode(0o600),
                0,
            )
            .unwrap();
            let mut daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            let client = producer.capability();
            watch_until(client, |watch| watch.get_deferred()).await;
            watch_until(client, |watch| {
                watch.get_completed_claims() == 3 && watch.get_pending_claims() == 0
            })
            .await;
            for (name, message, expected) in inputs {
                assert!(!root.join(name).exists());
                let mut request = client.values_search_request();
                let mut query = request.get().init_query();
                query.reborrow().init_path().set_value("/message");
                query.reborrow().init_decoded().set_value(message);
                let mut scope = query.init_scope();
                scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                scope
                    .reborrow()
                    .init_source()
                    .set_value("consume-acceptance");
                scope.init_received_before().set_unix_millis(u64::MAX);
                let response = request.send().promise.await.unwrap();
                let values = rpc_ok(response.get().unwrap().get_result().unwrap());
                assert_eq!(values.get_rows().unwrap().len(), 1);
                let row = values.get_rows().unwrap().get(0);
                let mut request = client.bytes_read_request();
                let mut read = request.get().init_request();
                read.set_length(expected.len() as u32);
                let mut evidence = read.init_evidence();
                evidence.set_store_id(&producer.discovery().store_id);
                evidence.set_artifact(row.get_artifact_id().unwrap());
                let response = request.send().promise.await.unwrap();
                assert_eq!(
                    rpc_ok(response.get().unwrap().get_result().unwrap())
                        .get_data()
                        .unwrap(),
                    expected
                );
            }
            assert_eq!(std::fs::read(&outside).unwrap(), b"outside evidence");
            assert!(
                root.join("symlink.jsonl")
                    .symlink_metadata()
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert!(root.join("fifo").exists());
            // A new recursive directory forces a fresh event-coverage epoch.
            std::fs::create_dir(root.join("new")).unwrap();
            let changing = root.join("new/changing.jsonl");
            std::fs::write(&changing, b"{\"message\":\"reopened\"}").unwrap();
            watch_until(client, |watch| {
                watch.get_coverage().unwrap() == wire::WatchCoverage::Covered
                    && watch.get_directories() == 3
                    && watch.get_candidates() == 1
            })
            .await;
            // Repeated observed writable reopen/append activity exceeds the quiet
            // interval overall, but each individual stable interval remains too short.
            for _ in 0..5 {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&changing)
                    .unwrap();
                file.write_all(b" ").unwrap();
                drop(file);
                assert!(changing.exists());
            }
            watch_until(client, |watch| watch.get_completed_claims() == 4).await;
            assert!(!changing.exists());
            // A later generation at a consumed path is its own input occurrence.
            std::fs::write(root.join("a.jsonl"), inputs[0].2).unwrap();
            watch_until(client, |watch| watch.get_completed_claims() == 5).await;
            let status = cli(&socket, &["status"]);
            assert_eq!(
                status["consume_watches"][0]["completed_claims"].as_str(),
                Some("5")
            );
            assert_eq!(status["live_records"].as_str(), Some("5"));
            assert_eq!(status["store_format"].as_str(), Some("sparrow.store/596"));
            rustix::process::kill_process(
                rustix::process::Pid::from_raw(daemon.0.id() as i32).unwrap(),
                rustix::process::Signal::INT,
            )
            .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            while daemon.0.try_wait().unwrap().is_none() {
                assert!(
                    Instant::now() < deadline,
                    "consumer graceful shutdown stalled"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(!socket.exists());
        })
        .await;
}

/// INVARIANT (#438): a daemon started on a store that is already over its maintenance reserve
/// comes up instead of exiting. It answers status in a pressure phase, serves reads, refuses a
/// write with the retryable `STORAGE_PRESSURE`, and accepts writes again once space returns,
/// without a restart. Both starts that reach a startup write are covered: a first start that
/// seeds a consume watch into the store's catalog, and a restart with a stored catalog.
#[tokio::test(flavor = "current_thread")]
async fn daemon_starts_on_a_store_over_its_reserve_and_recovers_without_a_restart() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for restart in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path().join("completed");
                std::fs::create_dir(&root).unwrap();
                let data = dir.path().join("store");
                let socket = data.join("rpc.sock");
                let config = write_server_config(dir.path(), &data, &socket);
                let text = std::fs::read_to_string(&config)
                    .unwrap()
                    .replace("disk_budget = 134217728", "disk_budget = 16777216")
                    .replace("maintenance_reserve = 8388608", "maintenance_reserve = 4194304");
                std::fs::write(&config, text).unwrap();
                append_consume_config(&config, &root, 30_000, 16, 16);
                let ballast = data.join("test-owned-pressure-ballast");
                let kept = if restart {
                    // A first start without pressure stores the catalog and one record.
                    let mut daemon = start(&config, &socket).await;
                    let producer = sparrow_client::Client::connect(&socket).await.unwrap();
                    let kept = producer
                        .ingest("kept", "source", wire::Format::Log, b"kept\n")
                        .await
                        .unwrap();
                    rustix::process::kill_process(
                        rustix::process::Pid::from_raw(daemon.0.id() as i32).unwrap(),
                        rustix::process::Signal::INT,
                    )
                    .unwrap();
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while daemon.0.try_wait().unwrap().is_none() {
                        assert!(Instant::now() < deadline, "graceful stop stalled");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Some(kept)
                } else {
                    std::fs::create_dir_all(&data).unwrap();
                    None
                };
                std::fs::write(&ballast, vec![0_u8; 13 * 1024 * 1024]).unwrap();
                let _daemon = start(&config, &socket).await;
                let producer = sparrow_client::Client::connect(&socket).await.unwrap();
                // The daemon answers on its socket: status is served under pressure.
                assert!(cli(&socket, &["status"])["store_id"].as_str().is_some());
                if let Some(kept) = &kept {
                    assert_eq!(
                        producer.bytes(&kept.id, 0, 5).await.unwrap(),
                        b"kept\n",
                        "a read is served under pressure"
                    );
                }
                let refused = producer
                    .ingest("over", "source", wire::Format::Log, b"over\n")
                    .await
                    .unwrap_err();
                assert!(
                    matches!(refused, sparrow_client::Error::Domain { ref code, retryable: true, .. } if code == "STORAGE_PRESSURE"),
                    "{refused:?}"
                );
                // The refused write moves the pressure phase off `ready`.
                let deadline = Instant::now() + Duration::from_secs(10);
                while cli(&socket, &["status"])["pressure"]["phase"].as_str() == Some("ready") {
                    assert!(Instant::now() < deadline, "pressure phase stayed ready");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                std::fs::remove_file(&ballast).unwrap();
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    match producer
                        .ingest("over", "source", wire::Format::Log, b"over\n")
                        .await
                    {
                        Ok(_) => break,
                        Err(error) => assert!(
                            Instant::now() < deadline,
                            "writes never resumed after space returned: {error:?}"
                        ),
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        })
        .await;
}

/// INVARIANT (#438): a daemon started with less free space than `min_free_bytes` comes up
/// instead of exiting or hanging: status answers, a stored record reads back, and a write is
/// refused with the retryable `STORAGE_PRESSURE`.
#[tokio::test(flavor = "current_thread")]
async fn daemon_starts_below_the_free_space_floor_and_serves_reads() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let mut daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            let kept = producer
                .ingest("kept", "source", wire::Format::Log, b"kept\n")
                .await
                .unwrap();
            rustix::process::kill_process(
                rustix::process::Pid::from_raw(daemon.0.id() as i32).unwrap(),
                rustix::process::Signal::INT,
            )
            .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            while daemon.0.try_wait().unwrap().is_none() {
                assert!(Instant::now() < deadline, "graceful stop stalled");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // A floor no host can meet: every start below it is a start under pressure.
            let text = std::fs::read_to_string(&config)
                .unwrap()
                .replace("min_free_bytes = 1048576", "min_free_bytes = 1000000000000000");
            std::fs::write(&config, text).unwrap();
            let _daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            assert!(cli(&socket, &["status"])["store_id"].as_str().is_some());
            assert_eq!(producer.bytes(&kept.id, 0, 5).await.unwrap(), b"kept\n");
            let refused = producer
                .ingest("over", "source", wire::Format::Log, b"over\n")
                .await
                .unwrap_err();
            assert!(
                matches!(refused, sparrow_client::Error::Domain { ref code, retryable: true, .. } if code == "STORAGE_PRESSURE"),
                "{refused:?}"
            );
        })
        .await;
}

/// Exercise the daemon's actual space measurement, RPC, and consume worker in one process.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires the isolated tmpfs from tools/enospc-check.sh floor"]
async fn runtime_free_space_pauses_writes_and_resumes_consumption() {
    const MIB: u64 = 1 << 20;
    const FLOOR: u64 = 64 * MIB;
    const RESERVE: u64 = 8 * MIB;
    let mount = std::path::PathBuf::from(
        std::env::var_os("SPARROW_ENOSPC_DIR").expect("run tools/enospc-check.sh LOG floor"),
    );
    let fs = rustix::fs::statfs(&mount).unwrap();
    // Linux TMPFS_MAGIC from linux/magic.h.
    assert_eq!(fs.f_type, 0x0102_1994, "the test requires scratch tmpfs");
    let free = || {
        let space = rustix::fs::statvfs(&mount).unwrap();
        space.f_bavail * space.f_frsize
    };
    assert!(
        (FLOOR + 16 * MIB..=192 * MIB).contains(&free()),
        "the scratch tmpfs must begin with 80 to 192 MiB free"
    );

    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::Builder::new()
                .prefix("f")
                .rand_bytes(5)
                .tempdir_in(&mount)
                .unwrap();
            let data = dir.path().join("s");
            let socket = data.join("r");
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let config = write_server_config(dir.path(), &data, &socket);
            let base = std::fs::read_to_string(&config).unwrap();
            std::fs::write(
                &config,
                base.replace(
                    "min_free_bytes = 1048576",
                    &format!("min_free_bytes = {FLOOR}"),
                ),
            )
            .unwrap();
            append_consume_config(&config, &root, 0, 16, 16);
            let mut daemon = Watched::spawn(&config, None);
            daemon.until("sparrowd: store=").await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_coverage().unwrap() == wire::WatchCoverage::Covered
            })
            .await;
            let kept = client
                .ingest("before-floor", "test", wire::Format::Log, b"kept\n")
                .await
                .unwrap();
            assert!(free() > FLOOR);

            let ballast = dir.path().join("ballast");
            let file = std::fs::File::create_new(&ballast).unwrap();
            rustix::fs::fallocate(
                &file,
                rustix::fs::FallocateFlags::empty(),
                0,
                free() - 40 * MIB,
            )
            .unwrap();
            drop(file);
            assert!((RESERVE..FLOOR).contains(&free()), "free bytes: {}", free());
            let pause = daemon.until("free space is below the floor:").await;
            assert!(pause.contains("still accepting connections"), "{pause}");
            eprint!("{pause}");

            let during = sparrow_client::Client::connect(&socket).await.unwrap();
            assert_eq!(
                during.discovery().durability_session,
                client.discovery().durability_session
            );
            assert_eq!(during.bytes(&kept.id, 0, 5).await.unwrap(), b"kept\n");
            let refused = during
                .ingest("held-by-floor", "test", wire::Format::Log, b"retry\n")
                .await
                .unwrap_err();
            assert!(
                refused.is_free_space_floor()
                    && matches!(&refused, sparrow_client::Error::Domain {
                        code, retryable: true, ..
                    } if code == "STORAGE_PRESSURE"),
                "{refused}"
            );
            let status = cli(&socket, &["status"]);
            assert_ne!(status["floor_pause"]["paused_since"].as_str().unwrap(), "0");
            assert_eq!(status["floor_pause"]["writes_refused"].as_str(), Some("1"));

            let staged = dir.path().join("staged");
            let offered = root.join("offered.jsonl");
            std::fs::write(&staged, b"{\"message\":\"waiting for space\"}\n").unwrap();
            std::fs::rename(staged, &offered).unwrap();
            watch_until(during.capability(), |watch| {
                watch.get_candidates() == 1
                    && watch.get_pending_claims() == 0
                    && watch.get_completed_claims() == 0
            })
            .await;
            assert!(offered.is_file());
            assert!((RESERVE..FLOOR).contains(&free()), "free bytes: {}", free());

            std::fs::remove_file(ballast).unwrap();
            assert!(free() > FLOOR);
            let resumed = daemon.until("free space restored after").await;
            assert!(resumed.contains("writes resume"), "{resumed}");
            eprint!("{resumed}");
            // Publication must recover on the floor edge before any client retries a write.
            watch_until(during.capability(), |watch| {
                watch.get_completed_claims() == 1
            })
            .await;
            assert!(!offered.exists());
            let status = cli(&socket, &["status"]);
            assert_eq!(status["floor_pause"]["paused_since"].as_str(), Some("0"));
            assert_eq!(status["floor_pause"]["writes_refused"].as_str(), Some("1"));
            assert_eq!(status["durability"]["latches"].as_str(), Some("0"));
            assert_eq!(
                status["durability"]["failure"],
                purrdf_lex::json::Value::Null
            );
            assert_eq!(status["live_records"].as_str(), Some("2"));
            let receipt = during
                .ingest("held-by-floor", "test", wire::Format::Log, b"retry\n")
                .await
                .unwrap();
            assert_eq!(receipt.store_id, kept.store_id);
            assert_eq!(during.bytes(&receipt.id, 0, 6).await.unwrap(), b"retry\n");

            daemon.interrupt();
            let (exit, remaining) = daemon.exit().await;
            assert!(exit.success(), "{exit}: {remaining}");
        })
        .await;
}

/// INVARIANT (#440): the wait to open covers the replay of write-ahead log an unclean stop
/// left, not only the maintenance reserve: with a log in `data_dir` larger than the free
/// space, the daemon waits without opening the store, and exits cleanly on an interrupt.
#[tokio::test(flavor = "current_thread")]
async fn startup_waits_for_the_space_to_replay_a_left_write_ahead_log() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    std::fs::create_dir_all(&data).unwrap();
    // A sparse log of more bytes than the filesystem has free: it costs no blocks, and the
    // reserve alone (8 MiB) is far below the free space, so only the replay can hold the open.
    let stat = rustix::fs::statvfs(&data).unwrap();
    let free = stat.f_bavail.saturating_mul(stat.f_frsize);
    let log = data.join("000001.log");
    std::fs::File::create(&log)
        .unwrap()
        .set_len(free + (1 << 30))
        .unwrap();
    let base = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        base.replace(
            "min_free_bytes = 1048576",
            "min_free_bytes = 9223372036854775807",
        ),
    )
    .unwrap();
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
    tokio::time::timeout(Duration::from_secs(30), stderr.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(
        line.starts_with("sparrowd: waiting to open the store: only "),
        "{line}"
    );
    assert!(
        !socket.exists(),
        "the store opened over a log it could not replay"
    );
    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
    let status = tokio::time::timeout(Duration::from_secs(30), daemon.wait())
        .await
        .unwrap()
        .unwrap();
    stderr.read_to_string(&mut line).await.unwrap();
    assert!(status.success(), "{status}: {line}");
    assert!(!line.contains("sparrowd: store="), "{line}");
}

/// A file with the maximum number of delimiters and a final unterminated
/// record must be split without losing bytes. A file at the record limit
/// ships whole, and an out-of-range setting is rejected before queue creation.
#[test]
fn shipper_counts_an_unterminated_record_before_queueing() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let intake = dir.path().join("intake");
    let root = intake.join("logs");
    let state = dir.path().join("ship");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir_all(&root).unwrap();
    let lines = b"event\n".repeat(32_768);
    let tail = b"unterminated";
    let with_tail = [lines.as_slice(), tail].concat();
    std::fs::write(source.join("exact.log"), &lines).unwrap();
    std::fs::write(source.join("tail.log"), &with_tail).unwrap();
    let config = dir.path().join("ship.toml");
    let settings = format!(
        "intake_root = {intake:?}\nstate_dir = {state:?}\nmax_chunk_bytes = 1048576\n\
         max_files_per_run = 64\nmax_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n\n\
         [[source]]\nname = \"logs\"\ndir = {source:?}\npattern = \"*.log\"\n\
         rule = \"settled\"\nformat = \"log\"\nsettle_seconds = 0\n",
    );
    std::fs::write(&config, format!("max_chunk_lines = 32769\n{settings}")).unwrap();
    let rejected = ship(&config);
    assert!(!rejected.status.success(), "{rejected:?}");
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        error.contains("`max_chunk_lines`") && error.contains("32768"),
        "{error}"
    );
    assert!(!state.exists());
    std::fs::write(&config, format!("max_chunk_lines = 32768\n{settings}")).unwrap();
    let shipped = ship(&config);
    assert!(shipped.status.success(), "{shipped:?}");
    assert_eq!(std::fs::read(root.join("exact.log")).unwrap(), lines);
    assert_eq!(
        std::fs::read(root.join("tail.part00000.log")).unwrap(),
        lines
    );
    assert_eq!(
        std::fs::read(root.join("tail.part00001.log")).unwrap(),
        tail
    );
    assert!(!root.join("tail.log").exists());
    assert_eq!(std::fs::read(source.join("tail.log")).unwrap(), with_tail);
}

/// A completed file above the production single-import ceiling reaches the consume
/// root unchanged. A sparse file exercises the actual byte boundary without writing GiBs.
#[test]
fn shipper_hands_an_over_bound_whole_file_to_its_watch() {
    use std::os::unix::fs::FileExt;
    let dir = tempfile::tempdir().unwrap();
    let reports = dir.path().join("reports");
    std::fs::create_dir_all(&reports).unwrap();
    std::fs::create_dir_all(dir.path().join("intake/reports")).unwrap();
    // A sparse file costs no blocks, so the bound is cheap to cross.
    let original = reports.join("huge.json");
    let file = std::fs::File::create(&original).unwrap();
    file.write_all_at(b"first", 0).unwrap();
    file.write_all_at(b"last", sparrow_core::MAX_IMPORT_BYTES)
        .unwrap();
    let config = dir.path().join("ship.toml");
    std::fs::write(
        &config,
        format!(
            "intake_root = {:?}\nstate_dir = {:?}\nmax_chunk_bytes = 1048576\n\
             max_chunk_lines = 32768\nmax_files_per_run = 64\n\
             max_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n\n\
             [[source]]\nname = \"reports\"\ndir = {:?}\npattern = \"*.json\"\n\
             rule = \"settled\"\nformat = \"json\"\nsettle_seconds = 0\n",
            dir.path().join("intake"),
            dir.path().join("ship"),
            reports,
        ),
    )
    .unwrap();
    let shipped = ship(&config);
    assert!(shipped.status.success(), "{shipped:?}");
    let report = String::from_utf8_lossy(&shipped.stdout);
    assert!(report.contains("reports: queued 1"), "{report}");
    assert!(report.contains("reports: fed 1"), "{report}");
    for path in [original, dir.path().join("intake/reports/huge.json")] {
        let file = std::fs::File::open(path).unwrap();
        assert_eq!(
            file.metadata().unwrap().len(),
            sparrow_core::MAX_IMPORT_BYTES + 4
        );
        let mut first = [0; 5];
        file.read_exact_at(&mut first, 0).unwrap();
        assert_eq!(&first, b"first");
        let mut last = [0; 4];
        file.read_exact_at(&mut last, sparrow_core::MAX_IMPORT_BYTES)
            .unwrap();
        assert_eq!(&last, b"last");
    }
}

/// INVARIANT: a changed device number alone never ships a file again. The ledger key is
/// inode, size and mtime; legacy four-field lines (a device number first, renumbered at
/// every btrfs boot) are read as the same entry, mixed with new ones, and a changed size
/// still ships the file again.
#[test]
fn shipper_never_reships_a_file_whose_device_number_alone_changed() {
    let dir = tempfile::tempdir().unwrap();
    let reports = dir.path().join("reports");
    std::fs::create_dir_all(&reports).unwrap();
    std::fs::create_dir_all(dir.path().join("intake/reports")).unwrap();
    let kept = reports.join("kept.json");
    let other = reports.join("other.json");
    std::fs::write(&kept, b"{\"a\":1}").unwrap();
    std::fs::write(&other, b"{\"b\":2}").unwrap();
    // A name with a carriage return must not split its ledger line.
    std::fs::write(reports.join("odd\rname.json"), b"{\"c\":3}").unwrap();
    let config = dir.path().join("ship.toml");
    std::fs::write(
        &config,
        format!(
            "intake_root = {:?}\nstate_dir = {:?}\nmax_chunk_bytes = 1048576\n\
             max_chunk_lines = 32768\nmax_files_per_run = 64\n\
             max_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n\n\
             [[source]]\nname = \"reports\"\ndir = {:?}\npattern = \"*.json\"\n\
             rule = \"settled\"\nformat = \"json\"\nsettle_seconds = 0\n",
            dir.path().join("intake"),
            dir.path().join("ship"),
            reports,
        ),
    )
    .unwrap();
    let report = |output: &std::process::Output| {
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    assert!(report(&ship(&config)).contains("reports: queued 3"));
    // Simulate a reboot's renumbering: every line gains a different leading device number,
    // one file's line stays in the new form, so the ledger mixes both.
    let ledger = dir.path().join("ship/reports.ledger");
    let lines = std::fs::read_to_string(&ledger).unwrap();
    let mixed: String = lines
        .lines()
        .map(|line| {
            if line.ends_with("kept.json") {
                format!("4242:{line}\n")
            } else {
                format!("{line}\n")
            }
        })
        .collect();
    assert!(mixed.contains("\n4242:") || mixed.starts_with("4242:"));
    std::fs::write(&ledger, mixed).unwrap();
    assert!(report(&ship(&config)).contains("reports: queued 0"));
    // A file that really changed is shipped again.
    std::fs::write(&kept, b"{\"a\":1,\"c\":3}").unwrap();
    assert!(report(&ship(&config)).contains("reports: queued 1"));
}

/// A bad ledger pauses its source without withholding already staged data or
/// intake for healthy sources. Repair resumes the blocked source on the next run.
#[test]
fn shipper_keeps_feeding_when_one_source_ledger_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let intake = dir.path().join("intake");
    let state = dir.path().join("ship");
    let staged = state.join("queue/blocked");
    std::fs::create_dir_all(&staged).unwrap();
    std::fs::write(
        staged.join("00000000000000000001-00000-staged.log"),
        b"previously staged\n",
    )
    .unwrap();
    let ledger = state.join("blocked.ledger");
    let mut settings = format!(
        "intake_root = {intake:?}\nstate_dir = {state:?}\nmax_chunk_bytes = 1048576\n\
         max_chunk_lines = 32768\nmax_files_per_run = 64\n\
         max_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n",
    );
    for (name, bytes) in [("blocked", b"blocked\n"), ("healthy", b"healthy\n")] {
        use std::fmt::Write as _;
        let source = dir.path().join(name);
        std::fs::create_dir(&source).unwrap();
        std::fs::create_dir_all(intake.join(name)).unwrap();
        std::fs::write(source.join("new.log"), bytes).unwrap();
        write!(
            settings,
            "\n[[source]]\nname = {name:?}\ndir = {source:?}\npattern = \"*.log\"\n\
             rule = \"settled\"\nformat = \"log\"\nsettle_seconds = 0\n",
        )
        .unwrap();
    }
    let config = dir.path().join("ship.toml");
    std::fs::write(&config, settings).unwrap();
    for malformed in [
        b"not:an:identity\tstaged.log\n".as_slice(),
        b"1:2:3\n",
        b"1:2:3\tstaged.log",
    ] {
        std::fs::write(&ledger, malformed).unwrap();
        let partial = ship(&config);
        assert!(!partial.status.success(), "{partial:?}");
        let error = String::from_utf8_lossy(&partial.stderr);
        assert!(
            error.contains("blocked.ledger: line 1") && error.contains("Restore a valid ledger"),
            "{error}"
        );
        assert_eq!(std::fs::read(&ledger).unwrap(), malformed);
        assert_eq!(
            std::fs::read(intake.join("blocked/staged.log")).unwrap(),
            b"previously staged\n"
        );
        assert!(!intake.join("blocked/new.log").exists());
        assert_eq!(
            std::fs::read(intake.join("healthy/new.log")).unwrap(),
            b"healthy\n"
        );
        assert_eq!(
            std::fs::read(dir.path().join("blocked/new.log")).unwrap(),
            b"blocked\n"
        );
    }

    // Supply a valid empty ledger for the blocked source. The healthy ledger is
    // already committed, so the next run queues only the repaired source's file.
    std::fs::write(&ledger, b"").unwrap();
    let recovered = ship(&config);
    assert!(recovered.status.success(), "{recovered:?}");
    assert!(String::from_utf8_lossy(&recovered.stdout).contains("healthy: queued 0"));
    assert_eq!(
        std::fs::read(intake.join("blocked/new.log")).unwrap(),
        b"blocked\n"
    );
}

/// INVARIANT: the shipper refuses at configuration load, naming both paths, a source
/// directory that equals, contains or lies inside `intake_root` or `state_dir`, including
/// through a symlink, because it would otherwise ship its own queue and ledgers forever.
#[test]
fn shipper_refuses_a_source_overlapping_its_intake_or_state_tree() {
    let dir = tempfile::tempdir().unwrap();
    let (intake, state) = (dir.path().join("intake"), dir.path().join("ship"));
    for tree in [&intake, &state] {
        std::fs::create_dir_all(tree.join("inner")).unwrap();
    }
    std::os::unix::fs::symlink(&state, dir.path().join("alias")).unwrap();
    let config = dir.path().join("ship.toml");
    let refuses = |source: &Path, key: &str| {
        std::fs::write(
            &config,
            format!(
                "intake_root = {intake:?}\nstate_dir = {state:?}\nmax_chunk_bytes = 1048576\n\
                 max_chunk_lines = 32768\nmax_files_per_run = 64\n\
                 max_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n\n\
                 [[source]]\nname = \"s\"\ndir = {source:?}\npattern = \"*.json\"\n\
                 rule = \"settled\"\nformat = \"json\"\nsettle_seconds = 0\n",
            ),
        )
        .unwrap();
        let output = ship(&config);
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{source:?}");
        assert!(errors.contains(&format!("overlaps {key}")), "{errors}");
        assert!(errors.contains(&source.display().to_string()), "{errors}");
    };
    refuses(&intake, "intake_root");
    refuses(&state.join("inner"), "state_dir");
    refuses(dir.path(), "intake_root");
    refuses(&dir.path().join("alias"), "state_dir");
}

/// INVARIANT (#437): a spool file leaves the spool only once the store holds every part of
/// its present content. Repeated shipper runs during an outage keep six-day-old files and
/// their ledger entries. A file refused under storage pressure stays. An acknowledged file
/// is set aside and its current contents are checked again before deletion, so an append
/// after acknowledgement or during lookup stays available to ship.
#[tokio::test(flavor = "current_thread")]
async fn shipper_deletes_a_spool_file_only_once_the_store_holds_every_part() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let spool = dir.path().join("spool");
            let intake = dir.path().join("intake");
            std::fs::create_dir_all(&spool).unwrap();
            std::fs::create_dir_all(intake.join("spool")).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            // One file ships whole; the other is cut into line-bounded parts.
            let whole = spool.join("producer-a.jsonl");
            let split = spool.join("producer-b.jsonl");
            let whole_bytes = b"{\"a\":1}\n".to_vec();
            let split_bytes: Vec<u8> = (0..6)
                .flat_map(|n| format!("{{\"n\":{n},\"pad\":\"xxxxxxxxxxxxxxxx\"}}\n").into_bytes())
                .collect();
            let six_days_ago = std::time::SystemTime::now() - Duration::from_secs(6 * 86_400);
            for (path, bytes) in [(&whole, &whole_bytes), (&split, &split_bytes)] {
                std::fs::write(path, bytes).unwrap();
                std::fs::File::options()
                    .write(true)
                    .open(path)
                    .unwrap()
                    .set_modified(six_days_ago)
                    .unwrap();
            }
            // An interrupted run left a file set aside whose lines the store never held.
            let leftover = spool.join(".reaping-producer-c.jsonl");
            let leftover_bytes = b"{\"c\":3}\n".to_vec();
            std::fs::write(&leftover, &leftover_bytes).unwrap();
            let ship_config = dir.path().join("ship.toml");
            std::fs::write(
                &ship_config,
                format!(
                    "intake_root = {:?}\nstate_dir = {:?}\nmax_chunk_bytes = 64\n\
                     max_chunk_lines = 1\nmax_files_per_run = 64\n\
                     max_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n\
                     sparrow = {:?}\nsocket = {:?}\n\n\
                     [[source]]\nname = \"spool\"\ndir = {:?}\npattern = \"producer-*.jsonl\"\n\
                     rule = \"settled\"\nformat = \"jsonl\"\nsettle_seconds = 0\n\
                     delete_acknowledged = true\n",
                    intake,
                    dir.path().join("ship"),
                    env!("CARGO_BIN_EXE_sparrow-rpc-fixture"),
                    socket,
                    spool,
                ),
            )
            .unwrap();
            let report = |output: std::process::Output| {
                assert!(output.status.success(), "{output:?}");
                String::from_utf8_lossy(&output.stdout).into_owned()
            };
            let ledger = dir.path().join("ship/spool.ledger");
            let ledger_lines = || std::fs::read_to_string(&ledger).unwrap().lines().count();
            // The store is away: every run reports it and deletes or moves nothing.
            for _ in 0..2 {
                let shipped = report(ship(&ship_config));
                assert!(shipped.contains("store unreachable"), "{shipped}");
                assert_eq!(std::fs::read(&whole).unwrap(), whole_bytes);
                assert_eq!(std::fs::read(&split).unwrap(), split_bytes);
                assert_eq!(std::fs::read(&leftover).unwrap(), leftover_bytes);
                assert_eq!(ledger_lines(), 2);
            }
            let fed = std::fs::read_dir(intake.join("spool")).unwrap().count() as u64;
            assert!(fed > 2, "the split file ships as several parts: {fed}");
            // The store comes back and the watch publishes every waiting part.
            let config = write_server_config(dir.path(), &data, &socket);
            let text = std::fs::read_to_string(&config)
                .unwrap()
                .replace("disk_budget = 134217728", "disk_budget = 16777216")
                .replace("maintenance_reserve = 8388608", "maintenance_reserve = 4194304");
            std::fs::write(&config, text).unwrap();
            append_consume_config(&config, &intake.join("spool"), 0, 16, 16);
            let _daemon = start(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            // An old shipper saw one delimiter and sent the file whole. The reaper
            // must still recognize that exact artifact under the corrected limit.
            let legacy = spool.join(".reaping-producer-legacy.jsonl");
            let legacy_bytes = b"{\"legacy\":1}\n{\"legacy\":2}";
            std::fs::write(&legacy, legacy_bytes).unwrap();
            producer
                .ingest("legacy-whole", "spool", wire::Format::Jsonl, legacy_bytes)
                .await
                .unwrap();
            watch_until(producer.capability(), |watch| {
                watch.get_completed_claims() == fed && watch.get_pending_claims() == 0
            })
            .await;
            // Run 1: the leftover holds lines the store lacks and returns under its name; the
            // two acknowledged files are set aside, not deleted.
            let shipped = report(ship(&ship_config));
            assert!(
                shipped.contains("deleted 1 acknowledged, set aside 2, not yet acknowledged 1"),
                "{shipped}"
            );
            let restored = spool.join("producer-c.jsonl");
            assert_eq!(std::fs::read(&restored).unwrap(), leftover_bytes);
            assert!(!legacy.exists());
            assert!(!leftover.exists() && !whole.exists() && !split.exists());
            let whole_aside = spool.join(".reaping-producer-a.jsonl");
            let split_aside = spool.join(".reaping-producer-b.jsonl");
            assert_eq!(std::fs::read(&split_aside).unwrap(), split_bytes);
            // A spool script's late write: one line lands in the set-aside file, and the
            // script reopens the old name for the next one.
            {
                use std::io::Write;
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(&whole_aside)
                    .unwrap()
                    .write_all(b"{\"late\":1}\n")
                    .unwrap();
            }
            std::fs::write(&whole, b"{\"again\":2}\n").unwrap();
            // Run 2: the untouched set-aside file is deleted; the one with a late line returns
            // under a new name because its own name is in use again, and ships.
            let shipped = report(ship(&ship_config));
            assert!(shipped.contains("deleted 1 acknowledged"), "{shipped}");
            assert!(!split_aside.exists(), "{shipped}");
            // The name `.reaping-...-a` may be taken again by the new file, set aside once the
            // store holds it; the old file with its late line is gone from it.
            assert!(
                !whole_aside.exists() || std::fs::read(&whole_aside).unwrap() == b"{\"again\":2}\n"
            );
            let late: Vec<_> = std::fs::read_dir(&spool)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.starts_with("producer-a-late-"))
                .collect();
            assert_eq!(late.len(), 1, "{late:?}");
            assert_eq!(
                std::fs::read(spool.join(&late[0])).unwrap(),
                b"{\"a\":1}\n{\"late\":1}\n"
            );
            // A writer appends through its still-open file during the payload lookup. The
            // server knows the old payload, but that acknowledgement cannot delete new bytes.
            let racing = spool.join(".reaping-producer-race.jsonl");
            let race_bytes = b"{\"race\":1}\n";
            std::fs::write(&racing, race_bytes).unwrap();
            let receipt = producer
                .ingest("before-late-append", "spool", wire::Format::Jsonl, race_bytes)
                .await
                .unwrap();
            let cli = env!("CARGO_BIN_EXE_sparrow-rpc-fixture");
            let append_before_lookup = dir.path().join("append-before-lookup");
            std::fs::write(
                &append_before_lookup,
                format!(
                    "#!/bin/sh\nif [ \"$2\" = payload ] && [ \"$4\" = {:?} ] && [ -f {racing:?} ]\nthen\n\
                     printf '%s\\n' '{{\"race\":2}}' >> {racing:?}\nfi\nexec {cli:?} \"$@\"\n",
                    receipt.payload_id
                ),
            )
            .unwrap();
            std::fs::set_permissions(
                &append_before_lookup,
                <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
            )
            .unwrap();
            let normal = std::fs::read_to_string(&ship_config).unwrap();
            std::fs::write(
                &ship_config,
                normal.replace(
                    &format!("sparrow = {cli:?}"),
                    &format!("sparrow = {append_before_lookup:?}"),
                ),
            )
            .unwrap();
            let shipped = report(ship(&ship_config));
            assert_eq!(
                std::fs::read(spool.join("producer-race.jsonl")).unwrap(),
                b"{\"race\":1}\n{\"race\":2}\n",
                "{shipped}"
            );
            assert!(!racing.exists(), "{shipped}");
            std::fs::write(&ship_config, normal).unwrap();
            // Storage pressure refuses publication: the store holds no part of the new file,
            // so it is neither deleted nor set aside while pressure lasts.
            let ballast = data.join("test-owned-pressure-ballast");
            std::fs::write(&ballast, vec![0_u8; 13 * 1024 * 1024]).unwrap();
            let refused = producer
                .ingest("pressure-probe", "probe", wire::Format::Log, b"probe\n")
                .await
                .unwrap_err();
            assert!(
                matches!(refused, sparrow_client::Error::Domain { ref code, .. } if code == "STORAGE_PRESSURE"),
                "{refused:?}"
            );
            let pressed = spool.join("producer-d.jsonl");
            std::fs::write(&pressed, b"{\"d\":4}\n").unwrap();
            let shipped = report(ship(&ship_config));
            assert!(pressed.exists(), "{shipped}");
            let shipped = report(ship(&ship_config));
            assert!(pressed.exists(), "{shipped}");
        })
        .await;
}

/// INVARIANT: an artifact above the removed 16 MiB per-artifact limit ingests whole and
/// reads back byte-exact. The shipper ships one single-object JSON file of 20 MiB whole,
/// the consume watch publishes it, and the SDK stages an in-memory copy in bounded
/// appends while one inline message stays refused at the store's batch bound.
#[tokio::test(flavor = "current_thread")]
async fn oversized_single_json_ships_whole_ingests_and_reads_back_exactly() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let reports = dir.path().join("reports");
            let intake = dir.path().join("intake");
            std::fs::create_dir_all(&reports).unwrap();
            std::fs::create_dir_all(intake.join("reports")).unwrap();
            let mut json = br#"{"refusal":""#.to_vec();
            json.resize(20 * 1024 * 1024, b'r');
            json.extend_from_slice(br#""}"#);
            let original = reports.join("refusal-evidence.json");
            std::fs::write(&original, &json).unwrap();
            let ship_config = dir.path().join("ship.toml");
            let settings = format!(
                "intake_root = {:?}\nstate_dir = {:?}\nmax_chunk_bytes = 1048576\n\
                 max_chunk_lines = 32768\nmax_files_per_run = 64\n\
                 max_pending_bytes = 16777216\nmax_queue_bytes = 1073741824\n\n\
                 [[source]]\nname = \"reports\"\ndir = {:?}\npattern = \"*.json\"\n\
                 rule = \"settled\"\nformat = \"json\"\nsettle_seconds = 0\n",
                intake,
                dir.path().join("ship"),
                reports,
            );
            // The removed knob refuses with its removal rather than shipping anything.
            std::fs::write(
                &ship_config,
                format!("max_whole_bytes = 16777216\n{settings}"),
            )
            .unwrap();
            let refused = ship(&ship_config);
            assert!(!refused.status.success());
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("`max_whole_bytes` was removed")
            );
            std::fs::write(&ship_config, &settings).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            let mut watch = watch_definition(&intake.join("reports"), "completed", 0, 16, 16);
            watch.format = "json".into();
            append_watch_config(&config, &watch);
            let _daemon = start(&config, &socket).await;
            let shipped = ship(&ship_config);
            assert!(
                shipped.status.success(),
                "{}",
                String::from_utf8_lossy(&shipped.stderr)
            );
            let report = String::from_utf8_lossy(&shipped.stdout);
            assert!(report.contains("reports: queued 1"), "{report}");
            assert!(report.contains("reports: fed 1"), "{report}");
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_completed_claims() == 1 && watch.get_pending_claims() == 0
            })
            .await;
            assert_eq!(std::fs::read(&original).unwrap(), json);
            let store = client.discovery().store_id.clone();
            let listed = cli(
                &socket,
                &["artifacts", &store, "--source", "consume-acceptance"],
            );
            let row = &listed["rows"][0];
            assert_eq!(listed["rows"].as_array().unwrap().len(), 1);
            assert_eq!(row["complete_bytes_available"].as_bool(), Some(true));
            assert_eq!(
                row["origin"]["byte_length"].as_str(),
                Some(json.len().to_string().as_str())
            );
            let consumed = row["artifact_id"].as_str().unwrap().to_owned();
            let window = 1024 * 1024;
            let mut read = Vec::with_capacity(json.len());
            while read.len() < json.len() {
                let length = window.min(json.len() - read.len());
                read.extend(
                    client
                        .bytes(&consumed, read.len() as u64, length as u32)
                        .await
                        .unwrap(),
                );
            }
            assert!(read == json, "consumed artifact bytes differ");
            // One inline message stays bounded; the SDK stages the same input instead.
            let mut request = client.capability().ingest_request();
            let mut input = request.get().init_request();
            input.set_request_id("inline-oversized");
            input.set_source("sdk-oversized");
            input.set_format(wire::Format::Json);
            input.set_bytes(&json);
            let response = request.send().promise.await.unwrap();
            match response
                .get()
                .unwrap()
                .get_result()
                .unwrap()
                .which()
                .unwrap()
            {
                wire::result::Error(error) => {
                    // #227: no retry shortens the request, so it is not retryable.
                    let error = error.unwrap();
                    assert_eq!(
                        error.get_code().unwrap().to_str().unwrap(),
                        "INVALID_ARGUMENT"
                    );
                    assert!(!error.get_retryable());
                }
                wire::result::Ok(_) => panic!("an inline message above 16 MiB was accepted"),
            }
            let staged = client
                .ingest("sdk-oversized", "sdk-oversized", wire::Format::Json, &json)
                .await
                .unwrap();
            assert_eq!(staged.byte_length, json.len() as u64);
            assert_eq!(staged.durability, wire::Durability::Durable);
            let tail = json.len() - window;
            assert_eq!(
                client
                    .bytes(&staged.id, tail as u64, window as u32)
                    .await
                    .unwrap(),
                json[tail..]
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn configured_consumer_recovers_confirmed_journal_and_reports_late_write_without_retirement()
{
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_server::{
                ServerConfig,
                consumption::{ClaimRoot, Recovery},
                watches::{ConsumeWorker, WatchRegistry},
            };
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("completed");
            std::fs::create_dir(&root).unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config = write_server_config(dir.path(), &data, &socket);
            // The replacement written below at the confirmed claim's name is a new candidate.
            // At the 600-second maximum quiet interval it cannot become claimable within this
            // test's 30-second waits, so the assertions see it unclaimed however slowly the
            // daemon starts, without depending on the order of startup and a short interval.
            append_consume_config(&config, &root, 600_000, 16, 4);
            let (confirmed, blocked) = {
                let store = ServerConfig::read(&config).unwrap().open_store().unwrap();
                let owner = ClaimRoot::open(store.clone(), "completed", &root).unwrap();
                let mut ids = Vec::new();
                for name in ["confirmed.jsonl", "blocked.jsonl"] {
                    let path = root.join(name);
                    std::fs::write(&path, format!("{{\"message\":\"{name}\"}}\n")).unwrap();
                    let identity =
                        sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap());
                    let journal = owner
                        .reserve(Path::new(name), identity, "consume-acceptance", "jsonl")
                        .await
                        .unwrap();
                    assert!(matches!(
                        owner
                            .recover(&journal.import_id, sparrow_server::now().unwrap())
                            .await
                            .unwrap(),
                        Recovery::Claimed(_)
                    ));
                    ids.push(journal.import_id);
                }
                assert!(
                    ConsumeWorker::start(
                        store,
                        &[],
                        socket.clone(),
                        WatchRegistry::default(),
                        std::sync::Arc::new(tokio::sync::Semaphore::new(4))
                    )
                    .is_err()
                );
                (ids.remove(0), ids.remove(0))
            };
            std::fs::write(
                root.join("confirmed.jsonl"),
                b"replacement source remains independent",
            )
            .unwrap();
            let private = root.join(".sparrow-inflight");
            std::fs::write(private.join(&blocked), b"unexpected late writer mutation").unwrap();
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            watch_until(client.capability(), |watch| {
                watch.get_completed_claims() == 1
                    && watch.get_pending_claims() == 1
                    && watch.get_candidates() == 1
                    && matches!(
                        watch.get_failure().unwrap().which().unwrap(),
                        wire::optional_text::Value(_)
                    )
            })
            .await;
            assert!(!private.join(&confirmed).exists());
            assert_eq!(
                std::fs::read(private.join(&blocked)).unwrap(),
                b"unexpected late writer mutation"
            );
            assert_eq!(
                std::fs::read(root.join("confirmed.jsonl")).unwrap(),
                b"replacement source remains independent"
            );
            let status = cli(&socket, &["status"]);
            assert_eq!(status["live_records"].as_str(), Some("1"));
            assert!(
                status["consume_watches"][0]["failure"]
                    .as_str()
                    .unwrap()
                    .contains("changed")
            );
        })
        .await;
}

/// Lost watch coverage (the directory limit, a replaced root) parks that watch with a visible
/// failure and never retires its source evidence, and the daemon stays up and answers
/// (#445: it used to exit, and only a restart cleared it).
#[tokio::test(flavor = "current_thread")]
async fn consume_coverage_limit_and_root_replacement_park_the_watch_without_source_retirement() {
    for replace_root in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("completed");
        std::fs::create_dir_all(root.join("nested")).unwrap();
        std::fs::write(root.join("nested/evidence.jsonl"), b"preserved evidence").unwrap();
        let data = dir.path().join("store");
        let socket = data.join("rpc.sock");
        let config = write_server_config(dir.path(), &data, &socket);
        append_consume_config(
            &config,
            &root,
            10_000,
            if replace_root { 16 } else { 1 },
            16,
        );
        let mut daemon = start(&config, &socket).await;
        let preserved = if replace_root {
            let old = dir.path().join("old-root");
            std::fs::rename(&root, &old).unwrap();
            std::fs::create_dir(&root).unwrap();
            std::fs::write(root.join("replacement.jsonl"), b"replacement evidence").unwrap();
            old
        } else {
            root.clone()
        };
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            assert!(
                daemon.0.try_wait().unwrap().is_none(),
                "lost watch coverage ended the daemon"
            );
            let status = cli(&socket, &["status"]);
            if status["consume_watches"][0]["failure"].as_str().is_some() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "lost watch coverage was not a visible failure"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(daemon.0.try_wait().unwrap().is_none());
        assert_eq!(
            std::fs::read(preserved.join("nested/evidence.jsonl")).unwrap(),
            b"preserved evidence"
        );
        if replace_root {
            assert_eq!(
                std::fs::read(root.join("replacement.jsonl")).unwrap(),
                b"replacement evidence"
            );
        }
    }
}

#[test]
fn anchored_claim_open_refuses_fifos_and_replaced_coordination_locks() {
    use sparrow_client::CompletedFileIdentity;
    use sparrow_server::{ServerConfig, consumption::ClaimRoot};
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let store = ServerConfig::read(&write_server_config(
        dir.path(),
        &data,
        &data.join("rpc.sock"),
    ))
    .unwrap()
    .open_store()
    .unwrap();
    let producer = dir.path().join("producer");
    std::fs::create_dir(&producer).unwrap();
    let root = ClaimRoot::open(store, "watch", &producer).unwrap();
    let fifo = producer.join("pipe");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::from_raw_mode(0o600),
        0,
    )
    .unwrap();
    let expected = CompletedFileIdentity::capture(&fifo.metadata().unwrap());
    let (sent, received) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(
            runtime
                .block_on(root.reserve(Path::new("pipe"), expected, "source", "log"))
                .is_err()
        );
        let file = producer.join("file");
        std::fs::write(&file, b"keep source").unwrap();
        let lock = producer.join(".sparrow-inflight/.lock");
        std::fs::rename(&lock, producer.join(".sparrow-inflight/old-lock")).unwrap();
        std::fs::write(&lock, b"replacement lock").unwrap();
        assert!(
            runtime
                .block_on(root.reserve(
                    Path::new("file"),
                    CompletedFileIdentity::capture(&file.metadata().unwrap()),
                    "source",
                    "log"
                ))
                .is_err()
        );
        assert_eq!(std::fs::read(&file).unwrap(), b"keep source");
        sent.send(()).unwrap();
    });
    received
        .recv_timeout(Duration::from_secs(2))
        .expect("a FIFO admission must not block waiting for a writer");
    worker.join().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn completed_tail_claim_worker_recovers_without_upload_and_preserves_replacements() {
    use sparrow_core::{
        ConsumptionDirectories, ConsumptionGeneration, ConsumptionHandoff, TailFinishIntent,
        TailStart,
    };
    use sparrow_server::{
        ServerConfig,
        consumption::{ClaimRoot, Recovery},
        watches::{ConsumeWorker, WatchRegistry},
    };
    use std::sync::Arc;
    for phase in ["reserved", "claimed", "published", "unlinked", "changed"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("active");
        std::fs::create_dir(&root).unwrap();
        let data = dir.path().join("store");
        let socket = data.join("absent-rpc.sock");
        let config_path = write_server_config(dir.path(), &data, &socket);
        append_tail_config(&config_path, &root, "log");
        let config = ServerConfig::read(&config_path).unwrap();
        let store = config.open_store().unwrap();
        let registry = WatchRegistry::default();
        let operations = Arc::new(tokio::sync::Semaphore::new(0));
        let worker = ConsumeWorker::start(
            store.clone(),
            &config.consume,
            socket.clone(),
            registry.clone(),
            operations.clone(),
        )
        .unwrap();
        assert!(!root.join(".sparrow-inflight").exists());
        worker.shutdown().await.unwrap();
        let path = root.join("finished.log");
        std::fs::write(&path, b"first\nlast").unwrap();
        let observed = sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap());
        let directory = sparrow_client::CompletedFileIdentity::capture(&root.metadata().unwrap());
        let generation = store
            .tail_start(
                &TailStart {
                    request_id: "worker-tail-start".into(),
                    watch: "completed".into(),
                    watch_revision: 1,
                    directories: ConsumptionDirectories {
                        root_device: directory.device,
                        root_inode: directory.inode,
                        parent_device: directory.device,
                        parent_inode: directory.inode,
                    },
                    path: b"finished.log".to_vec(),
                    source: "consume-acceptance".into(),
                    format: "log".into(),
                    device: observed.device,
                    inode: observed.inode,
                },
                sparrow_server::now().unwrap(),
            )
            .unwrap();
        let first = store
            .tail_append(
                &generation.id,
                0,
                b"first\n",
                false,
                sparrow_server::now().unwrap(),
            )
            .unwrap()
            .artifact
            .unwrap();
        let record = store.record(&first.record_ids[0]).unwrap();
        let finish = TailFinishIntent {
            request_id: "worker-tail-finish".into(),
            generation_id: generation.id.clone(),
            watch_revision: 1,
            observed: ConsumptionGeneration {
                device: observed.device,
                inode: observed.inode,
                byte_length: observed.length,
                modified: (observed.modified_seconds, observed.modified_nanos as u32),
                changed: (observed.changed_seconds, observed.changed_nanos as u32),
            },
        };
        store
            .tail_finish_start(&finish, sparrow_server::now().unwrap())
            .unwrap();
        store
            .tail_append(
                &generation.id,
                6,
                b"last",
                true,
                sparrow_server::now().unwrap(),
            )
            .unwrap();
        let terminal = store.tail_generation(&generation.id).unwrap();
        let intent = ConsumptionHandoff {
            request_id: "worker-tail-handoff".into(),
            watch: "completed".into(),
            watch_revision: 1,
            relative_path: b"finished.log".to_vec(),
            observed: finish.observed,
            tail_generation_id: Some(generation.id.clone()),
        };
        let reserved = store
            .consumption_handoff_reserve(
                &intent,
                "consume-acceptance",
                "log",
                generation.declaration.directories.clone(),
                sparrow_server::now().unwrap(),
            )
            .unwrap();
        let owner = ClaimRoot::open(store.clone(), "completed", &root).unwrap();
        let private = root.join(".sparrow-inflight").join(&reserved.import_id);
        if phase != "reserved" {
            let Recovery::Claimed(mut claim) = owner
                .recover(&reserved.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            else {
                panic!("unpublished source must be claimed")
            };
            assert!(
                owner
                    .remove(&claim, sparrow_server::now().unwrap())
                    .await
                    .is_err()
            );
            std::fs::write(&path, b"replacement stays independent").unwrap();
            if ["published", "unlinked"].contains(&phase) {
                owner.publish_tail(&mut claim).unwrap();
            }
            if phase == "unlinked" {
                std::fs::remove_file(&private).unwrap();
                std::fs::File::open(private.parent().unwrap())
                    .unwrap()
                    .sync_all()
                    .unwrap();
            }
            if phase == "changed" {
                std::fs::write(&private, b"late writer changes claimed bytes").unwrap();
            }
        }
        drop(owner);
        let pending = store.consumption_get(&reserved.import_id).unwrap();
        let worker = ConsumeWorker::start(
            store.clone(),
            &config.consume,
            socket.clone(),
            registry.clone(),
            operations.clone(),
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(store.consumption_get(&reserved.import_id).unwrap(), pending);
        assert!(
            !socket.exists(),
            "tail retirement must not need an upload server"
        );
        operations.add_permits(2);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(!worker.is_finished(), "tail claim worker failed");
            let states = registry.snapshot().unwrap();
            if phase == "changed" {
                if states[0]
                    .failure
                    .as_ref()
                    .is_some_and(|message| message.contains("changed"))
                {
                    break;
                }
            } else if store
                .consumption_get(&reserved.import_id)
                .unwrap()
                .removed_at
                .is_some()
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "tail claim recovery stalled in {phase}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        worker.shutdown().await.unwrap();
        let completed = store.consumption_get(&reserved.import_id).unwrap();
        if phase == "changed" {
            assert!(completed.removed_at.is_none());
            assert!(!completed.tail_published);
            assert_eq!(
                std::fs::read(&private).unwrap(),
                b"late writer changes claimed bytes"
            );
        } else {
            assert!(completed.removed_at.is_some());
            assert_eq!(completed.published_id(), Some(generation.id.as_str()));
            assert!(!private.exists());
        }
        if phase != "reserved" {
            assert_eq!(
                std::fs::read(&path).unwrap(),
                b"replacement stays independent"
            );
        } else {
            assert!(!path.exists());
        }
        assert!(completed.published_artifact.is_none());
        assert_eq!(store.tail_generation(&generation.id).unwrap(), terminal);
        let unchanged = store.record(&record.id).unwrap();
        assert_eq!(unchanged.received_at, record.received_at);
        assert_eq!(unchanged.expires_at, record.expires_at);
        assert_eq!(unchanged.tail, record.tail);
        assert_eq!(
            store.records(sparrow_server::now().unwrap()).unwrap().len(),
            2
        );
        assert!(!socket.exists());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn anchored_claim_recovery_publishes_exact_generation_and_never_deletes_replacements() {
    tokio::task::LocalSet::new()
        .run_until(async {
            use sparrow_client::CompletedFileIdentity;
            use sparrow_server::{
                Rpc, ServerConfig,
                consumption::{ClaimRoot, Recovery},
            };
            use std::{os::unix::fs::symlink, sync::Arc};
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let config =
                ServerConfig::read(&write_server_config(dir.path(), &data, &socket)).unwrap();
            let store = config.open_store().unwrap();
            let producer = dir.path().join("producer");
            std::fs::create_dir_all(producer.join("nested")).unwrap();
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let capability: wire::sparrow::Client = capnp_rpc::new_client(Rpc::new(
                store.clone(),
                Arc::new(tokio::sync::Semaphore::new(4)),
                config.max_pin_members,
            ));
            let serving = tokio::task::spawn_local(async move {
                let (stream, _) = listener.accept().await.unwrap();
                sparrow_server::serve_connection(stream, capability)
                    .await
                    .unwrap();
            });
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            assert!(ClaimRoot::open(store.clone(), "watch", &data).is_err());
            assert!(ClaimRoot::open(store.clone(), "watch", dir.path()).is_err());
            let root = ClaimRoot::open(store.clone(), "watch", &producer).unwrap();
            assert!(ClaimRoot::open(store.clone(), "watch", &producer).is_err());
            let outside = dir.path().join("outside");
            std::fs::write(&outside, b"outside").unwrap();
            symlink(&outside, producer.join("link")).unwrap();
            let expected = CompletedFileIdentity::capture(&outside.metadata().unwrap());
            assert!(
                root.reserve(Path::new("link"), expected, "source", "log")
                    .await
                    .is_err()
            );
            symlink(dir.path(), producer.join("escape")).unwrap();
            assert!(
                root.reserve(Path::new("escape/outside"), expected, "source", "log")
                    .await
                    .is_err()
            );

            let original = producer.join("nested/file.jsonl");
            let input = b"{\"message\":\"claimed exact generation\"}\n";
            std::fs::write(&original, input).unwrap();
            let reservation = root
                .reserve(
                    Path::new("nested/file.jsonl"),
                    CompletedFileIdentity::capture(&original.metadata().unwrap()),
                    "claim-source",
                    "jsonl",
                )
                .await
                .unwrap();
            drop(root); // Interrupted after durable reservation, before rename.
            let root = ClaimRoot::open(store.clone(), "watch", &producer).unwrap();
            let mut claim = match root
                .recover(&reservation.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            {
                Recovery::Claimed(value) => value,
                Recovery::Removed(_) => panic!("unpublished source cannot be complete"),
            };
            let private = producer
                .join(".sparrow-inflight")
                .join(&reservation.import_id);
            assert!(!original.exists());
            assert_eq!(std::fs::read(&private).unwrap(), input);
            assert!(
                root.remove(&claim, sparrow_server::now().unwrap())
                    .await
                    .is_err()
            );
            assert!(private.exists());
            std::fs::write(&original, b"replacement generation\n").unwrap();
            std::fs::rename(producer.join("nested"), producer.join("old-nested")).unwrap();
            std::fs::create_dir(producer.join("nested")).unwrap();
            std::fs::write(&original, b"replacement generation\n").unwrap();
            let receipt = root
                .publish(&client, &mut claim, &Default::default())
                .await
                .unwrap();
            assert_eq!(
                store
                    .bytes(&receipt, 0, input.len(), sparrow_server::now().unwrap())
                    .unwrap(),
                input
            );
            drop(claim);
            drop(root); // Publication succeeded, but removal was not attempted.
            let root = ClaimRoot::open(store.clone(), "watch", &producer).unwrap();
            let mut claim = match root
                .recover(&reservation.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            {
                Recovery::Claimed(value) => value,
                Recovery::Removed(_) => panic!("claim still exists"),
            };
            assert_eq!(
                root.publish(&client, &mut claim, &Default::default())
                    .await
                    .unwrap(),
                receipt
            );
            let removed = root
                .remove(&claim, sparrow_server::now().unwrap())
                .await
                .unwrap();
            assert!(removed.removed_at.is_some());
            assert!(!private.exists());
            assert_eq!(
                std::fs::read(&original).unwrap(),
                b"replacement generation\n"
            );
            assert_eq!(
                std::fs::read(producer.join("old-nested/file.jsonl")).unwrap(),
                b"replacement generation\n"
            );
            assert_eq!(
                root.remove(&claim, sparrow_server::now().unwrap())
                    .await
                    .unwrap(),
                removed
            );
            drop(claim);

            // Interrupted after rename, before the directory/claim checkpoint.
            let before = producer.join("renamed.log");
            std::fs::write(&before, b"rename checkpoint\n").unwrap();
            let renamed = root
                .reserve(
                    Path::new("renamed.log"),
                    CompletedFileIdentity::capture(&before.metadata().unwrap()),
                    "renamed-source",
                    "log",
                )
                .await
                .unwrap();
            let renamed_private = producer.join(".sparrow-inflight").join(&renamed.import_id);
            std::fs::rename(&before, &renamed_private).unwrap();
            drop(root);
            let root = ClaimRoot::open(store.clone(), "watch", &producer).unwrap();
            let mut claim = match root
                .recover(&renamed.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            {
                Recovery::Claimed(value) => value,
                Recovery::Removed(_) => panic!("unpublished moved source"),
            };
            assert!(claim.journal().claimed.is_some());
            let accepted = root
                .publish(&client, &mut claim, &Default::default())
                .await
                .unwrap();
            std::fs::remove_file(&renamed_private).unwrap(); // Interrupted after unlink, before sync/confirmation.
            std::fs::write(&before, b"new renamed generation\n").unwrap();
            drop(claim);
            drop(root);
            let root = ClaimRoot::open(store.clone(), "watch", &producer).unwrap();
            match root
                .recover(&renamed.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            {
                Recovery::Removed(saved) => {
                    assert_eq!(saved.published_artifact, Some(accepted));
                    assert!(saved.removed_at.is_some());
                }
                Recovery::Claimed(_) => {
                    panic!("directory-synced absence must complete the original publication")
                }
            }
            assert_eq!(std::fs::read(&before).unwrap(), b"new renamed generation\n");
            assert_eq!(
                store.records(sparrow_server::now().unwrap()).unwrap().len(),
                2
            );

            // A changed private generation remains recoverable and cannot be removed.
            let changing = producer.join("changing.log");
            std::fs::write(&changing, b"initial\n").unwrap();
            let journal = root
                .reserve(
                    Path::new("changing.log"),
                    CompletedFileIdentity::capture(&changing.metadata().unwrap()),
                    "changing-source",
                    "log",
                )
                .await
                .unwrap();
            let mut claim = match root
                .recover(&journal.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            {
                Recovery::Claimed(value) => value,
                Recovery::Removed(_) => panic!("new claim"),
            };
            root.publish(&client, &mut claim, &Default::default())
                .await
                .unwrap();
            let path = producer.join(".sparrow-inflight").join(&journal.import_id);
            std::fs::write(&path, b"changed\n").unwrap();
            assert!(
                root.remove(&claim, sparrow_server::now().unwrap())
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), b"changed\n");
            assert!(
                store
                    .consumption_get(&journal.import_id)
                    .unwrap()
                    .removed_at
                    .is_none()
            );
            drop(claim);

            // Occupied private names are never overwritten before a claim checkpoint.
            let collision = producer.join("collision.log");
            std::fs::write(&collision, b"expected collision source\n").unwrap();
            let collision_journal = root
                .reserve(
                    Path::new("collision.log"),
                    CompletedFileIdentity::capture(&collision.metadata().unwrap()),
                    "collision-source",
                    "log",
                )
                .await
                .unwrap();
            let collision_private = producer
                .join(".sparrow-inflight")
                .join(&collision_journal.import_id);
            std::fs::write(&collision_private, b"never overwrite these bytes\n").unwrap();
            assert!(
                root.recover(&collision_journal.import_id, sparrow_server::now().unwrap())
                    .await
                    .is_err()
            );
            assert_eq!(
                std::fs::read(&collision).unwrap(),
                b"expected collision source\n"
            );
            assert_eq!(
                std::fs::read(&collision_private).unwrap(),
                b"never overwrite these bytes\n"
            );
            assert!(
                store
                    .consumption_get(&collision_journal.import_id)
                    .unwrap()
                    .claimed
                    .is_none()
            );

            // An unpublished missing claim never falls back to a replacement source path.
            let missing = producer.join("missing.log");
            std::fs::write(&missing, b"missing original\n").unwrap();
            let missing_journal = root
                .reserve(
                    Path::new("missing.log"),
                    CompletedFileIdentity::capture(&missing.metadata().unwrap()),
                    "missing-source",
                    "log",
                )
                .await
                .unwrap();
            let claim = match root
                .recover(&missing_journal.import_id, sparrow_server::now().unwrap())
                .await
                .unwrap()
            {
                Recovery::Claimed(value) => value,
                Recovery::Removed(_) => panic!("unpublished source"),
            };
            std::fs::remove_file(
                producer
                    .join(".sparrow-inflight")
                    .join(&missing_journal.import_id),
            )
            .unwrap();
            std::fs::write(&missing, b"unaccepted replacement\n").unwrap();
            assert!(
                root.recover(&missing_journal.import_id, sparrow_server::now().unwrap())
                    .await
                    .is_err()
            );
            assert_eq!(
                std::fs::read(&missing).unwrap(),
                b"unaccepted replacement\n"
            );
            assert_eq!(
                store.records(sparrow_server::now().unwrap()).unwrap().len(),
                3
            );
            drop(claim);

            // Parent replacement refuses before moving either generation.
            std::fs::create_dir(producer.join("parent")).unwrap();
            let file = producer.join("parent/file");
            std::fs::write(&file, b"old parent\n").unwrap();
            let parent_claim = root
                .reserve(
                    Path::new("parent/file"),
                    CompletedFileIdentity::capture(&file.metadata().unwrap()),
                    "parent-source",
                    "log",
                )
                .await
                .unwrap();
            std::fs::rename(producer.join("parent"), producer.join("old-parent")).unwrap();
            std::fs::create_dir(producer.join("parent")).unwrap();
            std::fs::write(&file, b"new parent\n").unwrap();
            assert!(
                root.recover(&parent_claim.import_id, sparrow_server::now().unwrap())
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&file).unwrap(), b"new parent\n");
            assert_eq!(
                std::fs::read(producer.join("old-parent/file")).unwrap(),
                b"old parent\n"
            );
            drop(root);

            // Unrecognized private files are preserved and prevent blind startup cleanup.
            let orphan = producer.join(".sparrow-inflight/orphan");
            std::fs::write(&orphan, b"orphan bytes").unwrap();
            assert!(ClaimRoot::open(store.clone(), "watch", &producer).is_err());
            assert_eq!(std::fs::read(&orphan).unwrap(), b"orphan bytes");
            std::fs::remove_file(&orphan).unwrap();
            std::fs::rename(&producer, dir.path().join("old-producer")).unwrap();
            std::fs::create_dir(&producer).unwrap();
            assert!(ClaimRoot::open(store.clone(), "watch", &producer).is_err());
            assert!(!producer.join(".sparrow-inflight").exists());
            drop(client);
            serving.await.unwrap();
            store.flush().unwrap();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn query_selection_is_shared_by_typed_cli_and_mcp_surfaces() {
    use purrdf_lex::json::{Object, Value};
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let _daemon = start(&config, &socket).await;
            let client = sparrow_client::Client::connect(&socket).await.unwrap();
            let store = client.discovery().store_id.clone();
            client
                .ingest(
                    "selection-noise",
                    "selection-source",
                    wire::Format::Json,
                    br#"{"message":"needle noise"}"#,
                )
                .await
                .unwrap();
            let selected = client
                .ingest(
                    "selection-target",
                    "selection-source",
                    wire::Format::Json,
                    br#"{"message":"needle target"}"#,
                )
                .await
                .unwrap();
            let selection: Value = Object::new()
                .with("kind", "selection")
                .with("store_id", store.clone())
                .with("artifact_ids", Value::array([selected.id.clone()]))
                .with("record_ids", Value::array([selected.record_ids[0].clone()]))
                .into();
            let path = dir.path().join("scope.json");
            std::fs::write(&path, purrdf_lex::json::write_compact(&selection)).unwrap();
            let path = path.to_str().unwrap();
            let mut mcp = Mcp::start(&socket);
            mcp.initialize(1).await;
            for (index, (name, command)) in [
                ("keys_list", "keys"),
                ("values_search", "values"),
                ("records_search", "records"),
                ("text_search", "text"),
                ("records_context", "context"),
            ]
            .into_iter()
            .enumerate()
            {
                let mut input = Object::new().with("scope", selection.clone());
                let mut args = vec![command];
                if name == "text_search" {
                    input = input.with("text", "needle");
                    args.push("needle");
                }
                if name == "records_context" {
                    input = input
                        .with("store_id", store.clone())
                        .with("id", selected.record_ids[0].clone());
                    args.extend([store.as_str(), selected.record_ids[0].as_str()]);
                }
                args.extend(["--scope-file", path]);
                let cli_result = cli(&socket, &args);
                let result = mcp.tool(2 + index as u64, name, input.into()).await;
                assert_eq!(
                    result["isError"].as_bool(),
                    Some(false),
                    "{name}: {result:?}"
                );
                let result = &result["structuredContent"];
                if name == "records_context" {
                    assert_eq!(result["receipt"]["scope"], cli_result["receipt"]["scope"]);
                    assert_eq!(
                        result["receipt"]["scope"]["selection"].as_str(),
                        Some("evidence")
                    );
                    assert_eq!(
                        result["receipt"]["scope"]["direct_members"].as_str(),
                        Some("2")
                    );
                    assert_eq!(
                        result["receipt"]["scope"]["expanded_records"].as_str(),
                        Some("1")
                    );
                    assert!(result["before"]["rows"].as_array().unwrap().is_empty());
                    assert!(result["after"]["rows"].as_array().unwrap().is_empty());
                    assert_eq!(result["anchor"], cli_result["anchor"]);
                } else {
                    assert_eq!(result["rows"], cli_result["rows"]);
                    if name != "keys_list" {
                        assert!(
                            result["rows"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .all(|row| row["record_id"].as_str()
                                    == Some(selected.record_ids[0].as_str()))
                        );
                        assert!(!result["rows"].as_array().unwrap().is_empty());
                    }
                }
            }
            let created = mcp
                .tool(
                    10,
                    "pin",
                    Object::new()
                        .with("store_id", store.clone())
                        .with("request_id", "selection-pin")
                        .with("name", "case")
                        .with("targets", Value::array([selected.id.clone()]))
                        .with("days", 2_u64)
                        .into(),
                )
                .await;
            assert_eq!(created["isError"].as_bool(), Some(false));
            let id = created["structuredContent"]["pin_id"].as_str().unwrap();
            let pinned = mcp
                .tool(
                    11,
                    "records_search",
                    Object::new()
                        .with(
                            "scope",
                            Object::new()
                                .with("kind", "pin")
                                .with("store_id", store.clone())
                                .with("pin_id", id)
                                .with("expected_revision", "1"),
                        )
                        .into(),
                )
                .await;
            assert_eq!(pinned["isError"].as_bool(), Some(false));
            assert_eq!(
                pinned["structuredContent"]["rows"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
            let conflict = mcp
                .tool(
                    12,
                    "records_search",
                    Object::new()
                        .with(
                            "scope",
                            Object::new()
                                .with("kind", "pin")
                                .with("store_id", store.clone())
                                .with("pin_id", id)
                                .with("expected_revision", "2"),
                        )
                        .into(),
                )
                .await;
            assert_eq!(
                conflict["structuredContent"]["error"]["code"].as_str(),
                Some("CONFLICT")
            );
            // Direct generated requests must preserve typed domain errors, not transport exceptions.
            let mut request = client.capability().keys_list_request();
            let mut scope = request.get().init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            scope
                .reborrow()
                .init_received_before()
                .set_unix_millis(u64::MAX);
            let mut target = scope.init_selection().init_evidence(1).get(0);
            target.set_store_id("store:foreign");
            target.set_artifact(&selected.id);
            let reply = request.send().promise.await.unwrap();
            match reply.get().unwrap().get_result().unwrap().which().unwrap() {
                wire::result::Error(error) => assert_eq!(
                    error.unwrap().get_code().unwrap().to_str().unwrap(),
                    "STORE_MISMATCH"
                ),
                wire::result::Ok(_) => panic!("foreign selection accepted"),
            }
            for (index, invalid) in [
                Object::new()
                    .with("kind", "selection")
                    .with("store_id", store.clone()),
                Object::new().with("kind", "live").with("pin_id", id),
                Object::new()
                    .with("kind", "selection")
                    .with("store_id", store.clone())
                    .with("record_ids", Value::array(Vec::<String>::new())),
            ]
            .into_iter()
            .enumerate()
            {
                let result = mcp
                    .tool(
                        20 + index as u64,
                        "keys_list",
                        Object::new().with("scope", invalid).into(),
                    )
                    .await;
                assert_eq!(result["isError"].as_bool(), Some(true));
                assert_eq!(
                    result["structuredContent"]["error"]["code"].as_str(),
                    Some("INVALID_ARGUMENT")
                );
            }
            mcp.close(true).await;
        })
        .await;
}

/// Both spool modes preserve acknowledged offline input, cursor and span identity across
/// SIGKILL. A new producer drains the exact prefix to a daemon that appends to its segment
/// store, which then holds each spooled event once, and reclaims its disk.
#[tokio::test(flavor = "current_thread")]
async fn configured_spools_recover_after_producer_sigkill_and_drain_once() {
    use sparrow_client::{
        Admission, Delivery, DeliveryConfig, DeliveryMode, Endpoint, SpoolConfig,
    };
    const CHILD: &str = "SPARROW_TEST_OFFLINE_SPOOL";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = std::path::PathBuf::from(path);
        let name = std::env::var("SPARROW_TEST_SPOOL_MODE").unwrap();
        let spool = SpoolConfig::new(path.join(&name));
        let mut config = DeliveryConfig::lossless(
            Endpoint::Unix(path.join("unavailable.sock")),
            &name,
            spool.clone(),
        );
        if name == "lossy" {
            config.mode = DeliveryMode::LossySpooled(spool);
        }
        let delivery = Delivery::start_async(config).await.unwrap();
        delivery.ready().await.unwrap();
        assert_eq!(delivery.next_span_id().unwrap(), 1);
        for index in 1..=12u64 {
            let event = delivery_event("crash recovery");
            if index % 2 == 0 {
                assert_eq!(
                    spooled(
                        delivery
                            .send_with_token(event, &index.to_le_bytes())
                            .await
                            .unwrap()
                    )
                    .sequence,
                    index
                );
            } else if name == "lossy" && index == 1 {
                assert_eq!(
                    spooled(delivery.offer_spooled(event).await.unwrap().unwrap()).sequence,
                    index
                );
            } else {
                assert_eq!(
                    delivery.try_send(event),
                    Admission::Queued {
                        sequence: Some(index)
                    }
                );
            }
        }
        delivery.flush_local(Duration::from_secs(5)).await.unwrap();
        sparrow_test_support::crash::checkpoint("spooled");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let socket = store.join("rpc.sock");
    let (cfg, segments) =
        sparrow_test_support::write_segment_server_config(dir.path(), &store, &socket);
    let _daemon = start(&cfg, &socket).await;
    for mode in ["lossless", "lossy"] {
        let marker = dir.path().join(format!("{mode}-ready"));
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "configured_spools_recover_after_producer_sigkill_and_drain_once",
                "--nocapture",
            ])
            .env(CHILD, dir.path())
            .env("SPARROW_TEST_SPOOL_MODE", mode)
            .env("SPARROW_TEST_CRASH_POINT", "spooled")
            .env("SPARROW_TEST_CRASH_READY", &marker);
        sparrow_test_support::crash::kill_at_checkpoint(&mut child, &marker, "spooled").unwrap();
        let settings = SpoolConfig::new(dir.path().join(mode));
        let mut config =
            DeliveryConfig::lossless(Endpoint::Unix(socket.clone()), mode, settings.clone());
        if mode == "lossy" {
            config.mode = DeliveryMode::LossySpooled(settings);
        }
        let delivery = Delivery::start_async(config).await.unwrap();
        delivery.ready().await.unwrap();
        assert!(delivery.next_span_id().unwrap() > u64::from(u32::MAX));
        assert_eq!(delivery.accepted_token().unwrap(), 12u64.to_le_bytes());
        let fence = delivery
            .shutdown_async(Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(fence.durable_events, 12);
        assert_eq!(delivery.confirmed_token().unwrap(), 12u64.to_le_bytes());
        let disk = delivery.stats().unwrap().spool.unwrap();
        assert_eq!((disk.bytes, disk.segments), (0, 0));
    }
    let stored = sparrow_test_support::segments::stored_records(&segments);
    for mode in ["lossless", "lossy"] {
        assert_eq!(
            stored.iter().filter(|record| record.source == mode).count(),
            12,
            "{mode}"
        );
    }
    assert_eq!(stored.len(), 24);
}

/// A full offline journal drops only frames exceeding its remaining physical capacity, and
/// counts each drop. Reopening drains that prefix to a daemon that appends to its segment
/// store, which then holds every accepted event and none of the dropped ones, and reclaimed
/// space admits the next sequence.
#[tokio::test(flavor = "current_thread")]
async fn full_lossy_spool_recovers_drains_and_accepts_after_cleanup() {
    use sparrow_client::{Delivery, DeliveryConfig, DropReason, Endpoint, SpoolConfig};
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let socket = store.join("rpc.sock");
    let (daemon_config, segments) =
        sparrow_test_support::write_segment_server_config(dir.path(), &store, &socket);
    let mut spool = SpoolConfig::new(dir.path().join("spool"));
    spool.max_bytes = 1 << 20;
    spool.segment_bytes = 64 << 10;
    let config = DeliveryConfig::lossy_spooled(
        Endpoint::Unix(socket.clone()),
        "full-offline",
        spool.clone(),
    );
    let producer = Delivery::start_async(config.clone()).await.unwrap();
    producer.ready().await.unwrap();
    let large = delivery_event(&"x".repeat(7900));
    let mut accepted = 0;
    while let Some(receipt) = producer.offer_spooled(large.clone()).await.unwrap() {
        accepted += 1;
        assert_eq!(spooled(receipt).sequence, accepted);
        assert!(accepted < 200);
    }
    let stats = producer.stats().unwrap();
    let used = stats.spool.unwrap().bytes;
    assert!(accepted > 100);
    assert!(used <= spool.max_bytes && spool.max_bytes - used < used / accepted);
    assert!(producer.offer_spooled(large).await.unwrap().is_none());
    assert_eq!(
        producer.stats().unwrap().dropped_by_reason[DropReason::SpoolFull as usize],
        2
    );
    assert_eq!(
        producer.close_local(Duration::from_secs(5)).await.unwrap(),
        accepted
    );
    let _daemon = start(&daemon_config, &socket).await;
    let producer = Delivery::start_async(config).await.unwrap();
    let timeout = HANG_GUARD;
    let fence = producer.flush_async(timeout).await.unwrap();
    assert_eq!(fence.durable_sequence, accepted);
    assert_eq!(producer.stats().unwrap().spool.unwrap().bytes, 0);
    let next = spooled(
        producer
            .offer_spooled(delivery_event("after recovery"))
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(next.sequence, accepted + 1);
    assert_eq!(
        producer
            .shutdown_async(timeout)
            .await
            .unwrap()
            .durable_sequence,
        next.sequence
    );
    let stored = sparrow_test_support::segments::stored_records(&segments);
    assert_eq!(stored.len() as u64, accepted + 1);
    assert!(stored.iter().all(|record| record.source == "full-offline"));
}
