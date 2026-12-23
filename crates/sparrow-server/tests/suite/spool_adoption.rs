// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A spool that an exited producer left is delivered to the daemon and removed only after the
//! daemon confirms every record. A producer whose daemon disappears keeps running.

use super::daemon::{Daemon, start_daemon};
use sparrow_client::{
    Console, Delivery, DeliveryConfig, DeliveryMode, Endpoint, ProducerEvent, ProducerState,
    SpoolAdoption, SpoolConfig, adopt_orphaned_spools, adopt_spool,
};
use sparrow_server::sparrow_capnp as wire;
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const EVENTS: usize = 3;

/// Set for the child process of the moved default's test.
const MOVED: &str = "SPARROW_TEST_MOVED_DEFAULT";

/// The number of records the daemon holds for `source`.
fn records(socket: &Path, source: &str) -> usize {
    records_with(socket, source, &[])
}

/// [`records`], narrowed by more query arguments.
fn records_with(socket: &Path, source: &str, narrow: &[&str]) -> usize {
    let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .arg(socket)
        .args(["records", "--source", source])
        .args(narrow)
        .output()
        .expect("run the CLI");
    assert!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = purrdf_lex::json::read_slice(&output.stdout, purrdf_lex::json::Limits::default())
        .expect("the CLI prints JSON");
    value["rows"].as_array().map_or(0, Vec::len)
}

fn event(text: &str) -> ProducerEvent {
    ProducerEvent {
        sequence: 0,
        event_time: 1000,
        kind: wire::EventKind::Log,
        level: wire::EventLevel::Info,
        name: "delivery".into(),
        target: "application".into(),
        fields: vec![sparrow_client::EventField {
            name: "message".into(),
            value: sparrow_client::FieldValue::Text(text.into()),
        }],
        context: vec![],
        span: None,
        follows_from: None,
    }
}

/// The producer's source and spool, and the daemon's socket, in one temporary directory.
struct Rig {
    dir: tempfile::TempDir,
    socket: PathBuf,
    daemon: Daemon,
}

impl Rig {
    async fn new() -> Self {
        let dir = tempfile::tempdir().expect("temporary directory");
        let store = dir.path().join("store");
        let socket = store.join("rpc.sock");
        let (server, _segments) =
            sparrow_test_support::write_segment_server_config(dir.path(), &store, &socket);
        let daemon = start_daemon(&server, &socket).await;
        Self {
            dir,
            socket,
            daemon,
        }
    }
}

/// An exited producer's spool holds records the daemon never confirmed. Adoption delivers them
/// and removes the spool, and the daemon then holds every record.
#[tokio::test]
async fn orphaned_spool_is_removed_only_after_the_daemon_confirms_it() {
    let rig = Rig::new().await;
    let source = "adoption.orphan";
    let orphan = rig.dir.path().join("spool.4000123");

    rig.daemon.pause();
    let delivery = Delivery::start_async(DeliveryConfig::lossless(
        Endpoint::Unix(rig.socket.clone()),
        source,
        SpoolConfig::new(orphan.clone()),
    ))
    .await
    .expect("start the producer");
    delivery.ready().await.expect("recover the spool");
    for index in 0..EVENTS {
        delivery
            .send_with_token(event(&format!("adoption-{index}")), &index.to_le_bytes())
            .await
            .expect("spool the event");
    }
    // The producer exits with its records unconfirmed.
    delivery
        .close_local(Duration::from_secs(5))
        .await
        .expect("close the spool");
    assert!(orphan.is_dir(), "the unconfirmed spool stays on disk");

    rig.daemon.resume();
    let outcome = adopt_spool(Endpoint::Unix(rig.socket.clone()), orphan.clone())
        .await
        .expect("adopt the spool");
    assert_eq!(outcome, SpoolAdoption::Removed);
    assert!(!orphan.exists(), "a confirmed spool is removed");
    assert_eq!(records(&rig.socket, source), EVENTS, "every record is held");
}

/// INVARIANT: once a unit's state directory is preferred to the home, `install_auto` delivers the
/// spool and the orphan that the source left under the home, and removes both. The next start
/// finds nothing there. The environment selects the directories, so each start is a child process.
#[tokio::test]
async fn install_auto_delivers_what_the_source_left_at_the_former_default() {
    let source = "adoption.moved";
    if let Some(former) = std::env::var_os(MOVED) {
        let _console = Console::install_auto(source).await.expect("start");
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while std::fs::read_dir(&former).expect("former").next().is_some() {
            assert!(std::time::Instant::now() < deadline, "a spool stays");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        return;
    }
    let rig = Rig::new().await;
    let (home, unit) = (rig.dir.path().join("home"), rig.dir.path().join("unit"));
    let former = home.join(".local/state/sparrow-client/spool");
    let DeliveryMode::LosslessConfirmed(default) =
        DeliveryConfig::configured(Endpoint::Unix(rig.socket.clone()), source).mode
    else {
        panic!("the default producer has a lossless spool");
    };
    let name = default.dir.file_name().expect("a spool name").to_owned();
    let mut orphan = name.clone();
    orphan.push(".4000126");
    for spool in [&name, &orphan] {
        let delivery = Delivery::start_async(DeliveryConfig::lossless(
            Endpoint::Unix(rig.dir.path().join("absent.sock")),
            source,
            SpoolConfig::new(former.join(spool)),
        ))
        .await
        .expect("start the producer");
        delivery.ready().await.expect("recover the spool");
        delivery.send(event("left-behind")).await.expect("spool");
        delivery
            .close_local(Duration::from_secs(5))
            .await
            .expect("close the spool");
    }
    let config = rig.dir.path().join("client.toml");
    std::fs::write(&config, format!("endpoint = {:?}\n", rig.socket)).expect("configuration");
    let start = || {
        let child = Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", "--nocapture"])
            .arg("spool_adoption::install_auto_delivers_what_the_source_left_at_the_former_default")
            .env_remove("XDG_STATE_HOME")
            .env("HOME", &home)
            .env("STATE_DIRECTORY", &unit)
            .env("SPARROW_CLIENT_CONFIG", &config)
            .env(MOVED, &former)
            .output()
            .expect("run the child");
        let stderr = String::from_utf8_lossy(&child.stderr).into_owned();
        assert!(child.status.success(), "{stderr}");
        stderr
    };
    let first = start();
    assert!(
        first.contains("2 spool(s) left at the former default"),
        "{first}"
    );
    let delivered = || records_with(&rig.socket, source, &["--text", "left-behind"]);
    assert_eq!(delivered(), 2, "one record from each spool");
    let second = start();
    assert!(!second.contains("former default"), "{second}");
    assert_eq!(delivered(), 2);
}

/// INVARIANT: the shipper waits for the delivery of its own log. Two passes store the line of each
/// pass one time and leave no segment in its spool.
#[tokio::test]
async fn each_shipper_pass_delivers_its_own_log_one_time() {
    let rig = Rig::new().await;
    let path = |name: &str| rig.dir.path().join(name);
    let (input, state) = (path("in"), path("state"));
    std::fs::create_dir(&input).expect("source directory");
    let (ship, client) = (path("ship.toml"), path("client.toml"));
    std::fs::write(
        &ship,
        format!(
            "socket = {:?}\nstate_dir = {:?}\nmax_chunk_bytes = 65536\nmax_chunk_lines = 1024\n\
             max_pass_bytes = 1048576\nreserved_roots = []\n[[source]]\nname = \"shipped\"\n\
             dir = {input:?}\npattern = \"*.jsonl\"\nrule = \"daily\"\nformat = \"jsonl\"\n",
            rig.socket,
            state.join("ship-files"),
        ),
    )
    .expect("shipper configuration");
    std::fs::write(&client, format!("endpoint = {:?}\n", rig.socket)).expect("configuration");
    for _ in 0..2 {
        let pass = Command::new(env!("CARGO_BIN_EXE_sparrow-ship-fixture"))
            .arg(&ship)
            .env("XDG_STATE_HOME", &state)
            .env("SPARROW_CLIENT_CONFIG", &client)
            .output()
            .expect("run the shipper");
        let stderr = String::from_utf8_lossy(&pass.stderr);
        assert!(pass.status.success(), "{stderr}");
        assert!(!stderr.contains("was not fully delivered"), "{stderr}");
    }
    let finished = ["--text", "shipping pass finished"];
    assert_eq!(records_with(&rig.socket, "sparrow.ship", &finished), 2);
    let spools = std::fs::read_dir(state.join("sparrow-client/spool")).expect("spools");
    for file in
        spools.flat_map(|spool| std::fs::read_dir(spool.expect("spool").path()).expect("files"))
    {
        let name = file.expect("file").file_name();
        assert!(
            !name.to_string_lossy().starts_with("seg-"),
            "{name:?} stays"
        );
    }
}

/// A producer whose daemon disappears while it is connected keeps accepting events into its
/// spool, neither blocking nor failing.
#[tokio::test]
async fn producer_keeps_running_when_its_daemon_disappears() {
    let mut rig = Rig::new().await;
    let delivery = Delivery::start_async(DeliveryConfig::lossless(
        Endpoint::Unix(rig.socket.clone()),
        "adoption.gone",
        SpoolConfig::new(rig.dir.path().join("spool.4000124")),
    ))
    .await
    .expect("start the producer");
    delivery.ready().await.expect("recover the spool");
    delivery
        .send_with_token(event("before"), &0u64.to_le_bytes())
        .await
        .expect("send while the daemon runs");

    rig.daemon.kill();
    for index in 1..=EVENTS as u64 {
        tokio::time::timeout(
            Duration::from_secs(10),
            delivery.send_with_token(event("after"), &index.to_le_bytes()),
        )
        .await
        .expect("a send must not block on the lost daemon")
        .expect("a send must not fail on the lost daemon");
    }
    assert!(
        !matches!(delivery.state(), ProducerState::Failed(_)),
        "the producer must not fail when its daemon disappears"
    );
    delivery
        .close_local(Duration::from_secs(5))
        .await
        .expect("close the spool");
}

/// Forward every connection on `listen` to `target`, and return the most connections open at once.
async fn counting_proxy(listen: PathBuf, target: PathBuf) -> Arc<AtomicUsize> {
    let listener = tokio::net::UnixListener::bind(&listen).expect("bind the counting proxy");
    let peak = Arc::new(AtomicUsize::new(0));
    let open = Arc::new(AtomicUsize::new(0));
    let top = peak.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let (target, top, open) = (target.clone(), top.clone(), open.clone());
            tokio::spawn(async move {
                let now = open.fetch_add(1, Ordering::SeqCst) + 1;
                top.fetch_max(now, Ordering::SeqCst);
                if let Ok(mut upstream) = tokio::net::UnixStream::connect(&target).await {
                    tokio::io::copy_bidirectional(&mut client, &mut upstream)
                        .await
                        .ok();
                }
                open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    peak
}

/// Adopting many orphans through the public entry point never holds more daemon connections open
/// than the default bound of four. Each drain opens one connection, which the proxy counts.
#[tokio::test]
async fn adoption_never_holds_more_daemon_connections_than_its_bound() {
    const ORPHANS: u32 = 12;
    const BOUND: usize = 4;
    let rig = Rig::new().await;
    let base = rig.dir.path().join("spool");
    rig.daemon.pause();
    for index in 0..ORPHANS {
        let orphan = rig.dir.path().join(format!("spool.{}", 4_000_200 + index));
        let delivery = Delivery::start_async(DeliveryConfig::lossless(
            Endpoint::Unix(rig.socket.clone()),
            "adoption.bound",
            SpoolConfig::new(orphan),
        ))
        .await
        .expect("start the producer");
        delivery.ready().await.expect("recover the spool");
        delivery
            .send_with_token(event(&format!("bound-{index}")), &index.to_le_bytes())
            .await
            .expect("spool the event");
        delivery
            .close_local(Duration::from_secs(5))
            .await
            .expect("close the spool");
    }
    rig.daemon.resume();
    let proxy = rig.dir.path().join("proxy.sock");
    let peak = counting_proxy(proxy.clone(), rig.socket.clone()).await;
    let outcomes = adopt_orphaned_spools(Endpoint::Unix(proxy), base).await;
    assert_eq!(outcomes.len(), ORPHANS as usize, "one outcome per orphan");
    assert!(
        outcomes
            .iter()
            .all(|(_, outcome)| matches!(outcome, Ok(SpoolAdoption::Removed))),
        "every orphan is confirmed and removed"
    );
    assert!(
        peak.load(Ordering::SeqCst) <= BOUND,
        "the daemon never holds more connections open than the bound"
    );
}
