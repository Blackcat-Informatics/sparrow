// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A spool that an exited producer left is delivered to the daemon and removed only after the
//! daemon confirms every record. A producer whose daemon disappears keeps running.

use sparrow_client::{
    Delivery, DeliveryConfig, Endpoint, ProducerEvent, ProducerState, SpoolAdoption, SpoolConfig,
    adopt_spool,
};
use sparrow_server::sparrow_capnp as wire;
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const DEADLINE: Duration = Duration::from_secs(60);
const EVENTS: usize = 3;

/// A `sparrowd-rpc-fixture` daemon, killed on drop.
struct Daemon(Child);

impl Daemon {
    /// Freeze the daemon: connections stay open and no request is answered.
    fn pause(&self) {
        signal(&self.0, rustix::process::Signal::STOP);
    }

    fn resume(&self) {
        signal(&self.0, rustix::process::Signal::CONT);
    }

    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn signal(daemon: &Child, signal: rustix::process::Signal) {
    let pid = rustix::process::Pid::from_child(daemon);
    rustix::process::kill_process(pid, signal).expect("signal the isolated daemon");
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.kill();
    }
}

async fn start_daemon(config: &Path, socket: &Path) -> Daemon {
    sparrow_test_support::ensure_archive_destination(config);
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
            .arg("--config")
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start the isolated daemon"),
    );
    let deadline = Instant::now() + DEADLINE;
    while tokio::net::UnixStream::connect(socket).await.is_err() {
        assert!(
            daemon.0.try_wait().expect("poll daemon").is_none(),
            "daemon exited before readiness"
        );
        assert!(Instant::now() < deadline, "daemon startup timed out");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    daemon
}

/// The number of records the daemon holds for `source`.
fn records(socket: &Path, source: &str) -> usize {
    let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .arg(socket)
        .args(["records", "--source", source])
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
