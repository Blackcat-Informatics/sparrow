// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A spool recovery that ends before the console starts still reaches the console.
//!
//! `Console::install` writes to the process's stderr and owns its global subscriber, so the test
//! runs itself once more as a child and reads the child's stderr.

use sparrow_client::{
    Console, Delivery, DeliveryConfig, Endpoint, EventKind, EventLevel, ProducerEvent, SpoolConfig,
};
use std::{path::Path, process::Command, time::Duration};

const CHILD: &str = "SPARROW_TEST_INSTALL_RECOVERY_DIR";

fn config(dir: &Path, spool: &str) -> DeliveryConfig {
    DeliveryConfig::lossless(
        Endpoint::Unix(dir.join("absent.sock")),
        "install-recovery",
        SpoolConfig::new(dir.join(spool)),
    )
}

async fn leave_backlog(config: DeliveryConfig) {
    let delivery = Delivery::start_async(config).await.unwrap();
    delivery.ready().await.unwrap();
    for _ in 0..2 {
        let event = ProducerEvent {
            sequence: 0,
            event_time: 1000,
            kind: EventKind::Log,
            level: EventLevel::Info,
            name: "backlog".into(),
            target: "app".into(),
            fields: vec![],
            context: vec![],
            span: None,
            follows_from: None,
        };
        delivery.send(event).await.unwrap();
    }
    delivery.close_local(Duration::from_secs(5)).await.unwrap();
}

/// INVARIANT: `Console::install` reports a recovery that ended before it, and draining another
/// spool reports none.
#[tokio::test]
async fn install_reports_a_recovery_that_ended_before_the_console_started() {
    if let Some(dir) = std::env::var_os(CHILD) {
        let dir = Path::new(&dir);
        let delivery = Delivery::start_async(config(dir, "own")).await.unwrap();
        delivery.ready().await.unwrap();
        let console = Console::install(Some(delivery)).unwrap();
        Delivery::drain_spool(
            Endpoint::Unix(dir.join("absent.sock")),
            dir.join("other"),
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();
        console.flush().await.unwrap();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    leave_backlog(config(dir.path(), "own")).await;
    leave_backlog(config(dir.path(), "other")).await;
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "--nocapture"])
        .arg("install_reports_a_recovery_that_ended_before_the_console_started")
        .env(CHILD, dir.path())
        .output()
        .unwrap();
    let stderr = String::from_utf8(child.stderr).unwrap();
    assert!(child.status.success(), "{stderr}");
    let reports: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("spool recovery"))
        .collect();
    assert_eq!(reports.len(), 1, "{stderr}");
    assert!(reports[0].contains("finished before the console started"));
    // The child's stderr is a pipe, so its lines carry the date: `YYYY-MM-DDTHH:MM:SSZ`.
    let (time, _) = reports[0].split_once("  ").unwrap();
    assert!(
        time.len() == 20 && time.as_bytes()[10] == b'T' && time.ends_with('Z'),
        "{stderr}"
    );
    assert!(stderr.contains("replayed_events=2"), "{stderr}");
}
