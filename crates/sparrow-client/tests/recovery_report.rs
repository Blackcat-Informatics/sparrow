// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A spool recovery failure reaches the console.
//!
//! This target holds one test and installs the process-global subscriber. Tracing caches, per
//! callsite, which subscribers want it, and that cache is shared by every thread of a process.
//! A callsite first reached by a thread that has no subscriber caches a refusal that a
//! subscriber created concurrently on another thread may not displace. Keeping the test alone in
//! its process leaves no other thread to reach the report callsite before the subscriber exists.

use sparrow_client::{
    Console, Delivery, DeliveryConfig, Emitted, Endpoint, EventKind, EventLevel, ProducerEvent,
    SpoolConfig,
};
use std::{io::Seek, io::Write, time::Duration};
use tracing_subscriber::prelude::*;

fn event() -> ProducerEvent {
    ProducerEvent {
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
    }
}

/// INVARIANT: a recovery failure is reported through the console: the line names the cause and
/// is issued before the producer reports `Failed`.
#[tokio::test]
async fn a_failed_recovery_is_reported_through_the_console() {
    let dir = tempfile::tempdir().unwrap();
    let spool = SpoolConfig::new(dir.path().join("spool"));
    let config = DeliveryConfig::lossless(
        Endpoint::Unix(dir.path().join("absent.sock")),
        "recovery-report",
        spool.clone(),
    );
    let delivery = Delivery::start_async(config.clone()).await.unwrap();
    delivery.ready().await.unwrap();
    for _ in 0..2 {
        assert!(matches!(
            delivery.send(event()).await.unwrap(),
            Emitted::Spooled(_)
        ));
    }
    delivery.close_local(Duration::from_secs(5)).await.unwrap();
    let mut damaged = std::fs::OpenOptions::new()
        .write(true)
        .open(spool.dir.join(format!("seg-{:020}", 0)))
        .unwrap();
    damaged.seek(std::io::SeekFrom::Start(12)).unwrap();
    damaged.write_all(&[0; 32]).unwrap();
    drop(damaged);

    let stderr = dir.path().join("stderr");
    let console = Console::with_writers(
        None,
        std::io::sink(),
        std::fs::File::create(&stderr).unwrap(),
        false,
    )
    .unwrap();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(console.layer()))
        .unwrap();

    let delivery = Delivery::start_async(config).await.unwrap();
    delivery.ready().await.unwrap_err();
    console.flush().await.unwrap();
    let reported = std::fs::read_to_string(stderr).unwrap();
    assert!(reported.contains("spool recovery failed"), "{reported:?}");
    assert!(
        reported.contains("corrupt spool frame checksum"),
        "{reported:?}"
    );
}
