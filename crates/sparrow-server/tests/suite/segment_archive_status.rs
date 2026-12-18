// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! A segment-store daemon with an archive reports the segment archive worker's phase in
//! `status` once its first pass ends, and reports the failure of a refused pass.

use super::daemon::start_daemon;
use std::{
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

/// The daemon's `status` document, read through the fixture CLI.
fn status(socket: &Path) -> purrdf_lex::json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .arg(socket)
        .arg("status")
        .output()
        .expect("run the CLI");
    assert!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    purrdf_lex::json::read_slice(&output.stdout, purrdf_lex::json::Limits::default())
        .expect("the CLI prints JSON")
}

#[tokio::test]
async fn segment_archive_phase_is_reported_after_the_first_pass() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let socket = store.join("rpc.sock");
    let (config, _segments) =
        sparrow_test_support::write_segment_server_config(dir.path(), &store, &socket);
    // The archive lies beneath a regular file, so its mount check cannot read the directory and
    // every pass is refused: the first pass must publish a phase and that failure.
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, b"not a directory").unwrap();
    let archive = blocker.join("archive");
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.push_str(&format!("\n[archive]\ndir = {archive:?}\ncheck_secs = 1\n"));
    std::fs::write(&config, text).unwrap();
    let _daemon = start_daemon(&config, &socket).await;

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let worker = status(&socket)["archive_worker"].clone();
        if worker["phase"].as_str() != Some("not_configured") {
            assert_eq!(
                worker["failure"]["code"].as_str(),
                Some("SEGMENT_ARCHIVE_UNMOUNTED"),
                "a refused pass reports its failure: {worker}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the first archive pass never reached status"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
