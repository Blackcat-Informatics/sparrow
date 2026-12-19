// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Scratch proof of the segment route: a daemon whose intake appends to a segment store takes a
//! JSON Lines export over RPC, returns its records through a search, and its sealed segment then
//! passes through the archive worker's pass into a stand-in archive directory.
//!
//! Ignored: a run on scratch paths, not a suite gate. Run with
//! `SPARROW_PROOF_ROOT=<empty directory>`, `SPARROW_PROOF_INPUT=<JSON Lines file>` and
//! `SPARROW_PROOF_ARCHIVE=<archive directory on a mounted network share>`. The archive
//! directory must pass the archive's mount check. It asserts outcomes only; it measures no time.

use std::{path::PathBuf, sync::Arc};

use sparrow_core::{SegmentStore, StoreConfig, SystemClock};
use sparrow_server::{archive::ArchiveStatus, connect, segment_archive, sparrow_capnp as wire};

use super::daemon::start_daemon;

/// Lines per ingest request, the batch size the segment route is measured with.
const BATCH_LINES: usize = 128;
/// The literal the search asks for; the expected count is computed from the input, not read back.
const LITERAL: &str = "systemd";

#[tokio::test(flavor = "current_thread")]
#[ignore = "scratch proof run: set SPARROW_PROOF_ROOT, SPARROW_PROOF_INPUT and SPARROW_PROOF_ARCHIVE"]
async fn the_segment_route_accepts_searches_and_archives_one_scratch_export() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let root = PathBuf::from(std::env::var("SPARROW_PROOF_ROOT").expect("SPARROW_PROOF_ROOT"));
            let input = std::fs::read(std::env::var("SPARROW_PROOF_INPUT").expect("SPARROW_PROOF_INPUT"))
                .expect("the input file");
            let lines: Vec<&[u8]> = input
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .collect();
            let expected = lines
                .iter()
                .filter(|line| line.windows(LITERAL.len()).any(|window| window == LITERAL.as_bytes()))
                .count();
            assert!(expected > 0, "the input holds the literal");

            let store = root.join("store");
            let socket = store.join("rpc.sock");
            // The archive is the authorized directory on the share; the mount check decides
            // whether it is accepted.
            let archive = PathBuf::from(
                std::env::var("SPARROW_PROOF_ARCHIVE").expect("SPARROW_PROOF_ARCHIVE"),
            );
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(&root, &store, &socket);

            // Accept and search through the daemon's own intake and query handlers.
            let daemon = start_daemon(&config, &socket).await;
            let connection = connect(&socket).await.expect("connect to the scratch daemon");
            let client = connection.client.clone();
            for (batch, chunk) in lines.chunks(BATCH_LINES).enumerate() {
                let mut bytes = Vec::new();
                for line in chunk {
                    bytes.extend_from_slice(line);
                    bytes.push(b'\n');
                }
                let mut request = client.ingest_request();
                let mut input = request.get().init_request();
                input.set_request_id(format!("proof-{batch}"));
                input.set_source("proof");
                input.set_format(wire::Format::Log);
                input.set_bytes(&bytes);
                let response = request.send().promise.await.expect("the ingest reaches the daemon");
                match response.get().unwrap().get_result().unwrap().which().unwrap() {
                    wire::result::Ok(_) => {}
                    wire::result::Error(error) => {
                        panic!("RPC failure: {:?}", error.unwrap().get_message())
                    }
                }
            }
            let mut request = client.records_search_request();
            let mut query = request.get().init_query();
            query.reborrow().init_text().set_value(LITERAL);
            let mut scope = query.init_scope();
            scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
            // The daemon accepts a limit of 1 to 1000; the expected count must fit under it.
            assert!(expected <= 1000, "the expected hits fit the search limit");
            scope.set_limit(1000);
            scope.init_received_before().set_unix_millis(u64::MAX);
            let answer = request.send().promise.await.expect("the search reaches the daemon");
            let results = match answer.get().unwrap().get_result().unwrap().which().unwrap() {
                wire::result::Ok(value) => value.unwrap(),
                wire::result::Error(error) => {
                    panic!("RPC failure: {:?}", error.unwrap().get_message())
                }
            };
            assert_eq!(
                results.get_rows().unwrap().len() as usize,
                expected,
                "the search returns every record that holds the literal"
            );
            drop(connection);
            drop(daemon);

            // Seal the segment through the store's graceful close, then archive the sealed
            // segment through the same pass the worker runs each cycle.
            let sealing = SegmentStore::open(
                &segments,
                StoreConfig::default(),
                Arc::new(SystemClock),
            )
            .expect("reopen the scratch segment store");
            sealing.shutdown().expect("the store closes its open segment");

            let reopened = SegmentStore::open(&segments, StoreConfig::default(), Arc::new(SystemClock))
                .expect("reopen the sealed segment store");
            let status = ArchiveStatus::new();
            segment_archive::pass(&reopened, &archive, "scratch-proof", &status);

            let archived: Vec<PathBuf> = std::fs::read_dir(archive.join("segments").join("scratch-proof"))
                .expect("the archive holds the store's directory")
                .map(|entry| entry.expect("an archive entry").path())
                .collect();
            assert!(!archived.is_empty(), "the sealed segment is archived");
            let archived_bytes: u64 = archived
                .iter()
                .map(|path| std::fs::metadata(path).expect("an archived file").len())
                .sum();
            // Read the moved segment back from the share through the segment reader.
            let moved = archived.first().expect("one archived segment").clone();
            let sequence: u64 = moved
                .file_stem()
                .and_then(|name| name.to_str())
                .and_then(|name| name.parse().ok())
                .expect("a segment file named by its sequence");
            let bytes = std::fs::read(&moved).expect("the moved segment reads");
            let read = sparrow_core::read_segment(
                &bytes,
                sparrow_core::SegmentSequence::new(sequence),
            )
            .expect("the moved segment reads as a segment");
            let moved_hits = read
                .pages
                .iter()
                .flat_map(|page| page.records())
                .filter(|record| record.windows(LITERAL.len()).any(|window| window == LITERAL.as_bytes()))
                .count();
            assert_eq!(moved_hits, expected, "the moved segment holds every matching record");
            println!(
                "proof records={} hits={expected} archived_files={} archived_bytes={archived_bytes} moved_hits={moved_hits} bytes_per_event={:.1}",
                lines.len(),
                archived.len(),
                archived_bytes as f64 / lines.len() as f64,
            );
        })
        .await;
}
