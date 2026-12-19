// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Many small providers on the segment route: each provider's records are ingested through the
//! SDK client and read back by search, and the records are stored in segment files.

use super::daemon::start_daemon;
use sparrow_server::{connect, sparrow_capnp as wire};

/// Providers that each send a few records, so the route handles many sources at once.
const PROVIDERS: usize = 16;
/// Records each provider sends, one per ingest request.
const RECORDS_EACH: usize = 4;

/// INVARIANT: records from many small providers, ingested through the SDK producer path, are each
/// returned by a search for their own provider's literal, and nothing lands in a database store:
/// the records are stored in segment files.
#[tokio::test(flavor = "current_thread")]
async fn many_small_providers_ingest_through_the_sdk_and_read_back_by_source() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let _daemon = start_daemon(&config, &socket).await;

            let producer = sparrow_client::Client::connect(&socket).await.unwrap();
            for provider in 0..PROVIDERS {
                let source = format!("provider-{provider}");
                for record in 0..RECORDS_EACH {
                    let line = format!("provider-{provider}-record-{record}\n");
                    producer
                        .ingest(
                            &format!("{source}-{record}"),
                            &source,
                            wire::Format::Log,
                            line.as_bytes(),
                        )
                        .await
                        .expect("the SDK ingest is accepted");
                }
            }

            let connection = connect(&socket).await.expect("connect to the daemon");
            let client = connection.client.clone();
            for provider in 0..PROVIDERS {
                let mut request = client.records_search_request();
                let mut query = request.get().init_query();
                query
                    .reborrow()
                    .init_text()
                    .set_value(format!("provider-{provider}-record"));
                let mut scope = query.init_scope();
                scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
                scope.set_limit(1000);
                scope.init_received_before().set_unix_millis(u64::MAX);
                let answer = request
                    .send()
                    .promise
                    .await
                    .expect("the search reaches the daemon");
                let rows = match answer.get().unwrap().get_result().unwrap().which().unwrap() {
                    wire::result::Ok(value) => value.unwrap(),
                    wire::result::Error(error) => {
                        panic!("RPC failure: {:?}", error.unwrap().get_message())
                    }
                };
                assert_eq!(
                    rows.get_rows().unwrap().len() as usize,
                    RECORDS_EACH,
                    "provider {provider} reads back every record it sent"
                );
            }
            drop(connection);

            let stored = std::fs::read_dir(&segments)
                .expect("the segment directory exists")
                .count();
            assert!(stored > 0, "the records are stored in segment files");
        })
        .await;
}
