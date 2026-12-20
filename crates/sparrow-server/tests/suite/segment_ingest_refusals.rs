// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Producer-side classification of refused records against an isolated production daemon.

use super::daemon::start_daemon;
use sparrow_server::sparrow_capnp as wire;

/// INVARIANT: a producer whose records are refused gets a typed, retry-classified refusal for each
/// kind of refusal, and a valid record sent after them is still accepted. The two refusals are a
/// malformed record (an empty source, refused by the client before it is sent) and an unauthorized
/// one (a source bound to an allow list the caller is not on). The size bounds of the inline route
/// are checked in-process, without a socket, by the storage suite.
#[tokio::test(flavor = "current_thread")]
async fn refused_records_are_classified_and_valid_input_still_lands() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("store");
            let socket = data.join("rpc.sock");
            let (config, _segments) =
                sparrow_test_support::write_segment_server_config(dir.path(), &data, &socket);
            let mut text = std::fs::read_to_string(&config).unwrap();
            text.push_str(
                "\n[[source_bindings]]\nsource = \"locked.\"\nprefix = true\nallow = [{ class = \"chap\" }]\n",
            );
            std::fs::write(&config, text).unwrap();
            let _daemon = start_daemon(&config, &socket).await;
            let producer = sparrow_client::Client::connect(&socket).await.unwrap();

            let malformed = producer
                .ingest("malformed", "", wire::Format::Log, b"line\n")
                .await
                .unwrap_err();
            assert!(
                matches!(&malformed, sparrow_client::Error::InvalidArgument(_)),
                "malformed: {malformed:?}"
            );

            let unauthorized = producer
                .ingest("unauthorized", "locked.source", wire::Format::Log, b"line\n")
                .await
                .unwrap_err();
            assert!(
                matches!(&unauthorized, sparrow_client::Error::Domain { code, retryable: false, .. } if code == "PERMISSION_DENIED"),
                "unauthorized: {unauthorized:?}"
            );

            // Valid input after the three refusals is accepted, so the refusals did not stop intake.
            producer
                .ingest("valid", "source", wire::Format::Log, b"valid\n")
                .await
                .expect("valid input after refusals is accepted");
        })
        .await;
}
