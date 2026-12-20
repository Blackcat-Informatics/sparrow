// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Producer-side classification of refused records against an isolated production daemon.

use super::daemon::start_daemon;
use sparrow_server::sparrow_capnp as wire;

/// INVARIANT: a producer whose records are refused gets a typed, retry-classified refusal for each
/// kind of refusal, and a valid record sent after them is still accepted. The three refusals are a
/// malformed record (an empty source, refused by the client before it is sent), an unauthorized one
/// (a source bound to an allow list the caller is not on) and an oversized one (one byte above the
/// inline request bound). A record above 16 MiB is accepted inline on an instance with a segment store.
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

            let oversized_bytes = vec![b'x'; sparrow_core::INLINE_REQUEST_BYTES + 1];
            let oversized = producer
                .ingest("oversized", "source", wire::Format::Opaque, &oversized_bytes)
                .await
                .unwrap_err();
            assert!(
                matches!(&oversized, sparrow_client::Error::Domain { code, retryable: false, .. } if code == "INVALID_ARGUMENT"),
                "oversized: {oversized:?}"
            );

            // A record above the 16 MiB bound of an instance without a segment store is one segment record here.
            let above_sixteen = vec![b'y'; sparrow_core::INLINE_ARTIFACT_BYTES + 1];
            producer
                .ingest("above-sixteen", "source", wire::Format::Opaque, &above_sixteen)
                .await
                .expect("a record above 16 MiB is accepted inline on a segment-store instance");

            // Valid input after the three refusals is accepted, so the refusals did not stop intake.
            producer
                .ingest("valid", "source", wire::Format::Log, b"valid\n")
                .await
                .expect("valid input after refusals is accepted");
        })
        .await;
}
