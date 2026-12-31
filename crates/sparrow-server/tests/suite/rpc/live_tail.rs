// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The live tail over a real daemon: a follow's filter, its in-band gap and its status.

use super::{
    HANG_GUARD, Mcp, ProcessStart, cli, configure_query_socket, endpoint_args, rpc_error_code,
    rpc_ok, start, wire, write_server_config,
};
use purrdf_lex::json::{Object, Value};
use std::rc::Rc;
use tokio::{
    sync::{Semaphore, mpsc},
    task::LocalSet,
};

/// What the callback was handed, in the order it was handed.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Batch(Vec<(u64, String, Vec<u8>)>),
    Gap { dropped: u64, total: u64 },
    Replayed,
    Ended(String),
}

/// A callback that reports each delivery, then waits for a permit before returning, so a
/// test decides when the callback is busy.
struct Collector {
    seen: mpsc::UnboundedSender<Seen>,
    hold: Rc<Semaphore>,
}

impl wire::tail_callback::Server for Collector {
    async fn deliver(
        self: Rc<Self>,
        params: wire::tail_callback::DeliverParams,
        _: wire::tail_callback::DeliverResults,
    ) -> capnp::Result<()> {
        let seen = match params.get()?.get_delivery()?.which()? {
            wire::tail_delivery::Batch(batch) => Seen::Batch(
                batch?
                    .get_records()?
                    .iter()
                    .map(|record| {
                        Ok((
                            record.get_ordinal(),
                            record.get_source()?.to_str()?.to_owned(),
                            record.get_bytes()?.to_vec(),
                        ))
                    })
                    .collect::<capnp::Result<_>>()?,
            ),
            wire::tail_delivery::Gap(gap) => {
                let gap = gap?;
                Seen::Gap {
                    dropped: gap.get_dropped(),
                    total: gap.get_total_dropped(),
                }
            }
            wire::tail_delivery::Replayed(()) => Seen::Replayed,
            wire::tail_delivery::Ended(failure) => {
                Seen::Ended(failure?.get_message()?.to_str()?.to_owned())
            }
        };
        let _ = self.seen.send(seen);
        self.hold
            .acquire()
            .await
            .expect("the gate stays open")
            .forget();
        Ok(())
    }
}

struct Scratch {
    _dir: tempfile::TempDir,
    /// The archive directory, on a filesystem other than the root's: the daemon refuses one on
    /// the root device, which is where a runner's temporary directory can be.
    _archive: tempfile::TempDir,
    daemon: super::Daemon,
    connection: sparrow_server::Connection,
    config: std::path::PathBuf,
    socket: std::path::PathBuf,
    query_socket: std::path::PathBuf,
    store_id: String,
}

async fn scratch() -> Scratch {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let segments = dir.path().join("segments");
    std::fs::create_dir(&segments).unwrap();
    let config = write_server_config(dir.path(), &data, &socket);
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.push_str(&format!(
        "instance_role = \"scratch\"\nsegment_store_path = \"{}\"\n",
        segments.display()
    ));
    std::fs::write(&config, text).unwrap();
    let archive = sparrow_test_support::add_mounted_archive(&config);
    let query_socket = configure_query_socket(dir.path(), &config);
    let daemon = start(&config, &socket).await;
    let connection = sparrow_server::connect(&socket).await.unwrap();
    let response = connection
        .client
        .status_request()
        .send()
        .promise
        .await
        .unwrap();
    let store_id = rpc_ok(response.get().unwrap().get_result().unwrap())
        .get_store_id()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    // A replay over a segment roll needs an archive that can be listed.
    std::fs::create_dir_all(archive.path().join("segments").join(&store_id)).unwrap();
    Scratch {
        _dir: dir,
        _archive: archive,
        daemon,
        connection,
        config,
        socket,
        query_socket,
        store_id,
    }
}

impl Scratch {
    async fn ingest(&self, id: &str, source: &str, bytes: &[u8]) {
        let mut request = self.connection.client.ingest_request();
        let mut input = request.get().init_request();
        input.set_request_id(id);
        input.set_source(source);
        input.set_format(wire::Format::Log);
        input.set_bytes(bytes);
        let response = request.send().promise.await.unwrap();
        rpc_ok(response.get().unwrap().get_result().unwrap());
    }

    /// Stop the daemon and start it again over the same store. The records accepted next open a
    /// new segment.
    async fn restart(self) -> Self {
        let Self {
            _dir,
            _archive,
            daemon,
            connection,
            config,
            socket,
            query_socket,
            store_id,
        } = self;
        drop(connection);
        drop(daemon);
        let daemon = start(&config, &socket).await;
        let connection = sparrow_server::connect(&socket).await.unwrap();
        Self {
            _dir,
            _archive,
            daemon,
            connection,
            config,
            socket,
            query_socket,
            store_id,
        }
    }

    /// The identity that a search reports for the one record that holds `text`.
    fn found(&self, text: &str) -> String {
        let found = cli(&self.socket, &["records", "--text", text]);
        let rows = found["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "{found:?}");
        rows[0]["record_id"].as_str().unwrap().to_owned()
    }

    /// Start a follow and return once the server has subscribed.
    async fn follow(
        &self,
        capacity: u32,
        filter: impl FnOnce(wire::tail_filter::Builder<'_>),
        hold: &Rc<Semaphore>,
    ) -> (wire::tail_follow::Client, mpsc::UnboundedReceiver<Seen>) {
        self.resume(None, capacity, filter, hold)
            .await
            .expect("the follow starts")
    }

    /// As [`Scratch::follow`], from the record `after` on when it is given. A refusal is its code.
    async fn resume(
        &self,
        after: Option<&str>,
        capacity: u32,
        filter: impl FnOnce(wire::tail_filter::Builder<'_>),
        hold: &Rc<Semaphore>,
    ) -> Result<(wire::tail_follow::Client, mpsc::UnboundedReceiver<Seen>), String> {
        let (seen, deliveries) = mpsc::unbounded_channel();
        let mut request = self.connection.client.tail_follow_request();
        {
            let mut query = request.get().init_query();
            query.set_store_id(&self.store_id);
            query.set_capacity(capacity);
            if let Some(after) = after {
                query.reborrow().init_after().set_value(after);
            }
            filter(query.init_filter());
        }
        request.get().set_callback(capnp_rpc::new_client(Collector {
            seen,
            hold: Rc::clone(hold),
        }));
        let response = request.send().promise.await.unwrap();
        let result = response.get().unwrap().get_result().unwrap();
        let wire::result::Ok(started) = result.which().unwrap() else {
            return Err(rpc_error_code(result));
        };
        let started = started.unwrap();
        let confirmed = match started.get_resumed_after().unwrap().which().unwrap() {
            wire::optional_text::Absent(()) => None,
            wire::optional_text::Value(value) => Some(value.unwrap().to_str().unwrap()),
        };
        assert_eq!(confirmed, after);
        Ok((started.get_follow().unwrap(), deliveries))
    }

    /// Wait until no follow is left in `status`.
    async fn no_follow_left(&self) {
        let released = async {
            while self.follow_status().await.0 != 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(HANG_GUARD, released)
            .await
            .expect("the ended follow leaves the count within the hang guard");
    }

    async fn follow_status(&self) -> (u32, u64) {
        let response = self
            .connection
            .client
            .status_request()
            .send()
            .promise
            .await
            .unwrap();
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        let tail = status.get_tail_follow().unwrap();
        (tail.get_active(), tail.get_dropped_records())
    }
}

async fn next(deliveries: &mut mpsc::UnboundedReceiver<Seen>) -> Seen {
    tokio::time::timeout(HANG_GUARD, deliveries.recv())
        .await
        .expect("the follow delivers within the hang guard")
        .expect("the follow is still open")
}

/// INVARIANT: a follow delivers a record that matches its filter and never one that does
/// not. The filter is the conjunction of its members: a record from another source, and a
/// record from the followed source without the term, are both withheld, so the first
/// delivery holds only the record that passes both.
#[tokio::test(flavor = "current_thread")]
async fn a_follow_delivers_the_records_its_filter_matches_and_no_others() {
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            let open = Rc::new(Semaphore::new(1 << 16));
            let (_follow, mut deliveries) = daemon
                .follow(
                    0,
                    |mut filter| {
                        filter.reborrow().init_source().set_value("wanted");
                        filter.init_text().set_value("needle");
                    },
                    &open,
                )
                .await;
            daemon.ingest("other-source", "other", b"needle\n").await;
            daemon.ingest("no-term", "wanted", b"hay\n").await;
            daemon.ingest("match", "wanted", b"a needle here\n").await;
            assert_eq!(
                next(&mut deliveries).await,
                Seen::Batch(vec![(2, "wanted".into(), b"a needle here\n".to_vec())])
            );
            assert_eq!(daemon.follow_status().await, (1, 0));
        })
        .await;
}

/// INVARIANT: the query socket holds at most 16 follows open over all its connections and refuses
/// the next one, which the private socket still serves; a follow that ends frees its place.
#[tokio::test(flavor = "current_thread")]
async fn the_query_socket_limits_open_follows_and_the_private_socket_does_not() {
    async fn open(
        daemon: &Scratch,
        connection: &sparrow_server::Connection,
    ) -> Result<wire::tail_follow::Client, String> {
        let mut request = connection.client.tail_follow_request();
        request.get().init_query().set_store_id(&daemon.store_id);
        request.get().set_callback(capnp_rpc::new_client(Collector {
            seen: mpsc::unbounded_channel().0,
            hold: Rc::new(Semaphore::new(0)),
        }));
        let response = request.send().promise.await.unwrap();
        let result = response.get().unwrap().get_result().unwrap();
        match result.which().unwrap() {
            wire::result::Ok(started) => Ok(started.unwrap().get_follow().unwrap()),
            wire::result::Error(_) => Err(rpc_error_code(result)),
        }
    }
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            let first = sparrow_server::connect(&daemon.query_socket).await.unwrap();
            let second = sparrow_server::connect(&daemon.query_socket).await.unwrap();
            let mut follows = Vec::new();
            for connection in [&first, &second].into_iter().cycle().take(16) {
                follows.push(open(&daemon, connection).await.unwrap());
            }
            for connection in [&first, &second] {
                let refused = open(&daemon, connection).await.err();
                assert_eq!(refused.as_deref(), Some("RESOURCE_LIMIT"));
            }
            let _private = open(&daemon, &daemon.connection).await.unwrap();

            drop(follows.pop());
            tokio::time::timeout(HANG_GUARD, async {
                while open(&daemon, &second).await.is_err() {}
            })
            .await
            .expect("an ended follow frees its place");
        })
        .await;
}

/// INVARIANT: a follow whose callback is busy loses records to its bound and is told in-band,
/// ahead of the records that follow the loss, and `status` reports the cumulative count; the
/// busy callback does not hold up intake.
///
/// The callback holds the first delivery. The follow's room is two records, so an acceptance
/// of five drops all five. That acceptance returns while the callback is still busy.
#[tokio::test(flavor = "current_thread")]
async fn a_follow_that_falls_behind_is_told_in_band_and_status_counts_the_loss() {
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            let hold = Rc::new(Semaphore::new(0));
            let (_follow, mut deliveries) = daemon.follow(2, |_| {}, &hold).await;
            daemon.ingest("first", "app", b"x\n").await;
            assert_eq!(
                next(&mut deliveries).await,
                Seen::Batch(vec![(0, "app".into(), b"x\n".to_vec())])
            );

            // The callback is busy with the first delivery and the room is empty.
            daemon.ingest("burst", "app", b"a\nb\nc\nd\ne\n").await;

            hold.add_permits(1 << 16);
            assert_eq!(
                next(&mut deliveries).await,
                Seen::Gap {
                    dropped: 5,
                    total: 5
                }
            );
            assert_eq!(daemon.follow_status().await, (1, 5));
            daemon.ingest("after", "app", b"y\n").await;
            assert_eq!(
                next(&mut deliveries).await,
                Seen::Batch(vec![(6, "app".into(), b"y\n".to_vec())])
            );
        })
        .await;
}

/// INVARIANT: ending a follow whose callback is stalled releases it: the callback task, the
/// forwarder and the follow's place in `status`, which returns to no follows, without the
/// callback ever returning.
///
/// Five single-record acceptances leave the callback holding the first delivery, one delivery
/// in the hand-off channel and the forwarder parked behind it, so the follow is in the state
/// that releasing the subscription alone would not end.
#[tokio::test(flavor = "current_thread")]
async fn ending_a_follow_with_a_stalled_callback_releases_it() {
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            let hold = Rc::new(Semaphore::new(0));
            let (follow, mut deliveries) = daemon.follow(0, |_| {}, &hold).await;
            for (index, line) in [b"a\n", b"b\n", b"c\n", b"d\n", b"e\n"]
                .into_iter()
                .enumerate()
            {
                daemon
                    .ingest(&format!("stalled-{index}"), "app", line)
                    .await;
            }
            assert!(matches!(next(&mut deliveries).await, Seen::Batch(_)));
            assert_eq!(daemon.follow_status().await.0, 1);

            follow.end_request().send().promise.await.unwrap();
            daemon.no_follow_left().await;
        })
        .await;
}

/// INVARIANT: the records a stalled follow loses reach `status` as the store drops them, not
/// when the follow takes its gap, and stay in the total after the follow ends without ever
/// taking it.
///
/// The callback holds the first batch and the follow's room is two records, so a burst of
/// five is dropped while the forwarder cannot take the gap. The count is at least five: more
/// when the forwarder had not yet taken a held flush, which only adds to what was dropped.
#[tokio::test(flavor = "current_thread")]
async fn a_stalled_follows_losses_reach_status_before_and_after_it_ends() {
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            let hold = Rc::new(Semaphore::new(0));
            let (follow, mut deliveries) = daemon.follow(2, |_| {}, &hold).await;
            for (index, line) in [b"a\n", b"b\n", b"c\n"].into_iter().enumerate() {
                daemon.ingest(&format!("held-{index}"), "app", line).await;
            }
            // A held flush the forwarder had not taken before the next one landed is dropped and
            // reported as a gap ahead of the batch; the batch then carries what remained. The
            // callback returns from such a gap, so the delivery it holds is the batch.
            let mut gapped = 0;
            loop {
                match next(&mut deliveries).await {
                    Seen::Gap { dropped, .. } => {
                        gapped += dropped;
                        hold.add_permits(1);
                    }
                    Seen::Batch(_) => break,
                    other => panic!("the follow ended before a batch: {other:?}"),
                }
            }
            assert!(
                gapped <= 2,
                "at most the two held flushes outside the room: {gapped}"
            );
            daemon.ingest("burst", "app", b"1\n2\n3\n4\n5\n").await;
            let (_, stalled) = daemon.follow_status().await;
            assert!(
                stalled >= 5,
                "status is current during the stall: {stalled}"
            );

            follow.end_request().send().promise.await.unwrap();
            daemon.no_follow_left().await;
            assert!(daemon.follow_status().await.1 >= stalled);
        })
        .await;
}

/// The records of a batch, by their text.
fn texts(seen: Seen) -> Vec<String> {
    match seen {
        Seen::Batch(records) => records
            .into_iter()
            .map(|(_, _, bytes)| String::from_utf8(bytes).unwrap())
            .collect(),
        other => panic!("a batch was expected: {other:?}"),
    }
}

/// INVARIANT: a follow resumed after the record a search reported delivers every matching record
/// held after it and then the live ones, each once and in store order: across a segment roll and a
/// daemon restart, and with records accepted while the callback holds the replay. The same original
/// position gives the same records again after the handoff, and a resumed follow ends while its
/// replay is stalled.
#[tokio::test(flavor = "current_thread")]
async fn a_resumed_follow_delivers_the_held_records_and_then_the_live_ones_once() {
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            daemon.ingest("a", "app", b"zero\none\ntwo\n").await;
            daemon.ingest("b", "other", b"excluded\n").await;
            let cursor = daemon.found("one");
            let daemon = daemon.restart().await;
            daemon.ingest("c", "app", b"three\n").await;

            let app = |filter: wire::tail_filter::Builder<'_>| {
                filter.init_source().set_value("app");
            };
            let hold = Rc::new(Semaphore::new(0));
            let (follow, mut deliveries) =
                daemon.resume(Some(&cursor), 0, app, &hold).await.unwrap();
            assert_eq!(texts(next(&mut deliveries).await), ["two\n"]);
            // The replay is held at its first batch, with the next segment still to deliver.
            daemon.ingest("d", "app", b"four\n").await;
            daemon.ingest("e", "other", b"excluded\n").await;
            hold.add_permits(1 << 16);
            assert_eq!(texts(next(&mut deliveries).await), ["three\n"]);
            assert_eq!(next(&mut deliveries).await, Seen::Replayed);
            assert_eq!(texts(next(&mut deliveries).await), ["four\n"]);
            follow.end_request().send().promise.await.unwrap();
            daemon.no_follow_left().await;

            let stalled = Rc::new(Semaphore::new(0));
            let (follow, mut deliveries) = daemon
                .resume(Some(&cursor), 0, app, &stalled)
                .await
                .unwrap();
            assert_eq!(texts(next(&mut deliveries).await), ["two\n"]);
            follow.end_request().send().promise.await.unwrap();
            daemon.no_follow_left().await;

            let (_follow, mut deliveries) =
                daemon.resume(Some(&cursor), 0, app, &hold).await.unwrap();
            assert_eq!(texts(next(&mut deliveries).await), ["two\n"]);
            assert_eq!(texts(next(&mut deliveries).await), ["three\n", "four\n"]);
            assert_eq!(next(&mut deliveries).await, Seen::Replayed);
            daemon.ingest("f", "app", b"five\n").await;
            assert_eq!(texts(next(&mut deliveries).await), ["five\n"]);
        })
        .await;
}

/// INVARIANT: a position that is not a held record of this store is refused with a typed error, so
/// no follow starts at the live edge in its place.
#[tokio::test(flavor = "current_thread")]
async fn a_position_that_is_not_held_is_refused() {
    LocalSet::new()
        .run_until(async {
            let mut daemon = scratch().await;
            daemon.ingest("a", "app", b"one\n").await;
            let held = daemon.found("one");
            let past_the_segment = format!("{}7", held.strip_suffix('0').unwrap());
            let open = Rc::new(Semaphore::new(1 << 16));
            for (position, code) in [
                (past_the_segment.as_str(), "NOT_FOUND"),
                ("segment:00000000000000000007:0", "NOT_FOUND"),
                ("record:0123", "INVALID_ARGUMENT"),
                ("", "INVALID_ARGUMENT"),
            ] {
                let refused = daemon.resume(Some(position), 0, |_| {}, &open).await;
                assert_eq!(refused.err().as_deref(), Some(code), "{position}");
            }
            daemon.store_id = "store:another".into();
            let refused = daemon.resume(Some(&held), 0, |_| {}, &open).await;
            assert_eq!(refused.err().as_deref(), Some("STORE_MISMATCH"));
            assert_eq!(daemon.follow_status().await, (0, 0));
        })
        .await;
}

/// INVARIANT: a resumed follow that stalls is told of its loss in-band, and a follow resumed after
/// the last record before that gap reads the lost records again, because the store holds them.
#[tokio::test(flavor = "current_thread")]
async fn records_lost_to_a_stall_are_read_again_from_before_the_gap() {
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            daemon.ingest("a", "app", b"one\ntwo\n").await;
            let hold = Rc::new(Semaphore::new(0));
            let (_follow, mut deliveries) = daemon
                .resume(Some(&daemon.found("one")), 2, |_| {}, &hold)
                .await
                .unwrap();
            assert_eq!(texts(next(&mut deliveries).await), ["two\n"]);
            daemon.ingest("burst", "app", b"a\nb\nc\nd\ne\n").await;
            hold.add_permits(1 << 16);
            assert_eq!(next(&mut deliveries).await, Seen::Replayed);
            assert_eq!(
                next(&mut deliveries).await,
                Seen::Gap {
                    dropped: 5,
                    total: 5
                }
            );

            let (_follow, mut deliveries) = daemon
                .resume(Some(&daemon.found("two")), 2, |_| {}, &hold)
                .await
                .unwrap();
            assert_eq!(
                texts(next(&mut deliveries).await),
                ["a\n", "b\n", "c\n", "d\n", "e\n"]
            );
            assert_eq!(next(&mut deliveries).await, Seen::Replayed);
        })
        .await;
}

/// INVARIANT: the CLI and MCP resume after the identity a search reports. The CLI streams the held
/// record, the end of the replay and the live record. MCP returns bounded windows, each of which
/// goes on after the last record of the one before, and refuses a position that is not held.
#[tokio::test(flavor = "current_thread")]
async fn the_cli_streams_and_mcp_pages_a_resumed_tail() {
    use tokio::io::AsyncBufReadExt;
    LocalSet::new()
        .run_until(async {
            let daemon = scratch().await;
            daemon.ingest("a", "app", b"one\ntwo\n").await;
            daemon.ingest("b", "other", b"excluded\n").await;
            let (one, two) = (daemon.found("one"), daemon.found("two"));

            let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
                .args(endpoint_args(&daemon.socket))
                .args(["tail", &daemon.store_id, "--after", &one, "--source", "app"])
                .stdout(std::process::Stdio::piped())
                .kill_on_drop(true)
                .admitted_spawn()
                .unwrap();
            let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
            let mut line = async || {
                let line = tokio::time::timeout(HANG_GUARD, lines.next_line())
                    .await
                    .expect("the tail writes within the hang guard")
                    .unwrap()
                    .expect("the tail is running");
                purrdf_lex::json::read_slice(line.as_bytes(), purrdf_lex::json::Limits::default())
                    .unwrap()
            };
            let held = line().await;
            assert_eq!(held["record"]["record_id"].as_str(), Some(two.as_str()));
            assert_eq!(held["record"]["data"].as_str(), Some("two\n"));
            assert_eq!(line().await["replayed"].as_bool(), Some(true));
            daemon.ingest("c", "app", b"three\n").await;
            let three = daemon.found("three");
            let live = line().await;
            assert_eq!(live["record"]["record_id"].as_str(), Some(three.as_str()));
            drop(child);

            let mut mcp = Mcp::start(&daemon.socket);
            mcp.initialize(1).await;
            let window = |after: &str| -> Value {
                Object::new()
                    .with("store_id", daemon.store_id.as_str())
                    .with("source", "app")
                    .with("after", after)
                    .with("limit", 1_u64)
                    .into()
            };
            let mut after = one;
            for (id, expected) in [(2, &two), (3, &three)] {
                let result = mcp.tool(id, "records_tail", window(&after)).await;
                assert_eq!(result["isError"].as_bool(), Some(false), "{result:?}");
                let content = &result["structuredContent"];
                assert_eq!(content["resumed_after"].as_str(), Some(after.as_str()));
                assert_eq!(content["stop_reason"].as_str(), Some("limit"));
                assert_eq!(content["rows"].as_array().unwrap().len(), 1);
                assert_eq!(
                    content["rows"][0]["record_id"].as_str(),
                    Some(expected.as_str())
                );
                after = content["next_after"].as_str().unwrap().to_owned();
                assert_eq!(&after, expected);
            }
            let refused = mcp
                .tool(4, "records_tail", window("segment:00000000000000000007:0"))
                .await;
            assert_eq!(refused["isError"].as_bool(), Some(true));
            assert_eq!(
                refused["structuredContent"]["error"]["code"].as_str(),
                Some("NOT_FOUND")
            );
            mcp.close(true).await;
        })
        .await;
}
