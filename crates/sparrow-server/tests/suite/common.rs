// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Helpers shared by the `rpc_*` integration test targets. Each target uses a subset of them.

#[allow(unused_imports)]
pub(crate) use sparrow_server::{connect, sparrow_capnp as wire};
#[allow(unused_imports)]
pub(crate) use sparrow_test_support::clock::wall_millis;
#[allow(unused_imports)]
pub(crate) use sparrow_test_support::crash::PROCESS_START;
#[allow(unused_imports)]
pub(crate) use sparrow_test_support::write_server_config;
#[allow(unused_imports)]
pub(crate) use std::{
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
pub(crate) type TcpReservation = (std::net::TcpListener, std::sync::MutexGuard<'static, ()>);
#[path = "rpc/tcp_port.rs"]
pub(crate) mod tcp_port;

pub(crate) trait ProcessStart {
    type Child;
    fn native_spawn(&mut self) -> std::io::Result<Self::Child>;
    fn admitted_spawn(&mut self) -> std::io::Result<Self::Child> {
        let _guard = PROCESS_START.lock().unwrap();
        self.native_spawn()
    }
}

impl ProcessStart for Command {
    type Child = Child;
    fn native_spawn(&mut self) -> std::io::Result<Self::Child> {
        self.spawn()
    }
}

impl ProcessStart for tokio::process::Command {
    type Child = tokio::process::Child;
    fn native_spawn(&mut self) -> std::io::Result<Self::Child> {
        self.spawn()
    }
}

pub(crate) trait ProcessOutput {
    fn admitted_output(&mut self) -> std::io::Result<std::process::Output>;
}

/// The longest a test waits for a child it runs to completion. A child that does not end (a
/// daemon that waits on a start condition nothing clears) fails its test here, with the child
/// killed, instead of holding the process-start lock and every other test behind it.
pub(crate) const CHILD_DEADLINE: Duration = Duration::from_secs(180);

impl ProcessOutput for Command {
    fn admitted_output(&mut self) -> std::io::Result<std::process::Output> {
        let child = {
            let _guard = PROCESS_START.lock().unwrap();
            self.stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .stdin(Stdio::null())
                .spawn()?
        };
        let pid = rustix::process::Pid::from_raw(child.id() as i32).unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = sender.send(child.wait_with_output());
        });
        match receiver.recv_timeout(CHILD_DEADLINE) {
            Ok(output) => output,
            Err(_) => {
                let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
                panic!(
                    "a child process did not end within {} s and was killed",
                    CHILD_DEADLINE.as_secs()
                );
            }
        }
    }
}

/// A daemon started with its journal lines piped, for tests of a start that waits: the test
/// reads what it waits for, then clears the condition or interrupts it. Every read is bounded.
pub(crate) struct Watched {
    pub(crate) child: tokio::process::Child,
    pub(crate) stderr: tokio::io::BufReader<tokio::process::ChildStderr>,
}

impl Watched {
    pub(crate) fn spawn(config: &Path, notify: Option<&Path>) -> Self {
        sparrow_test_support::ensure_archive_destination(config);
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"));
        command
            .arg("--config")
            .arg(config)
            .kill_on_drop(true)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(path) = notify {
            command.env("NOTIFY_SOCKET", path);
        }
        let mut child = command.admitted_spawn().unwrap();
        let stderr = tokio::io::BufReader::new(child.stderr.take().unwrap());
        Self { child, stderr }
    }

    /// Read journal lines until one contains `needle`; return the lines read. Fails the test if
    /// the daemon ends first, or at [`HANG_GUARD`].
    pub(crate) async fn until(&mut self, needle: &str) -> String {
        use tokio::io::AsyncBufReadExt;
        let mut seen = String::new();
        // One deadline for all lines: a waiting daemon writes a reminder every minute.
        let deadline = tokio::time::Instant::now() + HANG_GUARD;
        loop {
            let mut line = String::new();
            let length = tokio::time::timeout_at(deadline, self.stderr.read_line(&mut line))
                .await
                .unwrap_or_else(|_| {
                    panic!("no journal line with {needle:?} within {HANG_GUARD:?}: {seen}")
                })
                .unwrap();
            assert!(length > 0, "the daemon ended without {needle:?}: {seen}");
            seen.push_str(&line);
            if line.contains(needle) {
                return seen;
            }
        }
    }

    pub(crate) fn interrupt(&self) {
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(self.child.id().unwrap() as i32).unwrap(),
            rustix::process::Signal::INT,
        )
        .unwrap();
    }

    /// The exit status and the journal lines that remain.
    pub(crate) async fn exit(&mut self) -> (std::process::ExitStatus, String) {
        use tokio::io::AsyncReadExt;
        let status = tokio::time::timeout(HANG_GUARD, self.child.wait())
            .await
            .expect("the daemon did not end")
            .unwrap();
        let mut rest = String::new();
        self.stderr.read_to_string(&mut rest).await.unwrap();
        (status, rest)
    }
}

/// The exit status of a refused start: no wait clears it and the unit does not restart it.
pub(crate) const REFUSED: i32 = sparrow_server::start_wait::REFUSED_EXIT_STATUS as i32;

pub(crate) struct Daemon(pub(crate) Child);

/// Secret files written by `configure_tcp_listener`, keyed by `tcp://` endpoint.
pub(crate) static TCP_SECRETS: std::sync::Mutex<
    std::collections::BTreeMap<String, std::path::PathBuf>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// CLI arguments for an endpoint; a configured test TCP endpoint authenticates by CHAP.
pub(crate) fn endpoint_args(endpoint: impl AsRef<std::ffi::OsStr>) -> Vec<std::ffi::OsString> {
    let endpoint = endpoint.as_ref().to_owned();
    match endpoint
        .to_str()
        .and_then(|value| TCP_SECRETS.lock().unwrap().get(value).cloned())
    {
        Some(secret) => vec!["--secret-file".into(), secret.into(), endpoint],
        None => vec![endpoint],
    }
}

/// The typed endpoint for a test destination, authenticated like `endpoint_args`.
pub(crate) fn test_endpoint(endpoint: impl AsRef<std::ffi::OsStr>) -> sparrow_client::Endpoint {
    let args = endpoint_args(endpoint)
        .into_iter()
        .map(|arg| arg.into_string().unwrap())
        .collect::<Vec<_>>();
    sparrow_client::Endpoint::from_args(&args).unwrap().0
}

/// A CHAP-authenticated typed client for a test TCP listener.
pub(crate) async fn tcp_client(
    address: std::net::SocketAddr,
) -> Result<sparrow_client::Client, sparrow_client::Error> {
    let secret = TCP_SECRETS.lock().unwrap()[&format!("tcp://{address}")].clone();
    sparrow_client::Client::connect_endpoint(&sparrow_client::Endpoint::AuthenticatedTcp(
        address,
        sparrow_client::TcpSecret::read(&secret)?,
    ))
    .await
}

pub(crate) fn configure_tcp_listener(
    config: &Path,
) -> (
    std::net::SocketAddr,
    TcpReservation,
    std::os::unix::net::UnixDatagram,
) {
    let guard = PROCESS_START.lock().unwrap();
    let (reservation, port_lease) = tcp_port::reserve(tcp_port::candidates());
    let port = reservation.local_addr().unwrap().port();
    let secret = config.with_file_name("tcp.secret");
    std::fs::write(&secret, b"sparrow test CHAP secret of 32+ bytes").unwrap();
    std::fs::set_permissions(
        &secret,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o600),
    )
    .unwrap();
    let address: std::net::SocketAddr = ([127, 0, 0, 1], port).into();
    TCP_SECRETS
        .lock()
        .unwrap()
        .insert(format!("tcp://{address}"), secret.clone());
    let mut text = std::fs::read_to_string(config).unwrap();
    text.push_str(&format!(
        "rpc_tcp_address = \"0.0.0.0:{port}\"\nrpc_tcp_secret_file = \"{}\"\n",
        secret.display()
    ));
    std::fs::write(config, text).unwrap();
    (address, (reservation, guard), port_lease)
}

/// Create a setgid 2750 ingest directory with the test user's own group and add the
/// ingest socket keys to `config`. Returns the socket path and its group.
pub(crate) fn configure_ingest_socket(
    root: &Path,
    config: &Path,
    max_connections: usize,
) -> (std::path::PathBuf, u32) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let directory = root.join("ingest");
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o2750)).unwrap();
    let gid = std::fs::metadata(&directory).unwrap().gid();
    let socket = directory.join("ingest.sock");
    let base = std::fs::read_to_string(config).unwrap();
    std::fs::write(
        config,
        format!(
            "ingest_socket_path = \"{}\"\ningest_socket_gid = {gid}\nmax_ingest_connections = {max_connections}\n{base}",
            socket.display()
        ),
    )
    .unwrap();
    (socket, gid)
}

/// Add a query socket for the test user's own group to `config`, in its own setgid 2750
/// directory. Returns the socket path.
pub(crate) fn configure_query_socket(root: &Path, config: &Path) -> std::path::PathBuf {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let directory = root.join("query");
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o2750)).unwrap();
    let gid = std::fs::metadata(&directory).unwrap().gid();
    let socket = directory.join("query.sock");
    let base = std::fs::read_to_string(config).unwrap();
    std::fs::write(
        config,
        format!(
            "query_socket_path = \"{}\"\nquery_socket_gid = {gid}\n{base}",
            socket.display()
        ),
    )
    .unwrap();
    socket
}

/// Start the daemon and return once its ingest socket is bound. `start` returns when the private
/// RPC socket accepts, and `sparrowd` binds the ingest socket after that (see `main.rs`), so a
/// connect straight after `start` can find no ingest socket (#347). Status is served only after
/// both sockets are bound and reports the ingest socket, so one status round trip is the
/// daemon's own readiness signal: no clock, and no probe connection to spend an ingest slot.
pub(crate) async fn start_with_ingest(config: &Path, socket: &Path, ingest: &Path) -> Daemon {
    let daemon = start(config, socket).await;
    let status = cli(socket, &["status"]);
    assert_eq!(
        status["ingest_socket"]["path"].as_str(),
        ingest.to_str(),
        "status does not report the ingest socket"
    );
    daemon
}

/// Read `status` round trips on `client` until `wanted` holds of its admission section. Each turn
/// is a real status request, so this waits on the daemon's own state, not on a clock; it fails
/// after a bounded number of turns.
pub(crate) async fn status_until(
    client: &wire::sparrow::Client,
    wanted: impl Fn(wire::admission_status::Reader<'_>) -> bool,
) {
    for _ in 0..2000 {
        let response = client.status_request().send().promise.await.unwrap();
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        if wanted(status.get_admission().unwrap()) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("status never reached the expected admission state");
}

/// Begin one staged import of `name`'s bytes; its import id, or the error code.
pub(crate) async fn begin_import(
    client: &wire::sparrow::Client,
    name: &str,
    source: &str,
) -> Result<String, String> {
    let input = name.as_bytes();
    let payload = format!(
        "blake3:{}",
        thin_rust_hex::encode(thin_rust_blake3::hash(input).as_bytes())
    );
    let mut request = client.import_begin_request();
    let mut begin = request.get().init_request();
    begin.set_request_id(name);
    begin.set_source(source);
    begin.set_format(wire::Format::Log);
    begin.set_byte_length(input.len() as u64);
    begin.set_payload_id(&payload);
    let response = request.send().promise.await.unwrap();
    match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(started) => match started.unwrap().which().unwrap() {
            wire::import_start::Staging(progress) => Ok(progress
                .unwrap()
                .get_id()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned()),
            wire::import_start::Accepted(_) => panic!("new input already accepted"),
        },
        wire::result::Error(error) => Err(error
            .unwrap()
            .get_code()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned()),
    }
}

/// Forward the daemon's stderr lines to a channel, so a test waits for a journal event under a
/// deadline instead of reading the pipe blocking.
pub(crate) fn journal_lines(daemon: &mut Daemon) -> std::sync::mpsc::Receiver<String> {
    use std::io::BufRead;
    let (sender, receiver) = std::sync::mpsc::channel();
    let stderr = daemon.0.stderr.take().unwrap();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stderr).lines() {
            let Ok(line) = line else { return };
            if sender.send(line).is_err() {
                return;
            }
        }
    });
    receiver
}

/// The longest a test child may take to exit after its input closes, under host I/O stall.
const CHILD_EXIT_BOUND: Duration = Duration::from_secs(120);

/// Wait up to 10 seconds for a journal line containing every needle.
pub(crate) fn await_journal(lines: &std::sync::mpsc::Receiver<String>, needles: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = lines.recv_timeout(left).unwrap_or_else(|_| {
            panic!("daemon never journaled a line with {needles:?}; it journaled {seen:#?}")
        });
        if needles.iter().all(|needle| line.contains(needle)) {
            return;
        }
        seen.push(line);
    }
}

/// The one `.gts` segment files the archive worker has written for a store under `nas`.
pub(crate) fn archived_segments(nas: &Path, store_id: &str) -> Vec<std::path::PathBuf> {
    let Ok(entries) = std::fs::read_dir(nas.join(store_id)) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "gts"))
        .collect()
}

pub(crate) fn watch_definition(
    root: &Path,
    id: &str,
    quiet_ms: u32,
    directories: usize,
    candidates: usize,
) -> sparrow_server::ConsumeWatch {
    sparrow_server::ConsumeWatch {
        id: id.into(),
        root: root.into(),
        producer_contract: sparrow_server::ProducerContract::FinishedFiles,
        source: "consume-acceptance".into(),
        format: "jsonl".into(),
        quiet_ms,
        max_directories: directories,
        max_candidates: candidates,
        publish_hold: false,
    }
}

pub(crate) fn append_consume_config(
    config: &Path,
    root: &Path,
    quiet_ms: u32,
    directories: usize,
    candidates: usize,
) {
    append_watch_config(
        config,
        &watch_definition(root, "completed", quiet_ms, directories, candidates),
    );
}

pub(crate) fn append_tail_config(config: &Path, root: &Path, format: &str) {
    let mut definition = watch_definition(root, "completed", 0, 16, 16);
    definition.producer_contract = sparrow_server::ProducerContract::ActiveFilesRetain;
    definition.format = format.into();
    append_watch_config(config, &definition);
}

pub(crate) fn append_watch_config(config: &Path, definition: &sparrow_server::ConsumeWatch) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(config)
        .unwrap();
    writeln!(
        file,
        "\n[[consume]]\n{}",
        toml::to_string(definition).unwrap()
    )
    .unwrap();
}

/// Wait until the one configured watch meets CONDITION. The connection's own lease can end
/// before [`HANG_GUARD`], so a failure of either names the last status read.
pub(crate) async fn watch_until(
    client: &wire::sparrow::Client,
    condition: impl Fn(wire::consume_watch_status::Reader<'_>) -> bool,
) {
    let deadline = Instant::now() + HANG_GUARD;
    let mut last = String::from("none read");
    loop {
        let response = match client.status_request().send().promise.await {
            Ok(response) => response,
            Err(error) => panic!(
                "the connection ended before the watch met its acceptance condition: {error}; \
                 last watch status: {last}"
            ),
        };
        let status = rpc_ok(response.get().unwrap().get_result().unwrap());
        let watches = status.get_consume_watches().unwrap();
        assert_eq!(watches.len(), 1);
        if condition(watches.get(0)) {
            return;
        }
        last = format!("{:?}", watches.get(0));
        assert!(
            Instant::now() < deadline,
            "watch status never met its acceptance condition: {last}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The typed failure of one refused write: its code and message.
pub(crate) fn rpc_failure<T: capnp::traits::Owned + 'static>(
    result: wire::result::Reader<'_, T>,
) -> (String, String) {
    match result.which().unwrap() {
        wire::result::Ok(_) => panic!("expected a typed RPC failure"),
        wire::result::Error(error) => {
            let error = error.unwrap();
            (
                error.get_code().unwrap().to_str().unwrap().to_owned(),
                error.get_message().unwrap().to_str().unwrap().to_owned(),
            )
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        sparrow_test_support::crash::kill_and_reap(&mut self.0)
            .expect("stop and reap this test's daemon");
    }
}

pub(crate) fn delivery_event(text: &str) -> sparrow_client::ProducerEvent {
    sparrow_client::ProducerEvent {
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

/// The receipt of an emit that reached the spool; a producer that has awaited `ready` never queues.
pub(crate) fn spooled(emitted: sparrow_client::Emitted) -> sparrow_client::SpoolReceipt {
    match emitted {
        sparrow_client::Emitted::Spooled(receipt) => receipt,
        sparrow_client::Emitted::Queued => panic!("emit queued behind a recovering spool"),
    }
}

pub(crate) fn admit(
    delivery: &sparrow_client::Delivery,
    event: sparrow_client::ProducerEvent,
) -> u64 {
    match delivery.try_send(event) {
        sparrow_client::Admission::Queued {
            sequence: Some(sequence),
        } => sequence,
        admission => panic!("unexpected admission: {admission:?}"),
    }
}

pub(crate) async fn delivery_barrier(
    delivery: &sparrow_client::Delivery,
    shutdown: bool,
    timeout: Duration,
) -> Result<sparrow_client::DeliveryWatermark, sparrow_client::FlushError> {
    if shutdown {
        delivery.shutdown_async(timeout).await
    } else {
        delivery.flush_async(timeout).await
    }
}

pub(crate) fn reached_delivery(
    result: Result<sparrow_client::DeliveryWatermark, sparrow_client::FlushError>,
) -> sparrow_client::DeliveryWatermark {
    match result {
        Ok(value) => {
            assert_eq!(value.dropped_before_fence, 0);
            value
        }
        Err(sparrow_client::FlushError::Dropped(value)) => {
            assert!(value.dropped_before_fence > 0);
            *value
        }
        Err(error) => panic!("admitted events did not reach durability: {error}"),
    }
}

pub(crate) struct EventRelayState {
    pub(crate) backend: std::cell::RefCell<wire::sparrow::Client>,
    /// A simulated newer daemon, advertising this producer profile and event-count ceiling.
    pub(crate) profile: std::cell::Cell<Option<(bool, u32)>>,
    /// Artifact record and inline-byte ceilings independent of the dedicated event limits.
    pub(crate) artifact_limits: std::cell::Cell<Option<(u64, u64)>>,
    pub(crate) refuse_discovery: std::cell::Cell<bool>,
    pub(crate) calls: std::cell::RefCell<Vec<sparrow_client::EventBatch>>,
    pub(crate) accepted: std::cell::RefCell<Option<sparrow_client::ArtifactReceipt>>,
    pub(crate) drop_first: std::cell::Cell<bool>,
    /// The time from the daemon's durable acceptance of an event batch to the relay's answer.
    pub(crate) reply_delay: std::cell::Cell<Duration>,
    pub(crate) corrupt_receipt: std::cell::Cell<bool>,
    pub(crate) corrupt_publication: std::cell::Cell<bool>,
    pub(crate) withhold_publication: std::cell::Cell<Option<usize>>,
    /// Hold `importPublish` without forwarding it, and signal `publish_received`.
    pub(crate) hold_publication_unforwarded: std::cell::Cell<bool>,
    pub(crate) publish_received: tokio::sync::Notify,
    /// Answer `importPublish` with this daemon-style refusal `(code, retryable)` instead of forwarding it.
    pub(crate) refuse_publish: std::cell::Cell<Option<(&'static str, bool)>>,
    /// Pass this many publications before imposing the configured refusal.
    pub(crate) publish_refusal_skip: std::cell::Cell<usize>,
    pub(crate) refused_import: std::cell::RefCell<Option<String>>,
    /// Answer `importCancel` with this daemon refusal `(code, retryable)` instead of forwarding it.
    pub(crate) refuse_cancel: std::cell::Cell<Option<(&'static str, bool)>>,
    /// Daemon-style refusals `(code, retryable)` answered, in order, to the next event batches
    /// instead of forwarding them.
    pub(crate) refusals: std::cell::RefCell<std::collections::VecDeque<(&'static str, bool)>>,
    pub(crate) refusal_after_accept: std::cell::Cell<Option<(&'static str, bool)>>,
    /// Replace the backend with this daemon when `importPublish` is next refused.
    pub(crate) swap_backend_after_refused_publish:
        std::cell::RefCell<Option<wire::sparrow::Client>>,
    /// Connections accepted by the relay.
    pub(crate) connections: std::cell::Cell<u32>,
    pub(crate) mutate_file: std::cell::RefCell<Option<std::path::PathBuf>>,
    pub(crate) mutate_published_file: std::cell::RefCell<Option<std::path::PathBuf>>,
    pub(crate) first_accepted: tokio::sync::Notify,
    pub(crate) obstruct_checkpoint: std::cell::RefCell<Option<std::path::PathBuf>>,
    pub(crate) discovered: tokio::sync::Notify,
}

pub(crate) struct EventRelay(pub(crate) std::rc::Rc<EventRelayState>);

impl EventRelayState {
    pub(crate) fn refuse_event(
        &self,
        batch: wire::event_batch::Reader<'_>,
        out: wire::result::Builder<'_, wire::artifact::Owned>,
    ) -> capnp::Result<bool> {
        let input = sparrow_client::EventBatch::decode(batch)
            .map_err(|error| capnp::Error::failed(error.to_string()))?;
        assert!(
            self.calls.borrow().len() < 8,
            "retry fixture exceeded its request bound"
        );
        self.calls.borrow_mut().push(input);
        if let Some((code, retryable)) = self.refusals.borrow_mut().pop_front() {
            let mut failure = out.init_error();
            failure.set_code(code);
            failure.set_message("injected refusal");
            failure.set_retryable(retryable);
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) async fn accepted_event(
        &self,
        result: wire::result::Reader<'_, wire::artifact::Owned>,
    ) -> capnp::Result<()> {
        if let wire::result::Ok(value) = result.which()? {
            let receipt = sparrow_client::ArtifactReceipt::decode(value?)
                .map_err(|error| capnp::Error::failed(error.to_string()))?;
            if let Some(refusal) = self.refusal_after_accept.take() {
                self.refusals.borrow_mut().push_back(refusal);
                *self.accepted.borrow_mut() = Some(receipt.clone());
            }
            tokio::time::sleep(self.reply_delay.get()).await;
            if self.drop_first.replace(false) {
                *self.accepted.borrow_mut() = Some(receipt);
                self.first_accepted.notify_one();
                // The real daemon committed. Only the reply is lost.
                std::future::pending::<()>().await;
            }
            if let Some(path) = self.obstruct_checkpoint.borrow_mut().take() {
                std::fs::create_dir(path)?;
                self.first_accepted.notify_one();
            }
        }
        Ok(())
    }

    pub(crate) fn corrupt(&self, mut artifact: wire::artifact::Builder<'_>, enabled: bool) {
        if enabled {
            artifact.set_payload_id(format!("blake3:{}", thin_rust_hex::encode(&[0; 32])));
        }
    }
}

impl wire::sparrow::Server for EventRelay {
    async fn discover(
        self: std::rc::Rc<Self>,
        _: wire::sparrow::DiscoverParams,
        mut results: wire::sparrow::DiscoverResults,
    ) -> capnp::Result<()> {
        if self.0.refuse_discovery.get() {
            let mut refusal = results.get().init_result().init_error();
            refusal.set_code("INVALID_ARGUMENT");
            refusal.set_message("discovery refused before submission");
            self.0.discovered.notify_one();
            return Ok(());
        }
        let backend = self.0.backend.borrow().clone();
        let response = backend.discover_request().send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)?;
        if let Some((supports, ceiling)) = self.0.profile.get()
            && let wire::result::Ok(value) = results.get().get_result()?.which()?
        {
            let mut discovery = value?;
            discovery.set_schema_version(sparrow_client::SCHEMA_VERSION + 1);
            discovery.set_max_event_batch_events(ceiling);
            if let Some((records, bytes)) = self.0.artifact_limits.get() {
                discovery.set_max_records_per_artifact(records);
                discovery.set_max_inline_artifact_bytes(bytes);
            }
            if !supports {
                discovery.init_producer_profiles(0);
            }
        }
        self.0.discovered.notify_one();
        Ok(())
    }
    async fn ingest(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::IngestParams,
        mut results: wire::sparrow::IngestResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().ingest_request();
        request.get().set_request(params.get()?.get_request()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)?;
        if let wire::result::Ok(value) = results.get().get_result()?.which()? {
            self.0.corrupt(value?, self.0.corrupt_receipt.get());
        }
        Ok(())
    }
    async fn import_begin(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportBeginParams,
        mut results: wire::sparrow::ImportBeginResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().import_begin_request();
        request.get().set_request(params.get()?.get_request()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)?;
        if let Some(path) = self.0.mutate_file.borrow().as_ref() {
            std::fs::write(path, b"changed").unwrap();
        }
        if self.0.corrupt_receipt.get()
            && let wire::result::Ok(value) = results.get().get_result()?.which()?
        {
            match value?.which()? {
                wire::import_start::Accepted(value) => self.0.corrupt(value?, true),
                wire::import_start::Staging(value) => value?.set_store_id("store:foreign"),
            }
        }
        Ok(())
    }
    async fn status(
        self: std::rc::Rc<Self>,
        _: wire::sparrow::StatusParams,
        mut results: wire::sparrow::StatusResults,
    ) -> capnp::Result<()> {
        let backend = self.0.backend.borrow().clone();
        let response = backend.status_request().send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }
    async fn events_ingest(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::EventsIngestParams,
        mut results: wire::sparrow::EventsIngestResults,
    ) -> capnp::Result<()> {
        let input = params.get()?.get_batch()?;
        if self.0.refuse_event(input, results.get().init_result())? {
            return Ok(());
        }
        let backend = self.0.backend.borrow().clone();
        let mut request = backend.events_ingest_request();
        request.get().set_durability(wire::Durability::Durable);
        request.get().set_batch(input)?;
        let response = request.send().promise.await?;
        self.0.accepted_event(response.get()?.get_result()?).await?;
        results.get().set_result(response.get()?.get_result()?)?;
        if let wire::result::Ok(value) = results.get().get_result()?.which()? {
            self.0.corrupt(value?, self.0.corrupt_receipt.get());
        }
        Ok(())
    }

    async fn sealed_events_ingest(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::SealedEventsIngestParams,
        mut results: wire::sparrow::SealedEventsIngestResults,
    ) -> capnp::Result<()> {
        let input = params.get()?;
        if self
            .0
            .refuse_event(input.get_batch()?, results.get().init_result())?
        {
            return Ok(());
        }
        let mut request = self.0.backend.borrow().sealed_events_ingest_request();
        request.get().set_batch(input.get_batch()?)?;
        request.get().set_store_id(input.get_store_id()?);
        request.get().set_deadline_ms(input.get_deadline_ms());
        let response = request.send().promise.await?;
        self.0.accepted_event(response.get()?.get_result()?).await?;
        results.get().set_result(response.get()?.get_result()?)?;
        Ok(())
    }

    async fn ingest_status(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::IngestStatusParams,
        mut results: wire::sparrow::IngestStatusResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().ingest_status_request();
        request.get().set_query(params.get()?.get_query()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }

    async fn ingest_part_receipt(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::IngestPartReceiptParams,
        mut results: wire::sparrow::IngestPartReceiptResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().ingest_part_receipt_request();
        request.get().set_query(params.get()?.get_query()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }

    async fn import_append(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportAppendParams,
        mut results: wire::sparrow::ImportAppendResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().import_append_request();
        request.get().set_request(params.get()?.get_request()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }
    async fn import_seal(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportSealParams,
        mut results: wire::sparrow::ImportSealResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().import_seal_request();
        request.get().set_import(params.get()?.get_import()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }
    async fn import_layout(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportLayoutParams,
        mut results: wire::sparrow::ImportLayoutResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().import_layout_request();
        request.get().set_import(params.get()?.get_import()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }
    async fn import_prepare(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportPrepareParams,
        mut results: wire::sparrow::ImportPrepareResults,
    ) -> capnp::Result<()> {
        let mut request = self.0.backend.borrow().import_prepare_request();
        request.get().set_request(params.get()?.get_request()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }
    async fn import_cancel(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportCancelParams,
        mut results: wire::sparrow::ImportCancelResults,
    ) -> capnp::Result<()> {
        if let Some((code, retryable)) = self.0.refuse_cancel.get() {
            let mut failure = results.get().init_result().init_error();
            failure.set_code(code);
            failure.set_message("injected refusal");
            failure.set_retryable(retryable);
            if code == "STORAGE_PRESSURE" {
                failure.set_class(wire::FailureClass::FreeSpaceFloor);
            }
            return Ok(());
        }
        let mut request = self.0.backend.borrow().import_cancel_request();
        request.get().set_import(params.get()?.get_import()?)?;
        let response = request.send().promise.await?;
        results.get().set_result(response.get()?.get_result()?)
    }
    async fn import_publish(
        self: std::rc::Rc<Self>,
        params: wire::sparrow::ImportPublishParams,
        mut results: wire::sparrow::ImportPublishResults,
    ) -> capnp::Result<()> {
        let skip = self.0.publish_refusal_skip.get();
        if skip != 0 {
            self.0.publish_refusal_skip.set(skip - 1);
        } else if let Some((code, retryable)) = self.0.refuse_publish.get() {
            let id = params.get()?.get_import()?.get_id()?.to_str()?.to_owned();
            *self.0.refused_import.borrow_mut() = Some(id);
            let mut failure = results.get().init_result().init_error();
            failure.set_code(code);
            failure.set_message("injected refusal");
            failure.set_retryable(retryable);
            if let Some(next) = self.0.swap_backend_after_refused_publish.take() {
                *self.0.backend.borrow_mut() = next;
            }
            return Ok(());
        }
        if self.0.hold_publication_unforwarded.get() {
            self.0.publish_received.notify_one();
            return std::future::pending().await;
        }
        let mut request = self.0.backend.borrow().import_publish_request();
        request.get().set_import(params.get()?.get_import()?)?;
        let response = request.send().promise.await?;
        if let wire::result::Ok(value) = response.get()?.get_result()?.which()?
            && let Some(remaining) = self.0.withhold_publication.get()
        {
            self.0.withhold_publication.set(remaining.checked_sub(1));
            if remaining == 0 {
                *self.0.accepted.borrow_mut() = Some(
                    sparrow_client::ArtifactReceipt::decode(value?)
                        .map_err(|e| capnp::Error::failed(e.to_string()))?,
                );
                self.0.first_accepted.notify_one();
                return std::future::pending().await;
            }
        }
        results.get().set_result(response.get()?.get_result()?)?;
        if let Some(path) = self.0.mutate_published_file.borrow().as_ref() {
            std::fs::write(path, b"changed").unwrap();
        }
        if let wire::result::Ok(value) = results.get().get_result()?.which()? {
            self.0.corrupt(value?, self.0.corrupt_publication.get());
        }
        Ok(())
    }
}

/// Forward each connection to the daemon and cut it after `limit` request
/// bytes, as the daemon's connection lease cuts a long upload.
pub(crate) fn lease_cutting_relay(
    socket: &Path,
    daemon: std::path::PathBuf,
    limit: u64,
    connections: std::rc::Rc<std::cell::Cell<u32>>,
) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    tokio::task::spawn_local(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            connections.set(connections.get() + 1);
            let daemon = tokio::net::UnixStream::connect(&daemon).await.unwrap();
            tokio::task::spawn_local(async move {
                let (client_read, mut client_write) = client.into_split();
                let (mut daemon_read, mut daemon_write) = daemon.into_split();
                let mut requests = tokio::io::AsyncReadExt::take(client_read, limit);
                tokio::select! {
                    _ = tokio::io::copy(&mut requests, &mut daemon_write) => {}
                    _ = tokio::io::copy(&mut daemon_read, &mut client_write) => {}
                }
            });
        }
    })
}

/// Relays connections normally, except that the first one drops its reply once it has
/// forwarded at least 2 KiB of request: the request that carries the artifact, not the small
/// discovery exchange that shares that connection. The daemon has taken the request by then.
pub(crate) fn reply_cutting_relay(
    socket: &Path,
    daemon: std::path::PathBuf,
    connections: std::rc::Rc<std::cell::Cell<u32>>,
) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    tokio::task::spawn_local(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            connections.set(connections.get() + 1);
            let first = connections.get() == 1;
            let daemon = tokio::net::UnixStream::connect(&daemon).await.unwrap();
            tokio::task::spawn_local(async move {
                let (mut client_read, mut client_write) = client.into_split();
                let (mut daemon_read, mut daemon_write) = daemon.into_split();
                let forwarded = std::rc::Rc::new(std::cell::Cell::new(0u64));
                let counted = forwarded.clone();
                let requests = async move {
                    let mut buffer = [0u8; 8192];
                    loop {
                        let count =
                            tokio::io::AsyncReadExt::read(&mut client_read, &mut buffer).await?;
                        if count == 0 {
                            return Ok::<(), std::io::Error>(());
                        }
                        tokio::io::AsyncWriteExt::write_all(&mut daemon_write, &buffer[..count])
                            .await?;
                        counted.set(counted.get() + count as u64);
                    }
                };
                let replies = async move {
                    let mut buffer = [0u8; 8192];
                    loop {
                        let count =
                            tokio::io::AsyncReadExt::read(&mut daemon_read, &mut buffer).await?;
                        if count == 0 {
                            return Ok::<(), std::io::Error>(());
                        }
                        if first && forwarded.get() >= 2048 {
                            return Ok(());
                        }
                        tokio::io::AsyncWriteExt::write_all(&mut client_write, &buffer[..count])
                            .await?;
                    }
                };
                tokio::select! {
                    _ = requests => {}
                    _ = replies => {}
                }
            });
        }
    })
}

/// Stage an unpublishable import above the inline bound through `client` and return the
/// error it ends with. The relay refuses `importPublish`, as the daemon refuses a prepared import.
pub(crate) async fn refused_large_ingest(
    client: &sparrow_client::Client,
    request_id: &str,
) -> sparrow_client::Error {
    let bytes = vec![b'x'; sparrow_core::INLINE_ARTIFACT_BYTES + 1];
    client
        .ingest(request_id, "large", wire::Format::Opaque, &bytes)
        .await
        .unwrap_err()
}

pub(crate) fn relay(
    socket: &Path,
    backend: wire::sparrow::Client,
) -> (std::rc::Rc<EventRelayState>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    let state = std::rc::Rc::new(EventRelayState {
        backend: std::cell::RefCell::new(backend),
        profile: std::cell::Cell::new(None),
        artifact_limits: std::cell::Cell::new(None),
        refuse_discovery: std::cell::Cell::new(false),
        calls: std::cell::RefCell::new(Vec::new()),
        accepted: std::cell::RefCell::new(None),
        drop_first: std::cell::Cell::new(true),
        reply_delay: std::cell::Cell::new(Duration::ZERO),
        corrupt_receipt: std::cell::Cell::new(false),
        corrupt_publication: std::cell::Cell::new(false),
        withhold_publication: std::cell::Cell::new(None),
        hold_publication_unforwarded: std::cell::Cell::new(false),
        publish_received: tokio::sync::Notify::new(),
        refuse_publish: std::cell::Cell::new(None),
        publish_refusal_skip: std::cell::Cell::new(0),
        refused_import: std::cell::RefCell::new(None),
        refuse_cancel: std::cell::Cell::new(None),
        refusals: std::cell::RefCell::new(std::collections::VecDeque::new()),
        refusal_after_accept: std::cell::Cell::new(None),
        swap_backend_after_refused_publish: std::cell::RefCell::new(None),
        connections: std::cell::Cell::new(0),
        mutate_file: std::cell::RefCell::new(None),
        mutate_published_file: std::cell::RefCell::new(None),
        first_accepted: tokio::sync::Notify::new(),
        obstruct_checkpoint: std::cell::RefCell::new(None),
        discovered: tokio::sync::Notify::new(),
    });
    let capability: wire::sparrow::Client = capnp_rpc::new_client(EventRelay(state.clone()));
    let state_for_task = state.clone();
    let task = tokio::task::spawn_local(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            state_for_task
                .connections
                .set(state_for_task.connections.get() + 1);
            tokio::task::spawn_local(sparrow_server::serve_connection(stream, capability.clone()));
        }
    });
    (state, task)
}

pub(crate) async fn quarantine_permanent_refusal(code: &'static str) {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = tempfile::tempdir().unwrap();
            let store_path = dir.path().join("store");
            let socket = store_path.join("rpc.sock");
            let config = write_server_config(dir.path(), &store_path, &socket);
            let daemon = start(&config, &socket).await;
            let backend = connect(&socket).await.unwrap();
            let proxy_socket = dir.path().join("relay.sock");
            let (state, proxy) = relay(&proxy_socket, backend.client.clone());
            state.drop_first.set(false);
            state.refusals.borrow_mut().push_back((code, false));
            let mut config = sparrow_client::DeliveryConfig::new(&proxy_socket, "quarantine").with_quarantine_dir(dir.path().join("quarantine"));
            config.batch_events = 1;
            let config = config.with_test_timing(
                Duration::from_secs(2),
                Duration::from_millis(20),
                Duration::from_millis(20),
            );
            let delivery = sparrow_client::Delivery::start(config).unwrap();
            let refused = admit(&delivery, delivery_event("permanently refused"));
            let kept = admit(&delivery, delivery_event("delivered after the refusal"));
            let watermark = match delivery_barrier(&delivery, true, Duration::from_secs(5)).await {
                Err(sparrow_client::FlushError::Dropped(value)) => *value,
                result => panic!("a quarantined event must be reported at the fence: {result:?}"),
            };
            assert_eq!((refused, kept), (1, 2));
            assert_eq!(watermark.dropped_before_fence, 1);
            assert_eq!(watermark.durable_events, 1);
            assert_eq!(watermark.durable_sequence, kept);
            let stats = delivery.stats().unwrap();
            assert_eq!(stats.quarantined_events, 1);
            assert_eq!(stats.retries, 0, "a permanent refusal is not retried");
            assert!(stats.terminal_failure.is_none());
            assert_eq!((stats.pending_events, stats.pending_bytes), (0, 0));
            assert!(matches!(
                stats.last_quarantine.as_deref(),
                Some(sparrow_client::Error::Domain { code: refused, retryable: false, .. }) if refused == code
            ));
            assert_eq!(state.calls.borrow().len(), 2);
            assert_eq!(stats.quarantine_files, 1);
            assert_eq!(stats.quarantine_write_failures, 0);
            assert_eq!(watermark.quarantined_before_fence, 1);
            let file = stats.last_quarantine_file.clone().unwrap();
            assert!(file.starts_with(dir.path().join("quarantine")));
            let kept_text = std::fs::read_to_string(&file).unwrap();
            let header = kept_text.lines().next().unwrap();
            assert!(header.contains(&format!("\"reason_code\":\"{code}\"")), "{header}");
            assert!(header.contains("\"events\":1"), "{header}");
            assert!(kept_text.contains("permanently refused"), "{kept_text}");
            let response = backend.client.status_request().send().promise.await.unwrap();
            assert_eq!(rpc_ok(response.get().unwrap().get_result().unwrap()).get_live_records(), 1);
            proxy.abort();
            assert!(proxy.await.unwrap_err().is_cancelled());
            drop(delivery);
            drop(backend);
            drop(daemon);
        })
        .await;
}

pub(crate) fn append_syslog_config(
    config: &Path,
    id: &str,
    address: &str,
    source: &str,
    transport: &str,
    framing: Option<&str>,
) {
    let mut text = std::fs::read_to_string(config).unwrap();
    text.push_str(&format!("\n[[syslog]]\nid = \"{id}\"\naddress = \"{address}\"\nsource = \"{source}\"\ntransport = \"{transport}\"\nmax_message_bytes = 480\nmax_connections = 1\nread_timeout_ms = 1000\n"));
    if let Some(framing) = framing {
        text.push_str(&format!("framing = \"{framing}\"\n"));
    }
    std::fs::write(config, text).unwrap();
}

pub(crate) async fn start(config: &Path, socket: &Path) -> Daemon {
    start_with_stderr(config, socket, Stdio::inherit()).await
}

pub(crate) async fn start_with_stderr(config: &Path, socket: &Path, stderr: Stdio) -> Daemon {
    start_with(config, socket, stderr, &[]).await
}

pub(crate) use sparrow_test_support::deadline::HANG_GUARD;

/// Poll `delivery.stats()` until `condition` holds, and return those stats. A flush that times out
/// reports only that its fence did not arrive; the producer records the cause on its own thread, so
/// a check made at that instant races it. The wait ends on the observed state, bounded only by
/// [`HANG_GUARD`].
pub(crate) async fn stats_where(
    delivery: &sparrow_client::Delivery,
    what: &str,
    condition: impl Fn(&sparrow_client::DeliveryStats) -> bool,
) -> sparrow_client::DeliveryStats {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        let stats = delivery.stats().unwrap();
        if condition(&stats) {
            return stats;
        }
        assert!(
            Instant::now() < deadline,
            "delivery never reached: {what}: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) async fn start_with(
    config: &Path,
    socket: &Path,
    stderr: Stdio,
    args: &[&str],
) -> Daemon {
    // Each start binds its own notification socket: a bound socket file outlives its owner, so a
    // second start beside the first in the same directory would find its name taken.
    static NOTIFY_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let notify_path = config.with_file_name(format!(
        "notify-{}.sock",
        NOTIFY_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let notify = tokio::net::UnixDatagram::bind(&notify_path).unwrap();
    if args.is_empty() {
        sparrow_test_support::ensure_archive_destination(config);
    }
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
            .arg("--config")
            .arg(config)
            .args(args)
            .env("NOTIFY_SOCKET", &notify_path)
            .stderr(stderr)
            .stdout(Stdio::null())
            .admitted_spawn()
            .unwrap(),
    );
    // The daemon sends `READY=1` once its endpoints are bound and it serves (`session.rs`).
    // A start that finds its socket held by another owner ends itself after a limit of its own, so
    // the guard ends only a daemon that hangs.
    let deadline = Instant::now() + HANG_GUARD;
    let mut buffer = [0_u8; 1024];
    loop {
        if let Ok(received) =
            tokio::time::timeout(Duration::from_millis(50), notify.recv(&mut buffer)).await
        {
            let length = received.unwrap();
            if std::str::from_utf8(&buffer[..length])
                .is_ok_and(|message| message.lines().any(|line| line == "READY=1"))
            {
                return daemon;
            }
        }
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "daemon exited before READY=1"
        );
        assert!(
            Instant::now() < deadline,
            "no readiness signal (READY=1) arrived within {HANG_GUARD:?}; the daemon never reported ready; socket {}",
            socket.display()
        );
    }
}

pub(crate) fn rpc_error_code<T: capnp::traits::Owned + 'static>(
    result: wire::result::Reader<'_, T>,
) -> String {
    match result.which().unwrap() {
        wire::result::Ok(_) => panic!("expected a typed RPC failure"),
        wire::result::Error(error) => error
            .unwrap()
            .get_code()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned(),
    }
}

pub(crate) fn rpc_ok<'a, T: capnp::traits::Owned + 'static>(
    result: wire::result::Reader<'a, T>,
) -> T::Reader<'a> {
    match result.which().unwrap() {
        wire::result::Ok(value) => value.unwrap(),
        wire::result::Error(error) => panic!("RPC failure: {:?}", error.unwrap().get_message()),
    }
}

pub(crate) fn upload_ref(mut out: wire::import_ref::Builder<'_>, store: &str, id: &str) {
    out.set_store_id(store);
    out.set_id(id);
}

pub(crate) async fn agent_import_checkpoint(
    endpoint: impl AsRef<std::ffi::OsStr>,
    client: &wire::sparrow::Client,
    store: &str,
    id: &str,
) -> sparrow_client::ImportProgress {
    use purrdf_lex::json::Object;
    let progress = sparrow_client::get_import_progress(client, store, id)
        .await
        .unwrap();
    let observed = agent_ingestion_status(
        endpoint.as_ref(),
        client,
        store,
        &sparrow_client::IngestSelector::Import(id.into()),
    )
    .await;
    let requested = agent_ingestion_status(
        endpoint.as_ref(),
        client,
        store,
        &sparrow_client::IngestSelector::Request(progress.request_id.clone()),
    )
    .await;
    assert_eq!(requested["staging"], observed["staging"]);
    assert_eq!(requested["accepted"], observed["accepted"]);
    assert_eq!(
        observed["staging"]["received_bytes"].as_str(),
        Some(progress.received_bytes.to_string().as_str())
    );
    assert_eq!(
        observed["request_id"].as_str(),
        Some(progress.request_id.as_str())
    );
    assert_eq!(
        observed["staging"]["published_artifact"].as_str(),
        progress.published_artifact.as_deref()
    );
    let mut mcp = Mcp::start(endpoint);
    mcp.initialize(1).await;
    let args = Object::new().with("store_id", store).with("import_id", id);
    let certified = sparrow_client::get_ingest_status(
        client,
        store,
        &sparrow_client::IngestSelector::Import(id.into()),
        Default::default(),
    )
    .await
    .unwrap();
    let status = certified.reader().unwrap();
    assert_eq!(
        status.get_request_id().unwrap().to_str().unwrap(),
        progress.request_id
    );
    assert_eq!(
        status.get_deletion().unwrap(),
        wire::IngestDeletion::NotManaged
    );
    assert_eq!(observed["deletion"].as_str(), Some("not_managed"));
    let invalid = mcp
        .tool(3, "ingest_get", args.with("advance", true).into())
        .await;
    assert_eq!(
        invalid["structuredContent"]["error"]["code"].as_str(),
        Some("INVALID_ARGUMENT")
    );
    let wrong = mcp
        .tool(
            4,
            "ingest_get",
            Object::new()
                .with("store_id", "store:other")
                .with("import_id", id)
                .into(),
        )
        .await;
    assert_eq!(
        wrong["structuredContent"]["error"]["code"].as_str(),
        Some("STORE_MISMATCH")
    );
    let missing = mcp
        .tool(
            5,
            "ingest_get",
            Object::new()
                .with("store_id", store)
                .with(
                    "import_id",
                    "import:0000000000000000000000000000000000000000000000000000000000000000",
                )
                .into(),
        )
        .await;
    assert_eq!(
        missing["structuredContent"]["error"]["code"].as_str(),
        Some("NOT_FOUND")
    );
    let tools = mcp.call(6, "tools/list", Object::new().into()).await;
    let declaration = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"].as_str() == Some("ingest_get"))
        .unwrap();
    assert_eq!(
        declaration["inputSchema"]["oneOf"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        declaration["inputSchema"]["required"],
        purrdf_lex::json::Value::array(["store_id"])
    );
    assert_eq!(
        declaration["annotations"]["readOnlyHint"].as_bool(),
        Some(true)
    );
    mcp.close(true).await;
    assert_eq!(
        sparrow_client::get_import_progress(client, store, id)
            .await
            .unwrap(),
        progress
    );
    progress
}

pub(crate) async fn agent_ingestion_status(
    endpoint: impl AsRef<std::ffi::OsStr>,
    client: &wire::sparrow::Client,
    store: &str,
    selector: &sparrow_client::IngestSelector,
) -> purrdf_lex::json::Value {
    use purrdf_lex::json::{Object, Value};
    let (flag, field, id) = match selector {
        sparrow_client::IngestSelector::Import(id) => ("--import-id", "import_id", id),
        sparrow_client::IngestSelector::Request(id) => ("--request-id", "request_id", id),
        sparrow_client::IngestSelector::Handoff(id) => {
            ("--handoff-request-id", "handoff_request_id", id)
        }
    };
    let certified = sparrow_client::get_ingest_status(client, store, selector, Default::default())
        .await
        .unwrap();
    let native = certified.reader().unwrap();
    let mut obsolete = client.ingest_status_request();
    let mut query = obsolete.get().init_query();
    query.set_store_id(store);
    query.set_schema_version(sparrow_client::SCHEMA_VERSION - 1);
    selector.encode(query.init_selector()).unwrap();
    let rejected = obsolete.send().promise.await.unwrap();
    assert!(
        matches!(rejected.get().unwrap().get_result().unwrap().which().unwrap(), wire::result::Error(error) if error.as_ref().unwrap().get_code().unwrap().to_str().unwrap() == "UNSUPPORTED")
    );
    let observed = cli(endpoint.as_ref(), &["ingest-get", store, flag, id]);
    assert_eq!(
        observed["request_id"].as_str(),
        Some(native.get_request_id().unwrap().to_str().unwrap())
    );
    assert_eq!(
        observed["import_id"].as_str(),
        match native.get_import_id().unwrap().which().unwrap() {
            wire::optional_text::Value(id) => Some(id.unwrap().to_str().unwrap()),
            wire::optional_text::Absent(()) => None,
        }
    );
    assert_eq!(
        observed["inspected_records"].as_str(),
        Some(native.get_inspected_records().to_string().as_str())
    );
    let mut mcp = Mcp::start(endpoint);
    mcp.initialize(1).await;
    let result = mcp
        .tool(
            2,
            "ingest_get",
            Object::new()
                .with("store_id", store)
                .with(field, id.clone())
                .into(),
        )
        .await;
    assert_eq!(result["isError"].as_bool(), Some(false));
    let mut actual = result["structuredContent"].clone();
    let mut expected = observed.clone();
    for value in [&mut actual, &mut expected] {
        let Value::Object(object) = value else {
            panic!("status object");
        };
        assert!(object.remove("as_of").is_some());
    }
    assert_eq!(actual, expected);
    let invalid = mcp
        .tool(
            3,
            "ingest_get",
            Object::new()
                .with("store_id", store)
                .with("request_id", "ambiguous")
                .with(
                    "import_id",
                    "import:0000000000000000000000000000000000000000000000000000000000000000",
                )
                .into(),
        )
        .await;
    assert_eq!(
        invalid["structuredContent"]["error"]["code"].as_str(),
        Some("INVALID_ARGUMENT")
    );
    mcp.close(true).await;
    observed
}

pub(crate) async fn exercise(endpoint: impl AsRef<std::ffi::OsStr>) -> (String, String, String) {
    let endpoint = endpoint.as_ref();
    let target = test_endpoint(endpoint);
    let connection = sparrow_client::Client::connect_endpoint(&target)
        .await
        .unwrap();
    let client = connection.capability();
    let response = client.status_request().send().promise.await.unwrap();
    let status = match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(value) => value.unwrap(),
        wire::result::Error(e) => panic!("status: {:?}", e.unwrap().get_message()),
    };
    let store = status.get_store_id().unwrap().to_str().unwrap().to_owned();
    let bytes = b"{\"x\":1e0,\"x\":1.00,\"message\":\"hello\\u0020world\"}\r\n{invalid}\n";
    let mut request = client.ingest_request();
    let mut ingest = request.get().init_request();
    ingest.set_request_id("rpc-acceptance-v1");
    ingest.set_source("synthetic-rpc");
    ingest.set_format(wire::Format::Jsonl);
    ingest.set_bytes(bytes);
    ingest.set_durability(wire::Durability::Durable);
    let response = request.send().promise.await.unwrap();
    let artifact = match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(value) => value.unwrap(),
        wire::result::Error(e) => panic!("ingest: {:?}", e.unwrap().get_message()),
    };
    let id = artifact.get_id().unwrap().to_str().unwrap().to_owned();
    let progress = agent_ingestion_status(
        endpoint,
        client,
        &store,
        &sparrow_client::IngestSelector::Request("rpc-acceptance-v1".into()),
    )
    .await;
    assert!(progress["import_id"].is_null());
    assert!(progress["staging"].is_null());
    assert_eq!(
        progress["accepted"]["artifact_id"].as_str(),
        Some(id.as_str())
    );
    assert_eq!(progress["total_records"].as_str(), Some("2"));
    assert_eq!(progress["json"]["complete"].as_str(), Some("1"));
    assert_eq!(progress["json"]["failed"].as_str(), Some("1"));
    assert_eq!(progress["text"]["incomplete"].as_str(), Some("1"));
    assert_eq!(artifact.get_store_id().unwrap().to_str().unwrap(), store);
    assert_eq!(artifact.get_byte_length(), bytes.len() as u64);
    assert_eq!(
        artifact.get_durability().unwrap(),
        wire::Durability::Durable
    );
    assert_eq!(artifact.get_record_ids().unwrap().len(), 2);
    let first_record = artifact
        .get_record_ids()
        .unwrap()
        .get(0)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let received = artifact.get_received_at().unwrap().get_unix_millis();
    let copied = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(copied.path(), bytes).unwrap();
    let imported = cli(
        endpoint,
        &[
            "ingest",
            "rpc-acceptance-v1",
            "synthetic-rpc",
            "jsonl",
            copied.path().to_str().unwrap(),
        ],
    );
    assert_eq!(
        imported.get("artifact_id").unwrap().as_str(),
        Some(id.as_str())
    );
    assert_eq!(
        imported.get("durability").unwrap().as_str(),
        Some("durable")
    );
    assert_eq!(std::fs::read(copied.path()).unwrap(), bytes);
    copied.as_file().set_len(0).unwrap();
    // Above the 16 MiB inline bound, so the CLI takes the staged route.
    copied.as_file().set_len(16777217).unwrap();
    let streamed = cli(
        endpoint,
        &[
            "ingest",
            "oversized-cli-v1",
            "streamed-cli",
            "jsonl",
            copied.path().to_str().unwrap(),
        ],
    );
    assert_eq!(streamed["byte_length"].as_str(), Some("16777217"));
    assert_eq!(streamed["durability"].as_str(), Some("durable"));
    let retried = cli(
        endpoint,
        &[
            "ingest",
            "oversized-cli-v1",
            "streamed-cli",
            "jsonl",
            copied.path().to_str().unwrap(),
        ],
    );
    assert_eq!(streamed["artifact_id"], retried["artifact_id"]);
    let exported_dir = tempfile::tempdir().unwrap();
    let exported = exported_dir.path().join("evidence.bin");
    let length = bytes.len().to_string();
    let saved = cli(
        endpoint,
        &[
            "bytes",
            &store,
            &id,
            "0",
            &length,
            exported.to_str().unwrap(),
        ],
    );
    assert_eq!(
        saved.get("byte_length").unwrap().as_str(),
        Some(length.as_str())
    );
    assert_eq!(std::fs::read(&exported).unwrap(), bytes);
    let overwrite = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .args(endpoint_args(endpoint))
        .args(["bytes", &store, &id, "0", "1", exported.to_str().unwrap()])
        .admitted_output()
        .unwrap();
    assert!(!overwrite.status.success());
    assert_eq!(std::fs::read(&exported).unwrap(), bytes);
    let mut request = client.bytes_read_request();
    let mut read = request.get().init_request();
    read.set_length(bytes.len() as u32);
    let mut evidence = read.init_evidence();
    evidence.set_store_id(&store);
    evidence.set_artifact(&id);
    let response = request.send().promise.await.unwrap();
    match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(value) => assert_eq!(value.unwrap().get_data().unwrap(), bytes),
        wire::result::Error(e) => panic!("bytes: {:?}", e.unwrap().get_message()),
    }
    let mut request = client.keys_list_request();
    let mut scope = request.get().init_scope();
    scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
    scope.reborrow().init_source().set_value("synthetic-rpc");
    scope
        .reborrow()
        .init_received_from()
        .set_unix_millis(received);
    scope.init_received_before().set_unix_millis(received + 1);
    let response = request.send().promise.await.unwrap();
    let keys = match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(value) => value.unwrap(),
        wire::result::Error(e) => panic!("keys: {:?}", e.unwrap().get_message()),
    };
    assert_eq!(
        keys.get_receipt().unwrap().get_certainty().unwrap(),
        wire::Certainty::Incomplete
    );
    assert_eq!(
        keys.get_receipt()
            .unwrap()
            .get_coverage()
            .unwrap()
            .get_failed_json_records(),
        1
    );
    let x = keys
        .get_rows()
        .unwrap()
        .iter()
        .find(|row| row.get_path().unwrap().to_str().unwrap() == "/x")
        .unwrap();
    assert_eq!(x.get_occurrences(), 2);
    assert_eq!(x.get_records(), 1);
    assert_eq!(x.get_kind().unwrap(), wire::JsonKind::Number);
    let text = cli(endpoint, &["text", "hello", "--source", "synthetic-rpc"]);
    assert_eq!(text["rows"].as_array().unwrap().len(), 1);
    assert_eq!(
        text["rows"][0]["record_id"].as_str(),
        Some(first_record.as_str())
    );
    assert_eq!(
        text["text_coverage"]["failed_or_incomplete"].as_str(),
        Some("1")
    );
    assert_eq!(text["receipt"]["certainty"].as_str(), Some("incomplete"));
    assert!(
        text["rows"][0]["evidence"]
            .as_array()
            .unwrap()
            .iter()
            .any(|span| span["basis"].as_str() == Some("decoded_json_scalar")
                && span["coarse"].as_bool() == Some(true))
    );
    let from = sparrow_core::format_instant(received).unwrap();
    let before = sparrow_core::format_instant(received + 1).unwrap();
    let cli_keys = cli(
        endpoint,
        &[
            "keys",
            "--source",
            "synthetic-rpc",
            "--received-from",
            &from,
            "--received-before",
            &before,
        ],
    );
    let rows = cli_keys.get("rows").unwrap().as_array().unwrap();
    let x = rows
        .iter()
        .find(|row| row.get("path").unwrap().as_str() == Some("/x"))
        .unwrap();
    assert_eq!(x.get("occurrences").unwrap().as_str(), Some("2"));
    assert_eq!(
        cli_keys
            .get("receipt")
            .unwrap()
            .get("certainty")
            .unwrap()
            .as_str(),
        Some("incomplete")
    );
    let cli_values = cli(
        endpoint,
        &[
            "values",
            "--path",
            "/message",
            "--kind",
            "string",
            "--decoded",
            "hello world",
        ],
    );
    assert_eq!(cli_values.get("rows").unwrap().as_array().unwrap().len(), 1);
    assert_eq!(
        cli_values
            .get("rows")
            .unwrap()
            .item(0)
            .unwrap()
            .get("record_id")
            .unwrap()
            .as_str(),
        Some(first_record.as_str())
    );
    let limited = cli(endpoint, &["values", "--limit", "1"]);
    assert_eq!(
        limited
            .get("receipt")
            .unwrap()
            .get("execution")
            .unwrap()
            .as_str(),
        Some("complete")
    );
    assert_eq!(limited["rows"].as_array().unwrap().len(), 1);
    assert_eq!(limited["page"]["has_more"].as_bool(), Some(true));
    assert!(limited["page"]["next_cursor"].as_str().is_some());
    let excluded = cli(endpoint, &["keys", "--source", "unrelated-source"]);
    assert!(excluded.get("rows").unwrap().as_array().unwrap().is_empty());
    let invalid = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .args(endpoint_args(endpoint))
        .args(["keys", "--decoded", "hello"])
        .admitted_output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(invalid.stdout.is_empty());
    let mut request = client.values_search_request();
    let mut query = request.get().init_query();
    query.reborrow().init_path().set_value("/message");
    query.reborrow().init_decoded().set_value("hello world");
    let mut scope = query.init_scope();
    scope.set_schema_version(sparrow_client::SCHEMA_VERSION);
    scope.init_received_before().set_unix_millis(u64::MAX);
    let response = request.send().promise.await.unwrap();
    let values = match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(value) => value.unwrap(),
        wire::result::Error(e) => panic!("values: {:?}", e.unwrap().get_message()),
    };
    assert_eq!(values.get_rows().unwrap().len(), 1);
    assert_eq!(
        values
            .get_rows()
            .unwrap()
            .get(0)
            .get_record_id()
            .unwrap()
            .to_str()
            .unwrap(),
        first_record
    );
    let mut request = client.artifact_get_request();
    let mut evidence = request.get().init_artifact();
    evidence.set_store_id("wrong-store");
    evidence.set_id(&id);
    let response = request.send().promise.await.unwrap();
    match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Error(error) => assert_eq!(
            error.unwrap().get_code().unwrap().to_str().unwrap(),
            "STORE_MISMATCH"
        ),
        wire::result::Ok(_) => panic!("accepted evidence from a different store"),
    }
    let mut request = client.pin_request();
    let mut input = request.get().init_request();
    input.set_request_id("rpc-pin-v1");
    input.set_name("case");
    input.set_days(1);
    let mut target = input.init_targets(1).get(0);
    target.set_store_id(&store);
    target.set_record(&first_record);
    let response = request.send().promise.await.unwrap();
    let pin = match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(pin) => pin.unwrap(),
        wire::result::Error(error) => panic!("pin: {:?}", error.unwrap().get_message()),
    };
    let pin_id = pin.get_id().unwrap().to_str().unwrap().to_owned();
    assert_eq!(pin.get_members().unwrap().len(), 1);
    let mut request = client.pin_renew_request();
    let mut input = request.get().init_request();
    input.set_store_id(&store);
    input.set_request_id("rpc-renew-v1");
    input.set_pin_id(&pin_id);
    input.set_days(2);
    input.init_expected_revision().set_value(1);
    let response = request.send().promise.await.unwrap();
    let renewed = match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(value) => value.unwrap(),
        wire::result::Error(error) => panic!("renewal: {:?}", error.unwrap().get_message()),
    };
    assert_eq!(renewed.get_revision(), 2);
    assert_eq!(renewed.get_id().unwrap().to_str().unwrap(), pin_id);
    assert_eq!(
        renewed.get_request_id().unwrap().to_str().unwrap(),
        "rpc-renew-v1"
    );
    assert_eq!(renewed.get_durability().unwrap(), wire::Durability::Durable);
    assert!(
        renewed.get_expires_at().unwrap().get_unix_millis()
            >= pin.get_expires_at().unwrap().get_unix_millis()
    );
    assert_eq!(renewed.get_members().unwrap().len(), 1);
    let cli_receipt = cli(
        endpoint,
        &["pin-renew", "rpc-renew-v1", &store, &pin_id, "2", "1"],
    );
    assert_eq!(cli_receipt["revision"].as_str(), Some("2"));
    assert_eq!(
        cli_receipt["expires_at"].as_str(),
        Some(
            sparrow_core::format_instant(renewed.get_expires_at().unwrap().get_unix_millis())
                .unwrap()
                .as_str()
        )
    );
    let mut previous = None;
    for _ in 0..2 {
        let mut request = client.pin_release_request();
        let mut input = request.get().init_request();
        input.set_store_id(&store);
        input.set_request_id("rpc-release-v1");
        input.set_pin_id(&pin_id);
        let response = request.send().promise.await.unwrap();
        let release = match response
            .get()
            .unwrap()
            .get_result()
            .unwrap()
            .which()
            .unwrap()
        {
            wire::result::Ok(release) => release.unwrap(),
            wire::result::Error(error) => panic!("release: {:?}", error.unwrap().get_message()),
        };
        let released_at = release.get_released_at().unwrap().get_unix_millis();
        if let Some(previous) = previous {
            assert_eq!(released_at, previous);
        }
        previous = Some(released_at);
        assert_eq!(release.get_pin_id().unwrap().to_str().unwrap(), pin_id);
    }
    let mut request = client.pin_request();
    let mut input = request.get().init_request();
    input.set_request_id("rpc-rejected-v1");
    input.set_name("invalid");
    input.set_days(1);
    let mut targets = input.init_targets(2);
    let mut target = targets.reborrow().get(0);
    target.set_store_id(&store);
    target.set_record(&first_record);
    let mut target = targets.get(1);
    target.set_store_id(&store);
    target.set_record("record:unknown");
    let response = request.send().promise.await.unwrap();
    match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Error(error) => assert_eq!(
            error.unwrap().get_code().unwrap().to_str().unwrap(),
            "NOT_FOUND"
        ),
        wire::result::Ok(_) => panic!("published partially valid pin"),
    }
    let response = client.status_request().send().promise.await.unwrap();
    match response
        .get()
        .unwrap()
        .get_result()
        .unwrap()
        .which()
        .unwrap()
    {
        wire::result::Ok(status) => assert_eq!(status.unwrap().get_active_pins(), 0),
        wire::result::Error(error) => panic!(
            "status after rejected pin: {:?}",
            error.unwrap().get_message()
        ),
    }
    mcp_exercise(endpoint, &store, &id, &first_record, bytes).await;
    (store, id, first_record)
}

pub(crate) struct Mcp {
    pub(crate) child: tokio::process::Child,
    pub(crate) input: Option<tokio::process::ChildStdin>,
    pub(crate) output: tokio::io::BufReader<tokio::process::ChildStdout>,
}

impl Mcp {
    pub(crate) fn start(socket: impl AsRef<std::ffi::OsStr>) -> Self {
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
            .args(endpoint_args(socket))
            .args(["mcp", "--stdio"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .admitted_spawn()
            .unwrap();
        let input = child.stdin.take();
        let output = tokio::io::BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            input,
            output,
        }
    }
    pub(crate) async fn send(&mut self, value: purrdf_lex::json::Value) {
        use tokio::io::AsyncWriteExt;
        let message = format!("{}\n", purrdf_lex::json::write_compact(&value));
        self.input
            .as_mut()
            .unwrap()
            .write_all(message.as_bytes())
            .await
            .unwrap();
    }
    pub(crate) async fn receive(&mut self) -> purrdf_lex::json::Value {
        use tokio::io::AsyncBufReadExt;
        let mut bytes = Vec::new();
        let length = tokio::time::timeout(HANG_GUARD, self.output.read_until(b'\n', &mut bytes))
            .await
            .expect("MCP response timeout")
            .unwrap();
        assert!(length > 0, "MCP closed stdout before responding");
        purrdf_lex::json::read_slice(&bytes, purrdf_lex::json::Limits::default()).unwrap()
    }
    pub(crate) async fn call(
        &mut self,
        id: u64,
        method: &str,
        params: purrdf_lex::json::Value,
    ) -> purrdf_lex::json::Value {
        self.send(
            purrdf_lex::json::Object::new()
                .with("jsonrpc", "2.0")
                .with("id", id)
                .with("method", method)
                .with("params", params)
                .into(),
        )
        .await;
        let response = self.receive().await;
        assert_eq!(response["id"].as_u64(), Some(id));
        response
    }
    /// Close the child's input and wait for it to exit. The bound allows for a host that stalls
    /// on disk I/O while the child shuts down; a child that has not exited within it fails the
    /// test with its name, not with a bare timeout.
    pub(crate) async fn close(mut self, success: bool) {
        drop(self.input.take());
        let status = tokio::time::timeout(CHILD_EXIT_BOUND, self.child.wait())
            .await
            .unwrap_or_else(|_| {
                panic!("the RPC test child did not exit within {CHILD_EXIT_BOUND:?} of its input closing")
            })
            .expect("the RPC test child can be waited for");
        assert_eq!(status.success(), success);
    }
    pub(crate) async fn initialize(&mut self, id: u64) {
        use purrdf_lex::json::{Object, Value};
        let response = self
            .call(
                id,
                "initialize",
                Object::new()
                    .with("protocolVersion", "2025-11-25")
                    .with("capabilities", Object::new())
                    .with(
                        "clientInfo",
                        Object::new().with("name", "fixture").with("version", "1"),
                    )
                    .into(),
            )
            .await;
        assert_eq!(
            response["result"]["protocolVersion"].as_str(),
            Some("2025-11-25")
        );
        self.send(Value::from(
            Object::new()
                .with("jsonrpc", "2.0")
                .with("method", "notifications/initialized"),
        ))
        .await;
    }
    pub(crate) async fn tool(
        &mut self,
        id: u64,
        name: &str,
        arguments: purrdf_lex::json::Value,
    ) -> purrdf_lex::json::Value {
        use purrdf_lex::json::Object;
        self.call(
            id,
            "tools/call",
            Object::new()
                .with("name", name)
                .with("arguments", arguments)
                .into(),
        )
        .await["result"]
            .clone()
    }
}

pub(crate) async fn mcp_exercise(
    endpoint: impl AsRef<std::ffi::OsStr>,
    store: &str,
    artifact: &str,
    record: &str,
    bytes: &[u8],
) {
    let socket = endpoint.as_ref();
    use purrdf_lex::json::{Object, Value};
    let mut mcp = Mcp::start(socket);
    use tokio::io::AsyncWriteExt;
    mcp.input
        .as_mut()
        .unwrap()
        .write_all(b"{invalid}\n")
        .await
        .unwrap();
    assert_eq!(mcp.receive().await["error"]["code"].as_i64(), Some(-32700));
    let early = mcp.call(1, "tools/list", Object::new().into()).await;
    assert_eq!(early["error"]["code"].as_i64(), Some(-32000));
    mcp.initialize(2).await;
    let tools = mcp.call(3, "tools/list", Object::new().into()).await;
    let definitions = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(definitions.len(), 39);
    for (name, read_only) in [
        ("sparql_explain", true),
        ("correlate", true),
        ("retention_metrics", true),
        ("ingest_get", true),
        ("file_finish", false),
        ("file_finish_get", true),
        ("watch_handoff", false),
        ("watch_handoff_get", true),
        ("watch_claim_retire", false),
        ("result_release", false),
        ("syslog_listener_get", true),
        ("payload_lookup", true),
        ("records_tail", true),
    ] {
        assert_eq!(
            definitions
                .iter()
                .find(|tool| tool["name"].as_str() == Some(name))
                .unwrap()["annotations"]["readOnlyHint"]
                .as_bool(),
            Some(read_only)
        );
    }
    let metrics = mcp
        .tool(
            30,
            "retention_metrics",
            Object::new().with("store_id", store).into(),
        )
        .await;
    assert_eq!(metrics["isError"].as_bool(), Some(false));
    let metrics = &metrics["structuredContent"];
    let cli_metrics = cli(socket, &["retention-metrics", store]);
    for field in [
        "store_id",
        "live_records",
        "live_artifacts",
        "pinned_records",
        "pinned_artifacts",
        "oldest_received_at",
        "owned_payload_bytes",
        "live_payload_bytes",
        "pin_held_payload_bytes",
        "retirable_payload_bytes",
        "unclassified_payload_bytes",
        "payload_chunks",
        "visits",
    ] {
        assert_eq!(metrics[field], cli_metrics[field], "{field}");
    }
    assert_eq!(metrics["retirable_payload_bytes"].as_str(), Some("0"));
    assert_eq!(metrics["unclassified_payload_bytes"].as_str(), Some("0"));
    for (index, arguments, code) in [
        (
            31,
            Object::new().with("store_id", "store:other"),
            "STORE_MISMATCH",
        ),
        (
            32,
            Object::new()
                .with("store_id", store)
                .with("max_visits", 1_u32),
            "RESOURCE_LIMIT",
        ),
        (
            33,
            Object::new()
                .with("store_id", store)
                .with("catalog_bytes", 1_u32),
            "RESOURCE_LIMIT",
        ),
        (
            34,
            Object::new()
                .with("store_id", store)
                .with("payload_bytes", 1_u32),
            "RESOURCE_LIMIT",
        ),
        (
            35,
            Object::new()
                .with("store_id", store)
                .with("max_visits", 0_u32),
            "INVALID_ARGUMENT",
        ),
        (
            36,
            Object::new()
                .with("store_id", store)
                .with("catalog_bytes", Value::Null),
            "INVALID_ARGUMENT",
        ),
        (
            37,
            Object::new().with("store_id", store).with("advance", true),
            "INVALID_ARGUMENT",
        ),
    ] {
        let refused = mcp.tool(index, "retention_metrics", arguments.into()).await;
        assert_eq!(refused["isError"].as_bool(), Some(true));
        assert_eq!(
            refused["structuredContent"]["error"]["code"].as_str(),
            Some(code)
        );
    }
    assert_eq!(
        definitions
            .iter()
            .find(|tool| tool["name"].as_str() == Some("artifacts_list"))
            .unwrap()["annotations"]["readOnlyHint"]
            .as_bool(),
        Some(true)
    );
    assert!(
        definitions
            .iter()
            .any(|tool| tool["name"].as_str() == Some("sparql_query"))
    );
    assert_eq!(
        definitions
            .iter()
            .find(|tool| tool["name"].as_str() == Some("pin"))
            .unwrap()["annotations"]["readOnlyHint"]
            .as_bool(),
        Some(false)
    );
    let query = |name: &str, arguments: Value| {
        Object::new()
            .with("name", name)
            .with("arguments", arguments)
            .into()
    };
    let rdf = mcp
        .call(
            21,
            "tools/call",
            query(
                "rdf_inspect",
                Object::new()
                    .with("store_id", store)
                    .with("id", record)
                    .into(),
            ),
        )
        .await;
    assert_eq!(rdf["result"]["isError"].as_bool(), Some(false));
    let rdf = &rdf["result"]["structuredContent"];
    let cli_rdf = cli(socket, &["rdf", store, record]);
    for field in [
        "store_id",
        "record_id",
        "state",
        "metadata_graph",
        "content_graph",
        "primary_rows",
        "reifier_rows",
        "annotation_rows",
        "metadata_primary_rows",
        "diagnostic",
    ] {
        assert_eq!(rdf[field], cli_rdf[field]);
    }
    assert_eq!(rdf["state"].as_str(), Some("complete"));
    assert!(
        rdf["primary_rows"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 20
    );
    let context = mcp
        .call(
            17,
            "tools/call",
            query(
                "records_context",
                Object::new()
                    .with("store_id", store)
                    .with("id", record)
                    .with("before", 10_u64)
                    .with("after", 10_u64)
                    .into(),
            ),
        )
        .await;
    assert_eq!(context["result"]["isError"].as_bool(), Some(false));
    let context = &context["result"]["structuredContent"];
    let cli_context = cli(
        socket,
        &["context", store, record, "--before", "10", "--after", "10"],
    );
    for key in [
        "anchor",
        "before",
        "after",
        "ordering",
        "continuity_unknown",
    ] {
        assert_eq!(context[key], cli_context[key]);
    }
    assert_eq!(context["anchor"]["record_id"].as_str(), Some(record));
    assert_eq!(context["ordering"].as_str(), Some("received_at_record_id"));
    assert_eq!(context["continuity_unknown"].as_bool(), Some(true));
    for output in [context, &cli_context] {
        let receipt = &output["receipt"];
        assert!(
            receipt["snapshot_id"]
                .as_str()
                .unwrap()
                .starts_with("context-read:")
        );
        assert_eq!(receipt["as_of"], receipt["membership_at"]);
        assert_eq!(receipt["execution_status"].as_str(), Some("complete"));
        assert!(receipt["stop_reason"].is_null() && receipt["native_governor"].is_null());
        assert_eq!(receipt["has_more"].as_bool(), Some(false));
        assert!(receipt["next_cursor"].is_null());
        assert_eq!(
            receipt["limits"]["catalog_bytes"].as_str(),
            Some("33554432")
        );
        assert_eq!(receipt["limits"]["response_bytes"].as_str(), Some("262144"));
        assert_eq!(receipt["limits"]["requested_before"].as_u64(), Some(10));
        assert_eq!(receipt["limits"]["requested_after"].as_u64(), Some(10));
        assert_eq!(
            receipt["profile_ids"][0]["id"].as_str(),
            Some(sparrow_core::CONTEXT_CAPTURE_PROFILE)
        );
    }
    assert_ne!(
        context["receipt"]["snapshot_id"],
        cli_context["receipt"]["snapshot_id"]
    );

    let neighbors: Vec<_> = ["before", "after"]
        .into_iter()
        .flat_map(|side| context[side]["rows"].as_array().unwrap())
        .collect();
    assert_eq!(neighbors.len(), 1);
    assert!(
        neighbors
            .iter()
            .all(|r| r["artifact_id"].as_str() == Some(artifact))
    );
    let mismatch = mcp
        .call(
            18,
            "tools/call",
            query(
                "records_context",
                Object::new()
                    .with("store_id", "store:another")
                    .with("id", record)
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        mismatch["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("STORE_MISMATCH")
    );
    let invalid_context = mcp
        .call(
            19,
            "tools/call",
            query(
                "records_context",
                Object::new()
                    .with("store_id", store)
                    .with("id", record)
                    .with("ordering", "event_time")
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        invalid_context["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("INVALID_ARGUMENT")
    );
    let limited_context = mcp
        .call(
            20,
            "tools/call",
            query(
                "records_context",
                Object::new()
                    .with("store_id", store)
                    .with("id", record)
                    .with("scan_budget", 1_u64)
                    .into(),
            ),
        )
        .await;
    assert_eq!(limited_context["result"]["isError"].as_bool(), Some(false));
    let anchor_only = cli(
        socket,
        &[
            "context", store, record, "--before", "0", "--after", "0", "--limit", "1",
        ],
    );
    assert!(anchor_only["before"]["rows"].as_array().unwrap().is_empty());
    assert!(anchor_only["after"]["rows"].as_array().unwrap().is_empty());
    let keys = mcp
        .call(
            4,
            "tools/call",
            query(
                "keys_list",
                Object::new().with("source", "synthetic-rpc").into(),
            ),
        )
        .await;
    assert_eq!(keys["result"]["isError"].as_bool(), Some(false));
    assert_eq!(
        keys["result"]["structuredContent"]["rows"],
        cli(socket, &["keys", "--source", "synthetic-rpc"])["rows"]
    );
    let text = mcp
        .call(
            5,
            "tools/call",
            query(
                "text_search",
                Object::new()
                    .with("source", "synthetic-rpc")
                    .with("text", "hello")
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        text["result"]["structuredContent"]["rows"],
        cli(socket, &["text", "hello", "--source", "synthetic-rpc"])["rows"]
    );
    assert_eq!(
        text["result"]["structuredContent"]["text_coverage"]["failed_or_incomplete"].as_str(),
        Some("1")
    );
    let predicates = Value::array([Object::new()
        .with("path", "/message")
        .with("decoded", "hello world")
        .with("parent_binding", "root")
        .with("parent_path", "")]);
    let predicate_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        predicate_file.path(),
        purrdf_lex::json::write_compact(&predicates),
    )
    .unwrap();
    let combined = mcp
        .call(
            40,
            "tools/call",
            query(
                "records_search",
                Object::new()
                    .with("source", "synthetic-rpc")
                    .with("text", "hello")
                    .with("fields", predicates.clone())
                    .into(),
            ),
        )
        .await;
    assert_eq!(combined["result"]["isError"].as_bool(), Some(false));
    let through_cli = cli(
        socket,
        &[
            "records",
            "--source",
            "synthetic-rpc",
            "--text",
            "hello",
            "--where-file",
            predicate_file.path().to_str().unwrap(),
        ],
    );
    assert_eq!(
        combined["result"]["structuredContent"]["rows"],
        through_cli["rows"]
    );
    assert_eq!(
        combined["result"]["structuredContent"]["text"]["rows"],
        through_cli["text"]["rows"]
    );
    assert_eq!(
        through_cli["rows"][0]["fields"][0]["bound_parent"].as_str(),
        Some("0")
    );
    assert_eq!(
        through_cli["text"]["ranking"]["documents"].as_str(),
        Some("1")
    );
    assert_eq!(
        through_cli["receipt"]["coverage"]["failed_json_records"].as_str(),
        Some("1")
    );
    let field_only = cli(
        socket,
        &[
            "records",
            "--source",
            "synthetic-rpc",
            "--where-file",
            predicate_file.path().to_str().unwrap(),
        ],
    );
    assert!(field_only["text"].is_null());
    assert_eq!(field_only["rows"], through_cli["rows"]);
    let strict = mcp
        .call(
            41,
            "tools/call",
            query(
                "records_search",
                Object::new()
                    .with("source", "synthetic-rpc")
                    .with("fields", predicates)
                    .with("require_complete_index", true)
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        strict["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("EVIDENCE_INCOMPLETE")
    );
    let invalid_time = mcp
        .call(
            42,
            "tools/call",
            query(
                "records_search",
                Object::new()
                    .with("event_from", "2026-10-01T00:00:00Z")
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        invalid_time["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("INVALID_ARGUMENT")
    );
    let defined = mcp
        .call(
            50,
            "tools/call",
            query(
                "source_time_define",
                Object::new()
                    .with("source", "rpc-events")
                    .with("path", "/t")
                    .with("representation", "rfc3339")
                    .into(),
            ),
        )
        .await;
    assert_eq!(defined["result"]["isError"].as_bool(), Some(false));
    let cli_profile = cli(socket, &["source-time", "rpc-events", "/t", "rfc3339"]);
    assert_eq!(defined["result"]["structuredContent"], cli_profile);
    assert_eq!(cli_profile["durability"].as_str(), Some("durable"));
    let gotten = mcp
        .call(
            51,
            "tools/call",
            query(
                "source_time_get",
                Object::new().with("source", "rpc-events").into(),
            ),
        )
        .await;
    assert_eq!(
        gotten["result"]["structuredContent"],
        cli(socket, &["source-time-get", "rpc-events"])
    );
    assert_eq!(
        gotten["result"]["structuredContent"]["profile"],
        cli_profile
    );
    let conflict = mcp
        .call(
            52,
            "tools/call",
            query(
                "source_time_define",
                Object::new()
                    .with("source", "rpc-events")
                    .with("path", "/t")
                    .with("representation", "unix_seconds")
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        conflict["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("CONFLICT")
    );
    let fixture = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(fixture.path(), b"{\"t\":\"1970-01-01T00:00:02Z\",\"message\":\"failed\"}\n{\"t\":\"1970-01-01T00:00:01Z\",\"message\":\"failed\"}\n{\"t\":\"1970-01-01T00:00:03Z\",\"t\":\"1970-01-01T00:00:03Z\"}\n{\"message\":\"unknown\"}\n").unwrap();
    cli(
        socket,
        &[
            "ingest",
            "rpc-events-input",
            "rpc-events",
            "jsonl",
            fixture.path().to_str().unwrap(),
        ],
    );
    let event_args = Object::new()
        .with("source", "rpc-events")
        .with("event_from", "1970-01-01T00:00:01Z")
        .with("event_before", "1970-01-01T00:00:02Z")
        .with("text", "failed");
    let events = mcp
        .call(53, "tools/call", query("records_search", event_args.into()))
        .await;
    assert_eq!(events["result"]["isError"].as_bool(), Some(false));
    let event_cli = cli(
        socket,
        &[
            "records",
            "--source",
            "rpc-events",
            "--text",
            "failed",
            "--event-from",
            "1970-01-01T00:00:01Z",
            "--event-before",
            "1970-01-01T00:00:02Z",
        ],
    );
    let event_mcp = &events["result"]["structuredContent"];
    assert_eq!(event_mcp["rows"], event_cli["rows"]);
    assert_eq!(event_mcp["text"]["rows"], event_cli["text"]["rows"]);
    assert_eq!(event_cli["event_coverage"]["unknown"].as_str(), Some("2"));
    // The later source time and both receipt-time fallbacks (received now) lie outside.
    assert_eq!(
        event_cli["event_coverage"]["outside_interval"].as_str(),
        Some("3")
    );
    assert_eq!(event_cli["time_basis"].as_str(), Some("event_time"));
    assert_eq!(event_cli["event_time_fallback"].as_str(), Some("0"));
    assert_eq!(
        event_cli["rows"][0]["event_time"]["instant"].as_str(),
        Some("1970-01-01T00:00:01Z")
    );
    assert_eq!(
        event_cli["rows"][0]["event_time"]["basis"].as_str(),
        Some("source")
    );
    let now = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let fallback_cli = cli(
        socket,
        &[
            "records",
            "--source",
            "rpc-events",
            "--event-from",
            &sparrow_core::format_instant(now - 3_600_000).unwrap(),
            "--event-before",
            &sparrow_core::format_instant(now + 3_600_000).unwrap(),
        ],
    );
    assert_eq!(fallback_cli["event_time_fallback"].as_str(), Some("2"));
    for row in fallback_cli["rows"].as_array().unwrap() {
        let event = &row["event_time"];
        assert_eq!(event["basis"].as_str(), Some("receipt"));
        assert_eq!(event["state"].as_str(), Some("unknown"));
        assert_eq!(event["fallback_instant"], row["received_at"]);
        assert!(event["instant"].is_null());
        assert!(event["reason"].as_str().is_some());
    }
    assert_eq!(
        event_cli["text"]["ranking"]["documents"].as_str(),
        Some("1")
    );
    assert_eq!(
        event_cli["rows"][0]["event_time"]["profile_id"],
        cli_profile["profile_id"]
    );
    let values = mcp
        .call(
            6,
            "tools/call",
            query(
                "values_search",
                Object::new()
                    .with("path", "/message")
                    .with("decoded", "hello world")
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        values["result"]["structuredContent"]["rows"][0]["record_id"].as_str(),
        Some(record)
    );
    let raw = mcp
        .call(
            7,
            "tools/call",
            query(
                "bytes_read",
                Object::new()
                    .with("store_id", store)
                    .with("id", artifact)
                    .with("offset", "0")
                    .with("length", bytes.len() as u64)
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        raw["result"]["structuredContent"]["data"].as_str(),
        Some(purrdf::xsd::canonical_base64(bytes).as_str())
    );
    let invalid = mcp
        .call(
            8,
            "tools/call",
            query(
                "keys_list",
                Object::new().with("event_time", "guessed").into(),
            ),
        )
        .await;
    assert_eq!(invalid["result"]["isError"].as_bool(), Some(true));
    assert_eq!(
        invalid["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("INVALID_ARGUMENT")
    );
    let mismatch = mcp
        .call(
            9,
            "tools/call",
            query(
                "record_get",
                Object::new()
                    .with("store_id", "wrong-store")
                    .with("id", record)
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        mismatch["result"]["structuredContent"]["error"]["code"].as_str(),
        Some("STORE_MISMATCH")
    );
    assert_eq!(
        mismatch["result"]["structuredContent"]["error"]["retryable"].as_bool(),
        Some(false)
    );
    let pin = mcp
        .call(
            10,
            "tools/call",
            query(
                "pin",
                Object::new()
                    .with("store_id", store)
                    .with("request_id", "mcp-pin-v1")
                    .with("name", "mcp-case")
                    .with("targets", Value::array([record]))
                    .with("days", 1_u64)
                    .into(),
            ),
        )
        .await;
    assert_eq!(pin["result"]["isError"].as_bool(), Some(false));
    let pin_id = pin["result"]["structuredContent"]["pin_id"]
        .as_str()
        .unwrap();
    assert_eq!(
        cli(
            socket,
            &["pin", "mcp-pin-v1", store, "mcp-case", "1", record]
        ),
        pin["result"]["structuredContent"]
    );
    for (args, code) in [
        (
            vec![
                "pin",
                "cli-invalid-store",
                "store:foreign",
                "foreign",
                "1",
                record,
            ],
            "STORE_MISMATCH",
        ),
        (
            vec!["pin", "cli-invalid-days", store, "zero", "0", record],
            "INVALID_ARGUMENT",
        ),
        (
            vec!["pin", "mcp-pin-v1", store, "changed", "1", record],
            "CONFLICT",
        ),
        (
            vec![
                "pin",
                "cli-invalid-target",
                store,
                "target",
                "1",
                "not-evidence",
            ],
            "INVALID_ARGUMENT",
        ),
    ] {
        let rejected = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
            .args(endpoint_args(socket))
            .args(args)
            .admitted_output()
            .unwrap();
        assert!(!rejected.status.success() && rejected.stdout.is_empty());
        assert!(String::from_utf8_lossy(&rejected.stderr).contains(code));
    }
    let cli_renewal = cli(
        socket,
        &["pin-renew", "mcp-renew-v1", store, pin_id, "2", "1"],
    );
    let renewed = mcp
        .call(
            30,
            "tools/call",
            query(
                "pin_renew",
                Object::new()
                    .with("store_id", store)
                    .with("request_id", "mcp-renew-v1")
                    .with("pin_id", pin_id)
                    .with("days", 2_u64)
                    .with("expected_revision", "1")
                    .into(),
            ),
        )
        .await;
    assert_eq!(renewed["result"]["isError"].as_bool(), Some(false));
    assert_eq!(renewed["result"]["structuredContent"], cli_renewal);
    assert_eq!(cli_renewal["revision"].as_str(), Some("2"));
    assert_eq!(cli_renewal["direct_member_count"].as_str(), Some("1"));
    assert_eq!(cli_renewal["durability"].as_str(), Some("durable"));
    for (call_id, arguments, code) in [
        (
            31,
            Object::new()
                .with("store_id", store)
                .with("request_id", "mcp-renew-v1")
                .with("pin_id", pin_id)
                .with("days", 3_u64)
                .with("expected_revision", "1"),
            "CONFLICT",
        ),
        (
            32,
            Object::new()
                .with("store_id", "wrong-store")
                .with("request_id", "mcp-renew-other")
                .with("pin_id", pin_id)
                .with("days", 2_u64),
            "STORE_MISMATCH",
        ),
        (
            33,
            Object::new()
                .with("store_id", store)
                .with("request_id", "mcp-renew-other")
                .with("pin_id", pin_id)
                .with("days", 2_u64)
                .with("expected_revision", 1_u64),
            "INVALID_ARGUMENT",
        ),
    ] {
        let response = mcp
            .call(call_id, "tools/call", query("pin_renew", arguments.into()))
            .await;
        assert_eq!(response["result"]["isError"].as_bool(), Some(true));
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"].as_str(),
            Some(code)
        );
    }
    let release = mcp
        .call(
            11,
            "tools/call",
            query(
                "pin_release",
                Object::new()
                    .with("store_id", store)
                    .with("request_id", "mcp-release-v1")
                    .with("pin_id", pin_id)
                    .into(),
            ),
        )
        .await;
    assert_eq!(release["result"]["isError"].as_bool(), Some(false));
    assert_eq!(
        cli(socket, &["pin-release", "mcp-release-v1", store, pin_id]),
        release["result"]["structuredContent"]
    );
    let retry = mcp
        .call(
            12,
            "tools/call",
            query(
                "pin_release",
                Object::new()
                    .with("store_id", store)
                    .with("request_id", "mcp-release-v1")
                    .with("pin_id", pin_id)
                    .into(),
            ),
        )
        .await;
    assert_eq!(
        release["result"]["structuredContent"],
        retry["result"]["structuredContent"]
    );
    let capabilities = mcp
        .call(
            13,
            "tools/call",
            query("capabilities", Object::new().into()),
        )
        .await;
    assert_eq!(
        capabilities["result"]["structuredContent"]["status"]["store_id"].as_str(),
        Some(store)
    );
    assert_eq!(
        capabilities["result"]["structuredContent"]["status"]["schema_version"].as_u64(),
        Some(u64::from(sparrow_client::SCHEMA_VERSION))
    );
    let unknown = mcp
        .call(
            14,
            "tools/call",
            query("unsupported_query", Object::new().into()),
        )
        .await;
    assert_eq!(unknown["error"]["code"].as_i64(), Some(-32602));
    let precision = mcp
        .call(9007199254740993, "ping", Object::new().into())
        .await;
    assert_eq!(precision["id"].as_u64(), Some(9007199254740993));
    let null_limit = mcp
        .call(
            15,
            "tools/call",
            query("keys_list", Object::new().with("limit", Value::Null).into()),
        )
        .await;
    assert_eq!(null_limit["result"]["isError"].as_bool(), Some(true));
    let unknown_list_field = mcp
        .call(
            16,
            "tools/list",
            Object::new().with("unexpected", true).into(),
        )
        .await;
    assert_eq!(unknown_list_field["error"]["code"].as_i64(), Some(-32602));
    mcp.close(true).await;
}

pub(crate) async fn mcp_pin_pages(
    socket: &Path,
    store: &str,
    artifact: &str,
    record: &str,
) -> String {
    use purrdf_lex::json::{Object, Value};
    let mut mcp = Mcp::start(socket);
    mcp.initialize(1).await;
    let created = mcp
        .tool(
            2,
            "pin",
            Object::new()
                .with("store_id", store)
                .with("request_id", "page-case-create")
                .with("name", "page-case")
                .with("targets", Value::array([artifact, record]))
                .with("days", 2_u64)
                .into(),
        )
        .await;
    assert_eq!(created["isError"].as_bool(), Some(false));
    let old_id = created["structuredContent"]["pin_id"].as_str().unwrap();
    let input = Object::new()
        .with("store_id", store)
        .with("name", "page-case")
        .with("page_size", 1_u64);
    let first = mcp.tool(3, "pin_get", input.clone().into()).await;
    assert_eq!(first["isError"].as_bool(), Some(false));
    let first = &first["structuredContent"];
    let cursor = first["next_cursor"].as_str().unwrap().to_owned();
    assert_eq!(first["total_items"].as_str(), Some("2"));
    assert_eq!(first["has_more"].as_bool(), Some(true));
    assert_eq!(first["members"].as_array().unwrap().len(), 1);
    assert_eq!(first["answer_certainty"].as_str(), Some("exact"));
    let release = mcp
        .tool(
            4,
            "pin_release",
            Object::new()
                .with("store_id", store)
                .with("request_id", "page-case-release")
                .with("pin_id", old_id)
                .into(),
        )
        .await;
    assert_eq!(release["isError"].as_bool(), Some(false));
    let replacement = mcp
        .tool(
            5,
            "pin",
            Object::new()
                .with("store_id", store)
                .with("request_id", "page-case-replace")
                .with("name", "page-case")
                .with("targets", Value::array([record]))
                .with("days", 2_u64)
                .into(),
        )
        .await;
    let replacement_id = replacement["structuredContent"]["pin_id"].as_str().unwrap();
    assert_ne!(replacement_id, old_id);
    let cli_page = cli(
        socket,
        &[
            "pin-get",
            store,
            "--name",
            "page-case",
            "--page-size",
            "1",
            "--cursor",
            &cursor,
        ],
    );
    let second = mcp
        .tool(
            6,
            "pin_get",
            input.clone().with("cursor", cursor.clone()).into(),
        )
        .await;
    assert_eq!(second["structuredContent"], cli_page);
    assert_eq!(cli_page["snapshot_id"], first["snapshot_id"]);
    assert_eq!(cli_page["as_of"], first["as_of"]);
    assert_eq!(cli_page["lease_expires_at"], first["lease_expires_at"]);
    assert_eq!(cli_page["pin"]["pin_id"].as_str(), Some(old_id));
    assert_eq!(cli_page["members"], Value::array([record]));
    assert_eq!(cli_page["has_more"].as_bool(), Some(false));
    assert_eq!(cli_page["execution_status"].as_str(), Some("complete"));
    let current = mcp.tool(7, "pin_get", input.clone().into()).await;
    assert_eq!(
        current["structuredContent"]["pin"]["pin_id"].as_str(),
        Some(replacement_id)
    );
    let other = mcp
        .tool(
            8,
            "pin",
            Object::new()
                .with("store_id", store)
                .with("request_id", "page-other-create")
                .with("name", "page-other")
                .with("targets", Value::array([artifact]))
                .with("days", 2_u64)
                .into(),
        )
        .await;
    let other_id = other["structuredContent"]["pin_id"].as_str().unwrap();
    let listed = mcp
        .tool(
            9,
            "pins_list",
            Object::new()
                .with("store_id", store)
                .with("page_size", 1_u64)
                .into(),
        )
        .await;
    assert_eq!(listed["isError"].as_bool(), Some(false));
    let listed = &listed["structuredContent"];
    assert_eq!(listed["total_items"].as_str(), Some("2"));
    let list_cursor = listed["next_cursor"].as_str().unwrap();
    let refused = mcp
        .tool(
            10,
            "pins_list",
            Object::new()
                .with("store_id", store)
                .with("scan_budget", 1_u64)
                .into(),
        )
        .await;
    assert_eq!(
        refused["structuredContent"]["error"]["code"].as_str(),
        Some("RESOURCE_LIMIT")
    );
    for (id, request, pin) in [
        (11, "page-replacement-release", replacement_id),
        (12, "page-other-release", other_id),
    ] {
        assert_eq!(
            mcp.tool(
                id,
                "pin_release",
                Object::new()
                    .with("store_id", store)
                    .with("request_id", request)
                    .with("pin_id", pin)
                    .into()
            )
            .await["isError"]
                .as_bool(),
            Some(false)
        );
    }
    let list_page = cli(
        socket,
        &["pins", store, "--page-size", "1", "--cursor", list_cursor],
    );
    let list_again = mcp
        .tool(
            13,
            "pins_list",
            Object::new()
                .with("store_id", store)
                .with("page_size", 1_u64)
                .with("cursor", list_cursor)
                .into(),
        )
        .await;
    assert_eq!(list_again["structuredContent"], list_page);
    let mut ids = [
        listed["rows"][0]["pin_id"].as_str().unwrap(),
        list_page["rows"][0]["pin_id"].as_str().unwrap(),
    ];
    ids.sort();
    let mut expected = [replacement_id, other_id];
    expected.sort();
    assert_eq!(ids, expected);
    for (id, name, arguments, code) in [
        (
            14,
            "pins_list",
            Object::new()
                .with("store_id", store)
                .with("page_size", 1_u64)
                .with("cursor", cursor.clone()),
            "CONFLICT",
        ),
        (
            15,
            "pin_get",
            Object::new()
                .with("store_id", store)
                .with("pin_id", old_id)
                .with("page_size", 1_u64)
                .with("cursor", cursor.clone()),
            "CONFLICT",
        ),
        (
            16,
            "pin_get",
            input.clone().with("pin_id", old_id),
            "INVALID_ARGUMENT",
        ),
        (
            17,
            "pin_get",
            input.clone().with("store_id", "wrong-store"),
            "STORE_MISMATCH",
        ),
    ] {
        let result = mcp.tool(id, name, arguments.into()).await;
        assert_eq!(result["isError"].as_bool(), Some(true));
        assert_eq!(
            result["structuredContent"]["error"]["code"].as_str(),
            Some(code)
        );
    }
    assert_eq!(
        cli(socket, &["pins", store])["total_items"].as_str(),
        Some("0")
    );
    mcp.close(true).await;
    cursor
}

/// Define a receipt-independent log time profile for `source`: the first token of each line is its
/// RFC 3339 event time.
pub(crate) fn walk_define(endpoint: &str, directory: &std::path::Path, source: &str) {
    use purrdf_lex::json::{self, Object};
    let definition = Object::new()
        .with("source", source)
        .with("representation", "rfc3339")
        .with(
            "log_capture",
            Object::new()
                .with("pattern", "([^ ]+) .*")
                .with("group", 1_u32)
                .with("flags", "s"),
        );
    let file = directory.join(format!("{source}-time-profile.json"));
    std::fs::write(&file, json::write_compact(&definition.clone().into())).unwrap();
    cli(endpoint, &["source-time-define", file.to_str().unwrap()]);
}

/// Ingest log lines for `source` as one artifact, so their receipts follow earlier ingests.
pub(crate) fn walk_ingest(
    endpoint: &str,
    directory: &std::path::Path,
    source: &str,
    name: &str,
    lines: &[String],
) {
    let input = directory.join(format!("{name}.log"));
    let mut text = lines.join("\n");
    text.push('\n');
    std::fs::write(&input, text).unwrap();
    cli(
        endpoint,
        &["ingest", name, source, "log", input.to_str().unwrap()],
    );
}

/// Records of `source` whose event time is inside the walk window, in one page with a scan budget.
pub(crate) fn walk_query(
    endpoint: &str,
    source: &str,
    budget: &str,
    cursor: Option<&str>,
) -> purrdf_lex::json::Value {
    let mut args = vec![
        "records",
        "--source",
        source,
        "--event-from",
        "2026-10-07T03:00:00Z",
        "--event-before",
        "2026-10-07T03:01:00Z",
        "--page-size",
        "100",
        "--scan-budget",
        budget,
    ];
    if let Some(cursor) = cursor {
        args.extend(["--cursor", cursor]);
    }
    cli(endpoint, &args)
}

pub(crate) fn walk_ids(value: &purrdf_lex::json::Value) -> Vec<String> {
    value["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["record_id"].as_str().unwrap().to_owned())
        .collect()
}

/// Two sources in one store: 30 background records received first, then 4 target records whose
/// event times are inside the walk window. The walk from the window start visits the background
/// records first, so a small scan budget must end the walk before the targets.
pub(crate) fn walk_fixture(directory: &std::path::Path, endpoint: &str) -> Vec<String> {
    walk_define(endpoint, directory, "walk-bg");
    walk_define(endpoint, directory, "walk-target");
    let background: Vec<String> = (0..30)
        .map(|i| format!("2026-10-06T01:00:{i:02}Z bg-{i}"))
        .collect();
    walk_ingest(endpoint, directory, "walk-bg", "walk-bg-input", &background);
    let target: Vec<String> = (0..4)
        .map(|i| format!("2026-10-07T03:00:{i:02}Z target-{i}"))
        .collect();
    walk_ingest(
        endpoint,
        directory,
        "walk-target",
        "walk-target-input",
        &target,
    );
    let answer = walk_query(endpoint, "walk-target", "1000", None);
    let mut ids = walk_ids(&answer);
    ids.sort();
    assert_eq!(ids.len(), 4, "the unbudgeted walk must find every target");
    ids
}

/// One record whose event time is `start + 10 s`, ingested now, so its receipt precedes an
/// event window that starts at `start`.
pub(crate) fn early_fixture(endpoint: &str, directory: &std::path::Path, source: &str, start: u64) {
    walk_define(endpoint, directory, source);
    let line = format!(
        "{} {source}-target",
        sparrow_core::format_instant(start + 10_000).unwrap()
    );
    walk_ingest(
        endpoint,
        directory,
        source,
        &format!("{source}-input"),
        &[line],
    );
}

pub(crate) fn early_query(endpoint: &str, source: &str, start: u64) -> purrdf_lex::json::Value {
    let from = sparrow_core::format_instant(start).unwrap();
    let before = sparrow_core::format_instant(start + 60_000).unwrap();
    cli(
        endpoint,
        &[
            "records",
            "--source",
            source,
            "--event-from",
            &from,
            "--event-before",
            &before,
            "--page-size",
            "100",
            "--scan-budget",
            "1000",
        ],
    )
}

/// Run the CLI expecting failure and return its standard error.
pub(crate) fn cli_failure(socket: &str, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .args(endpoint_args(socket))
        .args(args)
        .admitted_output()
        .unwrap();
    assert!(!output.status.success(), "CLI unexpectedly succeeded");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

pub(crate) fn cli(socket: impl AsRef<std::ffi::OsStr>, args: &[&str]) -> purrdf_lex::json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .args(endpoint_args(socket))
        .args(args)
        .admitted_output()
        .unwrap();
    assert!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    purrdf_lex::json::read_slice(&output.stdout, purrdf_lex::json::Limits::default()).unwrap()
}

/// A delivered live artifact continuation retires the handle it continued, so
/// each surface continues its own first page and the spent cursor then expires.
pub(crate) async fn live_artifact_continuations(
    socket: &std::path::Path,
    client: &sparrow_client::Client,
    mcp: &mut Mcp,
    args: &[&str],
) {
    use purrdf_lex::json::Object;
    let id = args[1];
    let mut continued = Vec::new();
    for surface in 0_u64..4 {
        let first = cli(socket, args);
        let snapshot = first["snapshot_id"].as_str().unwrap().to_owned();
        let cursor = first["next_cursor"].as_str().unwrap().to_owned();
        let (rows, next_snapshot) = match surface {
            0 | 1 => {
                let next = if surface == 0 {
                    let mut repeat = args.to_vec();
                    repeat.extend(["--cursor", cursor.as_str()]);
                    cli(socket, &repeat)
                } else {
                    let next = cli(socket, &["result-next", id, &cursor]);
                    assert_eq!(next["operation"].as_str(), Some("artifacts_list"));
                    next
                };
                (next["rows"].clone(), next["snapshot_id"].clone())
            }
            2 => {
                let reply = mcp
                    .tool(
                        300 + surface,
                        "result_next",
                        Object::new()
                            .with("store_id", id)
                            .with("cursor", cursor.as_str())
                            .into(),
                    )
                    .await;
                assert!(!reply["isError"].as_bool().unwrap());
                let next = &reply["structuredContent"];
                (next["rows"].clone(), next["snapshot_id"].clone())
            }
            _ => {
                let mut call = client.capability().result_next_request();
                let mut query = call.get().init_query();
                query.set_store_id(id);
                query.set_schema_version(sparrow_client::SCHEMA_VERSION);
                query.set_cursor(&cursor);
                let response = call.send().promise.await.unwrap();
                let page = match response
                    .get()
                    .unwrap()
                    .get_result()
                    .unwrap()
                    .which()
                    .unwrap()
                {
                    wire::result::Ok(page) => page.unwrap(),
                    wire::result::Error(error) => panic!("{:?}", error.unwrap().get_code()),
                };
                let wire::result_page::Artifacts(page) = page.which().unwrap() else {
                    panic!("artifact continuation");
                };
                let page = page.unwrap();
                let rows = page.get_rows().unwrap();
                assert_eq!(rows.len(), 1);
                let artifact = rows.get(0).get_id().unwrap().to_str().unwrap();
                let snapshot = page
                    .get_receipt()
                    .unwrap()
                    .get_snapshot_id()
                    .unwrap()
                    .to_str()
                    .unwrap();
                (
                    purrdf_lex::json::Value::from(artifact),
                    purrdf_lex::json::Value::from(snapshot),
                )
            }
        };
        assert_ne!(next_snapshot.as_str(), Some(snapshot.as_str()));
        continued.push(rows);
        let out = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
            .arg(socket)
            .args(["result-next", id, &cursor])
            .admitted_output()
            .unwrap();
        assert!(!out.status.success() && out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("RESULT_EXPIRED"));
        // The final continuation holds no handle, and delivery retired the first.
        for snapshot in [snapshot.as_str(), next_snapshot.as_str().unwrap()] {
            assert!(!client.release_result(snapshot).await.unwrap().released);
        }
    }
    for rows in &continued[1..3] {
        assert_eq!(rows, &continued[0]);
    }
    assert_eq!(
        continued[3].as_str(),
        continued[0][0]["artifact_id"].as_str()
    );
}

/// Start a daemon with the given `instance_role` (none for a store without a role) and return
/// it with its socket; the temporary directory lives as long as the returned guard.
pub(crate) async fn daemon_with_role(
    role: Option<&str>,
) -> (tempfile::TempDir, std::path::PathBuf, Daemon) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("store");
    let socket = data.join("rpc.sock");
    let config = write_server_config(dir.path(), &data, &socket);
    if let Some(role) = role {
        let base = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, format!("instance_role = \"{role}\"\n{base}")).unwrap();
    }
    let daemon = start(&config, &socket).await;
    (dir, socket, daemon)
}

/// Whether the daemon holds any record of the import `request_id`: none means no import call
/// ever reached it.
pub(crate) async fn import_reached(client: &sparrow_client::Client, request_id: &str) -> bool {
    let status = sparrow_client::get_ingest_status(
        client.capability(),
        &client.discovery().store_id,
        &sparrow_client::IngestSelector::Request(request_id.into()),
        Default::default(),
    )
    .await;
    !matches!(&status, Err(sparrow_client::Error::Domain { code, .. }) if code == "NOT_FOUND")
}

/// An in-process daemon with a claim root over `producer`.
pub(crate) struct SetHarness {
    pub(crate) store: sparrow_core::Store,
    pub(crate) client: sparrow_client::Client,
    pub(crate) root: sparrow_server::consumption::ClaimRoot,
    pub(crate) producer: std::path::PathBuf,
    pub(crate) socket: std::path::PathBuf,
    pub(crate) _serving: tokio::task::JoinHandle<()>,
}

/// One chunk and one record charge 2 x (67 + 42) bytes of the row budget.
pub(crate) const SET_ROW_BUDGET: usize = 20 * 218;

/// Eviction limits whose retirement scale admits `units` one-chunk records per artifact: the
/// fixed envelope charge at one payload reference, then `units` of row budget.
pub(crate) fn set_limits(units: usize) -> sparrow_core::EvictionLimits {
    let fixed = 2 * 4096 + 8192 + 64 * 4096 + 18 * 1024 + (2 * 66 + 2 * 24);
    sparrow_core::EvictionLimits {
        max_payload_refs: 1,
        max_catalog_bytes: fixed + units * (SET_ROW_BUDGET / 20) + 1024,
        ..sparrow_core::EvictionLimits::default()
    }
}

/// Store options whose retirement share is [`set_limits`] for `units` records.
pub(crate) fn set_options(units: usize) -> sparrow_core::OpenOptions {
    sparrow_core::OpenOptions::default()
        .retirement(set_limits(units), 1024)
        .unwrap()
}

/// A daemon whose import bound admits 20 one-chunk records.
pub(crate) async fn set_harness(dir: &Path) -> SetHarness {
    scaled_harness(dir, 20).await
}

/// A daemon whose import bound and retirement row budget admit `units` one-chunk records.
async fn scaled_harness(dir: &Path, units: usize) -> SetHarness {
    let harness = set_harness_with(dir, Default::default(), |config| {
        config.open_store_with(set_options(units)).unwrap()
    })
    .await;
    assert_eq!(
        harness.client.discovery().max_import_bytes,
        units as u64 * 65_536
    );
    harness
}

pub(crate) async fn set_harness_with(
    dir: &Path,
    watches: sparrow_server::watches::WatchRegistry,
    open_store: impl FnOnce(&mut sparrow_server::ServerConfig) -> sparrow_core::Store,
) -> SetHarness {
    use sparrow_server::{Rpc, ServerConfig, consumption::ClaimRoot};
    let data = dir.join("store");
    let socket = data.join("rpc.sock");
    let mut config = ServerConfig::read(&write_server_config(dir, &data, &socket)).unwrap();
    let store = open_store(&mut config);
    let producer = dir.join("producer");
    std::fs::create_dir_all(&producer).unwrap();
    if socket.exists() {
        std::fs::remove_file(&socket).unwrap();
    }
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let capability: wire::sparrow::Client = capnp_rpc::new_client(
        Rpc::new(
            store.clone(),
            std::sync::Arc::new(tokio::sync::Semaphore::new(4)),
            config.max_pin_members,
        )
        .with_watches(watches),
    );
    // Every connection is served, so a test can reconnect to read the limits as they stand.
    // One task owns them all, so aborting it drops every connection and releases the store.
    let serving = tokio::task::spawn_local(async move {
        use futures::StreamExt;
        let mut connections = futures::stream::FuturesUnordered::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, _) = accepted.unwrap();
                    connections.push(sparrow_server::serve_connection(stream, capability.clone()));
                }
                Some(done) = connections.next() => done.unwrap(),
            }
        }
    });
    let client = sparrow_client::Client::connect(&socket).await.unwrap();
    let root = ClaimRoot::open(store.clone(), "watch", &producer).unwrap();
    SetHarness {
        store,
        client,
        root,
        producer,
        socket,
        _serving: serving,
    }
}

impl SetHarness {
    /// Claim `name` holding `input` and publish it through the production path.
    pub(crate) async fn publish(
        &self,
        name: &str,
        format: &str,
        input: &[u8],
    ) -> (String, sparrow_server::consumption::ClaimedFile) {
        let mut claim = self.claim(name, format, input).await;
        let published = self
            .root
            .publish(&self.client, &mut claim, &Default::default())
            .await
            .unwrap();
        (published, claim)
    }

    pub(crate) fn read(&self, id: &str, length: u64) -> Vec<u8> {
        let now = sparrow_server::now().unwrap();
        let mut bytes = Vec::new();
        while (bytes.len() as u64) < length {
            let take = (length - bytes.len() as u64).min(1 << 20) as usize;
            bytes.extend(self.store.bytes(id, bytes.len() as u64, take, now).unwrap());
        }
        bytes
    }

    /// The manifest's parts as (stored format, artifact), checked to cover `input` in order.
    pub(crate) fn parts(
        &self,
        manifest: &str,
        format: &str,
        input: &[u8],
    ) -> Vec<(String, String)> {
        let receipt = self.store.artifact(manifest).unwrap();
        assert_eq!(receipt.format, "json");
        assert_eq!(receipt.source, "set-source");
        let body = purrdf_lex::json::read_slice(
            &self.read(manifest, receipt.byte_length),
            purrdf_lex::json::Limits::default(),
        )
        .unwrap();
        assert_eq!(body["schema"].as_str(), Some("sparrow.parts/1"));
        assert_eq!(body["format"].as_str(), Some(format));
        assert_eq!(body["byte_length"].as_u64(), Some(input.len() as u64));
        let mut joined = Vec::new();
        let mut parts = Vec::new();
        for (index, part) in body["parts"].as_array().unwrap().iter().enumerate() {
            assert_eq!(part["index"].as_u64(), Some(index as u64));
            assert_eq!(part["start"].as_u64(), Some(joined.len() as u64));
            let artifact = part["artifact"].as_str().unwrap().to_owned();
            joined.extend(self.read(&artifact, part["length"].as_u64().unwrap()));
            parts.push((part["format"].as_str().unwrap().to_owned(), artifact));
        }
        assert_eq!(
            joined, input,
            "the parts read by the manifest are the input"
        );
        parts
    }
}

/// One jsonl line of exactly one import chunk, so each line is one record and one chunk.
pub(crate) fn chunk_line(index: usize, pad: u8) -> Vec<u8> {
    let mut line = format!("{{\"line\":{index},\"pad\":\"").into_bytes();
    line.resize(65_536 - 3, pad);
    line.extend_from_slice(b"\"}\n");
    line
}

/// `count` chunk lines from line `first`, as one source.
pub(crate) fn chunk_lines(first: usize, count: usize, pad: u8) -> Vec<u8> {
    (first..first + count)
        .flat_map(|index| chunk_line(index, pad))
        .collect()
}

impl SetHarness {
    /// Reserve and claim `name` holding `input`, without publishing it.
    pub(crate) async fn claim(
        &self,
        name: &str,
        format: &str,
        input: &[u8],
    ) -> sparrow_server::consumption::ClaimedFile {
        use sparrow_server::consumption::Recovery;
        let path = self.producer.join(name);
        std::fs::write(&path, input).unwrap();
        let journal = self
            .root
            .reserve(
                Path::new(name),
                sparrow_client::CompletedFileIdentity::capture(&path.metadata().unwrap()),
                "set-source",
                format,
            )
            .await
            .unwrap();
        let Recovery::Claimed(claim) = self
            .root
            .recover(&journal.import_id, sparrow_server::now().unwrap())
            .await
            .unwrap()
        else {
            panic!("a fresh claim is not removed");
        };
        claim
    }

    /// A new connection, whose discovery reads the limits as they stand now.
    pub(crate) async fn reconnect(&self) -> sparrow_client::Client {
        sparrow_client::Client::connect(&self.socket).await.unwrap()
    }

    /// Restart the daemon on the same store with the import bound and the retirement row
    /// budget scaled to `units` one-chunk records. Claims and staged drafts persist.
    pub(crate) async fn restart_scaled(self, units: usize) -> SetHarness {
        let dir = self.producer.parent().unwrap().to_path_buf();
        let Self {
            store,
            client,
            root,
            _serving: serving,
            ..
        } = self;
        drop((client, root, store));
        serving.abort();
        assert!(serving.await.unwrap_err().is_cancelled());
        scaled_harness(&dir, units).await
    }

    /// The claim's private source file, opened as the part upload reads it.
    pub(crate) fn source(&self, claim: &sparrow_server::consumption::ClaimedFile) -> std::fs::File {
        std::fs::File::open(
            self.producer
                .join(".sparrow-inflight")
                .join(&claim.journal().import_id),
        )
        .unwrap()
    }

    /// Upload every part of the claim, as an attempt does, and return its parts in order.
    pub(crate) async fn upload(
        &self,
        client: &sparrow_client::Client,
        claim: &sparrow_server::consumption::ClaimedFile,
        resume: &sparrow_client::parts::Resume,
    ) -> Vec<(sparrow_client::parts::PartSpan, String)> {
        use sparrow_client::parts;
        let limits = parts::PartLimits::from_discovery(
            client.discovery(),
            sparrow_core::SYSLOG_MESSAGE_BYTES as u64,
        )
        .unwrap();
        let journal = claim.journal();
        parts::upload_parts(
            client,
            &journal.request_id,
            &journal.source,
            sparrow_client::Format::Jsonl,
            &self.source(claim),
            Ok(&limits),
            &parts::ClaimParts::default(),
            &std::sync::Arc::new(parts::PartsProgress::default()),
            resume,
        )
        .await
        .unwrap()
    }

    /// Publish the first `spans` of `input` as the claim's set parts and nothing else, as an
    /// attempt interrupted after them leaves the claim.
    pub(crate) async fn publish_prefix(
        &self,
        claim: &sparrow_server::consumption::ClaimedFile,
        input: &[u8],
        spans: &[sparrow_client::parts::PartSpan],
    ) -> Vec<String> {
        use sparrow_client::parts;
        let set = parts::set_request(&claim.journal().request_id).unwrap();
        let mut artifacts = Vec::new();
        for span in spans {
            let path = self.producer.join(format!("prefix-{}", span.index));
            let bytes = &input[span.start as usize..(span.start + span.length) as usize];
            std::fs::write(&path, bytes).unwrap();
            let mut file = std::fs::File::open(&path).unwrap();
            let receipt = self
                .client
                .import_open_file_with_progress(
                    &parts::part_request(&set, span.index),
                    "set-source",
                    span.format,
                    &mut file,
                    None,
                    None,
                )
                .await
                .unwrap();
            artifacts.push(receipt.id);
        }
        artifacts
    }

    /// Reclaim every published or lapsed staging row the daemon's reclaim duty would.
    pub(crate) fn reclaim(&self) {
        let now = sparrow_server::now().unwrap();
        for _ in 0..8 {
            self.store.import_reclaim(now).unwrap();
        }
    }

    /// One eviction pass of at most `units` retirement units, with no archive configured, and
    /// proof that the archive gate held it: nothing retired, and the pass stopped at `ArchiveLag`.
    pub(crate) fn evict_held(&self, units: usize) {
        let report = self
            .store
            .evict_oldest(
                sparrow_server::now().unwrap(),
                sparrow_core::EvictionLimits {
                    max_records: units,
                    ..sparrow_core::EvictionLimits::default()
                },
            )
            .unwrap();
        assert!(
            report.records.is_empty() && report.artifacts.is_empty(),
            "no archive, so nothing is retired: {report:?}"
        );
        assert_eq!(report.frontier, sparrow_core::EvictionFrontier::ArchiveLag);
    }

    /// The by-key read of set part `index` of the claim.
    pub(crate) fn part_state(
        &self,
        claim: &sparrow_server::consumption::ClaimedFile,
        index: u32,
    ) -> sparrow_core::PartReceiptState {
        use sparrow_client::parts;
        let set = parts::set_request(&claim.journal().request_id).unwrap();
        self.store
            .ingest_part_receipt(
                &parts::part_request(&set, index),
                sparrow_server::now().unwrap(),
            )
            .unwrap()
    }

    pub(crate) async fn publish_claim(
        &self,
        client: &sparrow_client::Client,
        claim: &mut sparrow_server::consumption::ClaimedFile,
    ) -> Result<String, sparrow_server::consumption::Error> {
        self.root.publish(client, claim, &Default::default()).await
    }

    /// The live records of the claim's parts: each source line is read exactly once.
    pub(crate) fn assert_lines_read_once(&self, manifest: &str, lines: usize) {
        let now = sparrow_server::now().unwrap();
        let manifest_records = self.store.artifact(manifest).unwrap().record_ids.len();
        let records = self.store.records(now).unwrap();
        assert_eq!(
            records.len(),
            lines + manifest_records,
            "every line is read once"
        );
        let mut ids = records
            .iter()
            .map(|record| record.id.clone())
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), records.len());
    }
}

/// The part request id of set part `index` of `claim`.
pub(crate) fn set_part_request(
    claim: &sparrow_server::consumption::ClaimedFile,
    index: u32,
) -> String {
    let set = sparrow_client::parts::set_request(&claim.journal().request_id).unwrap();
    sparrow_client::parts::part_request(&set, index)
}

/// Begin part `index`, declared as `bytes`, and upload them without publishing: a draft the
/// daemon holds, stamped at `now`.
pub(crate) fn stage_draft(harness: &SetHarness, request: &str, bytes: &[u8], now: u64) {
    let payload = format!(
        "blake3:{}",
        thin_rust_hex::encode(thin_rust_blake3::hash(bytes).as_bytes())
    );
    let draft = harness
        .store
        .import_begin(
            request,
            "set-source",
            "jsonl",
            bytes.len() as u64,
            &payload,
            now,
        )
        .unwrap();
    for (index, chunk) in bytes.chunks(65_536).enumerate() {
        harness
            .store
            .import_append(&draft.id, (index * 65_536) as u64, chunk, now)
            .unwrap();
    }
}

pub(crate) fn pending_text(error: &sparrow_server::consumption::Error) -> String {
    error.to_string()
}

/// What one watch's status says that the publish-hold test reads.
#[derive(Debug)]
pub(crate) struct WatchSeen {
    pub(crate) id: String,
    pub(crate) revision: u64,
    pub(crate) held: u32,
    pub(crate) pending: u32,
    pub(crate) completed: u64,
    pub(crate) tail_generations: usize,
}

pub(crate) async fn watches_seen(client: &wire::sparrow::Client) -> Vec<WatchSeen> {
    let response = client.status_request().send().promise.await.unwrap();
    let status = rpc_ok(response.get().unwrap().get_result().unwrap());
    status
        .get_consume_watches()
        .unwrap()
        .iter()
        .map(|watch| WatchSeen {
            id: watch.get_id().unwrap().to_str().unwrap().to_owned(),
            revision: watch.get_revision(),
            held: watch.get_held_claims(),
            pending: watch.get_pending_claims(),
            completed: watch.get_completed_claims(),
            tail_generations: watch.get_tail_generation_ids().unwrap().len() as usize,
        })
        .collect()
}

/// Asserts that a buffered receipt and the receipt a retry returns after its durable boundary
/// describe the same artifact. The fence and the durability fields change by design, and they
/// are asserted at their expected values; every other field must match exactly.
pub(crate) fn same_artifact_after_upgrade(
    buffered: &sparrow_client::ArtifactReceipt,
    upgraded: &sparrow_client::ArtifactReceipt,
) {
    let fence = buffered
        .buffered_through
        .as_ref()
        .expect("a buffered receipt carries its fence");
    assert_eq!(buffered.durability, wire::Durability::Buffered);
    assert_eq!(fence.store_id, buffered.store_id);
    assert!(
        upgraded.buffered_through.is_none(),
        "a durable boundary clears the fence"
    );
    assert_eq!(upgraded.durability, wire::Durability::Durable);
    let mut expected = buffered.clone();
    expected.buffered_through = None;
    expected.durability = wire::Durability::Durable;
    assert_eq!(upgraded, &expected);
}

/// Asserts that a retry issued in the same session returns the receipt it repeats. The flush
/// timer may cover the write between the two calls, so the retry is either the buffered receipt
/// unchanged or the upgraded receipt that `same_artifact_after_upgrade` checks.
pub(crate) fn same_artifact_on_retry(
    buffered: &sparrow_client::ArtifactReceipt,
    retried: &sparrow_client::ArtifactReceipt,
) {
    if retried.durability == wire::Durability::Buffered {
        assert_eq!(retried, buffered);
    } else {
        same_artifact_after_upgrade(buffered, retried);
    }
}
