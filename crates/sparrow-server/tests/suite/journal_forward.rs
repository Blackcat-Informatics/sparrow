// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The journal forwarder against an isolated production daemon that appends to its segment
//! store, and a synthetic `journalctl`.
//!
//! The forwarder runs in a child process of this test binary, with a fake `journalctl` first
//! on `PATH`. The fake prints fixture entries after the `--after-cursor` it is given, so the
//! cursor semantics are exercised exactly as `journalctl` applies them.

use super::daemon::{Daemon, HANG_GUARD, start_daemon};
use std::{
    os::unix::fs::PermissionsExt,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// Entries in the fixture stream. Entry 0 is the starting cursor and is never forwarded.
const ENTRIES: u64 = 40;
/// The first run stops printing after this entry and blocks, so the kill lands mid-stream.
const FIRST_RUN_LAST: u64 = 20;
/// More than the forwarder's cursor interval, so a cursor write that would happen is made.
const CURSOR_SETTLE: Duration = Duration::from_millis(2_500);

fn cursor(index: u64) -> String {
    format!("s=synthetic;i={index}")
}

/// Journal export text for entries `0..=ENTRIES`, each separated by a blank line. Each is
/// followed by an entry of the excluded unit and one that names no unit. Their cursors have no
/// index, so one that is forwarded fails [`stored_entries`]. Two entries of the forwarded unit
/// cannot be read, one over the size bound and one with an impossible priority. They lie past
/// [`FIRST_RUN_LAST`], each between two ordinary entries. The oversized one is a marker here, which
/// the fake `journalctl` expands on its pipe, so no test writes or reads its bulk on disk.
fn fixture() -> String {
    (0..=ENTRIES)
        .map(|index| {
            format!(
                "__CURSOR={}\n__REALTIME_TIMESTAMP={}\nPRIORITY=6\n_SYSTEMD_UNIT=app.service\n_HOSTNAME=host-a\nMESSAGE=entry {index}\n\n\
                 __CURSOR=s=synthetic;i=excluded\n__REALTIME_TIMESTAMP={}\n_SYSTEMD_UNIT=model.service\nMESSAGE=private\n\n\
                 __CURSOR=s=synthetic;i=unattributed\n__REALTIME_TIMESTAMP={}\n_TRANSPORT=syslog\nMESSAGE=private\n\n",
                cursor(index),
                1_700_000_000_000_000 + index,
                1_700_000_000_000_000 + index,
                1_700_000_000_000_000 + index
            ) + &unreadable(index)
        })
        .collect()
}

/// The unreadable entry that follows the ordinary entry `index`, if any.
fn unreadable(index: u64) -> String {
    let (cursor, priority, message) = match index {
        30 => ("oversized", 6, "@OVERSIZED@"),
        31 => ("unmappable", 9, "private"),
        _ => return String::new(),
    };
    format!(
        "__CURSOR=s=synthetic;i={cursor}\n__REALTIME_TIMESTAMP=1700000000000000\nPRIORITY={priority}\n_SYSTEMD_UNIT=app.service\nMESSAGE={message}\n\n"
    )
}

/// A `journalctl` stand-in: prints the fixture entries after `--after-cursor`, or nothing for
/// `--lines=0`, then blocks as `--follow` does. `SPARROW_JOURNAL_LAST` bounds the output. Each
/// start appends the cursor it was given to `<fixture>.after`, and `SPARROW_JOURNAL_GATE` holds
/// the output back until that file exists. `@OVERSIZED@` prints as 2 MiB of text. The blocked
/// process ends with its parent.
const FAKE_JOURNALCTL: &str = r#"#!/bin/sh
after=""
for arg in "$@"; do
  case "$arg" in
    --after-cursor=*) after="${arg#--after-cursor=}" ;;
  esac
done
echo "$after" >> "$SPARROW_JOURNAL_FIXTURE.after"
if [ -n "${SPARROW_JOURNAL_GATE:-}" ]; then
  while [ ! -e "$SPARROW_JOURNAL_GATE" ]; do sleep 0.05; done
fi
if [ -n "$after" ]; then
  awk -v after="$after" -v last="${SPARROW_JOURNAL_LAST:-}" '
    BEGIN { RS = ""; ORS = "\n\n"; go = 0 }
    {
      c = ""; n = split($0, lines, "\n")
      for (i = 1; i <= n; i++) if (index(lines[i], "__CURSOR=") == 1) c = substr(lines[i], 10)
      if (go) {
        index_of = c; sub(/.*i=/, "", index_of)
        if (last != "" && index_of + 0 > last + 0) exit
        if (index($0, "@OVERSIZED@")) {
          bulk = "x"; while (length(bulk) < 2097152) bulk = bulk bulk
          sub(/@OVERSIZED@/, bulk)
        }
        print $0
      } else if (c == after) go = 1
    }' "$SPARROW_JOURNAL_FIXTURE"
fi
exec tail -f --pid=$PPID /dev/null
"#;

/// One CLI query against the test daemon's Unix socket, as JSON.
fn cli(socket: &Path, args: &[&str]) -> purrdf_lex::json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_sparrow-rpc-fixture"))
        .arg(socket)
        .args(args)
        .output()
        .expect("run the CLI");
    assert!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    purrdf_lex::json::read_slice(&output.stdout, purrdf_lex::json::Limits::default())
        .expect("CLI prints JSON")
}

/// The fixture index of every journal entry the daemon's segment store holds, in store order.
fn stored_entries(segments: &Path) -> Vec<u64> {
    const MARK: &[u8] = b"s=synthetic;i=";
    sparrow_test_support::segments::stored_records(segments)
        .into_iter()
        .filter(|record| record.source == "journal.system")
        .map(|record| {
            let at = record
                .bytes
                .windows(MARK.len())
                .position(|window| window == MARK)
                .expect("a forwarded entry carries its cursor");
            let digits: Vec<u8> = record.bytes[at + MARK.len()..]
                .iter()
                .copied()
                .take_while(u8::is_ascii_digit)
                .collect();
            std::str::from_utf8(&digits)
                .expect("cursor digits")
                .parse()
                .expect("cursor index")
        })
        .collect()
}

/// Wait until the segment store holds entries `1..=count`, failing at the deadline.
async fn wait_for_entries(segments: &Path, count: u64) -> Result<(), String> {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        let mut held = stored_entries(segments);
        held.sort_unstable();
        held.dedup();
        if held == (1..=count).collect::<Vec<_>>() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "the segment store holds {} distinct entries, expected 1..={count}",
                held.len()
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The forwarder child: runs one instance until it is killed. Driven by [`run_forwarder`].
#[test]
fn forwarder_child() {
    let Some(config) = std::env::var_os("SPARROW_JOURNAL_CONFIG") else {
        return;
    };
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let config = sparrow_server::journal_forward::Config::load(Path::new(&config))
        .expect("forwarder configuration");
    let outcome = runtime.block_on(sparrow_server::journal_forward::run(
        &config,
        sparrow_server::journal_forward::Instance::System,
    ));
    panic!("forwarder returned before it was killed: {outcome:?}");
}

/// The forwarder child command, in its own process group so its `journalctl` can die with it.
fn forwarder_command(dir: &Path, last: Option<u64>, gate: Option<&Path>) -> Command {
    let bin = dir.join("bin");
    let path = std::env::var_os("PATH").unwrap_or_default();
    let mut command = Command::new(std::env::current_exe().expect("test binary"));
    command
        .args(["--exact", "journal_forward::forwarder_child", "--nocapture"])
        .env("SPARROW_JOURNAL_CONFIG", dir.join("journal.toml"))
        .env("SPARROW_JOURNAL_FIXTURE", dir.join("fixture.txt"))
        .env(
            "PATH",
            format!("{}:{}", bin.display(), path.to_string_lossy()),
        )
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(dir.join("child.err")).expect("child log"))
        .process_group(0);
    match last {
        Some(last) => command.env("SPARROW_JOURNAL_LAST", last.to_string()),
        None => command.env_remove("SPARROW_JOURNAL_LAST"),
    };
    match gate {
        Some(gate) => command.env("SPARROW_JOURNAL_GATE", gate),
        None => command.env_remove("SPARROW_JOURNAL_GATE"),
    };
    command
}

/// A forwarder child that is SIGKILLed with its process group and reaped when the guard drops,
/// so a test that panics before its explicit kill leaves no forwarder running.
struct Forwarder(Child);

impl std::ops::Deref for Forwarder {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl std::ops::DerefMut for Forwarder {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for Forwarder {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let pid = rustix::process::Pid::from_child(&self.0);
            // Best effort during unwinding: the group may already have exited, and a panic
            // in drop would abort the test binary.
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
        let _ = self.0.wait();
    }
}

fn run_forwarder(dir: &Path, last: Option<u64>) -> Forwarder {
    Forwarder(
        forwarder_command(dir, last, None)
            .spawn()
            .expect("start the forwarder child"),
    )
}

/// SIGKILL the forwarder's whole process group, including its `journalctl`.
fn kill_group(child: &mut Child) {
    use rustix::process::{Pid, Signal, kill_process_group};
    let pid = Pid::from_child(child);
    kill_process_group(pid, Signal::KILL).expect("kill the forwarder group");
    child.wait().expect("reap the forwarder");
}

/// An isolated daemon, forwarder state and synthetic `journalctl` in one temporary directory.
struct Rig {
    dir: tempfile::TempDir,
    socket: PathBuf,
    segments: PathBuf,
    state: PathBuf,
    daemon: Daemon,
}

impl Rig {
    /// The stream starts after entry 0, so the first run has nothing to skip.
    async fn new() -> Self {
        let dir = tempfile::tempdir().expect("temporary directory");
        let store = dir.path().join("store");
        let socket = store.join("rpc.sock");
        let (server, segments) =
            sparrow_test_support::write_segment_server_config(dir.path(), &store, &socket);
        let daemon = start_daemon(&server, &socket).await;

        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&bin).expect("fake bin");
        let journalctl = bin.join("journalctl");
        std::fs::write(&journalctl, FAKE_JOURNALCTL).expect("write fake journalctl");
        std::fs::set_permissions(&journalctl, std::fs::Permissions::from_mode(0o755))
            .expect("make fake journalctl executable");
        std::fs::write(dir.path().join("fixture.txt"), fixture()).expect("write fixture");

        let state = dir.path().join("state");
        std::fs::create_dir_all(state.join("system")).expect("state");
        std::fs::write(state.join("system").join("cursor"), cursor(0)).expect("starting cursor");
        std::fs::write(
            dir.path().join("journal.toml"),
            format!(
                "socket = {:?}\nstate_dir = {:?}\nexclude_units = [\"model.service\"]\n",
                socket.display().to_string(),
                state.display().to_string()
            ),
        )
        .expect("forwarder configuration");
        Self {
            dir,
            socket,
            segments,
            state,
            daemon,
        }
    }

    fn cursor_file(&self) -> String {
        std::fs::read_to_string(self.state.join("system").join("cursor")).unwrap_or_default()
    }

    fn spool(&self) -> PathBuf {
        self.state.join("system").join("spool")
    }

    /// The cursors the fake `journalctl` was started after, oldest first.
    fn started_after(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.path().join("fixture.txt.after"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    async fn wait_for_entries(&self, count: u64) {
        wait_for_entries(&self.segments, count)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "{error}\nforwarder log:\n{}",
                    std::fs::read_to_string(self.dir.path().join("child.err")).unwrap_or_default()
                )
            });
    }

    /// Run a forwarder that spools entries 1 to [`FIRST_RUN_LAST`] while the daemon answers
    /// nothing, then SIGKILL it at the checkpoint after a cursor tick has passed. The spool
    /// holds the entries and the daemon has confirmed none of them. The daemon is left
    /// frozen; [`Rig::resume_daemon`] thaws it.
    fn crash_between_spool_append_and_confirmation(&self) {
        let dir = self.dir.path();
        let gate = dir.join("gate");
        let after = dir.join("fixture.txt.after");
        let marker = dir.join("checkpoint");
        let mut command = forwarder_command(dir, Some(FIRST_RUN_LAST), Some(&gate));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // The fake `journalctl` starts only after the mapping is defined.
                wait_until(|| after.exists(), "the forwarder defined its mapping");
                self.daemon.pause();
                std::fs::write(&gate, b"").expect("release the fake journalctl");
                let last = cursor(FIRST_RUN_LAST);
                wait_until(
                    || spool_holds(&self.spool(), last.as_bytes()),
                    "the spool holds the last entry",
                );
                std::thread::sleep(CURSOR_SETTLE);
                std::fs::write(&marker, b"spooled").expect("write the checkpoint marker");
            });
            sparrow_test_support::crash::kill_at_checkpoint(&mut command, &marker, "spooled")
                .expect("kill the forwarder at the checkpoint");
        });
    }

    fn resume_daemon(&self) {
        self.daemon.resume();
    }

    /// The spool's accepted token, read from the closed spool after the forwarder died.
    async fn spool_accepted_token(&self) -> Vec<u8> {
        use sparrow_client::{Delivery, DeliveryConfig, Endpoint, SpoolConfig};
        let delivery = Delivery::start_async(DeliveryConfig::lossless(
            Endpoint::Unix(self.dir.path().join("unavailable.sock")),
            "journal.system",
            SpoolConfig::new(self.spool()),
        ))
        .await
        .expect("reopen the spool");
        delivery.ready().await.expect("recover the spool");
        let token = delivery.accepted_token().expect("read the accepted token");
        delivery
            .close_local(Duration::from_secs(5))
            .await
            .expect("close the spool");
        token
    }

    /// Every fixture entry is held and nothing outside the fixture is. An entry is held more
    /// than once only when it lies in `replayed`, the span a restart may deliver again: the
    /// segment route stores a retried batch again rather than recognizing it.
    fn assert_each_entry_held(&self, replayed: Option<std::ops::RangeInclusive<u64>>) {
        let held = self.stored_entries();
        let mut distinct = held.clone();
        distinct.sort_unstable();
        distinct.dedup();
        assert_eq!(
            distinct,
            (1..=ENTRIES).collect::<Vec<_>>(),
            "no entry is lost"
        );
        for entry in &distinct {
            let copies = held.iter().filter(|held| *held == entry).count();
            assert!(
                copies == 1 || replayed.as_ref().is_some_and(|span| span.contains(entry)),
                "entry {entry} is held {copies} times outside the replayed span {replayed:?}"
            );
        }
    }

    fn stored_entries(&self) -> Vec<u64> {
        stored_entries(&self.segments)
    }
}

/// Poll `condition` until it holds, failing at the deadline.
fn wait_until(mut condition: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + HANG_GUARD;
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Whether any file below `dir` contains `needle`.
fn spool_holds(dir: &Path, needle: &[u8]) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            spool_holds(&path, needle)
        } else {
            std::fs::read(&path).is_ok_and(|bytes| bytes.windows(needle.len()).any(|w| w == needle))
        }
    })
}

/// INVARIANT: a forwarder killed mid-stream after its entries were confirmed resumes after the
/// last accepted cursor, so the segment store holds each fixture entry exactly once, and the
/// mapping the forwarder defines is the daemon's.
#[tokio::test(flavor = "current_thread")]
async fn forwarder_killed_mid_stream_resumes_without_loss_or_duplicates() {
    let rig = Rig::new().await;

    let mut first = run_forwarder(rig.dir.path(), Some(FIRST_RUN_LAST));
    rig.wait_for_entries(FIRST_RUN_LAST).await;
    // The daemon stores a batch before the spool's checkpoint confirms it, and a kill in
    // between replays the batch. The cursor file follows the confirmed token, which is
    // published only after that checkpoint, so the kill lands after the confirmation.
    let confirmed = cursor(FIRST_RUN_LAST);
    wait_until(
        || rig.cursor_file() == confirmed,
        "the cursor file names the last entry of the first run",
    );
    kill_group(&mut first);

    let mut second = run_forwarder(rig.dir.path(), None);
    rig.wait_for_entries(ENTRIES).await;
    kill_group(&mut second);

    rig.assert_each_entry_held(None);

    // Each unreadable entry is counted and named once, and its text is not logged.
    let log = std::fs::read_to_string(rig.dir.path().join("child.err")).expect("forwarder log");
    let skipped: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("\"skipped\""))
        .collect();
    assert_eq!(skipped.len(), 2, "{skipped:?}");
    assert!(skipped[0].contains("\"unreadable\":1") && skipped[0].contains("i=oversized"));
    assert!(skipped[1].contains("\"unreadable\":2") && skipped[1].contains("i=unmappable"));
    assert!(!log.contains("private") && !log.contains("xxxx"));

    // The mapping the forwarder defines is the one the daemon reports.
    let mapping = cli(&rig.socket, &["diagnostic-get", "journal.system"]);
    assert_eq!(
        mapping["profile"]["mappings"].as_array().map(Vec::len),
        Some(3),
        "the forwarder defines the service, host and severity mappings"
    );
}

/// INVARIANT: the cursor file names only entries the daemon confirmed. Entries the spool
/// accepted but the daemon has not confirmed never move it, and it reaches an entry's cursor
/// exactly when the daemon confirms that entry.
#[tokio::test(flavor = "current_thread")]
async fn cursor_file_never_passes_confirmed_delivery() {
    let rig = Rig::new().await;
    rig.crash_between_spool_append_and_confirmation();

    assert_eq!(
        rig.cursor_file(),
        cursor(0),
        "the cursor file moved past entries the daemon never confirmed"
    );

    rig.resume_daemon();
    let mut second = run_forwarder(rig.dir.path(), None);
    rig.wait_for_entries(ENTRIES).await;
    let last = cursor(ENTRIES);
    wait_until(
        || rig.cursor_file() == last,
        "the cursor file names the confirmed entry",
    );
    kill_group(&mut second);
}

/// INVARIANT: a restart resumes after the spool's accepted token when the spool is ahead of
/// the cursor file, so entries the spool already holds are replayed from it and never read
/// from the journal a second time. Nothing is lost while the daemon answers nothing; only the
/// spooled entries, which the daemon may have taken before the kill, can be held twice.
#[tokio::test(flavor = "current_thread")]
async fn forwarder_resumes_after_the_spool_token_before_the_cursor_file() {
    let rig = Rig::new().await;
    rig.crash_between_spool_append_and_confirmation();

    // The spool is ahead of the cursor file.
    assert_eq!(
        rig.spool_accepted_token().await,
        cursor(FIRST_RUN_LAST).into_bytes()
    );
    assert_eq!(rig.cursor_file(), cursor(0));

    rig.resume_daemon();
    let mut second = run_forwarder(rig.dir.path(), None);
    wait_until(
        || rig.started_after().len() == 2,
        "the restarted forwarder started journalctl",
    );
    assert_eq!(
        rig.started_after().last().map(String::as_str),
        Some(cursor(FIRST_RUN_LAST).as_str()),
        "the restart resumed from the cursor file instead of the spool's token"
    );
    rig.wait_for_entries(ENTRIES).await;
    kill_group(&mut second);

    rig.assert_each_entry_held(Some(1..=FIRST_RUN_LAST));
}
