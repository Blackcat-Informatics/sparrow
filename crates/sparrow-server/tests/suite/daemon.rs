// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The isolated `sparrowd-rpc-fixture` daemon that the integration suites run against.

use std::{
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// The longest a test waits for a state it expects, such as a started daemon that accepts
/// connections. It ends a hang and never decides whether a healthy run passes, however loaded
/// the host is.
pub(super) const HANG_GUARD: Duration = Duration::from_secs(900);

/// A `sparrowd-rpc-fixture` daemon for a test store, killed on drop.
pub(super) struct Daemon(Child);

impl Daemon {
    /// Freeze the daemon: connections stay open but no request is answered.
    pub(super) fn pause(&self) {
        signal(&self.0, rustix::process::Signal::STOP);
    }

    pub(super) fn resume(&self) {
        signal(&self.0, rustix::process::Signal::CONT);
    }

    /// Stop the daemon now, as a crash would; the test store is left in place.
    pub(super) fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn signal(daemon: &Child, signal: rustix::process::Signal) {
    let pid = rustix::process::Pid::from_child(daemon);
    rustix::process::kill_process(pid, signal).expect("signal the isolated daemon");
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Start the fixture daemon on `config` and wait until it accepts connections on `socket`.
pub(super) async fn start_daemon(config: &Path, socket: &Path) -> Daemon {
    sparrow_test_support::ensure_archive_destination(config);
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_sparrowd-rpc-fixture"))
            .arg("--config")
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start the isolated daemon"),
    );
    let deadline = Instant::now() + HANG_GUARD;
    while tokio::net::UnixStream::connect(socket).await.is_err() {
        assert!(
            daemon.0.try_wait().expect("poll daemon").is_none(),
            "daemon exited before readiness"
        );
        assert!(
            Instant::now() < deadline,
            "the daemon never accepted a connection"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    daemon
}
