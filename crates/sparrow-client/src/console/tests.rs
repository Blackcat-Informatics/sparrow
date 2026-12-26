// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

use super::*;
use std::fs::{File, read};
use tracing_subscriber::prelude::*;

/// A pipe keeps its original bytes and stream identity across partial lines and EOF,
/// including output from both sides of a child in standalone mode.
#[tokio::test]
async fn standalone_child_and_partial_writer_keep_exact_output() {
    let dir = tempfile::tempdir().unwrap();
    let stdout = dir.path().join("stdout");
    let stderr = dir.path().join("stderr");
    let console = Console::with_writers(
        None,
        File::create(&stdout).unwrap(),
        File::create(&stderr).unwrap(),
        false,
    )
    .unwrap();
    let mut child = tokio::process::Command::new("sh")
        .args(["-c", r#"printf 'one\n\377tail'; printf 'two\nlast' >&2"#])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    console.tee_child(&mut child).await.unwrap();
    assert!(child.wait().await.unwrap().success());
    let mut writer = console.writer(ConsoleStream::Stdout);
    let tail = vec![b'v'; crate::logging::TEXT_LIMIT + 17];
    writer.write_all(&tail).unwrap();
    futures::executor::block_on(async { writer.flush().unwrap() });
    tracing::subscriber::with_default(tracing_subscriber::registry().with(console.layer()), || {
        tracing::warn!(target: "app", retries = 2_u64, "Retry deferred\nI/O failure\x1b");
    });
    let stats = console.flush().await.unwrap();
    let mut expected = b"one\n\xfftail".to_vec();
    expected.extend_from_slice(&tail);
    assert_eq!(read(stdout).unwrap(), expected);
    let errors = std::fs::read_to_string(stderr).unwrap();
    assert!(errors.starts_with("two\nlast"));
    assert!(
        errors.contains(
            "WARN   app  Retry deferred  retries=2\n                              │ I/O failure\\u{1b}"
        ),
        "{errors:?}"
    );
    assert!(!errors.contains('\x1b'));
    assert_eq!(stats.displayed, 7);
    assert_eq!(stats.invalid + stats.refused + stats.write_errors, 0);
}

/// A line in a file names its day, on both sides of midnight and on a leap day. The same event
/// on a terminal shows the time of day only, styled or not.
#[test]
fn a_line_in_a_file_starts_with_the_date_and_a_terminal_shows_the_time() {
    let shown = |event_time, color, dated| {
        let mut event = crate::ProducerEvent {
            sequence: 1,
            event_time,
            kind: crate::EventKind::Log,
            level: crate::EventLevel::Info,
            name: "Built\nDetail".into(),
            target: "app".into(),
            fields: vec![],
            context: vec![],
            span: None,
            follows_from: None,
        };
        let line = render::Line::capture(&mut event, false);
        let mut out = Vec::new();
        render::line(&mut out, &line, render::Form { color, dated }).unwrap();
        String::from_utf8(out).unwrap()
    };
    const MIDNIGHT: u64 = 1_798_243_200_000;
    for (event_time, day, time) in [
        (MIDNIGHT - 1, "2026-12-25", "23:59:59"),
        (MIDNIGHT, "2026-12-26", "00:00:00"),
        (1_835_440_496_000, "2028-02-29", "12:34:56"),
    ] {
        assert_eq!(
            shown(event_time, false, true),
            format!("{day}T{time}Z  INFO   app  Built\n{:30}│ Detail\n", "")
        );
        assert_eq!(
            shown(event_time, false, false),
            format!("{time}  INFO   app  Built\n{:18}│ Detail\n", "")
        );
        assert!(shown(event_time, true, false).starts_with(&format!("\x1b[2m{time}\x1b[0m  ")));
    }
}

/// A stalled terminal cannot stall tracing callers. Overflow stays visible and the next
/// local fence reports an output error after admitted observations reach the writer.
#[tokio::test]
async fn slow_broken_terminal_counts_overflow_and_preserves_error() {
    use std::sync::mpsc as sync;
    struct Slow {
        entered: sync::Sender<()>,
        release: sync::Receiver<()>,
        first: bool,
    }
    impl Write for Slow {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.first {
                self.first = false;
                self.entered.send(()).unwrap();
                self.release
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let (entered, waiting) = sync::channel();
    let (release, resume) = sync::channel();
    let console = Console::with_writers(
        None,
        io::sink(),
        Slow {
            entered,
            release: resume,
            first: true,
        },
        false,
    )
    .unwrap();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(console.layer()), || {
        tracing::info!("first");
        waiting
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        for _ in 0..=QUEUE_CAPACITY {
            tracing::info!("burst");
        }
        assert_eq!(console.stats().refused, 1);
        release.send(()).unwrap();
    });
    assert_eq!(
        console.flush().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(console.stats().displayed, QUEUE_CAPACITY as u64);
    assert_eq!(console.stats().write_errors, 1);
}

/// A checked fence only acknowledges an output error when the caller polls its response.
/// Cancelling it after the worker replied lets the next concurrent caller observe the error.
#[tokio::test]
async fn cancelled_completed_flush_preserves_error_for_waiting_caller() {
    use std::sync::mpsc as sync;
    let (hold, resume) = sync::channel();
    let (processed, observed) = sync::channel();
    struct Writer {
        resume: Option<sync::Receiver<()>>,
        processed: sync::Sender<()>,
        writes: usize,
    }
    impl Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.writes += 1;
            if self.writes == 1 {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            self.processed.send(()).unwrap();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            if let Some(resume) = self.resume.take() {
                resume
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
            }
            Ok(())
        }
    }
    let console = Console::with_writers(
        None,
        io::sink(),
        Writer {
            resume: Some(resume),
            processed,
            writes: 0,
        },
        false,
    )
    .unwrap();
    let mut writer = console.writer(ConsoleStream::Stderr);
    writer.write_all(b"first\n").unwrap();
    let mut cancelled = Box::pin(console.flush());
    assert!(futures::poll!(cancelled.as_mut()).is_pending());
    let mut next = Box::pin(console.flush());
    assert!(futures::poll!(next.as_mut()).is_pending());
    hold.send(()).unwrap();
    writer.write_all(b"prompt without newline").unwrap();
    observed
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    assert_eq!(
        writer.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    log::Log::flush(&console);
    drop(cancelled);
    assert_eq!(next.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(console.flush().await.unwrap().write_errors, 1);
}

/// A results writer forwards a program's product to its stream and captures no record, while
/// the captured writer records its own output. Both share a configured delivery, so the admitted
/// count is the capture count.
#[tokio::test]
async fn result_writer_forwards_output_without_capturing_records() {
    let dir = tempfile::tempdir().unwrap();
    let stdout = dir.path().join("stdout");
    let delivery = crate::Delivery::start_async(crate::DeliveryConfig::lossy_spooled(
        crate::Endpoint::Unix(dir.path().join("absent.sock")),
        "result.test",
        crate::SpoolConfig::new(dir.path().join("spool")),
    ))
    .await
    .unwrap();
    let console = Console::with_writers(
        Some(delivery.clone()),
        File::create(&stdout).unwrap(),
        File::create(dir.path().join("stderr")).unwrap(),
        false,
    )
    .unwrap();
    let mut results = console.result_writer(ConsoleStream::Stdout);
    results.write_all(b"catalogue line\n").unwrap();
    futures::executor::block_on(async { results.flush().unwrap() });
    assert_eq!(delivery.stats().unwrap().admitted_events, 0);
    let mut captured = console.writer(ConsoleStream::Stdout);
    captured.write_all(b"event line\n").unwrap();
    futures::executor::block_on(async { captured.flush().unwrap() });
    console.flush().await.unwrap();
    assert_eq!(read(stdout).unwrap(), b"catalogue line\nevent line\n");
    assert_eq!(delivery.stats().unwrap().admitted_events, 1);
}

/// Protects the notice a producer gets on a host without the ingest socket's directory: it names
/// the socket and states that events stay local for the process.
#[test]
fn absent_socket_notice_names_the_socket_and_the_local_consequence() {
    let notice = super::absent_socket_notice();
    assert!(
        notice.contains(crate::producer_config::LOCAL_INGEST_SOCKET),
        "{notice}"
    );
    assert!(notice.contains("events stay local"), "{notice}");
}
