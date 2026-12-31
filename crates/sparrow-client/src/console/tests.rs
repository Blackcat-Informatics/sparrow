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

/// A pipe that accepts no bytes ends a flush and a write with that fact. The accepted lines stay
/// queued and reach the pipe once its reader takes bytes, whole and in order.
#[test]
fn a_full_pipe_ends_a_flush_and_a_write_and_keeps_the_accepted_lines() {
    use std::io::Read;
    let (mut reader, mut pipe) = io::pipe().unwrap();
    let filled = output::fill(&mut pipe);
    let console = Console::with_form(
        None,
        Output::descriptor(ConsoleStream::Stdout, pipe),
        Output::opaque(ConsoleStream::Stderr, io::sink()),
        render::Form {
            color: false,
            dated: true,
        },
    )
    .unwrap();
    let mut writer = console.result_writer(ConsoleStream::Stdout);
    // Longer than one page of the pipe, with an unfinished line at its end.
    let long = [vec![b'a'; 10_000], b"\nrest".to_vec()].concat();
    writer.write_all(&long).unwrap();
    let ConsoleWait::Blocked(blocked) = writer.flush_unless_blocked().unwrap() else {
        panic!("a full pipe accepts no bytes");
    };
    assert_eq!(blocked.stream, ConsoleStream::Stdout);
    let state = console.stream_state(ConsoleStream::Stdout);
    assert_eq!(
        (state.blocked_since, state.queued),
        (Some(blocked.since), 1)
    );
    assert_eq!(
        console.stream_state(ConsoleStream::Stderr),
        ConsoleStreamState {
            blocked_since: None,
            queued: 0
        }
    );

    let mut accepted = 0;
    while let ConsoleWait::Complete(1) = writer.write_unless_blocked(b".").unwrap() {
        accepted += 1;
        assert!(accepted <= QUEUE_CAPACITY, "the queue is bounded");
    }
    assert!(accepted >= QUEUE_CAPACITY - 1, "the queue filled first");
    assert_eq!(
        console.stream_state(ConsoleStream::Stdout).queued,
        accepted + 1
    );

    let drained = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        bytes
    });
    writer.flush().unwrap();
    assert_eq!(
        console.stream_state(ConsoleStream::Stdout),
        ConsoleStreamState {
            blocked_since: None,
            queued: 0
        }
    );
    assert_eq!(console.stats().displayed, accepted as u64 + 1);
    drop((writer, console));
    let expected = [long, vec![b'.'; accepted]].concat();
    assert!(drained.join().unwrap()[filled..] == expected);
}

/// A pipe is blocked only when it has no room for the bytes. Fragments that fit in its last page
/// are written, and neither they nor the flush after them wait for the reader.
#[test]
fn a_pipe_with_room_in_its_last_page_is_not_blocked() {
    use std::io::Read;
    let (mut reader, mut pipe) = io::pipe().unwrap();
    output::fill(&mut pipe);
    let mut page = [0; 4096];
    reader.read_exact(&mut page).unwrap();
    let console = Console::with_form(
        None,
        Output::descriptor(ConsoleStream::Stdout, pipe),
        Output::opaque(ConsoleStream::Stderr, io::sink()),
        render::Form {
            color: false,
            dated: true,
        },
    )
    .unwrap();
    let mut writer = console.result_writer(ConsoleStream::Stdout);
    for _ in 0..page.len() / 64 {
        writer.write_all(&[b'x'; 64]).unwrap();
        assert_eq!(
            writer.flush_unless_blocked().unwrap(),
            ConsoleWait::Complete(())
        );
    }
    writer.write_all(b"x").unwrap();
    assert!(matches!(
        writer.flush_unless_blocked().unwrap(),
        ConsoleWait::Blocked(_)
    ));
}

/// A task that writes and flushes synchronously never yields, so its flushes must not depend on
/// the budget that tokio gives a task between yields.
#[tokio::test]
async fn synchronous_flushes_outlast_the_budget_of_one_task() {
    let console = Console::with_writers(None, io::sink(), io::sink(), false).unwrap();
    let mut writer = console.result_writer(ConsoleStream::Stdout);
    for _ in 0..200 {
        writer.write_all(b"line\n").unwrap();
        writer.flush().unwrap();
        writer.flush_unless_blocked().unwrap();
    }
    assert_eq!(console.stats().displayed, 200);
}

/// A slow stream that takes bytes is not blocked: a write waits for room in the full queue, and a
/// flush waits until every line is written.
#[test]
fn a_slow_stream_completes_a_waiting_write_and_flush() {
    use std::sync::mpsc as sync;
    struct Slow(sync::Receiver<()>);
    impl Write for Slow {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0
                .recv_timeout(std::time::Duration::from_secs(5))
                .map_err(io::Error::other)?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    // Each write waits for its own step, so the queue is full until the steps start.
    let (step, steps) = sync::sync_channel(0);
    let console = Console::with_writers(None, Slow(steps), io::sink(), false).unwrap();
    let mut writer = console.result_writer(ConsoleStream::Stdout);
    let mut lines = 0;
    while writer.write(b"line\n").is_ok() {
        lines += 1;
    }
    let steps = std::thread::spawn(move || while step.send(()).is_ok() {});
    // More than the queue holds, so some of these writes wait for room.
    for _ in 0..2 * QUEUE_CAPACITY {
        assert_eq!(
            writer.write_unless_blocked(b"line\n").unwrap(),
            ConsoleWait::Complete(5)
        );
        lines += 1;
    }
    assert_eq!(
        writer.flush_unless_blocked().unwrap(),
        ConsoleWait::Complete(())
    );
    assert_eq!(console.stats().displayed, lines);
    assert_eq!(console.stream_state(ConsoleStream::Stdout).queued, 0);
    drop((writer, console));
    steps.join().unwrap();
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
