<!-- SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca> -->
<!-- SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0 -->

# sparrow-client

## Shard release delivery

Use a matching client and daemon. Send batches directly during healthy
operation. Buffer outages on a bounded local disk spool outside the home
directory. Drain pending batches on reconnection to the same identity.
Report queue overflow and ambiguous delivery. A successful local enqueue
does not prove remote persistence. Never replay pre-reset state.

The API examples below describe the published database client. Its default
confirmed spool has different durability and I/O costs.

---

## Current binary reference

Use `Console::install_auto("build.worker").await?` to give a Rust application
readable terminal diagnostics. When the application finds a Sparrow destination,
the same calls also send structured events with their fields and span context.
Log calls offer to bounded queues and return while workers handle terminal,
disk and network I/O.

## Install

Build on Linux with Rust 1.101.0 or later and the Cap'n Proto compiler
(`capnp` on `PATH`). The SDK ships both schemas and builds independently of
Sparrow's storage engine. Add the SDK from crates.io.

```sh
cargo add sparrow-client@0.3.0
```

The console example below uses these dependencies in your application's `Cargo.toml`.

```toml
[dependencies]
sparrow-client = "0.3.0"
tokio = { version = "1", features = ["macros", "rt"] }
tracing = "0.1"
```

When upgrading from 0.1, keep your existing `Console::install_auto`,
`sparrow_eprintln!` and `tracing` calls. The SDK's public generated wire types
now use Cap'n Proto 0.28. If your code passes `capnp` builders or readers, or
uses `capnp-rpc` capabilities with those types, update those dependencies to
0.28 as well.

## Write to the console

```rust
use sparrow_client::{Console, sparrow_eprintln};
use std::time::Duration;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let console = Console::install_auto("build.worker").await?;
    let files = 12;
    tracing::info_span!("build", files).in_scope(|| {
        sparrow_eprintln!("Reading {files} files");
        tracing::info!(target: "compiler", files, bytes = 847_216_u64, "Build complete");
    });

    let local = console.flush().await?;
    if local.refused > 0 || local.invalid > 0 {
        return Err(std::io::Error::other(format!("console refused events: {local:?}")).into());
    }
    if let Some(delivery) = console.delivery() {
        delivery.shutdown_async(Duration::from_secs(5)).await?;
    }
    Ok(())
}
```

The second event appears on stderr with its time in UTC, aligned severity,
typed fields and the active span. A terminal shows the time of day:

```text
13:41:09  INFO   compiler  Build complete  files=12  bytes=847216  in build
```

A redirected stderr, such as a log file, gets plain text that starts with date and time:

```text
2026-12-25T13:41:09Z  INFO   compiler  Build complete  files=12  bytes=847216  in build
```

The installer sets the global tracing subscriber. To compose several layers
in your application, use `Console::start(delivery)?` and attach
`console.layer()` to your subscriber. The layer delivers events with their span
context. To deliver a record of each span creation, update, enter, exit and close
too, attach `console.layer().with_span_records()`. For libraries using the `log` facade,
add `log = { version = "0.4", features = ["std", "kv"] }` to your dependencies,
call `log::set_boxed_logger(Box::new(console.clone()))?` once and select your
level with `log::set_max_level(log::LevelFilter::Info)`. Leave tracing's
`log-always` feature disabled when using both adapters to avoid duplicates.

## Select a destination and handle outages

At startup the console checks `SPARROW_CLIENT_CONFIG`, then
`$XDG_CONFIG_HOME/sparrow/client.toml` (default `~/.config/sparrow/client.toml`),
then the local ingest socket at `/run/sparrow-ingest/ingest.sock`.
With no config file, the directory `/run/sparrow-ingest` enables the default
spooled producer. While the socket is absent the spool holds the events, and they
are delivered once the daemon binds it. Without the directory, the console displays
events locally and creates no spool.
An explicitly selected file must exist and be valid. An empty configuration
file enables the default spooled producer even without the directory.
To set the destination in Rust, pass `DeliveryConfig::configured(endpoint, source)`
to `Delivery::start_async`, then pass the handle to `Console::install(Some(handle))`.

A shared configuration can supply just an endpoint. By default the caller's
source determines its private spool, `sparrow-client/spool` in the state directory:
`XDG_STATE_HOME`, else systemd's `STATE_DIRECTORY`, else `~/.local/state`. Give concurrent producers with the same
source distinct spool directories. File paths in the TOML resolve beside it.

```toml
endpoint = "tcp://192.0.2.10:518"
expected_role = "production"
secret_file = "tcp.secret"
```

The configured producer retries in the background, replays its journal after
reconnection and reclaims confirmed segments. Choose the acknowledgement your
application needs.

| Operation | What success establishes |
| --- | --- |
| `console.flush().await?` | Earlier admitted output reached the local streams. Inspect the returned local refusal counts. |
| `delivery.try_send(event)` | `Admission::Queued` transfers an event into bounded memory. Inspect the admission result for overload. |
| `delivery.send(event).await?` | `Emitted::Spooled`: in confirmed spool mode, the event reached synchronized local disk. `Emitted::Queued`: the spool is still recovering and the event is held in memory, not durable. |
| `delivery.ready().await?` | The spool finished recovery and every event held during it is sequenced. Returns the failure of a spool that could not recover. |
| `delivery.clone().close_local(timeout).await?` | Spooled delivery flushed admitted events to local disk and stopped. Use this on shutdown when the server may be offline. Reopen the same spool to replay. |
| `delivery.shutdown_async(timeout).await?` | Sparrow durably acknowledged the admitted prefix and the worker stopped. Use this when shutdown requires remote confirmation. |

Starting a spooled producer returns once the spool is locked; a background task
scans the unconfirmed backlog while `Delivery::state()` reports `Recovering`. Events
emitted meanwhile wait in memory, in order, up to the spool byte budget, and are
written behind the backlog when the state becomes `Ready`. A queued event is not
durable until then and the next `flush_local`: a crash or a failed recovery loses
it, and a full queue fails the emit with `SendError::RecoveryQueueFull`. A failure
in the scan or its checks changes nothing on disk. It moves the producer to
`Failed` with the cause, logs the cause through the console and fails every later
emit while the process keeps running. Damage to a
segment the spool already confirmed is found only if that segment is replayed.

The default uses confirmed spooling. Memory-only configurations require a
remote acknowledgement for durable delivery. Inspect `Delivery::stats` for
remote admission, refusal and retry outcomes independently of console output.

## Capture existing output

Give a component that accepts `std::io::Write` a
`console.writer(ConsoleStream::Stdout)` or `ConsoleStream::Stderr` writer.
The writer forwards the original bytes and captures each line or 4096-byte
fragment, preserving invalid UTF-8 as bytes. A full queue returns `WouldBlock`.
Flush the writer to finish a partial line.

For child processes, enable Tokio's `process` feature and pipe the streams you
want to capture. `tee_child` forwards stdout and stderr concurrently, waiting
for output capacity. The caller reaps the child and checks its exit status.

```rust
use sparrow_client::Console;
use std::{io, process::{ExitStatus, Stdio}};
use tokio::process::Command;

async fn run_build(console: &Console) -> io::Result<ExitStatus> {
    let mut child = Command::new("make")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let captured = console.tee_child(&mut child).await;
    let status = child.wait().await?;
    captured?;
    Ok(status)
}
```

## Import files and streams

Create a `BulkImporter` with `BulkConfig::new(endpoint, staging_directory)`.
Use an absolute private staging directory and a stable job ID per input.
Bulk jobs have their own bounded queues and connections, so a large import
can run alongside application logging.

* For a completed file, `import_file(&input).await?` returns its final receipt.
  Use `import_files(inputs)` for bounded concurrency and results in completion order.
* For separate staging and publication, use
  `open(job_id, source, format).await?`, then `stage_file(path).await?`
  or `stage_stream(offset, reader).await?` for a Tokio `AsyncRead`.
  The staging allowance limits how far the reader can advance while offline.
* After an interruption, reopen the same job. Reattach an unfinished stream at
  `job.progress().borrow().staged` with a reader positioned at that byte. Supply
  the original unchanged file when resuming a partial file import.
* After EOF, `job.finish().await?` returns the remote store, artifact, byte
  count and range count. To stop locally and resume later, use `job.close().await?`.

The package includes runnable examples for the
[console](https://docs.rs/crate/sparrow-client/0.3.0/source/examples/console.rs),
[configured delivery](https://docs.rs/crate/sparrow-client/0.3.0/source/examples/configured.rs)
and [bulk files or stdin](https://docs.rs/crate/sparrow-client/0.3.0/source/examples/bulk.rs).
