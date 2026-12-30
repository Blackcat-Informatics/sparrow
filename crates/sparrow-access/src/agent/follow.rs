// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The live tail for the CLI, as a stream of JSON lines, and for MCP, as one bounded window.
//!
//! Each record carries its identity, `segment:<sequence>:<ordinal>`, which is the position a later
//! tail goes on after. A requested position that the daemon does not confirm is a failure, because
//! a daemon that does not know the field starts at the live edge.

use std::{io::Write, rc::Rc, time::Duration};

use purrdf_lex::json::{
    self, Object, Value,
    record::{DecodeError, FromJson, Record},
};
use tokio::{sync::mpsc, time::Instant};

use super::{AgentError, Result, failure, invalid, optional, parse_kind, wire};

/// How often the CLI sends a request while it follows. The daemon closes a connection that sends
/// it no bytes for 60 seconds.
const KEEP_ALIVE: Duration = Duration::from_secs(30);
/// The rendered bytes of the records in one MCP window. The response holds them twice, once with
/// its quotes escaped, and must fit 8 MiB.
const WINDOW_BYTES: usize = 2 * 1024 * 1024;
/// The longest an MCP window waits for records, inside the 30 seconds one tool call may take.
pub(super) const MAX_WAIT_SECONDS: u32 = 20;
/// The most records of an MCP window.
pub(super) const MAX_WINDOW_RECORDS: u32 = 1000;

/// What a tail follows and the record it goes on after.
#[derive(Default)]
pub(crate) struct Input {
    store: String,
    after: Option<String>,
    source: Option<String>,
    hosts: Vec<String>,
    severity_floor: Option<String>,
    text: Option<String>,
    path: Option<String>,
    kind: Option<wire::JsonKind>,
    lexical: Option<String>,
    decoded: Option<String>,
    capacity: u32,
}

/// One MCP call: a tail that ends at its record limit, its byte limit or its wait.
pub(crate) struct Window {
    input: Input,
    limit: usize,
    wait: Duration,
}

struct Row {
    id: String,
    source: String,
    format: &'static str,
    received_at: String,
    bytes: Vec<u8>,
}

enum Delivery {
    Rows(Vec<Row>),
    Gap { dropped: u64, total: u64 },
    Replayed,
}

/// Hands each delivery to the reader and returns when it is taken, so that a slow reader fills the
/// daemon's bounded buffer and not this process.
struct Callback(mpsc::Sender<Result<Delivery>>);

impl wire::tail_callback::Server for Callback {
    async fn deliver(
        self: Rc<Self>,
        params: wire::tail_callback::DeliverParams,
        _: wire::tail_callback::DeliverResults,
    ) -> capnp::Result<()> {
        let delivery = decode(params.get()?.get_delivery()?);
        self.0
            .send(delivery)
            .await
            .map_err(|_| capnp::Error::failed("the tail's reader is gone".into()))
    }
}

/// The delivery, or why the tail ended.
fn decode(delivery: wire::tail_delivery::Reader<'_>) -> Result<Delivery> {
    Ok(match delivery.which()? {
        wire::tail_delivery::Batch(batch) => {
            let batch = batch?;
            let sequence = sparrow_core::SegmentSequence::new(batch.get_sequence());
            Delivery::Rows(
                batch
                    .get_records()?
                    .iter()
                    .map(|record| {
                        let ordinal = sparrow_core::Ordinal::new(record.get_ordinal());
                        Ok(Row {
                            id: sparrow_core::segment_record_id(sequence, ordinal),
                            source: record.get_source()?.to_str()?.to_owned(),
                            format: sparrow_client::format_label(record.get_format()?),
                            received_at: super::instant(record.get_received_at()?)?,
                            bytes: record.get_bytes()?.to_vec(),
                        })
                    })
                    .collect::<Result<_>>()?,
            )
        }
        wire::tail_delivery::Gap(gap) => {
            let gap = gap?;
            Delivery::Gap {
                dropped: gap.get_dropped(),
                total: gap.get_total_dropped(),
            }
        }
        wire::tail_delivery::Replayed(()) => Delivery::Replayed,
        wire::tail_delivery::Ended(error) => return Err(failure(error?)),
    })
}

impl Row {
    fn render(&self) -> Object {
        let (encoding, data) = match std::str::from_utf8(&self.bytes) {
            Ok(text) => ("utf8", text.to_owned()),
            Err(_) => ("base64", purrdf::xsd::canonical_base64(&self.bytes)),
        };
        self.describe()
            .with("encoding", encoding)
            .with("data", data)
    }

    /// The row without its bytes, which `bytes_read` returns by the identity.
    fn describe(&self) -> Object {
        Object::new()
            .with("record_id", self.id.as_str())
            .with("source", self.source.as_str())
            .with("format", self.format)
            .with("received_at", self.received_at.as_str())
            .with("byte_length", self.bytes.len().to_string())
    }
}

/// A running tail. Dropping it ends the follow.
struct Follow<'a> {
    client: &'a wire::sparrow::Client,
    deliveries: mpsc::Receiver<Result<Delivery>>,
    _follow: wire::tail_follow::Client,
}

impl Input {
    /// Parse `STORE_ID` and the options of the CLI's `tail`.
    fn parse(args: &[String]) -> Result<Self> {
        let mut args = args.iter();
        let mut input = Self {
            store: args
                .next()
                .ok_or_else(|| invalid("tail requires STORE_ID"))?
                .clone(),
            ..Self::default()
        };
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .ok_or_else(|| invalid(format!("missing value for {flag}")))?
                .clone();
            match flag.as_str() {
                "--after" => input.after = Some(value),
                "--source" => input.source = Some(value),
                "--host" => input.hosts.push(value),
                "--severity-floor" => input.severity_floor = Some(value),
                "--text" => input.text = Some(value),
                "--path" => input.path = Some(value),
                "--kind" => {
                    input.kind =
                        Some(parse_kind(&value).map_err(|error| invalid(error.to_string()))?);
                }
                "--lexical" => input.lexical = Some(value),
                "--decoded" => input.decoded = Some(value),
                "--capacity" => {
                    input.capacity = value
                        .parse()
                        .map_err(|_| invalid("capacity requires a number of records"))?;
                }
                _ => return Err(invalid(format!("unknown tail option: {flag}"))),
            }
        }
        Ok(input)
    }

    /// Start the tail.
    ///
    /// # Errors
    /// The daemon's refusal, and `UNSUPPORTED` when the daemon did not confirm the position to go
    /// on after. Nothing it delivered is returned then.
    async fn start<'a>(&self, client: &'a wire::sparrow::Client) -> Result<Follow<'a>> {
        let mut request = client.tail_follow_request();
        let mut query = request.get().init_query();
        query.set_store_id(&self.store);
        query.set_capacity(self.capacity);
        optional(query.reborrow().init_after(), &self.after);
        let mut filter = query.init_filter();
        optional(filter.reborrow().init_source(), &self.source);
        optional(
            filter.reborrow().init_severity_floor(),
            &self.severity_floor,
        );
        optional(filter.reborrow().init_text(), &self.text);
        let hosts = u32::try_from(self.hosts.len()).map_err(|_| invalid("too many hosts"))?;
        let mut names = filter.reborrow().init_host(hosts);
        for (index, host) in (0..hosts).zip(&self.hosts) {
            names.set(index, host);
        }
        if self.kind.is_some()
            || [&self.path, &self.lexical, &self.decoded]
                .iter()
                .any(|part| part.is_some())
        {
            let mut field = filter.init_field().init_value();
            optional(field.reborrow().init_path(), &self.path);
            optional(field.reborrow().init_lexical(), &self.lexical);
            optional(field.reborrow().init_decoded(), &self.decoded);
            if let Some(kind) = self.kind {
                field.init_kind().set_value(kind);
            }
        }
        let (sender, deliveries) = mpsc::channel(1);
        request
            .get()
            .set_callback(capnp_rpc::new_client(Callback(sender)));
        let response = request.send().promise.await?;
        let started = match response.get()?.get_result()?.which()? {
            wire::result::Ok(started) => started?,
            wire::result::Error(error) => return Err(failure(error?)),
        };
        let resumed = match started.get_resumed_after()?.which()? {
            wire::optional_text::Absent(()) => None,
            wire::optional_text::Value(value) => Some(value?.to_str()?),
        };
        if resumed != self.after.as_deref() {
            return Err(AgentError {
                code: "UNSUPPORTED".into(),
                message: "the daemon did not confirm the resume position, so its tail may start at the live edge; use a daemon that resumes live tails".into(),
                retryable: false,
            });
        }
        Ok(Follow {
            client,
            deliveries,
            _follow: started.get_follow()?,
        })
    }
}

impl Follow<'_> {
    /// The next delivery. Cancelling the wait loses none.
    ///
    /// # Errors
    /// Why the tail ended.
    async fn next(&mut self) -> Result<Delivery> {
        match self.deliveries.recv().await {
            Some(delivery) => delivery,
            None => {
                // The daemon ended the follow or the connection closed. A request tells which.
                self.keep_alive().await?;
                Err(AgentError {
                    code: "SHUTTING_DOWN".into(),
                    message: "the daemon ended the live tail".into(),
                    retryable: true,
                })
            }
        }
    }

    async fn keep_alive(&self) -> Result<()> {
        sparrow_client::Discovery::fetch(self.client).await?;
        Ok(())
    }
}

/// Follow a live tail and write each record, gap and end of replay to `out` as one JSON line, until
/// the tail ends. `args` are the arguments after the command's name.
///
/// # Errors
/// The daemon's refusal, why the tail ended, and a failed write. The identity of the last record
/// written is the position to resume after.
pub async fn run_tail(
    connection: &sparrow_client::Client,
    args: &[String],
    out: &mut impl Write,
) -> Result<()> {
    let input = Input::parse(args)?;
    let mut follow = input.start(connection.capability()).await?;
    let mut last = input.after;
    let mut keep_alive = tokio::time::interval(KEEP_ALIVE);
    loop {
        let delivery = tokio::select! {
            delivery = follow.next() => delivery?,
            _ = keep_alive.tick() => {
                follow.keep_alive().await?;
                continue;
            }
        };
        match delivery {
            Delivery::Rows(rows) => {
                for row in rows {
                    line(out, Object::new().with("record", row.render()))?;
                    last = Some(row.id);
                }
            }
            Delivery::Gap { dropped, total } => line(
                out,
                Object::new().with(
                    "gap",
                    gap(dropped, last.as_deref()).with("total_dropped", total.to_string()),
                ),
            )?,
            Delivery::Replayed => line(out, Object::new().with("replayed", true))?,
        }
        out.flush().map_err(unwritten)?;
    }
}

fn line(out: &mut impl Write, value: Object) -> Result<()> {
    writeln!(out, "{}", json::write_compact(&value.into())).map_err(unwritten)
}

fn unwritten(error: std::io::Error) -> AgentError {
    sparrow_client::Error::Io(error).into()
}

/// The records lost, and the record before them: a tail that goes on after it reads them again
/// while the store holds them.
fn gap(dropped: u64, after: Option<&str>) -> Object {
    Object::new()
        .with("dropped", dropped.to_string())
        .with("after", after)
}

impl Window {
    pub(super) fn decode(fields: &mut Record<'_>) -> std::result::Result<Self, DecodeError> {
        let bounded = |value: u32, name: &str, most: u32| {
            if (1..=most).contains(&value) {
                Ok(value)
            } else {
                Err(DecodeError::custom(format!("{name} requires 1 to {most}")))
            }
        };
        let limit = fields.raw("limit")?.map(u32::from_json).transpose()?;
        let wait = fields
            .raw("wait_seconds")?
            .map(u32::from_json)
            .transpose()?;
        let kind: Option<String> = fields.optional("kind")?;
        Ok(Self {
            limit: bounded(limit.unwrap_or(200), "limit", MAX_WINDOW_RECORDS)? as usize,
            wait: Duration::from_secs(
                bounded(wait.unwrap_or(5), "wait_seconds", MAX_WAIT_SECONDS)?.into(),
            ),
            input: Input {
                store: fields.required("store_id")?,
                after: fields.optional("after")?,
                source: fields.optional("source")?,
                hosts: fields.optional("hosts")?.unwrap_or_default(),
                severity_floor: fields.optional("severity_floor")?,
                text: fields.optional("text")?,
                path: fields.optional("path")?,
                kind: kind.as_deref().map(parse_kind).transpose()?,
                lexical: fields.optional("lexical")?,
                decoded: fields.optional("decoded")?,
                capacity: 0,
            },
        })
    }

    pub(super) async fn execute(&self, client: &wire::sparrow::Client) -> Result<Value> {
        let deadline = Instant::now() + self.wait;
        let mut follow = self.input.start(client).await?;
        let mut rows = Vec::new();
        let mut used = 0;
        let mut gaps = Vec::new();
        let mut last = self.input.after.clone();
        let mut replayed = false;
        let mut ended = Value::Null;
        let stop = 'window: loop {
            let delivery = match tokio::time::timeout_at(deadline, follow.next()).await {
                Err(_) => break "wait",
                // What the window holds is returned. The next call meets the failure again.
                Ok(Err(error)) if !rows.is_empty() || !gaps.is_empty() => {
                    ended = error.json();
                    break "ended";
                }
                Ok(delivery) => delivery?,
            };
            match delivery {
                Delivery::Rows(found) => {
                    for row in found {
                        let mut rendered: Value = row.render().into();
                        let mut size = json::write_compact(&rendered).len();
                        if used + size > WINDOW_BYTES {
                            if !rows.is_empty() {
                                break 'window "bytes";
                            }
                            // One record over the bound is named, so that the tail goes on.
                            rendered = row
                                .describe()
                                .with("encoding", Value::Null)
                                .with("data", Value::Null)
                                .into();
                            size = json::write_compact(&rendered).len();
                        }
                        used += size;
                        rows.push(rendered);
                        last = Some(row.id);
                        if rows.len() == self.limit {
                            break 'window "limit";
                        }
                    }
                }
                Delivery::Gap { dropped, .. } => {
                    gaps.push(Value::from(gap(dropped, last.as_deref())));
                }
                Delivery::Replayed => replayed = true,
            }
        };
        Ok(Object::new()
            .with("operation", "records_tail")
            .with("store_id", self.input.store.as_str())
            .with("resumed_after", self.input.after.as_deref())
            .with("rows", Value::array(rows))
            .with("gaps", Value::array(gaps))
            .with("replay_complete", replayed || self.input.after.is_none())
            .with("stop_reason", stop)
            .with("ended", ended)
            .with("next_after", last.as_deref())
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A daemon that does not know `after`: it follows from the live edge and does not repeat it.
    struct LiveEdgeDaemon;

    struct Ended;

    impl wire::tail_follow::Server for Ended {}

    impl wire::sparrow::Server for LiveEdgeDaemon {
        async fn tail_follow(
            self: Rc<Self>,
            _: wire::sparrow::TailFollowParams,
            mut results: wire::sparrow::TailFollowResults,
        ) -> capnp::Result<()> {
            let mut started = results.get().init_result().init_ok();
            started.set_store_id("store:live-edge");
            started.set_follow(capnp_rpc::new_client(Ended));
            Ok(())
        }
    }

    /// INVARIANT: a daemon that ignores the resume position is a typed failure, never a tail that
    /// silently starts at the live edge. The same daemon serves a tail without a position.
    #[tokio::test(flavor = "current_thread")]
    async fn a_daemon_that_ignores_the_position_is_not_a_resumed_tail() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let daemon: wire::sparrow::Client = capnp_rpc::new_client(LiveEdgeDaemon);
                let mut input = Input {
                    store: "store:live-edge".into(),
                    ..Input::default()
                };
                assert!(input.start(&daemon).await.is_ok());

                input.after = Some("segment:00000000000000000007:3".into());
                let refused = input.start(&daemon).await.err().expect("no resumed tail");
                assert_eq!(refused.code, "UNSUPPORTED");
                assert!(!refused.retryable);
            })
            .await;
    }
}
