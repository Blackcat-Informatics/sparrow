// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The live tail over RPC: a follow subscribes to the segment store once, filters each
//! flush on its own thread and hands what matches to the caller's callback.
//!
//! The store's subscription is the follow's bounded buffer, bounded in records by the
//! follow's capacity and in bytes by the store's per-subscriber byte bound. Three
//! flushes sit outside that buffer: the one being delivered to the callback, the one in
//! the one-slot hand-off channel and the one in the forwarding thread's hand while it
//! waits for the channel. The byte bound applies to the queued bytes only; the three
//! outside flushes are additional, and each is bounded by the flush limit, which is
//! 65,536 records and 16 MiB unless one request is larger and is a flush of its own. The
//! forwarding thread waits for room in the channel, so a callback that stalls leaves the
//! thread waiting and the subscription's queue fills. The store then drops the follow's
//! oldest flushes and adds the records to the `status` total as it drops them, so the
//! total is current during a stall and keeps losses a follow never takes as a gap. The
//! records also reach the callback in-band as a gap while the follow runs. Publishing
//! only appends to the subscription's queue under its own lock, so a stalled callback
//! slows neither intake nor any other subscriber. Ending the follow cancels the callback
//! task even while a delivery is outstanding.
//!
//! A follow that names a record to go on after subscribes first and then fixes the end of its
//! replay. The forwarding thread reads the held records up to that end, reports the end of the
//! replay, and leaves out of the subscription what the replay already held. The subscription fills
//! during the replay as it does during a stall. Each read of the replay holds a reader permit, as a
//! search does, and no permit while it waits for the callback.

use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
};

use sparrow_core::{
    Delivery, Error, QueryAlternatives, QueryCancellation, SegmentStore, Subscription, TailEdge,
    TailFilter, TailFlush, TailMatcher, TailReplay, TailResume, TailSeverity,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::{
    admission::Admission,
    rpc::{invalid, optional, optional_kind, stored_format},
    sparrow_capnp as wire,
};

/// Records a follow holds when its query names no capacity: the store's default bound on
/// the records of one flush. A request larger than the flush bounds is a flush of its own
/// and drops itself whenever it exceeds the capacity or the byte bound.
const DEFAULT_CAPACITY: usize = 65_536;
/// The most records a follow may ask to hold.
const MAX_CAPACITY: usize = 1_048_576;
/// The follows the query socket holds open at once, over all its connections. Each is one thread
/// and up to 64 MiB of queued records, so its group cannot use up the daemon's threads.
const MAX_QUERY_SOCKET_FOLLOWS: usize = 16;

struct Counters {
    active: AtomicU32,
    /// Records any follow lost, added by the store as each is dropped.
    dropped: Arc<AtomicU64>,
    /// One permit for each follow the query socket may still open.
    query_socket: Arc<Semaphore>,
}

impl Default for Counters {
    fn default() -> Self {
        Self {
            active: AtomicU32::default(),
            dropped: Arc::default(),
            query_socket: Arc::new(Semaphore::new(MAX_QUERY_SOCKET_FOLLOWS)),
        }
    }
}

/// The daemon's follows since it started: what `status` reports, and how many the query socket
/// may open. Clones share both.
#[derive(Clone, Default)]
pub(crate) struct Follows {
    counters: Arc<Counters>,
    through_query_socket: bool,
}

impl Follows {
    /// The same follows as a query-socket connection opens them, under that socket's limit.
    pub(crate) fn through_query_socket(self) -> Self {
        Self {
            through_query_socket: true,
            ..self
        }
    }

    pub(crate) fn encode(&self, mut out: wire::tail_follow_status::Builder<'_>) {
        out.set_active(self.counters.active.load(Ordering::Relaxed));
        out.set_dropped_records(self.counters.dropped.load(Ordering::Relaxed));
    }

    /// The place a new follow takes under the query socket's limit; other sockets have none.
    fn place(&self) -> Result<Option<OwnedSemaphorePermit>, Error> {
        if !self.through_query_socket {
            return Ok(None);
        }
        Arc::clone(&self.counters.query_socket)
            .try_acquire_owned()
            .map(Some)
            .map_err(|_| {
                Error::new(
                    "RESOURCE_LIMIT",
                    format!(
                        "the query socket already holds {MAX_QUERY_SOCKET_FOLLOWS} live tails, its limit; retry when one ends"
                    ),
                )
            })
    }
}

/// A follow as its query describes it.
pub(crate) struct Request {
    pub(crate) store_id: String,
    pub(crate) filter: TailFilter,
    pub(crate) capacity: usize,
    /// The identity of the held record to go on after.
    pub(crate) after: Option<String>,
}

/// Decode a follow query, refusing a malformed filter or an unbounded capacity.
pub(crate) fn decode(query: wire::tail_query::Reader<'_>) -> Result<Request, Error> {
    let store_id = query
        .get_store_id()
        .map_err(invalid)?
        .to_str()
        .map_err(invalid)?
        .to_owned();
    let capacity = match usize::try_from(query.get_capacity()).map_err(invalid)? {
        0 => DEFAULT_CAPACITY,
        capacity if capacity <= MAX_CAPACITY => capacity,
        _ => return Err(Error::input_bound("a follow holds at most 1048576 records")),
    };
    let filter = query.get_filter().map_err(invalid)?;
    let hosts = filter.get_host().map_err(invalid)?;
    let host = if hosts.is_empty() {
        None
    } else {
        let hosts = hosts
            .iter()
            .map(|host| Ok(host?.to_str()?.to_owned()))
            .collect::<capnp::Result<Vec<_>>>()
            .map_err(invalid)?;
        Some(QueryAlternatives::new(hosts)?)
    };
    let field = match filter
        .get_field()
        .map_err(invalid)?
        .which()
        .map_err(invalid)?
    {
        wire::optional_json_predicate::Absent(()) => None,
        wire::optional_json_predicate::Value(predicate) => {
            let predicate = predicate.map_err(invalid)?;
            Some(sparrow_core::JsonPredicate {
                path: optional(predicate.get_path().map_err(invalid)?).map_err(invalid)?,
                kind: optional_kind(predicate.get_kind().map_err(invalid)?).map_err(invalid)?,
                lexical: optional(predicate.get_lexical().map_err(invalid)?).map_err(invalid)?,
                decoded: optional(predicate.get_decoded().map_err(invalid)?).map_err(invalid)?,
            })
        }
    };
    let severity_floor = optional(filter.get_severity_floor().map_err(invalid)?)
        .map_err(invalid)?
        .map(|floor| TailSeverity::parse(&floor))
        .transpose()?;
    Ok(Request {
        store_id,
        filter: TailFilter {
            source: optional(filter.get_source().map_err(invalid)?).map_err(invalid)?,
            host,
            severity_floor,
            text: optional(filter.get_text().map_err(invalid)?).map_err(invalid)?,
            fields: field.into_iter().collect(),
        },
        capacity,
        after: optional(query.get_after().map_err(invalid)?).map_err(invalid)?,
    })
}

/// What the forwarding thread hands the callback task.
enum Event {
    /// The records of one flush that passed the filter.
    Batch {
        flush: Arc<TailFlush>,
        selected: Vec<usize>,
    },
    /// Records the follow lost, and every record it has lost.
    Gap { dropped: u64, total: u64 },
    /// Every held record of a resumed follow was handed on; what follows is live.
    Replayed,
    /// The follow cannot continue.
    Ended(Error),
}

/// Ends the follow when the callback task does, wherever the task ends: its subscription
/// closes, which releases the forwarding thread, and the follow leaves the count.
struct Running {
    subscription: Arc<Subscription>,
    follows: Follows,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.subscription.close();
        self.follows.counters.active.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The capability the caller holds while it follows. Ending it, or releasing it, cancels
/// the callback task even while a delivery is outstanding: the pending call is dropped,
/// which releases the forwarder's hand-off channel, the subscription and the count.
struct Handle {
    subscription: Arc<Subscription>,
    cancel: CancellationToken,
}

impl Handle {
    fn finish(&self) {
        self.cancel.cancel();
        self.subscription.close();
    }
}

impl wire::tail_follow::Server for Handle {
    async fn end(
        self: Rc<Self>,
        _: wire::tail_follow::EndParams,
        _: wire::tail_follow::EndResults,
    ) -> capnp::Result<()> {
        self.finish();
        Ok(())
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.finish();
    }
}

/// What admits the reads of a replay and ends them.
pub(crate) struct ReplayGate {
    pub(crate) admission: Arc<Admission>,
    /// Cancelled when the store session retires, which also ends its searches.
    pub(crate) session: QueryCancellation,
}

impl ReplayGate {
    /// Fail when the follow has ended, the daemon stops or the store session retires.
    fn checkpoint(&self, events: &mpsc::Sender<Event>) -> Result<(), Error> {
        if events.is_closed() {
            return Err(Error::new("CANCELLED", "the live tail ended"));
        }
        self.admission.require_open()?;
        self.session.checkpoint().map_err(|_| {
            Error::new(
                "SHUTTING_DOWN",
                "store session is reopening; retry on a new connection",
            )
        })
    }
}

/// Subscribe to `segments` once and forward what `matcher` passes to `callback`, after the held
/// records from `resume` on when it is given, whose gate governs the reads of those records.
///
/// Must run inside the connection's `LocalSet`, which drives the callback task.
///
/// # Errors
/// Returns the store's error when it refuses the capacity, and `RESOURCE_LIMIT` when the
/// query socket is at its limit or the forwarding thread cannot start, and the error of
/// [`TailResume::replay`].
pub(crate) fn follow(
    segments: &SegmentStore,
    follows: &Follows,
    matcher: TailMatcher,
    capacity: usize,
    resume: Option<(TailResume, ReplayGate)>,
    callback: wire::tail_callback::Client,
) -> Result<wire::tail_follow::Client, Error> {
    let place = follows.place()?;
    let subscription =
        Arc::new(segments.subscribe_counting(capacity, Arc::clone(&follows.counters.dropped))?);
    // Fixed after the subscription, so no record falls between the two.
    let replay = resume
        .map(|(resume, gate)| Ok::<_, Error>((resume.replay()?, gate)))
        .transpose()?;
    let (events, mut inbox) = mpsc::channel(1);
    let forwarder = std::thread::Builder::new()
        .name("tail-follow".into())
        .spawn({
            let subscription = Arc::clone(&subscription);
            move || {
                // The place is free again only when this thread has ended.
                let _place = place;
                forward(&subscription, matcher, replay, &events);
            }
        });
    if let Err(error) = forwarder {
        subscription.close();
        return Err(Error::new(
            "RESOURCE_LIMIT",
            format!("the live tail forwarder did not start: {error}"),
        ));
    }
    follows.counters.active.fetch_add(1, Ordering::Relaxed);
    let running = Running {
        subscription: Arc::clone(&subscription),
        follows: follows.clone(),
    };
    let cancel = CancellationToken::new();
    tokio::task::spawn_local({
        let cancel = cancel.clone();
        async move {
            let _running = running;
            loop {
                let event = tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    event = inbox.recv() => match event {
                        Some(event) => event,
                        None => break,
                    },
                };
                let ended = matches!(event, Event::Ended(_));
                let delivered = tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    delivered = deliver(&callback, &event) => delivered,
                };
                if let Err(error) = delivered {
                    tracing::warn!(%error, "live tail callback failed; the follow ends");
                    break;
                }
                if ended {
                    break;
                }
            }
        }
    });
    Ok(capnp_rpc::new_client(Handle {
        subscription,
        cancel,
    }))
}

/// Pass the held records of `replay` to the callback task. Returns where the live
/// records begin, or `None` when the follow ended.
fn forward_held(
    mut replay: TailReplay,
    gate: &ReplayGate,
    matcher: &mut TailMatcher,
    events: &mpsc::Sender<Event>,
) -> Option<TailEdge> {
    loop {
        let read = gate
            .admission
            .reader(std::panic::Location::caller())
            .map_err(Error::from)
            .and_then(|_permit| replay.next_batch(matcher, || gate.checkpoint(events)));
        let event = match read {
            Ok(Some(flush)) => Event::Batch {
                selected: (0..flush.records.len()).collect(),
                flush: Arc::new(flush),
            },
            Ok(None) => {
                return events
                    .blocking_send(Event::Replayed)
                    .is_ok()
                    .then(|| replay.edge());
            }
            Err(error) => {
                // A closed channel means the follow already ended; nothing is owed.
                let _ = events.blocking_send(Event::Ended(error));
                return None;
            }
        };
        if events.blocking_send(event).is_err() {
            return None;
        }
    }
}

/// Hand on the held records of `replay`, when it is given, then take the store's deliveries until
/// the follow or the store ends, passing each flush's matching records and each gap to the callback
/// task.
fn forward(
    subscription: &Subscription,
    mut matcher: TailMatcher,
    replay: Option<(TailReplay, ReplayGate)>,
    events: &mpsc::Sender<Event>,
) {
    let mut edge = None;
    if let Some((replay, gate)) = replay {
        edge = forward_held(replay, &gate, &mut matcher, events);
        if edge.is_none() {
            return;
        }
    }
    let mut total = 0_u64;
    while let Some(delivery) = subscription.recv() {
        let event = match delivery {
            Delivery::Gap { dropped } => {
                total = total.saturating_add(dropped);
                Event::Gap { dropped, total }
            }
            Delivery::Flush(flush) => match select(&mut matcher, &flush, edge) {
                Ok(selected) if selected.is_empty() => continue,
                Ok(selected) => Event::Batch { flush, selected },
                Err(error) => {
                    // A closed channel means the follow already ended; nothing is owed.
                    let _ = events.blocking_send(Event::Ended(error));
                    return;
                }
            },
        };
        if events.blocking_send(event).is_err() {
            return;
        }
    }
}

/// The records of `flush` that `matcher` passes, without those that the replay before `edge` held.
fn select(
    matcher: &mut TailMatcher,
    flush: &TailFlush,
    edge: Option<TailEdge>,
) -> Result<Vec<usize>, Error> {
    let mut selected = Vec::new();
    for (index, record) in flush.records.iter().enumerate() {
        if let Some(edge) = edge
            && !edge.is_live(flush.sequence, record.ordinal)?
        {
            continue;
        }
        if matcher.matches(record)? {
            selected.push(index);
        }
    }
    Ok(selected)
}

/// Hand one event to the callback and wait for it to return.
async fn deliver(callback: &wire::tail_callback::Client, event: &Event) -> capnp::Result<()> {
    let mut request = callback.deliver_request();
    let mut out = request.get().init_delivery();
    match event {
        Event::Batch { flush, selected } => {
            let mut batch = out.init_batch();
            batch.set_sequence(flush.sequence.get());
            let mut rows =
                batch
                    .init_records(u32::try_from(selected.len()).map_err(|_| {
                        capnp::Error::failed("a flush exceeds 2^32 records".into())
                    })?);
            for (slot, &index) in selected.iter().enumerate() {
                let record = &flush.records[index];
                let mut row = rows.reborrow().get(slot as u32);
                row.set_ordinal(record.ordinal.get());
                row.set_source(record.source.as_str());
                row.set_format(stored_format(record.format.label())?);
                row.reborrow()
                    .init_received_at()
                    .set_unix_millis(record.received_at_ms);
                row.set_bytes(&record.bytes);
            }
        }
        Event::Gap { dropped, total } => {
            let mut gap = out.init_gap();
            gap.set_dropped(*dropped);
            gap.set_total_dropped(*total);
        }
        Event::Replayed => out.set_replayed(()),
        Event::Ended(error) => {
            let mut ended = out.init_ended();
            ended.set_code(error.code);
            ended.set_message(&error.message);
            ended.set_retryable(error.is_retryable());
        }
    }
    request.send().promise.await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sparrow_core::{Config, InstanceRole, Store, segment_record_id};

    /// INVARIANT: a resumed follow hands on each record after its position once, in store order. A
    /// record accepted between the subscription and the end of the replay is in both, and is not
    /// handed on twice; one accepted after the end of the replay is only live, and is not left out.
    #[test]
    fn a_record_on_both_sides_of_the_handoff_is_handed_on_once() {
        let dir = tempfile::tempdir().expect("a directory");
        let files = tempfile::tempdir().expect("a directory");
        let mut store = Store::open(
            dir.path(),
            Config {
                instance_role: Some(InstanceRole::Scratch),
                ..sparrow_test_support::storage_config!(Config)
            },
        )
        .expect("the store opens");
        store
            .open_segment_store(files.path(), Default::default())
            .expect("the segment store opens");
        let ingest = |id: &str, bytes: &[u8]| {
            store
                .ingest(id, "app", "log", bytes, 1)
                .expect("the batch is ingested");
        };
        ingest("held", b"first\nheld\n");
        let segments = store.segment_store().expect("a segment store");
        let first = &segments
            .records_received_between(0, u64::MAX)
            .expect("the held records")[0];
        let resume = store
            .tail_resume(&segment_record_id(first.sequence, first.ordinal))
            .expect("a held record");

        let subscription = segments.subscribe(16).expect("a subscription");
        ingest("both", b"both\n");
        let replay = resume.replay().expect("a replay");
        ingest("live", b"live\n");
        let matcher = store
            .tail_matcher(TailFilter::default())
            .expect("a matcher");
        let gate = ReplayGate {
            admission: Admission::new(Arc::new(Semaphore::new(4))),
            session: QueryCancellation::default(),
        };
        let (events, mut inbox) = mpsc::channel(1);
        let mut seen = Vec::new();
        std::thread::scope(|scope| {
            scope.spawn(|| forward(&subscription, matcher, Some((replay, gate)), &events));
            for _ in 0..3 {
                seen.push(match inbox.blocking_recv().expect("an event") {
                    Event::Batch { flush, selected } => selected
                        .iter()
                        .map(|&index| {
                            String::from_utf8_lossy(&flush.records[index].bytes).into_owned()
                        })
                        .collect(),
                    Event::Replayed => vec!["(replayed)".to_owned()],
                    Event::Gap { .. } | Event::Ended(_) => vec!["(unexpected)".to_owned()],
                });
            }
            subscription.close();
        });
        assert_eq!(
            seen,
            [
                vec!["held\n".to_owned(), "both\n".to_owned()],
                vec!["(replayed)".to_owned()],
                vec!["live\n".to_owned()],
            ]
        );
    }

    /// INVARIANT: a replay in progress stops at its next checkpoint, with an error a client can
    /// retry, when the daemon stops and when the store session retires.
    #[test]
    fn a_replay_stops_when_the_daemon_or_the_store_session_does() {
        type Stop = fn(&ReplayGate);
        let stops: [Stop; 2] = [
            |gate| gate.admission.begin_shutdown(),
            |gate| gate.session.cancel(),
        ];
        for stop in stops {
            let gate = ReplayGate {
                admission: Admission::new(Arc::new(Semaphore::new(4))),
                session: QueryCancellation::default(),
            };
            let (events, _inbox) = mpsc::channel(1);
            gate.checkpoint(&events).expect("the replay goes on");
            stop(&gate);
            let stopped = gate.checkpoint(&events).expect_err("the replay stops");
            assert_eq!(stopped.code, "SHUTTING_DOWN");
        }
    }
}
