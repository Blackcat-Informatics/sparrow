// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! Bounded tracing capture feeding the single producer delivery path.

use crate::{
    Console, Delivery, EventField, EventKind, EventLevel, EventSpan, FieldValue, ProducerEvent,
};
use std::{
    fmt::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

pub(super) const TEXT_LIMIT: usize = 4096;
const FIELD_BYTES: usize = 16 * 1024;
const SPAN_BYTES: usize = 16 * 1024;
const LIVE_SPANS: usize = 1024;

/// Composable structured logging layer; never installs a global subscriber.
///
/// Attach one Sparrow layer to a subscriber implementing `LookupSpan`, alongside
/// other application layers. Callbacks perform no transport I/O or queue waits.
///
/// The layer delivers events, each with the span context it was emitted in. It delivers no
/// record of the spans themselves unless [`Self::with_span_records`] asks for them.
///
/// At most 1024 live span snapshots, each charged at most 16 KiB, are retained.
/// A failed span update invalidates its context rather than publishing stale fields.
/// Capture failures enter `Delivery`'s drop counters and prevent a clean flush fence.
/// An event inside a span that this layer did not capture, because a filter hid the span, the
/// live span limit was reached or a field of the new span was over its bound, is delivered with
/// the context of the captured spans.
/// User-defined formatters still control their own computation and allocations.
pub struct TracingLayer {
    output: Output,
    slots: Arc<AtomicUsize>,
    span_records: bool,
}

enum Output {
    Remote(Delivery),
    Console(Console),
}

/// The snapshot of one span. It holds one of the layer's slots until it is dropped.
struct SpanCapture {
    owner: Arc<AtomicUsize>,
    /// An update of the span failed, so the snapshot may be stale.
    invalid: AtomicBool,
    snapshot: Mutex<EventSpan>,
}
impl Drop for SpanCapture {
    fn drop(&mut self) {
        self.owner.fetch_sub(1, Ordering::SeqCst);
    }
}

impl TracingLayer {
    /// Share the existing delivery worker and its diagnostics/fences.
    pub fn new(delivery: Delivery) -> Self {
        Self {
            output: Output::Remote(delivery),
            slots: Arc::new(AtomicUsize::new(0)),
            span_records: false,
        }
    }

    /// Also deliver a record for each span creation, field update, enter, exit, close and
    /// follows-from relation. An instrumented future enters and exits its span on each poll,
    /// so these records can far outnumber the events.
    #[must_use]
    pub fn with_span_records(mut self) -> Self {
        self.span_records = true;
        self
    }

    pub(super) fn with_console(console: Console) -> Self {
        Self {
            slots: console.slots.clone(),
            output: Output::Console(console),
            span_records: false,
        }
    }

    fn capture_failed(&self) {
        match &self.output {
            Output::Remote(delivery) => delivery.capture_failed(),
            Output::Console(console) => console.capture_failed(),
        }
    }

    /// The admission result is not returned to the subscriber: a tracing layer has no caller
    /// to tell, and logging a drop from inside the log path would feed the queue it is
    /// reporting on. Every refusal is nevertheless visible: `try_send` counts it by reason in
    /// `Delivery::stats`, and the next flush or shutdown returns it as `FlushError::Dropped`.
    fn emit(&self, event: Result<ProducerEvent, ()>) {
        match event {
            Ok(event) => match &self.output {
                Output::Console(console) => console.emit(event),
                Output::Remote(delivery) => {
                    delivery.observe(event);
                }
            },
            Err(()) => self.capture_failed(),
        }
    }

    fn observation<S>(
        &self,
        metadata: &Metadata<'_>,
        kind: EventKind,
        fields: Vec<EventField>,
        id: Option<&Id>,
        follows: Option<&Id>,
        ctx: &Context<'_, S>,
    ) -> Result<ProducerEvent, ()>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let mut event = ProducerEvent {
            sequence: 0,
            event_time: crate::unix_millis_now().map_err(|_| ())?,
            kind,
            level: match *metadata.level() {
                tracing::Level::ERROR => EventLevel::Error,
                tracing::Level::WARN => EventLevel::Warn,
                tracing::Level::INFO => EventLevel::Info,
                tracing::Level::DEBUG => EventLevel::Debug,
                tracing::Level::TRACE => EventLevel::Trace,
            },
            name: bounded_text(metadata.name())?,
            target: bounded_text(metadata.target())?,
            fields,
            context: Vec::new(),
            // A lifecycle record is about this span and needs its identity. `with_span` gives
            // an event the identity of the innermost captured span.
            span: id
                .filter(|_| kind != EventKind::Log)
                .map(|id| self.span_identity(id, ctx))
                .transpose()?,
            follows_from: follows.map(|id| self.span_identity(id, ctx)).transpose()?,
        };
        let span = id.map(|id| ctx.span(id).ok_or(())).transpose()?;
        with_span(&mut event, &self.slots, span)?;
        Ok(event)
    }

    fn span_identity<S>(&self, id: &Id, ctx: &Context<'_, S>) -> Result<u64, ()>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let span = ctx.span(id).ok_or(())?;
        let extensions = span.extensions();
        let capture = extensions.get::<SpanCapture>().ok_or(())?;
        if !Arc::ptr_eq(&capture.owner, &self.slots) || capture.invalid.load(Ordering::SeqCst) {
            return Err(());
        }
        Ok(capture.snapshot.try_lock().map_err(|_| ())?.id)
    }

    fn lifecycle<S>(&self, id: &Id, kind: EventKind, follows: Option<&Id>, ctx: &Context<'_, S>)
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        if !self.span_records {
            return;
        }
        // Instrumented futures enter and exit on each poll. The registry maintains current
        // scope, and a standalone terminal displays neither of these observations.
        if matches!(kind, EventKind::SpanEnter | EventKind::SpanExit)
            && matches!(&self.output, Output::Console(console) if console.delivery().is_none())
        {
            return;
        }
        let result = ctx.span(id).ok_or(()).and_then(|span| {
            self.observation(span.metadata(), kind, Vec::new(), Some(id), follows, ctx)
        });
        self.emit(result);
    }
}

impl<S> Layer<S> for TracingLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            self.capture_failed();
            return;
        };
        let held = self
            .slots
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                (count < LIVE_SPANS).then_some(count + 1)
            })
            .is_ok();
        if !held {
            self.capture_failed();
            return;
        }
        let snapshot: Result<_, ()> = (|| {
            let mut visitor = Fields::default();
            attrs.record(&mut visitor);
            // The nearest captured ancestor: a context is an unbroken parent chain, also when
            // a span between the two has no capture.
            let parent = span
                .scope()
                .skip(1)
                .find(|ancestor| ancestor.extensions().get::<SpanCapture>().is_some())
                .map(|ancestor| ancestor.id());
            let snapshot = EventSpan {
                id: match &self.output {
                    Output::Remote(delivery) => Some(delivery),
                    Output::Console(console) => console.delivery(),
                }
                .map_or_else(
                    || Ok(id.into_u64()),
                    |delivery| delivery.next_span_id().map_err(|_| ()),
                )?,
                parent: parent
                    .as_ref()
                    .map(|parent| self.span_identity(parent, &ctx))
                    .transpose()?,
                name: bounded_text(attrs.metadata().name())?,
                target: bounded_text(attrs.metadata().target())?,
                fields: visitor.finish()?,
            };
            check_snapshot(&snapshot)?;
            Ok(snapshot)
        })();
        // A span whose snapshot fails stays without a capture, like one at the limit: nothing
        // stale can be published, so its events keep the context they have.
        let Ok(snapshot) = snapshot else {
            self.slots.fetch_sub(1, Ordering::SeqCst);
            self.capture_failed();
            return;
        };
        let capture = SpanCapture {
            owner: self.slots.clone(),
            invalid: AtomicBool::new(false),
            snapshot: Mutex::new(snapshot),
        };
        let mut extensions = span.extensions_mut();
        if extensions.get_mut::<SpanCapture>().is_some() {
            self.capture_failed();
            return;
        }
        extensions.insert(capture);
        drop(extensions);
        drop(span);
        self.lifecycle(id, EventKind::SpanNew, None, &ctx);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let result = (|| {
            let span = ctx.span(id).ok_or(())?;
            let extensions = span.extensions();
            let Some(capture) = extensions.get::<SpanCapture>() else {
                // No snapshot to update; only a requested span record is lost.
                return if self.span_records { Err(()) } else { Ok(None) };
            };
            if !Arc::ptr_eq(&capture.owner, &self.slots) {
                return Err(());
            }
            let update = (|| {
                if capture.invalid.load(Ordering::SeqCst) {
                    return Err(());
                }
                let mut visitor = Fields::default();
                values.record(&mut visitor);
                let fields = visitor.finish()?;
                let mut state = capture.snapshot.try_lock().map_err(|_| ())?;
                let mut snapshot = state.clone();
                for field in &fields {
                    if let Some(old) = snapshot
                        .fields
                        .iter_mut()
                        .find(|old| old.name == field.name)
                    {
                        *old = field.clone();
                    } else {
                        snapshot.fields.push(field.clone());
                    }
                }
                check_snapshot(&snapshot)?;
                *state = snapshot;
                Ok(fields)
            })();
            if update.is_err() {
                capture.invalid.store(true, Ordering::SeqCst);
            }
            let fields = update?;
            drop(extensions);
            if !self.span_records {
                return Ok(None);
            }
            self.observation(
                span.metadata(),
                EventKind::SpanRecord,
                fields,
                Some(id),
                None,
                &ctx,
            )
            .map(Some)
        })();
        if let Some(result) = result.transpose() {
            self.emit(result);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let result = (|| {
            let mut visitor = Fields::default();
            event.record(&mut visitor);
            let id = ctx.event_span(event).map(|span| span.id());
            self.observation(
                event.metadata(),
                EventKind::Log,
                visitor.finish()?,
                id.as_ref(),
                None,
                &ctx,
            )
        })();
        self.emit(result);
    }
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.lifecycle(id, EventKind::SpanEnter, None, &ctx);
    }
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.lifecycle(id, EventKind::SpanExit, None, &ctx);
    }
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.lifecycle(&id, EventKind::SpanClose, None, &ctx);
        if let Some(span) = ctx.span(&id) {
            let mut extensions = span.extensions_mut();
            if extensions
                .get_mut::<SpanCapture>()
                .is_some_and(|capture| Arc::ptr_eq(&capture.owner, &self.slots))
            {
                extensions.remove::<SpanCapture>();
            }
        }
    }
    fn on_follows_from(&self, id: &Id, follows: &Id, ctx: Context<'_, S>) {
        self.lifecycle(id, EventKind::SpanFollowsFrom, Some(follows), &ctx);
    }
    fn on_id_change(&self, old: &Id, new: &Id, ctx: Context<'_, S>) {
        // A remapping subscriber needs an explicit wire identity law; refuse
        // subsequent snapshots instead of silently changing producer identity.
        for id in [old, new] {
            if let Some(span) = ctx.span(id)
                && let Some(capture) = span.extensions().get::<SpanCapture>()
            {
                capture.invalid.store(true, Ordering::SeqCst);
            }
        }
        self.capture_failed();
    }
}

/// Add the captured spans of the scope to the event. A span without a capture is left out; a
/// capture that is invalid refuses the event, since its fields may be stale.
fn with_span<'a, S>(
    event: &mut ProducerEvent,
    slots: &Arc<AtomicUsize>,
    span: Option<tracing_subscriber::registry::SpanRef<'a, S>>,
) -> Result<(), ()>
where
    S: LookupSpan<'a>,
{
    let mut bytes = event.admission_bytes().map_err(|_| ())?;
    if let Some(span) = span {
        // Walk leaf-to-root: Scope::from_root would first collect an unbounded ancestry.
        for span in span.scope() {
            let extensions = span.extensions();
            let Some(capture) = extensions.get::<SpanCapture>() else {
                continue;
            };
            if event.context.len() == crate::MAX_EVENT_SPANS {
                return Err(());
            }
            if !Arc::ptr_eq(&capture.owner, slots) || capture.invalid.load(Ordering::SeqCst) {
                return Err(());
            }
            let snapshot = capture.snapshot.try_lock().map_err(|_| ())?;
            bytes += snapshot.admission_bytes().map_err(|_| ())?;
            if bytes > crate::MAX_EVENT_BYTES {
                return Err(());
            }
            event.context.push(snapshot.clone());
        }
        event.span = event.context.first().map(|leaf| leaf.id);
        event.context.reverse();
    }
    event.admission_bytes().map_err(|_| ())?;
    Ok(())
}

pub(super) fn in_current_span(
    mut event: ProducerEvent,
    slots: &Arc<AtomicUsize>,
) -> Result<ProducerEvent, ()> {
    tracing::dispatcher::get_default(|dispatch| {
        let current = dispatch.current_span();
        let our_layer = dispatch
            .downcast_ref::<TracingLayer>()
            .is_some_and(|layer| Arc::ptr_eq(&layer.slots, slots));
        let span = match (our_layer, current.id()) {
            (true, Some(id)) => Some(
                dispatch
                    .downcast_ref::<tracing_subscriber::Registry>()
                    .and_then(|registry| registry.span(id))
                    .ok_or(())?,
            ),
            _ => None,
        };
        with_span(&mut event, slots, span)
    })?;
    Ok(event)
}

fn check_snapshot(span: &EventSpan) -> Result<(), ()> {
    if span.admission_bytes().map_err(|_| ())? > SPAN_BYTES {
        return Err(());
    }
    Ok(())
}

pub(super) fn bounded_text(value: &str) -> Result<String, ()> {
    if value.len() > TEXT_LIMIT {
        return Err(());
    }
    Ok(value.to_owned())
}

#[derive(Default)]
pub(super) struct Fields {
    fields: Vec<EventField>,
    bytes: usize,
    failed: bool,
}
impl Fields {
    pub(super) fn failed(&self) -> bool {
        self.failed
    }
    pub(super) fn finish(self) -> Result<Vec<EventField>, ()> {
        if self.failed {
            Err(())
        } else {
            Ok(self.fields)
        }
    }
    pub(super) fn push(&mut self, name: &str, value: FieldValue) {
        if self.failed {
            return;
        }
        let bytes = match &value {
            FieldValue::Text(v) | FieldValue::Debug(v) | FieldValue::Error(v) => v.len(),
            FieldValue::Bytes(v) => v.len(),
            _ => 16,
        };
        let charge = bytes + name.len() + 128;
        if name.len() > TEXT_LIMIT
            || self.fields.len() == crate::MAX_EVENT_FIELDS
            || charge > FIELD_BYTES - self.bytes
        {
            self.failed = true;
            return;
        }
        self.bytes += charge;
        self.fields.push(EventField {
            name: name.to_owned(),
            value,
        });
    }
    fn text(&mut self, field: &Field, value: Result<String, ()>, kind: fn(String) -> FieldValue) {
        match value {
            Ok(value) => self.push(field.name(), kind(value)),
            Err(()) => self.failed = true,
        }
    }
}

struct Render {
    text: String,
    failed: bool,
}
impl fmt::Write for Render {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if self.failed || value.len() > TEXT_LIMIT - self.text.len() {
            self.failed = true;
            return Err(fmt::Error);
        }
        self.text.push_str(value);
        Ok(())
    }
}
pub(super) fn render(value: fmt::Arguments<'_>) -> Result<String, ()> {
    let mut out = Render {
        text: String::new(),
        failed: false,
    };
    let result = out.write_fmt(value);
    if result.is_err() || out.failed {
        Err(())
    } else {
        Ok(out.text)
    }
}

impl Visit for Fields {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.push(field.name(), FieldValue::Signed(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.push(field.name(), FieldValue::Unsigned(value));
    }
    fn record_i128(&mut self, field: &Field, value: i128) {
        self.push(field.name(), FieldValue::Signed128(value));
    }
    fn record_u128(&mut self, field: &Field, value: u128) {
        self.push(field.name(), FieldValue::Unsigned128(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.push(field.name(), FieldValue::Boolean(value));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.push(field.name(), FieldValue::Float64Bits(value.to_bits()));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if !self.failed {
            self.text(field, bounded_text(value), FieldValue::Text);
        }
    }
    fn record_bytes(&mut self, field: &Field, value: &[u8]) {
        if self.failed {
            return;
        }
        if value.len() > TEXT_LIMIT {
            self.failed = true;
            return;
        }
        self.push(field.name(), FieldValue::Bytes(value.to_owned()));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if !self.failed {
            self.text(field, render(format_args!("{value:?}")), FieldValue::Debug);
        }
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        if !self.failed {
            self.text(field, render(format_args!("{value}")), FieldValue::Error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DeliveryConfig, DropReason, FlushError};
    use std::time::Duration;
    use tracing_subscriber::{filter::filter_fn, layer::Identity, prelude::*};

    fn idle_delivery() -> Delivery {
        Delivery::idle(DeliveryConfig::lossy(
            crate::Endpoint::Unix("absent.sock".into()),
            "span-records",
        ))
    }

    fn one_event_in_a_busy_span(layer: TracingLayer) {
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            let cause = tracing::info_span!("cause");
            let work = tracing::info_span!("work", state = "before");
            work.follows_from(&cause);
            work.record("state", "after");
            work.in_scope(|| tracing::info!("inside"));
        });
    }

    fn names(event: &ProducerEvent) -> Vec<&str> {
        event.context.iter().map(|span| &*span.name).collect()
    }

    /// A producer that asks for nothing ships its events with their current span context, and
    /// no record of the spans, from either constructor of the layer.
    #[test]
    fn a_layer_without_a_setting_delivers_events_and_no_span_records() {
        let direct = idle_delivery();
        one_event_in_a_busy_span(TracingLayer::new(direct.clone()));
        let shown = idle_delivery();
        let console =
            Console::with_writers(Some(shown.clone()), std::io::sink(), std::io::sink(), false)
                .unwrap();
        one_event_in_a_busy_span(console.layer());
        for delivery in [direct, shown] {
            let events = delivery.queued();
            assert_eq!(events.len(), 1, "{events:?}");
            assert_eq!(events[0].kind, EventKind::Log);
            assert_eq!(names(&events[0]), ["work"]);
            assert_eq!(
                events[0].context[0].fields[0].value,
                FieldValue::Text("after".into())
            );
            assert_eq!(delivery.stats().unwrap().dropped_sequences, 0);
        }
    }

    /// The switch adds every span lifecycle record around the same event.
    #[test]
    fn with_span_records_delivers_the_span_lifecycle() {
        let delivery = idle_delivery();
        one_event_in_a_busy_span(TracingLayer::new(delivery.clone()).with_span_records());
        let kinds: Vec<_> = delivery.queued().iter().map(|event| event.kind).collect();
        assert_eq!(
            kinds,
            [
                EventKind::SpanNew,
                EventKind::SpanNew,
                EventKind::SpanFollowsFrom,
                EventKind::SpanRecord,
                EventKind::SpanEnter,
                EventKind::Log,
                EventKind::SpanExit,
                EventKind::SpanClose,
                EventKind::SpanClose,
            ]
        );
    }

    /// An application layer that keeps the span named `hidden` from the Sparrow layer.
    struct Hides(TracingLayer);
    impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Hides {
        fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
            if attrs.metadata().name() != "hidden" {
                self.0.on_new_span(attrs, id, ctx);
            }
        }
        fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
            self.0.on_event(event, ctx);
        }
        fn on_close(&self, id: Id, ctx: Context<'_, S>) {
            self.0.on_close(id, ctx);
        }
    }

    /// Hiding a span from this layer costs an event that span's context and nothing else:
    /// events directly in it, and in a captured span below it, are delivered.
    #[test]
    fn an_event_under_a_span_without_a_capture_keeps_the_context_it_has() {
        let wrapped = idle_delivery();
        let filtered = idle_delivery();
        let subscribers = [
            tracing::Dispatch::new(
                tracing_subscriber::registry().with(Hides(TracingLayer::new(wrapped.clone()))),
            ),
            // The unfiltered layer keeps the hidden span enabled in the registry.
            tracing::Dispatch::new(
                tracing_subscriber::registry().with(Identity::new()).with(
                    TracingLayer::new(filtered.clone())
                        .with_filter(filter_fn(|metadata| metadata.name() != "hidden")),
                ),
            ),
        ];
        for subscriber in subscribers {
            tracing::dispatcher::with_default(&subscriber, || {
                tracing::info_span!("hidden").in_scope(|| tracing::info!("alone"));
                let outer = tracing::info_span!("outer").entered();
                let hidden = tracing::info_span!("hidden").entered();
                tracing::info!("direct");
                tracing::info_span!("inner").in_scope(|| tracing::info!("below"));
                drop(hidden);
                drop(outer);
            });
        }
        for delivery in [wrapped, filtered] {
            let events = delivery.queued();
            let contexts: Vec<_> = events.iter().map(names).collect();
            assert_eq!(contexts, [vec![], vec!["outer"], vec!["outer", "inner"]]);
            assert_eq!(events[0].span, None);
            assert_eq!(events[1].span, Some(events[1].context[0].id));
            assert_eq!(events[2].span, Some(events[2].context[1].id));
            assert_eq!(delivery.stats().unwrap().dropped_sequences, 0);
        }
    }

    /// A span refused at creation, here for a field over its bound, is one counted capture
    /// failure. Events in it and in a span below it are delivered, and it holds no slot.
    #[test]
    fn a_span_refused_at_creation_costs_its_context_and_no_event() {
        let delivery = idle_delivery();
        let layer = TracingLayer::new(delivery.clone());
        let slots = layer.slots.clone();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            let _outer = tracing::info_span!("outer").entered();
            let _refused =
                tracing::info_span!("refused", body = "x".repeat(TEXT_LIMIT + 1)).entered();
            assert_eq!(slots.load(Ordering::SeqCst), 1);
            tracing::info!("direct");
            tracing::info_span!("inner").in_scope(|| tracing::info!("below"));
        });
        let events = delivery.queued();
        let contexts: Vec<_> = events.iter().map(names).collect();
        assert_eq!(contexts, [vec!["outer"], vec!["outer", "inner"]]);
        let dropped = delivery.stats().unwrap().dropped_by_reason;
        assert_eq!(dropped[DropReason::Invalid as usize], 1);
        assert_eq!(slots.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn formatter_refusal_is_sticky_even_if_user_debug_swallows_the_error() {
        struct Swallows;
        impl fmt::Debug for Swallows {
            fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                let _ = out.write_str(&"x".repeat(TEXT_LIMIT + 1));
                out.write_str("")
            }
        }
        assert!(render(format_args!("{:?}", Swallows)).is_err());
        assert_eq!(render(format_args!("hello {}", 42)).unwrap(), "hello 42");
    }

    #[test]
    fn independent_subscribers_share_the_producer_span_identity_allocator() {
        let dir = tempfile::tempdir().unwrap();
        let delivery = Delivery::start(
            DeliveryConfig::new(dir.path().join("missing.sock"), "identity")
                .with_quarantine_dir(dir.path().join("quarantine")),
        )
        .unwrap();
        let capture = || {
            let subscriber =
                Arc::new(tracing_subscriber::registry().with(TracingLayer::new(delivery.clone())));
            tracing::subscriber::with_default(subscriber.clone(), || {
                let span = tracing::info_span!("independent-registry");
                let lookup = subscriber.span(&span.id().unwrap()).unwrap();
                let extensions = lookup.extensions();
                let capture = extensions.get::<SpanCapture>().unwrap();
                capture.snapshot.lock().unwrap().id
            })
        };
        let first = capture();
        let second = capture();
        let direct = delivery.next_span_id().unwrap();
        assert!(first > 0);
        assert_eq!(second, first + 1);
        assert_eq!(direct, second + 1);
    }

    #[test]
    fn failed_updates_refuse_stale_context_and_live_span_slots_are_reclaimed() {
        let dir = tempfile::tempdir().unwrap();
        let delivery = Delivery::start(
            DeliveryConfig::new(dir.path().join("missing.sock"), "capture")
                .with_quarantine_dir(dir.path().join("quarantine")),
        )
        .unwrap();
        let console = Console::with_writers(
            Some(delivery.clone()),
            std::io::sink(),
            std::io::sink(),
            false,
        )
        .unwrap();
        let layer = console.layer();
        let slots = layer.slots.clone();
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("bounded", message = "original");
            assert_eq!(slots.load(Ordering::SeqCst), 1);
            let entered = span.enter();
            span.record("message", "x".repeat(TEXT_LIMIT + 1));
            let before = delivery.stats().unwrap().dropped_by_reason[DropReason::Invalid as usize];
            tracing::info!("must refuse stale snapshot");
            let after = delivery.stats().unwrap().dropped_by_reason[DropReason::Invalid as usize];
            assert_eq!(after, before + 1);
            drop(entered);
            drop(span);
            assert_eq!(slots.load(Ordering::SeqCst), 0);
            let before = delivery.stats().unwrap().dropped_by_reason[DropReason::Invalid as usize];
            let spans: Vec<_> = (0..=LIVE_SPANS)
                .map(|_| tracing::info_span!("capacity"))
                .collect();
            assert_eq!(slots.load(Ordering::SeqCst), LIVE_SPANS);
            // The span over the limit is counted.
            let after = delivery.stats().unwrap().dropped_by_reason[DropReason::Invalid as usize];
            assert_eq!(after, before + 1);
            // The refused span costs a facade record its context, not its delivery.
            let saturated = spans.last().unwrap().enter();
            let rejected = console.stats().invalid;
            log::Log::log(
                &console,
                &log::Record::builder()
                    .args(format_args!("under missing context"))
                    .build(),
            );
            assert_eq!(console.stats().invalid, rejected);
            drop(saturated);
            drop(spans);
            assert_eq!(slots.load(Ordering::SeqCst), 0);
        });
        assert!(matches!(
            delivery.flush(Duration::from_millis(1)),
            Err(FlushError::TimedOut(_)) | Err(FlushError::Dropped(_))
        ));
    }
}
