//! OpenTelemetry tracing and metrics for kakarot.
//!
//! ```ignore
//! let mws = vec![kakarot_otel::middleware(), kakarot::middleware::default(logger, timeout)];
//! router.layer(kakarot_otel::http()); // continue traces started by callers
//! consumer.extract(kakarot_otel::with_headers); // and by producers
//! ```
//!
//! [`middleware`] works for every transport: HTTP, gRPC, WebSocket and
//! queue consumers all produce the same spans and metrics, named by
//! operation. It uses the global providers unless [`middleware_with`] is
//! given others; with no SDK installed it costs almost nothing.
//!
//! The trace context travels in the [`Ctx`], not in a thread-local: a
//! kinetio core runs many calls at once on one thread, so a thread-local
//! "current span" would belong to whichever call ran last.

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use kakarot::httpx::Layer;
use kakarot::{Code, Ctx, Middleware, Next, Op};
use kinetio_http::Request;
use opentelemetry::global;
use opentelemetry::metrics::{Histogram, Meter};
use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer};
use opentelemetry::{Context, KeyValue};

/// The instrumentation scope.
pub const SCOPE: &str = "kakarot-otel";

#[derive(Clone)]
struct Otel(Context);

/// The OpenTelemetry context carried by `ctx`; empty when there is none.
#[must_use]
pub fn context(ctx: &Ctx) -> Context {
    ctx.value::<Otel>().map_or_else(Context::new, |o| o.0.clone())
}

/// `ctx` carrying the OpenTelemetry context `cx`.
#[must_use]
pub fn with_context(ctx: &Ctx, cx: Context) -> Ctx {
    ctx.with_value(Otel(cx))
}

/// Record one span and one duration measurement per call, with the global
/// providers.
///
/// Span: named `<service>.<method>`, kind server (consumer for queue
/// handlers), with attributes `rpc.service`, `rpc.method`,
/// `kakarot.transport` and, on failure, `kakarot.code`. Only server-side
/// faults (internal, unavailable, timeout) mark the span as an error; a
/// `not_found` or `invalid` answer is a correct response to a bad request.
///
/// Metric: histogram `kakarot.call.duration` in seconds, with the same
/// attributes plus `kakarot.code` (`ok` on success).
///
/// Request and response values are never recorded.
#[must_use]
pub fn middleware() -> Middleware {
    middleware_with(global::tracer(SCOPE), &global::meter(SCOPE))
}

/// [`middleware`] with a tracer and meter of your own.
#[must_use]
pub fn middleware_with<T>(tracer: T, meter: &Meter) -> Middleware
where
    T: Tracer + 'static,
    T::Span: Send + Sync + 'static,
{
    let duration: Histogram<f64> = meter.f64_histogram("kakarot.call.duration").with_unit("s").with_description("Duration of kakarot operations.").build();
    let tracer = std::rc::Rc::new(tracer);
    Middleware::new(async move |ctx: Ctx, op: Op, next: Next| {
        let mut attrs = vec![
            KeyValue::new("rpc.service", op.service.to_string()),
            KeyValue::new("rpc.method", op.method.to_string()),
            KeyValue::new("kakarot.transport", op.transport),
        ];
        let kind = if op.transport == "queue" { SpanKind::Consumer } else { SpanKind::Server };
        let parent = context(&ctx);
        let span = tracer.span_builder(op.to_string()).with_kind(kind).with_attributes(attrs.clone()).start_with_context(&*tracer, &parent);
        let cx = parent.with_span(span);
        let start = Instant::now();
        let result = next.run(with_context(&ctx, cx.clone())).await;
        let span = cx.span();
        let code = match &result {
            Ok(()) => "ok",
            Err(e) => {
                span.set_attribute(KeyValue::new("kakarot.code", e.code.name()));
                if e.code == Code::INTERNAL || e.code == Code::UNAVAILABLE || e.code == Code::TIMEOUT {
                    span.record_error(e);
                    span.set_status(Status::error(e.message.clone()));
                }
                e.code.name()
            }
        };
        span.end();
        attrs.push(KeyValue::new("kakarot.code", code));
        duration.record(start.elapsed().as_secs_f64(), &attrs);
        result
    })
}

struct RequestHeaders<'a>(&'a Request<'a>);

impl Extractor for RequestHeaders<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.header(key)
    }
    fn keys(&self) -> Vec<&str> {
        self.0.headers().iter().map(|h| h.name).collect()
    }
}

/// An HTTP layer that continues a trace started by the caller (W3C
/// `traceparent` by default), with the global propagator.
#[must_use]
pub fn http() -> Layer {
    Layer::intercept(async |ctx: Ctx, req: &Request<'_>| {
        let cx = global::get_text_map_propagator(|p| p.extract_with_context(&context(&ctx), &RequestHeaders(req)));
        Ok(with_context(&ctx, cx))
    })
}

struct MapCarrier<'a>(&'a mut BTreeMap<String, String>);

impl Injector for MapCarrier<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_owned(), value);
    }
}

struct MapReader<'a>(&'a BTreeMap<String, String>);

impl Extractor for MapReader<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str).or_else(|| self.0.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)).map(|(_, v)| v.as_str()))
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }
}

/// The trace context of `ctx` as plain key/value pairs, for outgoing
/// calls and messages: HTTP headers, gRPC metadata, message headers, the
/// outbox's `carry`.
#[must_use]
pub fn headers(ctx: &Ctx) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    global::get_text_map_propagator(|p| p.inject_context(&context(ctx), &mut MapCarrier(&mut out)));
    out
}

/// `req` carrying the trace context of `ctx`, for HTTP calls this service
/// makes to others, as Go's `otelx.Inject` does.
///
/// ```no_run
/// # async fn f(ctx: kakarot::Ctx) {
/// let client = kinetio_http::client::Client::new();
/// let req = kakarot_otel::inject(&ctx, client.get("http://billing/invoices"));
/// let _resp = req.send().await;
/// # }
/// ```
#[must_use]
pub fn inject(ctx: &Ctx, req: kinetio_http::client::RequestBuilder) -> kinetio_http::client::RequestBuilder {
    headers(ctx).iter().fold(req, |req, (k, v)| req.header(k, v))
}

/// [`headers`] as a list, the shape gRPC clients take
/// (`grpcx::Client::inject`).
#[must_use]
pub fn metadata(ctx: &Ctx) -> Vec<(String, String)> {
    headers(ctx).into_iter().collect()
}

/// `ctx` continuing the trace found in `headers`, the counterpart of
/// [`headers`]: use it as `Consumer::extract` or `Interceptor::extract`.
#[must_use]
pub fn with_headers(ctx: Ctx, headers: &BTreeMap<String, String>) -> Ctx {
    let cx = global::get_text_map_propagator(|p| p.extract_with_context(&context(&ctx), &MapReader(headers)));
    with_context(&ctx, cx)
}

/// [`with_headers`] for a `HashMap`.
#[must_use]
pub fn with_hash_headers(ctx: Ctx, headers: &HashMap<String, String>) -> Ctx {
    let map: BTreeMap<String, String> = headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    with_headers(ctx, &map)
}

