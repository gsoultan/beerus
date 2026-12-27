//! Spans, metrics and propagation, with the SDK in memory.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use kakarot::{wrap, Ctx, Endpoint, Error, Op};
use opentelemetry::propagation::TextMapCompositePropagator;
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, TracerProvider as _};
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{SdkTracerProvider, Span, SpanData, SpanProcessor};

#[derive(Debug, Default, Clone)]
struct Recorder(Arc<Mutex<Vec<SpanData>>>);

impl SpanProcessor for Recorder {
    fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
    fn on_end(&self, span: SpanData) {
        self.0.lock().unwrap().push(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct Reader(Arc<ManualReader>);

impl MetricReader for Reader {
    fn register_pipeline(&self, p: Weak<Pipeline>) {
        self.0.register_pipeline(p);
    }
    fn collect(&self, rm: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(rm)
    }
    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }
    fn shutdown_with_timeout(&self, t: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(t)
    }
    fn temporality(&self, k: InstrumentKind) -> Temporality {
        self.0.temporality(k)
    }
}

fn attr(span: &SpanData, key: &str) -> Option<String> {
    span.attributes.iter().find(|kv| kv.key.as_str() == key).map(|kv| kv.value.to_string())
}

#[test]
fn span_and_metric_per_call() {
    let rec = Recorder::default();
    let tp = SdkTracerProvider::builder().with_span_processor(rec.clone()).build();
    let reader = Reader(Arc::new(ManualReader::builder().build()));
    let mp = SdkMeterProvider::builder().with_reader(reader.clone()).build();
    let mw = kakarot_otel::middleware_with(tp.tracer("test"), &mp.meter("test"));

    kinetio::block_on(async move {
        let results = std::rc::Rc::new(std::cell::RefCell::new(vec![Err(Error::internal_msg("db down")), Err(Error::not_found("order", "1")), Ok(1)]));
        let r = results.clone();
        let e: Endpoint<i32, i32> = Endpoint::new(async move |_ctx: Ctx, _req: i32| r.borrow_mut().pop().unwrap());
        let e = wrap(Op::new("order", "Get").on("http"), e, std::slice::from_ref(&mw));
        for _ in 0..3 {
            let _ = e.call(Ctx::background(), 0).await;
        }
        let q = wrap(Op::new("billing", "OnPlaced").on("queue"), Endpoint::new(async |_ctx: Ctx, _req: i32| Ok::<i32, Error>(0)), &[mw]);
        q.call(Ctx::background(), 0).await.unwrap();
    });

    let spans = rec.0.lock().unwrap().clone();
    assert_eq!(spans.len(), 4);
    assert_eq!(spans[0].name, "order.Get");
    assert_eq!(spans[0].span_kind, SpanKind::Server);
    assert_eq!(attr(&spans[0], "kakarot.transport").as_deref(), Some("http"));
    assert_eq!(attr(&spans[0], "kakarot.code"), None);
    assert_eq!(spans[0].status, Status::Unset);
    // A not_found is a correct answer, not a fault.
    assert_eq!(attr(&spans[1], "kakarot.code").as_deref(), Some("not_found"));
    assert_eq!(spans[1].status, Status::Unset);
    assert_eq!(attr(&spans[2], "kakarot.code").as_deref(), Some("internal"));
    assert!(matches!(spans[2].status, Status::Error { .. }));
    assert_eq!(spans[3].span_kind, SpanKind::Consumer);

    let mut rm = ResourceMetrics::default();
    reader.collect(&mut rm).unwrap();
    let m = rm.scope_metrics().flat_map(|s| s.metrics()).find(|m| m.name() == "kakarot.call.duration").expect("duration metric");
    assert_eq!(m.unit(), "s");
    let AggregatedMetrics::F64(MetricData::Histogram(h)) = m.data() else { panic!("not a histogram") };
    let total: u64 = h.data_points().map(|p| p.count()).sum();
    assert_eq!(total, 4);
    let codes: Vec<String> = h.data_points().filter_map(|p| p.attributes().find(|kv| kv.key.as_str() == "kakarot.code").map(|kv| kv.value.to_string())).collect();
    assert!(codes.contains(&"ok".to_owned()) && codes.contains(&"internal".to_owned()) && codes.contains(&"not_found".to_owned()), "{codes:?}");
}

#[test]
fn traces_continue_across_headers() {
    opentelemetry::global::set_text_map_propagator(TextMapCompositePropagator::new(vec![Box::new(TraceContextPropagator::new())]));
    let rec = Recorder::default();
    let tp = SdkTracerProvider::builder().with_span_processor(rec.clone()).build();
    let mp = SdkMeterProvider::builder().build();
    let mw = kakarot_otel::middleware_with(tp.tracer("test"), &mp.meter("test"));
    kinetio::block_on(async move {
        let seen = std::rc::Rc::new(std::cell::RefCell::new(BTreeMap::new()));
        let s = seen.clone();
        let inner = Endpoint::new(async move |ctx: Ctx, _req: i32| {
            *s.borrow_mut() = kakarot_otel::headers(&ctx);
            Ok::<i32, Error>(0)
        });
        let e = wrap(Op::new("order", "Place").on("http"), inner, &[mw]);
        let parent: BTreeMap<String, String> = [("traceparent".to_owned(), "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned())].into();
        let ctx = kakarot_otel::with_headers(Ctx::background(), &parent);
        assert!(kakarot_otel::context(&ctx).span().span_context().is_remote());
        e.call(ctx, 0).await.unwrap();
        let out = seen.borrow().get("traceparent").cloned().unwrap();
        // Same trace, new span.
        assert!(out.starts_with("00-0af7651916cd43dd8448eb211c80319c-"), "{out}");
        assert!(!out.contains("b7ad6b7169203331"));
    });
    let spans = rec.0.lock().unwrap();
    assert_eq!(spans[0].span_context.trace_id().to_string(), "0af7651916cd43dd8448eb211c80319c");
    assert_eq!(spans[0].parent_span_id.to_string(), "b7ad6b7169203331");
}

#[test]
fn outgoing_http_calls_carry_the_trace() {
    opentelemetry::global::set_text_map_propagator(TextMapCompositePropagator::new(vec![Box::new(TraceContextPropagator::new())]));
    kinetio::block_on(async move {
        let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = kinetio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut buf = Vec::with_capacity(4096);
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                let (r, b) = stream.read(buf).await;
                buf = b;
                assert!(r.unwrap() > 0);
            }
            let (r, _) = stream.write_all(b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n".to_vec()).await;
            r.unwrap();
            String::from_utf8(buf).unwrap().to_ascii_lowercase()
        });
        let parent: BTreeMap<String, String> = [("traceparent".to_owned(), "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned())].into();
        let ctx = kakarot_otel::with_headers(Ctx::background(), &parent);
        let client = kinetio_http::client::Client::new();
        let resp = kakarot_otel::inject(&ctx, client.get(&format!("http://{addr}/invoices"))).send().await.unwrap();
        assert_eq!(resp.status().as_u16(), 204);
        let request = server.await.unwrap();
        assert!(request.contains("traceparent: 00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"), "{request}");
    });
}
