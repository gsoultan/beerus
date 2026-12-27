//! Binds kakarot endpoints to HTTP on kinetio-http, with method and path
//! patterns such as `"GET /orders/{id}"`.
//!
//! ```ignore
//! let r = httpx::Router::new();
//! let orders = r.group("order", &[middleware::logging(log)]);
//! orders.handle("GET /orders/{id}", eps.get_order);
//! orders.handle("POST /orders", eps.place_order); // 201 Created
//! r.serve_openapi("GET /openapi.json", Info::new("orders", "1.0.0"));
//! app.server(httpx::Server::bind("0.0.0.0:8080", r)?);
//! ```

mod decode;
mod encode;
mod layer;
mod openapi;
mod server;
mod stream;

use std::cell::RefCell;
use std::rc::Rc;

use kinetio_http::json::ToJson;
use kinetio_http::routing;
use kinetio_http::MethodRouter;
use kinetio_http::stream::{BodyReader, ResponseWriter};
use kinetio_http::{Method, Request, Response};

use crate::ctx::Ctx;
use crate::endpoint::{wrap, BoxFuture, Endpoint, Middleware, Op};
use crate::error::Result;
use crate::schema::{Schema, SchemaGen, SchemaObject};

pub use decode::{derive, percent_decode, FromHttp, FromParam, HttpInput, Json, Param, ParamField, RequestShape, MAX_BODY_BYTES};
pub use encode::{json_response, register_status, status_of, write_error, ErrorBody, ErrorEncoder};
pub use layer::{Inner, Layer, RouteInfo};
pub use openapi::{Document, Info};
pub use server::{Server, Service};
pub use stream::{ndjson, write_stream_error};


/// Turns a request into the endpoint's request type.
pub type DecodeFn<Req> = Rc<dyn Fn(&HttpInput<'_>) -> Result<Req>>;

/// Writes the endpoint's response with the route's success status.
pub type EncodeFn<Resp> = Rc<dyn Fn(&Ctx, u16, &Resp) -> Result<Response>>;

/// A custom decoder and/or encoder for [`Router::handle_codec`]; `None`
/// keeps the default.
pub struct Codec<Req, Resp> {
    /// The decoder.
    pub decode: Option<DecodeFn<Req>>,
    /// The encoder.
    pub encode: Option<EncodeFn<Resp>>,
}

impl<Req, Resp> Default for Codec<Req, Resp> {
    fn default() -> Self {
        Codec { decode: None, encode: None }
    }
}

/// Options for one route.
#[derive(Clone, Default)]
pub struct Opts {
    name: Option<String>,
    status: Option<u16>,
    errors: Option<ErrorEncoder>,
    mws: Vec<Middleware>,
}

impl std::fmt::Debug for Opts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Opts").field("name", &self.name).field("status", &self.status).finish_non_exhaustive()
    }
}

impl Opts {
    /// The defaults: named by the pattern, 200 (201 for POST), the
    /// router's error encoder.
    #[must_use]
    pub fn new() -> Opts {
        Opts::default()
    }

    /// The operation name middleware sees.
    #[must_use]
    pub fn name(mut self, method: &str) -> Opts {
        self.name = Some(method.to_owned());
        self
    }

    /// The success status.
    #[must_use]
    pub fn status(mut self, code: u16) -> Opts {
        self.status = Some(code);
        self
    }

    /// Replace the error encoder.
    #[must_use]
    pub fn errors(mut self, e: ErrorEncoder) -> Opts {
        self.errors = Some(e);
        self
    }

    /// Add endpoint middleware for this route only, inside the group's.
    #[must_use]
    pub fn with(mut self, mws: &[Middleware]) -> Opts {
        self.mws.extend_from_slice(mws);
        self
    }
}

type PlainFn = dyn for<'a> Fn(Ctx, &'a Request<'a>) -> BoxFuture<'a, Response>;
type StreamFn = dyn for<'a> Fn(Ctx, &'a Request<'a>, BodyReader, ResponseWriter) -> BoxFuture<'a, ()>;

#[derive(Clone)]
pub(crate) enum Target {
    Plain(Rc<PlainFn>),
    Stream(Rc<StreamFn>),
}

fn plain<F>(f: F) -> Target
where
    F: for<'a> Fn(Ctx, &'a Request<'a>) -> BoxFuture<'a, Response> + 'static,
{
    Target::Plain(Rc::new(f))
}

fn streamed<F>(f: F) -> Target
where
    F: for<'a> Fn(Ctx, &'a Request<'a>, BodyReader, ResponseWriter) -> BoxFuture<'a, ()> + 'static,
{
    Target::Stream(Rc::new(f))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Unary,
    Stream,
    Upload,
}

pub(crate) struct Entry {
    pub(crate) method: Option<Method>,
    pub(crate) path: String,
    pub(crate) info: Rc<RouteInfo>,
    pub(crate) target: Target,
}

pub(crate) struct Doc {
    pub(crate) method: Option<Method>,
    pub(crate) path: String,
    pub(crate) service: Rc<str>,
    pub(crate) name: Option<String>,
    pub(crate) pattern: String,
    pub(crate) status: u16,
    pub(crate) kind: Kind,
    pub(crate) req: Option<fn(&mut SchemaGen) -> RequestShape>,
    pub(crate) body: Option<fn(&mut SchemaGen) -> SchemaObject>,
    pub(crate) resp: Option<fn(&mut SchemaGen) -> SchemaObject>,
}

#[derive(Default)]
pub(crate) struct Shared {
    pub(crate) entries: RefCell<Vec<Entry>>,
    pub(crate) layers: RefCell<Vec<Layer>>,
    pub(crate) docs: RefCell<Vec<Doc>>,
    pub(crate) base: RefCell<Ctx>,
}

/// Routes plus transport [`Layer`]s. Cloning is cheap and shares the
/// routes; [`Router::group`] makes a view whose routes share a service
/// name and endpoint middleware.
#[derive(Clone)]
pub struct Router {
    shared: Rc<Shared>,
    service: Rc<str>,
    mws: Vec<Middleware>,
    on_err: ErrorEncoder,
}

impl std::fmt::Debug for Router {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Router")
            .field("service", &self.service)
            .field("routes", &self.shared.entries.borrow().len())
            .finish_non_exhaustive()
    }
}

impl Default for Router {
    fn default() -> Self {
        Router::new()
    }
}

/// Split `"GET /orders/{id}"` into the method and a kinetio-http path;
/// `{rest...}` becomes `{*rest}` and `{$}` is dropped (patterns match
/// exactly).
pub(crate) fn parse_pattern(pattern: &str) -> (Option<Method>, String) {
    let (method, path) = match pattern.split_once(' ') {
        Some((m, p)) => (Method::from_bytes(m.as_bytes()), p.trim()),
        None => (None, pattern.trim()),
    };
    let mut out = String::with_capacity(path.len());
    let mut rest = path;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let Some(end) = rest[start..].find('}') else { break };
        let name = &rest[start + 1..start + end];
        if name == "$" {
        } else if let Some(n) = name.strip_suffix("...") {
            out.push_str("{*");
            out.push_str(n);
            out.push('}');
        } else {
            out.push('{');
            out.push_str(name);
            out.push('}');
        }
        rest = &rest[start + end + 1..];
    }
    out.push_str(rest);
    if out.is_empty() {
        out.push('/');
    }
    (method, out)
}

impl Router {
    /// An empty router.
    #[must_use]
    pub fn new() -> Router {
        let on_err: ErrorEncoder = Rc::new(write_error);
        Router { shared: Rc::new(Shared::default()), service: "".into(), mws: Vec::new(), on_err }
    }

    /// Add a transport layer, applied to every route (the first added is
    /// the outermost).
    pub fn layer(&self, layer: Layer) {
        self.shared.layers.borrow_mut().push(layer);
    }

    /// A view of the router whose routes share a service name and endpoint
    /// middleware (after this router's own).
    #[must_use]
    pub fn group(&self, service: &str, mws: &[Middleware]) -> Router {
        let mut all = self.mws.clone();
        all.extend_from_slice(mws);
        Router { shared: self.shared.clone(), service: service.into(), mws: all, on_err: self.on_err.clone() }
    }

    /// The group's service name (empty on the root router).
    #[must_use]
    pub fn service(&self) -> &str {
        &self.service
    }

    /// The group's endpoint middleware, for transports built on top of the
    /// router (wsx).
    #[must_use]
    pub fn endpoint_middleware(&self) -> Vec<Middleware> {
        self.mws.clone()
    }

    /// Replace the error encoder for routes registered on this router
    /// afterwards, and for groups made from it afterwards.
    pub fn set_error_encoder(&mut self, e: ErrorEncoder) {
        self.on_err = e;
    }

    /// The error encoder new routes get.
    #[must_use]
    pub fn error_encoder(&self) -> ErrorEncoder {
        self.on_err.clone()
    }

    /// Set the context every request starts from; [`Server`] sets it to
    /// its own, without cancellation.
    pub fn set_base(&self, ctx: Ctx) {
        *self.shared.base.borrow_mut() = ctx;
    }

    fn add(&self, pattern: &str, name: Option<String>, target: Target, doc: Option<Doc>) {
        let (method, path) = parse_pattern(pattern);
        let info = Rc::new(RouteInfo {
            method,
            pattern: pattern.to_owned(),
            service: self.service.clone(),
            name: name.unwrap_or_else(|| pattern.to_owned()),
        });
        self.shared.entries.borrow_mut().push(Entry { method, path, info, target });
        if let Some(doc) = doc {
            self.shared.docs.borrow_mut().push(doc);
        }
    }

    fn doc(&self, pattern: &str, name: Option<&String>, status: u16, kind: Kind) -> Doc {
        let (method, path) = parse_pattern(pattern);
        Doc {
            method,
            path,
            service: self.service.clone(),
            name: name.cloned(),
            pattern: pattern.to_owned(),
            status,
            kind,
            req: None,
            body: None,
            resp: None,
        }
    }

    pub(crate) fn op(&self, pattern: &str, opts: &Opts, transport: &'static str) -> Op {
        Op::new(&self.service, opts.name.as_deref().unwrap_or(pattern)).on(transport)
    }

    pub(crate) fn status_for(pattern: &str, opts: &Opts) -> u16 {
        opts.status.unwrap_or(if pattern.starts_with("POST ") { 201 } else { 200 })
    }

    pub(crate) fn middleware_for(&self, opts: &Opts) -> Vec<Middleware> {
        let mut all = self.mws.clone();
        all.extend_from_slice(&opts.mws);
        all
    }

    /// Register a plain handler (health checks, static files). Layers
    /// apply; endpoint middleware does not.
    pub fn handle_fn<F>(&self, pattern: &str, f: F)
    where
        F: for<'a> AsyncFn(Ctx, &'a Request<'a>) -> Response + 'static,
    {
        let f = Rc::new(f);
        self.add(
            pattern,
            None,
            plain(move |ctx, req| {
                let f = f.clone();
                Box::pin(async move { f(ctx, req).await })
            }),
            None,
        );
    }

    /// Register a raw streamed handler: it reads the body as it arrives
    /// and writes the response in pieces (WebSocket upgrades, downloads).
    pub fn handle_stream<F>(&self, pattern: &str, f: F)
    where
        F: for<'a> AsyncFn(Ctx, &'a Request<'a>, BodyReader, ResponseWriter) + 'static,
    {
        let f = Rc::new(f);
        self.add(
            pattern,
            None,
            streamed(move |ctx, req, body, w| {
                let f = f.clone();
                Box::pin(async move { f(ctx, req, body, w).await })
            }),
            None,
        );
    }

    /// Bind an endpoint to a pattern such as `"POST /orders"`, decoding
    /// with [`FromHttp`] and answering JSON.
    pub fn handle<Req, Resp>(&self, pattern: &str, e: Endpoint<Req, Resp>)
    where
        Req: FromHttp + Clone + 'static,
        Resp: ToJson + Schema + 'static,
    {
        self.handle_with(pattern, e, Opts::new());
    }

    /// [`Router::handle`] with options.
    pub fn handle_with<Req, Resp>(&self, pattern: &str, e: Endpoint<Req, Resp>, opts: Opts)
    where
        Req: FromHttp + Clone + 'static,
        Resp: ToJson + Schema + 'static,
    {
        let status = Router::status_for(pattern, &opts);
        let mut doc = self.doc(pattern, opts.name.as_ref(), status, Kind::Unary);
        doc.req = Some(Req::describe);
        doc.resp = Some(Resp::schema);
        self.register(pattern, e, Codec::default(), opts, Some(doc));
    }

    /// Bind an endpoint with a custom decoder and/or encoder. The route is
    /// documented without a request or response schema.
    pub fn handle_codec<Req, Resp>(&self, pattern: &str, e: Endpoint<Req, Resp>, codec: Codec<Req, Resp>, opts: Opts)
    where
        Req: FromHttp + Clone + 'static,
        Resp: ToJson + 'static,
    {
        let status = Router::status_for(pattern, &opts);
        let doc = self.doc(pattern, opts.name.as_ref(), status, Kind::Unary);
        self.register(pattern, e, codec, opts, Some(doc));
    }

    fn register<Req, Resp>(&self, pattern: &str, e: Endpoint<Req, Resp>, codec: Codec<Req, Resp>, opts: Opts, doc: Option<Doc>)
    where
        Req: FromHttp + Clone + 'static,
        Resp: ToJson + 'static,
    {
        let status = Router::status_for(pattern, &opts);
        let op = self.op(pattern, &opts, "http");
        let e = wrap(op, e, &self.middleware_for(&opts));
        let on_err = opts.errors.clone().unwrap_or_else(|| self.on_err.clone());
        let decode: DecodeFn<Req> = codec.decode.unwrap_or_else(|| Rc::new(|input: &HttpInput<'_>| Req::from_http(input)));
        let encode: EncodeFn<Resp> = codec.encode.unwrap_or_else(|| Rc::new(|_: &Ctx, status: u16, resp: &Resp| Ok(json_response(status, resp))));
        let target = plain(move |ctx: Ctx, req: &Request<'_>| {
            let (e, on_err, decode, encode) = (e.clone(), on_err.clone(), decode.clone(), encode.clone());
            Box::pin(async move {
                let input = match decode(&HttpInput::new(req)) {
                    Ok(input) => input,
                    Err(err) => return on_err(&ctx, &err),
                };
                let out = e.call(ctx.clone(), input).await.and_then(|out| encode(&ctx, status, &out));
                out.unwrap_or_else(|err| on_err(&ctx, &err))
            })
        });
        self.add(pattern, opts.name, target, doc);
    }

    /// Everything registered, as a kinetio-http service. Layers apply to
    /// every route; each path without an `OPTIONS` route answers one,
    /// through the layers, so a CORS layer sees preflight requests.
    #[must_use]
    pub fn build(&self) -> Service {
        Service::new(self)
    }

    pub(crate) fn shared(&self) -> &Rc<Shared> {
        &self.shared
    }
}

pub(crate) fn method_router(entries: Vec<(Method, Rc<RouteInfo>, Target)>, options: (Rc<RouteInfo>, Target), shared: &Rc<Shared>) -> MethodRouter {
    let (info, target) = options;
    let mut mr = match target {
        Target::Plain(f) => {
            let shared = shared.clone();
            routing::options(async move |req: Request<'_>| layer::run_plain(&shared, &info, &f, &req).await)
        }
        Target::Stream(f) => {
            let shared = shared.clone();
            routing::stream(Method::Options, async move |req: Request<'_>, body: BodyReader, w: ResponseWriter| {
                layer::run_stream(&shared, &info, &f, &req, body, w).await;
            })
        }
    };
    for (method, info, target) in entries {
        let shared = shared.clone();
        mr = match target {
            Target::Plain(f) => mr.on(method, async move |req: Request<'_>| layer::run_plain(&shared, &info, &f, &req).await),
            Target::Stream(f) => mr.stream(method, async move |req: Request<'_>, body: BodyReader, w: ResponseWriter| {
                layer::run_stream(&shared, &info, &f, &req, body, w).await;
            }),
        };
    }
    mr
}

#[cfg(test)]
mod tests;
