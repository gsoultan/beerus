use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use kinetio_http::stream::{BodyReader, ResponseWriter};
use kinetio_http::{Method, Request, Response, StatusCode};

use super::{write_error, Shared, Target};
use crate::ctx::Ctx;
use crate::endpoint::BoxFuture;
use crate::error::Result;

/// The route a request matched, carried in the request's [`Ctx`]:
/// `ctx.value::<Rc<RouteInfo>>()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteInfo {
    /// The pattern's method; `None` for a pattern without one.
    pub method: Option<Method>,
    /// The pattern as registered, such as `"GET /orders/{id}"`.
    pub pattern: String,
    /// The group's service name.
    pub service: Rc<str>,
    /// The operation name: the route's name option, or the pattern.
    pub name: String,
}

type LayerFn = dyn for<'a> Fn(Ctx, &'a Request<'a>, Inner<'a>) -> BoxFuture<'a, Response>;

/// Transport middleware: runs around every route, sees the request and can
/// answer it instead, change the [`Ctx`] the route gets, or change the
/// response.
///
/// On a streamed route (server streams, uploads, WebSockets) the response
/// a layer gets back from [`Inner::run`] is only a placeholder, because
/// the route has already written its own; a layer that answers without
/// calling `run` is still sent as is.
#[derive(Clone)]
pub struct Layer(Rc<LayerFn>);

impl fmt::Debug for Layer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Layer")
    }
}

fn erase<F>(f: F) -> Layer
where
    F: for<'a> Fn(Ctx, &'a Request<'a>, Inner<'a>) -> BoxFuture<'a, Response> + 'static,
{
    Layer(Rc::new(f))
}

impl Layer {
    /// A layer from an async closure.
    ///
    /// ```ignore
    /// let server_header = Layer::new(async |ctx, req, inner| {
    ///     inner.run(ctx).await.header("server", "kakarot")
    /// });
    /// ```
    pub fn new<F>(f: F) -> Layer
    where
        F: for<'a> AsyncFn(Ctx, &'a Request<'a>, Inner<'a>) -> Response + 'static,
    {
        let f = Rc::new(f);
        erase(move |ctx, req, inner| {
            let f = f.clone();
            Box::pin(async move { f(ctx, req, inner).await })
        })
    }

    /// A layer that only inspects the request: `Ok` continues with the
    /// returned context, `Err` answers with [`write_error`].
    pub fn intercept<F>(f: F) -> Layer
    where
        F: for<'a> AsyncFn(Ctx, &'a Request<'a>) -> Result<Ctx> + 'static,
    {
        let f = Rc::new(f);
        erase(move |ctx, req, inner| {
            let f = f.clone();
            Box::pin(async move {
                match f(ctx.clone(), req).await {
                    Ok(ctx) => inner.run(ctx).await,
                    Err(e) => write_error(&ctx, &e),
                }
            })
        })
    }

    pub(crate) fn call<'a>(&self, ctx: Ctx, req: &'a Request<'a>, inner: Inner<'a>) -> BoxFuture<'a, Response> {
        (self.0)(ctx, req, inner)
    }
}

type Streamed = RefCell<Option<(BodyReader, ResponseWriter)>>;

/// The rest of the chain, for a [`Layer`].
pub struct Inner<'a> {
    layers: &'a [Layer],
    target: &'a Target,
    req: &'a Request<'a>,
    stream: Option<&'a Streamed>,
}

impl fmt::Debug for Inner<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inner").field("layers", &self.layers.len()).finish_non_exhaustive()
    }
}

impl<'a> Inner<'a> {
    /// Continue with `ctx`.
    pub fn run(self, ctx: Ctx) -> BoxFuture<'a, Response> {
        match self.layers.split_first() {
            Some((first, rest)) => first.call(ctx, self.req, Inner { layers: rest, ..self }),
            None => match self.target {
                Target::Plain(f) => f(ctx, self.req),
                Target::Stream(f) => {
                    let taken = self.stream.and_then(|s| s.borrow_mut().take());
                    match taken {
                        Some((body, w)) => {
                            let fut = f(ctx, self.req, body, w);
                            Box::pin(async move {
                                fut.await;
                                Response::new(StatusCode::OK)
                            })
                        }
                        None => Box::pin(async { Response::new(StatusCode::INTERNAL_SERVER_ERROR) }),
                    }
                }
            },
        }
    }
}

fn request_ctx(shared: &Shared, info: &Rc<RouteInfo>) -> Ctx {
    shared.base.borrow().with_value(info.clone())
}

pub(crate) async fn run_plain(shared: &Rc<Shared>, info: &Rc<RouteInfo>, f: &Rc<super::PlainFn>, req: &Request<'_>) -> Response {
    let layers = shared.layers.borrow().clone();
    let target = Target::Plain(f.clone());
    let ctx = request_ctx(shared, info);
    Inner { layers: &layers, target: &target, req, stream: None }.run(ctx).await
}

pub(crate) async fn run_stream(
    shared: &Rc<Shared>,
    info: &Rc<RouteInfo>,
    f: &Rc<super::StreamFn>,
    req: &Request<'_>,
    body: BodyReader,
    w: ResponseWriter,
) {
    let layers = shared.layers.borrow().clone();
    let target = Target::Stream(f.clone());
    let ctx = request_ctx(shared, info);
    let slot: Streamed = RefCell::new(Some((body, w)));
    let resp = Inner { layers: &layers, target: &target, req, stream: Some(&slot) }.run(ctx).await;
    // A layer answered without running the route: send its response.
    if let Some((_, w)) = slot.take() {
        send(w, resp).await;
    }
}

/// Write a whole response through a streamed exchange's writer.
pub(crate) async fn send(mut w: ResponseWriter, resp: Response) {
    let (status, headers, body) = resp.into_parts();
    if body.is_empty() {
        w.respond(status, headers);
        return;
    }
    w.send_head(status, headers);
    if w.write(body.as_bytes()).await.is_ok() {
        w.finish(None);
    }
}

/// The automatic `OPTIONS` answer: `204` with `Allow`.
pub(crate) fn options_target(allow: String) -> Target {
    super::plain(move |_ctx, _req| {
        let allow = allow.clone();
        Box::pin(async move { Response::new(StatusCode::NO_CONTENT).header("allow", allow) })
    })
}

