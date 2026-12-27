//! gRPC transport on kinetio-http's gRPC: a [`Service`] built straight from
//! typed endpoints. Messages are types deriving
//! `kinetio_http::protobuf::Message`, so the same service answers gRPC
//! (protobuf or JSON), gRPC-Web and Connect.
//!
//! ```ignore
//! kakarot::grpc_service!(pub OrderService = "order.OrderService");
//!
//! let svc = grpcx::Service::<OrderService>::new(&[middleware::default(log, minute)]);
//! svc.unary("GetOrder", eps.get_order);
//! svc.server_stream("ExportOrders", eps.export_orders);
//! let routes = Routes::new().add_service(svc).fallback(http_router.build());
//! app.server(grpcx::Server::bind("0.0.0.0:9090", routes)?);
//! ```
//!
//! Errors travel as a status with a `google.rpc.ErrorInfo` detail (reason
//! = the code's name, domain `"kakarot"`, metadata = the fields), so a
//! kakarot [`Client`] gets the same [`Error`] back.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::pin;
use std::rc::Rc;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use kinetio::future::{select, Either};
use kinetio::net::TcpListener;
use kinetio_http::grpc::{self, Call, Channel, GrpcService, Status, Streaming};
use kinetio_http::protobuf::Message;
use kinetio_http::{Config, Request, Shutdown};

use crate::app::Lifecycle;
use crate::ctx::Ctx;
use crate::endpoint::{wrap, BoxFuture, Endpoint, Middleware, Op};
use crate::error::{Code, Error, Result};
use crate::pipe::Pipe;
use crate::stream::{wrap_bidi_stream, wrap_client_stream, wrap_server_stream, BidiStream, ClientStream, Messages, ServerStream, Sink, Yielder};

/// The error domain in `ErrorInfo` details.
pub const ERROR_DOMAIN: &str = "kakarot";

/// How many messages wait in each direction of a bidirectional stream.
const BUFFER: usize = 16;

/// `google.rpc.ErrorInfo`, the detail errors carry.
#[derive(Clone, Debug, Default, PartialEq, Eq, kinetio_http::protobuf::Message)]
#[proto(name = "google.rpc.ErrorInfo")]
pub struct ErrorInfo {
    /// The code's name.
    #[proto(1)]
    pub reason: String,
    /// [`ERROR_DOMAIN`].
    #[proto(2)]
    pub domain: String,
    /// The error's fields.
    #[proto(3)]
    pub metadata: BTreeMap<String, String>,
}

/// Names a gRPC service type; [`grpc_service!`](crate::grpc_service)
/// declares one.
pub trait Named {
    /// The full service name, `package.Service`.
    const NAME: &'static str;
}

/// Declare a marker type naming a gRPC service:
/// `kakarot::grpc_service!(pub OrderService = "order.OrderService");`
#[macro_export]
macro_rules! grpc_service {
    ($vis:vis $ty:ident = $name:literal) => {
        #[doc = concat!("The gRPC service `", $name, "`.")]
        #[derive(Clone, Copy, Debug, Default)]
        $vis struct $ty;
        impl $crate::grpcx::Named for $ty {
            const NAME: &'static str = $name;
        }
    };
}

static CODES: Mutex<Option<HashMap<Code, grpc::Code>>> = Mutex::new(None);

/// Set the gRPC code for a code, typically one made with [`Code::new`].
pub fn register_code(code: Code, grpc_code: grpc::Code) {
    CODES.lock().unwrap_or_else(PoisonError::into_inner).get_or_insert_with(HashMap::new).insert(code, grpc_code);
}

/// The gRPC code for a code.
#[must_use]
pub fn code_of(code: Code) -> grpc::Code {
    let custom = CODES.lock().unwrap_or_else(PoisonError::into_inner).as_ref().and_then(|m| m.get(&code).copied());
    if let Some(c) = custom {
        return c;
    }
    match code {
        Code::INVALID => grpc::Code::InvalidArgument,
        Code::NOT_FOUND => grpc::Code::NotFound,
        Code::CONFLICT => grpc::Code::AlreadyExists,
        Code::UNAUTHORIZED => grpc::Code::Unauthenticated,
        Code::FORBIDDEN => grpc::Code::PermissionDenied,
        Code::UNAVAILABLE => grpc::Code::Unavailable,
        Code::TIMEOUT => grpc::Code::DeadlineExceeded,
        Code::CANCELED => grpc::Code::Cancelled,
        c if c.name() == "rate_limited" => grpc::Code::ResourceExhausted,
        _ => grpc::Code::Internal,
    }
}

/// The status for an error, with an `ErrorInfo` detail unless internal.
#[must_use]
pub fn status(e: &Error) -> Status {
    let st = Status::new(code_of(e.code), e.message.clone());
    if e.code == Code::INTERNAL {
        return st;
    }
    st.with_detail(&ErrorInfo { reason: e.code.name().to_owned(), domain: ERROR_DOMAIN.to_owned(), metadata: e.fields.clone() })
}

/// The error for a status: the code and fields from its `ErrorInfo`
/// when it has one, otherwise mapped from the gRPC code.
#[must_use]
pub fn error(st: &Status) -> Error {
    if let Some(info) = st.detail::<ErrorInfo>().filter(|i| i.domain == ERROR_DOMAIN) {
        if let Some(code) = Code::lookup(&info.reason) {
            let mut e = Error::new(code, st.message());
            e.fields = info.metadata;
            return e;
        }
    }
    let code = match st.code() {
        grpc::Code::InvalidArgument | grpc::Code::OutOfRange | grpc::Code::FailedPrecondition => Code::INVALID,
        grpc::Code::NotFound => Code::NOT_FOUND,
        grpc::Code::AlreadyExists | grpc::Code::Aborted => Code::CONFLICT,
        grpc::Code::Unauthenticated => Code::UNAUTHORIZED,
        grpc::Code::PermissionDenied => Code::FORBIDDEN,
        grpc::Code::Unavailable | grpc::Code::ResourceExhausted => Code::UNAVAILABLE,
        grpc::Code::DeadlineExceeded => Code::TIMEOUT,
        grpc::Code::Cancelled => Code::CANCELED,
        _ => Code::INTERNAL,
    };
    Error::new(code, st.message())
}

/// Parse a `grpc-timeout` value such as `"250m"`.
#[must_use]
pub fn parse_timeout(v: &str) -> Option<Duration> {
    let (digits, unit) = v.split_at(v.len().checked_sub(1)?);
    let n: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(n.checked_mul(3600)?),
        "M" => Duration::from_secs(n.checked_mul(60)?),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    })
}

type InterceptorFn = dyn for<'a> Fn(Ctx, &'a Request<'a>) -> BoxFuture<'a, Result<Ctx>>;

/// Runs before every call of a service: `Ok` continues with the returned
/// context, `Err` fails the call.
#[derive(Clone)]
pub struct Interceptor(Rc<InterceptorFn>);

impl fmt::Debug for Interceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Interceptor")
    }
}

fn erase<F>(f: F) -> Interceptor
where
    F: for<'a> Fn(Ctx, &'a Request<'a>) -> BoxFuture<'a, Result<Ctx>> + 'static,
{
    Interceptor(Rc::new(f))
}

impl Interceptor {
    /// An interceptor from an async closure.
    pub fn new<F>(f: F) -> Interceptor
    where
        F: for<'a> AsyncFn(Ctx, &'a Request<'a>) -> Result<Ctx> + 'static,
    {
        let f = Rc::new(f);
        erase(move |ctx, req| {
            let f = f.clone();
            Box::pin(async move { f(ctx, req).await })
        })
    }

    /// Build the call's context from its metadata, for example to
    /// continue the caller's trace.
    pub fn extract(f: impl Fn(Ctx, &BTreeMap<String, String>) -> Ctx + 'static) -> Interceptor {
        let f = Rc::new(f);
        Interceptor::new(async move |ctx: Ctx, req: &Request<'_>| {
            let headers = req.headers().iter().filter_map(|h| Some((h.name.to_ascii_lowercase(), std::str::from_utf8(h.value).ok()?.to_owned()))).collect();
            Ok(f(ctx, &headers))
        })
    }
}

/// An interceptor that verifies `authorization: Bearer <token>` when
/// present and stores the principal (see [`auth`](crate::auth)).
pub fn bearer<P, F>(verify: F) -> Interceptor
where
    P: 'static,
    F: AsyncFn(&Ctx, &str) -> Result<P> + 'static,
{
    let verify = Rc::new(verify);
    Interceptor::new(async move |ctx: Ctx, req: &Request<'_>| {
        let token = req.header("authorization").and_then(|h| h.strip_prefix("Bearer ")).unwrap_or("");
        if token.is_empty() {
            return Ok(ctx);
        }
        match verify(&ctx, token).await {
            Ok(p) => Ok(crate::auth::with(&ctx, p)),
            Err(e) if e.code == Code::INTERNAL => Err(Error::new(Code::UNAUTHORIZED, "invalid credentials").with_cause(e)),
            Err(e) => Err(e),
        }
    })
}

type Method = Rc<dyn for<'a> Fn(Ctx, Call<'a>) -> BoxFuture<'a, std::result::Result<(), Status>>>;

fn method<F>(f: F) -> Method
where
    F: for<'a> Fn(Ctx, Call<'a>) -> BoxFuture<'a, std::result::Result<(), Status>> + 'static,
{
    Rc::new(f)
}

struct Inner {
    methods: RefCell<BTreeMap<String, Method>>,
    interceptors: RefCell<Vec<Interceptor>>,
    mws: Vec<Middleware>,
    base: RefCell<Ctx>,
}

/// The methods of one gRPC service, named by `N`. Clones share the
/// methods, so keep one to add methods after handing a clone to
/// `Routes::add_service`.
pub struct Service<N> {
    inner: Rc<Inner>,
    _name: PhantomData<N>,
}

impl<N> Clone for Service<N> {
    fn clone(&self) -> Self {
        Service { inner: self.inner.clone(), _name: PhantomData }
    }
}

impl<N: Named> fmt::Debug for Service<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Service").field("name", &N::NAME).field("methods", &self.inner.methods.borrow().len()).finish()
    }
}

/// A message read from a stream, or the error that ended it.
fn read_error(st: Status) -> Error {
    let mut e = error(&st);
    if st.code() == grpc::Code::InvalidArgument {
        e.message = format!("invalid message: {}", st.message());
    }
    e
}

impl<N: Named + 'static> Service<N> {
    /// A service with middleware shared by every method.
    #[must_use]
    pub fn new(mws: &[Middleware]) -> Service<N> {
        Service {
            inner: Rc::new(Inner {
                methods: RefCell::default(),
                interceptors: RefCell::default(),
                mws: mws.to_vec(),
                base: RefCell::new(Ctx::background()),
            }),
            _name: PhantomData,
        }
    }

    /// Run `i` before every call.
    pub fn intercept(&self, i: Interceptor) {
        self.inner.interceptors.borrow_mut().push(i);
    }

    /// Set the context every call starts from.
    pub fn set_base(&self, ctx: Ctx) {
        *self.inner.base.borrow_mut() = ctx;
    }

    fn op(name: &str) -> Op {
        Op::new(N::NAME, name).on("grpc")
    }

    fn mws(&self, extra: &[Middleware]) -> Vec<Middleware> {
        let mut all = self.inner.mws.clone();
        all.extend_from_slice(extra);
        all
    }

    fn add(&self, name: &str, m: Method) {
        self.inner.methods.borrow_mut().insert(name.to_owned(), m);
    }

    /// The method names, sorted.
    #[must_use]
    pub fn methods(&self) -> Vec<String> {
        self.inner.methods.borrow().keys().cloned().collect()
    }

    /// One request, one response.
    pub fn unary<Req, Resp>(&self, name: &str, e: Endpoint<Req, Resp>)
    where
        Req: Message + Clone + 'static,
        Resp: Message + 'static,
    {
        self.unary_with(name, e, &[]);
    }

    /// [`Service::unary`] with middleware for this method only.
    pub fn unary_with<Req, Resp>(&self, name: &str, e: Endpoint<Req, Resp>, mws: &[Middleware])
    where
        Req: Message + Clone + 'static,
        Resp: Message + 'static,
    {
        let e = wrap(Self::op(name), e, &self.mws(mws));
        self.add(
            name,
            method(move |ctx, call| {
                let e = e.clone();
                let meta = call.context();
                let headers = ResponseHeaders::default();
                let ctx = ctx.with_value(headers.clone());
                Box::pin(call.unary(async move |req: Req| {
                    let reply = e.call(ctx, req).await;
                    for (name, value) in headers.take() {
                        meta.add_header(name, value)?;
                    }
                    reply.map_err(|err| status(&err))
                }))
            }),
        );
    }

    /// One request, a stream of responses.
    pub fn server_stream<Req, Msg>(&self, name: &str, s: ServerStream<Req, Msg>)
    where
        Req: Message + Clone + 'static,
        Msg: Message + 'static,
    {
        let s = wrap_server_stream(Self::op(name), s, &self.mws(&[]));
        self.add(
            name,
            method(move |ctx, call| {
                let s = s.clone();
                Box::pin(call.server_streaming(async move |req: Req, sink: &mut grpc::Sink<'_, Msg>| {
                    let mut messages = s.call(ctx, req);
                    while let Some(m) = messages.next().await {
                        let m = m.map_err(|e| status(&e))?;
                        sink.send(&m).await?;
                    }
                    Ok(())
                }))
            }),
        );
    }

    /// A stream of requests, one response.
    pub fn client_stream<Msg, Resp>(&self, name: &str, s: ClientStream<Msg, Resp>)
    where
        Msg: Message + 'static,
        Resp: Message + 'static,
    {
        let s = wrap_client_stream(Self::op(name), s, &self.mws(&[]));
        self.add(
            name,
            method(move |ctx, call| {
                let s = s.clone();
                Box::pin(call.client_streaming(async move |requests: &mut Streaming<Msg>| {
                    let inbound: Pipe<Result<Msg>> = Pipe::new(BUFFER);
                    let run = pin!(s.call(ctx, from_pipe(inbound.clone())));
                    let result = pump_in(requests, &inbound, run).await;
                    result.map_err(|e| status(&e))
                }))
            }),
        );
    }

    /// A stream of requests and a stream of responses, independent of each
    /// other.
    pub fn bidi<In, Out>(&self, name: &str, s: BidiStream<In, Out>)
    where
        In: Message + 'static,
        Out: Message + 'static,
    {
        let s = wrap_bidi_stream(Self::op(name), s, &self.mws(&[]));
        self.add(
            name,
            method(move |ctx, call| {
                let s = s.clone();
                Box::pin(call.bidi(async move |requests: &mut Streaming<In>, sink: &mut grpc::Sink<'_, Out>| {
                    let inbound: Pipe<Result<In>> = Pipe::new(BUFFER);
                    let outbound: Pipe<Out> = Pipe::new(BUFFER);
                    let out = {
                        let outbound = outbound.clone();
                        Sink::new(async move |m: Out| outbound.push(m).await.map_err(|_| Error::new(Code::CANCELED, "stream closed")))
                    };
                    let run = pin!(s.call(ctx, from_pipe(inbound.clone()), out));
                    duplex(requests, sink, &inbound, &outbound, run).await
                }))
            }),
        );
    }

    async fn context(&self, req: &Request<'_>) -> Result<Ctx> {
        let mut ctx = self.inner.base.borrow().clone();
        if let Some(d) = req.header("grpc-timeout").and_then(parse_timeout) {
            ctx = ctx.with_deadline(Instant::now() + d);
        }
        let interceptors = self.inner.interceptors.borrow().clone();
        for i in interceptors {
            ctx = (i.0)(ctx, req).await?;
        }
        Ok(ctx)
    }
}

fn from_pipe<T: 'static>(p: Pipe<Result<T>>) -> Messages<T> {
    Messages::generate(async move |y: Yielder<T>| {
        while let Some(m) = p.pop().await {
            y.send(m?).await;
        }
        Ok(())
    })
}

/// Feed `requests` into `inbound` while `run` works, until `run` ends.
async fn pump_in<T: Message, R>(
    requests: &mut Streaming<T>,
    inbound: &Pipe<Result<T>>,
    mut run: std::pin::Pin<&mut impl std::future::Future<Output = Result<R>>>,
) -> Result<R> {
    let mut reading = true;
    loop {
        let read = async {
            if !reading {
                std::future::pending::<()>().await;
            }
            inbound.room().await;
            requests.message().await
        };
        let ev = select(run.as_mut(), pin!(read)).await;
        match ev {
            Either::Left(result) => {
                inbound.close();
                return result;
            }
            Either::Right(Ok(Some(m))) => {
                let _ = inbound.try_push(Ok(m));
            }
            Either::Right(Ok(None)) => {
                reading = false;
                inbound.close();
            }
            Either::Right(Err(st)) => {
                reading = false;
                let _ = inbound.try_push(Err(read_error(st)));
                inbound.close();
            }
        }
    }
}

async fn duplex<In: Message, Out: Message>(
    requests: &mut Streaming<In>,
    sink: &mut grpc::Sink<'_, Out>,
    inbound: &Pipe<Result<In>>,
    outbound: &Pipe<Out>,
    mut run: std::pin::Pin<&mut impl std::future::Future<Output = Result<()>>>,
) -> std::result::Result<(), Status> {
    let mut reading = true;
    loop {
        let io = async {
            let out = pin!(outbound.pop());
            let read = pin!(async {
                if !reading {
                    std::future::pending::<()>().await;
                }
                inbound.room().await;
                requests.message().await
            });
            select(out, read).await
        };
        let ev = select(run.as_mut(), pin!(io)).await;
        match ev {
            Either::Left(result) => {
                inbound.close();
                outbound.close();
                while let Some(m) = outbound.try_pop() {
                    sink.send(&m).await?;
                }
                return result.map_err(|e| status(&e));
            }
            Either::Right(Either::Left(Some(m))) => {
                if let Err(st) = sink.send(&m).await {
                    inbound.close();
                    outbound.close();
                    return Err(st);
                }
            }
            Either::Right(Either::Left(None)) => {}
            Either::Right(Either::Right(Ok(Some(m)))) => {
                let _ = inbound.try_push(Ok(m));
            }
            Either::Right(Either::Right(Ok(None))) => {
                reading = false;
                inbound.close();
            }
            Either::Right(Either::Right(Err(st))) => {
                reading = false;
                let _ = inbound.try_push(Err(read_error(st)));
                inbound.close();
            }
        }
    }
}

impl<N: Named + 'static> GrpcService for Service<N> {
    const NAME: &'static str = N::NAME;

    async fn call(&self, name: &str, call: Call<'_>) -> std::result::Result<(), Status> {
        let m = self.inner.methods.borrow().get(name).cloned();
        let Some(m) = m else {
            return Err(Status::unimplemented(format!("unknown method {name} of {}", N::NAME)));
        };
        let ctx = self.context(&call.request()).await.map_err(|e| status(&e))?;
        m(ctx, call).await
    }
}

/// A [`Ctx`] value of a unary call: the response headers its endpoint
/// adds with [`add_header`].
#[derive(Clone, Default)]
struct ResponseHeaders(Rc<RefCell<Vec<(String, String)>>>);

impl ResponseHeaders {
    fn take(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.0.borrow_mut())
    }
}

/// Add a header to the response of the unary call `ctx` belongs to, such
/// as a `set-cookie` over Connect or gRPC-Web. Over gRPC it is response
/// metadata. A name may come more than once. The headers go out whether
/// the endpoint succeeds or fails; names the protocols keep for
/// themselves (`grpc-…`, `connect-…`, `content-type`) fail the call.
///
/// Returns false, and adds nothing, when `ctx` is not a unary call's.
pub fn add_header(ctx: &Ctx, name: &str, value: &str) -> bool {
    match ctx.value::<ResponseHeaders>() {
        Some(h) => {
            h.0.borrow_mut().push((name.to_ascii_lowercase(), value.to_owned()));
            true
        }
        None => false,
    }
}

/// A [`Ctx`] value: metadata a [`Client`] sends with each call.
#[derive(Clone, Debug, Default)]
pub struct Outgoing(pub Vec<(String, String)>);

/// `ctx` with `name: value` added to the metadata of calls made with it.
#[must_use]
pub fn with_metadata(ctx: &Ctx, name: &str, value: &str) -> Ctx {
    let mut out = ctx.value::<Outgoing>().cloned().unwrap_or_default();
    out.0.push((name.to_ascii_lowercase(), value.to_owned()));
    ctx.with_value(out)
}

/// `ctx` sending `authorization: Bearer <token>`.
#[must_use]
pub fn with_bearer(ctx: &Ctx, token: &str) -> Ctx {
    with_metadata(ctx, "authorization", &format!("Bearer {token}"))
}

type Inject = Rc<dyn Fn(&Ctx) -> Vec<(String, String)>>;

/// Calls methods of a service on another server, turning statuses back
/// into [`Error`]s.
#[derive(Clone)]
pub struct Client {
    channel: Channel,
    service: String,
    inject: Option<Inject>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("service", &self.service).finish_non_exhaustive()
    }
}

impl Client {
    /// A client for `service` (`package.Service`) over `channel`.
    #[must_use]
    pub fn new(channel: Channel, service: &str) -> Client {
        Client { channel, service: service.to_owned(), inject: None }
    }

    /// Add metadata from the context to every call, for example the trace
    /// context.
    #[must_use]
    pub fn inject(mut self, f: impl Fn(&Ctx) -> Vec<(String, String)> + 'static) -> Client {
        self.inject = Some(Rc::new(f));
        self
    }

    fn channel(&self, ctx: &Ctx) -> Result<Channel> {
        let mut ch = self.channel.clone();
        let mut meta: Vec<(String, String)> = ctx.value::<Outgoing>().map(|o| o.0.clone()).unwrap_or_default();
        if let Some(f) = &self.inject {
            meta.extend(f(ctx));
        }
        for (k, v) in meta {
            ch = ch.with_metadata(&k, &v).map_err(|st| error(&st))?;
        }
        if let Some(d) = ctx.deadline() {
            ch = ch.with_timeout(d.saturating_duration_since(Instant::now()));
        }
        Ok(ch)
    }

    fn path(&self, method: &str) -> String {
        format!("/{}/{method}", self.service)
    }

    /// Call a unary method.
    ///
    /// # Errors
    /// The server's error, or the transport's.
    pub async fn invoke<Req: Message, Resp: Message>(&self, ctx: &Ctx, method: &str, req: &Req) -> Result<Resp> {
        let ch = self.channel(ctx)?;
        ch.unary(&self.path(method), req).await.map_err(|st| error(&st))
    }

    /// Call a server-streaming method.
    ///
    /// # Errors
    /// When the call cannot start; later errors end the messages.
    pub async fn receive<Req: Message, Resp: Message + 'static>(&self, ctx: &Ctx, method: &str, req: &Req) -> Result<Messages<Resp>>
    where
        Req: 'static,
    {
        let ch = self.channel(ctx)?;
        let mut call = ch.server_streaming::<Req, Resp>(&self.path(method), req).await.map_err(|st| error(&st))?;
        Ok(Messages::generate(async move |y: Yielder<Resp>| {
            while let Some(m) = call.message().await.map_err(|st| error(&st))? {
                y.send(m).await;
            }
            Ok(())
        }))
    }

    /// Call a client-streaming method with `input`.
    ///
    /// # Errors
    /// The input's error, the server's, or the transport's.
    pub async fn send<Req: Message + 'static, Resp: Message + 'static>(&self, ctx: &Ctx, method: &str, mut input: Messages<Req>) -> Result<Resp> {
        let ch = self.channel(ctx)?;
        let mut call = ch.call::<Req, Resp>(&self.path(method)).await.map_err(|st| error(&st))?;
        while let Some(m) = input.next().await {
            call.send(&m?).await.map_err(|st| error(&st))?;
        }
        call.close_send();
        call.response().await.map_err(|st| error(&st))
    }

    /// Call a bidirectional method: `input` is sent as the replies arrive.
    ///
    /// # Errors
    /// When the call cannot start; later errors end the replies.
    pub async fn duplex<Req: Message + 'static, Resp: Message + 'static>(&self, ctx: &Ctx, method: &str, mut input: Messages<Req>) -> Result<Messages<Resp>> {
        let ch = self.channel(ctx)?;
        let mut call = ch.call::<Req, Resp>(&self.path(method)).await.map_err(|st| error(&st))?;
        Ok(Messages::generate(async move |y: Yielder<Resp>| {
            let mut sending = true;
            loop {
                let next = async {
                    if !sending {
                        std::future::pending::<()>().await;
                    }
                    input.next().await
                };
                let ev = select(pin!(next), pin!(call.message())).await;
                match ev {
                    Either::Left(Some(m)) => call.send(&m?).await.map_err(|st| error(&st))?,
                    Either::Left(None) => {
                        sending = false;
                        call.close_send();
                    }
                    Either::Right(m) => match m.map_err(|st| error(&st))? {
                        Some(m) => y.send(m).await,
                        None => return Ok(()),
                    },
                }
            }
        }))
    }
}

/// Serves gRPC [`Routes`](kinetio_http::grpc::Routes) (or any kinetio-http
/// service) on this core as a [`kakarot::Server`](crate::Server).
pub struct Server<S> {
    service: RefCell<Option<S>>,
    listener: RefCell<Option<TcpListener>>,
    addr: SocketAddr,
    config: Config,
    shutdown: Shutdown,
    life: Lifecycle,
}

impl<S> fmt::Debug for Server<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server").field("addr", &self.addr).finish_non_exhaustive()
    }
}

impl<S: kinetio_http::Service + 'static> Server<S> {
    /// Bind `addr` (with `SO_REUSEPORT`) for `service`.
    ///
    /// # Errors
    /// The bind failure.
    pub fn bind(addr: impl ToSocketAddrs, service: S) -> io::Result<Server<S>> {
        Ok(Server::on(TcpListener::bind_reuseport(addr)?, service))
    }

    /// Serve on a listener of your own.
    #[must_use]
    pub fn on(listener: TcpListener, service: S) -> Server<S> {
        let addr = listener.local_addr().unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
        Server {
            service: RefCell::new(Some(service)),
            listener: RefCell::new(Some(listener)),
            addr,
            config: Config::default(),
            shutdown: Shutdown::new(),
            life: Lifecycle::new(),
        }
    }

    /// Replace the kinetio-http configuration.
    #[must_use]
    pub fn config(mut self, config: Config) -> Server<S> {
        self.config = config;
        self
    }

    /// The bound address.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl<S: kinetio_http::Service + 'static> crate::app::Server for Server<S> {
    fn serve(&self, _ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let (Some(listener), Some(service)) = (self.listener.borrow_mut().take(), self.service.borrow_mut().take()) else {
                return Err(Error::internal_msg("grpcx: server already served"));
            };
            if self.life.is_stopped() {
                return Ok(());
            }
            let _running = self.life.start();
            kinetio_http::serve_on(listener, service, self.config, Some(self.shutdown.clone())).await.map_err(Error::from)
        })
    }

    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.shutdown.shutdown();
            self.life.stop_and_wait(&ctx).await
        })
    }

    fn name(&self) -> String {
        format!("grpc {}", self.addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::Server as _;

    crate::grpc_service!(Calc = "test.Calc");

    #[derive(Clone, Debug, Default, PartialEq, kinetio_http::protobuf::Message)]
    struct Num {
        #[proto(1)]
        n: i64,
    }

    fn service() -> Service<Calc> {
        let svc = Service::<Calc>::new(&[]);
        svc.unary(
            "Double",
            Endpoint::new(async |ctx: Ctx, x: Num| {
                if x.n < 0 {
                    return Err(Error::invalid("negative", [("n", "must be positive")]));
                }
                let who = crate::auth::from::<String>(&ctx).cloned().unwrap_or_default();
                Ok(Num { n: x.n * 2 + if who == "admin" { 1000 } else { 0 } })
            }),
        );
        svc.unary(
            "Greet",
            Endpoint::new(async |ctx: Ctx, x: Num| {
                assert!(add_header(&ctx, "Set-Cookie", "a=1; Path=/"));
                assert!(add_header(&ctx, "set-cookie", "b=2; Path=/"));
                if x.n < 0 {
                    return Err(Error::invalid("negative", [("n", "must be positive")]));
                }
                Ok(x)
            }),
        );
        svc.server_stream("Count", ServerStream::new(|_ctx, x: Num| Messages::iter((0..x.n).map(|n| Num { n }))));
        svc.client_stream("Sum", ClientStream::new(async |_ctx: Ctx, input: Messages<Num>| Ok(Num { n: input.collect().await?.iter().map(|m| m.n).sum() })));
        svc.bidi(
            "Echo",
            BidiStream::new(async |_ctx: Ctx, mut input: Messages<Num>, out: Sink<Num>| {
                while let Some(m) = input.next().await {
                    out.send(Num { n: m?.n + 1 }).await?;
                }
                Ok(())
            }),
        );
        svc.intercept(bearer(async |_ctx: &Ctx, token: &str| if token == "secret" { Ok("admin".to_owned()) } else { Err(Error::internal_msg("bad token")) }));
        svc
    }

    #[test]
    fn calls_every_shape() {
        kinetio::block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let srv = Rc::new(Server::on(listener, grpc::Routes::new().add_service(service())));
            let url = format!("http://{}", srv.local_addr());
            let s = srv.clone();
            let task = kinetio::spawn(async move { s.serve(Ctx::background()).await });

            let c = Client::new(Channel::connect(&url).await.unwrap(), "test.Calc");
            let ctx = Ctx::background();
            let r: Num = c.invoke(&ctx, "Double", &Num { n: 21 }).await.unwrap();
            assert_eq!(r.n, 42);
            let r: Num = c.invoke(&with_bearer(&ctx, "secret"), "Double", &Num { n: 1 }).await.unwrap();
            assert_eq!(r.n, 1002);
            let e = c.invoke::<Num, Num>(&with_bearer(&ctx, "nope"), "Double", &Num { n: 1 }).await.unwrap_err();
            assert!(e.is(Code::UNAUTHORIZED), "{e:?}");
            let e = c.invoke::<Num, Num>(&ctx, "Double", &Num { n: -1 }).await.unwrap_err();
            assert!(e.is(Code::INVALID));
            assert_eq!(e.fields.get("n").map(String::as_str), Some("must be positive"));
            let e = c.invoke::<Num, Num>(&ctx, "Nope", &Num { n: 1 }).await.unwrap_err();
            assert!(e.is(Code::INTERNAL), "{e:?}");

            let got = c.receive::<Num, Num>(&ctx, "Count", &Num { n: 3 }).await.unwrap().collect().await.unwrap();
            assert_eq!(got.iter().map(|m| m.n).collect::<Vec<_>>(), [0, 1, 2]);

            let sum: Num = c.send(&ctx, "Sum", Messages::iter((1..=4).map(|n| Num { n }))).await.unwrap();
            assert_eq!(sum.n, 10);

            let echoed = c.duplex::<Num, Num>(&ctx, "Echo", Messages::iter((0..3).map(|n| Num { n }))).await.unwrap().collect().await.unwrap();
            assert_eq!(echoed.iter().map(|m| m.n).collect::<Vec<_>>(), [1, 2, 3]);

            srv.shutdown(Ctx::background().with_timeout(Duration::from_secs(5))).await.unwrap();
            task.await.unwrap().unwrap();
        });
    }

    #[test]
    fn unary_endpoints_add_response_headers() {
        kinetio::block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let srv = Rc::new(Server::on(listener, grpc::Routes::new().add_service(service())));
            let url = format!("http://{}/test.Calc/Greet", srv.local_addr());
            let s = srv.clone();
            let task = kinetio::spawn(async move { s.serve(Ctx::background()).await });

            let c = kinetio_http::client::Client::new();
            for (body, status) in [("{\"n\":1}", 200), ("{\"n\":-1}", 400)] {
                let r = c.post(&url).header("content-type", "application/json").body(body).send().await.unwrap();
                assert_eq!(r.status().as_u16(), status);
                let cookies: Vec<&str> = r.headers().iter().filter(|(n, _)| n.eq_ignore_ascii_case("set-cookie")).map(|(_, v)| v).collect();
                assert_eq!(cookies, ["a=1; Path=/", "b=2; Path=/"], "{body}");
            }
            assert!(!add_header(&Ctx::background(), "x", "y"));

            srv.shutdown(Ctx::background().with_timeout(Duration::from_secs(5))).await.unwrap();
            task.await.unwrap().unwrap();
        });
    }

    #[test]
    fn timeouts_and_codes() {
        assert_eq!(parse_timeout("250m"), Some(Duration::from_millis(250)));
        assert_eq!(parse_timeout("1H"), Some(Duration::from_secs(3600)));
        assert_eq!(parse_timeout("x"), None);
        let e = error(&status(&Error::conflict("dup")));
        assert!(e.is(Code::CONFLICT));
        assert!(error(&Status::new(grpc::Code::NotFound, "x")).is(Code::NOT_FOUND));
    }
}
