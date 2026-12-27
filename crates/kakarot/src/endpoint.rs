//! The endpoint: every operation, whatever transport carries it, is an
//! [`Endpoint<Req, Resp>`], so one [`Middleware`] works for HTTP, gRPC,
//! WebSocket and message consumers alike.
//!
//! Shared middleware never sees the request: it gets the [`Op`] and a
//! [`Next`] that continues the call. Middleware that needs the request is a
//! [`TypedMiddleware`], checked by the compiler.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use crate::ctx::Ctx;
use crate::error::{Error, Result};

/// A boxed future that stays on its core.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// The operation an endpoint serves. Middleware reads it to name logs,
/// spans and metrics.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Op {
    /// The bounded context, such as `"order"`.
    pub service: Rc<str>,
    /// The operation, such as `"PlaceOrder"`.
    pub method: Rc<str>,
    /// `"http"`, `"grpc"`, `"websocket"` or `"queue"`; empty before it is
    /// bound to one.
    pub transport: &'static str,
}

impl Op {
    /// An operation not yet bound to a transport.
    pub fn new(service: &str, method: &str) -> Op {
        Op {
            service: service.into(),
            method: method.into(),
            transport: "",
        }
    }

    /// This operation on `transport`.
    #[must_use]
    pub fn on(mut self, transport: &'static str) -> Op {
        self.transport = transport;
        self
    }
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.service, self.method)
    }
}

impl fmt::Debug for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Op({self}, {:?})", self.transport)
    }
}

type EndpointFn<Req, Resp> = dyn Fn(Ctx, Req) -> BoxFuture<'static, Result<Resp>>;

/// One RPC-shaped operation, independent of any transport. `Req` and
/// `Resp` are domain types, the DTOs of the application.
pub struct Endpoint<Req, Resp>(Rc<EndpointFn<Req, Resp>>);

impl<Req, Resp> Clone for Endpoint<Req, Resp> {
    fn clone(&self) -> Self {
        Endpoint(self.0.clone())
    }
}

impl<Req, Resp> fmt::Debug for Endpoint<Req, Resp> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Endpoint")
    }
}

impl<Req: 'static, Resp: 'static> Endpoint<Req, Resp> {
    /// An endpoint that runs `f`:
    ///
    /// ```
    /// # use kakarot::{Ctx, Endpoint, Result};
    /// let double = Endpoint::new(async |_ctx: Ctx, n: i64| -> Result<i64> { Ok(n * 2) });
    /// ```
    pub fn new<F>(f: F) -> Endpoint<Req, Resp>
    where
        F: AsyncFn(Ctx, Req) -> Result<Resp> + 'static,
    {
        let f = Rc::new(f);
        Endpoint(Rc::new(move |ctx, req| {
            let f = f.clone();
            Box::pin(async move { f(ctx, req).await })
        }))
    }

    /// An endpoint from a function that returns a `'static` future.
    pub fn from_fn<F, Fut>(f: F) -> Endpoint<Req, Resp>
    where
        F: Fn(Ctx, Req) -> Fut + 'static,
        Fut: Future<Output = Result<Resp>> + 'static,
    {
        Endpoint(Rc::new(move |ctx, req| Box::pin(f(ctx, req))))
    }

    /// Call the endpoint.
    pub fn call(&self, ctx: Ctx, req: Req) -> BoxFuture<'static, Result<Resp>> {
        (self.0)(ctx, req)
    }
}

type NextFn = dyn Fn(Ctx) -> BoxFuture<'static, Result<()>>;

/// Continues the call chain. It closes over the typed request and
/// response, so shared middleware can run code around a call, change the
/// context, retry, or stop with an error, without seeing an untyped value.
/// Calling it again runs the rest of the chain again.
#[derive(Clone)]
pub struct Next(Rc<NextFn>);

impl Next {
    /// A `Next` that runs `f`.
    pub fn new<F, Fut>(f: F) -> Next
    where
        F: Fn(Ctx) -> Fut + 'static,
        Fut: Future<Output = Result<()>> + 'static,
    {
        Next(Rc::new(move |ctx| Box::pin(f(ctx))))
    }

    /// Run the rest of the chain.
    pub fn run(&self, ctx: Ctx) -> BoxFuture<'static, Result<()>> {
        (self.0)(ctx)
    }
}

impl fmt::Debug for Next {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Next")
    }
}

type MiddlewareFn = dyn Fn(Ctx, Op, Next) -> BoxFuture<'static, Result<()>>;

/// Shared, type-agnostic endpoint middleware: logging, tracing, timeout,
/// recover, retry, rate limiting. It works for every endpoint because it
/// never touches `Req` or `Resp`; middleware that needs them is a
/// [`TypedMiddleware`].
#[derive(Clone)]
pub struct Middleware(Rc<MiddlewareFn>);

impl fmt::Debug for Middleware {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Middleware")
    }
}

impl Middleware {
    /// Middleware that runs `f` around each call:
    ///
    /// ```
    /// # use kakarot::{Ctx, Middleware, Next, Op};
    /// let noop = Middleware::new(async |ctx: Ctx, _op: Op, next: Next| next.run(ctx).await);
    /// ```
    pub fn new<F>(f: F) -> Middleware
    where
        F: AsyncFn(Ctx, Op, Next) -> Result<()> + 'static,
    {
        let f = Rc::new(f);
        Middleware(Rc::new(move |ctx, op, next| {
            let f = f.clone();
            Box::pin(async move { f(ctx, op, next).await })
        }))
    }

    /// Run the middleware.
    pub fn run(&self, ctx: Ctx, op: Op, next: Next) -> BoxFuture<'static, Result<()>> {
        (self.0)(ctx, op, next)
    }
}

/// Middleware that decorates one endpoint type and may read or replace
/// the request and response, checked at compile time.
pub struct TypedMiddleware<Req, Resp>(Rc<dyn Fn(Op, Endpoint<Req, Resp>) -> Endpoint<Req, Resp>>);

impl<Req, Resp> Clone for TypedMiddleware<Req, Resp> {
    fn clone(&self) -> Self {
        TypedMiddleware(self.0.clone())
    }
}

impl<Req, Resp> fmt::Debug for TypedMiddleware<Req, Resp> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TypedMiddleware")
    }
}

impl<Req, Resp> TypedMiddleware<Req, Resp> {
    /// Typed middleware from a function that wraps an endpoint.
    pub fn new(f: impl Fn(Op, Endpoint<Req, Resp>) -> Endpoint<Req, Resp> + 'static) -> Self {
        TypedMiddleware(Rc::new(f))
    }

    /// Wrap `next`.
    pub fn apply(&self, op: Op, next: Endpoint<Req, Resp>) -> Endpoint<Req, Resp> {
        (self.0)(op, next)
    }
}

/// Build the chain `mws[0](mws[1](... inner))` for one call.
pub(crate) fn chain_next(op: &Op, mws: &[Middleware], inner: Next) -> Next {
    let mut next = inner;
    for mw in mws.iter().rev() {
        let (mw, inner, op) = (mw.clone(), next, op.clone());
        next = Next(Rc::new(move |ctx| mw.run(ctx, op.clone(), inner.clone())));
    }
    next
}

/// Apply shared middleware to a typed endpoint and return a typed
/// endpoint. The first middleware is the outermost. Requests are cloned
/// for each run of the chain, so middleware such as Retry can run the
/// endpoint again.
pub fn wrap<Req, Resp>(op: Op, e: Endpoint<Req, Resp>, mws: &[Middleware]) -> Endpoint<Req, Resp>
where
    Req: Clone + 'static,
    Resp: 'static,
{
    if mws.is_empty() {
        return e;
    }
    let mws: Rc<[Middleware]> = mws.into();
    Endpoint::from_fn(move |ctx: Ctx, req: Req| {
        let slot: Rc<RefCell<Option<Resp>>> = Rc::new(RefCell::new(None));
        let (e, out) = (e.clone(), slot.clone());
        let inner = Next::new(move |ctx| {
            let (e, out, req) = (e.clone(), out.clone(), req.clone());
            async move {
                let resp = e.call(ctx, req).await?;
                *out.borrow_mut() = Some(resp);
                Ok(())
            }
        });
        let next = chain_next(&op, &mws, inner);
        async move {
            next.run(ctx).await?;
            let resp = slot.borrow_mut().take();
            resp.ok_or_else(|| Error::internal_msg("middleware returned success without running the endpoint"))
        }
    })
}

/// Apply typed middleware to an endpoint, outermost first.
pub fn decorate<Req, Resp>(op: &Op, e: Endpoint<Req, Resp>, mws: &[TypedMiddleware<Req, Resp>]) -> Endpoint<Req, Resp> {
    mws.iter().rev().fold(e, |e, mw| mw.apply(op.clone(), e))
}

/// Compose shared middleware into one, outermost first.
pub fn chain(mws: &[Middleware]) -> Middleware {
    let mws: Rc<[Middleware]> = mws.into();
    Middleware(Rc::new(move |ctx, op, next| {
        chain_next(&op, &mws, next).run(ctx)
    }))
}

/// One business operation. Implementations are plain structs whose fields
/// are the repository ports they need.
pub trait Usecase<In, Out> {
    /// Run the operation.
    fn execute(&self, ctx: Ctx, input: In) -> impl Future<Output = Result<Out>>;
}

/// Runs a function inside one transaction. The transaction travels in the
/// [`Ctx`], so a usecase can open one without naming the database library;
/// repositories pick it up from the context. A nested call joins the
/// transaction already open.
pub trait TxManager {
    /// Run `f` in one transaction: commit when it succeeds, roll back when
    /// it fails.
    fn within<'a>(
        &'a self,
        ctx: Ctx,
        f: Box<dyn FnOnce(Ctx) -> BoxFuture<'a, Result<()>> + 'a>,
    ) -> BoxFuture<'a, Result<()>>;
}

/// Run `f` in a transaction of `tx`, returning its value.
///
/// ```ignore
/// let order = kakarot::within(&*self.tx, ctx, async |ctx| {
///     self.orders.create(&ctx, &o).await?;
///     self.events.order_placed(&ctx, &o).await?;
///     Ok(o)
/// }).await?;
/// ```
///
/// # Errors
/// The error of `f`, or of the commit.
pub async fn within<'a, T: 'a, M, F>(tx: &'a M, ctx: Ctx, f: F) -> Result<T>
where
    M: TxManager + ?Sized,
    F: AsyncFnOnce(Ctx) -> Result<T> + 'a,
{
    let out: Rc<RefCell<Option<T>>> = Rc::new(RefCell::new(None));
    let slot = out.clone();
    tx.within(
        ctx,
        Box::new(move |ctx| {
            Box::pin(async move {
                let v = f(ctx).await?;
                *slot.borrow_mut() = Some(v);
                Ok(())
            })
        }),
    )
    .await?;
    let v = out.borrow_mut().take();
    v.ok_or_else(|| Error::internal_msg("transaction succeeded without running its function"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Code;
    use std::cell::Cell;

    fn record(log: &Rc<RefCell<Vec<String>>>, name: &'static str) -> Middleware {
        let log = log.clone();
        Middleware::new(async move |ctx: Ctx, _op: Op, next: Next| {
            log.borrow_mut().push(format!("{name}>"));
            let r = next.run(ctx).await;
            log.borrow_mut().push(format!("<{name}"));
            r
        })
    }

    #[test]
    fn wrap_orders_middleware_outermost_first() {
        kinetio::block_on(async {
            let log = Rc::new(RefCell::new(Vec::new()));
            let ep = Endpoint::new(async |_: Ctx, n: i32| Ok(n + 1));
            let ep = wrap(Op::new("s", "m"), ep, &[record(&log, "a"), record(&log, "b")]);
            assert_eq!(ep.call(Ctx::background(), 1).await.ok(), Some(2));
            assert_eq!(*log.borrow(), ["a>", "b>", "<b", "<a"]);
        });
    }

    #[test]
    fn middleware_can_short_circuit_and_retry() {
        kinetio::block_on(async {
            let calls = Rc::new(Cell::new(0));
            let c = calls.clone();
            let ep = Endpoint::new(async move |_: Ctx, _: ()| {
                c.set(c.get() + 1);
                if c.get() < 3 {
                    Err(Error::new(Code::UNAVAILABLE, "later"))
                } else {
                    Ok("done")
                }
            });
            let retry = Middleware::new(async |ctx: Ctx, _: Op, next: Next| loop {
                match next.run(ctx.clone()).await {
                    Err(e) if e.code == Code::UNAVAILABLE => continue,
                    other => return other,
                }
            });
            let ep = wrap(Op::new("s", "m"), ep, &[retry]);
            assert_eq!(ep.call(Ctx::background(), ()).await.ok(), Some("done"));
            assert_eq!(calls.get(), 3);

            let deny = Middleware::new(async |_: Ctx, _: Op, _: Next| Err(Error::new(Code::FORBIDDEN, "no")));
            let ep = wrap(Op::new("s", "m"), Endpoint::new(async |_: Ctx, _: ()| Ok(1)), &[deny]);
            assert!(crate::error::is(&ep.call(Ctx::background(), ()).await, Code::FORBIDDEN));
        });
    }

    #[test]
    fn decorate_and_chain() {
        kinetio::block_on(async {
            let plus = |n: i32| {
                TypedMiddleware::new(move |_op, next: Endpoint<i32, i32>| {
                    Endpoint::new(async move |ctx: Ctx, req: i32| next.call(ctx, req * 10 + n).await)
                })
            };
            let ep = Endpoint::new(async |_: Ctx, n: i32| Ok(n));
            let ep = decorate(&Op::new("s", "m"), ep, &[plus(1), plus(2)]);
            // outermost first: plus(1) runs first, then plus(2)
            assert_eq!(ep.call(Ctx::background(), 0).await.ok(), Some(12));

            let log = Rc::new(RefCell::new(Vec::new()));
            let one = chain(&[record(&log, "x"), record(&log, "y")]);
            let ep = wrap(Op::new("s", "m"), Endpoint::new(async |_: Ctx, _: ()| Ok(())), &[one]);
            ep.call(Ctx::background(), ()).await.ok();
            assert_eq!(*log.borrow(), ["x>", "y>", "<y", "<x"]);
        });
    }
}
