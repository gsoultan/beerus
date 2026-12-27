//! Typed streams: [`ServerStream`] (one request, many messages),
//! [`ClientStream`] (many messages, one response) and [`BidiStream`]
//! (both ways), over [`Messages`], an async sequence of results.

use std::cell::RefCell;
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::ctx::Ctx;
use crate::endpoint::{chain_next, BoxFuture, Middleware, Next, Op};
use crate::error::{Error, Result};

trait Source<T> {
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<T>>>;
}

/// An async sequence of messages that ends at the first error. Read it
/// with [`Messages::next`]; make one from items, or from an async producer
/// with [`Messages::generate`].
pub struct Messages<T>(Pin<Box<dyn Source<T>>>);

impl<T> fmt::Debug for Messages<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Messages")
    }
}

struct IterSource<T>(Box<dyn Iterator<Item = Result<T>>>);

impl<T> Source<T> for IterSource<T> {
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<T>>> {
        Poll::Ready(self.0.next())
    }
}

/// The producing side of [`Messages::generate`].
pub struct Yielder<T>(Rc<RefCell<Option<Result<T>>>>);

impl<T> fmt::Debug for Yielder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Yielder")
    }
}

impl<T> Yielder<T> {
    /// Hand `item` to the reader and wait until it takes it.
    pub async fn send(&self, item: T) {
        self.put(Ok(item)).await;
    }

    async fn put(&self, item: Result<T>) {
        *self.0.borrow_mut() = Some(item);
        let slot = self.0.clone();
        let mut first = true;
        poll_fn(move |_| {
            if first || slot.borrow().is_some() {
                first = false;
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

struct GenSource<T> {
    slot: Rc<RefCell<Option<Result<T>>>>,
    fut: Option<BoxFuture<'static, Result<()>>>,
}

impl<T> Source<T> for GenSource<T> {
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<T>>> {
        let this = &mut *self;
        let Some(fut) = this.fut.as_mut() else {
            return Poll::Ready(None);
        };
        let done = fut.as_mut().poll(cx);
        if let Some(item) = this.slot.borrow_mut().take() {
            if item.is_err() {
                this.fut = None;
            }
            return Poll::Ready(Some(item));
        }
        match done {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                this.fut = None;
                Poll::Ready(result.err().map(Err))
            }
        }
    }
}

impl<T: 'static> Messages<T> {
    /// The next message, an error that ends the sequence, or `None` at the
    /// end.
    pub async fn next(&mut self) -> Option<Result<T>> {
        poll_fn(|cx| self.0.as_mut().poll_next(cx)).await
    }

    /// Messages from an iterator.
    pub fn iter<I>(items: I) -> Messages<T>
    where
        I: IntoIterator<Item = T>,
        I::IntoIter: 'static,
    {
        Messages(Box::pin(IterSource(Box::new(items.into_iter().map(Ok)))))
    }

    /// Messages from an iterator of results; it ends at the first error.
    pub fn results<I>(items: I) -> Messages<T>
    where
        I: IntoIterator<Item = Result<T>>,
        I::IntoIter: 'static,
    {
        Messages(Box::pin(IterSource(Box::new(items.into_iter()))))
    }

    /// No messages.
    pub fn empty() -> Messages<T> {
        Messages::iter(Vec::new())
    }

    /// A sequence that fails at once with `e`.
    pub fn error(e: Error) -> Messages<T> {
        Messages::results(vec![Err(e)])
    }

    /// Messages produced by `f`, which sends each with [`Yielder::send`]
    /// and returns when done. Its error ends the sequence. The producer runs
    /// only while the reader waits for a message, and is dropped with the
    /// sequence.
    ///
    /// ```
    /// # use kakarot::{Messages, Result};
    /// let numbers = Messages::generate(async |y| -> Result<()> {
    ///     for n in 0..3 {
    ///         y.send(n).await;
    ///     }
    ///     Ok(())
    /// });
    /// ```
    pub fn generate<F>(f: F) -> Messages<T>
    where
        F: AsyncFnOnce(Yielder<T>) -> Result<()> + 'static,
    {
        let slot = Rc::new(RefCell::new(None));
        let y = Yielder(slot.clone());
        let fut: BoxFuture<'static, Result<()>> = Box::pin(async move { f(y).await });
        Messages(Box::pin(GenSource {
            slot,
            fut: Some(fut),
        }))
    }

    /// Read every message, stopping at the first error.
    ///
    /// # Errors
    /// The first error in the sequence.
    pub async fn collect(mut self) -> Result<Vec<T>> {
        let mut out = Vec::new();
        while let Some(m) = self.next().await {
            out.push(m?);
        }
        Ok(out)
    }

    /// Change each message with `f`.
    pub fn map<U: 'static>(mut self, f: impl Fn(T) -> Result<U> + 'static) -> Messages<U> {
        Messages::generate(async move |y: Yielder<U>| {
            while let Some(m) = self.next().await {
                y.send(f(m?)?).await;
            }
            Ok(())
        })
    }
}

/// Answers one request with a sequence of messages: gRPC server streaming,
/// HTTP server-sent events or NDJSON.
pub struct ServerStream<Req, Msg>(Rc<dyn Fn(Ctx, Req) -> Messages<Msg>>);

impl<Req, Msg> Clone for ServerStream<Req, Msg> {
    fn clone(&self) -> Self {
        ServerStream(self.0.clone())
    }
}

impl<Req, Msg> fmt::Debug for ServerStream<Req, Msg> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServerStream")
    }
}

impl<Req: 'static, Msg: 'static> ServerStream<Req, Msg> {
    /// A stream that runs `f`.
    pub fn new(f: impl Fn(Ctx, Req) -> Messages<Msg> + 'static) -> Self {
        ServerStream(Rc::new(f))
    }

    /// Open the stream.
    pub fn call(&self, ctx: Ctx, req: Req) -> Messages<Msg> {
        (self.0)(ctx, req)
    }
}

/// Reads a sequence of messages and answers once: gRPC client streaming,
/// HTTP NDJSON upload.
pub struct ClientStream<Msg, Resp>(Rc<dyn Fn(Ctx, Messages<Msg>) -> BoxFuture<'static, Result<Resp>>>);

impl<Msg, Resp> Clone for ClientStream<Msg, Resp> {
    fn clone(&self) -> Self {
        ClientStream(self.0.clone())
    }
}

impl<Msg, Resp> fmt::Debug for ClientStream<Msg, Resp> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClientStream")
    }
}

impl<Msg: 'static, Resp: 'static> ClientStream<Msg, Resp> {
    /// A client stream that runs `f`.
    pub fn new<F>(f: F) -> Self
    where
        F: AsyncFn(Ctx, Messages<Msg>) -> Result<Resp> + 'static,
    {
        let f = Rc::new(f);
        ClientStream(Rc::new(move |ctx, msgs| {
            let f = f.clone();
            Box::pin(async move { f(ctx, msgs).await })
        }))
    }

    /// Run the stream over `input`.
    pub fn call(&self, ctx: Ctx, input: Messages<Msg>) -> BoxFuture<'static, Result<Resp>> {
        (self.0)(ctx, input)
    }
}

/// Sends messages to the other side of a [`BidiStream`].
pub struct Sink<T>(Rc<dyn Fn(T) -> BoxFuture<'static, Result<()>>>);

impl<T> Clone for Sink<T> {
    fn clone(&self) -> Self {
        Sink(self.0.clone())
    }
}

impl<T> fmt::Debug for Sink<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sink")
    }
}

impl<T: 'static> Sink<T> {
    /// A sink that runs `f` for each message.
    pub fn new<F>(f: F) -> Sink<T>
    where
        F: AsyncFn(T) -> Result<()> + 'static,
    {
        let f = Rc::new(f);
        Sink(Rc::new(move |m| {
            let f = f.clone();
            Box::pin(async move { f(m).await })
        }))
    }

    /// Send one message.
    ///
    /// # Errors
    /// When the other side has gone.
    pub async fn send(&self, message: T) -> Result<()> {
        (self.0)(message).await
    }
}

/// Reads and writes independently until either side ends: gRPC
/// bidirectional streaming, WebSocket.
pub struct BidiStream<In, Out>(Rc<dyn Fn(Ctx, Messages<In>, Sink<Out>) -> BoxFuture<'static, Result<()>>>);

impl<In, Out> Clone for BidiStream<In, Out> {
    fn clone(&self) -> Self {
        BidiStream(self.0.clone())
    }
}

impl<In, Out> fmt::Debug for BidiStream<In, Out> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BidiStream")
    }
}

impl<In: 'static, Out: 'static> BidiStream<In, Out> {
    /// A bidirectional stream that runs `f`.
    pub fn new<F>(f: F) -> Self
    where
        F: AsyncFn(Ctx, Messages<In>, Sink<Out>) -> Result<()> + 'static,
    {
        let f = Rc::new(f);
        BidiStream(Rc::new(move |ctx, input, sink| {
            let f = f.clone();
            Box::pin(async move { f(ctx, input, sink).await })
        }))
    }

    /// Run the stream.
    pub fn call(&self, ctx: Ctx, input: Messages<In>, sink: Sink<Out>) -> BoxFuture<'static, Result<()>> {
        (self.0)(ctx, input, sink)
    }
}

/// Apply shared middleware around a whole server stream: it runs once,
/// from the first message to the last, and sees the stream's error.
pub fn wrap_server_stream<Req, Msg>(op: Op, s: ServerStream<Req, Msg>, mws: &[Middleware]) -> ServerStream<Req, Msg>
where
    Req: Clone + 'static,
    Msg: 'static,
{
    if mws.is_empty() {
        return s;
    }
    let mws: Rc<[Middleware]> = mws.into();
    ServerStream::new(move |ctx, req: Req| {
        let (s, mws, op) = (s.clone(), mws.clone(), op.clone());
        Messages::generate(async move |y: Yielder<Msg>| {
            let y = Rc::new(y);
            let out = y.clone();
            let inner = Next::new(move |ctx| {
                let (s, req, y) = (s.clone(), req.clone(), out.clone());
                async move {
                    let mut msgs = s.call(ctx, req);
                    while let Some(m) = msgs.next().await {
                        y.send(m?).await;
                    }
                    Ok(())
                }
            });
            chain_next(&op, &mws, inner).run(ctx).await
        })
    })
}

/// Apply shared middleware around a client stream. The input can be read
/// once: a middleware that runs the chain again sees it already consumed.
pub fn wrap_client_stream<Msg, Resp>(op: Op, s: ClientStream<Msg, Resp>, mws: &[Middleware]) -> ClientStream<Msg, Resp>
where
    Msg: 'static,
    Resp: 'static,
{
    if mws.is_empty() {
        return s;
    }
    let mws: Rc<[Middleware]> = mws.into();
    ClientStream::new(async move |ctx: Ctx, input: Messages<Msg>| {
        let input = Rc::new(RefCell::new(Some(input)));
        let slot: Rc<RefCell<Option<Resp>>> = Rc::new(RefCell::new(None));
        let (s2, out) = (s.clone(), slot.clone());
        let inner = Next::new(move |ctx| {
            let (s, out) = (s2.clone(), out.clone());
            let input = input.borrow_mut().take().unwrap_or_else(Messages::empty);
            async move {
                *out.borrow_mut() = Some(s.call(ctx, input).await?);
                Ok(())
            }
        });
        chain_next(&op, &mws, inner).run(ctx).await?;
        let resp = slot.borrow_mut().take();
        resp.ok_or_else(|| Error::internal_msg("middleware returned success without running the stream"))
    })
}

/// Apply shared middleware around a bidirectional stream.
pub fn wrap_bidi_stream<In, Out>(op: Op, s: BidiStream<In, Out>, mws: &[Middleware]) -> BidiStream<In, Out>
where
    In: 'static,
    Out: 'static,
{
    if mws.is_empty() {
        return s;
    }
    let mws: Rc<[Middleware]> = mws.into();
    BidiStream::new(async move |ctx: Ctx, input: Messages<In>, sink: Sink<Out>| {
        let input = Rc::new(RefCell::new(Some(input)));
        let s2 = s.clone();
        let inner = Next::new(move |ctx| {
            let (s, sink) = (s2.clone(), sink.clone());
            let input = input.borrow_mut().take().unwrap_or_else(Messages::empty);
            async move { s.call(ctx, input, sink).await }
        });
        chain_next(&op, &mws, inner).run(ctx).await
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Code;

    #[test]
    fn generate_yields_in_order_and_stops_at_error() {
        kinetio::block_on(async {
            let msgs = Messages::generate(async |y: Yielder<i32>| {
                for i in 0..3 {
                    y.send(i).await;
                }
                Ok(())
            });
            assert_eq!(msgs.collect().await.ok(), Some(vec![0, 1, 2]));

            let mut msgs = Messages::generate(async |y: Yielder<i32>| {
                y.send(1).await;
                Err(Error::new(Code::INVALID, "bad"))
            });
            assert_eq!(msgs.next().await.and_then(Result::ok), Some(1));
            assert!(matches!(msgs.next().await, Some(Err(_))));
            assert!(msgs.next().await.is_none());
        });
    }

    #[test]
    fn generate_can_await_between_items() {
        kinetio::block_on(async {
            let msgs = Messages::generate(async |y: Yielder<u8>| {
                for i in 0..2 {
                    kinetio::time::sleep(std::time::Duration::from_millis(1)).await;
                    y.send(i).await;
                }
                Ok(())
            });
            assert_eq!(msgs.map(|n| Ok(n * 2)).collect().await.ok(), Some(vec![0, 2]));
        });
    }

    #[test]
    fn wrapped_server_stream_sees_the_error() {
        kinetio::block_on(async {
            let seen = Rc::new(RefCell::new(None));
            let s2 = seen.clone();
            let mw = Middleware::new(async move |ctx: Ctx, _: Op, next: Next| {
                let r = next.run(ctx).await;
                *s2.borrow_mut() = Some(r.is_err());
                r
            });
            let s = ServerStream::new(|_, n: i32| {
                Messages::results(vec![Ok(n), Err(Error::new(Code::UNAVAILABLE, "x"))])
            });
            let s = wrap_server_stream(Op::new("s", "m"), s, &[mw]);
            let mut m = s.call(Ctx::background(), 7);
            assert_eq!(m.next().await.and_then(Result::ok), Some(7));
            assert!(matches!(m.next().await, Some(Err(e)) if e.code == Code::UNAVAILABLE));
            assert_eq!(*seen.borrow(), Some(true));
        });
    }

    #[test]
    fn wrapped_client_and_bidi() {
        kinetio::block_on(async {
            let mw = Middleware::new(async |ctx: Ctx, _: Op, next: Next| next.run(ctx).await);
            let sum = ClientStream::new(async |_: Ctx, m: Messages<i32>| Ok(m.collect().await?.iter().sum::<i32>()));
            let sum = wrap_client_stream(Op::new("s", "m"), sum, std::slice::from_ref(&mw));
            assert_eq!(sum.call(Ctx::background(), Messages::iter(vec![1, 2, 3])).await.ok(), Some(6));

            let got = Rc::new(RefCell::new(Vec::new()));
            let g = got.clone();
            let sink = Sink::new(async move |n: i32| {
                g.borrow_mut().push(n);
                Ok(())
            });
            let echo = BidiStream::new(async |_: Ctx, mut input: Messages<i32>, out: Sink<i32>| {
                while let Some(m) = input.next().await {
                    out.send(m? + 1).await?;
                }
                Ok(())
            });
            let echo = wrap_bidi_stream(Op::new("s", "m"), echo, &[mw]);
            echo.call(Ctx::background(), Messages::iter(vec![1, 2]), sink).await.ok();
            assert_eq!(*got.borrow(), [2, 3]);
        });
    }
}
