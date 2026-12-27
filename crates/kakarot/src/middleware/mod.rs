//! Endpoint middleware. Shared middleware ([`Middleware`]) works for every
//! endpoint and transport without seeing the request; [`validated`] and
//! the idempotency middleware are typed, checked at compile time.

mod idempotency;
mod resilience;

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

pub use idempotency::{
    idempotent, idempotent_for, IdempotencyStore, Keyed, MemoryIdempotencyStore, MAX_IDEMPOTENCY_KEY_LEN,
};
pub use resilience::{
    circuit_breaker, load_shed, rate_limit, rate_limited, retry, Breaker, BreakerPolicy, LoadShed, RateLimit,
    RetryPolicy,
};

use crate::ctx::Ctx;
use crate::endpoint::{chain, BoxFuture, Endpoint, Middleware, Next, Op, TypedMiddleware};
use crate::error::{Code, Error, Message, Result};
use crate::log::Logger;

struct CatchUnwind(BoxFuture<'static, Result<()>>);

impl Future for CatchUnwind {
    type Output = std::result::Result<Result<()>, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let fut = &mut self.0;
        match catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(r)) => Poll::Ready(Ok(r)),
            Err(panic) => {
                let text = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "panic".to_owned());
                Poll::Ready(Err(text))
            }
        }
    }
}

/// Turn a panic in an endpoint into a [`Code::INTERNAL`] error and log it.
#[must_use]
pub fn recover(log: Logger) -> Middleware {
    Middleware::new(async move |ctx: Ctx, op: Op, next: Next| match CatchUnwind(next.run(ctx)).await {
        Ok(r) => r,
        Err(panic) => {
            log.error("panic", &[("op", &op), ("panic", &panic)]);
            Err(Error::new(Code::INTERNAL, "internal error").with_cause(Message(format!("panic: {panic}"))))
        }
    })
}

/// Log each call with its duration and, on failure, its error code.
#[must_use]
pub fn logging(log: Logger) -> Middleware {
    Middleware::new(async move |ctx: Ctx, op: Op, next: Next| {
        let start = Instant::now();
        let r = next.run(ctx).await;
        let took = format!("{:?}", start.elapsed());
        match &r {
            Ok(()) => log.info("call", &[("op", &op), ("transport", &op.transport), ("took", &took)]),
            Err(e) => log.warn(
                "call failed",
                &[("op", &op), ("transport", &op.transport), ("took", &took), ("code", &e.code), ("err", e)],
            ),
        }
        r
    })
}

/// Bound each call. A call that runs past `d` fails with [`Code::TIMEOUT`];
/// the call's context carries the deadline, so work below can stop early.
#[must_use]
pub fn timeout(d: Duration) -> Middleware {
    Middleware::new(async move |ctx: Ctx, op: Op, next: Next| {
        match kinetio::time::timeout(d, next.run(ctx.with_timeout(d))).await {
            Ok(Err(e)) if e.code == Code::TIMEOUT => Err(Error::new(Code::TIMEOUT, format!("{op} timed out")).with_cause(e)),
            Ok(r) => r,
            Err(_) => Err(Error::new(Code::TIMEOUT, format!("{op} timed out"))),
        }
    })
}

/// The recommended shared stack: recover, logging, timeout.
#[must_use]
pub fn default(log: Logger, d: Duration) -> Middleware {
    chain(&[recover(log.clone()), logging(log), timeout(d)])
}

/// Implemented by request types that check themselves. Return
/// [`Code::INVALID`] with per-field problems.
pub trait Validate {
    /// Check the value.
    ///
    /// # Errors
    /// What is wrong with it.
    fn validate(&self) -> Result<()>;
}

/// Wrap an endpoint so its request is validated first.
pub fn validated<Req: Validate + 'static, Resp: 'static>(next: Endpoint<Req, Resp>) -> Endpoint<Req, Resp> {
    Endpoint::new(async move |ctx: Ctx, req: Req| {
        if let Err(mut e) = req.validate() {
            if e.code == Code::INTERNAL {
                e = Error::new(Code::INVALID, e.message.clone()).with_cause(e);
            }
            return Err(e);
        }
        next.call(ctx, req).await
    })
}

/// [`validated`] as typed middleware, for [`decorate`](crate::decorate).
#[must_use]
pub fn validate<Req: Validate + 'static, Resp: 'static>() -> TypedMiddleware<Req, Resp> {
    TypedMiddleware::new(|_op, next| validated(next))
}

#[doc(hidden)]
pub mod probe {
    //! Lets generated code validate a request when its type implements
    //! [`Validate`](super::Validate), and pass it through otherwise.
    use std::marker::PhantomData;

    use super::{validated, Validate};
    use crate::endpoint::Endpoint;

    pub struct Probe<Req, Resp>(PhantomData<(Req, Resp)>);

    impl<Req, Resp> Probe<Req, Resp> {
        #[must_use]
        pub fn new() -> Self {
            Probe(PhantomData)
        }
    }

    impl<Req, Resp> Default for Probe<Req, Resp> {
        fn default() -> Self {
            Probe::new()
        }
    }

    pub trait Validating<Req, Resp> {
        fn wrap(&self, e: Endpoint<Req, Resp>) -> Endpoint<Req, Resp>;
    }

    impl<Req: Validate + 'static, Resp: 'static> Validating<Req, Resp> for Probe<Req, Resp> {
        fn wrap(&self, e: Endpoint<Req, Resp>) -> Endpoint<Req, Resp> {
            validated(e)
        }
    }

    pub trait PassThrough<Req, Resp> {
        fn wrap(&self, e: Endpoint<Req, Resp>) -> Endpoint<Req, Resp>;
    }

    impl<Req, Resp> PassThrough<Req, Resp> for &Probe<Req, Resp> {
        fn wrap(&self, e: Endpoint<Req, Resp>) -> Endpoint<Req, Resp> {
            e
        }
    }
}

/// Keep `Rc` in scope for submodules.
#[allow(dead_code)]
type Shared<T> = Rc<T>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::wrap;
    use crate::log::Memory;

    #[derive(Clone)]
    struct Title(String);

    impl Validate for Title {
        fn validate(&self) -> Result<()> {
            if self.0.is_empty() {
                return Err(Error::invalid("bad request", [("title", "required")]));
            }
            Ok(())
        }
    }

    #[test]
    fn recover_turns_panics_into_internal_errors() {
        kinetio::block_on(async {
            let log = Memory::new();
            let ep = Endpoint::new(async |_: Ctx, n: i32| -> Result<i32> {
                if n == 0 {
                    panic!("boom");
                }
                Ok(n)
            });
            let ep = wrap(Op::new("s", "m"), ep, &[recover(log.logger())]);
            let e = ep.call(Ctx::background(), 0).await.err();
            assert_eq!(e.as_ref().map(|e| e.code), Some(Code::INTERNAL));
            assert_eq!(e.map(|e| e.message), Some("internal error".to_owned()));
            assert!(log.lines()[0].contains("boom"));
            assert_eq!(ep.call(Ctx::background(), 2).await.ok(), Some(2));
        });
    }

    #[test]
    fn timeout_and_logging() {
        kinetio::block_on(async {
            let log = Memory::new();
            let slow = Endpoint::new(async |_: Ctx, _: ()| {
                kinetio::time::sleep(Duration::from_secs(5)).await;
                Ok(())
            });
            let ep = wrap(Op::new("s", "slow"), slow, &[default(log.logger(), Duration::from_millis(10))]);
            let e = ep.call(Ctx::background(), ()).await.err();
            assert_eq!(e.map(|e| e.code), Some(Code::TIMEOUT));
            assert!(log.lines()[0].contains("call failed"));
            assert!(log.lines()[0].contains("code=timeout"));
        });
    }

    #[test]
    fn validated_and_probe() {
        kinetio::block_on(async {
            use probe::{PassThrough as _, Probe, Validating as _};
            let ep = Endpoint::new(async |_: Ctx, t: Title| Ok(t.0));
            let checked = (&Probe::<Title, String>::new()).wrap(ep);
            let e = checked.call(Ctx::background(), Title(String::new())).await.err();
            assert!(e.is_some_and(|e| e.fields.contains_key("title")));
            let plain = Endpoint::new(async |_: Ctx, n: i32| Ok(n));
            let same = (&Probe::<i32, i32>::new()).wrap(plain);
            assert_eq!(same.call(Ctx::background(), 3).await.ok(), Some(3));
        });
    }
}
