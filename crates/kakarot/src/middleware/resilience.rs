use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::ctx::Ctx;
use crate::encoding::random_u64;
use crate::endpoint::{Middleware, Next, Op};
use crate::error::{Code, Error};

type Predicate = Arc<dyn Fn(&Error) -> bool + Send + Sync>;

/// Configures [`retry`].
#[derive(Clone)]
pub struct RetryPolicy {
    /// Total tries, including the first; default 3.
    pub attempts: u32,
    /// The first backoff; doubles each try, with full jitter; default 50 ms.
    pub base_delay: Duration,
    /// The longest one backoff may be; default 2 s.
    pub max_delay: Duration,
    /// Which errors to retry; default unavailable, timeout and conflict.
    pub retryable: Option<Predicate>,
}

impl fmt::Debug for RetryPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryPolicy")
            .field("attempts", &self.attempts)
            .field("base_delay", &self.base_delay)
            .field("max_delay", &self.max_delay)
            .finish_non_exhaustive()
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            attempts: 3,
            base_delay: Duration::from_millis(50),
            max_delay: Duration::from_secs(2),
            retryable: None,
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Run a failed call again with exponential backoff and full jitter. Only
/// put it on idempotent operations, or behind
/// [`idempotent`](super::idempotent).
#[must_use]
pub fn retry(mut p: RetryPolicy) -> Middleware {
    if p.attempts == 0 {
        p.attempts = 3;
    }
    if p.base_delay.is_zero() {
        p.base_delay = Duration::from_millis(50);
    }
    if p.max_delay.is_zero() {
        p.max_delay = Duration::from_secs(2);
    }
    Middleware::new(async move |ctx: Ctx, _op: Op, next: Next| {
        let mut delay = p.base_delay;
        let mut attempt = 1;
        loop {
            let r = next.run(ctx.clone()).await;
            let Err(e) = &r else { return r };
            let retryable = match &p.retryable {
                Some(f) => f(e),
                None => e.code.is_transient(),
            };
            if attempt >= p.attempts || !retryable {
                return r;
            }
            let nanos = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
            let sleep = Duration::from_nanos(random_u64() % nanos.saturating_add(1));
            if ctx.sleep(sleep).await.is_err() {
                return r;
            }
            delay = (delay * 2).min(p.max_delay);
            attempt += 1;
        }
    })
}

/// Configures [`circuit_breaker`].
#[derive(Clone)]
pub struct BreakerPolicy {
    /// Consecutive failures that open the breaker; default 5.
    pub failures: u32,
    /// How long it stays open before one probe; default 10 s.
    pub open_for: Duration,
    /// Which errors count; default internal, unavailable and timeout.
    pub counts: Option<Predicate>,
}

impl fmt::Debug for BreakerPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BreakerPolicy")
            .field("failures", &self.failures)
            .field("open_for", &self.open_for)
            .finish_non_exhaustive()
    }
}

impl Default for BreakerPolicy {
    fn default() -> Self {
        BreakerPolicy {
            failures: 5,
            open_for: Duration::from_secs(10),
            counts: None,
        }
    }
}

#[derive(Default)]
struct BreakerState {
    failures: u32,
    open_until: Option<Instant>,
    probing: bool,
}

type OpKey = (String, String, &'static str);

fn key(op: &Op) -> OpKey {
    (op.service.to_string(), op.method.to_string(), op.transport)
}

/// A circuit breaker shared by every core that uses its
/// [`Breaker::middleware`]. State is kept per operation.
#[derive(Clone)]
pub struct Breaker {
    policy: BreakerPolicy,
    states: Arc<Mutex<HashMap<OpKey, BreakerState>>>,
}

impl fmt::Debug for Breaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Breaker").field("policy", &self.policy).finish_non_exhaustive()
    }
}

impl Breaker {
    /// A breaker with `policy`; zero values take their defaults.
    #[must_use]
    pub fn new(mut policy: BreakerPolicy) -> Breaker {
        if policy.failures == 0 {
            policy.failures = 5;
        }
        if policy.open_for.is_zero() {
            policy.open_for = Duration::from_secs(10);
        }
        Breaker { policy, states: Arc::default() }
    }

    /// The middleware for the current core.
    #[must_use]
    pub fn middleware(&self) -> Middleware {
        let b = self.clone();
        Middleware::new(async move |ctx: Ctx, op: Op, next: Next| {
            let k = key(&op);
            let probe = {
                let mut states = lock(&b.states);
                let st = states.entry(k.clone()).or_default();
                let now = Instant::now();
                if st.open_until.is_some_and(|t| t > now) || st.probing {
                    return Err(Error::new(Code::UNAVAILABLE, format!("{op} is temporarily unavailable")));
                }
                let probe = st.open_until.is_some();
                st.probing = probe;
                probe
            };
            let r = next.run(ctx).await;
            let mut states = lock(&b.states);
            let st = states.entry(k).or_default();
            st.probing = false;
            let counted = match (&r, &b.policy.counts) {
                (Err(e), Some(f)) => f(e),
                (Err(e), None) => matches!(e.code, Code::INTERNAL | Code::UNAVAILABLE | Code::TIMEOUT),
                (Ok(()), _) => false,
            };
            if counted {
                st.failures += 1;
                if probe || st.failures >= b.policy.failures {
                    st.open_until = Some(Instant::now() + b.policy.open_for);
                }
            } else {
                st.failures = 0;
                st.open_until = None;
            }
            r
        })
    }
}

/// Fail fast with [`Code::UNAVAILABLE`] after repeated failures, then let
/// one probe through after `open_for`. For one breaker across cores, make
/// a [`Breaker`] once and call its `middleware` on each.
#[must_use]
pub fn circuit_breaker(policy: BreakerPolicy) -> Middleware {
    Breaker::new(policy).middleware()
}

/// The code [`rate_limit`] fails with; HTTP maps it to 429.
#[must_use]
pub fn rate_limited() -> Code {
    Code::new("rate_limited")
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

/// A token bucket per operation, shared by every core that uses its
/// [`RateLimit::middleware`].
#[derive(Clone)]
pub struct RateLimit {
    rate: f64,
    burst: f64,
    buckets: Arc<Mutex<HashMap<OpKey, Bucket>>>,
}

impl fmt::Debug for RateLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RateLimit").field("rate", &self.rate).field("burst", &self.burst).finish_non_exhaustive()
    }
}

impl RateLimit {
    /// `rate` calls a second per operation, in bursts of up to `burst`.
    #[must_use]
    pub fn new(rate: f64, burst: u32) -> RateLimit {
        RateLimit { rate, burst: f64::from(burst), buckets: Arc::default() }
    }

    /// The middleware for the current core.
    #[must_use]
    pub fn middleware(&self) -> Middleware {
        let rl = self.clone();
        let code = rate_limited();
        Middleware::new(async move |ctx: Ctx, op: Op, next: Next| {
            let ok = {
                let mut buckets = lock(&rl.buckets);
                let now = Instant::now();
                let b = buckets.entry(key(&op)).or_insert(Bucket { tokens: rl.burst, last: now });
                b.tokens = (b.tokens + now.duration_since(b.last).as_secs_f64() * rl.rate).min(rl.burst);
                b.last = now;
                let ok = b.tokens >= 1.0;
                if ok {
                    b.tokens -= 1.0;
                }
                ok
            };
            if !ok {
                return Err(Error::new(code, format!("{op} rate limit exceeded")));
            }
            next.run(ctx).await
        })
    }
}

/// Allow `rate` calls a second per operation with bursts up to `burst`.
/// Excess calls fail with [`rate_limited`]. The limit is per operation,
/// not per client.
#[must_use]
pub fn rate_limit(rate: f64, burst: u32) -> Middleware {
    RateLimit::new(rate, burst).middleware()
}

/// Bounds the calls running at once across every operation and core that
/// share it.
#[derive(Clone, Debug)]
pub struct LoadShed {
    max: usize,
    in_flight: Arc<AtomicUsize>,
}

struct Slot(Arc<AtomicUsize>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl LoadShed {
    /// At most `max` calls at once.
    #[must_use]
    pub fn new(max: usize) -> LoadShed {
        LoadShed { max: max.max(1), in_flight: Arc::default() }
    }

    /// The middleware for the current core.
    #[must_use]
    pub fn middleware(&self) -> Middleware {
        let ls = self.clone();
        Middleware::new(async move |ctx: Ctx, _op: Op, next: Next| {
            if ls.in_flight.fetch_add(1, Ordering::AcqRel) >= ls.max {
                ls.in_flight.fetch_sub(1, Ordering::AcqRel);
                return Err(Error::new(Code::UNAVAILABLE, "server is overloaded, retry later"));
            }
            let _slot = Slot(ls.in_flight.clone());
            next.run(ctx).await
        })
    }
}

/// Refuse a call at once with [`Code::UNAVAILABLE`] when `max` are already
/// running, so an overloaded process keeps answering quickly. Put it
/// outermost, before timeout and retry.
#[must_use]
pub fn load_shed(max: usize) -> Middleware {
    LoadShed::new(max).middleware()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::{wrap, Endpoint};
    use std::cell::Cell;
    use std::rc::Rc;

    fn flaky(fail_first: u32, code: Code) -> (Endpoint<(), ()>, Rc<Cell<u32>>) {
        let n = Rc::new(Cell::new(0));
        let c = n.clone();
        let ep = Endpoint::new(async move |_: Ctx, _: ()| {
            c.set(c.get() + 1);
            if c.get() <= fail_first {
                Err(Error::new(code, "x"))
            } else {
                Ok(())
            }
        });
        (ep, n)
    }

    #[test]
    fn retry_stops_at_attempts_and_skips_permanent_errors() {
        kinetio::block_on(async {
            let p = RetryPolicy { base_delay: Duration::from_millis(1), ..RetryPolicy::default() };
            let (ep, n) = flaky(2, Code::UNAVAILABLE);
            let ep = wrap(Op::new("s", "m"), ep, &[retry(p.clone())]);
            assert!(ep.call(Ctx::background(), ()).await.is_ok());
            assert_eq!(n.get(), 3);
            let (ep, n) = flaky(9, Code::UNAVAILABLE);
            let ep = wrap(Op::new("s", "m"), ep, &[retry(p.clone())]);
            assert!(ep.call(Ctx::background(), ()).await.is_err());
            assert_eq!(n.get(), 3);
            let (ep, n) = flaky(9, Code::INVALID);
            let ep = wrap(Op::new("s", "m"), ep, &[retry(p)]);
            assert!(ep.call(Ctx::background(), ()).await.is_err());
            assert_eq!(n.get(), 1);
        });
    }

    #[test]
    fn breaker_opens_then_probes() {
        kinetio::block_on(async {
            let b = Breaker::new(BreakerPolicy { failures: 2, open_for: Duration::from_millis(20), counts: None });
            let (ep, n) = flaky(3, Code::UNAVAILABLE);
            let ep = wrap(Op::new("s", "m"), ep, &[b.middleware()]);
            for _ in 0..2 {
                assert!(ep.call(Ctx::background(), ()).await.is_err());
            }
            let e = ep.call(Ctx::background(), ()).await.err();
            assert_eq!(n.get(), 2, "open breaker must not call through");
            assert!(e.is_some_and(|e| e.message.contains("temporarily unavailable")));
            kinetio::time::sleep(Duration::from_millis(30)).await;
            assert!(ep.call(Ctx::background(), ()).await.is_err()); // probe fails: open again
            assert_eq!(n.get(), 3);
            assert!(ep.call(Ctx::background(), ()).await.is_err());
            assert_eq!(n.get(), 3);
            kinetio::time::sleep(Duration::from_millis(30)).await;
            assert!(ep.call(Ctx::background(), ()).await.is_ok()); // probe succeeds: closed
            assert!(ep.call(Ctx::background(), ()).await.is_ok());
        });
    }

    #[test]
    fn rate_limit_and_load_shed() {
        kinetio::block_on(async {
            let ep = wrap(Op::new("s", "m"), Endpoint::new(async |_: Ctx, _: ()| Ok(())), &[rate_limit(0.0001, 2)]);
            assert!(ep.call(Ctx::background(), ()).await.is_ok());
            assert!(ep.call(Ctx::background(), ()).await.is_ok());
            let e = ep.call(Ctx::background(), ()).await.err();
            assert_eq!(e.map(|e| e.code), Some(rate_limited()));

            let ls = LoadShed::new(1);
            let slow = Endpoint::new(async |_: Ctx, _: ()| {
                kinetio::time::sleep(Duration::from_millis(20)).await;
                Ok(())
            });
            let ep = wrap(Op::new("s", "m"), slow, &[ls.middleware()]);
            let e2 = ep.clone();
            let first = kinetio::spawn(async move { e2.call(Ctx::background(), ()).await });
            kinetio::time::sleep(Duration::from_millis(5)).await;
            let e = ep.call(Ctx::background(), ()).await.err();
            assert_eq!(e.map(|e| e.code), Some(Code::UNAVAILABLE));
            assert!(matches!(first.await, Ok(Ok(()))));
            assert!(ep.call(Ctx::background(), ()).await.is_ok());
        });
    }
}
