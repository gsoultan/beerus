use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::ctx::Ctx;
use crate::encoding::{hex, sha256};
use crate::endpoint::{Endpoint, Op, TypedMiddleware};
use crate::error::{Code, Error, Result};

/// Implemented by requests that carry an idempotency key, usually a field
/// read from the `Idempotency-Key` header.
pub trait Keyed {
    /// The key; empty when the caller sent none. It may combine fields,
    /// such as the customer and the client's key, to scope it.
    fn idempotency_key(&self) -> std::borrow::Cow<'_, str>;
}

/// Remembers responses by key. It is typed by the response, so a stored
/// value can never come back as the wrong type.
pub trait IdempotencyStore<Resp> {
    /// Claim `key`. A response already stored comes back as `Some`; a key
    /// another call holds fails with [`Code::CONFLICT`].
    fn begin(&self, ctx: &Ctx, key: &str) -> impl Future<Output = Result<Option<Resp>>>;
    /// Store the response for `key`, or release the key when the call
    /// failed so the client can retry.
    fn finish(&self, ctx: &Ctx, key: &str, result: std::result::Result<&Resp, &Error>) -> impl Future<Output = Result<()>>;
}

/// The longest idempotency key accepted from a client.
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;

type Caller = Rc<dyn Fn(&Ctx) -> String>;

/// Replay the stored response for a repeated key instead of running the
/// operation again. Requests with an empty key run normally.
///
/// Keys are scoped to the operation. They are not scoped to the caller:
/// when responses are private, use [`idempotent_for`].
pub fn idempotent<Req, Resp, S>(store: Rc<S>) -> TypedMiddleware<Req, Resp>
where
    Req: Keyed + 'static,
    Resp: 'static,
    S: IdempotencyStore<Resp> + 'static,
{
    build(store, None)
}

/// [`idempotent`] with keys also scoped to the caller, usually the
/// authenticated principal, so one caller can never replay another's
/// response. Put it inside the middleware that authenticates.
pub fn idempotent_for<Req, Resp, S>(store: Rc<S>, caller: impl Fn(&Ctx) -> String + 'static) -> TypedMiddleware<Req, Resp>
where
    Req: Keyed + 'static,
    Resp: 'static,
    S: IdempotencyStore<Resp> + 'static,
{
    build(store, Some(Rc::new(caller)))
}

fn printable(s: &str) -> bool {
    s.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

fn build<Req, Resp, S>(store: Rc<S>, caller: Option<Caller>) -> TypedMiddleware<Req, Resp>
where
    Req: Keyed + 'static,
    Resp: 'static,
    S: IdempotencyStore<Resp> + 'static,
{
    TypedMiddleware::new(move |op: Op, next: Endpoint<Req, Resp>| {
        let scope = format!("{}.{}/", op.service, op.method);
        let (store, caller) = (store.clone(), caller.clone());
        Endpoint::new(async move |ctx: Ctx, req: Req| {
            let raw = req.idempotency_key().into_owned();
            let raw = raw.as_str();
            if raw.is_empty() {
                return next.call(ctx, req).await;
            }
            if raw.len() > MAX_IDEMPOTENCY_KEY_LEN || !printable(raw) {
                return Err(Error::invalid(
                    "idempotency key must be at most 255 printable ASCII characters",
                    Vec::<(String, String)>::new(),
                ));
            }
            let key = match &caller {
                // The identity is hashed: it may hold any characters and
                // must not be able to imitate another scope.
                Some(caller) => {
                    let sum = sha256(caller(&ctx).as_bytes());
                    format!("{scope}{}/{raw}", hex(&sum[..16]))
                }
                None => format!("{scope}{raw}"),
            };
            if let Some(prev) = store.begin(&ctx, &key).await? {
                return Ok(prev);
            }
            let r = next.call(ctx.clone(), req).await;
            let finished = store.finish(&ctx, &key, r.as_ref()).await;
            match (r, finished) {
                (Ok(resp), Ok(())) => Ok(resp),
                (Ok(_), Err(e)) | (Err(e), _) => Err(e),
            }
        })
    })
}

struct Entry<Resp> {
    resp: Option<Resp>,
    expires: Instant,
}

struct Inner<Resp> {
    entries: HashMap<String, Entry<Resp>>,
    next_sweep: Instant,
}

/// Keeps responses in process memory for `ttl`, shared by every core that
/// holds a clone. Use a shared store such as `kakarot-data`'s when running
/// more than one process.
pub struct MemoryIdempotencyStore<Resp> {
    ttl: Duration,
    max_entries: usize,
    inner: Arc<Mutex<Inner<Resp>>>,
}

impl<Resp> Clone for MemoryIdempotencyStore<Resp> {
    fn clone(&self) -> Self {
        MemoryIdempotencyStore { ttl: self.ttl, max_entries: self.max_entries, inner: self.inner.clone() }
    }
}

impl<Resp> fmt::Debug for MemoryIdempotencyStore<Resp> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryIdempotencyStore")
            .field("ttl", &self.ttl)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl<Resp> Default for MemoryIdempotencyStore<Resp> {
    fn default() -> Self {
        MemoryIdempotencyStore::new(Duration::from_secs(24 * 3600), 100_000)
    }
}

impl<Resp> MemoryIdempotencyStore<Resp> {
    /// Keep responses for `ttl`, and at most `max_entries` keys, since keys
    /// come from clients. When full, new keys fail with
    /// [`Code::UNAVAILABLE`].
    #[must_use]
    pub fn new(ttl: Duration, max_entries: usize) -> Self {
        MemoryIdempotencyStore {
            ttl,
            max_entries: max_entries.max(1),
            inner: Arc::new(Mutex::new(Inner { entries: HashMap::new(), next_sweep: Instant::now() })),
        }
    }
}

impl<Resp: Clone> IdempotencyStore<Resp> for MemoryIdempotencyStore<Resp> {
    async fn begin(&self, _ctx: &Ctx, key: &str) -> Result<Option<Resp>> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if let Some(e) = inner.entries.get(key).filter(|e| now < e.expires) {
            return match &e.resp {
                None => Err(Error::conflict("request with this idempotency key is in progress")),
                Some(r) => Ok(Some(r.clone())),
            };
        }
        if now >= inner.next_sweep || inner.entries.len() >= self.max_entries {
            inner.entries.retain(|_, e| now < e.expires);
            inner.next_sweep = now + Duration::from_secs(60);
        }
        if !inner.entries.contains_key(key) && inner.entries.len() >= self.max_entries {
            return Err(Error::new(Code::UNAVAILABLE, "idempotency store is full"));
        }
        inner.entries.insert(key.to_owned(), Entry { resp: None, expires: now + Duration::from_secs(60) });
        Ok(None)
    }

    async fn finish(&self, _ctx: &Ctx, key: &str, result: std::result::Result<&Resp, &Error>) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match result {
            Err(_) => {
                inner.entries.remove(key);
            }
            Ok(resp) => {
                inner.entries.insert(key.to_owned(), Entry { resp: Some(resp.clone()), expires: Instant::now() + self.ttl });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::decorate;
    use std::cell::Cell;

    #[derive(Clone)]
    struct Place {
        key: String,
        n: i32,
    }

    impl Keyed for Place {
        fn idempotency_key(&self) -> std::borrow::Cow<'_, str> {
            self.key.as_str().into()
        }
    }

    #[test]
    fn replays_by_key_and_scopes_by_caller() {
        kinetio::block_on(async {
            let calls = Rc::new(Cell::new(0));
            let c = calls.clone();
            let ep = Endpoint::new(async move |_: Ctx, p: Place| {
                c.set(c.get() + 1);
                Ok(p.n * 10)
            });
            let store = Rc::new(MemoryIdempotencyStore::<i32>::default());
            let op = Op::new("order", "Place");
            let ep2 = decorate(&op, ep.clone(), &[idempotent(store.clone())]);
            let place = |key: &str, n| Place { key: key.into(), n };
            assert_eq!(ep2.call(Ctx::background(), place("k1", 1)).await.ok(), Some(10));
            assert_eq!(ep2.call(Ctx::background(), place("k1", 2)).await.ok(), Some(10));
            assert_eq!(calls.get(), 1);
            assert_eq!(ep2.call(Ctx::background(), place("", 3)).await.ok(), Some(30));
            let bad = ep2.call(Ctx::background(), place("has space", 1)).await.err();
            assert_eq!(bad.map(|e| e.code), Some(Code::INVALID));

            let per_user = decorate(
                &op,
                ep,
                &[idempotent_for(store, |ctx: &Ctx| ctx.value::<String>().cloned().unwrap_or_default())],
            );
            let alice = Ctx::background().with_value("alice".to_owned());
            let bob = Ctx::background().with_value("bob".to_owned());
            assert_eq!(per_user.call(alice.clone(), place("k2", 1)).await.ok(), Some(10));
            assert_eq!(per_user.call(bob, place("k2", 2)).await.ok(), Some(20));
            assert_eq!(per_user.call(alice, place("k2", 3)).await.ok(), Some(10));
        });
    }

    #[test]
    fn failed_calls_release_the_key_and_in_progress_conflicts() {
        kinetio::block_on(async {
            let store = MemoryIdempotencyStore::<i32>::new(Duration::from_secs(60), 1);
            let ctx = Ctx::background();
            assert!(matches!(store.begin(&ctx, "a").await, Ok(None)));
            assert_eq!(store.begin(&ctx, "a").await.err().map(|e| e.code), Some(Code::CONFLICT));
            assert_eq!(store.begin(&ctx, "b").await.err().map(|e| e.code), Some(Code::UNAVAILABLE));
            store.finish(&ctx, "a", Err(&Error::internal_msg("x"))).await.ok();
            assert!(matches!(store.begin(&ctx, "a").await, Ok(None)));
            store.finish(&ctx, "a", Ok(&5)).await.ok();
            assert!(matches!(store.begin(&ctx, "a").await, Ok(Some(5))));
        });
    }
}
