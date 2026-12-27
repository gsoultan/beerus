//! The test kit: small helpers for testing each layer of a kakarot
//! service. Tests run inside `kinetio::block_on`.
//!
//! | helper | for |
//! | :--- | :--- |
//! | [`Tx`] | a [`TxManager`] for usecase tests, with commit and rollback hooks |
//! | [`TestServer`] | HTTP requests against a router, decoded and typed |
//! | [`want_code`], [`want_field`] | asserting on errors |
//! | [`eventually`] | waiting for something asynchronous |
//! | [`Serving`] | running servers (consumer, relay, job) for a test |
//! | [`publish`] | a typed message to an in-process broker |
//! | [`Clock`] | a clock the test moves by hand |

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime};

use kinetio_http::client::Client;
use kinetio_http::json::{self, FromJson, Parser, ToJson};
use kinetio_http::Method;

use crate::app::Server;
use crate::ctx::Ctx;
use crate::endpoint::{BoxFuture, TxManager};
use crate::error::{Code, Error, Result};
use crate::httpx::{ErrorBody, Router};
use crate::queue::{Memory, Publisher, Topic};

type Hook = Option<Box<dyn Fn()>>;

/// A [`TxManager`] for usecase tests. It runs the function directly,
/// counts what happened, and can simulate a failed commit. A nested call
/// joins the outer transaction.
#[derive(Default)]
pub struct Tx {
    /// Returned after the function succeeds, as a database that fails at
    /// `COMMIT` would; `on_rollback` runs.
    pub fail_commit: Option<Error>,
    /// Lets a fake repository snapshot its state.
    pub on_begin: Hook,
    /// Runs after a commit.
    pub on_commit: Hook,
    /// Lets a fake repository restore its state.
    pub on_rollback: Hook,
    commits: Cell<usize>,
    rollbacks: Cell<usize>,
    depth: Cell<usize>,
}

impl fmt::Debug for Tx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tx").field("commits", &self.commits.get()).field("rollbacks", &self.rollbacks.get()).finish()
    }
}

impl Tx {
    /// A transaction manager that always commits.
    #[must_use]
    pub fn new() -> Tx {
        Tx::default()
    }

    /// How many transactions committed.
    #[must_use]
    pub fn commits(&self) -> usize {
        self.commits.get()
    }

    /// How many transactions rolled back.
    #[must_use]
    pub fn rollbacks(&self) -> usize {
        self.rollbacks.get()
    }
}

struct Depth<'a>(&'a Cell<usize>);

impl Drop for Depth<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

impl TxManager for Tx {
    fn within<'a>(&'a self, ctx: Ctx, f: Box<dyn FnOnce(Ctx) -> BoxFuture<'a, Result<()>> + 'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let outer = self.depth.get() == 0;
            self.depth.set(self.depth.get() + 1);
            let _depth = Depth(&self.depth);
            if !outer {
                return f(ctx).await;
            }
            if let Some(h) = &self.on_begin {
                h();
            }
            let mut result = f(ctx).await;
            if result.is_ok() {
                if let Some(e) = &self.fail_commit {
                    result = Err(e.clone());
                }
            }
            if result.is_ok() {
                self.commits.set(self.commits.get() + 1);
                if let Some(h) = &self.on_commit {
                    h();
                }
            } else {
                self.rollbacks.set(self.rollbacks.get() + 1);
                if let Some(h) = &self.on_rollback {
                    h();
                }
            }
            result
        })
    }
}

/// The body type for [`TestServer::send`] when the body does not matter;
/// it is left undecoded in [`TestResponse::raw`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ignore;

impl FromJson for Ignore {
    fn from_json(p: &mut Parser<'_>) -> std::result::Result<Ignore, json::Error> {
        p.skip_value()?;
        Ok(Ignore)
    }
}

/// The answer to [`TestServer::send`].
#[derive(Clone, Debug)]
pub struct TestResponse<T> {
    /// The status code.
    pub status: u16,
    /// The headers, lower-case names.
    pub headers: Vec<(String, String)>,
    /// The decoded body, when the status is below 400 and there is one.
    pub body: Option<T>,
    /// The body as sent.
    pub raw: Vec<u8>,
    /// The decoded error body when the status is 400 or above.
    pub error: ErrorBody,
}

impl<T> TestResponse<T> {
    /// The header `name`.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    /// The decoded body; panics, naming the status, when there is none.
    #[must_use]
    pub fn body(&self) -> &T {
        match &self.body {
            Some(b) => b,
            None => panic!("no body: status {} {}", self.status, String::from_utf8_lossy(&self.raw)),
        }
    }
}

/// A body for [`TestServer::send`].
#[derive(Clone, Debug, Default)]
pub enum Body {
    /// No body.
    #[default]
    None,
    /// Bytes sent as is.
    Raw(Vec<u8>),
}

impl Body {
    /// `value` as JSON.
    #[must_use]
    pub fn json<T: ToJson + ?Sized>(value: &T) -> Body {
        Body::Raw(json::to_vec(value))
    }
}

impl From<&str> for Body {
    fn from(s: &str) -> Body {
        Body::Raw(s.as_bytes().to_vec())
    }
}

impl From<Vec<u8>> for Body {
    fn from(b: Vec<u8>) -> Body {
        Body::Raw(b)
    }
}

/// A router served on a loopback port for the length of a test, with a
/// client that decodes answers.
///
/// ```ignore
/// let srv = TestServer::start(router).await;
/// let res = srv.send::<Order>("POST", "/orders", Body::json(&place), &[("Idempotency-Key", "cart-1")]).await;
/// assert_eq!(res.status, 201);
/// srv.stop().await;
/// ```
pub struct TestServer {
    base: String,
    client: Client,
    server: Rc<crate::httpx::Server>,
    task: RefCell<Option<kinetio::JoinHandle<Result<()>>>>,
}

impl fmt::Debug for TestServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestServer").field("base", &self.base).finish_non_exhaustive()
    }
}

impl TestServer {
    /// Serve `router` on `127.0.0.1` at a free port.
    ///
    /// # Panics
    /// When no loopback port can be bound.
    pub async fn start(router: Router) -> TestServer {
        let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
        let server = Rc::new(crate::httpx::Server::on(listener, router));
        let base = format!("http://{}", server.local_addr());
        let s = server.clone();
        let task = kinetio::spawn(async move { s.serve(Ctx::background()).await });
        TestServer { base, client: Client::new(), server, task: RefCell::new(Some(task)) }
    }

    /// The server's URL, such as `http://127.0.0.1:43123`.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.base
    }

    /// Send one request and decode the answer as `T`; `headers` are name,
    /// value pairs.
    ///
    /// # Panics
    /// When the request fails, the method is unknown, or a success body is
    /// not a `T`.
    pub async fn send<T: FromJson + 'static>(&self, method: &str, target: &str, body: impl Into<Body>, headers: &[(&str, &str)]) -> TestResponse<T> {
        let m = Method::from_bytes(method.as_bytes()).unwrap_or_else(|| panic!("unknown method {method}"));
        let mut req = self.client.request(m, &format!("{}{target}", self.base));
        if let Body::Raw(b) = body.into() {
            req = req.header("content-type", "application/json").body(b);
        }
        for (n, v) in headers {
            req = req.header(n, v);
        }
        let r = req.send().await.unwrap_or_else(|e| panic!("{method} {target}: {e:?}"));
        let status = r.status().as_u16();
        let headers = r.headers().iter().map(|(n, v)| (n.to_ascii_lowercase(), v.to_owned())).collect();
        let raw = r.into_body();
        let mut res = TestResponse { status, headers, body: None, raw, error: ErrorBody::default() };
        if res.raw.is_empty() {
            return res;
        }
        if status >= 400 {
            // A custom error encoder may use another shape: see `raw`.
            res.error = json::from_slice(&res.raw).unwrap_or_default();
            return res;
        }
        if std::any::TypeId::of::<T>() == std::any::TypeId::of::<Ignore>() {
            // Not decoded at all, so a stream (NDJSON, SSE) is fine too.
            return res;
        }
        match json::from_slice(&res.raw) {
            Ok(b) => res.body = Some(b),
            Err(e) => panic!(
                "{method} {target} answered {status} with a body that is not a {}: {e}\n{}",
                std::any::type_name::<T>(),
                String::from_utf8_lossy(&res.raw)
            ),
        }
        res
    }

    /// Stop the server and wait for it.
    ///
    /// # Panics
    /// When the server failed.
    pub async fn stop(&self) {
        let _ = self.server.shutdown(Ctx::background().with_timeout(Duration::from_secs(10))).await;
        let task = self.task.borrow_mut().take();
        if let Some(task) = task {
            task.await.expect("server task").expect("server");
        }
    }
}

/// Fail unless `result` is an error with `code`.
///
/// # Panics
/// When it is not.
#[track_caller]
pub fn want_code<T: fmt::Debug>(result: &Result<T>, code: Code) {
    match result {
        Ok(v) => panic!("want error {code}, got Ok({v:?})"),
        Err(e) if e.code != code => panic!("want error {code}, got {}: {e}", e.code),
        Err(_) => {}
    }
}

/// Fail unless `result` is an error reporting a problem with `field`.
///
/// # Panics
/// When it is not.
#[track_caller]
pub fn want_field<T: fmt::Debug>(result: &Result<T>, field: &str) {
    match result {
        Ok(v) => panic!("want a problem with field {field:?}, got Ok({v:?})"),
        Err(e) if !e.fields.contains_key(field) => panic!("want a problem with field {field:?}, got fields {:?} ({e})", e.fields),
        Err(_) => {}
    }
}

/// Poll `ok` until it returns true, and fail naming `what` when `within`
/// runs out.
///
/// # Panics
/// When time runs out.
pub async fn eventually(within: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    let mut wait = Duration::from_millis(1);
    loop {
        if ok() {
            return;
        }
        assert!(Instant::now() < deadline, "not within {within:?}: {what}");
        kinetio::time::sleep(wait).await;
        wait = (wait * 2).min(Duration::from_millis(50));
    }
}

/// Servers (a consumer, a relay, a job) running for the length of a test.
pub struct Serving {
    servers: Vec<Rc<dyn Server>>,
    tasks: Vec<kinetio::JoinHandle<Result<()>>>,
}

impl fmt::Debug for Serving {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Serving").field("servers", &self.servers.len()).finish()
    }
}

impl Serving {
    /// Start the servers.
    #[must_use]
    pub fn start(servers: Vec<Rc<dyn Server>>) -> Serving {
        let tasks = servers
            .iter()
            .map(|s| {
                let s = s.clone();
                kinetio::spawn(async move { s.serve(Ctx::background()).await })
            })
            .collect();
        Serving { servers, tasks }
    }

    /// Shut every server down and wait for them.
    ///
    /// # Panics
    /// When a server stopped with an error.
    pub async fn stop(self) {
        let ctx = Ctx::background().with_timeout(Duration::from_secs(10));
        for s in &self.servers {
            let _ = s.shutdown(ctx.clone()).await;
        }
        for (s, t) in self.servers.iter().zip(self.tasks) {
            if let Err(e) = t.await.expect("server task") {
                panic!("{} stopped: {e}", s.name());
            }
        }
    }
}

/// Send `payload` to `topic` on an in-process broker and wait for the
/// handlers; returns their error, which a real broker would use to decide
/// on redelivery. Waits for a consumer to subscribe first.
///
/// # Errors
/// The handlers' error.
pub async fn publish<T: ToJson>(broker: &Memory, topic: Topic<T>, key: &str, payload: &T) -> Result<()> {
    let name = topic.name();
    eventually(Duration::from_secs(5), &format!("a subscriber for {name}"), || broker.subscribers(name) > 0).await;
    broker.publish(Ctx::background(), topic.encode(key, payload)).await
}

/// A clock the test moves by hand. Clones share the time; pass
/// [`Clock::now_fn`] wherever the code under test takes a clock.
#[derive(Clone, Debug)]
pub struct Clock(Rc<Cell<SystemTime>>);

impl Clock {
    /// A clock set to `start`.
    #[must_use]
    pub fn new(start: SystemTime) -> Clock {
        Clock(Rc::new(Cell::new(start)))
    }

    /// The clock's time.
    #[must_use]
    pub fn now(&self) -> SystemTime {
        self.0.get()
    }

    /// Move the clock forward by `d`.
    pub fn advance(&self, d: Duration) {
        self.0.set(self.0.get() + d);
    }

    /// The clock as a function.
    #[must_use]
    pub fn now_fn(&self) -> Rc<dyn Fn() -> SystemTime> {
        let c = self.clone();
        Rc::new(move || c.now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::within;

    #[test]
    fn tx_counts_and_nests() {
        kinetio::block_on(async {
            let tx = Tx::new();
            let v = within(&tx, Ctx::background(), async |ctx| within(&tx, ctx, async |_| Ok(7)).await).await;
            assert_eq!(v.unwrap(), 7);
            let r: Result<()> = within(&tx, Ctx::background(), async |_| Err(Error::conflict("x"))).await;
            want_code(&r, Code::CONFLICT);
            assert_eq!((tx.commits(), tx.rollbacks()), (1, 1));
            let failing = Tx { fail_commit: Some(Error::new(Code::UNAVAILABLE, "commit")), ..Tx::default() };
            want_code(&within(&failing, Ctx::background(), async |_| Ok(())).await, Code::UNAVAILABLE);
            assert_eq!(failing.rollbacks(), 1);
        });
    }

    #[test]
    fn clock_moves_by_hand() {
        let c = Clock::new(SystemTime::UNIX_EPOCH);
        c.advance(Duration::from_secs(5));
        assert_eq!((c.now_fn())(), SystemTime::UNIX_EPOCH + Duration::from_secs(5));
    }

    #[test]
    fn test_server_decodes() {
        kinetio::block_on(async {
            let r = Router::new();
            r.handle("GET /n/{id}", crate::Endpoint::new(async |_ctx: Ctx, req: crate::httpx::Json<i64>| Ok(req.0)));
            r.handle(
                "POST /fail",
                crate::Endpoint::new(async |_ctx: Ctx, _: ()| -> Result<i64> { Err(Error::invalid("bad", [("name", "required")])) }),
            );
            let srv = TestServer::start(r).await;
            let res = srv.send::<i64>("GET", "/n/1", "41", &[]).await;
            assert_eq!((res.status, res.body), (200, Some(41)));
            let res = srv.send::<Ignore>("POST", "/fail", Body::None, &[]).await;
            assert_eq!(res.status, 400);
            assert_eq!(res.error.fields.get("name").map(String::as_str), Some("required"));
            srv.stop().await;
        });
    }
}
