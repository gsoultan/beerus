use std::cell::{Cell, RefCell};
use std::ops::Deref;
use std::rc::Rc;
use std::time::{Duration, Instant};

use kinetio::sync::{Semaphore, SemaphorePermit};

use crate::config::Config;
use crate::conn::{Conn, Outcome};
use crate::error::{Kind, PgError, Result};
use crate::types::ToSql;
use crate::Executor;

/// Pool limits.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Connections at most; default 10. Each core's pool has its own.
    pub max_conns: usize,
    /// How long a connection lives before it is replaced; default 30 min.
    /// This is what recovers the pool after a failover.
    pub max_lifetime: Duration,
    /// How long an idle connection is kept; default 5 min.
    pub max_idle: Duration,
    /// How long [`Pool::acquire`] waits for a free connection; default 30 s.
    pub acquire_timeout: Duration,
}

impl Default for Options {
    fn default() -> Options {
        Options { max_conns: 10, max_lifetime: Duration::from_secs(1800), max_idle: Duration::from_secs(300), acquire_timeout: Duration::from_secs(30) }
    }
}

struct Inner {
    cfg: Config,
    opts: Options,
    permits: Semaphore,
    idle: RefCell<Vec<(Conn, Instant)>>,
    open: Cell<usize>,
    closed: Cell<bool>,
}

/// A pool of connections for one core. Cheap to clone; clones share it.
///
/// A connection comes back healthy or not at all: one that was cut off
/// mid-exchange, left in a transaction, or has outlived
/// [`Options::max_lifetime`] is dropped, never reused.
#[derive(Clone)]
pub struct Pool {
    inner: Rc<Inner>,
}

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool").field("config", &self.inner.cfg).field("open", &self.inner.open.get()).field("idle", &self.inner.idle.borrow().len()).finish()
    }
}

impl Pool {
    /// A pool for `cfg`; it connects on demand.
    ///
    /// # Panics
    /// Never: a `max_conns` of 0 is taken as 1.
    #[must_use]
    pub fn new(cfg: Config, mut opts: Options) -> Pool {
        opts.max_conns = opts.max_conns.max(1);
        Pool {
            inner: Rc::new(Inner {
                permits: Semaphore::new(opts.max_conns),
                cfg,
                opts,
                idle: RefCell::new(Vec::new()),
                open: Cell::new(0),
                closed: Cell::new(false),
            }),
        }
    }

    /// Parse `url` and make a pool with default [`Options`].
    ///
    /// # Errors
    /// A malformed URL.
    pub fn connect(url: &str) -> Result<Pool> {
        Ok(Pool::new(Config::parse(url)?, Options::default()))
    }

    /// Connections open now, idle or in use.
    #[must_use]
    pub fn open(&self) -> usize {
        self.inner.open.get()
    }

    /// Connections idle now.
    #[must_use]
    pub fn idle(&self) -> usize {
        self.inner.idle.borrow().len()
    }

    /// Take a connection, waiting at most [`Options::acquire_timeout`].
    ///
    /// # Errors
    /// The pool is closed, the wait timed out, or connecting failed.
    pub async fn acquire(&self) -> Result<Pooled> {
        let i = &self.inner;
        if i.closed.get() {
            return Err(PgError::new(Kind::Io, "the pool is closed"));
        }
        let permit = match kinetio::time::timeout(i.opts.acquire_timeout, i.permits.acquire()).await {
            Ok(Ok(p)) => p,
            Ok(Err(_)) => return Err(PgError::new(Kind::Io, "the pool is closed")),
            Err(_) => return Err(PgError::new(Kind::Canceled, "timed out waiting for a connection")),
        };
        let now = Instant::now();
        loop {
            let Some((c, since)) = i.idle.borrow_mut().pop() else { break };
            if self.fresh(&c, now) && now.duration_since(since) < i.opts.max_idle {
                return Ok(Pooled { conn: Some(c), pool: self.clone(), _permit: permit });
            }
            i.open.set(i.open.get() - 1);
            kinetio::spawn(c.close());
        }
        let c = Conn::connect(&i.cfg).await?;
        i.open.set(i.open.get() + 1);
        Ok(Pooled { conn: Some(c), pool: self.clone(), _permit: permit })
    }

    fn fresh(&self, c: &Conn, now: Instant) -> bool {
        !c.is_broken() && c.tx_status() == b'I' && now.duration_since(c.created()) < self.inner.opts.max_lifetime
    }

    fn release(&self, c: Conn) {
        let i = &self.inner;
        if i.closed.get() || !self.fresh(&c, Instant::now()) {
            i.open.set(i.open.get() - 1);
            // A connection left in a transaction is closed, which rolls
            // the transaction back on the server.
            kinetio::spawn(c.close());
            return;
        }
        i.idle.borrow_mut().push((c, Instant::now()));
    }

    /// Close idle connections and refuse new acquisitions. Connections in
    /// use close as they come back. Idempotent.
    pub async fn close(&self) {
        let i = &self.inner;
        i.closed.set(true);
        let idle: Vec<_> = i.idle.borrow_mut().drain(..).collect();
        for (c, _) in idle {
            i.open.set(i.open.get() - 1);
            c.close().await;
        }
    }
}

/// A connection borrowed from a [`Pool`]; it goes back when dropped.
pub struct Pooled {
    conn: Option<Conn>,
    pool: Pool,
    _permit: SemaphorePermit,
}

impl std::fmt::Debug for Pooled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.conn.fmt(f)
    }
}

impl Deref for Pooled {
    type Target = Conn;
    fn deref(&self) -> &Conn {
        self.conn.as_ref().expect("present until dropped")
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            self.pool.release(c);
        }
    }
}

impl Executor for Pool {
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome> {
        self.acquire().await?.run(sql, params).await
    }
    async fn batch(&self, sql: &str) -> Result<()> {
        self.acquire().await?.batch(sql).await
    }
}

impl Executor for Pooled {
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome> {
        Conn::run(self, sql, params).await
    }
    async fn batch(&self, sql: &str) -> Result<()> {
        Conn::batch(self, sql).await
    }
}
