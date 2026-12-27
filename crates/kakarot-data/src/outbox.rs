//! The transactional outbox: events are written in the same transaction
//! as the business change, and a [`Relay`] publishes them afterwards, at
//! least once.
//!
//! Create the table with [`MIGRATION`]. Events use the queue's
//! [`Topic`], so producers and consumers name the same payload type, and
//! the relay publishes through any [`Publisher`]: an in-process
//! [`Memory`](kakarot::queue::Memory) broker, NATS, Kafka or SQS.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Message, Publisher, Topic};
use kakarot::{BoxFuture, Ctx, Lifecycle, Logger, Middleware, Next, Op, Server};
use kakarot_postgres::{Executor, Pool};
use kinetio_http::json::{self, ToJson};

use crate::{executor, DbResult};

/// The outbox table.
pub const MIGRATION: &str = "
CREATE TABLE IF NOT EXISTS outbox_events (
    id uuid PRIMARY KEY,
    topic varchar(255) NOT NULL,
    key varchar(255) NOT NULL DEFAULT '',
    payload json NOT NULL,
    headers json NOT NULL DEFAULT '{}',
    attempts int NOT NULL DEFAULT 0,
    last_error text NOT NULL DEFAULT '',
    published_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS outbox_events_pending ON outbox_events (published_at, created_at);
";

type Inject = Rc<dyn Fn(&Ctx) -> BTreeMap<String, String>>;

#[derive(Clone)]
struct Carried(Inject);

/// Middleware that makes every event added during a call remember headers
/// taken from the call's context, such as a trace context. The relay hands
/// them to the broker, so a consumer continues the trace of the request
/// that caused the event. Put it after the middleware that fills the
/// context.
pub fn carry(inject: impl Fn(&Ctx) -> BTreeMap<String, String> + 'static) -> Middleware {
    let inject: Inject = Rc::new(inject);
    Middleware::new(async move |ctx: Ctx, _op: Op, next: Next| next.run(ctx.with_value(Carried(inject.clone()))).await)
}

/// [`carry`] for code that does not run under middleware.
pub fn with_headers(ctx: &Ctx, inject: impl Fn(&Ctx) -> BTreeMap<String, String> + 'static) -> Ctx {
    ctx.with_value(Carried(Rc::new(inject)))
}

/// Write an event to the outbox, in the transaction of `ctx` if there is
/// one (there should be: that is the point).
///
/// # Errors
/// The database's, mapped by [`map_err`](crate::map_err).
pub async fn add<T: ToJson>(ctx: &Ctx, pool: &Pool, topic: Topic<T>, key: &str, payload: &T) -> kakarot::Result<()> {
    let payload = json::to_string(payload);
    let headers = match ctx.value::<Carried>() {
        Some(Carried(inject)) => json::to_string(&inject(ctx)),
        None => "{}".to_owned(),
    };
    executor(ctx, pool)
        .execute(
            "INSERT INTO outbox_events (id, topic, key, payload, headers) VALUES ($1::uuid, $2, $3, $4::json, $5::json)",
            &[&kakarot::encoding::uuid_v4(), &topic.name(), &key, &payload, &headers],
        )
        .await
        .map_db()?;
    Ok(())
}

/// Polls the outbox and publishes pending events in creation order.
/// Several relays may run at once, in one process or many: rows are
/// claimed with `FOR UPDATE SKIP LOCKED`, so each event goes to one relay
/// at a time. Run one per process, not one per core.
pub struct Relay {
    pool: Pool,
    publisher: Rc<dyn Publisher>,
    /// Events per poll; default 100.
    pub batch: i64,
    /// Poll interval when idle; default 1 s.
    pub interval: Duration,
    /// Stop retrying an event after this many failures; default 10.
    pub max_attempts: i32,
    /// Where failures are logged.
    pub logger: Logger,
    life: Lifecycle,
    published: Cell<u64>,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay").field("batch", &self.batch).field("interval", &self.interval).field("published", &self.published.get()).finish_non_exhaustive()
    }
}

impl Relay {
    /// A relay from the outbox in `pool` to `publisher`.
    pub fn new(pool: Pool, publisher: impl Publisher + 'static) -> Relay {
        Relay {
            pool,
            publisher: Rc::new(publisher),
            batch: 100,
            interval: Duration::from_secs(1),
            max_attempts: 10,
            logger: Logger::default(),
            life: Lifecycle::new(),
            published: Cell::new(0),
        }
    }

    /// Events published so far.
    #[must_use]
    pub fn published(&self) -> u64 {
        self.published.get()
    }

    /// Publish up to `batch` pending events, returning how many went out.
    ///
    /// # Errors
    /// The database's.
    pub async fn run_once(&self, ctx: &Ctx) -> kakarot::Result<usize> {
        let tx = crate::TxManager::new(self.pool.clone());
        kakarot::within(&tx, ctx.clone(), async |ctx: Ctx| {
            let ex = executor(&ctx, &self.pool);
            let rows = ex
                .query(
                    "SELECT id::text, topic, key, payload::text, headers::text, attempts FROM outbox_events \
                     WHERE published_at IS NULL AND attempts < $1 ORDER BY created_at LIMIT $2 FOR UPDATE SKIP LOCKED",
                    &[&self.max_attempts, &self.batch.max(1)],
                )
                .await
                .map_db()?;
            let mut published = 0;
            for row in rows {
                let id: String = row.get(0).map_db()?;
                let headers: String = row.get(4).map_db()?;
                let m = Message {
                    id: id.clone(),
                    topic: row.get(1).map_db()?,
                    key: row.get(2).map_db()?,
                    payload: row.get::<String>(3).map_db()?.into_bytes(),
                    // Headers are optional context, never a reason to hold
                    // an event back.
                    headers: json::from_str(&headers).unwrap_or_default(),
                    attempts: row.get(5).map_db()?,
                };
                let topic = m.topic.clone();
                match self.publisher.publish(ctx.clone(), m).await {
                    Ok(()) => {
                        ex.execute("UPDATE outbox_events SET published_at = now(), updated_at = now() WHERE id = $1::uuid", &[&id]).await.map_db()?;
                        published += 1;
                    }
                    Err(e) => {
                        self.logger.warn("outbox publish failed", &[("topic", &topic), ("id", &id), ("err", &e)]);
                        ex.execute(
                            "UPDATE outbox_events SET attempts = attempts + 1, last_error = $2, updated_at = now() WHERE id = $1::uuid",
                            &[&id, &e.to_string()],
                        )
                        .await
                        .map_db()?;
                    }
                }
            }
            Ok(published)
        })
        .await
        .inspect(|n| self.published.set(self.published.get() + *n as u64))
    }
}

impl Server for Relay {
    fn serve(&self, ctx: Ctx) -> BoxFuture<'_, kakarot::Result<()>> {
        Box::pin(async move {
            if self.life.is_stopped() {
                return Ok(());
            }
            let _running = self.life.start();
            loop {
                let n = match self.run_once(&ctx).await {
                    Ok(n) => n,
                    Err(e) => {
                        if ctx.is_cancelled() {
                            return Ok(());
                        }
                        self.logger.error("outbox relay", &[("err", &e)]);
                        0
                    }
                };
                if self.life.is_stopped() || ctx.is_cancelled() {
                    return Ok(());
                }
                if n > 0 {
                    continue; // more may be waiting
                }
                let stopped = std::pin::pin!(self.life.stopped());
                let wait = std::pin::pin!(ctx.sleep(self.interval));
                if let kinetio::future::Either::Left(()) = kinetio::future::select(stopped, wait).await {
                    return Ok(());
                }
                if ctx.is_cancelled() {
                    return Ok(());
                }
            }
        })
    }

    fn shutdown(&self, ctx: Ctx) -> BoxFuture<'_, kakarot::Result<()>> {
        Box::pin(async move { self.life.stop_and_wait(&ctx).await })
    }

    fn name(&self) -> String {
        "outbox relay".to_owned()
    }
}

