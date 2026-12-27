//! PostgreSQL for kakarot, on [`kakarot_postgres`].
//!
//! | Item | Purpose |
//! | :--- | :--- |
//! | [`TxManager`] | a [`kakarot::TxManager`]: the transaction travels in the [`Ctx`] |
//! | [`executor`] | the context's transaction, or the pool when there is none |
//! | [`map_err`], [`DbResult`] | database errors as kakarot errors, by SQLSTATE |
//! | [`outbox`] | events written with the business change, published after it |
//! | [`idempotency`] | an [`IdempotencyStore`](kakarot::middleware::IdempotencyStore) shared by every process |
//!
//! A repository takes the pool and asks for the executor on each call, so
//! it joins whatever transaction the usecase opened:
//!
//! ```ignore
//! async fn create(&self, ctx: &Ctx, o: &Order) -> kakarot::Result<()> {
//!     executor(ctx, &self.pool)
//!         .execute("INSERT INTO orders (id, total) VALUES ($1, $2)", &[&o.id, &o.total])
//!         .await
//!         .map_db()?;
//!     Ok(())
//! }
//! ```

use std::rc::Rc;

use kakarot::{BoxFuture, Code, Ctx, Error};
use kakarot_postgres::{Executor, Kind, Outcome, PgError, Pool, Pooled, ToSql};

pub mod idempotency;
pub mod outbox;

pub use kakarot_postgres;

/// The open transaction, as kept in the [`Ctx`].
#[derive(Clone)]
struct Tx(Rc<Pooled>);

/// Runs functions in a PostgreSQL transaction kept in the [`Ctx`]. A
/// nested call joins the transaction already open.
#[derive(Clone, Debug)]
pub struct TxManager {
    pool: Pool,
}

impl TxManager {
    /// Transactions on connections of `pool`.
    #[must_use]
    pub fn new(pool: Pool) -> TxManager {
        TxManager { pool }
    }
}

impl kakarot::TxManager for TxManager {
    fn within<'a>(&'a self, ctx: Ctx, f: Box<dyn FnOnce(Ctx) -> BoxFuture<'a, kakarot::Result<()>> + 'a>) -> BoxFuture<'a, kakarot::Result<()>> {
        Box::pin(async move {
            if in_tx(&ctx) {
                return f(ctx).await;
            }
            if let Some(e) = ctx.err() {
                return Err(e);
            }
            let conn = Rc::new(self.pool.acquire().await.map_err(map_err)?);
            conn.batch("BEGIN").await.map_err(map_err)?;
            let tx_ctx = ctx.with_value(Tx(conn.clone()));
            // A cancelled call drops the exchange in flight; the broken
            // connection is closed, and the server rolls back.
            match ctx.run(f(tx_ctx)).await? {
                Ok(()) => conn.batch("COMMIT").await.map_err(map_err),
                Err(e) => {
                    let _ = conn.batch("ROLLBACK").await;
                    Err(e)
                }
            }
        })
    }
}

/// Whether `ctx` carries a transaction.
#[must_use]
pub fn in_tx(ctx: &Ctx) -> bool {
    ctx.value::<Tx>().is_some()
}

/// The executor for a call: the transaction in `ctx`, or `pool`.
#[must_use]
pub fn executor<'a>(ctx: &Ctx, pool: &'a Pool) -> Exec<'a> {
    match ctx.value::<Tx>() {
        Some(tx) => Exec::Tx(tx.0.clone()),
        None => Exec::Pool(pool),
    }
}

/// What [`executor`] returns.
#[derive(Debug)]
pub enum Exec<'a> {
    /// The context's transaction.
    Tx(Rc<Pooled>),
    /// A connection from the pool per statement.
    Pool(&'a Pool),
}

impl Executor for Exec<'_> {
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> kakarot_postgres::Result<Outcome> {
        match self {
            Exec::Tx(c) => c.run(sql, params).await,
            Exec::Pool(p) => Executor::run(*p, sql, params).await,
        }
    }
    async fn batch(&self, sql: &str) -> kakarot_postgres::Result<()> {
        match self {
            Exec::Tx(c) => c.batch(sql).await,
            Exec::Pool(p) => Executor::batch(*p, sql).await,
        }
    }
}

/// A database error as a kakarot error, by SQLSTATE: no row is
/// `NOT_FOUND`; a unique violation `CONFLICT`; a foreign key, check or
/// not-null violation `INVALID`; a serialization failure or deadlock
/// `CONFLICT`, worth retrying; a cancelled statement `TIMEOUT`; a lost
/// connection `UNAVAILABLE`. The rest are internal. The cause is kept.
#[must_use]
pub fn map_err(e: PgError) -> Error {
    let (code, msg) = match e.kind {
        Kind::NoRows => (Code::NOT_FOUND, "not found"),
        Kind::Io => (Code::UNAVAILABLE, "database unavailable"),
        Kind::Canceled => (Code::TIMEOUT, "database timeout"),
        Kind::Db => match e.code.as_str() {
            "23505" => (Code::CONFLICT, "already exists"),
            "23503" | "23514" | "23502" => (Code::INVALID, "violates a data constraint"),
            "40001" | "40P01" => (Code::CONFLICT, "concurrent update, retry"),
            "57014" => (Code::TIMEOUT, "database timeout"),
            _ => return Error::internal(e),
        },
        _ => return Error::internal(e),
    };
    Error::new(code, msg).with_cause(e)
}

/// [`map_err`] on a result.
pub trait DbResult<T> {
    /// Map the error with [`map_err`].
    ///
    /// # Errors
    /// The mapped error.
    fn map_db(self) -> kakarot::Result<T>;
}

impl<T> DbResult<T> for kakarot_postgres::Result<T> {
    fn map_db(self) -> kakarot::Result<T> {
        self.map_err(map_err)
    }
}
