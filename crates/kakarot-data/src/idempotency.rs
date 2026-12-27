//! An [`IdempotencyStore`] in PostgreSQL, shared by every core and every
//! process. Create the table with [`MIGRATION`].

use std::marker::PhantomData;
use std::time::Duration;

use kakarot::middleware::IdempotencyStore;
use kakarot::{Ctx, Error};
use kakarot_postgres::{Executor, Pool};
use kinetio_http::json::{self, FromJson, ToJson};

use crate::{map_err, DbResult};

/// The idempotency table.
pub const MIGRATION: &str = "
CREATE TABLE IF NOT EXISTS idempotency_records (
    key varchar(512) PRIMARY KEY,
    done boolean NOT NULL DEFAULT false,
    response json,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idempotency_records_expires ON idempotency_records (expires_at);
";

/// Responses by key, as JSON. A claimed key is locked for `lock` (so a
/// crashed call does not hold it forever) and a finished one is kept for
/// `ttl`.
pub struct Store<Resp> {
    pool: Pool,
    /// How long a response is kept; default 24 h.
    pub ttl: Duration,
    /// How long a call may hold a key before another may take it over;
    /// default 1 min.
    pub lock: Duration,
    _resp: PhantomData<fn() -> Resp>,
}

impl<Resp> std::fmt::Debug for Store<Resp> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store").field("ttl", &self.ttl).field("lock", &self.lock).finish_non_exhaustive()
    }
}

fn interval(d: Duration) -> String {
    format!("{} milliseconds", d.as_millis())
}

impl<Resp> Store<Resp> {
    /// A store in `pool`.
    #[must_use]
    pub fn new(pool: Pool) -> Store<Resp> {
        Store { pool, ttl: Duration::from_secs(24 * 3600), lock: Duration::from_secs(60), _resp: PhantomData }
    }

    /// Delete expired records, returning how many.
    ///
    /// # Errors
    /// The database's.
    pub async fn purge(&self) -> kakarot::Result<u64> {
        self.pool.execute("DELETE FROM idempotency_records WHERE expires_at < now()", &[]).await.map_db()
    }
}

fn in_progress() -> Error {
    Error::conflict("request with this idempotency key is in progress")
}

impl<Resp: ToJson + FromJson> IdempotencyStore<Resp> for Store<Resp> {
    async fn begin(&self, ctx: &Ctx, key: &str) -> kakarot::Result<Option<Resp>> {
        let lock = interval(self.lock);
        // The claim is its own transaction, never the caller's: it must be
        // visible to other calls at once and survive the call's rollback.
        let work = async {
            let c = self.pool.acquire().await.map_db()?;
            c.batch("BEGIN").await.map_db()?;
            let r = async {
                let row = c
                    .query_opt("SELECT done, response::text, expires_at < now() FROM idempotency_records WHERE key = $1 FOR UPDATE", &[&key])
                    .await
                    .map_db()?;
                match row {
                    None => {
                        let ins = c
                            .execute("INSERT INTO idempotency_records (key, expires_at) VALUES ($1, now() + $2::interval)", &[&key, &lock])
                            .await;
                        match ins {
                            Err(e) if e.is("23505") => Err(in_progress()),
                            Err(e) => Err(map_err(e)),
                            Ok(_) => Ok(None),
                        }
                    }
                    Some(row) => {
                        let (done, response, expired) = (row.get::<bool>(0).map_db()?, row.get::<Option<String>>(1).map_db()?, row.get::<bool>(2).map_db()?);
                        if expired {
                            c.execute("UPDATE idempotency_records SET done = false, response = NULL, expires_at = now() + $2::interval WHERE key = $1", &[&key, &lock])
                                .await
                                .map_db()?;
                            return Ok(None);
                        }
                        if !done {
                            return Err(in_progress());
                        }
                        let raw = response.unwrap_or_else(|| "null".into());
                        json::from_str(&raw).map(Some).map_err(|e| Error::internal_msg(format!("stored idempotent response: {e}")))
                    }
                }
            }
            .await;
            match &r {
                Ok(_) => c.batch("COMMIT").await.map_db()?,
                Err(_) => {
                    let _ = c.batch("ROLLBACK").await;
                }
            }
            r
        };
        ctx.run(work).await?
    }

    async fn finish(&self, ctx: &Ctx, key: &str, result: std::result::Result<&Resp, &Error>) -> kakarot::Result<()> {
        // Recording the outcome must not be lost to the caller hanging up.
        let ctx = ctx.without_cancel().with_timeout(Duration::from_secs(5));
        let work = async {
            match result {
                // A failed call releases the key so the client can retry.
                Err(_) => self.pool.execute("DELETE FROM idempotency_records WHERE key = $1", &[&key]).await,
                Ok(resp) => {
                    self.pool
                        .execute(
                            "UPDATE idempotency_records SET done = true, response = $2::json, expires_at = now() + $3::interval WHERE key = $1",
                            &[&key, &json::to_string(resp), &interval(self.ttl)],
                        )
                        .await
                }
            }
        };
        ctx.run(work).await?.map_db().map(|_| ())
    }
}
