//! A PostgreSQL client on kinetio, for kakarot.
//!
//! It speaks protocol v3 over TCP or TLS (`sslmode`, with the `tls` feature), authenticates with SCRAM-SHA-256,
//! MD5 or a cleartext password, and runs statements with the extended
//! protocol: values are bound as parameters, never interpolated. Values
//! travel in text format, so a parameter whose type the server cannot
//! infer needs a cast in SQL (`$1::jsonb`).
//!
//! A [`Pool`] belongs to one core, like everything in kinetio: build one per
//! core, inside the code that runs there.
//!
//! ```no_run
//! use kakarot_postgres::{Executor, Pool};
//!
//! kinetio::block_on(async {
//!     let pool = Pool::connect("postgres://app:secret@localhost/app")?;
//!     let n: i64 = pool.query_one("SELECT $1::int8 + 1", &[&41i64]).await?.get(0)?;
//!     assert_eq!(n, 42);
//!     Ok::<_, kakarot_postgres::PgError>(())
//! });
//! ```

mod config;
mod conn;
mod error;
mod md5;
mod pool;
mod row;
pub mod types;

pub use config::{Config, SslMode};
pub use conn::{Conn, Outcome};
pub use error::{Kind, PgError, Result};
pub use pool::{Options, Pool, Pooled};
pub use row::{Column, ColumnIndex, Row};
pub use types::{FromSql, ToSql};

/// Something that runs statements: a [`Conn`], a [`Pool`] or a [`Pooled`]
/// connection.
#[allow(async_fn_in_trait)]
pub trait Executor {
    /// Run one statement with parameters.
    ///
    /// # Errors
    /// The server's error, or the network's.
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome>;

    /// Run statements with no parameters, such as a migration.
    ///
    /// # Errors
    /// The server's first error, or the network's.
    async fn batch(&self, sql: &str) -> Result<()>;

    /// The rows of a statement.
    ///
    /// # Errors
    /// As [`run`](Executor::run).
    async fn query(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>> {
        Ok(self.run(sql, params).await?.rows)
    }

    /// The only row of a statement, if any.
    ///
    /// # Errors
    /// As [`run`](Executor::run).
    async fn query_opt(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Option<Row>> {
        Ok(self.run(sql, params).await?.rows.into_iter().next())
    }

    /// The first row of a statement.
    ///
    /// # Errors
    /// [`PgError::no_rows`] when there is none; otherwise as
    /// [`run`](Executor::run).
    async fn query_one(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Row> {
        self.query_opt(sql, params).await?.ok_or_else(PgError::no_rows)
    }

    /// Rows affected by a statement.
    ///
    /// # Errors
    /// As [`run`](Executor::run).
    async fn execute(&self, sql: &str, params: &[&dyn ToSql]) -> Result<u64> {
        Ok(self.run(sql, params).await?.affected())
    }
}

impl Executor for Conn {
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome> {
        Conn::run(self, sql, params).await
    }
    async fn batch(&self, sql: &str) -> Result<()> {
        Conn::batch(self, sql).await
    }
}

impl<E: Executor + ?Sized> Executor for &E {
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome> {
        (**self).run(sql, params).await
    }
    async fn batch(&self, sql: &str) -> Result<()> {
        (**self).batch(sql).await
    }
}

impl<E: Executor + ?Sized> Executor for std::rc::Rc<E> {
    async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome> {
        (**self).run(sql, params).await
    }
    async fn batch(&self, sql: &str) -> Result<()> {
        (**self).batch(sql).await
    }
}
