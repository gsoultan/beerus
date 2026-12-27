//! The PostgreSQL repository and the outbox side of the events. Nothing
//! above this module sees a row.

use std::collections::BTreeMap;

use kakarot::queue::Topic;
use kakarot::{decode_cursor, next_page, Ctx, Error, Page, Result};
use kakarot_data::kakarot_postgres::{Executor, Pool, Row};
use kakarot_data::{executor, in_tx, outbox, DbResult};
use kinetio_http::json::{FromJson, ToJson};

use crate::domain::{Account, Entry, TransferDone};
use crate::usecase::{Accounts, Events};

/// The schema. The `CHECK` backs the overdraft rule in the usecase.
pub const MIGRATION: &str = "
CREATE TABLE IF NOT EXISTS accounts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner varchar(64) NOT NULL,
    balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS accounts_owner ON accounts (owner);
CREATE TABLE IF NOT EXISTS entries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id uuid NOT NULL REFERENCES accounts (id),
    kind varchar(16) NOT NULL,
    amount bigint NOT NULL,
    reference varchar(64) NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS entries_account ON entries (account_id, created_at, id);
";

/// The typed topic the outbox writes and the consumer reads.
pub const TRANSFER_COMPLETED: Topic<TransferDone> = Topic::new("transfer.completed");

/// Apply [`MIGRATION`] and the outbox and idempotency tables.
///
/// # Errors
/// The database's.
pub async fn migrate(pool: &Pool) -> Result<()> {
    for sql in [MIGRATION, outbox::MIGRATION, kakarot_data::idempotency::MIGRATION] {
        pool.batch(sql).await.map_db()?;
    }
    Ok(())
}

const TS: &str = "'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'";

fn account_columns() -> String {
    format!("id::text, owner, balance, to_char(created_at AT TIME ZONE 'UTC', {TS})")
}

fn account(row: &Row) -> Result<Account> {
    Ok(Account { id: row.get(0).map_db()?, owner: row.get(1).map_db()?, balance: row.get(2).map_db()?, created_at: row.get(3).map_db()? })
}

fn entry(row: &Row) -> Result<Entry> {
    Ok(Entry {
        id: row.get(0).map_db()?,
        account_id: row.get(1).map_db()?,
        kind: row.get(2).map_db()?,
        amount: row.get(3).map_db()?,
        reference: row.get(4).map_db()?,
        created_at: row.get(5).map_db()?,
    })
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && s.chars().enumerate().all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == '-' } else { c.is_ascii_hexdigit() })
}

/// Accounts and their ledger in PostgreSQL.
#[derive(Clone, Debug)]
pub struct PgAccounts {
    /// The pool; the transaction comes from the context.
    pub pool: Pool,
}

#[derive(ToJson, FromJson)]
struct Cursor {
    t: String,
    id: String,
}

impl Accounts for PgAccounts {
    async fn create(&self, ctx: &Ctx, owner: &str) -> Result<Account> {
        let row = executor(ctx, &self.pool)
            .query_one(&format!("INSERT INTO accounts (owner) VALUES ($1) RETURNING {}", account_columns()), &[&owner])
            .await
            .map_db()?;
        account(&row)
    }

    async fn get(&self, ctx: &Ctx, id: &str) -> Result<Account> {
        if !is_uuid(id) {
            return Err(Error::not_found("account", id));
        }
        let row = executor(ctx, &self.pool)
            .query_opt(&format!("SELECT {} FROM accounts WHERE id = $1::uuid", account_columns()), &[&id])
            .await
            .map_db()?;
        account(&row.ok_or_else(|| Error::not_found("account", id))?)
    }

    /// `SELECT ... FOR UPDATE`, ordered by id. Every transaction takes its
    /// locks in that order, so opposite transfers wait for each other
    /// instead of deadlocking.
    async fn lock(&self, ctx: &Ctx, ids: &[&str]) -> Result<BTreeMap<String, Account>> {
        if !in_tx(ctx) {
            return Err(Error::internal_msg("lock needs a transaction"));
        }
        if let Some(bad) = ids.iter().find(|id| !is_uuid(id)) {
            return Err(Error::not_found("account", *bad));
        }
        let list = ids.join(",");
        let rows = executor(ctx, &self.pool)
            .query(&format!("SELECT {} FROM accounts WHERE id = ANY(string_to_array($1, ',')::uuid[]) ORDER BY id FOR UPDATE", account_columns()), &[&list])
            .await
            .map_db()?;
        let mut out = BTreeMap::new();
        for row in &rows {
            let a = account(row)?;
            out.insert(a.id.clone(), a);
        }
        if let Some(missing) = ids.iter().find(|id| !out.contains_key(**id)) {
            return Err(Error::not_found("account", *missing));
        }
        Ok(out)
    }

    /// Adds `delta` in SQL (`balance = balance + delta`) and writes the
    /// ledger entry. Call it on an account returned by `lock`.
    async fn apply(&self, ctx: &Ctx, a: &Account, kind: &str, delta: i64, reference: &str) -> Result<i64> {
        let ex = executor(ctx, &self.pool);
        let row = ex.query_one("UPDATE accounts SET balance = balance + $2 WHERE id = $1::uuid RETURNING balance", &[&a.id, &delta]).await.map_db()?;
        ex.execute("INSERT INTO entries (account_id, kind, amount, reference) VALUES ($1::uuid, $2, $3, $4)", &[&a.id, &kind, &delta, &reference])
            .await
            .map_db()?;
        row.get(0).map_db()
    }

    /// A keyset page on `(created_at, id)`.
    async fn entries(&self, ctx: &Ctx, account_id: &str, cursor: &str, limit: usize) -> Result<Page<Entry>> {
        let after: Option<Cursor> = decode_cursor(cursor)?;
        let n = i64::try_from(limit + 1).unwrap_or(101);
        let cols = format!("id::text, account_id::text, kind, amount, reference, to_char(created_at AT TIME ZONE 'UTC', {TS})");
        let ex = executor(ctx, &self.pool);
        let rows = match &after {
            None => ex.query(&format!("SELECT {cols} FROM entries WHERE account_id = $1::uuid ORDER BY created_at, id LIMIT $2"), &[&account_id, &n]).await,
            Some(c) => {
                ex.query(
                    &format!("SELECT {cols} FROM entries WHERE account_id = $1::uuid AND (created_at, id) > ($3::timestamptz, $4::uuid) ORDER BY created_at, id LIMIT $2"),
                    &[&account_id, &n, &c.t, &c.id],
                )
                .await
            }
        }
        .map_db()?;
        let entries = rows.iter().map(entry).collect::<Result<Vec<_>>>()?;
        Ok(next_page(entries, limit, Clone::clone, |e| Cursor { t: e.created_at.clone(), id: e.id.clone() }))
    }
}

/// Writes domain events to the transactional outbox.
#[derive(Clone, Debug)]
pub struct PgEvents {
    /// The pool; the transaction comes from the context.
    pub pool: Pool,
}

impl Events for PgEvents {
    async fn transfer_completed(&self, ctx: &Ctx, t: &TransferDone) -> Result<()> {
        outbox::add(ctx, &self.pool, TRANSFER_COMPLETED, &t.id, t).await
    }
}
