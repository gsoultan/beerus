//! The PostgreSQL repositories. SQL types stay here: no layer above sees a
//! row, only domain types.

use kakarot::queue::Topic;
use kakarot::{decode_cursor, next_page, Ctx, Error, Page, Result};
use kakarot_data::kakarot_postgres::{Executor, Pool, Row};
use kakarot_data::{executor, outbox, DbResult};
use kinetio_http::json::{FromJson, ToJson};

use crate::domain::{LineItem, Order};
use crate::usecase::{Events, OrderRepository};

/// The schema: orders, their items, the outbox and the idempotency store.
pub const MIGRATION: &str = "
CREATE TABLE IF NOT EXISTS orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id varchar(64) NOT NULL,
    status varchar(32) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_customer ON orders (customer_id, created_at, id);
CREATE TABLE IF NOT EXISTS order_items (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    sku varchar(64) NOT NULL,
    quantity int NOT NULL CHECK (quantity > 0)
);
CREATE INDEX IF NOT EXISTS order_items_order ON order_items (order_id);
";

/// The typed topic: producers and consumers share the payload type.
pub const ORDER_PLACED: Topic<Order> = Topic::new("order.placed");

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

const COLUMNS: &str = "id::text, customer_id, status, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";

fn order(row: &Row) -> Result<Order> {
    Ok(Order {
        id: row.get(0).map_db()?,
        customer_id: row.get(1).map_db()?,
        status: row.get(2).map_db()?,
        created_at: row.get(3).map_db()?,
        items: Vec::new(),
    })
}

/// Stores orders in PostgreSQL.
#[derive(Clone, Debug)]
pub struct PgOrders {
    /// The pool.
    pub pool: Pool,
}

#[derive(ToJson, FromJson)]
struct Cursor {
    t: String,
    id: String,
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && s.chars().enumerate().all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == '-' } else { c.is_ascii_hexdigit() })
}

impl OrderRepository for PgOrders {
    /// Inserts the order and its items. Run it inside a transaction so
    /// both inserts share it.
    async fn create(&self, ctx: &Ctx, o: &mut Order) -> Result<()> {
        let ex = executor(ctx, &self.pool);
        let row = ex
            .query_one(&format!("INSERT INTO orders (customer_id, status) VALUES ($1, $2) RETURNING {COLUMNS}"), &[&o.customer_id, &o.status])
            .await
            .map_db()?;
        let created = order(&row)?;
        for it in &o.items {
            ex.execute("INSERT INTO order_items (order_id, sku, quantity) VALUES ($1::uuid, $2, $3)", &[&created.id, &it.sku, &it.quantity])
                .await
                .map_db()?;
        }
        o.id = created.id;
        o.created_at = created.created_at;
        Ok(())
    }

    async fn get(&self, ctx: &Ctx, id: &str) -> Result<Order> {
        if !is_uuid(id) {
            return Err(Error::not_found("order", id));
        }
        let ex = executor(ctx, &self.pool);
        let row = ex.query_opt(&format!("SELECT {COLUMNS} FROM orders WHERE id = $1::uuid"), &[&id]).await.map_db()?;
        let mut o = order(&row.ok_or_else(|| Error::not_found("order", id))?)?;
        for row in ex.query("SELECT sku, quantity FROM order_items WHERE order_id = $1::uuid ORDER BY sku", &[&id]).await.map_db()? {
            o.items.push(LineItem { sku: row.get(0).map_db()?, quantity: row.get(1).map_db()? });
        }
        Ok(o)
    }

    /// A keyset page on `(created_at, id)`.
    async fn list_by_customer(&self, ctx: &Ctx, customer_id: &str, cursor: &str, limit: usize) -> Result<Page<Order>> {
        let after: Option<Cursor> = decode_cursor(cursor)?;
        let n = i64::try_from(limit + 1).unwrap_or(101);
        let ex = executor(ctx, &self.pool);
        let rows = match &after {
            None => ex.query(&format!("SELECT {COLUMNS} FROM orders WHERE customer_id = $1 ORDER BY created_at, id LIMIT $2"), &[&customer_id, &n]).await,
            Some(c) => {
                ex.query(
                    &format!("SELECT {COLUMNS} FROM orders WHERE customer_id = $1 AND (created_at, id) > ($3::timestamptz, $4::uuid) ORDER BY created_at, id LIMIT $2"),
                    &[&customer_id, &n, &c.t, &c.id],
                )
                .await
            }
        }
        .map_db()?;
        let orders = rows.iter().map(order).collect::<Result<Vec<_>>>()?;
        // Items of a list carry no line items; get_order loads them.
        Ok(next_page(orders, limit, Clone::clone, |o| Cursor { t: o.created_at.clone(), id: o.id.clone() }))
    }
}

/// Writes domain events to the transactional outbox.
#[derive(Clone, Debug)]
pub struct PgEvents {
    /// The pool; the transaction comes from the context.
    pub pool: Pool,
}

impl Events for PgEvents {
    async fn order_placed(&self, ctx: &Ctx, o: &Order) -> Result<()> {
        outbox::add(ctx, &self.pool, ORDER_PLACED, &o.id, o).await
    }
}
