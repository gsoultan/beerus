//! The PostgreSQL repositories and the outbox events.

use std::time::SystemTime;

use kakarot::queue::Topic;
use kakarot::{encoding, Ctx, Error, Result};
use kakarot_data::kakarot_postgres::{Executor, Pool, Row};
use kakarot_data::{executor, in_tx, outbox, DbResult};
use kinetio_http::json;

use crate::domain::{Item, Line, Order, OrderPaid, OrderPlaced, OrderUpdated, Product, Record, RefundDue, Step, OUT_OF_STOCK, PENDING};
use crate::usecase::{Catalog, Events, Orders};

/// The schema. `CHECK (stock >= 0)` backs the reservation.
pub const MIGRATION: &str = "
CREATE TABLE IF NOT EXISTS products (
    sku varchar(64) PRIMARY KEY,
    name varchar(200) NOT NULL,
    price bigint NOT NULL CHECK (price > 0),
    stock bigint NOT NULL CHECK (stock >= 0)
);
CREATE TABLE IF NOT EXISTS checkout_orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer varchar(64) NOT NULL,
    status varchar(16) NOT NULL,
    total bigint NOT NULL,
    tracking varchar(64) NOT NULL DEFAULT '',
    reason varchar(200) NOT NULL DEFAULT '',
    refunded boolean NOT NULL DEFAULT false,
    payment_token varchar(200) NOT NULL,
    charge_id varchar(200) NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS checkout_orders_pending ON checkout_orders (created_at) WHERE status = 'pending';
CREATE TABLE IF NOT EXISTS checkout_lines (
    order_id uuid NOT NULL REFERENCES checkout_orders (id) ON DELETE CASCADE,
    sku varchar(64) NOT NULL REFERENCES products (sku),
    qty bigint NOT NULL CHECK (qty > 0),
    price bigint NOT NULL,
    PRIMARY KEY (order_id, sku)
);
CREATE TABLE IF NOT EXISTS checkout_steps (
    id bigserial PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES checkout_orders (id) ON DELETE CASCADE,
    status varchar(16) NOT NULL,
    note varchar(400) NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS checkout_steps_order ON checkout_steps (order_id, id);
";

/// `order.placed`.
pub const ORDER_PLACED: Topic<OrderPlaced> = Topic::new("order.placed");
/// `order.paid`.
pub const ORDER_PAID: Topic<OrderPaid> = Topic::new("order.paid");
/// `order.refund_due`.
pub const REFUND_DUE: Topic<RefundDue> = Topic::new("order.refund_due");
/// `order.updated`.
pub const ORDER_UPDATED: Topic<OrderUpdated> = Topic::new("order.updated");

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

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && s.chars().enumerate().all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == '-' } else { c.is_ascii_hexdigit() })
}

fn product(row: &Row) -> Result<Product> {
    Ok(Product { sku: row.get(0).map_db()?, name: row.get(1).map_db()?, price: row.get(2).map_db()?, stock: row.get(3).map_db()? })
}

/// Products and stock in PostgreSQL.
#[derive(Clone, Debug)]
pub struct PgCatalog {
    /// The pool; the transaction comes from the context.
    pub pool: Pool,
}

impl Catalog for PgCatalog {
    async fn add(&self, ctx: &Ctx, p: Product) -> Result<Product> {
        let row = executor(ctx, &self.pool)
            .query_one("INSERT INTO products (sku, name, price, stock) VALUES ($1, $2, $3, $4) RETURNING sku, name, price, stock", &[&p.sku, &p.name, &p.price, &p.stock])
            .await
            .map_db()?;
        product(&row)
    }

    async fn get(&self, ctx: &Ctx, sku: &str) -> Result<Product> {
        let row = executor(ctx, &self.pool).query_opt("SELECT sku, name, price, stock FROM products WHERE sku = $1", &[&sku]).await.map_db()?;
        product(&row.ok_or_else(|| Error::not_found("product", sku))?)
    }

    async fn reserve(&self, ctx: &Ctx, items: &[Item]) -> Result<Vec<Line>> {
        if !in_tx(ctx) {
            return Err(Error::internal_msg("reserve needs a transaction"));
        }
        let ex = executor(ctx, &self.pool);
        // One round trip locks every product, in SKU order.
        let skus = json::to_string(&items.iter().map(|i| i.sku.clone()).collect::<Vec<_>>());
        let rows = ex
            .query("SELECT sku, name, price, stock FROM products WHERE sku IN (SELECT jsonb_array_elements_text($1::jsonb)) ORDER BY sku FOR UPDATE", &[&skus])
            .await
            .map_db()?;
        let products = rows.iter().map(product).collect::<Result<Vec<_>>>()?;
        let mut lines = Vec::with_capacity(items.len());
        let mut short = Vec::new();
        for (i, it) in items.iter().enumerate() {
            let Some(p) = products.iter().find(|p| p.sku == it.sku) else {
                return Err(Error::not_found("product", &it.sku));
            };
            if p.stock < it.qty {
                short.push((format!("items[{i}].qty"), format!("only {} left", p.stock)));
            }
            lines.push(Line { sku: it.sku.clone(), qty: it.qty, price: p.price });
        }
        if !short.is_empty() {
            let mut e = Error::new(*OUT_OF_STOCK, "not enough stock");
            e.fields.extend(short);
            return Err(e);
        }
        for l in &lines {
            ex.execute("UPDATE products SET stock = stock - $2 WHERE sku = $1", &[&l.sku, &l.qty]).await.map_db()?;
        }
        Ok(lines)
    }

    async fn release(&self, ctx: &Ctx, lines: &[Line]) -> Result<()> {
        let ex = executor(ctx, &self.pool);
        let mut sorted: Vec<&Line> = lines.iter().collect();
        sorted.sort_by(|a, b| a.sku.cmp(&b.sku)); // the same lock order as reserve
        for l in sorted {
            ex.execute("UPDATE products SET stock = stock + $2 WHERE sku = $1", &[&l.sku, &l.qty]).await.map_db()?;
        }
        Ok(())
    }
}

/// Orders, their lines and timelines in PostgreSQL.
#[derive(Clone, Debug)]
pub struct PgOrders {
    /// The pool; the transaction comes from the context.
    pub pool: Pool,
}

impl PgOrders {
    async fn read(&self, ctx: &Ctx, id: &str, lock: bool) -> Result<Record> {
        if !is_uuid(id) {
            return Err(Error::not_found("order", id));
        }
        let ex = executor(ctx, &self.pool);
        let sql = format!(
            "SELECT id::text, customer, status, total, tracking, reason, refunded, payment_token, charge_id, to_char(created_at AT TIME ZONE 'UTC', {TS}) FROM checkout_orders WHERE id = $1::uuid{}",
            if lock { " FOR UPDATE" } else { "" }
        );
        let row = ex.query_opt(&sql, &[&id]).await.map_db()?.ok_or_else(|| Error::not_found("order", id))?;
        let mut r = Record {
            order: Order {
                id: row.get(0).map_db()?,
                customer: row.get(1).map_db()?,
                status: row.get(2).map_db()?,
                total: row.get(3).map_db()?,
                tracking: row.get(4).map_db()?,
                reason: row.get(5).map_db()?,
                refunded: row.get(6).map_db()?,
                created_at: row.get(9).map_db()?,
                ..Order::default()
            },
            payment_token: row.get(7).map_db()?,
            charge_id: row.get(8).map_db()?,
        };
        for row in ex.query("SELECT sku, qty, price FROM checkout_lines WHERE order_id = $1::uuid ORDER BY sku", &[&id]).await.map_db()? {
            r.order.lines.push(Line { sku: row.get(0).map_db()?, qty: row.get(1).map_db()?, price: row.get(2).map_db()? });
        }
        let steps = format!("SELECT status, note, to_char(at AT TIME ZONE 'UTC', {TS}) FROM checkout_steps WHERE order_id = $1::uuid ORDER BY id");
        for row in ex.query(&steps, &[&id]).await.map_db()? {
            r.order.steps.push(Step { status: row.get(0).map_db()?, note: row.get(1).map_db()?, at: row.get(2).map_db()? });
        }
        Ok(r)
    }

    async fn step(&self, ctx: &Ctx, id: &str, status: &str, note: &str) -> Result<()> {
        executor(ctx, &self.pool)
            .execute("INSERT INTO checkout_steps (order_id, status, note) VALUES ($1::uuid, $2, $3)", &[&id, &status, &note])
            .await
            .map_db()?;
        Ok(())
    }
}

impl Orders for PgOrders {
    async fn create(&self, ctx: &Ctx, r: &Record, note: &str) -> Result<Order> {
        let ex = executor(ctx, &self.pool);
        let o = &r.order;
        let id: String = ex
            .query_one(
                "INSERT INTO checkout_orders (customer, status, total, payment_token) VALUES ($1, $2, $3, $4) RETURNING id::text",
                &[&o.customer, &o.status, &o.total, &r.payment_token],
            )
            .await
            .map_db()?
            .get(0)
            .map_db()?;
        for l in &o.lines {
            ex.execute("INSERT INTO checkout_lines (order_id, sku, qty, price) VALUES ($1::uuid, $2, $3, $4)", &[&id, &l.sku, &l.qty, &l.price])
                .await
                .map_db()?;
        }
        self.step(ctx, &id, &o.status, note).await?;
        Ok(self.read(ctx, &id, false).await?.order)
    }

    async fn get(&self, ctx: &Ctx, id: &str) -> Result<Record> {
        self.read(ctx, id, false).await
    }

    async fn lock(&self, ctx: &Ctx, id: &str) -> Result<Record> {
        if !in_tx(ctx) {
            return Err(Error::internal_msg("lock needs a transaction"));
        }
        self.read(ctx, id, true).await
    }

    async fn save(&self, ctx: &Ctx, r: &Record, note: &str) -> Result<()> {
        let o = &r.order;
        executor(ctx, &self.pool)
            .execute(
                "UPDATE checkout_orders SET status = $2, tracking = $3, reason = $4, refunded = $5, charge_id = $6 WHERE id = $1::uuid",
                &[&o.id, &o.status, &o.tracking, &o.reason, &o.refunded, &r.charge_id],
            )
            .await
            .map_db()?;
        self.step(ctx, &o.id, &o.status, note).await
    }

    async fn stale(&self, ctx: &Ctx, before: SystemTime, limit: usize) -> Result<Vec<String>> {
        let n = i64::try_from(limit).unwrap_or(100);
        let rows = executor(ctx, &self.pool)
            .query(
                "SELECT id::text FROM checkout_orders WHERE status = $1 AND created_at < $2::timestamptz ORDER BY created_at LIMIT $3",
                &[&PENDING, &encoding::rfc3339(before), &n],
            )
            .await
            .map_db()?;
        rows.iter().map(|r| r.get(0).map_db()).collect()
    }
}

/// Writes the events to the transactional outbox.
#[derive(Clone, Debug)]
pub struct PgEvents {
    /// The pool; the transaction comes from the context.
    pub pool: Pool,
}

impl Events for PgEvents {
    async fn placed(&self, ctx: &Ctx, e: &OrderPlaced) -> Result<()> {
        outbox::add(ctx, &self.pool, ORDER_PLACED, &e.order_id, e).await
    }
    async fn paid(&self, ctx: &Ctx, e: &OrderPaid) -> Result<()> {
        outbox::add(ctx, &self.pool, ORDER_PAID, &e.order_id, e).await
    }
    async fn refund_due(&self, ctx: &Ctx, e: &RefundDue) -> Result<()> {
        outbox::add(ctx, &self.pool, REFUND_DUE, &e.order_id, e).await
    }
    async fn updated(&self, ctx: &Ctx, e: &OrderUpdated) -> Result<()> {
        outbox::add(ctx, &self.pool, ORDER_UPDATED, &e.order_id, e).await
    }
}
