//! The checkout's rules and the ports they need. Nothing here knows a
//! database, HTTP or a broker.
//!
//! The asynchronous usecases each handle an event. Messages arrive at
//! least once and in no guaranteed order, so every handler
//!
//! 1. checks the order's status first and does nothing on a repeat,
//! 2. calls the outside system without holding a transaction,
//! 3. then locks the order, checks the status again and records the
//!    result together with the next event.
//!
//! Returning an error asks for the message to be delivered again.

use std::rc::Rc;
use std::time::{Duration, SystemTime};

use kakarot::{within, Ctx, Error, Result, TxManager, Usecase};

use crate::domain::{
    self, Handled, Item, Line, Order, OrderPaid, OrderPlaced, OrderUpdated, Product, Record, RefundDue, CANCELLED, DECLINED, PAID,
    PENDING, SHIPPED,
};

/// The product and stock port.
#[allow(async_fn_in_trait)]
pub trait Catalog {
    /// Add a product.
    async fn add(&self, ctx: &Ctx, p: Product) -> Result<Product>;
    /// One product with its current stock.
    async fn get(&self, ctx: &Ctx, sku: &str) -> Result<Product>;
    /// Take the items out of stock and return them priced. Products are
    /// locked in SKU order, so two orders for the same products wait for
    /// each other instead of deadlocking. Needs a transaction.
    async fn reserve(&self, ctx: &Ctx, items: &[Item]) -> Result<Vec<Line>>;
    /// Put reserved lines back in stock.
    async fn release(&self, ctx: &Ctx, lines: &[Line]) -> Result<()>;
}

/// The order port.
#[allow(async_fn_in_trait)]
pub trait Orders {
    /// Store a new order, with `note` as the first step of its timeline.
    async fn create(&self, ctx: &Ctx, r: &Record, note: &str) -> Result<Order>;
    /// An order with its lines and timeline.
    async fn get(&self, ctx: &Ctx, id: &str) -> Result<Record>;
    /// [`Orders::get`], holding the row until the transaction in `ctx`
    /// ends. Every status change goes through it, so a request and a
    /// handler can never both change the same order.
    async fn lock(&self, ctx: &Ctx, id: &str) -> Result<Record>;
    /// Write the status fields and add `note` to the timeline.
    async fn save(&self, ctx: &Ctx, r: &Record, note: &str) -> Result<()>;
    /// Pending orders created before `before`.
    async fn stale(&self, ctx: &Ctx, before: SystemTime, limit: usize) -> Result<Vec<String>>;
}

/// The port for domain events (the transactional outbox).
#[allow(async_fn_in_trait)]
pub trait Events {
    /// `order.placed`.
    async fn placed(&self, ctx: &Ctx, e: &OrderPlaced) -> Result<()>;
    /// `order.paid`.
    async fn paid(&self, ctx: &Ctx, e: &OrderPaid) -> Result<()>;
    /// `order.refund_due`.
    async fn refund_due(&self, ctx: &Ctx, e: &RefundDue) -> Result<()>;
    /// `order.updated`.
    async fn updated(&self, ctx: &Ctx, e: &OrderUpdated) -> Result<()>;
}

/// The payment provider. Both calls are idempotent on its side: `charge`
/// by key, `refund` by charge. A declined card answers
/// [`DECLINED`]; an outage answers unavailable.
#[allow(async_fn_in_trait)]
pub trait Payments {
    /// Take `amount` with `token`; returns the charge id.
    async fn charge(&self, ctx: &Ctx, key: &str, token: &str, amount: i64) -> Result<String>;
    /// Return a charge.
    async fn refund(&self, ctx: &Ctx, charge_id: &str) -> Result<()>;
}

/// Books shipments, idempotently per order.
#[allow(async_fn_in_trait)]
pub trait Warehouse {
    /// Book; returns the tracking number.
    async fn ship(&self, ctx: &Ctx, o: &Order) -> Result<String>;
}

/// Tells the customer.
#[allow(async_fn_in_trait)]
pub trait Notifier {
    /// Tell them.
    async fn notify(&self, ctx: &Ctx, e: &OrderUpdated) -> Result<()>;
}

/// The implementations of every port, chosen once.
pub trait Ports: 'static {
    /// Products.
    type Catalog: Catalog;
    /// Orders.
    type Orders: Orders;
    /// Events.
    type Events: Events;
    /// The payment provider.
    type Payments: Payments;
    /// The warehouse.
    type Warehouse: Warehouse;
    /// The notifier.
    type Notifier: Notifier;
}

/// What the usecases share.
pub struct Deps<P: Ports> {
    /// Products.
    pub catalog: Rc<P::Catalog>,
    /// Orders.
    pub orders: Rc<P::Orders>,
    /// Events.
    pub events: Rc<P::Events>,
    /// The payment provider.
    pub payments: Rc<P::Payments>,
    /// The warehouse.
    pub warehouse: Rc<P::Warehouse>,
    /// The notifier.
    pub notifier: Rc<P::Notifier>,
    /// The transaction.
    pub tx: Rc<dyn TxManager>,
}

fn updated(o: &Order, note: &str) -> OrderUpdated {
    OrderUpdated { order_id: o.id.clone(), customer: o.customer.clone(), status: o.status.clone(), note: note.into() }
}

/// The compensation for placing an order: return the stock and mark the
/// order cancelled. Call it on a record returned by `lock`.
async fn cancel<P: Ports>(d: &Deps<P>, ctx: &Ctx, mut r: Record, reason: &str) -> Result<Record> {
    d.catalog.release(ctx, &r.order.lines).await?;
    r.order.status = CANCELLED.into();
    r.order.reason = reason.into();
    d.orders.save(ctx, &r, &format!("{reason}, stock released")).await?;
    d.events.updated(ctx, &updated(&r.order, reason)).await?;
    Ok(r)
}

/// Puts a product in the catalog.
pub struct AddProduct<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<domain::AddProduct, Product> for AddProduct<P> {
    async fn execute(&self, ctx: Ctx, input: domain::AddProduct) -> Result<Product> {
        self.0.catalog.add(&ctx, Product { sku: input.sku, name: input.name, price: input.price, stock: input.stock }).await
    }
}

/// Reads a product and its stock.
pub struct GetProduct<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<domain::GetProduct, Product> for GetProduct<P> {
    async fn execute(&self, ctx: Ctx, input: domain::GetProduct) -> Result<Product> {
        self.0.catalog.get(&ctx, &input.sku).await
    }
}

/// The part of a checkout the customer waits for. In one transaction it
/// reserves the stock, stores the order as pending and records
/// `order.placed`. It never calls the payment provider: that is slow and
/// can fail, so it happens afterwards, driven by the event.
pub struct PlaceOrder<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<domain::PlaceOrder, Order> for PlaceOrder<P> {
    async fn execute(&self, ctx: Ctx, input: domain::PlaceOrder) -> Result<Order> {
        let d = &self.0;
        within(&*d.tx, ctx, async |ctx: Ctx| {
            let lines = d.catalog.reserve(&ctx, &input.items).await?;
            let total = lines.iter().map(|l| l.price * l.qty).sum();
            let order = Order { customer: input.customer.clone(), status: PENDING.into(), total, lines, ..Order::default() };
            let r = Record { order, payment_token: input.payment_token.clone(), charge_id: String::new() };
            let o = d.orders.create(&ctx, &r, "order received, stock reserved").await?;
            d.events.placed(&ctx, &OrderPlaced { order_id: o.id.clone() }).await?;
            Ok(o)
        })
        .await
    }
}

/// Reads an order and its timeline; callers poll it to follow the
/// asynchronous steps.
pub struct GetOrder<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<domain::GetOrder, Order> for GetOrder<P> {
    async fn execute(&self, ctx: Ctx, input: domain::GetOrder) -> Result<Order> {
        Ok(self.0.orders.get(&ctx, &input.id).await?.order)
    }
}

/// Cancels an order still waiting for payment. It may run while the
/// payment handler is in the provider call; the row lock decides who goes
/// first, and the handler copes with either outcome.
pub struct CancelOrder<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<domain::CancelOrder, Order> for CancelOrder<P> {
    async fn execute(&self, ctx: Ctx, input: domain::CancelOrder) -> Result<Order> {
        let d = &self.0;
        within(&*d.tx, ctx, async |ctx: Ctx| {
            let r = d.orders.lock(&ctx, &input.id).await?;
            match r.order.status.as_str() {
                CANCELLED => Ok(r.order), // a repeated request
                PENDING => Ok(cancel(d, &ctx, r, "cancelled by customer").await?.order),
                other => Err(Error::conflict(format!("order is already {other} and cannot be cancelled"))),
            }
        })
        .await
    }
}

/// Handles `order.placed`: takes the payment.
pub struct ChargePayment<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<OrderPlaced, Handled> for ChargePayment<P> {
    async fn execute(&self, ctx: Ctx, input: OrderPlaced) -> Result<Handled> {
        let d = &self.0;
        let r = d.orders.get(&ctx, &input.order_id).await?;
        if r.order.status != PENDING {
            return Ok(Handled { skipped: true });
        }
        // The order id is the provider's idempotency key: a redelivered
        // message gets the first charge back instead of charging twice.
        let (charge_id, declined) = match d.payments.charge(&ctx, &r.order.id, &r.payment_token, r.order.total).await {
            Ok(id) => (id, false),
            Err(e) if e.is(*DECLINED) => (String::new(), true),
            Err(e) => return Err(e), // an outage: deliver it again later
        };
        within(&*d.tx, ctx, async |ctx: Ctx| {
            let mut r = d.orders.lock(&ctx, &input.order_id).await?;
            let pending = r.order.status == PENDING;
            if declined {
                if pending {
                    cancel(d, &ctx, r, "payment declined").await?;
                }
                return Ok(Handled::default());
            }
            if pending {
                r.order.status = PAID.into();
                r.charge_id = charge_id;
                d.orders.save(&ctx, &r, "payment approved").await?;
                d.events.paid(&ctx, &OrderPaid { order_id: r.order.id.clone() }).await?;
                d.events.updated(&ctx, &updated(&r.order, "payment approved")).await?;
            } else if r.order.status == CANCELLED && r.charge_id.is_empty() {
                // Cancelled while the provider was working. The money was
                // taken, so it has to go back.
                r.charge_id = charge_id.clone();
                d.orders.save(&ctx, &r, "payment arrived after cancellation, refund requested").await?;
                d.events.refund_due(&ctx, &RefundDue { order_id: r.order.id.clone(), charge_id, amount: r.order.total }).await?;
            }
            Ok(Handled::default()) // otherwise a repeat already recorded
        })
        .await
    }
}

/// Handles `order.paid`: books the shipment.
pub struct ShipOrder<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<OrderPaid, Handled> for ShipOrder<P> {
    async fn execute(&self, ctx: Ctx, input: OrderPaid) -> Result<Handled> {
        let d = &self.0;
        let r = d.orders.get(&ctx, &input.order_id).await?;
        if r.order.status != PAID {
            return Ok(Handled { skipped: true });
        }
        let tracking = d.warehouse.ship(&ctx, &r.order).await?;
        within(&*d.tx, ctx, async |ctx: Ctx| {
            let mut r = d.orders.lock(&ctx, &input.order_id).await?;
            if r.order.status != PAID {
                return Ok(Handled { skipped: true });
            }
            r.order.status = SHIPPED.into();
            r.order.tracking.clone_from(&tracking);
            let note = format!("shipped, tracking {tracking}");
            d.orders.save(&ctx, &r, &note).await?;
            d.events.updated(&ctx, &updated(&r.order, &note)).await?;
            Ok(Handled::default())
        })
        .await
    }
}

/// Handles `order.refund_due`: returns a charge.
pub struct RefundPayment<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<RefundDue, Handled> for RefundPayment<P> {
    async fn execute(&self, ctx: Ctx, input: RefundDue) -> Result<Handled> {
        let d = &self.0;
        if d.orders.get(&ctx, &input.order_id).await?.order.refunded {
            return Ok(Handled { skipped: true });
        }
        d.payments.refund(&ctx, &input.charge_id).await?;
        within(&*d.tx, ctx, async |ctx: Ctx| {
            let mut r = d.orders.lock(&ctx, &input.order_id).await?;
            if r.order.refunded {
                return Ok(Handled { skipped: true });
            }
            r.order.refunded = true;
            d.orders.save(&ctx, &r, "payment refunded").await?;
            d.events.updated(&ctx, &updated(&r.order, "payment refunded")).await?;
            Ok(Handled::default())
        })
        .await
    }
}

/// Handles `order.updated`: tells the customer.
pub struct NotifyCustomer<P: Ports>(pub Rc<Deps<P>>);

impl<P: Ports> Usecase<OrderUpdated, Handled> for NotifyCustomer<P> {
    async fn execute(&self, ctx: Ctx, input: OrderUpdated) -> Result<Handled> {
        self.0.notifier.notify(&ctx, &input).await?;
        Ok(Handled::default())
    }
}

/// A scheduled job, not a handler: cancels orders still pending after the
/// payment window, because their payment event may be stuck behind a
/// provider outage. If the charge goes through later, [`ChargePayment`]
/// finds the order cancelled and requests a refund.
pub struct ExpireOrders<P: Ports> {
    /// The ports.
    pub deps: Rc<Deps<P>>,
    /// The payment window.
    pub after: Duration,
    /// The clock.
    pub now: Rc<dyn Fn() -> SystemTime>,
}

impl<P: Ports> ExpireOrders<P> {
    /// Cancel the expired orders and report how many.
    ///
    /// # Errors
    /// The first failure; orders cancelled before it stay cancelled.
    pub async fn run(&self, ctx: &Ctx) -> Result<usize> {
        let d = &self.deps;
        let before = (self.now)().checked_sub(self.after).unwrap_or(SystemTime::UNIX_EPOCH);
        let mut expired = 0;
        for id in d.orders.stale(ctx, before, 100).await? {
            let done = within(&*d.tx, ctx.clone(), async |ctx: Ctx| {
                let r = d.orders.lock(&ctx, &id).await?;
                if r.order.status != PENDING {
                    return Ok(false); // paid or cancelled since the scan
                }
                cancel(d, &ctx, r, "payment timed out").await?;
                Ok(true)
            })
            .await?;
            expired += usize::from(done);
        }
        Ok(expired)
    }
}
