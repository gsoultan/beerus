//! One type per business operation, plus the ports those operations need.
//! Ports live here, next to their consumer, so the dependency arrow points
//! inward: `data` implements `usecase`, never the reverse.

use std::rc::Rc;

use kakarot::{within, Ctx, Messages, Page, Result, TxManager, Usecase};

use crate::domain::{self, Notified, Order, STATUS_PLACED};

/// The port the order usecases persist through.
#[allow(async_fn_in_trait)]
pub trait OrderRepository {
    /// Insert `o` and its items, filling in its id and creation time.
    async fn create(&self, ctx: &Ctx, o: &mut Order) -> Result<()>;
    /// One order with its items.
    async fn get(&self, ctx: &Ctx, id: &str) -> Result<Order>;
    /// A page of a customer's orders, without items.
    async fn list_by_customer(&self, ctx: &Ctx, customer_id: &str, cursor: &str, limit: usize) -> Result<Page<Order>>;
}

/// The port for domain events. The data layer writes them to the
/// transactional outbox, so an event exists only if the transaction
/// commits.
#[allow(async_fn_in_trait)]
pub trait Events {
    /// An order was placed.
    async fn order_placed(&self, ctx: &Ctx, o: &Order) -> Result<()>;
}

/// The port for telling customers about their orders (mail, push, ...).
#[allow(async_fn_in_trait)]
pub trait Notifier {
    /// Tell the customer `o` was placed.
    async fn order_placed(&self, ctx: &Ctx, o: &Order) -> Result<()>;
}

/// Creates an order, its items and its event in one transaction.
pub struct PlaceOrder<R, E> {
    /// Where orders go.
    pub orders: Rc<R>,
    /// Where events go.
    pub events: Rc<E>,
    /// The transaction.
    pub tx: Rc<dyn TxManager>,
}

impl<R: OrderRepository, E: Events> Usecase<domain::PlaceOrder, Order> for PlaceOrder<R, E> {
    async fn execute(&self, ctx: Ctx, input: domain::PlaceOrder) -> Result<Order> {
        let mut o = Order { customer_id: input.customer_id, status: STATUS_PLACED.into(), items: input.items, ..Order::default() };
        within(&*self.tx, ctx, async |ctx: Ctx| {
            self.orders.create(&ctx, &mut o).await?;
            self.events.order_placed(&ctx, &o).await // same transaction
        })
        .await?;
        Ok(o)
    }
}

/// Reads one order.
pub struct GetOrder<R> {
    /// Where orders are.
    pub orders: Rc<R>,
}

impl<R: OrderRepository> Usecase<domain::GetOrder, Order> for GetOrder<R> {
    async fn execute(&self, ctx: Ctx, input: domain::GetOrder) -> Result<Order> {
        self.orders.get(&ctx, &input.id).await
    }
}

/// One page of a customer's orders.
pub struct ListOrders<R> {
    /// Where orders are.
    pub orders: Rc<R>,
}

impl<R: OrderRepository> Usecase<domain::ListOrders, Page<Order>> for ListOrders<R> {
    async fn execute(&self, ctx: Ctx, input: domain::ListOrders) -> Result<Page<Order>> {
        let limit = usize::try_from(input.page.size(20, 100)).unwrap_or(20);
        self.orders.list_by_customer(&ctx, &input.customer_id, &input.page.cursor, limit).await
    }
}

/// Streams all of a customer's orders, page by page, so memory stays flat
/// however many there are.
pub struct ExportOrders<R> {
    /// Where orders are.
    pub orders: Rc<R>,
}

impl<R: OrderRepository + 'static> ExportOrders<R> {
    /// The stream.
    pub fn stream(&self, ctx: Ctx, input: domain::ExportOrders) -> Messages<Order> {
        let orders = self.orders.clone();
        Messages::generate(async move |y| {
            let mut cursor = String::new();
            loop {
                let page = orders.list_by_customer(&ctx, &input.customer_id, &cursor, 100).await?;
                for o in page.items {
                    y.send(o).await;
                }
                if page.next.is_empty() {
                    return Ok(());
                }
                cursor = page.next;
            }
        })
    }
}

/// Reacts to `order.placed`. Events arrive at least once, so the notifier
/// must tolerate a repeat.
pub struct NotifyOrderPlaced<N> {
    /// Who tells the customer.
    pub notifier: Rc<N>,
}

impl<N: Notifier> Usecase<Order, Notified> for NotifyOrderPlaced<N> {
    async fn execute(&self, ctx: Ctx, o: Order) -> Result<Notified> {
        self.notifier.order_placed(&ctx, &o).await?;
        Ok(Notified { order_id: o.id })
    }
}
