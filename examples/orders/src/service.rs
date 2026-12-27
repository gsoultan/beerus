//! The API of the order bounded context. It composes usecases and is where
//! authorization belongs; it knows nothing of HTTP or SQL. The
//! `#[kakarot::service]` macro writes the endpoints and the HTTP, gRPC and
//! queue bindings from the trait.

use kakarot::{Ctx, Messages, Page, Result, Usecase};

use crate::domain::{ExportOrders, GetOrder, ListOrders, Notified, Order, PlaceOrder};
use crate::usecase::{self, Events, Notifier, OrderRepository};

/// The contract endpoints and routes are generated from.
#[kakarot::service("order")]
pub trait OrderService {
    /// Place an order.
    #[http("POST /orders")]
    #[grpc]
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order>;

    /// Read one order.
    #[http("GET /orders/{id}")]
    #[grpc]
    async fn get_order(&self, ctx: Ctx, input: GetOrder) -> Result<Order>;

    /// One page of a customer's orders.
    #[http("GET /orders")]
    #[grpc]
    async fn list_orders(&self, ctx: Ctx, input: ListOrders) -> Result<Page<Order>>;

    /// All of a customer's orders, as a stream.
    #[http("GET /orders/export")]
    #[grpc]
    fn export_orders(&self, ctx: Ctx, input: ExportOrders) -> Messages<Order>;

    /// Handles the `order.placed` event from the outbox.
    #[queue("order.placed")]
    async fn notify_order_placed(&self, ctx: Ctx, input: Order) -> Result<Notified>;
}

/// The order service: the usecases it composes.
pub struct Orders<R, E, N> {
    /// Placing.
    pub place: usecase::PlaceOrder<R, E>,
    /// Reading.
    pub get: usecase::GetOrder<R>,
    /// Listing.
    pub list: usecase::ListOrders<R>,
    /// Exporting.
    pub export: usecase::ExportOrders<R>,
    /// Notifying.
    pub notify: usecase::NotifyOrderPlaced<N>,
}

impl<R: OrderRepository + 'static, E: Events, N: Notifier> OrderService for Orders<R, E, N> {
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order> {
        self.place.execute(ctx, input).await
    }
    async fn get_order(&self, ctx: Ctx, input: GetOrder) -> Result<Order> {
        self.get.execute(ctx, input).await
    }
    async fn list_orders(&self, ctx: Ctx, input: ListOrders) -> Result<Page<Order>> {
        self.list.execute(ctx, input).await
    }
    fn export_orders(&self, ctx: Ctx, input: ExportOrders) -> Messages<Order> {
        self.export.stream(ctx, input)
    }
    async fn notify_order_placed(&self, ctx: Ctx, input: Order) -> Result<Notified> {
        self.notify.execute(ctx, input).await
    }
}
