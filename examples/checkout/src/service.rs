//! The checkout's API. The synchronous and asynchronous sides are the same
//! kind of code: a queue handler is a service method like any other, with
//! the same middleware, logging and tests.

use std::rc::Rc;

use kakarot::{Ctx, Result, Usecase};

use crate::domain::{AddProduct, CancelOrder, GetOrder, GetProduct, Handled, Order, OrderPaid, OrderPlaced, OrderUpdated, PlaceOrder, Product, RefundDue};
use crate::usecase::{self, Deps, Ports};

/// The contract.
#[kakarot::service("checkout")]
pub trait CheckoutService {
    /// Put a product in the catalog.
    #[http("POST /products")]
    async fn add_product(&self, ctx: Ctx, input: AddProduct) -> Result<Product>;

    /// Read a product and its stock.
    #[http("GET /products/{sku}")]
    async fn get_product(&self, ctx: Ctx, input: GetProduct) -> Result<Product>;

    /// Place an order; it answers `pending` at once.
    #[http("POST /orders")]
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order>;

    /// Read an order and its timeline.
    #[http("GET /orders/{id}")]
    async fn get_order(&self, ctx: Ctx, input: GetOrder) -> Result<Order>;

    /// Cancel an order still waiting for payment.
    #[http("POST /orders/{id}/cancel")]
    async fn cancel_order(&self, ctx: Ctx, input: CancelOrder) -> Result<Order>;

    /// Take the payment.
    #[queue("order.placed")]
    async fn charge_payment(&self, ctx: Ctx, input: OrderPlaced) -> Result<Handled>;

    /// Book the shipment.
    #[queue("order.paid")]
    async fn ship_order(&self, ctx: Ctx, input: OrderPaid) -> Result<Handled>;

    /// Return a late charge.
    #[queue("order.refund_due")]
    async fn refund_payment(&self, ctx: Ctx, input: RefundDue) -> Result<Handled>;

    /// Tell the customer.
    #[queue("order.updated")]
    async fn notify_customer(&self, ctx: Ctx, input: OrderUpdated) -> Result<Handled>;
}

/// The checkout service: the usecases it composes.
pub struct Checkout<P: Ports> {
    add_product: usecase::AddProduct<P>,
    get_product: usecase::GetProduct<P>,
    place_order: usecase::PlaceOrder<P>,
    get_order: usecase::GetOrder<P>,
    cancel_order: usecase::CancelOrder<P>,
    charge: usecase::ChargePayment<P>,
    ship: usecase::ShipOrder<P>,
    refund: usecase::RefundPayment<P>,
    notify: usecase::NotifyCustomer<P>,
}

impl<P: Ports> Checkout<P> {
    /// Every usecase over the same ports.
    #[must_use]
    pub fn new(d: &Rc<Deps<P>>) -> Checkout<P> {
        Checkout {
            add_product: usecase::AddProduct(d.clone()),
            get_product: usecase::GetProduct(d.clone()),
            place_order: usecase::PlaceOrder(d.clone()),
            get_order: usecase::GetOrder(d.clone()),
            cancel_order: usecase::CancelOrder(d.clone()),
            charge: usecase::ChargePayment(d.clone()),
            ship: usecase::ShipOrder(d.clone()),
            refund: usecase::RefundPayment(d.clone()),
            notify: usecase::NotifyCustomer(d.clone()),
        }
    }
}

impl<P: Ports> CheckoutService for Checkout<P> {
    async fn add_product(&self, ctx: Ctx, input: AddProduct) -> Result<Product> {
        self.add_product.execute(ctx, input).await
    }
    async fn get_product(&self, ctx: Ctx, input: GetProduct) -> Result<Product> {
        self.get_product.execute(ctx, input).await
    }
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order> {
        self.place_order.execute(ctx, input).await
    }
    async fn get_order(&self, ctx: Ctx, input: GetOrder) -> Result<Order> {
        self.get_order.execute(ctx, input).await
    }
    async fn cancel_order(&self, ctx: Ctx, input: CancelOrder) -> Result<Order> {
        self.cancel_order.execute(ctx, input).await
    }
    async fn charge_payment(&self, ctx: Ctx, input: OrderPlaced) -> Result<Handled> {
        self.charge.execute(ctx, input).await
    }
    async fn ship_order(&self, ctx: Ctx, input: OrderPaid) -> Result<Handled> {
        self.ship.execute(ctx, input).await
    }
    async fn refund_payment(&self, ctx: Ctx, input: RefundDue) -> Result<Handled> {
        self.refund.execute(ctx, input).await
    }
    async fn notify_customer(&self, ctx: Ctx, input: OrderUpdated) -> Result<Handled> {
        self.notify.execute(ctx, input).await
    }
}
