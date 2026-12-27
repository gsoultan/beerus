//! The checkout's domain types, which are also its DTOs. Money is integer
//! minor units.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::LazyLock;

use kakarot::middleware::{Keyed, Validate};
use kakarot::{Code, Error, HttpRequest, Result, Schema};
use kinetio_http::json::{FromJson, ToJson};
use kinetio_http::protobuf::Message;

/// Not enough stock for an order (HTTP 409).
pub static OUT_OF_STOCK: LazyLock<Code> = LazyLock::new(|| Code::new("out_of_stock"));
/// The payment provider declined the card.
pub static DECLINED: LazyLock<Code> = LazyLock::new(|| Code::new("payment_declined"));

/// Waiting for payment.
pub const PENDING: &str = "pending";
/// Paid, waiting for shipment.
pub const PAID: &str = "paid";
/// On its way.
pub const SHIPPED: &str = "shipped";
/// Cancelled; the stock went back.
pub const CANCELLED: &str = "cancelled";

/// A product and its stock.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Product {
    /// Its key.
    #[proto(1)]
    pub sku: String,
    /// What it is called.
    #[proto(2)]
    pub name: String,
    /// Per unit.
    #[proto(3)]
    pub price: i64,
    /// Units left.
    #[proto(4)]
    pub stock: i64,
}

/// Puts a product in the catalog.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct AddProduct {
    /// Its key.
    #[proto(1)]
    pub sku: String,
    /// What it is called.
    #[proto(2)]
    pub name: String,
    /// Per unit.
    #[proto(3)]
    pub price: i64,
    /// Units in stock.
    #[proto(4)]
    pub stock: i64,
}

impl Validate for AddProduct {
    fn validate(&self) -> Result<()> {
        let mut fields = Vec::new();
        if self.sku.is_empty() {
            fields.push(("sku", "required"));
        }
        if self.name.is_empty() {
            fields.push(("name", "required"));
        }
        if self.price <= 0 {
            fields.push(("price", "must be positive"));
        }
        if self.stock < 0 {
            fields.push(("stock", "must not be negative"));
        }
        if fields.is_empty() {
            return Ok(());
        }
        Err(Error::invalid("invalid product", fields))
    }
}

/// Reads a product.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct GetProduct {
    /// Which.
    #[proto(1)]
    #[http(path = "sku")]
    pub sku: String,
}

/// What the customer asks for.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Item {
    /// The product.
    #[proto(1)]
    pub sku: String,
    /// How many.
    #[proto(2)]
    pub qty: i64,
}

/// An item with the price it was reserved at.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Line {
    /// The product.
    #[proto(1)]
    pub sku: String,
    /// How many.
    #[proto(2)]
    pub qty: i64,
    /// Per unit, when reserved.
    #[proto(3)]
    pub price: i64,
}

/// One entry of an order's timeline.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Step {
    /// The status it moved to.
    #[proto(1)]
    pub status: String,
    /// What happened.
    #[proto(2)]
    pub note: String,
    /// When, RFC 3339.
    #[proto(3)]
    pub at: String,
}

/// An order as the customer sees it.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Order {
    /// Its id.
    #[proto(1)]
    pub id: String,
    /// Who ordered.
    #[proto(2)]
    pub customer: String,
    /// `pending`, `paid`, `shipped` or `cancelled`.
    #[proto(3)]
    pub status: String,
    /// The sum of the lines.
    #[proto(4)]
    pub total: i64,
    /// What was ordered.
    #[proto(5)]
    pub lines: Vec<Line>,
    /// The shipment, once shipped.
    #[proto(6)]
    pub tracking: String,
    /// Why it was cancelled.
    #[proto(7)]
    pub reason: String,
    /// Whether a late charge was refunded.
    #[proto(8)]
    pub refunded: bool,
    /// The timeline.
    #[proto(9)]
    pub steps: Vec<Step>,
    /// When, RFC 3339.
    #[proto(10)]
    pub created_at: String,
}

/// An order with what only the back office sees. It never leaves the
/// service.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Record {
    /// The order.
    pub order: Order,
    /// The token the provider charges.
    pub payment_token: String,
    /// The provider's charge, once charged.
    pub charge_id: String,
}

/// The input to place an order.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct PlaceOrder {
    /// Who orders.
    #[proto(1)]
    pub customer: String,
    /// What.
    #[proto(2)]
    pub items: Vec<Item>,
    /// What the provider charges.
    #[proto(3)]
    pub payment_token: String,
    /// The same key returns the first order instead of placing another.
    #[proto(4)]
    #[http(header = "Idempotency-Key")]
    pub key: String,
}

impl Validate for PlaceOrder {
    fn validate(&self) -> Result<()> {
        let mut fields: Vec<(String, String)> = Vec::new();
        let mut field = |k: String, v: &str| fields.push((k, v.to_owned()));
        if self.customer.is_empty() {
            field("customer".into(), "required");
        }
        if self.payment_token.is_empty() {
            field("payment_token".into(), "required");
        }
        if self.items.is_empty() {
            field("items".into(), "at least one item");
        }
        if self.items.len() > 50 {
            field("items".into(), "at most 50 items");
        }
        let mut seen = BTreeSet::new();
        for (i, it) in self.items.iter().enumerate() {
            if it.sku.is_empty() {
                field(format!("items[{i}].sku"), "required");
            } else if !seen.insert(it.sku.as_str()) {
                field(format!("items[{i}].sku"), "listed twice");
            }
            if !(1..=1000).contains(&it.qty) {
                field(format!("items[{i}].qty"), "must be between 1 and 1000");
            }
        }
        if fields.is_empty() {
            return Ok(());
        }
        Err(Error::invalid("invalid order", fields))
    }
}

impl Keyed for PlaceOrder {
    /// Scoped to the customer.
    fn idempotency_key(&self) -> Cow<'_, str> {
        if self.key.is_empty() {
            return Cow::Borrowed("");
        }
        Cow::Owned(format!("{}/{}", self.customer, self.key))
    }
}

/// Reads an order with its timeline.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct GetOrder {
    /// Which.
    #[proto(1)]
    #[http(path = "id")]
    pub id: String,
}

/// Cancels an order still waiting for payment.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct CancelOrder {
    /// Which.
    #[proto(1)]
    #[http(path = "id")]
    pub id: String,
}

/// `order.placed`.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct OrderPlaced {
    /// The order.
    #[proto(1)]
    pub order_id: String,
}

/// `order.paid`.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct OrderPaid {
    /// The order.
    #[proto(1)]
    pub order_id: String,
}

/// `order.refund_due`: a charge landed on a cancelled order.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct RefundDue {
    /// The order.
    #[proto(1)]
    pub order_id: String,
    /// The charge to return.
    #[proto(2)]
    pub charge_id: String,
    /// How much.
    #[proto(3)]
    pub amount: i64,
}

/// `order.updated`: anything the customer should hear about.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct OrderUpdated {
    /// The order.
    #[proto(1)]
    pub order_id: String,
    /// Whose.
    #[proto(2)]
    pub customer: String,
    /// Its status now.
    #[proto(3)]
    pub status: String,
    /// What happened.
    #[proto(4)]
    pub note: String,
}

/// What a handler did.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Handled {
    /// The message was a repeat, or no longer applied.
    #[proto(1)]
    pub skipped: bool,
}
