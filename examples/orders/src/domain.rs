//! The domain types. They are also the DTOs: transport, endpoint, service,
//! usecase and the repository ports all pass them.

use std::borrow::Cow;

use kakarot::middleware::{Keyed, Validate};
use kakarot::{Error, HttpRequest, PageRequest, Result, Schema};
use kinetio_http::json::{FromJson, ToJson};
use kinetio_http::protobuf::Message;

/// An order that was placed.
pub const STATUS_PLACED: &str = "placed";

/// One product on an order.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct LineItem {
    /// The product.
    #[proto(1)]
    pub sku: String,
    /// How many.
    #[proto(2)]
    pub quantity: i32,
}

/// An order as the business sees it.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Order {
    /// Its id.
    #[proto(1)]
    pub id: String,
    /// Who placed it.
    #[proto(2)]
    pub customer_id: String,
    /// `placed` or `cancelled`.
    #[proto(3)]
    pub status: String,
    /// What was ordered; empty in lists.
    #[proto(4)]
    pub items: Vec<LineItem>,
    /// When, in RFC 3339.
    #[proto(5)]
    pub created_at: String,
}

/// The input to place an order.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct PlaceOrder {
    /// Who places it.
    #[proto(1)]
    pub customer_id: String,
    /// What they order.
    #[proto(2)]
    pub items: Vec<LineItem>,
    /// Makes a retried request safe: the same key replays the first
    /// response.
    #[proto(3)]
    #[http(header = "Idempotency-Key")]
    pub key: String,
}

impl Keyed for PlaceOrder {
    /// Scoped to the customer, so one customer cannot replay another's
    /// order.
    fn idempotency_key(&self) -> Cow<'_, str> {
        if self.key.is_empty() {
            return Cow::Borrowed("");
        }
        Cow::Owned(format!("{}/{}", self.customer_id, self.key))
    }
}

impl Validate for PlaceOrder {
    fn validate(&self) -> Result<()> {
        let mut fields: Vec<(String, String)> = Vec::new();
        if self.customer_id.is_empty() {
            fields.push(("customer_id".into(), "required".into()));
        }
        if self.items.is_empty() {
            fields.push(("items".into(), "at least one item".into()));
        }
        for (i, it) in self.items.iter().enumerate() {
            if it.sku.is_empty() {
                fields.push((format!("items[{i}].sku"), "required".into()));
            }
            if it.quantity <= 0 {
                fields.push((format!("items[{i}].quantity"), "must be positive".into()));
            }
        }
        if fields.is_empty() {
            return Ok(());
        }
        Err(Error::invalid("invalid order", fields))
    }
}

/// One customer's orders, a page at a time, oldest first.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct ListOrders {
    /// Whose.
    #[proto(1)]
    #[http(query = "customer_id")]
    pub customer_id: String,
    /// Which page.
    #[proto(2)]
    #[http(flatten)]
    pub page: PageRequest,
}

impl Validate for ListOrders {
    fn validate(&self) -> Result<()> {
        if self.customer_id.is_empty() {
            return Err(Error::invalid("customer_id is required", [("customer_id", "required")]));
        }
        Ok(())
    }
}

/// Every order of a customer, streamed.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct ExportOrders {
    /// Whose.
    #[proto(1)]
    #[http(query = "customer_id")]
    pub customer_id: String,
}

/// The input to read one order.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct GetOrder {
    /// Which.
    #[proto(1)]
    #[http(path = "id")]
    pub id: String,
}

/// The result of handling an `order.placed` event.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Notified {
    /// The order.
    #[proto(1)]
    pub order_id: String,
}
