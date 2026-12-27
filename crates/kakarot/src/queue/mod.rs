//! Message consumers on the same typed endpoints as HTTP and gRPC. A
//! broker is anything that implements [`Subscriber`]; [`Memory`] is an
//! in-process one for tests, development and single-process events.
//!
//! ```ignore
//! const ORDER_PLACED: Topic<Order> = Topic::new("order.placed");
//!
//! let c = Consumer::new("billing", broker).middleware(&[middleware::default(log, minute)]);
//! c.handle(ORDER_PLACED, "ChargeOrder", eps.charge_order);
//! app.server(c);
//! ```
//!
//! Delivery is at least once: make handlers idempotent.

mod consumer;
mod memory;

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;

use kinetio_http::json::{self, FromJson, ToJson};

use crate::ctx::Ctx;
use crate::endpoint::BoxFuture;
use crate::error::{Code, Error, Result};

pub use consumer::Consumer;
pub use memory::Memory;

/// Names a message stream and fixes its payload type, so a producer and a
/// consumer cannot disagree about what the topic carries.
pub struct Topic<T> {
    name: &'static str,
    _payload: PhantomData<fn() -> T>,
}

impl<T> Clone for Topic<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Topic<T> {}

impl<T> fmt::Debug for Topic<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Topic({})", self.name)
    }
}

impl<T> fmt::Display for Topic<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name)
    }
}

impl<T> Topic<T> {
    /// The topic called `name`.
    #[must_use]
    pub const fn new(name: &'static str) -> Topic<T> {
        Topic { name, _payload: PhantomData }
    }

    /// Its name.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }
}

impl<T: ToJson> Topic<T> {
    /// A message for this topic.
    #[must_use]
    pub fn encode(&self, key: &str, payload: &T) -> Message {
        Message { topic: self.name.to_owned(), key: key.to_owned(), payload: json::to_vec(payload), ..Message::default() }
    }
}

impl<T: FromJson> Topic<T> {
    /// Read a message's payload as this topic's type.
    ///
    /// # Errors
    /// [`Code::INVALID`] for another topic's message or a payload that
    /// does not decode.
    pub fn decode(&self, m: &Message) -> Result<T> {
        if m.topic != self.name {
            return Err(Error::new(Code::INVALID, format!("message topic {} is not {}", m.topic, self.name)));
        }
        json::from_slice(&m.payload).map_err(|e| Error::new(Code::INVALID, "decode message").with_cause(e))
    }
}

/// One delivery from a broker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// The broker's id for it.
    pub id: String,
    /// The topic.
    pub topic: String,
    /// The partition or ordering key.
    pub key: String,
    /// The JSON payload.
    pub payload: Vec<u8>,
    /// Values beside the payload, such as a trace context; an adapter maps
    /// them to the broker's own headers.
    pub headers: BTreeMap<String, String>,
    /// Earlier failed deliveries, when the broker knows.
    pub attempts: i32,
}

/// Processes one message: `Ok` acknowledges it, an error asks the broker
/// to deliver it again.
#[derive(Clone)]
pub struct Handler(Rc<dyn Fn(Ctx, Message) -> BoxFuture<'static, Result<()>>>);

impl fmt::Debug for Handler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Handler")
    }
}

impl Handler {
    /// A handler from an async closure.
    pub fn new<F>(f: F) -> Handler
    where
        F: AsyncFn(Ctx, Message) -> Result<()> + 'static,
    {
        let f = Rc::new(f);
        Handler(Rc::new(move |ctx, m| {
            let f = f.clone();
            Box::pin(async move { f(ctx, m).await })
        }))
    }

    /// Handle `m`.
    pub fn call(&self, ctx: Ctx, m: Message) -> BoxFuture<'static, Result<()>> {
        (self.0)(ctx, m)
    }
}

/// The consuming side of a broker: deliver messages of `topic` to `h`
/// until `ctx` is cancelled, then return `Ok`.
pub trait Subscriber {
    /// Subscribe.
    fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>>;
}

/// The producing side of a broker.
pub trait Publisher {
    /// Publish `m` and wait for the broker to accept it.
    fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>>;
}

impl<S: Subscriber + ?Sized> Subscriber for Rc<S> {
    fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>> {
        (**self).subscribe(ctx, topic, h)
    }
}

impl<P: Publisher + ?Sized> Publisher for Rc<P> {
    fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>> {
        (**self).publish(ctx, m)
    }
}

#[cfg(test)]
mod tests;
