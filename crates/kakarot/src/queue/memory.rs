use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use super::{Handler, Message, Publisher, Subscriber};
use crate::ctx::Ctx;
use crate::endpoint::BoxFuture;
use crate::error::{Code, Error, Result};

#[derive(Default)]
struct State {
    next: u64,
    subs: BTreeMap<String, BTreeMap<u64, Handler>>,
}

/// An in-process broker on one core. `publish` calls every handler
/// subscribed to the message's topic and returns the first error, so a
/// producer that retries (such as the outbox relay) gives at-least-once
/// delivery. Publishing to a topic nobody subscribes to fails with
/// [`Code::UNAVAILABLE`] instead of dropping the message. Clones share
/// the broker.
#[derive(Clone, Default)]
pub struct Memory(Rc<RefCell<State>>);

impl std::fmt::Debug for Memory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memory").field("topics", &self.0.borrow().subs.len()).finish()
    }
}

impl Memory {
    /// An empty broker.
    #[must_use]
    pub fn new() -> Memory {
        Memory::default()
    }

    /// How many handlers are subscribed to `topic`.
    #[must_use]
    pub fn subscribers(&self, topic: &str) -> usize {
        self.0.borrow().subs.get(topic).map_or(0, BTreeMap::len)
    }
}

impl Subscriber for Memory {
    fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let id = {
                let mut s = self.0.borrow_mut();
                let id = s.next;
                s.next += 1;
                s.subs.entry(topic.clone()).or_default().insert(id, h);
                id
            };
            ctx.done().await;
            if let Some(subs) = self.0.borrow_mut().subs.get_mut(&topic) {
                subs.remove(&id);
            }
            Ok(())
        })
    }
}

impl Publisher for Memory {
    fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let handlers: Vec<Handler> = self.0.borrow().subs.get(&m.topic).map(|s| s.values().cloned().collect()).unwrap_or_default();
            if handlers.is_empty() {
                return Err(Error::new(Code::UNAVAILABLE, format!("no subscriber for topic {}", m.topic)));
            }
            for h in handlers {
                h.call(ctx.clone(), m.clone()).await?;
            }
            Ok(())
        })
    }
}
