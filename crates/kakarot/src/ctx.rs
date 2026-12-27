//! [`Ctx`]: what Go's `context.Context` carries, for one core.
//!
//! A `Ctx` is cheap to clone and immutable: every `with_*` method returns a
//! child that sees everything its parent does. It carries
//!
//! * cancellation, from [`Ctx::with_cancel`] or a parent,
//! * a deadline, from [`Ctx::with_timeout`] or [`Ctx::with_deadline`],
//! * typed values, keyed by their type ([`Ctx::with_value`], [`Ctx::value`]).
//!
//! kakarot is thread-per-core, so a `Ctx` is `!Send`: it never leaves the
//! core that made it.

use std::any::{Any, TypeId};
use std::fmt;
use std::rc::Rc;
use std::time::{Duration, Instant};

use kinetio::future::{select, Either};
use kinetio::sync::CancellationToken;

use crate::error::{Code, Error};

/// The context of one call: cancellation, deadline and typed values.
#[derive(Clone)]
pub struct Ctx(Rc<Node>);

struct Node {
    parent: Option<Ctx>,
    kind: Kind,
}

enum Kind {
    Root,
    Value(TypeId, Rc<dyn Any>),
    Cancel(CancellationToken),
    Deadline(Instant),
    /// Values pass through; cancellation and deadlines of the parent do not.
    Detached,
}

/// Cancels the [`Ctx`] made with it, and every context derived from that one.
#[derive(Clone, Debug)]
pub struct Cancel(CancellationToken);

impl Cancel {
    /// Cancel the context. Calling it again does nothing.
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// Whether [`Cancel::cancel`] was called, here or on a parent.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }
}

impl Default for Ctx {
    fn default() -> Self {
        Ctx::background()
    }
}

impl fmt::Debug for Ctx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ctx")
            .field("deadline", &self.deadline())
            .field("cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Ctx {
    /// An empty context: never cancelled, no deadline, no values.
    #[must_use]
    pub fn background() -> Ctx {
        Ctx(Rc::new(Node {
            parent: None,
            kind: Kind::Root,
        }))
    }

    fn child(&self, kind: Kind) -> Ctx {
        Ctx(Rc::new(Node {
            parent: Some(self.clone()),
            kind,
        }))
    }

    /// A child carrying `value`, found again by [`Ctx::value`] with the
    /// same type. A later value of one type hides an earlier one.
    #[must_use]
    pub fn with_value<T: 'static>(&self, value: T) -> Ctx {
        self.child(Kind::Value(TypeId::of::<T>(), Rc::new(value)))
    }

    /// The nearest value of type `T`.
    #[must_use]
    pub fn value<T: 'static>(&self) -> Option<&T> {
        let want = TypeId::of::<T>();
        let mut node = &*self.0;
        loop {
            if let Kind::Value(id, v) = &node.kind {
                if *id == want {
                    return v.downcast_ref::<T>();
                }
            }
            node = &*node.parent.as_ref()?.0;
        }
    }

    /// A child that [`Cancel::cancel`] ends. It also ends when this context
    /// does.
    #[must_use]
    pub fn with_cancel(&self) -> (Ctx, Cancel) {
        let token = match self.token() {
            Some(parent) => parent.child_token(),
            None => CancellationToken::new(),
        };
        (self.child(Kind::Cancel(token.clone())), Cancel(token))
    }

    /// A child that ends at `deadline`, or earlier if this context does.
    #[must_use]
    pub fn with_deadline(&self, deadline: Instant) -> Ctx {
        self.child(Kind::Deadline(deadline))
    }

    /// A child that ends `timeout` from now, or earlier if this context does.
    #[must_use]
    pub fn with_timeout(&self, timeout: Duration) -> Ctx {
        self.with_deadline(Instant::now() + timeout)
    }

    /// A child with this context's values but none of its cancellation or
    /// deadline: for work that must finish even when the caller has gone,
    /// such as settling a record after a request was cancelled.
    #[must_use]
    pub fn without_cancel(&self) -> Ctx {
        self.child(Kind::Detached)
    }

    /// The nearest cancellation token, stopping at a detached node.
    fn token(&self) -> Option<CancellationToken> {
        let mut node = &*self.0;
        loop {
            match &node.kind {
                Kind::Cancel(t) => return Some(t.clone()),
                Kind::Detached => return None,
                _ => {}
            }
            node = &*node.parent.as_ref()?.0;
        }
    }

    /// The earliest deadline in force, if any.
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        let mut node = &*self.0;
        let mut best: Option<Instant> = None;
        loop {
            match &node.kind {
                Kind::Deadline(d) => best = Some(best.map_or(*d, |b| b.min(*d))),
                Kind::Detached => return best,
                _ => {}
            }
            match &node.parent {
                Some(p) => node = &*p.0,
                None => return best,
            }
        }
    }

    /// Whether the context was cancelled. A passed deadline counts too.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.err().is_some()
    }

    /// Why the context ended: [`Code::CANCELED`](crate::Code) when
    /// cancelled, [`Code::TIMEOUT`] when its deadline passed; `None` while
    /// it is live.
    #[must_use]
    pub fn err(&self) -> Option<Error> {
        if self.token().is_some_and(|t| t.is_cancelled()) {
            return Some(Error::new(Code::CANCELED, "context canceled"));
        }
        match self.deadline() {
            Some(d) if Instant::now() >= d => {
                Some(Error::new(Code::TIMEOUT, "context deadline exceeded"))
            }
            _ => None,
        }
    }

    /// Wait until the context ends. Never returns for a context that cannot
    /// end.
    pub async fn done(&self) {
        let token = self.token();
        let deadline = self.deadline();
        match (token, deadline) {
            (None, None) => std::future::pending::<()>().await,
            (Some(t), None) => t.cancelled().await,
            (None, Some(d)) => kinetio::time::sleep_until(d).await,
            (Some(t), Some(d)) => {
                let _ = select(t.cancelled(), kinetio::time::sleep_until(d)).await;
            }
        }
    }

    /// Run `fut` until it finishes or the context ends, whichever is first.
    ///
    /// # Errors
    /// The context's error when it ended first; `fut` is dropped.
    pub async fn run<F: std::future::Future>(&self, fut: F) -> Result<F::Output, Error> {
        if let Some(e) = self.err() {
            return Err(e);
        }
        match select(fut, self.done()).await {
            Either::Left(v) => Ok(v),
            Either::Right(()) => Err(self
                .err()
                .unwrap_or_else(|| Error::new(Code::CANCELED, "context canceled"))),
        }
    }

    /// Sleep for `d`, or less if the context ends first.
    ///
    /// # Errors
    /// The context's error when it ended first.
    pub async fn sleep(&self, d: Duration) -> Result<(), Error> {
        self.run(kinetio::time::sleep(d)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_typed_and_shadowed() {
        let ctx = Ctx::background().with_value(1u32).with_value("x");
        assert_eq!(ctx.value::<u32>(), Some(&1));
        assert_eq!(ctx.value::<&str>(), Some(&"x"));
        assert_eq!(ctx.value::<u64>(), None);
        let ctx = ctx.with_value(2u32);
        assert_eq!(ctx.value::<u32>(), Some(&2));
    }

    #[test]
    fn cancel_reaches_children_but_not_detached() {
        let (ctx, cancel) = Ctx::background().with_cancel();
        let (child, _) = ctx.with_value(5u8).with_cancel();
        let detached = child.without_cancel();
        assert!(!child.is_cancelled());
        cancel.cancel();
        assert!(child.is_cancelled());
        assert_eq!(child.err().map(|e| e.code), Some(Code::CANCELED));
        assert!(!detached.is_cancelled());
        assert_eq!(detached.value::<u8>(), Some(&5));
    }

    #[test]
    fn deadline_is_the_earliest() {
        let now = Instant::now();
        let ctx = Ctx::background()
            .with_deadline(now + Duration::from_secs(10))
            .with_deadline(now + Duration::from_secs(5));
        assert_eq!(ctx.deadline(), Some(now + Duration::from_secs(5)));
        let past = ctx.with_deadline(now - Duration::from_secs(1));
        assert_eq!(past.err().map(|e| e.code), Some(Code::TIMEOUT));
    }

    #[test]
    fn done_wakes_on_cancel_and_deadline() {
        kinetio::block_on(async {
            let ctx = Ctx::background().with_timeout(Duration::from_millis(10));
            ctx.done().await;
            assert!(ctx.is_cancelled());
            let (ctx, cancel) = Ctx::background().with_cancel();
            kinetio::spawn(async move { cancel.cancel() });
            let r = ctx.run(std::future::pending::<()>()).await;
            assert!(r.is_err());
        });
    }
}
