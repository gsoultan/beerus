//! A bounded queue between tasks on one core.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;

use kinetio::sync::Notify;

struct Inner<T> {
    items: RefCell<VecDeque<T>>,
    cap: usize,
    closed: Cell<bool>,
    readable: Notify,
    writable: Notify,
}

/// Clones share the queue.
pub(crate) struct Pipe<T>(Rc<Inner<T>>);

impl<T> Clone for Pipe<T> {
    fn clone(&self) -> Self {
        Pipe(self.0.clone())
    }
}

impl<T> Pipe<T> {
    pub(crate) fn new(cap: usize) -> Pipe<T> {
        Pipe(Rc::new(Inner {
            items: RefCell::new(VecDeque::new()),
            cap: cap.max(1),
            closed: Cell::new(false),
            readable: Notify::new(),
            writable: Notify::new(),
        }))
    }

    /// Wait for room and add `v`; gives it back once the pipe is closed.
    pub(crate) async fn push(&self, v: T) -> Result<(), T> {
        loop {
            if self.0.closed.get() {
                return Err(v);
            }
            if self.has_room() {
                self.0.items.borrow_mut().push_back(v);
                self.0.readable.notify_one();
                return Ok(());
            }
            self.0.writable.notified().await;
        }
    }

    /// The next item, or `None` once the pipe is closed and empty.
    pub(crate) async fn pop(&self) -> Option<T> {
        loop {
            let item = self.0.items.borrow_mut().pop_front();
            if let Some(v) = item {
                self.0.writable.notify_one();
                if !self.0.items.borrow().is_empty() {
                    self.0.readable.notify_one();
                }
                return Some(v);
            }
            if self.0.closed.get() {
                return None;
            }
            self.0.readable.notified().await;
        }
    }

    /// An item if one is waiting.
    pub(crate) fn try_pop(&self) -> Option<T> {
        let v = self.0.items.borrow_mut().pop_front();
        if v.is_some() {
            self.0.writable.notify_one();
        }
        v
    }

    pub(crate) fn has_room(&self) -> bool {
        self.0.items.borrow().len() < self.0.cap
    }

    /// Wait until there is room or the pipe is closed.
    pub(crate) async fn room(&self) {
        while !self.has_room() && !self.0.closed.get() {
            self.0.writable.notified().await;
        }
    }

    /// Refuse new items; readers drain what is left, then see the end.
    pub(crate) fn close(&self) {
        self.0.closed.set(true);
        self.0.readable.notify_waiters();
        self.0.writable.notify_waiters();
        self.0.readable.notify_one();
        self.0.writable.notify_one();
    }

    /// Like [`Pipe::push`] without waiting: fails when full or closed.
    pub(crate) fn try_push(&self, v: T) -> Result<(), T> {
        if self.0.closed.get() || !self.has_room() {
            return Err(v);
        }
        self.0.items.borrow_mut().push_back(v);
        self.0.readable.notify_one();
        Ok(())
    }
}
