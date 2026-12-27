//! An order checkout that is part synchronous and part asynchronous: the
//! customer gets an answer at once, and the slow, unreliable work
//! (payment, shipping, notifications) happens afterwards, driven by
//! events from the outbox.
//!
//! ```text
//! SYNCHRONOUS (HTTP, the customer waits)       ASYNCHRONOUS (queue, nobody waits)
//!
//! POST /orders ── one transaction:
//!                   reserve stock, store the order (pending),
//!                   outbox: order.placed ───────────► charge_payment
//! 201 pending                                         approved: paid, order.paid ──► ship_order
//!                                                     declined: cancelled, stock returned
//!                                                     provider down: delivered again
//! POST /orders/{id}/cancel ── the cancel wins; a charge that lands afterwards
//!                             is refunded: order.refund_due ──► refund_payment
//! every change: order.updated ──► notify_customer
//! a scheduled job cancels orders still pending after the payment window
//! ```
//!
//! | module    | holds                                                         |
//! |-----------|---------------------------------------------------------------|
//! | `domain`  | requests, responses, events, statuses, custom error codes     |
//! | `usecase` | the synchronous and asynchronous rules, behind ports          |
//! | `service` | `CheckoutService`: five HTTP methods and four queue handlers  |
//! | `data`    | the PostgreSQL repositories and the outbox events             |
//! | `app`     | wiring, the broker choice, the expiry job, demo providers     |

pub mod app;
pub mod data;
pub mod domain;
pub mod service;
pub mod usecase;
