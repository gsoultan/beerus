//! The orders example: one service trait served over HTTP, gRPC and a
//! queue, on PostgreSQL with a transactional outbox.
//!
//! | Module | Holds | Uses |
//! | :--- | :--- | :--- |
//! | [`domain`] | request, response and event types, validation | nothing in this crate |
//! | [`usecase`] | business rules and the ports they need | `domain` |
//! | [`service`] | the API as a trait; the macro writes endpoints and transports | `usecase`, `domain` |
//! | [`data`] | PostgreSQL repositories implementing the ports | `usecase`, `domain` |
//! | [`app`] | wiring, by hand | everything |
//!
//! `kakarot check` enforces the table.

pub mod app;
pub mod data;
pub mod domain;
pub mod service;
pub mod usecase;
