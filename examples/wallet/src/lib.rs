//! A small money-transfer service on kakarot, with every layer:
//!
//! | module    | holds                                                          |
//! |-----------|----------------------------------------------------------------|
//! | `domain`  | the request, response and event types (the DTOs), the error code |
//! | `usecase` | the business rules, behind ports (`Accounts`, `Events`, `Audit`) |
//! | `service` | `WalletService`: the contract the transports are generated from |
//! | `data`    | the PostgreSQL repository and the outbox side of the events    |
//! | `app`     | the wiring: auth, middleware, HTTP, gRPC, queue, relay          |
//!
//! Accounts belong to the signed-in user; another user's account answers
//! not found. A transfer locks both rows in id order, moves the money,
//! writes two ledger entries and the `transfer.completed` event in one
//! transaction, and is idempotent per caller. Overdrawing answers
//! `insufficient_funds` (HTTP 422, gRPC `FAILED_PRECONDITION`).

pub mod app;
pub mod data;
pub mod domain;
pub mod service;
pub mod usecase;
