# Working on kakarot for Rust

This file is for anyone changing this repository, people and coding agents alike. For building a service *with* kakarot, read `README.md`; a project made by `kakarot new` gets its own `AGENTS.md`.

## What this is

A layered service framework (transport, middleware, endpoint, service, usecase, repository), ported from the Go kakarot, on kinetio and kinetio-http. Every operation is a typed `Endpoint<Req, Resp>` or a typed stream.

## Repository map

| Path | Contents |
|---|---|
| `crates/kakarot` | core: `ctx`, `error`, `endpoint`, `stream`, `app`, `job`, `page`, `middleware/`, `auth`, `queue/`, `httpx/`, `grpcx`, `wsx`, `testkit`, `log`, `encoding` |
| `crates/kakarot-macros` | `#[service]`, `HttpRequest`, `Schema`; a hand-written token parser, no syn |
| `crates/kakarot-postgres` | PostgreSQL wire protocol, auth, pool |
| `crates/kakarot-data` | transactions, error mapping, outbox, idempotency |
| `crates/kakarot-{nats,kafka,sqs}` | brokers, each with its own client |
| `crates/kakarot-otel` | OpenTelemetry |
| `crates/kakarot-cli` | the `kakarot` command; project template in `skeleton/` |
| `examples/{orders,wallet,checkout}` | complete services |

## Commands

```console
$ cargo build --workspace
$ cargo clippy --workspace --all-targets
$ cargo test --workspace                      # add the variables in README.md for live tests
$ cargo tree --workspace | grep -i tokio      # must print nothing
$ ./target/debug/kakarot check examples/orders
```

## Rules

- **No tokio**, and nothing that pulls it in. Async I/O goes through kinetio; HTTP and gRPC through kinetio-http. A new client is written on `kinetio::net`.
- One runtime per core, shared nothing: per-core state is `Rc`/`RefCell`/`Cell`. Never hold a `RefCell` borrow across an `.await`: take the value out first (`let v = cell.borrow_mut().take(); if let Some(v) = v { ... }`).
- Process-wide registries (error code names, HTTP and gRPC status maps) are `Mutex`-guarded statics, written at startup.
- Errors are `kakarot::Error` with a `Code`. Internal causes are logged, never sent to a caller. Database errors are classified by SQLSTATE, never by message text.
- Shared middleware never sees the request. Middleware that needs it is a `TypedMiddleware<Req, Resp>`.
- Anything long-running implements `Server` (`serve`, `shutdown`); `shutdown` is safe before `serve` and safe twice.
- Every bounded wait has a deadline; every queue and pool has a cap.
- SQL takes values as bound parameters. Identifiers that must be interpolated are validated first.
- Every public item has a doc comment (`missing_docs` warns); `unsafe` is forbidden.
- Every behaviour change comes with a test that fails without it. A test that needs a server skips itself unless its environment variable is set.
- Update `README.md` in the same change when a public name or behaviour changes.

## Where to add things

| To add | Put it in | Test with |
|---|---|---|
| Shared middleware | `crates/kakarot/src/middleware/` | a unit test over `wrap` |
| A transport feature | `httpx/`, `grpcx.rs` or `wsx.rs` | `testkit::TestServer` |
| A service attribute | `kakarot-macros/src/service.rs` | `crates/kakarot/tests/service_macro.rs` |
| A layer rule | `RULES` in `kakarot-cli/src/check.rs` | `kakarot-cli/tests/cli.rs` |
| A file in new projects | `kakarot-cli/skeleton/` and `FILES` in `new.rs` | scaffold with `--path` and run its tests |
