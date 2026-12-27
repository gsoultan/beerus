# kakarot for Rust

A layered service framework: **transport → middleware → endpoint → service → usecase → repository**, each layer with a typed contract. It is the Rust port of [kakarot](https://github.com/gsoultan/kakarot), built on [kinetio](https://crates.io/crates/kinetio) (a thread-per-core io_uring runtime) and [kinetio-http](https://crates.io/crates/kinetio-http). There is no tokio anywhere in the dependency tree.

- **Type safe end to end.** Every operation is an `Endpoint<Req, Resp>` or a typed stream. Shared middleware (`Fn(Ctx, Op, Next)`) never sees the request; middleware that needs it is a `TypedMiddleware<Req, Resp>`, checked by the compiler.
- **One service, many transports.** The same endpoint serves HTTP (JSON, SSE, NDJSON, OpenAPI 3.1), gRPC (protobuf or JSON, gRPC-Web, Connect), WebSocket and queue consumers. Errors are domain codes that each transport maps once.
- **Domain types are the DTOs.** Rows never leave the repository.
- **A macro instead of a generator.** `#[kakarot::service]` writes the endpoint, HTTP, gRPC and queue bindings from the service trait at compile time, so generated code can never fall behind.
- **One runtime per core, shared nothing.** `kakarot::serve(workers, |core| App)` runs one `App` per core. State is `Rc` and `RefCell`, never `Arc<Mutex<_>>`.

## Quick start

```console
$ cargo install --path crates/kakarot-cli      # the `kakarot` command
$ kakarot new notes                              # or: kakarot new notes --path <this checkout>
$ cd notes
$ cargo test                                     # passes with no database
$ kakarot proto && kakarot check                 # api/note.proto; layer rules, routes, topics
$ DATABASE_URL=postgres://localhost/notes AUTO_MIGRATE=1 cargo run
$ curl -XPOST localhost:8080/notes -d '{"title":"hi"}'
```

## Crates

The core depends on kinetio and kinetio-http only. Anything that talks to a database or a broker is its own crate, so you build only what you use. Each client is written here on kinetio's sockets.

| Crate | Contents | Go package |
|---|---|---|
| `kakarot` | `Ctx`, `Error` and codes, `Endpoint`, streams, `Middleware`, `App`, `Job`, `Page`; `middleware`, `auth`, `queue`, `httpx`, `grpcx`, `wsx`, `testkit`, `log`; `net` (TCP or TLS, feature `tls`) | core, `transport/*`, `kakarottest` |
| `kakarot-macros` | `#[service]`, `#[derive(HttpRequest)]`, `#[derive(Schema)]` (re-exported by `kakarot`) | `cmd/kakarot gen` |
| `kakarot-postgres` | a PostgreSQL client: extended protocol, SCRAM-SHA-256, MD5, `sslmode` (feature `tls`), pool | (storm's driver) |
| `kakarot-data` | `TxManager`, error mapping, transactional `outbox`, `idempotency` store | `data` |
| `kakarot-nats` | NATS JetStream broker, with its own NATS client; TLS, nkeys and `.creds` files | `natsx` |
| `kakarot-kafka` | Kafka broker: its own client, consumer groups, range assignor, dead letters; TLS, SASL PLAIN and SCRAM; gzip, snappy and lz4 batches | `kafkax` |
| `kakarot-sqs` | Amazon SQS broker over the JSON protocol, SigV4 signing or your own `Api`; `tls` feature for AWS | `sqsx` |
| `kakarot-otel` | OpenTelemetry spans, metrics, W3C trace propagation in and out | `otelx` |
| `kakarot-cli` | the `kakarot` command: `new`, `check`, `proto` | `cmd/kakarot` |
| `examples/orders` | a complete service on every layer | |
| `examples/wallet` | money transfers: bearer auth, idempotent transfers per caller, ledger, custom 422 code, gRPC | |
| `examples/checkout` | a synchronous request followed by asynchronous payment, shipping, compensation and expiry, on any broker | |

## The layers

```rust
// domain: DTOs with validation
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct PlaceOrder {
    #[proto(1)] pub customer_id: String,
    #[proto(2)] pub items: Vec<LineItem>,
    #[proto(3)] #[http(header = "Idempotency-Key")] pub key: String,
}
impl Validate for PlaceOrder { fn validate(&self) -> Result<()> { /* Error::invalid(...) */ } }

// usecase: one type per operation, ports declared next to it
pub trait OrderRepository { async fn create(&self, ctx: &Ctx, o: &mut Order) -> Result<()>; /* ... */ }
impl<R: OrderRepository, E: Events> Usecase<domain::PlaceOrder, Order> for PlaceOrder<R, E> {
    async fn execute(&self, ctx: Ctx, input: domain::PlaceOrder) -> Result<Order> {
        within(&*self.tx, ctx, async |ctx| { /* order and its event in one transaction */ }).await
    }
}

// service: the contract every transport is generated from
#[kakarot::service("order")]
pub trait OrderService {
    #[http("POST /orders")]
    #[grpc]
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order>;

    #[http("GET /orders/export")]
    #[grpc]
    fn export_orders(&self, ctx: Ctx, input: ExportOrders) -> Messages<Order>;   // SSE / NDJSON / gRPC stream

    #[queue("order.placed")]
    async fn notify_order_placed(&self, ctx: Ctx, input: Order) -> Result<Notified>;
}

// app: wiring by hand
let eps = OrderEndpoints::new(Rc::new(service));
eps.register_http(&router, &[load_shed(512), kakarot_otel::middleware(), middleware::default(log, 5s)]);
let grpc = grpcx::Server::bind(addr, Routes::new().add_service(eps.grpc(&mws)))?;
eps.register_queue(&consumer, &mws);
```

Method shapes decide the kind of call:

| Signature | Kind | HTTP | gRPC |
|---|---|---|---|
| `async fn(ctx, In) -> Result<Out>` | `Endpoint` | JSON | unary |
| `fn(ctx, In) -> Messages<Out>` | `ServerStream` | SSE or NDJSON | server stream |
| `async fn(ctx, Messages<In>) -> Result<Out>` | `ClientStream` | NDJSON upload | client stream |
| `async fn(ctx, Messages<In>, Sink<Out>) -> Result<()>` | `BidiStream` | WebSocket | bidi stream |

The macro also writes `{Name}Endpoints::grpc_client(client)`, which gives typed endpoints that call a remote service, and a `{SHOUTY}_TOPIC` constant per queue method.

## Checking a project

`kakarot check [dir]` reports, as `file:line: message`:

- a layer using a layer above or beside it (`domain` uses nothing; `usecase` only `domain`; `service` no `data` or `app`; `data` no `service` or `app`), or an inner layer using a database, broker or transport crate;
- a malformed `#[http("METHOD /path")]`, a route or queue topic bound twice, a method bound to no transport;
- an `api/*.proto` that no longer matches the service's `#[grpc]` methods (`kakarot proto` writes it from the Rust types).

## What is where

| Need | Use |
|---|---|
| Middleware | `middleware::{recover, logging, timeout, default, load_shed, retry, circuit_breaker, rate_limit, idempotent, idempotent_for}` |
| Auth | `auth::bearer` (HTTP layer), `grpcx::bearer` (interceptor), `auth::require`/`authenticated`, `auth::from::<User>(&ctx)` |
| Response headers from a unary gRPC or Connect endpoint, such as `set-cookie` | `grpcx::add_header(&ctx, name, value)` |
| Custom error codes | `Code::new("insufficient_funds")`, then `httpx::register_status` and `grpcx::register_code` |
| Pagination | `PageRequest::size(default, max)`, `next_page`, `encode_cursor`/`decode_cursor` (keyset) |
| Events | `outbox::add` inside the transaction, `outbox::Relay` as a server, `queue::Consumer` on any broker |
| Scheduled work | `Job::new(name, every, async |ctx| ...)`; runs never overlap |
| Tracing | `kakarot_otel::middleware()`, `kakarot_otel::http()`, `outbox::carry(kakarot_otel::headers)`, `kakarot_otel::inject` for outgoing HTTP |
| TLS and broker auth | `sslmode=verify-full`, `nats::Broker::{tls, nkey, credentials}`, `kafka::Broker::{tls, sasl}`; see [docs/connections.md](docs/connections.md) |
| Tests | `testkit::{TestServer, Tx, Serving, Clock, eventually}`, `log::Memory` |

## Testing

```console
$ cargo test --workspace                                         # no services needed
$ DATABASE_URL=postgres://postgres@localhost/kakarot \
  NATS_URL=nats://localhost:4222 KAFKA_BROKERS=localhost:9092 \
  SQS_QUEUE_URL=http://localhost:9324/000000000000/orders \
  SQS_FIFO_URL=http://localhost:9324/000000000000/orders.fifo \
  cargo test --workspace                                         # and against real servers
```

Live tests skip themselves unless their variable is set. `PG_SCRAM_URL`, `PG_MD5_URL` and `PG_CLEAR_URL` test each PostgreSQL authentication method. `PG_TLS_URL`, `NATS_TLS_URL` and `KAFKA_SECURE` test TLS and broker authentication with the `tls` feature ([docs/connections.md](docs/connections.md)), and `KAFKA_COMPRESSED` names topics another client wrote compressed batches to. The checkout example runs its saga in process, on NATS (`NATS_URL`) or on Kafka (`KAFKA_BROKERS`). The live tests drop and recreate their tables, so give them a database of their own.

## Guides

[Tutorial](docs/tutorial.md) · [Protobuf clients](docs/protobuf.md) · [Events](docs/events.md) · [Connections](docs/connections.md)

## Differences from the Go version

- No code generator to run: the service macro replaces `kakarot gen`, and `kakarot proto` replaces the `.proto` half of it.
- The PostgreSQL, NATS, Kafka and SQS clients are implemented here on kinetio, because the usual Rust clients depend on tokio.
- `Ctx` carries cancellation, deadlines and values (the principal, the transaction, the trace context) explicitly; nothing is thread-local.
- Repositories write SQL with bound parameters instead of storm's generated store.
- `kakarot proto` writes the `.proto` text; there is no runtime `Service.Proto()` or `Descriptor()`.
- Kafka produces uncompressed or gzip batches (Go's franz-go defaults to snappy), and reads gzip, snappy and lz4 but not zstd. SASL is PLAIN and SCRAM; OAUTHBEARER and Kerberos are not supported.
- Every gRPC message field carries its number (`#[proto(N)]`); Go numbers fields by position unless tagged.
