# kakarot for Rust

A layered framework on kinetio, thread-per-core and without tokio: **transport → middleware → endpoint → service → usecase → repository**, each layer with a typed contract. You write the domain types, the usecases and one service trait; `#[kakarot::service]` writes the endpoints and the HTTP, gRPC and queue bindings.

## Guides

| Guide | What it covers |
|---|---|
| [Tutorial](tutorial.md) | A new service from nothing: scaffold, add an operation test-first, run it |
| [Protobuf clients](protobuf.md) | The `.proto` file written from a service, the type mapping, keeping field numbers stable |
| [Events](events.md) | Outbox, queue consumers, NATS JetStream, Kafka, SQS, tracing across services |
| [Connections](connections.md) | TLS and authentication for PostgreSQL, NATS and Kafka |

The [README](../README.md) is the reference for every crate. Three complete services live in `examples/`: `orders` (every layer and transport), `wallet` (auth, idempotent money transfers) and `checkout` (a synchronous request followed by asynchronous payment, shipping and compensation).

## The idea in one screen

```rust
#[kakarot::service("order")]
pub trait OrderService {
    #[http("POST /orders")]
    #[grpc]
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order>;

    #[queue("order.placed")]
    async fn notify_order_placed(&self, ctx: Ctx, input: Order) -> Result<Notified>;
}
```

From this trait you get typed endpoints (`OrderEndpoints`), HTTP routes with OpenAPI, a gRPC service and client, a `.proto` file (`kakarot proto`), and queue handlers. Every one of them runs the same middleware and returns the same error codes.
