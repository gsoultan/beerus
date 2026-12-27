# Events

Work that happens after the response (charging a card, sending mail, updating another service) runs as message handlers. A handler is an ordinary endpoint, so it has the same middleware, validation and tests as an HTTP route.

## The pieces

```text
usecase ── within(tx) ──> order row + outbox row   one database transaction
                                │
                          outbox::Relay            publishes committed events, at least once
                                │
                             broker                queue::Memory in one process; kakarot-nats, -kafka or -sqs across services
                                │
                     queue::Consumer ──> endpoint  #[queue("order.placed")]
```

**Write the event with the data.** Inside `within`, add the event to the outbox. It commits or rolls back with the rows it describes, so no event is lost and none is sent for a change that did not happen.

```rust
pub const ORDER_PLACED: Topic<Order> = Topic::new("order.placed");

within(&*self.tx, ctx, async |ctx: Ctx| {
    self.orders.create(&ctx, &mut o).await?;
    self.events.order_placed(&ctx, &o).await // the repository calls outbox::add(ctx, &pool, ORDER_PLACED, &o.id, o)
})
.await
```

**Handle it.** Mark a service method with the topic:

```rust
#[queue("order.placed")]
async fn charge_payment(&self, ctx: Ctx, input: Order) -> Result<Charged>;
```

## One process

```rust
let broker = Memory::new();
let consumer = Consumer::new("order", broker.clone());
eps.register_queue(&consumer, &mws);
let relay = outbox::Relay::new(pool.clone(), broker); // on one core only

let app = App::new("orders").server(http).server(consumer).server(relay);
```

Run the relay on one core per process: rows are claimed with `FOR UPDATE SKIP LOCKED`, so several processes may each run one.

## Across services, with NATS JetStream

```rust
// the service that owns the orders: the relay publishes to the stream
let publisher = kakarot_nats::Broker::new("nats://localhost:4222", "ORDERS")?.subjects(&["order.>"]);
let relay = outbox::Relay::new(pool, publisher);

// another service: consume it
let source = kakarot_nats::Broker::new("nats://localhost:4222", "ORDERS")?.group("billing");
let consumer = Consumer::new("billing", source);
```

| Setting | Meaning | Default |
|---|---|---|
| `new(url, stream)` | the server (`nats://`, or `tls://` for TLS) and the JetStream stream | required |
| `subjects` | create the stream, or update it, to capture these subjects; leave unset when the stream is managed elsewhere | none |
| `group` | name of the durable consumers. Instances with the same group share the work; different groups each get every message | required to subscribe |
| `ack_wait` | how long a handler may run before the message is delivered again | 30 s |
| `max_deliver` | deliveries of one message before JetStream gives up | 10 |
| `backoff` | pause before a failed message is delivered again | 1 s |
| `tls`, `nkey`, `credentials` | see [Connections](connections.md) | none |
| `connection` | use a connection made elsewhere until it closes | the broker connects |

A topic is a NATS subject. An event's id is the JetStream message id, so a relay that publishes the same event twice delivers it once.

## With Kafka

```rust
let broker = kakarot_kafka::Broker::new(&["localhost:9092"])?.group("billing").dead_letter(".dead");
let consumer = Consumer::new("billing", broker.clone());
let relay = outbox::Relay::new(pool, broker);
```

| Setting | Meaning | Default |
|---|---|---|
| `new(seeds)` | seed brokers, `host:port` | required |
| `group` | the consumer group. Instances with the same group share the work; different groups each get every message | required to subscribe |
| `client_id` | the client id the brokers see | `kakarot` |
| `max_deliver` | how often one message is handed to a handler | 10 |
| `backoff` | pause between those tries | 1 s |
| `dead_letter` | suffix of the topic that takes a message after `max_deliver` failures | none: the message is logged and skipped |
| `compression` | compress produced batches (`Compression::Gzip`) | none |
| `tls`, `sasl` | see [Connections](connections.md) | none |

A message's key is the record key, partitioned as the Java client does, so messages with one key stay in order. An offset is committed only after its handler returned. Kafka cannot redeliver a single record, so a failed message is tried again in place, and its partition waits until it succeeds or reaches `max_deliver`. A new group starts at the oldest message. A topic that does not exist yet, the dead-letter topic included, is created on first use when the cluster allows it (`auto.create.topics.enable`, Kafka's default); otherwise create every topic beforehand.

Batches compressed with gzip, snappy or lz4 are read, so topics written by Go's franz-go (snappy by default) or the Java client work. zstd batches are not supported: a consumer reports them as an error.

## With Amazon SQS

```rust
let creds = kakarot_sqs::Credentials::from_env().expect("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY");
let broker = kakarot_sqs::Broker::new(creds)
    .queue("order.placed", "https://sqs.eu-west-1.amazonaws.com/123456789012/billing-order-placed");
```

| Setting | Meaning | Default |
|---|---|---|
| `new(creds)` | the credentials to sign with (SigV4); `from_env` reads `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` | required |
| `queue(topic, url)` | topic to queue URL, once per topic | required |
| `region` | the region to sign for | `AWS_REGION`, or the queue URL's |
| `backoff` | how long a failed message stays hidden before SQS delivers it again | 5 s |
| `wait` | long-poll time of one receive call, at most 20 s | 20 s |
| `api` | send every action through your own `kakarot_sqs::Api`: another client, refreshing credentials, a fake in tests | the built-in client |

Build `kakarot-sqs` with the `tls` feature to reach AWS over HTTPS. A queue hands each message to one consumer. Give every service that handles a topic its own queue and fan out to them with an SNS topic. A message that keeps failing moves to the dead-letter queue of the queue's redrive policy. On a FIFO queue the key is the message group and the event's id deduplicates a repeated publish; a message without an id is deduplicated by its payload, as content-based deduplication does. A payload SQS does not accept as text, such as protobuf, travels base64-encoded and arrives as it was sent. Headers travel as message attributes; SQS allows ten per message and the broker uses up to three.

## Failures

- A handler error asks for redelivery.
- Errors a retry cannot fix (`invalid`, `not_found`, `unauthorized`, `forbidden`) and payloads that do not decode go to `Consumer::dead_letter` instead. The default logs them. `Consumer::retryable` changes which errors are retried.
- Delivery is at least once. Make handlers idempotent: check state before acting, or wrap them with `middleware::idempotent`.

`examples/checkout` shows the whole pattern, including compensation when a later step fails, on any of the brokers.

## Tracing

A trace follows a message when the publisher writes its headers and the consumer reads them:

```rust
msg.headers = kakarot_otel::headers(&ctx);
let consumer = Consumer::new("billing", broker).extract(kakarot_otel::with_headers);
```

The handler's span is then a child of the publisher's span.

Events written through the outbox keep the trace as well. `outbox::carry` stores the headers of the call with each event, and the relay hands them to the broker:

```rust
let mws = [kakarot_otel::middleware(), outbox::carry(kakarot_otel::headers), middleware::default(logger, Duration::from_secs(5))];
```

For HTTP calls this service makes to others, `kakarot_otel::inject(&ctx, client.get(url))` adds the headers to the request.

## Other brokers

A broker is two small traits, and either side can be used alone:

```rust
pub trait Subscriber { fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>>; }
pub trait Publisher { fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>>; }
```

`crates/kakarot-sqs/src/lib.rs`, about 350 lines, is a template for another. Each broker's live tests run against a real server when its variable is set:

```console
$ NATS_URL=nats://localhost:4222 cargo test -p kakarot-nats
$ KAFKA_BROKERS=localhost:9092 cargo test -p kakarot-kafka
$ SQS_QUEUE_URL=http://localhost:9324/000000000000/orders \
  SQS_FIFO_URL=http://localhost:9324/000000000000/orders.fifo cargo test -p kakarot-sqs
```

The SQS broker has been tested against ElasticMQ, not against Amazon SQS itself; run the tests against your own account before relying on it in production.
