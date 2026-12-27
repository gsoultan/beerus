//! The wiring: repositories, usecases, the service, HTTP, the queue side
//! on the broker of your choice, the outbox relay and the expiry job. Also
//! the demo payment provider, warehouse and notifier, so the sample runs
//! with no account anywhere.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, SystemTime};

use kakarot::httpx::{self, Router};
use kakarot::middleware::{self, idempotent, load_shed, retry, RetryPolicy};
use kakarot::queue::{Consumer, Memory, Publisher, Subscriber};
use kakarot::{decorate, wrap, App, Code, Ctx, Error, Job, Logger, Op, Result};
use kakarot_data::kakarot_postgres::{Config as PgConfig, Options, Pool};
use kakarot_data::{idempotency, outbox, TxManager};
use kinetio_http::{Response, StatusCode};

use crate::data::{PgCatalog, PgEvents, PgOrders};
use crate::domain::{Order, OrderUpdated, DECLINED, OUT_OF_STOCK};
use crate::service::{Checkout, CheckoutEndpoints};
use crate::usecase::{Deps, ExpireOrders, Notifier, Payments, Ports, Warehouse};

/// Where events travel between the relay and the handlers.
#[derive(Clone, Debug, Default)]
pub enum BrokerConfig {
    /// In process; each core has its own and core 0 runs the relay.
    #[default]
    Memory,
    /// NATS JetStream at this URL.
    Nats(String),
    /// Kafka at these `host:port` seeds.
    Kafka(Vec<String>),
    /// SQS: one queue URL per topic.
    Sqs(BTreeMap<String, String>),
}

/// What the checkout needs from its environment.
#[derive(Clone, Debug)]
pub struct Config {
    /// The database.
    pub database: PgConfig,
    /// Connections per core.
    pub max_conns: usize,
    /// Where HTTP listens.
    pub http: String,
    /// How long an order may wait for payment; default 15 minutes.
    pub payment_window: Duration,
    /// How often the relay polls the outbox; default 200 ms.
    pub relay_interval: Duration,
    /// The broker.
    pub broker: BrokerConfig,
}

/// Map the checkout's own codes. Safe to call twice.
pub fn register_codes() {
    httpx::register_status(*OUT_OF_STOCK, 409);
    httpx::register_status(*DECLINED, 402);
}

/// Stands in for a payment provider. The token chooses what happens:
///
/// | token          | outcome                                             |
/// |----------------|-----------------------------------------------------|
/// | `tok_declined` | declined                                            |
/// | `tok_flaky`    | down for the first four calls, then approved        |
/// | `tok_slow`     | approved after five seconds                         |
/// | anything else  | approved at once                                    |
///
/// Like a real provider it is idempotent: a second charge with the same
/// key returns the first. It remembers per core.
#[derive(Default)]
pub struct DemoPayments {
    /// Where charges and refunds are logged.
    pub logger: Logger,
    charges: RefCell<BTreeMap<String, String>>,
    calls: RefCell<BTreeMap<String, u32>>,
    /// The charges refunded, in order.
    pub refunds: RefCell<Vec<String>>,
}

impl DemoPayments {
    /// A provider that logs to `logger`.
    #[must_use]
    pub fn new(logger: Logger) -> DemoPayments {
        DemoPayments { logger, ..DemoPayments::default() }
    }
}

impl Payments for DemoPayments {
    async fn charge(&self, ctx: &Ctx, key: &str, token: &str, amount: i64) -> Result<String> {
        if let Some(id) = self.charges.borrow().get(key) {
            return Ok(id.clone());
        }
        let calls = {
            let mut calls = self.calls.borrow_mut();
            let n = calls.entry(key.to_owned()).or_default();
            *n += 1;
            *n
        };
        match token {
            "tok_declined" => return Err(Error::new(*DECLINED, "card declined")),
            "tok_flaky" if calls <= 4 => return Err(Error::new(Code::UNAVAILABLE, "payment provider is down")),
            "tok_slow" => ctx.sleep(Duration::from_secs(5)).await.map_err(|e| Error::new(Code::TIMEOUT, "payment provider timed out").with_cause(e))?,
            _ => {}
        }
        let id = format!("ch_{key}");
        self.charges.borrow_mut().insert(key.to_owned(), id.clone());
        self.logger.info("charged", &[("charge", &id), ("amount", &amount)]);
        Ok(id)
    }

    async fn refund(&self, _ctx: &Ctx, charge_id: &str) -> Result<()> {
        self.refunds.borrow_mut().push(charge_id.to_owned());
        self.logger.info("refunded", &[("charge", &charge_id)]);
        Ok(())
    }
}

/// Books a shipment; the tracking number comes from the order id, so
/// booking twice gives the same answer.
#[derive(Debug, Default)]
pub struct DemoWarehouse;

impl Warehouse for DemoWarehouse {
    async fn ship(&self, _ctx: &Ctx, o: &Order) -> Result<String> {
        Ok(format!("TRK-{}", o.id.get(..8).unwrap_or(&o.id)))
    }
}

/// Writes customer notifications to the log.
pub struct LogNotifier(pub Logger);

impl Notifier for LogNotifier {
    async fn notify(&self, _ctx: &Ctx, e: &OrderUpdated) -> Result<()> {
        self.0.info("notify customer", &[("customer", &e.customer), ("order", &e.order_id), ("status", &e.status), ("note", &e.note)]);
        Ok(())
    }
}

/// The ports on PostgreSQL, with the given provider, warehouse and
/// notifier.
pub struct Pg<Pay, W, N>(std::marker::PhantomData<(Pay, W, N)>);

impl<Pay: Payments + 'static, W: Warehouse + 'static, N: Notifier + 'static> Ports for Pg<Pay, W, N> {
    type Catalog = PgCatalog;
    type Orders = PgOrders;
    type Events = PgEvents;
    type Payments = Pay;
    type Warehouse = W;
    type Notifier = N;
}

/// The ports over `pool`.
pub fn deps<Pay, W, N>(pool: &Pool, payments: Rc<Pay>, warehouse: Rc<W>, notifier: Rc<N>) -> Rc<Deps<Pg<Pay, W, N>>>
where
    Pay: Payments + 'static,
    W: Warehouse + 'static,
    N: Notifier + 'static,
{
    Rc::new(Deps {
        catalog: Rc::new(PgCatalog { pool: pool.clone() }),
        orders: Rc::new(PgOrders { pool: pool.clone() }),
        events: Rc::new(PgEvents { pool: pool.clone() }),
        payments,
        warehouse,
        notifier,
        tx: Rc::new(TxManager::new(pool.clone())),
    })
}

/// The endpoints over `deps`: placing an order is idempotent, and the
/// provider calls retry a short blip. A longer outage fails the message
/// and the broker delivers it again.
pub fn endpoints<P: Ports>(pool: &Pool, deps: &Rc<Deps<P>>) -> CheckoutEndpoints {
    let mut eps = CheckoutEndpoints::new(Rc::new(Checkout::new(deps)));
    let store = Rc::new(idempotency::Store::<Order>::new(pool.clone()));
    eps.place_order = decorate(&Op::new("checkout", "PlaceOrder"), eps.place_order, &[idempotent(store)]);
    let blips = [retry(RetryPolicy { attempts: 3, base_delay: Duration::from_millis(50), ..RetryPolicy::default() })];
    eps.charge_payment = wrap(Op::new("checkout", "ChargePayment").on("queue"), eps.charge_payment, &blips);
    eps.refund_payment = wrap(Op::new("checkout", "RefundPayment").on("queue"), eps.refund_payment, &blips);
    eps
}

/// The HTTP router.
#[must_use]
pub fn router(eps: &CheckoutEndpoints, logger: &Logger) -> Router {
    let r = Router::new();
    r.layer(kakarot_otel::http());
    r.handle_fn("GET /healthz", async |_ctx: Ctx, _req: &kinetio_http::Request<'_>| Response::new(StatusCode::OK));
    let mws = [load_shed(256), kakarot_otel::middleware(), outbox::carry(kakarot_otel::headers), middleware::default(logger.clone(), Duration::from_secs(5))];
    eps.register_http(&r, &mws);
    r.serve_openapi("GET /openapi.json", httpx::Info::new("checkout", "0.1.0"));
    r
}

/// The publisher and subscriber for `cfg`.
///
/// # Errors
/// A malformed broker address, or SQS without credentials.
pub fn broker(cfg: &BrokerConfig, logger: &Logger) -> Result<(Rc<dyn Publisher>, Rc<dyn Subscriber>)> {
    Ok(match cfg {
        BrokerConfig::Memory => {
            let m = Memory::new();
            (Rc::new(m.clone()), Rc::new(m))
        }
        BrokerConfig::Nats(url) => {
            let b = kakarot_nats::Broker::new(url, "CHECKOUT")?.subjects(&["order.>"]).group("checkout").logger(logger.clone());
            (Rc::new(b.clone()), Rc::new(b))
        }
        BrokerConfig::Kafka(seeds) => {
            let seeds: Vec<&str> = seeds.iter().map(String::as_str).collect();
            let b = kakarot_kafka::Broker::new(&seeds)?.group("checkout").dead_letter(".dead").logger(logger.clone());
            (Rc::new(b.clone()), Rc::new(b))
        }
        BrokerConfig::Sqs(queues) => {
            let creds = kakarot_sqs::Credentials::from_env().ok_or_else(|| Error::new(Code::INVALID, "SQS needs AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"))?;
            let b = queues.iter().fold(kakarot_sqs::Broker::new(creds).logger(logger.clone()), |b, (topic, url)| b.queue(topic, url));
            (Rc::new(b.clone()), Rc::new(b))
        }
    })
}

/// The app for one core. Core 0 also runs the relay and the expiry job.
///
/// # Errors
/// A bad broker configuration, or a listener that cannot be bound.
pub fn build(core: usize, cfg: &Config) -> Result<App> {
    register_codes();
    let logger = Logger::default();
    let pool = Pool::new(cfg.database.clone(), Options { max_conns: cfg.max_conns, ..Options::default() });
    let payments = Rc::new(DemoPayments::new(logger.clone()));
    let deps = deps(&pool, payments, Rc::new(DemoWarehouse), Rc::new(LogNotifier(logger.clone())));
    let eps = endpoints(&pool, &deps);
    let http = httpx::Server::bind(cfg.http.as_str(), router(&eps, &logger)).map_err(Error::internal)?;

    // Asynchronous side: outbox row, relay, broker, handler.
    let (publisher, subscriber) = broker(&cfg.broker, &logger)?;
    let consumer = Consumer::new("checkout", subscriber).logger(logger.clone()).extract(kakarot_otel::with_headers);
    eps.register_queue(&consumer, &[kakarot_otel::middleware(), middleware::default(logger.clone(), Duration::from_secs(30))]);
    let mut app = App::new("checkout").logger(logger.clone()).server(http).server(consumer);

    if core == 0 {
        let mut relay = outbox::Relay::new(pool.clone(), publisher);
        relay.logger = logger.clone();
        relay.interval = if cfg.relay_interval.is_zero() { Duration::from_millis(200) } else { cfg.relay_interval };
        let window = if cfg.payment_window.is_zero() { Duration::from_secs(15 * 60) } else { cfg.payment_window };
        let expire = Rc::new(ExpireOrders { deps, after: window, now: Rc::new(SystemTime::now) });
        let log = logger.clone();
        let job = Job::new("expire-orders", (window / 4).min(Duration::from_secs(60)), async move |ctx: Ctx| {
            let n = expire.run(&ctx).await?;
            if n > 0 {
                log.info("expired orders", &[("count", &n)]);
            }
            Ok(())
        })
        .logger(logger);
        app = app.server(relay).server(job);
    }
    Ok(app.on_stop(async move |_ctx: Ctx| {
        pool.close().await;
        Ok(())
    }))
}
