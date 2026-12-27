//! Wiring, by hand: no container. One [`App`] runs per core; each builds
//! its own pool, servers and broker.

use std::rc::Rc;
use std::time::Duration;

use kakarot::grpcx;
use kakarot::httpx::{self, Router};
use kakarot::middleware::{self, idempotent, load_shed};
use kakarot::queue::{Consumer, Memory};
use kakarot::{decorate, App, Ctx, Logger, Op, Result};
use kakarot_data::kakarot_postgres::{Config as PgConfig, Options, Pool};
use kakarot_data::{idempotency, outbox, TxManager};
use kinetio_http::grpc::Routes;
use kinetio_http::{Response, StatusCode};

use crate::data::{PgEvents, PgOrders};
use crate::domain::Order;
use crate::service::{OrderEndpoints, Orders};
use crate::usecase::{self, Notifier};

/// What the servers need.
#[derive(Clone, Debug)]
pub struct Config {
    /// The database.
    pub database: PgConfig,
    /// Connections per core.
    pub max_conns: usize,
    /// Where HTTP listens.
    pub http: String,
    /// Where gRPC listens.
    pub grpc: String,
}

/// Tells customers by writing a log line.
pub struct LogNotifier(pub Logger);

impl Notifier for LogNotifier {
    async fn order_placed(&self, _ctx: &Ctx, o: &Order) -> Result<()> {
        self.0.info("order placed", &[("order", &o.id), ("customer", &o.customer_id)]);
        Ok(())
    }
}

/// The service over `pool`, with its endpoints decorated.
#[must_use]
pub fn endpoints(pool: &Pool, logger: &Logger) -> OrderEndpoints {
    let orders = Rc::new(PgOrders { pool: pool.clone() });
    let svc = Orders {
        place: usecase::PlaceOrder { orders: orders.clone(), events: Rc::new(PgEvents { pool: pool.clone() }), tx: Rc::new(TxManager::new(pool.clone())) },
        get: usecase::GetOrder { orders: orders.clone() },
        list: usecase::ListOrders { orders: orders.clone() },
        export: usecase::ExportOrders { orders },
        notify: usecase::NotifyOrderPlaced { notifier: Rc::new(LogNotifier(logger.clone())) },
    };
    let mut eps = OrderEndpoints::new(Rc::new(svc));
    // A repeated Idempotency-Key replays the stored order, on any instance.
    let store = Rc::new(idempotency::Store::<Order>::new(pool.clone()));
    eps.place_order = decorate(&Op::new("order", "PlaceOrder"), eps.place_order, &[idempotent(store)]);
    eps
}

/// The app for one core. Core 0 also runs the outbox relay.
///
/// # Errors
/// When a listener cannot be bound.
pub fn build(core: usize, cfg: &Config) -> Result<App> {
    let logger = Logger::default();
    let pool = Pool::new(cfg.database.clone(), Options { max_conns: cfg.max_conns, ..Options::default() });
    let eps = endpoints(&pool, &logger);

    // Shed load first, then trace, recover, log and bound every call.
    let mws = vec![
        load_shed(512),
        kakarot_otel::middleware(),
        outbox::carry(kakarot_otel::headers),
        middleware::default(logger.clone(), Duration::from_secs(5)),
    ];
    let r = Router::new();
    r.layer(kakarot_otel::http());
    r.handle_fn("GET /healthz", async |_ctx: Ctx, _req: &kinetio_http::Request<'_>| Response::new(StatusCode::OK));
    eps.register_http(&r, &mws);
    r.serve_openapi("GET /openapi.json", httpx::Info::new("orders", "0.1.0"));
    let http = httpx::Server::bind(cfg.http.as_str(), r).map_err(kakarot::Error::internal)?;
    let grpc = grpcx::Server::bind(cfg.grpc.as_str(), Routes::new().add_service(eps.grpc(&mws))).map_err(kakarot::Error::internal)?;

    // Events: the relay publishes committed events to the broker, and the
    // consumer runs them through the same endpoints. Memory keeps it in one
    // process; swap in kakarot-nats, -kafka or -sqs for more.
    let broker = Memory::new();
    let consumer = Consumer::new("order", broker.clone()).logger(logger.clone()).extract(kakarot_otel::with_headers);
    eps.register_queue(&consumer, &[kakarot_otel::middleware(), middleware::default(logger.clone(), Duration::from_secs(30))]);

    let mut app = App::new("orders").logger(logger.clone()).server(http).server(grpc).server(consumer);
    if core == 0 {
        let mut relay = outbox::Relay::new(pool.clone(), broker);
        relay.logger = logger;
        app = app.server(relay);
    }
    Ok(app.on_stop(async move |_ctx: Ctx| {
        pool.close().await;
        Ok(())
    }))
}
