//! Runs the checkout against PostgreSQL.
//!
//! ```console
//! $ DATABASE_URL=postgres://user:pass@localhost/checkout AUTO_MIGRATE=1 PAYMENT_WINDOW=20 cargo run -p checkout
//! ```
//!
//! HTTP on `HTTP_ADDR` (default `0.0.0.0:8080`), one app per core
//! (`WORKERS`, default all). `PAYMENT_WINDOW` is in seconds (default 900).
//! Events stay in process unless one of these is set: `NATS_URL`,
//! `KAFKA_BROKERS` (`host:port,...`) or `SQS_QUEUES`
//! (`topic=url,...`, with the AWS credentials in the environment).

use std::time::Duration;

use checkout::app::{self, BrokerConfig, Config};

fn env(key: &str, default: &str) -> String {
    std::env::var(key).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_owned())
}

fn die(e: impl std::fmt::Display) -> ! {
    eprintln!("checkout: {e}");
    std::process::exit(1);
}

fn broker() -> BrokerConfig {
    if let Ok(url) = std::env::var("NATS_URL").map(|v| v.trim().to_owned()) {
        if !url.is_empty() {
            return BrokerConfig::Nats(url);
        }
    }
    let kafka = env("KAFKA_BROKERS", "");
    if !kafka.is_empty() {
        return BrokerConfig::Kafka(kafka.split(',').map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()).collect());
    }
    let sqs = env("SQS_QUEUES", "");
    if !sqs.is_empty() {
        return BrokerConfig::Sqs(sqs.split(',').filter_map(|p| p.trim().split_once('=')).map(|(t, u)| (t.to_owned(), u.to_owned())).collect());
    }
    BrokerConfig::Memory
}

fn main() {
    let database = kakarot_data::kakarot_postgres::Config::parse(&env("DATABASE_URL", "postgres://postgres@localhost/checkout")).unwrap_or_else(|e| die(e));
    let workers = env("WORKERS", "0").parse().ok().filter(|n| *n > 0).unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from));
    let cfg = Config {
        database,
        max_conns: env("MAX_CONNS", "8").parse().unwrap_or(8),
        http: env("HTTP_ADDR", "0.0.0.0:8080"),
        payment_window: Duration::from_secs(env("PAYMENT_WINDOW", "900").parse().unwrap_or(900)),
        relay_interval: Duration::from_millis(200),
        broker: broker(),
    };
    if env("AUTO_MIGRATE", "") == "1" {
        let db = cfg.database.clone();
        kinetio::block_on(async move {
            let pool = kakarot_data::kakarot_postgres::Pool::new(db, kakarot_data::kakarot_postgres::Options::default());
            let r = checkout::data::migrate(&pool).await;
            pool.close().await;
            r
        })
        .unwrap_or_else(|e| die(format!("migrate: {e}")));
    }
    kakarot::serve(workers, |core| app::build(core, &cfg).unwrap_or_else(|e| die(e))).unwrap_or_else(|e| die(e));
}
