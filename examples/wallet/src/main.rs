//! Runs the wallet example against PostgreSQL.
//!
//! ```console
//! $ DATABASE_URL=postgres://user:pass@localhost/wallet AUTO_MIGRATE=1 \
//!   WALLET_TOKENS=alice-secret=alice,bob-secret=bob cargo run -p wallet
//! ```
//!
//! HTTP on `HTTP_ADDR` (default `0.0.0.0:8080`), gRPC on `GRPC_ADDR`
//! (default `0.0.0.0:9090`), one app per core (`WORKERS`, default all).

use wallet::app::{self, parse_tokens, Config};

fn env(key: &str, default: &str) -> String {
    std::env::var(key).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_owned())
}

fn main() {
    let database = match kakarot_data::kakarot_postgres::Config::parse(&env("DATABASE_URL", "postgres://postgres@localhost/wallet")) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("wallet: {e}");
            std::process::exit(2);
        }
    };
    let workers = env("WORKERS", "0").parse().ok().filter(|n| *n > 0).unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from));
    let cfg = Config { database, max_conns: env("MAX_CONNS", "8").parse().unwrap_or(8), http: env("HTTP_ADDR", "0.0.0.0:8080"), grpc: env("GRPC_ADDR", "0.0.0.0:9090"), tokens: parse_tokens(&env("WALLET_TOKENS", "")) };
    if cfg.tokens.is_empty() {
        eprintln!("wallet: set WALLET_TOKENS=token=user,token=user");
        std::process::exit(2);
    }
    if env("AUTO_MIGRATE", "") == "1" {
        let db = cfg.database.clone();
        let migrated = kinetio::block_on(async move {
            let pool = kakarot_data::kakarot_postgres::Pool::new(db, kakarot_data::kakarot_postgres::Options::default());
            let r = wallet::data::migrate(&pool).await;
            pool.close().await;
            r
        });
        if let Err(e) = migrated {
            eprintln!("wallet: migrate: {e}");
            std::process::exit(1);
        }
    }
    let result = kakarot::serve(workers, |core| match app::build(core, &cfg) {
        Ok(app) => app,
        Err(e) => {
            eprintln!("wallet: {e}");
            std::process::exit(1);
        }
    });
    if let Err(e) = result {
        eprintln!("wallet: {e}");
        std::process::exit(1);
    }
}
