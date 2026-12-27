//! The wiring: the only place that knows every layer. `main` calls
//! [`build`]; tests call [`endpoints`] and [`verifier`] the same way.

use std::rc::Rc;
use std::time::Duration;

use kakarot::grpcx;
use kakarot::httpx::{self, Router};
use kakarot::middleware::{self, idempotent_for, load_shed};
use kakarot::queue::{Consumer, Memory};
use kakarot::{auth, decorate, App, Code, Ctx, Error, Logger, Middleware, Op, Result};
use kakarot_data::kakarot_postgres::{Config as PgConfig, Options, Pool};
use kakarot_data::{idempotency, outbox, TxManager};
use kinetio_http::grpc::{self as grpc, Routes};
use kinetio_http::{Response, StatusCode};

use crate::data::{PgAccounts, PgEvents};
use crate::domain::{TransferDone, User, INSUFFICIENT_FUNDS};
use crate::service::{Wallet, WalletEndpoints, WalletGrpc};
use crate::usecase::{self, Audit};

/// What the wallet needs from its environment.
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
    /// Bearer tokens and the users they stand for. A stand-in for a real
    /// identity provider: replace [`verifier`] with JWT or session checks.
    pub tokens: Vec<(String, String)>,
}

/// Map the wallet's own code on both transports. Safe to call twice.
pub fn register_codes() {
    httpx::register_status(*INSUFFICIENT_FUNDS, 422);
    grpcx::register_code(*INSUFFICIENT_FUNDS, grpc::Code::FailedPrecondition);
}

/// Read `token=user,token=user`.
#[must_use]
pub fn parse_tokens(s: &str) -> Vec<(String, String)> {
    s.split(',')
        .filter_map(|pair| pair.trim().split_once('='))
        .filter(|(t, u)| !t.is_empty() && !u.is_empty())
        .map(|(t, u)| (t.to_owned(), u.to_owned()))
        .collect()
}

fn same(a: &[u8], b: &[u8]) -> bool {
    // Constant time in the content; the length of a token is not secret.
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Checks a bearer token against the known ones, in constant time, and
/// returns the typed principal.
pub fn verifier(tokens: Rc<Vec<(String, String)>>) -> impl AsyncFn(&Ctx, &str) -> Result<User> + 'static {
    async move |_ctx: &Ctx, token: &str| {
        let mut user = None;
        for (known, id) in tokens.iter() {
            if same(known.as_bytes(), token.as_bytes()) {
                user = Some(id.clone());
            }
        }
        user.map(|id| User { id }).ok_or_else(|| Error::new(Code::UNAUTHORIZED, "invalid token"))
    }
}

/// Writes the audit trail to the log.
pub struct LogAudit(pub Logger);

impl Audit for LogAudit {
    async fn record(&self, _ctx: &Ctx, t: &TransferDone) -> Result<()> {
        self.0.info("audit transfer", &[("id", &t.id), ("from", &t.from), ("to", &t.to), ("amount", &t.amount)]);
        Ok(())
    }
}

/// The service over `pool`, with the transfer made idempotent per caller.
#[must_use]
pub fn endpoints<T: Audit + 'static>(pool: &Pool, audit: Rc<T>) -> WalletEndpoints {
    let accounts = Rc::new(PgAccounts { pool: pool.clone() });
    let tx: Rc<dyn kakarot::TxManager> = Rc::new(TxManager::new(pool.clone()));
    let deposit = Rc::new(usecase::Deposit { accounts: accounts.clone(), tx: tx.clone() });
    let svc = Wallet {
        open: usecase::OpenAccount { accounts: accounts.clone() },
        get: usecase::GetAccount { accounts: accounts.clone() },
        deposit: deposit.clone(),
        transfer: usecase::Transfer { accounts: accounts.clone(), events: Rc::new(PgEvents { pool: pool.clone() }), tx },
        entries: usecase::ListEntries { accounts },
        import: usecase::ImportDeposits { deposit },
        audit: usecase::AuditTransfer { audit },
    };
    let mut eps = WalletEndpoints::new(Rc::new(svc));
    // A retried transfer with the same Idempotency-Key must not move money
    // twice, whichever instance or transport receives it. Keys are scoped
    // to the caller, so a guessed key replays nothing.
    let store = Rc::new(idempotency::Store::<TransferDone>::new(pool.clone()));
    let caller = |ctx: &Ctx| auth::from::<User>(ctx).map(|u| u.id.clone()).unwrap_or_default();
    eps.transfer = decorate(&Op::new("wallet", "Transfer"), eps.transfer, &[idempotent_for(store, caller)]);
    eps
}

/// The middleware HTTP and gRPC share: shed load, trace, recover, log and
/// bound every call, then demand an authenticated user.
#[must_use]
pub fn api(logger: &Logger) -> Vec<Middleware> {
    vec![
        load_shed(256),
        kakarot_otel::middleware(),
        outbox::carry(kakarot_otel::headers),
        middleware::default(logger.clone(), Duration::from_secs(5)),
        auth::authenticated::<User>(),
    ]
}

/// The HTTP router, behind bearer auth.
#[must_use]
pub fn router(eps: &WalletEndpoints, mws: &[Middleware], tokens: &Rc<Vec<(String, String)>>) -> Router {
    let r = Router::new();
    r.layer(kakarot_otel::http());
    r.layer(auth::bearer(verifier(tokens.clone())));
    r.handle_fn("GET /healthz", async |_ctx: Ctx, _req: &kinetio_http::Request<'_>| Response::new(StatusCode::OK));
    eps.register_http(&r, mws);
    r.serve_openapi("GET /openapi.json", httpx::Info::new("wallet", "0.1.0"));
    r
}

/// The gRPC service, behind the same bearer auth.
#[must_use]
pub fn grpc_service(eps: &WalletEndpoints, mws: &[Middleware], tokens: &Rc<Vec<(String, String)>>) -> grpcx::Service<WalletGrpc> {
    let svc = eps.grpc(mws);
    svc.intercept(grpcx::bearer(verifier(tokens.clone())));
    svc
}

/// The app for one core. Core 0 also runs the outbox relay.
///
/// # Errors
/// When there are no tokens or a listener cannot be bound.
pub fn build(core: usize, cfg: &Config) -> Result<App> {
    if cfg.tokens.is_empty() {
        return Err(Error::new(Code::INVALID, "wallet: no bearer tokens configured"));
    }
    register_codes();
    let logger = Logger::default();
    let pool = Pool::new(cfg.database.clone(), Options { max_conns: cfg.max_conns, ..Options::default() });
    let eps = endpoints(&pool, Rc::new(LogAudit(logger.clone())));
    let tokens = Rc::new(cfg.tokens.clone());
    let mws = api(&logger);
    let http = httpx::Server::bind(cfg.http.as_str(), router(&eps, &mws, &tokens)).map_err(Error::internal)?;
    let grpc = grpcx::Server::bind(cfg.grpc.as_str(), Routes::new().add_service(grpc_service(&eps, &mws, &tokens))).map_err(Error::internal)?;

    // transfer.completed: outbox row, relay, broker, audit_transfer.
    let broker = Memory::new();
    let consumer = Consumer::new("wallet", broker.clone()).logger(logger.clone()).extract(kakarot_otel::with_headers);
    eps.register_queue(&consumer, &[kakarot_otel::middleware(), middleware::default(logger.clone(), Duration::from_secs(30))]);

    let mut app = App::new("wallet").logger(logger.clone()).server(http).server(grpc).server(consumer);
    if core == 0 {
        let mut relay = outbox::Relay::new(pool.clone(), broker);
        relay.logger = logger;
        relay.interval = Duration::from_millis(200);
        app = app.server(relay);
    }
    Ok(app.on_stop(async move |_ctx: Ctx| {
        pool.close().await;
        Ok(())
    }))
}
