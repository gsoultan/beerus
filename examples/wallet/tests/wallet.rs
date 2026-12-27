//! The wallet: usecases with in-memory ports, and, with `DATABASE_URL`,
//! the whole service over HTTP and gRPC on PostgreSQL.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use kakarot::grpcx::{self, Named};
use kakarot::queue::{Consumer, Memory};
use kakarot::testkit::{self, Body, Ignore, Serving, TestServer};
use kakarot::{auth, Code, Ctx, Error, Messages, Page, Result, Server, Usecase};
use kakarot_data::kakarot_postgres::{Executor, Pool};
use kakarot_data::outbox;
use kinetio_http::grpc::{Channel, Routes};
use wallet::app;
use wallet::domain::{self, Account, Entry, ImportResult, TransferDone, User, INSUFFICIENT_FUNDS};
use wallet::service::{WalletEndpoints, WalletGrpc};
use wallet::usecase::{self, Accounts, Audit, Events};

#[derive(Default)]
struct MemAccounts {
    rows: RefCell<BTreeMap<String, Account>>,
    entries: RefCell<Vec<Entry>>,
}

impl Accounts for MemAccounts {
    async fn create(&self, _ctx: &Ctx, owner: &str) -> Result<Account> {
        let mut rows = self.rows.borrow_mut();
        let a = Account { id: format!("a{}", rows.len() + 1), owner: owner.into(), ..Account::default() };
        rows.insert(a.id.clone(), a.clone());
        Ok(a)
    }
    async fn get(&self, _ctx: &Ctx, id: &str) -> Result<Account> {
        self.rows.borrow().get(id).cloned().ok_or_else(|| Error::not_found("account", id))
    }
    async fn lock(&self, ctx: &Ctx, ids: &[&str]) -> Result<BTreeMap<String, Account>> {
        let mut out = BTreeMap::new();
        for id in ids {
            out.insert((*id).to_owned(), self.get(ctx, id).await?);
        }
        Ok(out)
    }
    async fn apply(&self, _ctx: &Ctx, a: &Account, kind: &str, delta: i64, reference: &str) -> Result<i64> {
        let mut rows = self.rows.borrow_mut();
        let row = rows.get_mut(&a.id).ok_or_else(|| Error::not_found("account", &a.id))?;
        row.balance += delta;
        self.entries.borrow_mut().push(Entry { account_id: a.id.clone(), kind: kind.into(), amount: delta, reference: reference.into(), ..Entry::default() });
        Ok(row.balance)
    }
    async fn entries(&self, _ctx: &Ctx, account_id: &str, _cursor: &str, _limit: usize) -> Result<Page<Entry>> {
        Ok(Page { items: self.entries.borrow().iter().filter(|e| e.account_id == account_id).cloned().collect(), next: String::new() })
    }
}

#[derive(Default)]
struct MemEvents(RefCell<Vec<String>>);

impl Events for MemEvents {
    async fn transfer_completed(&self, _ctx: &Ctx, t: &TransferDone) -> Result<()> {
        self.0.borrow_mut().push(t.id.clone());
        Ok(())
    }
}

#[derive(Default)]
struct MemAudit(RefCell<Vec<TransferDone>>);

impl Audit for MemAudit {
    async fn record(&self, _ctx: &Ctx, t: &TransferDone) -> Result<()> {
        self.0.borrow_mut().push(t.clone());
        Ok(())
    }
}

fn as_user(id: &str) -> Ctx {
    auth::with(&Ctx::background(), User { id: id.into() })
}

#[test]
fn transfer_rules() {
    kinetio::block_on(async {
        let accounts = Rc::new(MemAccounts::default());
        let events = Rc::new(MemEvents::default());
        let tx = Rc::new(testkit::Tx::default());
        let open = usecase::OpenAccount { accounts: accounts.clone() };
        let deposit = usecase::Deposit { accounts: accounts.clone(), tx: tx.clone() };
        let transfer = usecase::Transfer { accounts: accounts.clone(), events: events.clone(), tx: tx.clone() };

        let e = open.execute(Ctx::background(), domain::OpenAccount {}).await.unwrap_err();
        assert!(e.is(Code::UNAUTHORIZED));
        let a = open.execute(as_user("alice"), domain::OpenAccount {}).await.unwrap();
        let b = open.execute(as_user("bob"), domain::OpenAccount {}).await.unwrap();
        assert_eq!(deposit.execute(as_user("alice"), domain::Deposit { account_id: a.id.clone(), amount: 100 }).await.unwrap().balance, 100);

        // Bob cannot see, fund or drain Alice's account: it does not exist for him.
        let e = deposit.execute(as_user("bob"), domain::Deposit { account_id: a.id.clone(), amount: 1 }).await.unwrap_err();
        assert!(e.is(Code::NOT_FOUND));
        let move_ = |from: &str, to: &str, amount| domain::Transfer { from: from.into(), to: to.into(), amount, key: String::new() };
        assert!(transfer.execute(as_user("bob"), move_(&a.id, &b.id, 10)).await.unwrap_err().is(Code::NOT_FOUND));

        let e = transfer.execute(as_user("alice"), move_(&a.id, &b.id, 101)).await.unwrap_err();
        assert!(e.is(*INSUFFICIENT_FUNDS), "{e}");
        assert!(events.0.borrow().is_empty());

        let done = transfer.execute(as_user("alice"), move_(&a.id, &b.id, 40)).await.unwrap();
        assert_eq!((done.from_balance, accounts.rows.borrow()[&b.id].balance), (60, 40));
        assert_eq!(*events.0.borrow(), [done.id.clone()]);
        assert_eq!(accounts.entries.borrow().iter().filter(|e| e.reference == done.id).map(|e| e.amount).sum::<i64>(), 0);
        assert_eq!(tx.rollbacks(), 3);
    });
}

#[test]
fn import_stops_at_the_first_bad_line() {
    kinetio::block_on(async {
        let accounts = Rc::new(MemAccounts::default());
        let a = accounts.create(&Ctx::background(), "alice").await.unwrap();
        let deposit = Rc::new(usecase::Deposit { accounts: accounts.clone(), tx: Rc::new(testkit::Tx::default()) });
        let import = usecase::ImportDeposits { deposit };
        let line = |amount| domain::Deposit { account_id: a.id.clone(), amount };
        let res = import.stream(as_user("alice"), Messages::iter(vec![line(5), line(7)])).await.unwrap();
        assert_eq!(res, ImportResult { deposits: 2, total: 12 });
        let e = import.stream(as_user("alice"), Messages::iter(vec![line(1), line(0), line(9)])).await.unwrap_err();
        assert!(e.is(Code::INVALID));
        assert_eq!(accounts.rows.borrow()[&a.id].balance, 13);
    });
}

const ALICE: (&str, &str) = ("Authorization", "Bearer alice-secret");
const BOB: (&str, &str) = ("Authorization", "Bearer bob-secret");

#[test]
fn on_postgres_over_http_and_grpc() {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|v| !v.is_empty()) else { return };
    kinetio::block_on(async move {
        app::register_codes();
        let pool = Pool::connect(&url).unwrap();
        pool.batch("DROP TABLE IF EXISTS entries, accounts, outbox_events, idempotency_records").await.unwrap();
        wallet::data::migrate(&pool).await.unwrap();
        let audit = Rc::new(MemAudit::default());
        let eps = app::endpoints(&pool, audit.clone());
        let tokens = Rc::new(app::parse_tokens("alice-secret=alice, bob-secret=bob"));
        let mws = app::api(&kakarot::log::Memory::new().logger());
        let srv = Rc::new(TestServer::start(app::router(&eps, &mws, &tokens)).await);

        let broker = Memory::new();
        let consumer = Consumer::new("wallet", broker.clone());
        eps.register_queue(&consumer, &[]);
        let mut relay = outbox::Relay::new(pool.clone(), broker);
        relay.interval = Duration::from_millis(20);
        let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let grpc_url = format!("http://{}", listener.local_addr().unwrap());
        let grpc = grpcx::Server::on(listener, Routes::new().add_service(app::grpc_service(&eps, &mws, &tokens)));
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer), Rc::new(relay), Rc::new(grpc)];
        let serving = Serving::start(servers);

        // Authentication.
        assert_eq!(srv.send::<Ignore>("POST", "/accounts", Body::None, &[]).await.status, 401);
        assert_eq!(srv.send::<Ignore>("POST", "/accounts", Body::None, &[("Authorization", "Bearer nope")]).await.status, 401);
        assert_eq!(srv.send::<Ignore>("GET", "/healthz", Body::None, &[]).await.status, 200);

        let a = srv.send::<Account>("POST", "/accounts", Body::None, &[ALICE]).await;
        assert_eq!(a.status, 201);
        let a = a.body().id.clone();
        let b = srv.send::<Account>("POST", "/accounts", Body::None, &[BOB]).await.body().id.clone();
        assert_eq!(srv.send::<Ignore>("GET", &format!("/accounts/{a}"), Body::None, &[BOB]).await.status, 404);

        let funded = srv.send::<Account>("POST", &format!("/accounts/{a}/deposits"), Body::from(r#"{"amount":10000}"#), &[ALICE]).await;
        assert_eq!(funded.body().balance, 10000);
        assert_eq!(srv.send::<Ignore>("POST", &format!("/accounts/{a}/deposits"), Body::from(r#"{"amount":-1}"#), &[ALICE]).await.status, 400);

        // An idempotent transfer moves the money once.
        let rent = format!(r#"{{"from":"{a}","to":"{b}","amount":2500}}"#);
        let first = srv.send::<TransferDone>("POST", "/transfers", Body::from(rent.as_str()), &[ALICE, ("Idempotency-Key", "rent")]).await;
        assert_eq!((first.status, first.body().from_balance), (201, 7500));
        let again = srv.send::<TransferDone>("POST", "/transfers", Body::from(rent.as_str()), &[ALICE, ("Idempotency-Key", "rent")]).await;
        assert_eq!(again.body(), first.body());
        // The same key from another caller is another key.
        let bob_back = format!(r#"{{"from":"{b}","to":"{a}","amount":500}}"#);
        assert_eq!(srv.send::<TransferDone>("POST", "/transfers", Body::from(bob_back.as_str()), &[BOB, ("Idempotency-Key", "rent")]).await.status, 201);
        let balance = |id: String, who| {
            let srv = srv.clone();
            async move { srv.send::<Account>("GET", &format!("/accounts/{id}"), Body::None, &[who]).await.body().balance }
        };
        assert_eq!((balance(a.clone(), ALICE).await, balance(b.clone(), BOB).await), (8000, 2000));

        // Overdrawing: the custom code, as 422 over HTTP.
        let too_much = format!(r#"{{"from":"{b}","to":"{a}","amount":999999}}"#);
        let res = srv.send::<Ignore>("POST", "/transfers", Body::from(too_much.as_str()), &[BOB]).await;
        assert_eq!((res.status, res.error.code.as_str()), (422, "insufficient_funds"));

        // The ledger, a page at a time.
        let page = srv.send::<Page<Entry>>("GET", &format!("/accounts/{a}/entries?limit=2"), Body::None, &[ALICE]).await;
        assert_eq!(page.body().items.iter().map(|e| e.amount).collect::<Vec<_>>(), [10000, -2500]);
        let next = page.body().next.clone();
        let rest = srv.send::<Page<Entry>>("GET", &format!("/accounts/{a}/entries?limit=2&cursor={next}"), Body::None, &[ALICE]).await;
        assert_eq!(rest.body().items.iter().map(|e| e.amount).collect::<Vec<_>>(), [500]);

        // NDJSON import.
        let lines = format!("{{\"account_id\":\"{a}\",\"amount\":100}}\n{{\"account_id\":\"{a}\",\"amount\":200}}\n");
        let imported = srv.send::<ImportResult>("POST", "/deposits/import", Body::from(lines.as_str()), &[ALICE]).await;
        assert_eq!(imported.body(), &ImportResult { deposits: 2, total: 300 });

        // gRPC: the same endpoints, the same auth, the same codes.
        let remote = WalletEndpoints::grpc_client(grpcx::Client::new(Channel::connect(&grpc_url).await.unwrap(), WalletGrpc::NAME));
        let alice = grpcx::with_bearer(&Ctx::background(), "alice-secret");
        let e = remote.get_account.call(Ctx::background(), domain::GetAccount { id: a.clone() }).await.unwrap_err();
        assert!(e.is(Code::UNAUTHORIZED), "{e}");
        assert_eq!(remote.get_account.call(alice.clone(), domain::GetAccount { id: a.clone() }).await.unwrap().balance, 8300);
        let e = remote.transfer.call(alice.clone(), domain::Transfer { from: a.clone(), to: b.clone(), amount: 1 << 40, key: String::new() }).await.unwrap_err();
        assert!(e.is(*INSUFFICIENT_FUNDS), "{e}");

        // Forty opposite transfers at once: no deadlock, nothing lost.
        let mut runs = kinetio::JoinSet::new();
        for i in 0..40 {
            let (srv, a, b) = (srv.clone(), a.clone(), b.clone());
            runs.spawn(async move {
                let (body, who) = if i % 2 == 0 { (format!(r#"{{"from":"{a}","to":"{b}","amount":10}}"#), ALICE) } else { (format!(r#"{{"from":"{b}","to":"{a}","amount":10}}"#), BOB) };
                srv.send::<Ignore>("POST", "/transfers", Body::from(body.as_str()), &[who]).await.status
            });
        }
        while let Some(status) = runs.join_next().await {
            assert_eq!(status.unwrap(), 201);
        }
        let total: i64 = pool.query_one("SELECT sum(balance)::bigint FROM accounts", &[]).await.unwrap().get(0).unwrap();
        assert_eq!(total, 10300);
        assert_eq!(balance(a.clone(), ALICE).await, 8300);

        // Every committed transfer reaches the audit consumer.
        testkit::eventually(Duration::from_secs(5), "42 audited transfers", || audit.0.borrow().len() == 42).await;
        serving.stop().await;
        pool.batch("DROP TABLE entries, accounts, outbox_events, idempotency_records").await.unwrap();
    });
}
