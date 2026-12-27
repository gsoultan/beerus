//! The orders example: usecases with in-memory ports, the API over HTTP
//! and gRPC, and, with `DATABASE_URL`, the whole thing on PostgreSQL.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::grpcx::{self, Named};
use kakarot::httpx::Router;
use kakarot::queue::{Consumer, Memory};
use kakarot::testkit::{self, Body, Ignore, Serving, TestServer};
use kakarot::{next_page, Code, Ctx, Error, Page, PageRequest, Result, Server, TxManager, Usecase};
use kakarot_data::kakarot_postgres::{Executor, Pool};
use kakarot_data::outbox;
use kinetio_http::grpc::{Channel, Routes};
use orders::domain::{self, GetOrder, LineItem, ListOrders, Order};
use orders::service::{OrderEndpoints, OrderGrpc, Orders};
use orders::usecase::{self, Events, Notifier, OrderRepository};

#[derive(Default)]
struct MemOrders {
    rows: RefCell<Vec<Order>>,
}

impl OrderRepository for MemOrders {
    async fn create(&self, _ctx: &Ctx, o: &mut Order) -> Result<()> {
        let mut rows = self.rows.borrow_mut();
        o.id = format!("o{}", rows.len() + 1);
        o.created_at = format!("2026-01-01T00:00:{:02}Z", rows.len());
        rows.push(o.clone());
        Ok(())
    }
    async fn get(&self, _ctx: &Ctx, id: &str) -> Result<Order> {
        self.rows.borrow().iter().find(|o| o.id == id).cloned().ok_or_else(|| Error::not_found("order", id))
    }
    async fn list_by_customer(&self, _ctx: &Ctx, customer_id: &str, cursor: &str, limit: usize) -> Result<Page<Order>> {
        let after: usize = cursor.parse().unwrap_or(0);
        let rows: Vec<Order> = self.rows.borrow().iter().filter(|o| o.customer_id == customer_id).skip(after).take(limit + 1).cloned().collect();
        let mut p = next_page(rows, limit, |o| Order { items: Vec::new(), ..o.clone() }, |_| 0);
        if !p.next.is_empty() {
            p.next = (after + limit).to_string();
        }
        Ok(p)
    }
}

#[derive(Default)]
struct MemEvents {
    placed: RefCell<Vec<String>>,
    fail: bool,
}

impl Events for MemEvents {
    async fn order_placed(&self, _ctx: &Ctx, o: &Order) -> Result<()> {
        if self.fail {
            return Err(Error::new(Code::UNAVAILABLE, "outbox down"));
        }
        self.placed.borrow_mut().push(o.id.clone());
        Ok(())
    }
}

#[derive(Default)]
struct MemNotifier(RefCell<Vec<String>>);

impl Notifier for MemNotifier {
    async fn order_placed(&self, _ctx: &Ctx, o: &Order) -> Result<()> {
        self.0.borrow_mut().push(o.id.clone());
        Ok(())
    }
}

fn place(customer: &str) -> domain::PlaceOrder {
    domain::PlaceOrder { customer_id: customer.into(), items: vec![LineItem { sku: "sku-1".into(), quantity: 2 }], key: String::new() }
}

fn service(orders: Rc<MemOrders>, events: Rc<MemEvents>, tx: Rc<dyn TxManager>) -> Orders<MemOrders, MemEvents, MemNotifier> {
    Orders {
        place: usecase::PlaceOrder { orders: orders.clone(), events, tx },
        get: usecase::GetOrder { orders: orders.clone() },
        list: usecase::ListOrders { orders: orders.clone() },
        export: usecase::ExportOrders { orders },
        notify: usecase::NotifyOrderPlaced { notifier: Rc::new(MemNotifier::default()) },
    }
}

#[test]
fn placing_writes_the_order_and_its_event_in_one_transaction() {
    kinetio::block_on(async {
        let orders = Rc::new(MemOrders::default());
        let events = Rc::new(MemEvents::default());
        let tx = Rc::new(testkit::Tx::default());
        let uc = usecase::PlaceOrder { orders: orders.clone(), events: events.clone(), tx: tx.clone() };
        let o = uc.execute(Ctx::background(), place("c1")).await.unwrap();
        assert_eq!((o.id.as_str(), o.status.as_str()), ("o1", domain::STATUS_PLACED));
        assert_eq!(*events.placed.borrow(), ["o1"]);
        assert_eq!((tx.commits(), tx.rollbacks()), (1, 0));

        // When the event cannot be written, nothing is committed.
        let failing = Rc::new(MemEvents { fail: true, ..MemEvents::default() });
        let uc = usecase::PlaceOrder { orders, events: failing, tx: tx.clone() };
        let e = uc.execute(Ctx::background(), place("c1")).await.unwrap_err();
        assert!(e.is(Code::UNAVAILABLE));
        assert_eq!(tx.rollbacks(), 1);
    });
}

#[test]
fn the_api_over_http_and_grpc() {
    kinetio::block_on(async {
        let orders = Rc::new(MemOrders::default());
        let eps = OrderEndpoints::new(Rc::new(service(orders, Rc::default(), Rc::new(testkit::Tx::default()))));
        let r = Router::new();
        eps.register_http(&r, &[]);
        let srv = TestServer::start(r).await;

        let body = r#"{"customer_id":"c1","items":[{"sku":"a","quantity":1}]}"#;
        let res = srv.send::<Order>("POST", "/orders", Body::from(body), &[]).await;
        assert_eq!(res.status, 201);
        let id = res.body().id.clone();

        let res = srv.send::<Ignore>("POST", "/orders", Body::from(r#"{"customer_id":"","items":[{"sku":"","quantity":0}]}"#), &[]).await;
        assert_eq!(res.status, 400);
        for f in ["customer_id", "items[0].sku", "items[0].quantity"] {
            assert!(res.error.fields.contains_key(f), "{f}: {:?}", res.error.fields);
        }

        assert_eq!(srv.send::<Order>("GET", &format!("/orders/{id}"), Body::None, &[]).await.body().items.len(), 1);
        assert_eq!(srv.send::<Ignore>("GET", "/orders/nope", Body::None, &[]).await.status, 404);
        assert_eq!(srv.send::<Ignore>("GET", "/orders", Body::None, &[]).await.status, 400);

        for _ in 0..2 {
            srv.send::<Order>("POST", "/orders", Body::from(body), &[]).await;
        }
        let page = srv.send::<Page<Order>>("GET", "/orders?customer_id=c1&limit=2", Body::None, &[]).await;
        assert_eq!(page.body().items.len(), 2);
        let next = page.body().next.clone();
        let rest = srv.send::<Page<Order>>("GET", &format!("/orders?customer_id=c1&limit=2&cursor={next}"), Body::None, &[]).await;
        assert_eq!((rest.body().items.len(), rest.body().next.as_str()), (1, ""));

        let export = srv.send::<Ignore>("GET", "/orders/export?customer_id=c1", Body::None, &[]).await;
        assert_eq!(String::from_utf8_lossy(&export.raw).lines().count(), 3);

        // The same endpoints over gRPC.
        let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = Rc::new(grpcx::Server::on(listener, Routes::new().add_service(eps.grpc(&[]))));
        let servers: Vec<Rc<dyn Server>> = vec![server];
        let serving = Serving::start(servers);
        let remote = OrderEndpoints::grpc_client(grpcx::Client::new(Channel::connect(&url).await.unwrap(), OrderGrpc::NAME));
        let got = remote.get_order.call(Ctx::background(), GetOrder { id: id.clone() }).await.unwrap();
        assert_eq!(got.items, [LineItem { sku: "a".into(), quantity: 1 }]);
        let page = remote.list_orders.call(Ctx::background(), ListOrders { customer_id: "c1".into(), page: PageRequest { cursor: String::new(), limit: 2 } }).await.unwrap();
        assert_eq!(page.items.len(), 2);
        let e = remote.get_order.call(Ctx::background(), GetOrder { id: "nope".into() }).await.unwrap_err();
        assert!(e.is(Code::NOT_FOUND));
        let all = remote.export_orders.call(Ctx::background(), domain::ExportOrders { customer_id: "c1".into() }).collect().await.unwrap();
        assert_eq!(all.len(), 3);
        serving.stop().await;
        srv.stop().await;
    });
}

#[test]
fn on_postgres_with_outbox_and_idempotency() {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|v| !v.is_empty()) else { return };
    kinetio::block_on(async move {
        let pool = Pool::connect(&url).unwrap();
        pool.batch("DROP TABLE IF EXISTS order_items, orders, outbox_events, idempotency_records").await.unwrap();
        orders::data::migrate(&pool).await.unwrap();
        let log = kakarot::log::Memory::new();
        let eps = orders::app::endpoints(&pool, &log.logger());
        let r = Router::new();
        eps.register_http(&r, &[]);
        let srv = TestServer::start(r).await;
        let broker = Memory::new();
        let consumer = Consumer::new("order", broker.clone());
        eps.register_queue(&consumer, &[]);
        let mut relay = outbox::Relay::new(pool.clone(), broker);
        relay.interval = Duration::from_millis(20);
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer), Rc::new(relay)];
        let serving = Serving::start(servers);

        let body = r#"{"customer_id":"c1","items":[{"sku":"b","quantity":1},{"sku":"a","quantity":3}]}"#;
        let first = srv.send::<Order>("POST", "/orders", Body::from(body), &[("Idempotency-Key", "k1")]).await;
        assert_eq!(first.status, 201);
        let again = srv.send::<Order>("POST", "/orders", Body::from(body), &[("Idempotency-Key", "k1")]).await;
        assert_eq!(again.body(), first.body(), "a repeated key replays the first order");
        let id = first.body().id.clone();
        let n: i64 = pool.query_one("SELECT count(*) FROM orders", &[]).await.unwrap().get(0).unwrap();
        assert_eq!(n, 1);

        let got = srv.send::<Order>("GET", &format!("/orders/{id}"), Body::None, &[]).await;
        assert_eq!(got.body().items.iter().map(|i| i.sku.as_str()).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(srv.send::<Ignore>("GET", "/orders/not-a-uuid", Body::None, &[]).await.status, 404);

        for _ in 0..2 {
            srv.send::<Order>("POST", "/orders", Body::from(body), &[]).await;
        }
        let mut seen = Vec::new();
        let mut cursor = String::new();
        loop {
            let p = srv.send::<Page<Order>>("GET", &format!("/orders?customer_id=c1&limit=2&cursor={cursor}"), Body::None, &[]).await;
            seen.extend(p.body().items.iter().map(|o| o.id.clone()));
            if p.body().next.is_empty() {
                break;
            }
            cursor = p.body().next.clone();
        }
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0], id);
        let export = srv.send::<Ignore>("GET", "/orders/export?customer_id=c1", Body::None, &[]).await;
        assert_eq!(String::from_utf8_lossy(&export.raw).lines().count(), 3);

        // Each committed order's event reaches the consumer.
        testkit::eventually(Duration::from_secs(5), "three notifications", || log.lines().iter().filter(|l| l.contains("order placed")).count() == 3).await;
        serving.stop().await;
        srv.stop().await;
        pool.batch("DROP TABLE order_items, orders, outbox_events, idempotency_records").await.unwrap();
    });
}
