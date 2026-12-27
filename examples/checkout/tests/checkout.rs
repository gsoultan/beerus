//! The checkout: the handlers with in-memory ports, and, with
//! `DATABASE_URL`, the whole saga on PostgreSQL. With `NATS_URL` or
//! `KAFKA_BROKERS` as well, the events travel through that broker instead
//! of in process.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, SystemTime};

use checkout::app::{self, BrokerConfig, DemoPayments, DemoWarehouse, LogNotifier};
use checkout::domain::{self, Handled, Item, Line, Order, OrderPaid, OrderPlaced, OrderUpdated, Product, Record, RefundDue, CANCELLED, PAID, PENDING, SHIPPED};
use checkout::service::CheckoutEndpoints;
use checkout::usecase::{self, Catalog, Deps, Events, ExpireOrders, Orders, Payments, Ports};
use kakarot::queue::Consumer;
use kakarot::testkit::{self, Body, Ignore, Serving, TestServer};
use kakarot::{Code, Ctx, Error, Logger, Result, Server, Usecase};
use kakarot_data::kakarot_postgres::{Executor, Pool};
use kakarot_data::outbox;
use kinetio::sync::Notify;

/// Products, orders and events in memory.
#[derive(Default)]
struct Mem {
    stock: RefCell<BTreeMap<String, i64>>,
    orders: RefCell<BTreeMap<String, Record>>,
    events: RefCell<Vec<String>>,
}

impl Catalog for Mem {
    async fn add(&self, _ctx: &Ctx, p: Product) -> Result<Product> {
        self.stock.borrow_mut().insert(p.sku.clone(), p.stock);
        Ok(p)
    }
    async fn get(&self, _ctx: &Ctx, sku: &str) -> Result<Product> {
        let stock = *self.stock.borrow().get(sku).ok_or_else(|| Error::not_found("product", sku))?;
        Ok(Product { sku: sku.into(), stock, ..Product::default() })
    }
    async fn reserve(&self, _ctx: &Ctx, items: &[Item]) -> Result<Vec<Line>> {
        let mut stock = self.stock.borrow_mut();
        for it in items {
            let s = stock.get_mut(&it.sku).ok_or_else(|| Error::not_found("product", &it.sku))?;
            if *s < it.qty {
                return Err(Error::new(*domain::OUT_OF_STOCK, "not enough stock"));
            }
            *s -= it.qty;
        }
        Ok(items.iter().map(|i| Line { sku: i.sku.clone(), qty: i.qty, price: 100 }).collect())
    }
    async fn release(&self, _ctx: &Ctx, lines: &[Line]) -> Result<()> {
        for l in lines {
            *self.stock.borrow_mut().entry(l.sku.clone()).or_default() += l.qty;
        }
        Ok(())
    }
}

impl Orders for Mem {
    async fn create(&self, _ctx: &Ctx, r: &Record, _note: &str) -> Result<Order> {
        let mut r = r.clone();
        r.order.id = format!("o{}", self.orders.borrow().len() + 1);
        self.orders.borrow_mut().insert(r.order.id.clone(), r.clone());
        Ok(r.order)
    }
    async fn get(&self, _ctx: &Ctx, id: &str) -> Result<Record> {
        self.orders.borrow().get(id).cloned().ok_or_else(|| Error::not_found("order", id))
    }
    async fn lock(&self, ctx: &Ctx, id: &str) -> Result<Record> {
        Orders::get(self, ctx, id).await
    }
    async fn save(&self, _ctx: &Ctx, r: &Record, _note: &str) -> Result<()> {
        self.orders.borrow_mut().insert(r.order.id.clone(), r.clone());
        Ok(())
    }
    async fn stale(&self, _ctx: &Ctx, _before: SystemTime, _limit: usize) -> Result<Vec<String>> {
        Ok(self.orders.borrow().values().filter(|r| r.order.status == PENDING).map(|r| r.order.id.clone()).collect())
    }
}

impl Events for Mem {
    async fn placed(&self, _ctx: &Ctx, e: &OrderPlaced) -> Result<()> {
        self.events.borrow_mut().push(format!("placed {}", e.order_id));
        Ok(())
    }
    async fn paid(&self, _ctx: &Ctx, e: &OrderPaid) -> Result<()> {
        self.events.borrow_mut().push(format!("paid {}", e.order_id));
        Ok(())
    }
    async fn refund_due(&self, _ctx: &Ctx, e: &RefundDue) -> Result<()> {
        self.events.borrow_mut().push(format!("refund_due {} {}", e.order_id, e.charge_id));
        Ok(())
    }
    async fn updated(&self, _ctx: &Ctx, e: &OrderUpdated) -> Result<()> {
        self.events.borrow_mut().push(format!("updated {} {}", e.order_id, e.status));
        Ok(())
    }
}

/// [`DemoPayments`], plus `tok_down` (always down) and `tok_gate` (waits
/// until the test opens the gate).
#[derive(Default)]
struct TestPayments {
    demo: DemoPayments,
    gate: Notify,
    gated: RefCell<u32>,
}

impl Payments for TestPayments {
    async fn charge(&self, ctx: &Ctx, key: &str, token: &str, amount: i64) -> Result<String> {
        match token {
            "tok_down" => Err(Error::new(Code::UNAVAILABLE, "payment provider is down")),
            "tok_gate" => {
                *self.gated.borrow_mut() += 1;
                self.gate.notified().await;
                self.demo.charge(ctx, key, "tok_ok", amount).await
            }
            _ => self.demo.charge(ctx, key, token, amount).await,
        }
    }
    async fn refund(&self, ctx: &Ctx, charge_id: &str) -> Result<()> {
        self.demo.refund(ctx, charge_id).await
    }
}

fn quiet_payments() -> TestPayments {
    TestPayments { demo: DemoPayments::new(Logger::discard()), ..TestPayments::default() }
}

struct MemPorts;

impl Ports for MemPorts {
    type Catalog = Mem;
    type Orders = Mem;
    type Events = Mem;
    type Payments = TestPayments;
    type Warehouse = DemoWarehouse;
    type Notifier = LogNotifier;
}

fn mem_deps() -> (Rc<Mem>, Rc<TestPayments>, Rc<Deps<MemPorts>>) {
    let mem = Rc::new(Mem::default());
    let pay = Rc::new(quiet_payments());
    let deps = Rc::new(Deps {
        catalog: mem.clone(),
        orders: mem.clone(),
        events: mem.clone(),
        payments: pay.clone(),
        warehouse: Rc::new(DemoWarehouse),
        notifier: Rc::new(LogNotifier(Logger::discard())),
        tx: Rc::new(testkit::Tx::default()),
    });
    (mem, pay, deps)
}

fn order(token: &str, qty: i64) -> domain::PlaceOrder {
    domain::PlaceOrder { customer: "ana".into(), items: vec![Item { sku: "tea".into(), qty }], payment_token: token.into(), key: String::new() }
}

#[test]
fn handlers_cope_with_repeats_declines_and_late_charges() {
    kinetio::block_on(async {
        let (mem, _pay, d) = mem_deps();
        let ctx = Ctx::background;
        mem.add(&ctx(), Product { sku: "tea".into(), stock: 10, ..Product::default() }).await.unwrap();
        let place = usecase::PlaceOrder(d.clone());
        let charge = usecase::ChargePayment(d.clone());

        // Approved, then a repeated message is skipped.
        let o = place.execute(ctx(), order("tok_ok", 2)).await.unwrap();
        assert_eq!((o.status.as_str(), o.total), (PENDING, 200));
        assert_eq!(charge.execute(ctx(), OrderPlaced { order_id: o.id.clone() }).await.unwrap(), Handled::default());
        assert_eq!(charge.execute(ctx(), OrderPlaced { order_id: o.id.clone() }).await.unwrap(), Handled { skipped: true });
        assert_eq!(mem.orders.borrow()[&o.id].order.status, PAID);
        let shipped = usecase::ShipOrder(d.clone());
        shipped.execute(ctx(), OrderPaid { order_id: o.id.clone() }).await.unwrap();
        assert_eq!(mem.orders.borrow()[&o.id].order.tracking, format!("TRK-{}", o.id));

        // Declined: cancelled and the stock returned.
        let o = place.execute(ctx(), order("tok_declined", 3)).await.unwrap();
        assert_eq!(mem.stock.borrow()["tea"], 5);
        charge.execute(ctx(), OrderPlaced { order_id: o.id.clone() }).await.unwrap();
        assert_eq!((mem.orders.borrow()[&o.id].order.status.as_str(), mem.stock.borrow()["tea"]), (CANCELLED, 8));

        // An outage asks for the message again and leaves the order pending.
        let o = place.execute(ctx(), order("tok_down", 1)).await.unwrap();
        assert!(charge.execute(ctx(), OrderPlaced { order_id: o.id.clone() }).await.unwrap_err().is(Code::UNAVAILABLE));
        assert_eq!(mem.orders.borrow()[&o.id].order.status, PENDING);

        // A charge in flight when the expiry job cancels the order lands on
        // a cancelled order, and is refunded.
        mem.orders.borrow_mut().get_mut(&o.id).unwrap().payment_token = "tok_gate".into();
        let in_flight = kinetio::spawn({
            let (d, id) = (d.clone(), o.id.clone());
            async move { usecase::ChargePayment(d).execute(Ctx::background(), OrderPlaced { order_id: id }).await }
        });
        testkit::eventually(Duration::from_secs(5), "the charge to start", || *_pay.gated.borrow() > 0).await;
        let clock = testkit::Clock::new(SystemTime::now());
        let expire = ExpireOrders { deps: d.clone(), after: Duration::from_secs(60), now: clock.now_fn() };
        assert_eq!(expire.run(&ctx()).await.unwrap(), 1);
        assert_eq!(mem.orders.borrow()[&o.id].order.reason, "payment timed out");
        _pay.gate.notify_waiters();
        in_flight.await.unwrap().unwrap();
        let r = mem.orders.borrow()[&o.id].clone();
        assert_eq!((r.order.status.as_str(), r.charge_id.as_str()), (CANCELLED, format!("ch_{}", o.id).as_str()));
        assert!(mem.events.borrow().contains(&format!("refund_due {} ch_{}", o.id, o.id)));

        // Cancelling: once pending, twice harmless, never after payment.
        let cancel = usecase::CancelOrder(d.clone());
        let o = place.execute(ctx(), order("tok_ok", 1)).await.unwrap();
        assert_eq!(cancel.execute(ctx(), domain::CancelOrder { id: o.id.clone() }).await.unwrap().status, CANCELLED);
        assert_eq!(cancel.execute(ctx(), domain::CancelOrder { id: o.id.clone() }).await.unwrap().status, CANCELLED);
        let paid = mem.orders.borrow().values().find(|r| r.order.status == SHIPPED).unwrap().order.id.clone();
        assert!(cancel.execute(ctx(), domain::CancelOrder { id: paid }).await.unwrap_err().is(Code::CONFLICT));
        assert!(place.execute(ctx(), order("tok_ok", 100)).await.unwrap_err().is(*domain::OUT_OF_STOCK));
    });
}

async fn status_of(srv: &TestServer, id: &str, want: &str) -> Order {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let o = srv.send::<Order>("GET", &format!("/orders/{id}"), Body::None, &[]).await.body().clone();
        if o.status == want || std::time::Instant::now() > deadline {
            assert_eq!(o.status, want, "{o:?}");
            return o;
        }
        kinetio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn stock(pool: &Pool) -> i64 {
    pool.query_one("SELECT stock FROM products WHERE sku = 'tea'", &[]).await.unwrap().get(0).unwrap()
}

#[test]
fn the_saga_on_postgres() {
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|v| !v.is_empty()) else { return };
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let broker_cfg = match (env("NATS_URL"), env("KAFKA_BROKERS")) {
        (Some(url), _) => BrokerConfig::Nats(url),
        (None, Some(seeds)) => BrokerConfig::Kafka(seeds.split(',').map(str::to_owned).collect()),
        (None, None) => BrokerConfig::Memory,
    };
    kinetio::block_on(async move {
        app::register_codes();
        let pool = Pool::connect(&url).unwrap();
        pool.batch("DROP TABLE IF EXISTS checkout_steps, checkout_lines, checkout_orders, products, outbox_events, idempotency_records").await.unwrap();
        checkout::data::migrate(&pool).await.unwrap();
        let log = kakarot::log::Memory::new();
        let pay = Rc::new(quiet_payments());
        let deps = app::deps(&pool, pay.clone(), Rc::new(DemoWarehouse), Rc::new(LogNotifier(log.logger())));
        let eps: CheckoutEndpoints = app::endpoints(&pool, &deps);
        let srv = TestServer::start(app::router(&eps, &Logger::discard())).await;
        let (publisher, subscriber) = app::broker(&broker_cfg, &Logger::discard()).unwrap();
        let consumer = Consumer::new("checkout", subscriber);
        eps.register_queue(&consumer, &[]);
        let mut relay = outbox::Relay::new(pool.clone(), publisher);
        relay.interval = Duration::from_millis(20);
        let servers: Vec<Rc<dyn Server>> = vec![Rc::new(consumer), Rc::new(relay)];
        let serving = Serving::start(servers);

        let product = r#"{"sku":"tea","name":"Green tea","price":500,"stock":10}"#;
        assert_eq!(srv.send::<Product>("POST", "/products", Body::from(product), &[]).await.status, 201);
        assert_eq!(srv.send::<Ignore>("POST", "/products", Body::from(product), &[]).await.status, 409);
        let place = |token: &str, qty: i64| format!(r#"{{"customer":"ana","payment_token":"{token}","items":[{{"sku":"tea","qty":{qty}}}]}}"#);

        // Happy path: pending at once, shipped a moment later.
        let first = srv.send::<Order>("POST", "/orders", Body::from(place("tok_ok", 2).as_str()), &[("Idempotency-Key", "cart-1")]).await;
        assert_eq!((first.status, first.body().status.as_str(), first.body().total), (201, PENDING, 1000));
        let again = srv.send::<Order>("POST", "/orders", Body::from(place("tok_ok", 2).as_str()), &[("Idempotency-Key", "cart-1")]).await;
        assert_eq!(again.body().id, first.body().id);
        let shipped = status_of(&srv, &first.body().id, SHIPPED).await;
        assert!(shipped.tracking.starts_with("TRK-"));
        assert_eq!(shipped.steps.iter().map(|s| s.status.as_str()).collect::<Vec<_>>(), [PENDING, PAID, SHIPPED]);
        assert_eq!(stock(&pool).await, 8);

        // Declined: accepted, then cancelled and the stock returned.
        let declined = srv.send::<Order>("POST", "/orders", Body::from(place("tok_declined", 3).as_str()), &[]).await.body().clone();
        assert_eq!(status_of(&srv, &declined.id, CANCELLED).await.reason, "payment declined");
        assert_eq!(stock(&pool).await, 8);

        // Flaky: the retry middleware rides out the first failures.
        let flaky = srv.send::<Order>("POST", "/orders", Body::from(place("tok_flaky", 1).as_str()), &[]).await.body().clone();
        status_of(&srv, &flaky.id, SHIPPED).await;

        // Two customers, one item left at the end.
        let res = srv.send::<Ignore>("POST", "/orders", Body::from(place("tok_ok", 50).as_str()), &[]).await;
        assert_eq!((res.status, res.error.code.as_str()), (409, "out_of_stock"));
        assert!(res.error.fields.contains_key("items[0].qty"));

        // Cancel while the charge is in the provider: the cancel wins and
        // the late charge is refunded.
        let slow = srv.send::<Order>("POST", "/orders", Body::from(place("tok_gate", 1).as_str()), &[]).await.body().clone();
        testkit::eventually(Duration::from_secs(5), "the charge to start", || *pay.gated.borrow() > 0).await;
        let cancelled = srv.send::<Order>("POST", &format!("/orders/{}/cancel", slow.id), Body::None, &[]).await;
        assert_eq!(cancelled.body().status, CANCELLED);
        pay.gate.notify_waiters();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !srv.send::<Order>("GET", &format!("/orders/{}", slow.id), Body::None, &[]).await.body().refunded {
            assert!(std::time::Instant::now() < deadline, "never refunded");
            kinetio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(*pay.demo.refunds.borrow(), [format!("ch_{}", slow.id)]);
        let shipped_paid = srv.send::<Ignore>("POST", &format!("/orders/{}/cancel", first.body().id), Body::None, &[]).await;
        assert_eq!(shipped_paid.status, 409);

        // The provider is down for good: the expiry job cancels the order.
        let stuck = srv.send::<Order>("POST", "/orders", Body::from(place("tok_down", 1).as_str()), &[]).await.body().clone();
        let before = stock(&pool).await;
        let clock = testkit::Clock::new(SystemTime::now());
        clock.advance(Duration::from_secs(3600));
        let expire = ExpireOrders { deps: deps.clone(), after: Duration::from_secs(60), now: clock.now_fn() };
        assert_eq!(expire.run(&Ctx::background()).await.unwrap(), 1);
        assert_eq!(status_of(&srv, &stuck.id, CANCELLED).await.reason, "payment timed out");
        assert_eq!(stock(&pool).await, before + 1);

        // Every change reached the customer.
        testkit::eventually(Duration::from_secs(5), "notifications", || log.lines().iter().filter(|l| l.contains("notify customer")).count() == 8).await;
        serving.stop().await;
        pool.batch("DROP TABLE checkout_steps, checkout_lines, checkout_orders, products, outbox_events, idempotency_records").await.unwrap();
    });
}
