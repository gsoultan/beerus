#![allow(missing_docs)]
//! The `#[service]`, `HttpRequest` and `Schema` macros end to end: HTTP,
//! a queue and gRPC from one trait.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use kakarot::grpcx::{self, Named};
use kakarot::httpx::{self, FromHttp, HttpInput, Router};
use kakarot::middleware::Validate;
use kakarot::queue::{Consumer, Memory};
use kakarot::testkit::{self, Body, Ignore, Serving, TestServer};
use kakarot::{Code, Ctx, Error, HttpRequest, Messages, Page, PageRequest, Result, Schema, Server as _, Sink};
use kinetio_http::grpc::{Channel, Routes};
use kinetio_http::json::{FromJson, ToJson};
use kinetio_http::protobuf::Message;

#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Order {
    #[proto(1)]
    pub id: String,
    #[proto(2)]
    #[json(rename = "customer_id")]
    pub customer: String,
    #[proto(3)]
    pub note: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct PlaceOrder {
    #[proto(1)]
    pub customer_id: String,
    #[proto(2)]
    #[http(header = "Idempotency-Key")]
    pub key: String,
}

impl Validate for PlaceOrder {
    fn validate(&self) -> Result<()> {
        if self.customer_id.is_empty() {
            return Err(Error::invalid("invalid order", [("customer_id", "required")]));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct GetOrder {
    #[proto(1)]
    #[http(path = "id")]
    pub id: String,
}

#[derive(Clone, Debug, Default, PartialEq, HttpRequest)]
pub struct ListOrders {
    #[http(query = "customer_id")]
    pub customer_id: String,
    #[http(flatten)]
    pub page: PageRequest,
}

#[kakarot::service("order")]
pub trait OrderService {
    #[http("POST /orders")]
    #[grpc]
    async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order>;
    #[http("GET /orders/{id}")]
    #[grpc]
    async fn get_order(&self, ctx: Ctx, input: GetOrder) -> Result<Order>;
    #[http("GET /orders")]
    async fn list_orders(&self, ctx: Ctx, input: ListOrders) -> Result<Page<Order>>;
    /// Every order, one at a time.
    #[http("GET /orders/{id}/export")]
    #[grpc]
    fn export_orders(&self, ctx: Ctx, input: GetOrder) -> Messages<Order>;
    #[grpc]
    async fn import_orders(&self, ctx: Ctx, input: Messages<Order>) -> Result<Order>;
    #[http("GET /orders/live")]
    #[grpc]
    async fn live(&self, ctx: Ctx, input: Messages<Order>, out: Sink<Order>) -> Result<()>;
    #[queue("order.placed")]
    async fn notify(&self, ctx: Ctx, input: Order) -> Result<()>;
}

#[derive(Default)]
struct Svc {
    notified: RefCell<Vec<String>>,
}

impl OrderService for Svc {
    async fn place_order(&self, _ctx: Ctx, input: PlaceOrder) -> Result<Order> {
        Ok(Order { id: format!("o-{}", input.key), customer: input.customer_id, note: None })
    }
    async fn get_order(&self, _ctx: Ctx, input: GetOrder) -> Result<Order> {
        if input.id == "missing" {
            return Err(Error::not_found("order", &input.id));
        }
        Ok(Order { id: input.id, ..Order::default() })
    }
    async fn list_orders(&self, _ctx: Ctx, input: ListOrders) -> Result<Page<Order>> {
        let n = input.page.size(2, 10);
        Ok(Page { items: (0..n).map(|i| Order { id: i.to_string(), customer: input.customer_id.clone(), note: None }).collect(), next: String::new() })
    }
    fn export_orders(&self, _ctx: Ctx, input: GetOrder) -> Messages<Order> {
        Messages::iter((0..2).map(move |i| Order { id: format!("{}-{i}", input.id), ..Order::default() }))
    }
    async fn import_orders(&self, _ctx: Ctx, input: Messages<Order>) -> Result<Order> {
        let all = input.collect().await?;
        Ok(Order { id: all.len().to_string(), ..Order::default() })
    }
    async fn live(&self, _ctx: Ctx, mut input: Messages<Order>, out: Sink<Order>) -> Result<()> {
        while let Some(o) = input.next().await {
            let mut o = o?;
            o.note = Some("seen".into());
            out.send(o).await?;
        }
        Ok(())
    }
    async fn notify(&self, _ctx: Ctx, input: Order) -> Result<()> {
        self.notified.borrow_mut().push(input.id);
        Ok(())
    }
}

#[test]
fn http_from_the_trait() {
    kinetio::block_on(async {
        let eps = OrderEndpoints::new(Rc::new(Svc::default()));
        let r = Router::new();
        eps.register_http(&r, &[]);
        r.serve_openapi("GET /openapi.json", httpx::Info::new("orders", "1"));
        let srv = TestServer::start(r).await;

        let res = srv.send::<Order>("POST", "/orders", Body::from(r#"{"customer_id":"c1"}"#), &[("Idempotency-Key", "k1")]).await;
        assert_eq!(res.status, 201);
        assert_eq!(res.body(), &Order { id: "o-k1".into(), customer: "c1".into(), note: None });

        let res = srv.send::<Ignore>("POST", "/orders", Body::from(r#"{"customer_id":""}"#), &[]).await;
        assert_eq!(res.status, 400);
        assert_eq!(res.error.fields.get("customer_id").map(String::as_str), Some("required"));

        let res = srv.send::<Ignore>("POST", "/orders", Body::from(r#"{"customer_id":"c","extra":1}"#), &[]).await;
        assert_eq!(res.status, 400);
        assert_eq!(res.error.fields.get("extra").map(String::as_str), Some("unknown field"));

        let res = srv.send::<Order>("GET", "/orders/a%20b", Body::None, &[]).await;
        assert_eq!(res.body().id, "a b");
        let res = srv.send::<Ignore>("GET", "/orders/missing", Body::None, &[]).await;
        assert_eq!((res.status, res.error.code.as_str()), (404, "not_found"));

        let res = srv.send::<Page<Order>>("GET", "/orders?customer_id=c9&limit=3", Body::None, &[]).await;
        assert_eq!(res.body().items.len(), 3);
        assert_eq!(res.body().items[0].customer, "c9");
        let res = srv.send::<Ignore>("GET", "/orders?limit=x", Body::None, &[]).await;
        assert_eq!(res.status, 400);
        assert!(res.error.fields.contains_key("limit"));

        let c = kinetio_http::client::Client::new();
        let r = c.get(&format!("{}/orders/z/export", srv.url())).send().await.unwrap();
        assert_eq!(r.text(), Some("{\"id\":\"z-0\",\"customer_id\":\"\",\"note\":null}\n{\"id\":\"z-1\",\"customer_id\":\"\",\"note\":null}\n"));

        let doc = srv.send::<kinetio_http::json::Value>("GET", "/openapi.json", Body::None, &[]).await;
        let doc = doc.body();
        let post = doc.get("paths").and_then(|p| p.get("/orders")).and_then(|p| p.get("post")).unwrap();
        assert_eq!(post.get("operationId").and_then(|v| v.as_str()), Some("order.PlaceOrder"));
        let params = post.get("parameters").and_then(|p| p.as_array()).unwrap();
        assert_eq!(params[0].get("name").and_then(|v| v.as_str()), Some("Idempotency-Key"));
        let order = doc.get("components").and_then(|c| c.get("schemas")).and_then(|s| s.get("Order")).unwrap();
        let required = order.get("required").and_then(|r| r.as_array()).unwrap();
        assert_eq!(required.len(), 2, "note is optional");
        srv.stop().await;
    });
}

#[test]
fn queue_and_grpc_from_the_trait() {
    kinetio::block_on(async {
        let svc = Rc::new(Svc::default());
        let eps = OrderEndpoints::new(svc.clone());

        let broker = Memory::new();
        let consumer = Consumer::new("order", broker.clone());
        eps.register_queue(&consumer, &[]);
        let serving = Serving::start(vec![Rc::new(consumer)]);
        testkit::publish(&broker, OrderEndpoints::NOTIFY_TOPIC, "k", &Order { id: "n1".into(), ..Order::default() }).await.unwrap();
        assert_eq!(*svc.notified.borrow(), ["n1"]);
        serving.stop().await;

        assert_eq!(OrderGrpc::NAME, "order.OrderService");
        let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Rc::new(grpcx::Server::on(listener, Routes::new().add_service(eps.grpc(&[]))));
        let url = format!("http://{}", server.local_addr());
        let s = server.clone();
        let task = kinetio::spawn(async move { s.serve(Ctx::background()).await });

        let remote = OrderEndpoints::grpc_client(grpcx::Client::new(Channel::connect(&url).await.unwrap(), OrderGrpc::NAME));
        let ctx = Ctx::background();
        let o = remote.place_order.call(ctx.clone(), PlaceOrder { customer_id: "c".into(), key: "k".into() }).await.unwrap();
        assert_eq!(o.id, "o-k");
        let e = remote.place_order.call(ctx.clone(), PlaceOrder::default()).await.unwrap_err();
        assert!(e.is(Code::INVALID) && e.fields.contains_key("customer_id"), "{e:?}");
        let e = remote.get_order.call(ctx.clone(), GetOrder { id: "missing".into() }).await.unwrap_err();
        assert!(e.is(Code::NOT_FOUND));
        let all = remote.export_orders.call(ctx.clone(), GetOrder { id: "x".into() }).collect().await.unwrap();
        assert_eq!(all.len(), 2);
        let n = remote.import_orders.call(ctx.clone(), Messages::iter(vec![Order::default(); 3])).await.unwrap();
        assert_eq!(n.id, "3");
        let got = Rc::new(RefCell::new(Vec::new()));
        let g = got.clone();
        remote
            .live
            .call(ctx.clone(), Messages::iter(vec![Order { id: "a".into(), ..Order::default() }]), Sink::new(async move |o: Order| {
                g.borrow_mut().push(o);
                Ok(())
            }))
            .await
            .unwrap();
        assert_eq!(got.borrow()[0].note.as_deref(), Some("seen"));
        let e = remote.list_orders.call(ctx.clone(), ListOrders::default()).await.unwrap_err();
        assert!(e.is(Code::UNAVAILABLE));

        server.shutdown(Ctx::background().with_timeout(Duration::from_secs(5))).await.unwrap();
        task.await.unwrap().unwrap();
    });
}

#[test]
fn decodes_without_a_server() {
    let req = kinetio_http::Request::new(kinetio_http::Method::Get, "/orders?customer_id=c&cursor=abc", kinetio_http::Version::Http11, kinetio_http::Headers::empty(), b"");
    let l = ListOrders::from_http(&HttpInput::new(&req)).unwrap();
    assert_eq!((l.customer_id.as_str(), l.page.cursor.as_str()), ("c", "abc"));
}
