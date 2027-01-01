use std::rc::Rc;

use kinetio_http::client::Client;
use kinetio_http::json::{self, ToJson};
use kinetio_http::Response;

use super::*;
use crate::error::{Code, Error};
use crate::schema::{Schema, SchemaGen, SchemaObject};
use crate::stream::{Messages, ServerStream, ClientStream};

#[derive(Clone, Debug, Default, PartialEq)]
struct GetOrder {
    id: String,
    expand: bool,
    tenant: String,
}

impl FromHttp for GetOrder {
    fn from_http(input: &HttpInput<'_>) -> Result<GetOrder> {
        let mut r = GetOrder::default();
        let mut problems = Vec::new();
        derive::set(&mut r.id, &derive::path(input, "id"), "id", &mut problems);
        derive::set(&mut r.expand, &input.query("expand"), "expand", &mut problems);
        derive::set(&mut r.tenant, &derive::header(input, "x-tenant"), "X-Tenant", &mut problems);
        if problems.is_empty() { Ok(r) } else { Err(Error::invalid("invalid request parameters", problems)) }
    }

    fn describe(g: &mut SchemaGen) -> RequestShape {
        RequestShape {
            params: vec![Param { name: "id".into(), location: "path", required: true, schema: String::schema(g) }],
            body: None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Order {
    id: String,
    note: String,
}

impl ToJson for Order {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = json::ObjectWriter::new(out);
        o.field("id", &self.id);
        o.field("note", &self.note);
        o.end();
    }
}

impl json::FromJson for Order {
    fn from_json(p: &mut json::Parser<'_>) -> std::result::Result<Self, json::Error> {
        let mut o = Order::default();
        let mut r = p.object()?;
        while let Some(k) = r.next_key(p)? {
            match &*k {
                "id" => o.id = json::FromJson::from_json(p)?,
                "note" => o.note = json::FromJson::from_json(p)?,
                _ => p.skip_value()?,
            }
        }
        Ok(o)
    }
}

impl Schema for Order {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        g.named::<Order>("Order", |g| {
            let mut s = SchemaObject::object();
            s.property("id", g.schema::<String>(), true);
            s.property("note", g.schema::<String>(), true);
            s
        })
    }
}

fn router() -> Router {
    let r = Router::new();
    let g = r.group("order", &[]);
    g.handle_with(
        "GET /orders/{id}",
        Endpoint::new(async |_ctx: Ctx, req: GetOrder| {
            if req.id == "missing" {
                return Err(Error::not_found("order", &req.id));
            }
            Ok(Order { id: req.id, note: format!("{}:{}", req.expand, req.tenant) })
        }),
        Opts::new().name("Get"),
    );
    g.handle("POST /orders", Endpoint::new(async |_ctx: Ctx, Json(o): Json<Order>| Ok(o)));
    g.handle_with("DELETE /orders/{id}", Endpoint::new(async |_ctx: Ctx, _: GetOrder| Ok(())), Opts::new().status(204));
    g.stream(
        "GET /orders/{id}/events",
        ServerStream::new(|_ctx, req: GetOrder| {
            if req.id == "bad" {
                return Messages::error(Error::new(Code::FORBIDDEN, "no"));
            }
            Messages::results(vec![Ok(Order { id: "1".into(), note: String::new() }), Ok(Order { id: "2".into(), note: String::new() }), Err(Error::conflict("stop"))])
        }),
    );
    g.upload(
        "POST /orders/bulk",
        ClientStream::new(async |_ctx: Ctx, input: Messages<Order>| {
            let all = input.collect().await?;
            Ok(all.len() as i64)
        }),
    );
    r.handle_fn("GET /healthz", async |_ctx: Ctx, _req: &Request<'_>| Response::text("ok"));
    r.layer(Layer::new(async |ctx: Ctx, _req: &Request<'_>, inner: Inner<'_>| inner.run(ctx).await.header("x-layer", "1")));
    r.layer(Layer::intercept(async |ctx: Ctx, req: &Request<'_>| {
        if req.header("x-deny").is_some() {
            return Err(Error::new(Code::UNAUTHORIZED, "denied"));
        }
        Ok(ctx)
    }));
    r.serve_openapi("GET /openapi.json", Info::new("orders", "1.0.0"));
    r
}

async fn with_server(f: impl AsyncFnOnce(String)) {
    let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Rc::new(Server::on(listener, router()));
    let s = server.clone();
    let task = kinetio::spawn(async move { crate::app::Server::serve(&*s, Ctx::background()).await });
    f(format!("http://{addr}")).await;
    crate::app::Server::shutdown(&*server, Ctx::background().with_timeout(std::time::Duration::from_secs(5))).await.unwrap();
    task.await.unwrap().unwrap();
}

#[test]
fn routes_end_to_end() {
    kinetio::block_on(async {
        with_server(async |base: String| {
            let c = Client::new();
            let r = c.get(&format!("{base}/orders/42?expand=true")).header("x-tenant", "acme").send().await.unwrap();
            assert_eq!(r.status().as_u16(), 200);
            assert_eq!(r.text(), Some(r#"{"id":"42","note":"true:acme"}"#));
            assert_eq!(r.header("x-layer"), Some("1"));

            let r = c.get(&format!("{base}/orders/missing")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 404);
            assert!(r.text().unwrap().contains(r#""code":"not_found""#), "{:?}", r.text());

            let r = c.get(&format!("{base}/orders/1?expand=maybe")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 400);
            assert!(r.text().unwrap().contains(r#""expand":"must be true or false""#), "{:?}", r.text());

            let r = c.post(&format!("{base}/orders")).body(r#"{"id":"7","note":"n"}"#).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 201);
            assert_eq!(r.text(), Some(r#"{"id":"7","note":"n"}"#));

            let r = c.post(&format!("{base}/orders")).body("{oops").send().await.unwrap();
            assert_eq!(r.status().as_u16(), 400);

            let r = c.delete(&format!("{base}/orders/1")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 204);
            assert!(r.body().is_empty());

            let r = c.get(&format!("{base}/healthz")).header("x-deny", "1").send().await.unwrap();
            assert_eq!(r.status().as_u16(), 401);

            let r = c.get(&format!("{base}/nope")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 404);
            assert_eq!(r.header("x-layer"), Some("1"));

            let r = c.request(kinetio_http::Method::Options, &format!("{base}/orders")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 204);
            assert_eq!(r.header("allow"), Some("POST, OPTIONS"));

            let r = c.get(&format!("{base}/orders/1/events")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 200);
            assert_eq!(r.header("content-type"), Some("application/x-ndjson"));
            let text = r.text().unwrap();
            assert!(text.starts_with("{\"id\":\"1\",\"note\":\"\"}\n{\"id\":\"2\",\"note\":\"\"}\n{\"error\":{\"code\":\"conflict\""), "{text}");

            let r = c.get(&format!("{base}/orders/1/events")).header("accept", "text/event-stream").send().await.unwrap();
            let text = r.text().unwrap();
            assert!(text.contains("data: {\"id\":\"1\",\"note\":\"\"}\n\n") && text.contains("event: error\n"), "{text}");

            let r = c.get(&format!("{base}/orders/bad/events")).send().await.unwrap();
            assert_eq!(r.status().as_u16(), 403);

            let r = c.post(&format!("{base}/orders/bulk")).body("{\"id\":\"1\",\"note\":\"\"}\n\n{\"id\":\"2\",\"note\":\"\"}").send().await.unwrap();
            assert_eq!(r.status().as_u16(), 201);
            assert_eq!(r.text(), Some("2"));

            let r = c.post(&format!("{base}/orders/bulk")).body("{\"id\":\"1\"}\nnope\n").send().await.unwrap();
            assert_eq!(r.status().as_u16(), 400);
            assert!(r.text().unwrap().contains("line 2: malformed JSON"), "{:?}", r.text());

            let r = c.get(&format!("{base}/openapi.json")).send().await.unwrap();
            let doc: json::Value = json::from_slice(r.body()).unwrap();
            assert_eq!(doc.get("openapi").and_then(json::Value::as_str), Some("3.1.0"));
            let get = doc.get("paths").and_then(|p| p.get("/orders/{id}")).and_then(|p| p.get("get")).unwrap();
            assert_eq!(get.get("operationId").and_then(json::Value::as_str), Some("order.Get"));
            assert!(doc.get("components").and_then(|c| c.get("schemas")).and_then(|s| s.get("Order")).is_some());
        })
        .await;
    });
}

#[test]
fn patterns() {
    assert_eq!(parse_pattern("GET /a/{id}"), (Some(kinetio_http::Method::Get), "/a/{id}".into()));
    assert_eq!(parse_pattern("/files/{path...}"), (None, "/files/{*path}".into()));
    assert_eq!(parse_pattern("GET /{$}"), (Some(kinetio_http::Method::Get), "/".into()));
}
