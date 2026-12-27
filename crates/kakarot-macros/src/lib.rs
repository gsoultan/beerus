//! Macros for kakarot, written on `proc_macro` alone:
//!
//! - `#[service("name")]` on a trait: typed endpoints and transport
//!   bindings for every method (what `kakarot gen` writes in Go).
//! - `#[derive(HttpRequest)]`: decoding a request from path, query,
//!   headers and a JSON body.
//! - `#[derive(Schema)]`: a JSON Schema for OpenAPI.

use proc_macro::TokenStream;

mod parse;
mod schema;
mod request;
mod service;

/// Derive `kakarot::Schema` for a struct with named fields (an object;
/// `Option` fields are not required; `#[json(rename = "...")]` is
/// honoured) or an enum of unit variants (a string enum).
#[proc_macro_derive(Schema, attributes(json, schema))]
pub fn derive_schema(input: TokenStream) -> TokenStream {
    emit(schema::derive(input))
}

/// Derive `kakarot::httpx::FromHttp`. Fields are read from the JSON body
/// (unknown members are rejected, missing ones keep their default), then
/// overridden by parameters:
///
/// - `#[http(path = "id")]`, `#[http(query = "expand")]`,
///   `#[http(header = "X-Tenant")]`: a parameter (a `FromParam` scalar,
///   `Option` or `Vec` of one);
/// - `#[http(flatten)]`: another `FromHttp` type read from the same
///   parameters, such as `PageRequest`.
///
/// The type must implement `Default`.
#[proc_macro_derive(HttpRequest, attributes(http, json))]
pub fn derive_http_request(input: TokenStream) -> TokenStream {
    emit(request::derive(input))
}

/// Turn a service trait into typed endpoints and transport bindings.
///
/// ```ignore
/// #[kakarot::service("order")]
/// pub trait OrderService {
///     #[http("POST /orders")]
///     #[grpc]
///     async fn place_order(&self, ctx: Ctx, input: PlaceOrder) -> Result<Order>;
///     #[http("GET /orders/export")]
///     fn export_orders(&self, ctx: Ctx, input: ExportOrders) -> Messages<Order>;
///     #[queue("order.placed")]
///     async fn notify_order_placed(&self, ctx: Ctx, input: Order) -> Result<Notified>;
/// }
/// ```
///
/// generates `OrderEndpoints` (one field per method: an `Endpoint`,
/// `ServerStream`, `ClientStream` or `BidiStream`), with `new(svc)`,
/// `register_http`, `register_queue`, `grpc`, `grpc_client` and a topic
/// constant per queue method, plus the gRPC service name type
/// `OrderGrpc`. Requests that implement `Validate` are validated.
#[proc_macro_attribute]
pub fn service(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(service::expand(attr, item))
}

fn emit(r: Result<String, String>) -> TokenStream {
    match r {
        Ok(code) => code.parse().unwrap_or_else(|e| parse::compile_error(&format!("kakarot macro produced invalid code: {e:?}\n{code}"))),
        Err(msg) => parse::compile_error(&msg),
    }
}
