//! kakarot: a layered, type-safe service framework on kinetio.
//!
//! Every operation is an [`Endpoint`] or a typed stream; shared
//! [`Middleware`] wraps them without seeing the request; the
//! [`service`] macro binds one service trait to HTTP ([`httpx`]), gRPC
//! ([`grpcx`]), WebSocket ([`wsx`]) and queue consumers ([`queue`]); an
//! [`App`] runs the servers and stops them gracefully, one per core with
//! [`serve`]. See the repository's README for the layers and the
//! examples.
extern crate self as kakarot;

pub use kakarot_macros::{service, HttpRequest, Schema};
pub mod app;
pub mod auth;
pub mod ctx;
pub mod encoding;
pub mod endpoint;
pub mod error;
pub mod grpcx;
pub mod httpx;
pub mod job;
pub mod log;
pub mod middleware;
pub mod net;
pub mod page;
mod pipe;
pub mod queue;
pub mod schema;
pub mod stream;
pub mod testkit;
pub mod wsx;
pub use app::{serve, serve_until, App, Lifecycle, Running, Server, Stop};
pub use ctx::{Cancel, Ctx};
pub use endpoint::{chain, decorate, within, wrap, BoxFuture, Endpoint, Middleware, Next, Op, TxManager, TypedMiddleware, Usecase};
pub use error::{is, Code, Error, Result, ResultExt};
pub use job::Job;
pub use log::{Level, Logger};
pub use page::{decode_cursor, encode_cursor, next_page, Page, PageRequest};
pub use stream::{BidiStream, ClientStream, Messages, ServerStream, Sink, Yielder, wrap_bidi_stream, wrap_client_stream, wrap_server_stream};
pub use schema::{Schema, SchemaGen, SchemaObject};
