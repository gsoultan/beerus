//! kakarot queue consumers and the outbox relay on NATS JetStream, with a
//! client of its own on kinetio. A [`Broker`] is a
//! [`Subscriber`](kakarot::queue::Subscriber) and a
//! [`Publisher`](kakarot::queue::Publisher).
//!
//! ```no_run
//! use kakarot::queue::Consumer;
//! use kakarot_nats::Broker;
//!
//! let broker = Broker::new("nats://localhost:4222", "ORDERS").unwrap()
//!     .subjects(&["order.>"])
//!     .group("billing");
//! let consumer = Consumer::new("billing", broker.clone());
//! ```
//!
//! A topic is a NATS subject. Delivery is at least once: a handler error
//! asks JetStream to deliver the message again, after
//! [`Broker::backoff`], up to [`Broker::max_deliver`] times. A message
//! with an id is deduplicated by JetStream, so a relay that publishes one
//! event twice delivers it once.
//!
//! `tls://` URLs and [`Broker::tls`] encrypt the connection (feature
//! `tls`); [`Broker::nkey`] and [`Broker::credentials`] authenticate with
//! an nkey or a `.creds` file (feature `nkeys`).
//!
//! A broker belongs to one core, like its connection: build one per core.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Handler, Message, Publisher, Subscriber};
use kakarot::{BoxFuture, Code, Ctx, Error, Logger, Result};
use kinetio_http::json::{self, Value};

mod conn;

pub use conn::{Conn, Msg, Options, Subscription};
#[cfg(feature = "nkeys")]
pub use nkey::{Credentials, KeyPair};
#[cfg(feature = "nkeys")]
mod nkey;

use conn::json_obj;

/// Carries [`Message::key`], which NATS has no field for.
pub const KEY_HEADER: &str = "Kakarot-Key";
const MSG_ID_HEADER: &str = "Nats-Msg-Id";
const API_TIMEOUT: Duration = Duration::from_secs(5);

struct Inner {
    opts: Options,
    stream: String,
    subjects: Vec<String>,
    group: String,
    ack_wait: Duration,
    max_deliver: i64,
    backoff: Duration,
    batch: usize,
    logger: Logger,
    conn: RefCell<Option<Conn>>,
    stream_ready: Cell<bool>,
}

/// Publishes to and consumes from one JetStream stream. Cheap to clone;
/// clones share the connection.
#[derive(Clone)]
pub struct Broker {
    i: Rc<Inner>,
}

impl std::fmt::Debug for Broker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Broker").field("server", &self.i.opts).field("stream", &self.i.stream).field("group", &self.i.group).finish_non_exhaustive()
    }
}

fn update(b: Broker, f: impl FnOnce(&mut Inner)) -> Broker {
    let mut i = Rc::try_unwrap(b.i).unwrap_or_else(|_| panic!("configure a Broker before cloning it"));
    f(&mut i);
    Broker { i: Rc::new(i) }
}

impl Broker {
    /// A broker for `stream` on the server at `url`. It connects on first
    /// use.
    ///
    /// # Errors
    /// `INVALID` for a malformed URL or an empty stream name.
    pub fn new(url: &str, stream: &str) -> Result<Broker> {
        if stream.is_empty() || stream.contains(['.', '*', '>', ' ']) {
            return Err(Error::new(Code::INVALID, "nats: stream name must be non-empty with no '.', '*', '>' or space"));
        }
        Ok(Broker {
            i: Rc::new(Inner {
                opts: Options::parse(url)?,
                stream: stream.to_owned(),
                subjects: Vec::new(),
                group: String::new(),
                ack_wait: Duration::from_secs(30),
                max_deliver: 10,
                backoff: Duration::from_secs(1),
                batch: 16,
                logger: Logger::default(),
                conn: RefCell::new(None),
                stream_ready: Cell::new(false),
            }),
        })
    }

    /// Create the stream, or update it, to capture `subjects`. Leave unset
    /// when the stream is managed elsewhere.
    #[must_use]
    pub fn subjects(self, subjects: &[&str]) -> Broker {
        update(self, |i| i.subjects = subjects.iter().map(|s| (*s).to_owned()).collect())
    }

    /// Name the durable consumers: instances that share a group share the
    /// work; different groups each receive every message.
    #[must_use]
    pub fn group(self, group: &str) -> Broker {
        update(self, |i| i.group = group.to_owned())
    }

    /// How long a handler may run before the message is delivered again;
    /// default 30 s.
    #[must_use]
    pub fn ack_wait(self, d: Duration) -> Broker {
        update(self, |i| i.ack_wait = d)
    }

    /// Deliveries of one message at most; default 10.
    #[must_use]
    pub fn max_deliver(self, n: u32) -> Broker {
        update(self, |i| i.max_deliver = i64::from(n.max(1)))
    }

    /// The pause before a failed message is delivered again; default 1 s.
    #[must_use]
    pub fn backoff(self, d: Duration) -> Broker {
        update(self, |i| i.backoff = d)
    }

    /// Encrypt the connection, trusting `tls`'s roots. A `tls://` URL
    /// trusts the system's without this.
    #[must_use]
    pub fn tls(self, tls: kakarot::net::TlsConfig) -> Broker {
        update(self, |i| i.opts.tls = Some(tls))
    }

    /// Authenticate with an nkey seed (`SU...`).
    ///
    /// # Errors
    /// `INVALID` for a bad seed.
    #[cfg(feature = "nkeys")]
    pub fn nkey(self, seed: &str) -> Result<Broker> {
        let key = Rc::new(KeyPair::from_seed(seed)?);
        Ok(update(self, |i| (i.opts.nkey, i.opts.jwt) = (Some(key), None)))
    }

    /// Authenticate with a `.creds` file: a user JWT and its seed.
    ///
    /// # Errors
    /// `INVALID` when the file cannot be read or parsed.
    #[cfg(feature = "nkeys")]
    pub fn credentials(self, path: &str) -> Result<Broker> {
        let text = std::fs::read_to_string(path).map_err(|e| Error::new(Code::INVALID, format!("nats: {path}: {e}")))?;
        let c = Credentials::parse(&text)?;
        Ok(update(self, |i| (i.opts.nkey, i.opts.jwt) = (Some(Rc::new(c.key)), Some(c.jwt))))
    }

    /// Use `conn`, a connection made elsewhere, until it closes; the broker
    /// then connects with its own options.
    #[must_use]
    pub fn connection(self, conn: Conn) -> Broker {
        update(self, |i| *i.conn.get_mut() = Some(conn))
    }

    /// Where connection trouble is logged.
    #[must_use]
    pub fn logger(self, l: Logger) -> Broker {
        update(self, |i| i.logger = l)
    }

    /// The connection, made again if it was lost.
    ///
    /// # Errors
    /// The connection's.
    pub async fn conn(&self) -> Result<Conn> {
        if let Some(c) = self.i.conn.borrow().as_ref().filter(|c| !c.is_closed()) {
            return Ok(c.clone());
        }
        let c = Conn::connect(&self.i.opts).await?;
        *self.i.conn.borrow_mut() = Some(c.clone());
        Ok(c)
    }

    async fn api(&self, c: &Conn, subject: &str, body: &str) -> Result<Value> {
        let m = c.request(subject, &BTreeMap::new(), body.as_bytes(), API_TIMEOUT).await?;
        let v: Value = json::from_slice(&m.payload).map_err(|e| Error::new(Code::UNAVAILABLE, format!("nats: bad API reply: {e}")))?;
        if let Some(err) = v.get("error") {
            let num = |k| err.get(k).and_then(Value::as_number).and_then(|n| n.as_i64()).unwrap_or(0);
            let desc = err.get("description").and_then(Value::as_str).unwrap_or("error");
            let code = match num("code") {
                404 => Code::NOT_FOUND,
                400 => Code::INVALID,
                401 | 403 => Code::FORBIDDEN,
                _ => Code::UNAVAILABLE,
            };
            let mut e = Error::new(code, format!("nats: {desc}"));
            e.fields.insert("err_code".into(), num("err_code").to_string());
            return Err(e);
        }
        Ok(v)
    }

    async fn ready(&self) -> Result<Conn> {
        let c = self.conn().await?;
        if self.i.stream_ready.get() {
            return Ok(c);
        }
        let name = &self.i.stream;
        if self.i.subjects.is_empty() {
            self.api(&c, &format!("$JS.API.STREAM.INFO.{name}"), "").await?;
        } else {
            let subjects = json::to_string(&self.i.subjects);
            let cfg = json_obj(&[("subjects", &subjects)]).str("name", name).finish();
            match self.api(&c, &format!("$JS.API.STREAM.CREATE.{name}"), &cfg).await {
                Ok(_) => {}
                // 10058: the stream exists with another configuration.
                Err(e) if e.fields.get("err_code").map(String::as_str) == Some("10058") => {
                    self.api(&c, &format!("$JS.API.STREAM.UPDATE.{name}"), &cfg).await?;
                }
                Err(e) => return Err(e),
            }
        }
        self.i.stream_ready.set(true);
        Ok(c)
    }

    async fn ensure_consumer(&self, c: &Conn, topic: &str) -> Result<String> {
        let name = durable(&self.i.group, topic);
        let nanos = |d: Duration| d.as_nanos().to_string();
        let config = json_obj(&[("ack_policy", "\"explicit\""), ("ack_wait", &nanos(self.i.ack_wait)), ("max_deliver", &self.i.max_deliver.to_string())])
            .str("durable_name", &name)
            .str("filter_subject", topic)
            .str("deliver_policy", "all")
            .finish();
        let body = json_obj(&[("config", &config)]).str("stream_name", &self.i.stream).finish();
        self.api(c, &format!("$JS.API.CONSUMER.CREATE.{}.{name}", self.i.stream), &body).await?;
        Ok(name)
    }

    /// Pull and handle messages until `ctx` ends or the connection fails.
    async fn pull(&self, ctx: &Ctx, topic: &str, h: &Handler) -> Result<()> {
        let c = self.ready().await?;
        let consumer = self.ensure_consumer(&c, topic).await?;
        let inbox = c.new_inbox();
        let mut sub = c.subscribe(&inbox, "").await?;
        let next = format!("$JS.API.CONSUMER.MSG.NEXT.{}.{consumer}", self.i.stream);
        let expires = Duration::from_secs(5);
        loop {
            let req = json_obj(&[("batch", &self.i.batch.to_string()), ("expires", &expires.as_nanos().to_string())]).finish();
            c.publish(&next, &inbox, &BTreeMap::new(), req.as_bytes()).await?;
            let mut got = 0;
            while got < self.i.batch {
                let m = {
                    let recv = std::pin::pin!(kinetio::time::timeout(expires + Duration::from_secs(5), sub.next()));
                    let done = std::pin::pin!(ctx.done());
                    match kinetio::future::select(recv, done).await {
                        kinetio::future::Either::Right(()) => return Ok(()),
                        kinetio::future::Either::Left(Err(_)) => break, // the pull expired silently
                        kinetio::future::Either::Left(Ok(None)) => return Err(Error::new(Code::UNAVAILABLE, "nats: connection lost")),
                        kinetio::future::Either::Left(Ok(Some(m))) => m,
                    }
                };
                if m.status != 0 {
                    // 404 no messages, 408 expired, 409 consumer changed.
                    break;
                }
                got += 1;
                self.deliver(ctx, &c, h, m).await?;
            }
        }
    }

    async fn deliver(&self, ctx: &Ctx, c: &Conn, h: &Handler, m: Msg) -> Result<()> {
        let ack = m.reply.clone();
        let msg = message(&self.i.stream, m);
        match h.call(ctx.clone(), msg).await {
            Ok(()) => c.publish(&ack, "", &BTreeMap::new(), b"+ACK").await,
            Err(_) if ctx.is_cancelled() => Ok(()), // redelivered after ack_wait
            Err(_) => {
                let nak = format!("-NAK {{\"delay\": {}}}", self.i.backoff.as_nanos());
                c.publish(&ack, "", &BTreeMap::new(), nak.as_bytes()).await
            }
        }
    }
}

/// A durable consumer's name, which may not hold the characters a subject
/// uses.
fn durable(group: &str, topic: &str) -> String {
    format!("{group}-{topic}").replace('.', "_").replace('*', "any").replace('>', "all").replace(' ', "_")
}

fn message(stream: &str, m: Msg) -> Message {
    let mut out = Message { topic: m.subject, payload: m.payload, ..Message::default() };
    for (k, v) in m.headers {
        match k.as_str() {
            KEY_HEADER => out.key = v,
            MSG_ID_HEADER => out.id = v,
            _ => {
                out.headers.insert(k, v);
            }
        }
    }
    // $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>,
    // or with <domain>.<account hash> before the stream and a token after.
    let t: Vec<&str> = m.reply.split('.').collect();
    let at = if t.len() >= 12 { 4 } else { 2 };
    if t.len() >= 9 && t[0] == "$JS" && t[1] == "ACK" {
        if out.id.is_empty() {
            out.id = format!("{stream}/{}", t.get(at + 3).unwrap_or(&"0"));
        }
        let delivered: i64 = t.get(at + 2).and_then(|d| d.parse().ok()).unwrap_or(1);
        out.attempts = i32::try_from((delivered - 1).max(0)).unwrap_or(i32::MAX);
    }
    out
}

impl Publisher for Broker {
    fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let c = ctx.run(self.ready()).await??;
            let mut headers = m.headers.clone();
            if !m.key.is_empty() {
                headers.insert(KEY_HEADER.into(), m.key.clone());
            }
            if !m.id.is_empty() {
                headers.insert(MSG_ID_HEADER.into(), m.id.clone());
            }
            let reply = ctx.run(c.request(&m.topic, &headers, &m.payload, API_TIMEOUT)).await??;
            let v: Value = json::from_slice(&reply.payload).map_err(|e| Error::new(Code::UNAVAILABLE, format!("nats: bad publish ack: {e}")))?;
            if let Some(err) = v.get("error") {
                let desc = err.get("description").and_then(Value::as_str).unwrap_or("publish failed");
                return Err(Error::new(Code::UNAVAILABLE, format!("nats: {desc}")));
            }
            Ok(())
        })
    }
}

impl Subscriber for Broker {
    /// Deliver messages of `topic` to `h` until `ctx` ends. A lost
    /// connection is made again, with a pause, rather than failing the
    /// consumer.
    fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.i.group.is_empty() {
                return Err(Error::new(Code::INVALID, "nats: Broker::group is empty"));
            }
            let mut pause = Duration::from_millis(100);
            loop {
                match self.pull(&ctx, &topic, &h).await {
                    Ok(()) => return Ok(()),
                    // Configuration mistakes do not heal by retrying.
                    Err(e) if e.is(Code::INVALID) || e.is(Code::FORBIDDEN) || e.is(Code::NOT_FOUND) => return Err(e),
                    Err(e) => {
                        if ctx.is_cancelled() {
                            return Ok(());
                        }
                        self.i.logger.warn("nats subscription interrupted, retrying", &[("topic", &topic), ("err", &e)]);
                        self.i.stream_ready.set(false);
                        if ctx.sleep(pause).await.is_err() {
                            return Ok(());
                        }
                        pause = (pause * 2).min(Duration::from_secs(10));
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_messages() {
        assert_eq!(durable("billing", "order.*"), "billing-order_any");
        assert_eq!(durable("g", "a.>"), "g-a_all");
        let m = message(
            "ORDERS",
            Msg {
                subject: "order.placed".into(),
                reply: "$JS.ACK.ORDERS.billing.3.42.7.1700000000.0".into(),
                headers: [(KEY_HEADER.to_owned(), "o-1".to_owned()), ("traceparent".to_owned(), "x".to_owned())].into(),
                ..Msg::default()
            },
        );
        assert_eq!((m.id.as_str(), m.key.as_str(), m.attempts), ("ORDERS/42", "o-1", 2));
        assert_eq!(m.headers.len(), 1);
        let m = message("S", Msg { reply: "$JS.ACK.dom.hash.S.c.1.9.9.1.0.tok".into(), headers: [(MSG_ID_HEADER.to_owned(), "id".to_owned())].into(), ..Msg::default() });
        assert_eq!((m.id.as_str(), m.attempts), ("id", 0));
        assert!(Broker::new("nats://x", "a.b").is_err());
    }
}
