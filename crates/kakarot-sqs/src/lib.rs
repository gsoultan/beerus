//! kakarot queue consumers and the outbox relay on Amazon SQS, over SQS's
//! JSON protocol with Signature V4, on the kinetio-http client. A
//! [`Broker`] is a [`Subscriber`](kakarot::queue::Subscriber) and a
//! [`Publisher`](kakarot::queue::Publisher).
//!
//! ```no_run
//! use kakarot::queue::Consumer;
//! use kakarot_sqs::{Broker, Credentials};
//!
//! let broker = Broker::new(Credentials::from_env().unwrap())
//!     .queue("order.placed", "https://sqs.eu-west-1.amazonaws.com/123456789012/billing-order-placed");
//! let consumer = Consumer::new("billing", broker.clone());
//! ```
//!
//! Each topic maps to one queue. A queue hands a message to one consumer,
//! so give every service that handles a topic its own queue and fan out
//! to them with an SNS topic. Delivery is at least once. A message that
//! keeps failing moves to the dead-letter queue of the queue's redrive
//! policy.
//!
//! AWS endpoints are HTTPS: build with the `tls` feature. Credentials come
//! from you or the environment; instance roles and profile files are not
//! read.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, SystemTime};

use kakarot::queue::{Handler, Message, Publisher, Subscriber};
use kakarot::{BoxFuture, Code, Ctx, Error, Logger, Result};
use kinetio_http::client::Client;
use kinetio_http::json::{self, Number, Value};
use kinetio_http::Method;

mod sigv4;

pub use sigv4::Credentials;

const ID_ATTRIBUTE: &str = "Kakarot-Id";
const KEY_ATTRIBUTE: &str = "Kakarot-Key";
const ENCODING_ATTRIBUTE: &str = "Kakarot-Encoding";

struct Inner {
    creds: Credentials,
    region: Option<String>,
    queues: BTreeMap<String, String>,
    backoff: Duration,
    wait: Duration,
    logger: Logger,
    http: Client,
    api: Option<Rc<dyn Api>>,
}

/// The SQS JSON protocol, one action at a time: what the broker sends,
/// given the queue URL, the action (`SendMessage`, `ReceiveMessage`,
/// `DeleteMessage`, `ChangeMessageVisibility`) and its request, and the
/// response body. The broker's own client signs with SigV4; set another
/// with [`Broker::api`] to go through your own client, credentials that
/// refresh, or a fake in tests, as Go's `sqsx.API` does.
pub trait Api {
    /// Perform `action` on the queue at `queue_url`.
    ///
    /// # Errors
    /// `NOT_FOUND` for a missing queue, `UNAUTHORIZED` for refused
    /// credentials, `UNAVAILABLE` for anything worth retrying.
    fn call<'a>(&'a self, queue_url: &'a str, action: &'a str, request: &'a Value) -> BoxFuture<'a, Result<Value>>;
}

/// Publishes to and consumes from SQS queues. Cheap to clone. One per core.
#[derive(Clone)]
pub struct Broker {
    i: Rc<Inner>,
}

impl std::fmt::Debug for Broker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Broker").field("queues", &self.i.queues).finish_non_exhaustive()
    }
}

fn update(b: Broker, f: impl FnOnce(&mut Inner)) -> Broker {
    let mut i = Rc::try_unwrap(b.i).unwrap_or_else(|_| panic!("configure a Broker before cloning it"));
    f(&mut i);
    Broker { i: Rc::new(i) }
}

fn s(v: &str) -> Value {
    Value::String(v.to_owned())
}

fn obj(members: Vec<(&str, Value)>) -> Value {
    Value::Object(members.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

/// The endpoint (scheme, host and port) and path of a queue URL.
fn split_url(url: &str) -> Option<(&str, &str)> {
    let after = url.find("://")? + 3;
    let end = url[after..].find('/').map_or(url.len(), |i| after + i);
    Some((&url[..end], &url[after..end]))
}

/// The region of an SQS host such as `sqs.eu-west-1.amazonaws.com`.
fn region_of(host: &str) -> Option<String> {
    let rest = host.strip_prefix("sqs.")?;
    let (region, _) = rest.split_once('.')?;
    Some(region.to_owned())
}

/// Whether SQS accepts `s` as a message body as it is: the characters
/// #x9, #xA, #xD, #x20 to #xD7FF, #xE000 to #xFFFD and #x10000 up.
fn is_text(s: &str) -> bool {
    s.chars().all(|c| matches!(c, '\t' | '\n' | '\r') || (c >= ' ' && c != '\u{FFFE}' && c != '\u{FFFF}'))
}

impl Broker {
    /// A broker that signs with `creds`. Map topics with
    /// [`queue`](Broker::queue).
    #[must_use]
    pub fn new(creds: Credentials) -> Broker {
        Broker {
            i: Rc::new(Inner {
                creds,
                region: std::env::var("AWS_REGION").or_else(|_| std::env::var("AWS_DEFAULT_REGION")).ok().filter(|r| !r.is_empty()),
                queues: BTreeMap::new(),
                backoff: Duration::from_secs(5),
                wait: Duration::from_secs(20),
                logger: Logger::default(),
                http: Client::builder().timeout(Duration::from_secs(40)).build(),
                api: None,
            }),
        }
    }

    /// Map `topic` to the queue at `url`.
    #[must_use]
    pub fn queue(self, topic: &str, url: &str) -> Broker {
        update(self, |i| {
            i.queues.insert(topic.to_owned(), url.to_owned());
        })
    }

    /// The region to sign for; default `AWS_REGION`, or the queue URL's.
    #[must_use]
    pub fn region(self, region: &str) -> Broker {
        update(self, |i| i.region = Some(region.to_owned()))
    }

    /// How long a failed message stays hidden before SQS delivers it
    /// again; default 5 s.
    #[must_use]
    pub fn backoff(self, d: Duration) -> Broker {
        update(self, |i| i.backoff = d)
    }

    /// The long-poll time of one receive, at most 20 s, the default.
    #[must_use]
    pub fn wait(self, d: Duration) -> Broker {
        update(self, |i| i.wait = d.min(Duration::from_secs(20)))
    }

    /// Where failures are logged.
    #[must_use]
    pub fn logger(self, l: Logger) -> Broker {
        update(self, |i| i.logger = l)
    }

    /// Send every action through `api` instead of the built-in client.
    #[must_use]
    pub fn api(self, api: impl Api + 'static) -> Broker {
        update(self, |i| i.api = Some(Rc::new(api)))
    }

    fn url(&self, topic: &str) -> Result<&str> {
        self.i.queues.get(topic).map(String::as_str).ok_or_else(|| Error::new(Code::INVALID, format!("sqs: no queue for topic {topic}")))
    }

    /// Call SQS action `action` for the queue at `queue_url`.
    async fn call(&self, queue_url: &str, action: &str, body: &Value) -> Result<Value> {
        if let Some(api) = &self.i.api {
            return api.call(queue_url, action, body).await;
        }
        let (endpoint, host) = split_url(queue_url).ok_or_else(|| Error::new(Code::INVALID, format!("sqs: bad queue URL {queue_url}")))?;
        let region = self.i.region.clone().or_else(|| region_of(host)).unwrap_or_else(|| "us-east-1".into());
        let payload = json::to_vec(body);
        let date = sigv4::amz_date(SystemTime::now());
        let target = format!("AmazonSQS.{action}");
        let mut headers = vec![
            ("content-type".to_owned(), "application/x-amz-json-1.0".to_owned()),
            ("host".to_owned(), host.to_owned()),
            ("x-amz-date".to_owned(), date.clone()),
            ("x-amz-target".to_owned(), target.clone()),
        ];
        if let Some(t) = &self.i.creds.session_token {
            headers.push(("x-amz-security-token".to_owned(), t.clone()));
        }
        let auth = sigv4::authorization(&self.i.creds, &region, "sqs", "POST", "/", "", &headers, &payload, &date);
        let mut req = self.i.http.request(Method::Post, &format!("{endpoint}/"));
        for (k, v) in headers.iter().filter(|(k, _)| k != "host") {
            req = req.header(k, v);
        }
        let resp = req.header("authorization", &auth).body(payload).send().await.map_err(|e| Error::new(Code::UNAVAILABLE, format!("sqs {action}: {e}")))?;
        let status = resp.status().as_u16();
        let v: Value = if resp.body().is_empty() { Value::Null } else { json::from_slice(resp.body()).unwrap_or(Value::Null) };
        if status >= 300 {
            let kind = v.get("__type").and_then(Value::as_str).unwrap_or("").rsplit('#').next().unwrap_or("").to_owned();
            let msg = v.get("message").or_else(|| v.get("Message")).and_then(Value::as_str).unwrap_or("request failed");
            let code = match (status, kind.as_str()) {
                (_, "QueueDoesNotExist" | "AWS.SimpleQueueService.NonExistentQueue") => Code::NOT_FOUND,
                (_, "AccessDenied" | "InvalidClientTokenId" | "SignatureDoesNotMatch" | "UnrecognizedClientException") => Code::UNAUTHORIZED,
                (400..=499, k) if !k.contains("Throttl") && k != "RequestThrottled" => Code::INVALID,
                _ => Code::UNAVAILABLE,
            };
            return Err(Error::new(code, format!("sqs {action}: {kind}: {msg}")));
        }
        Ok(v)
    }
}

fn attr(v: &str) -> Value {
    obj(vec![("DataType", s("String")), ("StringValue", s(v))])
}

fn message(topic: &str, raw: &Value) -> Message {
    let get = |k: &str| raw.get(k).and_then(Value::as_str).unwrap_or("").to_owned();
    let body = get("Body");
    let mut m = Message { id: get("MessageId"), topic: topic.to_owned(), payload: body.clone().into_bytes(), ..Message::default() };
    if let Some(Value::Object(attrs)) = raw.get("MessageAttributes") {
        for (k, v) in attrs {
            let v = v.get("StringValue").and_then(Value::as_str).unwrap_or("").to_owned();
            match k.as_str() {
                ENCODING_ATTRIBUTE if v == "base64" => {
                    if let Some(b) = kakarot::encoding::base64_decode(&body) {
                        m.payload = b;
                    }
                }
                ENCODING_ATTRIBUTE => {}
                ID_ATTRIBUTE => m.id = v,
                KEY_ATTRIBUTE => m.key = v,
                _ => {
                    m.headers.insert(k.clone(), v);
                }
            }
        }
    }
    let count: i32 = raw.get("Attributes").and_then(|a| a.get("ApproximateReceiveCount")).and_then(Value::as_str).and_then(|c| c.parse().ok()).unwrap_or(1);
    m.attempts = (count - 1).max(0);
    m
}

impl Publisher for Broker {
    /// Send `m` to its topic's queue. Headers travel as message
    /// attributes, of which SQS allows ten; a broker uses up to three. A
    /// payload SQS does not accept as text travels base64-encoded and
    /// arrives as it was sent. On a FIFO queue the key is the message
    /// group, and the id deduplicates a repeated publish; a message without
    /// an id is deduplicated by its payload.
    fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let url = self.url(&m.topic)?;
            let mut attrs: Vec<(String, Value)> = m.headers.iter().filter(|(_, v)| !v.is_empty()).map(|(k, v)| (k.clone(), attr(v))).collect();
            if !m.id.is_empty() {
                attrs.push((ID_ATTRIBUTE.into(), attr(&m.id)));
            }
            if !m.key.is_empty() {
                attrs.push((KEY_ATTRIBUTE.into(), attr(&m.key)));
            }
            let body = match std::str::from_utf8(&m.payload) {
                Ok(t) if is_text(t) => t.to_owned(),
                _ => {
                    attrs.push((ENCODING_ATTRIBUTE.into(), attr("base64")));
                    kakarot::encoding::base64_encode(&m.payload)
                }
            };
            let mut req = vec![("QueueUrl", s(url)), ("MessageBody", s(&body))];
            if !attrs.is_empty() {
                req.push(("MessageAttributes", Value::Object(attrs)));
            }
            if url.ends_with(".fifo") {
                req.push(("MessageGroupId", s(if m.key.is_empty() { &m.topic } else { &m.key })));
                let dedup = if m.id.is_empty() { kakarot::encoding::hex(&kakarot::encoding::sha256(&m.payload)) } else { m.id.clone() };
                req.push(("MessageDeduplicationId", s(&dedup)));
            }
            ctx.run(self.call(url, "SendMessage", &obj(req))).await??;
            Ok(())
        })
    }
}

impl Subscriber for Broker {
    /// Deliver messages of `topic`'s queue to `h` until `ctx` ends. A
    /// handled message is deleted; a failed one becomes visible again
    /// after the backoff.
    fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let url = self.url(&topic)?.to_owned();
            let secs = |d: Duration| Value::Number(Number::UInt(d.as_secs()));
            let receive = obj(vec![
                ("QueueUrl", s(&url)),
                ("MaxNumberOfMessages", Value::Number(Number::UInt(10))),
                ("WaitTimeSeconds", secs(self.i.wait)),
                ("MessageAttributeNames", Value::Array(vec![s("All")])),
                ("MessageSystemAttributeNames", Value::Array(vec![s("ApproximateReceiveCount")])),
                ("AttributeNames", Value::Array(vec![s("ApproximateReceiveCount")])),
            ]);
            while !ctx.is_cancelled() {
                let out = match ctx.run(self.call(&url, "ReceiveMessage", &receive)).await {
                    Err(_) => break,
                    Ok(Ok(v)) => v,
                    Ok(Err(e)) if e.is(Code::NOT_FOUND) || e.is(Code::UNAUTHORIZED) => return Err(e),
                    Ok(Err(e)) => {
                        self.i.logger.error("sqs receive failed", &[("topic", &topic), ("err", &e)]);
                        // Do not spin on a queue that is unreachable.
                        let _ = ctx.sleep(self.i.backoff).await;
                        continue;
                    }
                };
                for raw in out.get("Messages").and_then(Value::as_array).unwrap_or_default() {
                    if ctx.is_cancelled() {
                        break; // not handled: visible again after the queue's own timeout
                    }
                    let receipt = raw.get("ReceiptHandle").and_then(Value::as_str).unwrap_or("").to_owned();
                    let m = message(&topic, raw);
                    let id = m.id.clone();
                    if h.call(ctx.clone(), m).await.is_err() {
                        let hide = obj(vec![("QueueUrl", s(&url)), ("ReceiptHandle", s(&receipt)), ("VisibilityTimeout", secs(self.i.backoff + Duration::from_millis(999)))]);
                        if let Err(e) = self.call(&url, "ChangeMessageVisibility", &hide).await {
                            self.i.logger.error("sqs change visibility failed", &[("topic", &topic), ("id", &id), ("err", &e)]);
                        }
                        continue;
                    }
                    // A handler that finished is acknowledged even when the
                    // context ended meanwhile.
                    let delete = obj(vec![("QueueUrl", s(&url)), ("ReceiptHandle", s(&receipt))]);
                    if let Err(e) = self.call(&url, "DeleteMessage", &delete).await {
                        self.i.logger.error("sqs delete failed, the message will be delivered again", &[("topic", &topic), ("id", &id), ("err", &e)]);
                    }
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers() {
        assert_eq!(split_url("https://sqs.eu-west-1.amazonaws.com/1234/q"), Some(("https://sqs.eu-west-1.amazonaws.com", "sqs.eu-west-1.amazonaws.com")));
        assert_eq!(split_url("http://127.0.0.1:9324/q"), Some(("http://127.0.0.1:9324", "127.0.0.1:9324")));
        assert_eq!(region_of("sqs.eu-west-1.amazonaws.com").as_deref(), Some("eu-west-1"));
        assert!(is_text("hello\n\tworld ✓"));
        assert!(!is_text("a\u{0}b"));
        let raw: Value = json::from_str(
            r#"{"MessageId":"m1","Body":"AAE=","Attributes":{"ApproximateReceiveCount":"3"},
               "MessageAttributes":{"Kakarot-Encoding":{"StringValue":"base64"},"Kakarot-Key":{"StringValue":"k"},"tp":{"StringValue":"x"}}}"#,
        )
        .unwrap();
        let m = message("t", &raw);
        assert_eq!((m.id.as_str(), m.key.as_str(), m.payload.as_slice(), m.attempts), ("m1", "k", [0u8, 1].as_slice(), 2));
        assert_eq!(m.headers.len(), 1);
    }
}
