//! kakarot queue consumers and the outbox relay on Kafka, with a client of
//! its own on kinetio. A [`Broker`] is a
//! [`Subscriber`](kakarot::queue::Subscriber) and a
//! [`Publisher`](kakarot::queue::Publisher).
//!
//! ```no_run
//! use kakarot::queue::Consumer;
//! use kakarot_kafka::Broker;
//!
//! let broker = Broker::new(&["localhost:9092"]).unwrap().group("billing");
//! let consumer = Consumer::new("billing", broker.clone());
//! ```
//!
//! A topic is a Kafka topic and a message's key is the record key,
//! partitioned as the Java client does, so messages with one key stay in
//! order. Delivery is at least once: an offset is committed only after its
//! handler returned. Kafka cannot redeliver one record, so a failed message
//! is tried again in place, holding back its partition, up to
//! [`Broker::max_deliver`] times; then it goes to the dead-letter topic,
//! or is logged and skipped.
//!
//! A topic that does not exist yet is created on first use when the
//! cluster allows that (`auto.create.topics.enable`, Kafka's default).
//! Records are produced uncompressed unless [`Broker::compression`] says
//! gzip, and batches compressed with gzip, snappy or lz4, as other
//! clients produce them, are consumed; zstd is not supported. Connections can be encrypted ([`Broker::tls`], with the `tls`
//! feature) and authenticated with SASL PLAIN or SCRAM ([`Broker::sasl`]).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use kakarot::queue::{Handler, Message, Publisher, Subscriber};
use kakarot::{BoxFuture, Code, Ctx, Error, Logger, Result};
use kinetio::sync::CancellationToken;

mod client;
mod codec;
mod group;
mod proto;
mod sasl;

pub use codec::Compression;
pub use sasl::Sasl;

use client::{code, Client, Settings};
use group::Member;
use proto::Record;

/// Carries [`Message::id`].
pub const ID_HEADER: &str = "Kakarot-Id";
/// Carries the last error on a dead-lettered message.
pub const ERROR_HEADER: &str = "Kakarot-Error";

struct Inner {
    seeds: Vec<(String, u16)>,
    group: String,
    client_id: String,
    tls: Option<kakarot::net::TlsConfig>,
    sasl: Option<Sasl>,
    compression: Compression,
    max_deliver: i32,
    backoff: Duration,
    dead_letter: String,
    logger: Logger,
    producer: RefCell<Option<Rc<Client>>>,
}

/// Publishes to and consumes from a Kafka cluster. Cheap to clone; clones
/// share the producing connections. One per core.
#[derive(Clone)]
pub struct Broker {
    i: Rc<Inner>,
}

impl std::fmt::Debug for Broker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Broker").field("seeds", &self.i.seeds).field("group", &self.i.group).finish_non_exhaustive()
    }
}

fn update(b: Broker, f: impl FnOnce(&mut Inner)) -> Broker {
    let mut i = Rc::try_unwrap(b.i).unwrap_or_else(|_| panic!("configure a Broker before cloning it"));
    f(&mut i);
    Broker { i: Rc::new(i) }
}

impl Broker {
    /// A broker for the cluster that `seeds` (`host:port`) belong to.
    ///
    /// # Errors
    /// `INVALID` when no seed is given or one is malformed.
    pub fn new(seeds: &[&str]) -> Result<Broker> {
        let bad = |s: &str| Error::new(Code::INVALID, format!("kafka: seed {s:?} must be host:port"));
        let seeds = seeds
            .iter()
            .map(|s| {
                let (h, p) = s.rsplit_once(':').ok_or_else(|| bad(s))?;
                Ok((h.trim_matches(['[', ']']).to_owned(), p.parse().map_err(|_| bad(s))?))
            })
            .collect::<Result<Vec<_>>>()?;
        if seeds.is_empty() {
            return Err(Error::new(Code::INVALID, "kafka: no seed brokers"));
        }
        Ok(Broker {
            i: Rc::new(Inner {
                seeds,
                group: String::new(),
                client_id: "kakarot".into(),
                tls: None,
                sasl: None,
                compression: Compression::None,
                max_deliver: 10,
                backoff: Duration::from_secs(1),
                dead_letter: String::new(),
                logger: Logger::default(),
                producer: RefCell::new(None),
            }),
        })
    }

    /// The consumer group: instances that share a group share the work;
    /// different groups each receive every message.
    #[must_use]
    pub fn group(self, group: &str) -> Broker {
        update(self, |i| i.group = group.to_owned())
    }

    /// The client id the brokers see; default `kakarot`.
    #[must_use]
    pub fn client_id(self, id: &str) -> Broker {
        update(self, |i| i.client_id = id.to_owned())
    }

    /// Encrypt connections, trusting `tls`'s roots.
    #[must_use]
    pub fn tls(self, tls: kakarot::net::TlsConfig) -> Broker {
        update(self, |i| i.tls = Some(tls))
    }

    /// Authenticate with SASL: [`Sasl::plain`] (over TLS only),
    /// [`Sasl::scram_sha256`] or [`Sasl::scram_sha512`].
    #[must_use]
    pub fn sasl(self, sasl: Sasl) -> Broker {
        update(self, |i| i.sasl = Some(sasl))
    }

    /// Compress produced batches; default none. Consumers read gzip,
    /// snappy and lz4 batches whatever this says.
    #[must_use]
    pub fn compression(self, c: Compression) -> Broker {
        update(self, |i| i.compression = c)
    }

    /// How often one message is handed to a handler at most; default 10.
    #[must_use]
    pub fn max_deliver(self, n: u32) -> Broker {
        update(self, |i| i.max_deliver = i32::try_from(n.max(1)).unwrap_or(i32::MAX))
    }

    /// The pause between tries of a failed message; default 1 s.
    #[must_use]
    pub fn backoff(self, d: Duration) -> Broker {
        update(self, |i| i.backoff = d)
    }

    /// Appended to a topic to name where a message goes after
    /// `max_deliver` failures (`"order.placed"` + `".dead"`). Unset, such a
    /// message is logged and skipped.
    #[must_use]
    pub fn dead_letter(self, suffix: &str) -> Broker {
        update(self, |i| i.dead_letter = suffix.to_owned())
    }

    /// Where failures are logged.
    #[must_use]
    pub fn logger(self, l: Logger) -> Broker {
        update(self, |i| i.logger = l)
    }

    fn client(&self) -> Client {
        let settings = Settings { client_id: self.i.client_id.clone(), tls: self.i.tls.clone(), sasl: self.i.sasl.clone(), compression: self.i.compression };
        Client::new(self.i.seeds.clone(), Rc::new(settings))
    }

    fn producer(&self) -> Rc<Client> {
        self.i.producer.borrow_mut().get_or_insert_with(|| Rc::new(self.client())).clone()
    }

    async fn consume(&self, ctx: &Ctx, c: &Rc<Client>, member: &Rc<Member>, h: &Handler) -> Result<()> {
        let topic = member.topic.clone();
        while !ctx.is_cancelled() {
            let parts = ctx.run(member.join(c)).await??;
            let mut offsets = ctx.run(member.committed(c, &parts)).await??;
            let missing: Vec<i32> = parts.iter().copied().filter(|p| offsets.get(p).is_none_or(|o| *o < 0)).collect();
            if !missing.is_empty() {
                // A new group starts at the oldest message, so events
                // published before the first start are not missed.
                offsets.extend(ctx.run(c.earliest(&topic, &missing)).await??);
            }
            while !member.rejoin.get() && !ctx.is_cancelled() {
                if parts.is_empty() {
                    let _ = ctx.sleep(Duration::from_millis(500)).await;
                    continue;
                }
                let meta = ctx.run(c.topic(&topic)).await??;
                let mut by_leader: HashMap<i32, Vec<(i32, i64)>> = HashMap::new();
                for p in &parts {
                    let leader = meta.leaders.get(usize::try_from(*p).unwrap_or(0)).copied().unwrap_or(-1);
                    by_leader.entry(leader).or_default().push((*p, offsets[p]));
                }
                for (leader, want) in by_leader {
                    let got = match ctx.run(c.fetch(leader, &topic, &want, Duration::from_millis(500))).await? {
                        Ok(g) => g,
                        Err(e) => {
                            c.forget(&topic);
                            return Err(e);
                        }
                    };
                    for (p, res) in got {
                        match res {
                            Err(code::OFFSET_OUT_OF_RANGE) => {
                                offsets.extend(ctx.run(c.earliest(&topic, &[p])).await??);
                            }
                            Err(err) => {
                                c.forget(&topic);
                                self.i.logger.warn("kafka fetch failed", &[("topic", &topic), ("partition", &p), ("code", &err)]);
                            }
                            Ok((records, next)) => {
                                for r in records {
                                    let at = r.offset;
                                    if !self.handle(ctx, c, &topic, p, r, h).await {
                                        return Ok(()); // stopped; not committed
                                    }
                                    offsets.insert(p, at + 1);
                                    // A finished handler is acknowledged even
                                    // when the context ended meanwhile.
                                    if let Err(e) = member.commit(c, p, at + 1).await {
                                        self.i.logger.error(
                                            "kafka commit failed, the message will be delivered again",
                                            &[("topic", &topic), ("partition", &p), ("offset", &at), ("err", &e)],
                                        );
                                    }
                                    if member.rejoin.get() {
                                        break;
                                    }
                                }
                                if !member.rejoin.get() {
                                    let o = offsets.entry(p).or_insert(next);
                                    *o = (*o).max(next);
                                }
                            }
                        }
                    }
                    if member.rejoin.get() {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Run `h` on `r` until it succeeds or the message is given up on.
    /// False when `ctx` ended first: the record is not committed and is
    /// delivered again after a restart.
    async fn handle(&self, ctx: &Ctx, c: &Client, topic: &str, partition: i32, r: Record, h: &Handler) -> bool {
        let mut m = message(topic, partition, r);
        loop {
            let err = match h.call(ctx.clone(), m.clone()).await {
                Ok(()) => return true,
                Err(e) => e,
            };
            if ctx.is_cancelled() {
                return false;
            }
            m.attempts += 1;
            if m.attempts >= self.i.max_deliver {
                if self.i.dead_letter.is_empty() {
                    self.i.logger.error("message skipped after too many failures", &[("topic", &m.topic), ("id", &m.id), ("attempts", &m.attempts), ("err", &err)]);
                    return true;
                }
                let dead = format!("{}{}", m.topic, self.i.dead_letter);
                let mut rec = record(&m);
                rec.headers.push((ERROR_HEADER.into(), err.to_string().into_bytes()));
                match c.produce(&dead, rec).await {
                    Ok(()) => return true,
                    // Neither handled nor parked: keep it.
                    Err(e) => self.i.logger.error("dead letter publish failed", &[("topic", &dead), ("id", &m.id), ("err", &e)]),
                }
            }
            if ctx.sleep(self.i.backoff).await.is_err() {
                return false;
            }
        }
    }
}

fn record(m: &Message) -> Record {
    let mut headers: Vec<(String, Vec<u8>)> = m.headers.iter().map(|(k, v)| (k.clone(), v.clone().into_bytes())).collect();
    if !m.id.is_empty() {
        headers.push((ID_HEADER.into(), m.id.clone().into_bytes()));
    }
    Record { offset: 0, key: (!m.key.is_empty()).then(|| m.key.clone().into_bytes()), value: m.payload.clone(), headers }
}

fn message(topic: &str, partition: i32, r: Record) -> Message {
    let mut m = Message {
        topic: topic.to_owned(),
        key: String::from_utf8_lossy(r.key.as_deref().unwrap_or_default()).into_owned(),
        payload: r.value,
        headers: BTreeMap::new(),
        ..Message::default()
    };
    for (k, v) in r.headers {
        let v = String::from_utf8_lossy(&v).into_owned();
        if k == ID_HEADER {
            m.id = v;
        } else {
            m.headers.insert(k, v);
        }
    }
    if m.id.is_empty() {
        m.id = format!("{topic}/{partition}/{}", r.offset);
    }
    m
}

impl Publisher for Broker {
    /// Write `m` to its topic and wait for the cluster to accept it.
    fn publish(&self, ctx: Ctx, m: Message) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let c = self.producer();
            ctx.run(c.produce(&m.topic, record(&m))).await?
        })
    }
}

impl Subscriber for Broker {
    /// Deliver messages of `topic` to `h` until `ctx` ends, then leave the
    /// group. A lost broker is retried, with a pause, rather than failing
    /// the consumer.
    fn subscribe(&self, ctx: Ctx, topic: String, h: Handler) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.i.group.is_empty() {
                return Err(Error::new(Code::INVALID, "kafka: Broker::group is empty"));
            }
            let c = Rc::new(self.client());
            let member = Member::new(&self.i.group, &topic);
            let stop = CancellationToken::new();
            let hb = kinetio::spawn(member.clone().heartbeat(c.clone(), stop.clone()));
            let mut pause = Duration::from_millis(200);
            let result = loop {
                match self.consume(&ctx, &c, &member, &h).await {
                    Ok(()) => break Ok(()),
                    Err(_) if ctx.is_cancelled() => break Ok(()),
                    Err(e) if e.is(Code::INVALID) || e.is(Code::FORBIDDEN) => break Err(e),
                    Err(e) => {
                        self.i.logger.warn("kafka subscription interrupted, retrying", &[("topic", &topic), ("err", &e)]);
                        member.rejoin.set(true);
                        if ctx.sleep(pause).await.is_err() {
                            break Ok(());
                        }
                        pause = (pause * 2).min(Duration::from_secs(10));
                    }
                }
            };
            stop.cancel();
            let _ = hb.await;
            member.leave(&c).await;
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_and_messages() {
        let m = Message { id: "e1".into(), topic: "t".into(), key: "k".into(), payload: b"p".to_vec(), headers: [("a".to_owned(), "b".to_owned())].into(), attempts: 0 };
        let r = record(&m);
        let back = message("t", 0, r);
        assert_eq!(back, m);
        let anon = message("t", 2, Record { offset: 7, ..Record::default() });
        assert_eq!(anon.id, "t/2/7");
        assert!(Broker::new(&[]).is_err());
        assert!(Broker::new(&["nohost"]).is_err());
    }
}
