//! Connections to brokers, cluster metadata, and the requests the broker
//! and the consumer group need.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use kakarot::{Code, Error, Result};
use kakarot::net::{Conn as Net, TlsConfig};
use kinetio::sync::Semaphore;

use crate::proto::{Malformed, Record, R, W};
use crate::sasl::Sasl;

pub(crate) mod api {
    pub const PRODUCE: i16 = 0;
    pub const FETCH: i16 = 1;
    pub const LIST_OFFSETS: i16 = 2;
    pub const METADATA: i16 = 3;
    pub const OFFSET_COMMIT: i16 = 8;
    pub const OFFSET_FETCH: i16 = 9;
    pub const FIND_COORDINATOR: i16 = 10;
    pub const JOIN_GROUP: i16 = 11;
    pub const HEARTBEAT: i16 = 12;
    pub const LEAVE_GROUP: i16 = 13;
    pub const SYNC_GROUP: i16 = 14;
    pub const SASL_HANDSHAKE: i16 = 17;
    pub const SASL_AUTHENTICATE: i16 = 36;
}

/// Kafka error codes this client reacts to.
pub(crate) mod code {
    pub const OFFSET_OUT_OF_RANGE: i16 = 1;
    pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
    pub const LEADER_NOT_AVAILABLE: i16 = 5;
    pub const NOT_LEADER: i16 = 6;
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    pub const NOT_COORDINATOR: i16 = 16;
    pub const ILLEGAL_GENERATION: i16 = 22;
    pub const UNKNOWN_MEMBER_ID: i16 = 25;
    pub const REBALANCE_IN_PROGRESS: i16 = 27;
    pub const MEMBER_ID_REQUIRED: i16 = 79;
}

pub(crate) fn kafka_err(what: &str, code: i16) -> Error {
    let c = match code {
        code::UNKNOWN_TOPIC_OR_PARTITION | code::LEADER_NOT_AVAILABLE | code::NOT_LEADER | 7 | 13 | 14..=16 | 19 | 20 => Code::UNAVAILABLE,
        29..=31 => Code::FORBIDDEN,
        _ => Code::INTERNAL,
    };
    let mut e = Error::new(c, format!("kafka: {what}: error code {code}"));
    e.fields.insert("kafka_code".into(), code.to_string());
    e
}

pub(crate) fn kafka_code(e: &Error) -> i16 {
    e.fields.get("kafka_code").and_then(|c| c.parse().ok()).unwrap_or(0)
}

fn unavailable(why: impl Into<String>) -> Error {
    Error::new(Code::UNAVAILABLE, why)
}

impl From<Malformed> for Error {
    fn from(m: Malformed) -> Error {
        unavailable(m.to_string())
    }
}

struct Wire {
    stream: Net,
    corr: i32,
}

/// How every connection of a client is made.
pub(crate) struct Settings {
    pub client_id: String,
    pub tls: Option<TlsConfig>,
    pub sasl: Option<Sasl>,
    pub compression: crate::codec::Compression,
}

/// One broker; calls to it run one at a time.
pub(crate) struct Node {
    addr: (String, u16),
    settings: Rc<Settings>,
    lock: Semaphore,
    wire: RefCell<Option<Wire>>,
}

impl Node {
    fn new(addr: (String, u16), settings: &Rc<Settings>) -> Node {
        Node { addr, settings: settings.clone(), lock: Semaphore::new(1), wire: RefCell::new(None) }
    }

    fn io(&self, e: std::io::Error) -> Error {
        unavailable(format!("kafka {}:{}: {e}", self.addr.0, self.addr.1))
    }

    /// Connect, start TLS and authenticate, as the settings say.
    async fn open(&self) -> Result<Wire> {
        let mut stream = Net::connect(&self.addr.0, self.addr.1).await.map_err(|e| self.io(e))?;
        if let Some(tls) = &self.settings.tls {
            stream = stream.start_tls(tls, &self.addr.0).await.map_err(|e| self.io(e))?;
        }
        let mut w = Wire { stream, corr: 0 };
        if let Some(sasl) = &self.settings.sasl {
            self.authenticate(&mut w, sasl).await?;
        }
        Ok(w)
    }

    async fn authenticate(&self, w: &mut Wire, sasl: &Sasl) -> Result<()> {
        let mut req = W::default();
        req.str(sasl.name());
        let body = self.exchange(w, api::SASL_HANDSHAKE, 1, &req.0).await?;
        let mut r = R(&body);
        let err = r.i16()?;
        if err != 0 {
            let offered = (0..r.len()?).map(|_| r.str()).collect::<std::result::Result<Vec<_>, _>>()?;
            return Err(Error::new(Code::UNAUTHORIZED, format!("kafka: the broker does not offer {} (it offers {})", sasl.name(), offered.join(", "))));
        }
        let mut conversation = sasl.start();
        let mut from_server = Vec::new();
        while let Some(msg) = conversation.next(&from_server)? {
            let mut req = W::default();
            req.bytes(&msg);
            let body = self.exchange(w, api::SASL_AUTHENTICATE, 1, &req.0).await?;
            let mut r = R(&body);
            let err = r.i16()?;
            let message = r.nstr()?.unwrap_or_default();
            if err != 0 {
                return Err(Error::new(Code::UNAUTHORIZED, format!("kafka: authentication failed: {message} (error code {err})")));
            }
            from_server = r.bytes()?.to_vec();
        }
        Ok(())
    }

    /// One request and its response body over `w`.
    async fn exchange(&self, w: &mut Wire, key: i16, version: i16, body: &[u8]) -> Result<Vec<u8>> {
        w.corr = w.corr.wrapping_add(1);
        let mut req = W::default();
        req.i32(0).i16(key).i16(version).i32(w.corr).nstr(Some(&self.settings.client_id));
        req.0.extend_from_slice(body);
        let size = i32::try_from(req.0.len() - 4).unwrap_or(i32::MAX);
        req.0[..4].copy_from_slice(&size.to_be_bytes());
        let (r, _) = w.stream.write_all(req.0).await;
        r.map_err(|e| self.io(e))?;
        let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
        let mut want = 4usize;
        while buf.len() < want {
            if buf.capacity() - buf.len() < 16 * 1024 {
                buf.reserve(want.saturating_sub(buf.len()).max(16 * 1024));
            }
            let (r, b) = w.stream.read(buf).await;
            buf = b;
            if r.map_err(|e| self.io(e))? == 0 {
                return Err(unavailable("kafka: the broker closed the connection"));
            }
            if want == 4 && buf.len() >= 4 {
                let n = usize::try_from(i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]])).map_err(|_| unavailable("kafka: bad frame"))?;
                if n > 256 * 1024 * 1024 {
                    return Err(unavailable("kafka: frame too large"));
                }
                want = 4 + n;
            }
        }
        let mut r = R(&buf[4..want]);
        if r.i32()? != w.corr {
            return Err(unavailable("kafka: correlation id mismatch"));
        }
        Ok(r.0.to_vec())
    }

    /// Send one request and read its response body. A call cut short or
    /// failed drops the connection; the next call makes a new one.
    pub(crate) async fn call(&self, key: i16, version: i16, body: &[u8], timeout: Duration) -> Result<Vec<u8>> {
        let _p = self.lock.acquire().await.map_err(|_| unavailable("kafka: closed"))?;
        let wire = self.wire.borrow_mut().take();
        let exchange = async {
            let mut w = match wire {
                Some(w) => w,
                None => self.open().await?,
            };
            let body = self.exchange(&mut w, key, version, body).await?;
            Ok((w, body))
        };
        match kinetio::time::timeout(timeout, exchange).await {
            Ok(Ok((w, body))) => {
                *self.wire.borrow_mut() = Some(w);
                Ok(body)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => Err(Error::new(Code::TIMEOUT, format!("kafka {}:{}: request timed out", self.addr.0, self.addr.1))),
        }
    }
}

/// Partition leaders of one topic.
#[derive(Clone, Debug, Default)]
pub(crate) struct TopicMeta {
    pub leaders: Vec<i32>,
}

/// The connections and metadata of one producer or one consumer.
pub(crate) struct Client {
    seeds: Vec<(String, u16)>,
    settings: Rc<Settings>,
    pub(crate) timeout: Duration,
    seed: Cell<usize>,
    bootstrap: RefCell<Option<Rc<Node>>>,
    nodes: RefCell<HashMap<i32, Rc<Node>>>,
    topics: RefCell<HashMap<String, TopicMeta>>,
    rr: Cell<usize>,
}

impl Client {
    pub(crate) fn new(seeds: Vec<(String, u16)>, settings: Rc<Settings>) -> Client {
        Client {
            seeds,
            settings,
            timeout: Duration::from_secs(30),
            seed: Cell::new(0),
            bootstrap: RefCell::new(None),
            nodes: RefCell::default(),
            topics: RefCell::default(),
            rr: Cell::new(0),
        }
    }

    pub(crate) fn node_at(&self, addr: (String, u16)) -> Rc<Node> {
        Rc::new(Node::new(addr, &self.settings))
    }

    pub(crate) fn node(&self, id: i32) -> Result<Rc<Node>> {
        self.nodes.borrow().get(&id).cloned().ok_or_else(|| unavailable(format!("kafka: unknown broker {id}")))
    }

    fn any(&self) -> Rc<Node> {
        if let Some(n) = self.nodes.borrow().values().next() {
            return n.clone();
        }
        self.bootstrap
            .borrow_mut()
            .get_or_insert_with(|| {
                let i = self.seed.get() % self.seeds.len().max(1);
                Rc::new(Node::new(self.seeds[i].clone(), &self.settings))
            })
            .clone()
    }

    /// Refresh metadata for `topics`, asking the cluster to create missing
    /// ones as Kafka's own clients do.
    pub(crate) async fn metadata(&self, topics: &[&str]) -> Result<()> {
        let mut w = W::default();
        w.len(topics.len());
        for t in topics {
            w.str(t);
        }
        w.i8(1); // allow_auto_topic_creation
        let node = self.any();
        let body = match node.call(api::METADATA, 4, &w.0, self.timeout).await {
            Ok(b) => b,
            Err(e) => {
                // Try another seed next time.
                self.nodes.borrow_mut().clear();
                *self.bootstrap.borrow_mut() = None;
                self.seed.set(self.seed.get() + 1);
                return Err(e);
            }
        };
        let mut r = R(&body);
        r.i32()?; // throttle
        let mut nodes = HashMap::new();
        for _ in 0..r.len()? {
            let id = r.i32()?;
            let host = r.str()?;
            let port = u16::try_from(r.i32()?).map_err(|_| Malformed("port"))?;
            r.nstr()?;
            nodes.insert(id, (host, port));
        }
        r.nstr()?; // cluster id
        r.i32()?; // controller
        {
            let mut known = self.nodes.borrow_mut();
            known.retain(|id, n| nodes.get(id) == Some(&n.addr));
            for (id, addr) in nodes {
                known.entry(id).or_insert_with(|| Rc::new(Node::new(addr, &self.settings)));
            }
        }
        for _ in 0..r.len()? {
            let err = r.i16()?;
            let name = r.str()?;
            r.i8()?; // internal
            let mut leaders = Vec::new();
            for _ in 0..r.len()? {
                r.i16()?;
                let p = usize::try_from(r.i32()?).map_err(|_| Malformed("partition"))?;
                let leader = r.i32()?;
                for _ in 0..r.len()? {
                    r.i32()?;
                }
                for _ in 0..r.len()? {
                    r.i32()?;
                }
                if leaders.len() <= p {
                    leaders.resize(p + 1, -1);
                }
                leaders[p] = leader;
            }
            if err != 0 || leaders.is_empty() || leaders.contains(&-1) {
                self.topics.borrow_mut().remove(&name);
                if err != 0 && err != code::LEADER_NOT_AVAILABLE && err != code::UNKNOWN_TOPIC_OR_PARTITION {
                    return Err(kafka_err(&format!("metadata for {name}"), err));
                }
                continue;
            }
            self.topics.borrow_mut().insert(name, TopicMeta { leaders });
        }
        Ok(())
    }

    /// The topic's partition leaders, fetching metadata (and waiting for a
    /// new topic's leaders) as needed.
    pub(crate) async fn topic(&self, topic: &str) -> Result<TopicMeta> {
        for i in 0..20u32 {
            if let Some(t) = self.topics.borrow().get(topic) {
                return Ok(t.clone());
            }
            self.metadata(&[topic]).await?;
            if self.topics.borrow().contains_key(topic) {
                continue;
            }
            kinetio::time::sleep(Duration::from_millis(50 * u64::from(i + 1))).await;
        }
        Err(unavailable(format!("kafka: topic {topic} has no leader; does it exist?")))
    }

    pub(crate) fn forget(&self, topic: &str) {
        self.topics.borrow_mut().remove(topic);
    }

    /// Write one record and wait for every in-sync replica (`acks=all`).
    pub(crate) async fn produce(&self, topic: &str, rec: Record) -> Result<()> {
        let mut last = None;
        for attempt in 0..5u64 {
            let meta = self.topic(topic).await?;
            let p = match &rec.key {
                Some(k) => crate::proto::partition_for(k, meta.leaders.len()),
                None => {
                    self.rr.set(self.rr.get().wrapping_add(1));
                    self.rr.get() % meta.leaders.len()
                }
            };
            let node = self.node(meta.leaders[p])?;
            let now = i64::try_from(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis()).unwrap_or(0);
            let batch = crate::proto::encode_batch(std::slice::from_ref(&rec), now, self.settings.compression);
            let mut w = W::default();
            w.nstr(None).i16(-1).i32(10_000).len(1).str(topic).len(1).i32(i32::try_from(p).unwrap_or(0)).bytes(&batch);
            let res = node.call(api::PRODUCE, 3, &w.0, self.timeout).await.and_then(|body| {
                let mut r = R(&body);
                r.len()?;
                r.str()?;
                r.len()?;
                r.i32()?;
                match r.i16()? {
                    0 => Ok(()),
                    c => Err(kafka_err(&format!("produce to {topic}"), c)),
                }
            });
            match res {
                Ok(()) => return Ok(()),
                Err(e) if e.is(Code::UNAVAILABLE) || e.is(Code::TIMEOUT) => {
                    self.forget(topic);
                    last = Some(e);
                    kinetio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| unavailable("kafka: produce failed")))
    }

    /// The earliest offset of each partition.
    pub(crate) async fn earliest(&self, topic: &str, partitions: &[i32]) -> Result<HashMap<i32, i64>> {
        let meta = self.topic(topic).await?;
        let mut out = HashMap::new();
        for &p in partitions {
            let leader = *meta.leaders.get(usize::try_from(p).unwrap_or(0)).ok_or_else(|| unavailable("kafka: no such partition"))?;
            let mut w = W::default();
            w.i32(-1).len(1).str(topic).len(1).i32(p).i64(-2);
            let body = self.node(leader)?.call(api::LIST_OFFSETS, 1, &w.0, self.timeout).await?;
            let mut r = R(&body);
            r.len()?;
            r.str()?;
            r.len()?;
            r.i32()?;
            let err = r.i16()?;
            if err != 0 {
                self.forget(topic);
                return Err(kafka_err("list offsets", err));
            }
            r.i64()?;
            out.insert(p, r.i64()?);
        }
        Ok(out)
    }

    /// Fetch from the partitions led by one broker. Returns, per partition,
    /// the records and the next offset, or the error code.
    pub(crate) async fn fetch(&self, leader: i32, topic: &str, offsets: &[(i32, i64)], wait: Duration) -> Result<Vec<(i32, std::result::Result<(Vec<Record>, i64), i16>)>> {
        let mut w = W::default();
        w.i32(-1).i32(i32::try_from(wait.as_millis()).unwrap_or(500)).i32(1).i32(16 * 1024 * 1024).i8(0).len(1).str(topic).len(offsets.len());
        for (p, o) in offsets {
            w.i32(*p).i64(*o).i32(4 * 1024 * 1024);
        }
        let body = self.node(leader)?.call(api::FETCH, 4, &w.0, self.timeout + wait).await?;
        let mut r = R(&body);
        r.i32()?;
        let mut out = Vec::new();
        for _ in 0..r.len()? {
            r.str()?;
            for _ in 0..r.len()? {
                let p = r.i32()?;
                let err = r.i16()?;
                r.i64()?;
                r.i64()?;
                let aborted = r.i32()?;
                for _ in 0..aborted.max(0) {
                    r.i64()?;
                    r.i64()?;
                }
                let set = r.nbytes()?.unwrap_or_default();
                if err != 0 {
                    out.push((p, Err(err)));
                    continue;
                }
                let from = offsets.iter().find(|(q, _)| *q == p).map_or(0, |(_, o)| *o);
                out.push((p, Ok(crate::proto::decode_batches(set, from)?)));
            }
        }
        Ok(out)
    }
}

impl Client {
    /// A call to any broker.
    pub(crate) async fn node_any_call(&self, key: i16, version: i16, body: &[u8]) -> Result<Vec<u8>> {
        self.any().call(key, version, body, self.timeout).await
    }
}
