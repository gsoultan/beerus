//! Membership of a consumer group: join, sync with the range assignor,
//! heartbeats, offsets.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use kakarot::{Code, Error, Result};
use kinetio::sync::CancellationToken;

use crate::client::{api, code, kafka_code, kafka_err, Client, Node};
use crate::proto::{R, W};

const SESSION: Duration = Duration::from_secs(10);
const REBALANCE: Duration = Duration::from_secs(30);

/// The member's state, shared with its heartbeat task.
pub(crate) struct Member {
    pub group: String,
    pub topic: String,
    pub id: RefCell<String>,
    pub generation: Cell<i32>,
    pub rejoin: Cell<bool>,
    coordinator: RefCell<Option<(Rc<Node>, Rc<Node>)>>,
}

impl Member {
    pub(crate) fn new(group: &str, topic: &str) -> Rc<Member> {
        Rc::new(Member {
            group: group.to_owned(),
            topic: topic.to_owned(),
            id: RefCell::default(),
            generation: Cell::new(-1),
            rejoin: Cell::new(true),
            coordinator: RefCell::new(None),
        })
    }

    /// The coordinator, as two connections: one for the member's calls,
    /// one for heartbeats, so a heartbeat never waits behind a join.
    async fn coordinator(&self, c: &Client) -> Result<(Rc<Node>, Rc<Node>)> {
        if let Some(n) = self.coordinator.borrow().as_ref() {
            return Ok(n.clone());
        }
        let mut w = W::default();
        w.str(&self.group).i8(0);
        let mut last = None;
        for i in 0..10u64 {
            c.metadata(&[]).await?;
            let body = c.node_any_call(api::FIND_COORDINATOR, 1, &w.0).await?;
            let mut r = R(&body);
            r.i32()?;
            let err = r.i16()?;
            r.nstr()?;
            let _id = r.i32()?;
            let host = r.str()?;
            let port = u16::try_from(r.i32()?).map_err(|_| Error::new(Code::UNAVAILABLE, "kafka: bad coordinator port"))?;
            if err == 0 {
                let pair = (c.node_at((host.clone(), port)), c.node_at((host, port)));
                *self.coordinator.borrow_mut() = Some(pair.clone());
                return Ok(pair);
            }
            last = Some(kafka_err("find coordinator", err));
            kinetio::time::sleep(Duration::from_millis(200 * (i + 1))).await;
        }
        Err(last.unwrap_or_else(|| Error::new(Code::UNAVAILABLE, "kafka: no coordinator")))
    }

    fn lost_coordinator(&self, e: &Error) {
        if matches!(kafka_code(e), code::NOT_COORDINATOR | code::COORDINATOR_NOT_AVAILABLE | code::COORDINATOR_LOAD_IN_PROGRESS) || e.is(Code::UNAVAILABLE) {
            *self.coordinator.borrow_mut() = None;
        }
    }

    /// Join the group and return this member's partitions.
    pub(crate) async fn join(&self, c: &Client) -> Result<Vec<i32>> {
        loop {
            match self.try_join(c).await {
                Ok(p) => {
                    self.rejoin.set(false);
                    return Ok(p);
                }
                Err(e) => {
                    self.lost_coordinator(&e);
                    match kafka_code(&e) {
                        code::UNKNOWN_MEMBER_ID | code::ILLEGAL_GENERATION => self.id.borrow_mut().clear(),
                        code::REBALANCE_IN_PROGRESS | code::NOT_COORDINATOR | code::COORDINATOR_NOT_AVAILABLE | code::COORDINATOR_LOAD_IN_PROGRESS => {}
                        _ if e.is(Code::UNAVAILABLE) || e.is(Code::TIMEOUT) => {}
                        _ => return Err(e),
                    }
                    kinetio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    async fn try_join(&self, c: &Client) -> Result<Vec<i32>> {
        let (node, _) = self.coordinator(c).await?;
        let mut meta = W::default();
        meta.i16(0).len(1).str(&self.topic).i32(-1);
        let mut w = W::default();
        let id = self.id.borrow().clone();
        w.str(&self.group)
            .i32(i32::try_from(SESSION.as_millis()).unwrap_or(10_000))
            .i32(i32::try_from(REBALANCE.as_millis()).unwrap_or(30_000))
            .str(&id)
            .str("consumer")
            .len(1)
            .str("range")
            .bytes(&meta.0);
        let body = node.call(api::JOIN_GROUP, 2, &w.0, REBALANCE + Duration::from_secs(10)).await?;
        let mut r = R(&body);
        r.i32()?;
        let err = r.i16()?;
        let generation = r.i32()?;
        r.str()?; // protocol
        let leader = r.str()?;
        let me = r.str()?;
        if err == code::MEMBER_ID_REQUIRED {
            *self.id.borrow_mut() = me;
            return Err(kafka_err("join group", err));
        }
        if err != 0 {
            return Err(kafka_err("join group", err));
        }
        let mut members = Vec::new();
        for _ in 0..r.len()? {
            let m = r.str()?;
            let md = r.bytes()?;
            let mut mr = R(md);
            mr.i16()?;
            let mut topics = Vec::new();
            for _ in 0..mr.len()? {
                topics.push(mr.str()?);
            }
            members.push((m, topics));
        }
        *self.id.borrow_mut() = me.clone();
        self.generation.set(generation);

        let mut assignments = Vec::new();
        if leader == me {
            assignments = self.assign(c, &members).await?;
        }
        let mut w = W::default();
        w.str(&self.group).i32(generation).str(&me).len(assignments.len());
        for (m, a) in &assignments {
            w.str(m).bytes(a);
        }
        let body = node.call(api::SYNC_GROUP, 1, &w.0, REBALANCE).await?;
        let mut r = R(&body);
        r.i32()?;
        let err = r.i16()?;
        if err != 0 {
            return Err(kafka_err("sync group", err));
        }
        let a = r.bytes()?;
        let mut parts = Vec::new();
        if !a.is_empty() {
            let mut ar = R(a);
            ar.i16()?;
            for _ in 0..ar.len()? {
                let t = ar.str()?;
                for _ in 0..ar.len()? {
                    let p = ar.i32()?;
                    if t == self.topic {
                        parts.push(p);
                    }
                }
            }
        }
        parts.sort_unstable();
        Ok(parts)
    }

    /// The range assignor: per topic, members in order of id take runs of
    /// partitions, the first ones one extra each while they last.
    async fn assign(&self, c: &Client, members: &[(String, Vec<String>)]) -> Result<Vec<(String, Vec<u8>)>> {
        let mut by_topic: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (m, topics) in members {
            for t in topics {
                by_topic.entry(t).or_default().push(m);
            }
        }
        let mut plan: BTreeMap<&str, BTreeMap<&str, Vec<i32>>> = members.iter().map(|(m, _)| (m.as_str(), BTreeMap::new())).collect();
        for (topic, mut ms) in by_topic {
            ms.sort_unstable();
            let n = c.topic(topic).await?.leaders.len();
            let (per, extra) = (n / ms.len(), n % ms.len());
            let mut next = 0;
            for (i, m) in ms.iter().enumerate() {
                let take = per + usize::from(i < extra);
                let ps = (next..next + take).map(|p| i32::try_from(p).unwrap_or(0)).collect();
                next += take;
                plan.entry(m).or_default().insert(topic, ps);
            }
        }
        Ok(plan
            .into_iter()
            .map(|(m, topics)| {
                let mut w = W::default();
                w.i16(0).len(topics.len());
                for (t, ps) in topics {
                    w.str(t).len(ps.len());
                    for p in ps {
                        w.i32(p);
                    }
                }
                w.i32(-1);
                (m.to_owned(), w.0)
            })
            .collect())
    }

    /// Send heartbeats until `stop`, flagging a rebalance when the
    /// coordinator asks for one.
    pub(crate) async fn heartbeat(self: Rc<Self>, c: Rc<Client>, stop: CancellationToken) {
        loop {
            let pause = std::pin::pin!(kinetio::time::sleep(SESSION / 3));
            let cancelled = std::pin::pin!(stop.cancelled());
            if let kinetio::future::Either::Right(()) = kinetio::future::select(pause, cancelled).await {
                return;
            }
            if self.rejoin.get() {
                continue;
            }
            let Ok((_, hb)) = self.coordinator(&c).await else { continue };
            let mut w = W::default();
            w.str(&self.group).i32(self.generation.get()).str(&self.id.borrow());
            let res = hb.call(api::HEARTBEAT, 1, &w.0, SESSION).await.and_then(|body| {
                let mut r = R(&body);
                r.i32()?;
                Ok(r.i16()?)
            });
            match res {
                Ok(0) => {}
                Ok(code::UNKNOWN_MEMBER_ID | code::ILLEGAL_GENERATION) => {
                    self.id.borrow_mut().clear();
                    self.rejoin.set(true);
                }
                Ok(err) => {
                    self.lost_coordinator(&kafka_err("heartbeat", err));
                    self.rejoin.set(true);
                }
                Err(e) => self.lost_coordinator(&e),
            }
        }
    }

    /// The committed offsets of `partitions`; -1 where none is.
    pub(crate) async fn committed(&self, c: &Client, partitions: &[i32]) -> Result<HashMap<i32, i64>> {
        let (node, _) = self.coordinator(c).await?;
        let mut w = W::default();
        w.str(&self.group).len(1).str(&self.topic).len(partitions.len());
        for p in partitions {
            w.i32(*p);
        }
        let body = node.call(api::OFFSET_FETCH, 1, &w.0, c.timeout).await.inspect_err(|e| self.lost_coordinator(e))?;
        let mut r = R(&body);
        let mut out = HashMap::new();
        for _ in 0..r.len()? {
            r.str()?;
            for _ in 0..r.len()? {
                let p = r.i32()?;
                let o = r.i64()?;
                r.nstr()?;
                let err = r.i16()?;
                if err != 0 {
                    let e = kafka_err("offset fetch", err);
                    self.lost_coordinator(&e);
                    return Err(e);
                }
                out.insert(p, o);
            }
        }
        Ok(out)
    }

    /// Commit `offset` (the next one to read) for `partition`.
    pub(crate) async fn commit(&self, c: &Client, partition: i32, offset: i64) -> Result<()> {
        let (node, _) = self.coordinator(c).await?;
        let mut w = W::default();
        w.str(&self.group).i32(self.generation.get()).str(&self.id.borrow()).i64(-1).len(1).str(&self.topic).len(1).i32(partition).i64(offset).nstr(None);
        let body = node.call(api::OFFSET_COMMIT, 2, &w.0, c.timeout).await.inspect_err(|e| self.lost_coordinator(e))?;
        let mut r = R(&body);
        r.len()?;
        r.str()?;
        r.len()?;
        r.i32()?;
        match r.i16()? {
            0 => Ok(()),
            err => {
                if matches!(err, code::REBALANCE_IN_PROGRESS | code::ILLEGAL_GENERATION | code::UNKNOWN_MEMBER_ID) {
                    self.rejoin.set(true);
                }
                let e = kafka_err("offset commit", err);
                self.lost_coordinator(&e);
                Err(e)
            }
        }
    }

    /// Leave the group, so its partitions move at once.
    pub(crate) async fn leave(&self, c: &Client) {
        let id = self.id.borrow().clone();
        if id.is_empty() {
            return;
        }
        if let Ok((node, _)) = self.coordinator(c).await {
            let mut w = W::default();
            w.str(&self.group).str(&id);
            let _ = node.call(api::LEAVE_GROUP, 1, &w.0, Duration::from_secs(5)).await;
        }
    }
}
