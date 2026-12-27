//! A NATS core-protocol client: publish, subscribe, request.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use kakarot::{Code, Error, Result};
use kakarot::net::{Conn as Net, TlsConfig};
use kinetio::sync::{mpsc, oneshot, Semaphore};
use kinetio_http::json;

/// A message received.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Msg {
    /// The subject it was published to.
    pub subject: String,
    /// Where to reply, if anywhere.
    pub reply: String,
    /// Its headers; the first value of each.
    pub headers: BTreeMap<String, String>,
    /// A status such as `404` on a JetStream control message; 0 otherwise.
    pub status: u16,
    /// The status description.
    pub description: String,
    /// The payload.
    pub payload: Vec<u8>,
}

/// Where and how to connect, from `nats://[user:pass@|token@]host[:port]`
/// or `tls://...`.
#[derive(Clone)]
pub struct Options {
    /// `host:port`.
    pub addr: (String, u16),
    /// User and password, if any.
    pub user: Option<(String, String)>,
    /// Token, if any.
    pub token: Option<String>,
    /// A name for the server's monitoring.
    pub name: String,
    /// Encrypt with these roots. `tls://` URLs set the system's; a server
    /// that requires TLS gets the system's too when this is unset.
    pub tls: Option<TlsConfig>,
    /// An nkey to sign the server's nonce with, with the `nkeys` feature.
    #[cfg(feature = "nkeys")]
    pub nkey: Option<Rc<crate::nkey::KeyPair>>,
    /// The user JWT sent with the signature, from a `.creds` file.
    #[cfg(feature = "nkeys")]
    pub jwt: Option<String>,
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options").field("addr", &self.addr).field("name", &self.name).finish_non_exhaustive()
    }
}

impl Options {
    /// Parse a `nats://` URL.
    ///
    /// # Errors
    /// `INVALID` for a malformed URL.
    pub fn parse(url: &str) -> Result<Options> {
        let bad = || Error::new(Code::INVALID, "nats URL must look like nats://[user:pass@]host[:port]");
        let (tls, rest) = match url.strip_prefix("tls://") {
            Some(rest) => (Some(TlsConfig::system().map_err(|e| Error::new(Code::INVALID, format!("nats: {e}")))?), rest),
            None => (None, url.strip_prefix("nats://").unwrap_or(url)),
        };
        let rest = rest.split('/').next().unwrap_or("");
        let (auth, hostport) = match rest.rsplit_once('@') {
            Some((a, h)) => (Some(a), h),
            None => (None, rest),
        };
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) => (h.to_owned(), p.parse().map_err(|_| bad())?),
            None => (hostport.to_owned(), 4222),
        };
        if host.is_empty() {
            return Err(bad());
        }
        let dec = |s: &str| kakarot::httpx::percent_decode(s, false).map(|c| c.into_owned()).ok_or_else(bad);
        let (mut user, mut token) = (None, None);
        match auth.map(|a| a.split_once(':')) {
            Some(Some((u, p))) => user = Some((dec(u)?, dec(p)?)),
            Some(None) => token = auth.map(dec).transpose()?,
            None => {}
        }
        Ok(Options {
            addr: (host, port),
            user,
            token,
            name: "kakarot".into(),
            tls,
            #[cfg(feature = "nkeys")]
            nkey: None,
            #[cfg(feature = "nkeys")]
            jwt: None,
        })
    }
}

struct Shared {
    stream: Rc<Net>,
    write: Semaphore,
    subs: RefCell<HashMap<u64, mpsc::Sender<Msg>>>,
    pending: RefCell<HashMap<String, oneshot::Sender<Msg>>>,
    next_sid: Cell<u64>,
    inbox: String,
    closed: Cell<bool>,
    closed_why: RefCell<String>,
}

/// A connection. Cheap to clone. A background task reads from it until it
/// closes; subscriptions then end and requests fail, and the owner
/// reconnects.
#[derive(Clone)]
pub struct Conn {
    s: Rc<Shared>,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn").field("closed", &self.s.closed.get()).finish_non_exhaustive()
    }
}

fn unavailable(why: impl Into<String>) -> Error {
    Error::new(Code::UNAVAILABLE, why)
}

fn io(e: std::io::Error) -> Error {
    unavailable(format!("nats: {e}"))
}

/// A subscription; dropping it unsubscribes.
pub struct Subscription {
    conn: Conn,
    sid: u64,
    rx: mpsc::Receiver<Msg>,
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription").field("sid", &self.sid).finish_non_exhaustive()
    }
}

impl Subscription {
    /// The next message; `None` once the connection is gone.
    pub async fn next(&mut self) -> Option<Msg> {
        self.rx.recv().await
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.conn.s.subs.borrow_mut().remove(&self.sid);
        let (c, sid) = (self.conn.clone(), self.sid);
        if !c.s.closed.get() {
            kinetio::spawn(async move {
                let _ = c.send(format!("UNSUB {sid}\r\n").into_bytes()).await;
            });
        }
    }
}

impl Conn {
    /// Connect, authenticate and start reading.
    ///
    /// # Errors
    /// `UNAVAILABLE` when the server cannot be reached; `UNAUTHORIZED` when
    /// it refuses the credentials.
    pub async fn connect(o: &Options) -> Result<Conn> {
        let open = async {
            let mut stream = Net::connect(&o.addr.0, o.addr.1).await.map_err(io)?;
            let mut buf = Vec::with_capacity(32 * 1024);
            let mut pos = 0;
            let info = read_line(&stream, &mut buf, &mut pos).await?;
            let info: json::Value = info.strip_prefix("INFO ").and_then(|i| json::from_str(i).ok()).ok_or_else(|| unavailable("nats: expected INFO"))?;
            let flag = |k: &str| info.get(k).and_then(json::Value::as_bool).unwrap_or(false);
            let tls = match &o.tls {
                Some(t) => Some(t.clone()),
                None if flag("tls_required") => Some(TlsConfig::system().map_err(|e| unavailable(format!("nats: the server requires TLS: {e}")))?),
                None => None,
            };
            if let Some(t) = tls {
                if !flag("tls_required") && !flag("tls_available") {
                    return Err(unavailable("nats: TLS was asked for, and the server does not offer it"));
                }
                stream = stream.start_tls(&t, &o.addr.0).await.map_err(io)?;
                buf.clear();
                pos = 0;
            }
            let stream = Rc::new(stream);
            let mut connect = json_obj(&[("verbose", "false"), ("pedantic", "false"), ("headers", "true"), ("no_responders", "true"), ("protocol", "1")]);
            connect.str("lang", "rust").str("version", env!("CARGO_PKG_VERSION")).str("name", &o.name);
            if let Some((u, p)) = &o.user {
                connect.str("user", u).str("pass", p);
            }
            if let Some(t) = &o.token {
                connect.str("auth_token", t);
            }
            #[cfg(feature = "nkeys")]
            if let Some(k) = &o.nkey {
                let nonce = info.get("nonce").and_then(json::Value::as_str).unwrap_or("");
                connect.str("sig", &k.sign(nonce.as_bytes()));
                match &o.jwt {
                    Some(jwt) => connect.str("jwt", jwt),
                    None => connect.str("nkey", &k.public_key()),
                };
            }
            let hello = format!("CONNECT {}\r\nPING\r\n", connect.finish());
            let (r, _) = stream.write_all(hello.into_bytes()).await;
            r.map_err(io)?;
            loop {
                let line = read_line(&stream, &mut buf, &mut pos).await?;
                if line == "PONG" {
                    break;
                }
                if let Some(e) = line.strip_prefix("-ERR") {
                    let e = e.trim().trim_matches('\'');
                    let code = if e.to_ascii_lowercase().contains("author") { Code::UNAUTHORIZED } else { Code::UNAVAILABLE };
                    return Err(Error::new(code, format!("nats: {e}")));
                }
            }
            Ok((stream, buf.split_off(pos)))
        };
        let (stream, rest) = match kinetio::time::timeout(Duration::from_secs(10), open).await {
            Ok(r) => r?,
            Err(_) => return Err(unavailable("nats: connecting timed out")),
        };
        let inbox = format!("_INBOX.{}", kakarot::encoding::hex(&kakarot::encoding::random_bytes(11)));
        let conn = Conn {
            s: Rc::new(Shared {
                stream,
                write: Semaphore::new(1),
                subs: RefCell::default(),
                pending: RefCell::default(),
                next_sid: Cell::new(1),
                inbox,
                closed: Cell::new(false),
                closed_why: RefCell::default(),
            }),
        };
        // The reply inbox for requests is sid 0.
        conn.send(format!("SUB {}.* 0\r\n", conn.s.inbox).into_bytes()).await?;
        let reader = conn.clone();
        kinetio::spawn(async move {
            let why = match reader.read_loop(rest).await {
                Ok(()) => "connection closed".to_owned(),
                Err(e) => e.to_string(),
            };
            reader.shut(why);
        });
        Ok(conn)
    }

    fn shut(&self, why: String) {
        self.s.closed.set(true);
        *self.s.closed_why.borrow_mut() = why;
        self.s.subs.borrow_mut().clear();
        self.s.pending.borrow_mut().clear();
    }

    /// Whether the connection is gone.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.s.closed.get()
    }

    /// Close the connection.
    pub async fn close(&self) {
        if !self.is_closed() {
            self.shut("closed".into());
            self.s.stream.shutdown();
        }
    }

    async fn send(&self, bytes: Vec<u8>) -> Result<()> {
        if self.is_closed() {
            return Err(unavailable(format!("nats: {}", self.s.closed_why.borrow())));
        }
        let _p = self.s.write.acquire().await.map_err(|_| unavailable("nats: closed"))?;
        let (r, _) = self.s.stream.write_all(bytes).await;
        r.map_err(io)
    }

    /// Publish `payload` to `subject`, with `headers` and a reply subject.
    ///
    /// # Errors
    /// `UNAVAILABLE` when the connection is gone.
    pub async fn publish(&self, subject: &str, reply: &str, headers: &BTreeMap<String, String>, payload: &[u8]) -> Result<()> {
        self.send(frame(subject, reply, headers, payload)).await
    }

    /// Subscribe to `subject`, in `queue` group if not empty.
    ///
    /// # Errors
    /// `UNAVAILABLE` when the connection is gone.
    pub async fn subscribe(&self, subject: &str, queue: &str) -> Result<Subscription> {
        let sid = self.s.next_sid.get();
        self.s.next_sid.set(sid + 1);
        let (tx, rx) = mpsc::channel(256);
        self.s.subs.borrow_mut().insert(sid, tx);
        let sub = Subscription { conn: self.clone(), sid, rx };
        let q = if queue.is_empty() { String::new() } else { format!(" {queue}") };
        self.send(format!("SUB {subject}{q} {sid}\r\n").into_bytes()).await?;
        Ok(sub)
    }

    /// A fresh inbox subject, for replies to come back to a subscription.
    #[must_use]
    pub fn new_inbox(&self) -> String {
        format!("_INBOX.{}", kakarot::encoding::hex(&kakarot::encoding::random_bytes(11)))
    }

    /// Publish and wait for one reply.
    ///
    /// # Errors
    /// `UNAVAILABLE` without responders or a connection; `TIMEOUT` when no
    /// reply comes within `timeout`.
    pub async fn request(&self, subject: &str, headers: &BTreeMap<String, String>, payload: &[u8], timeout: Duration) -> Result<Msg> {
        let token = kakarot::encoding::hex(&kakarot::encoding::random_bytes(8));
        let (tx, rx) = oneshot::channel();
        self.s.pending.borrow_mut().insert(token.clone(), tx);
        let reply = format!("{}.{token}", self.s.inbox);
        if let Err(e) = self.publish(subject, &reply, headers, payload).await {
            self.s.pending.borrow_mut().remove(&token);
            return Err(e);
        }
        let r = kinetio::time::timeout(timeout, rx).await;
        self.s.pending.borrow_mut().remove(&token);
        match r {
            Ok(Ok(m)) if m.status == 503 => Err(unavailable(format!("nats: no responders for {subject}"))),
            Ok(Ok(m)) => Ok(m),
            Ok(Err(_)) => Err(unavailable(format!("nats: {}", self.s.closed_why.borrow()))),
            Err(_) => Err(Error::new(Code::TIMEOUT, format!("nats: request to {subject} timed out"))),
        }
    }

    async fn read_loop(&self, mut buf: Vec<u8>) -> Result<()> {
        let mut pos = 0;
        loop {
            if self.is_closed() {
                return Ok(());
            }
            let line = read_line(&self.s.stream, &mut buf, &mut pos).await?;
            let mut parts = line.split_ascii_whitespace();
            match parts.next().unwrap_or("") {
                "PING" => self.send(b"PONG\r\n".to_vec()).await?,
                "MSG" | "HMSG" => {
                    let args: Vec<&str> = parts.collect();
                    let hmsg = line.starts_with('H');
                    let n = args.len();
                    let bad = || unavailable("nats: malformed MSG");
                    let (subject, sid) = (args.first().ok_or_else(bad)?.to_string(), args.get(1).and_then(|s| s.parse::<u64>().ok()).ok_or_else(bad)?);
                    let (reply, hdr_len, total) = if hmsg {
                        let total: usize = args.get(n - 1).and_then(|s| s.parse().ok()).ok_or_else(bad)?;
                        let hdr: usize = args.get(n.wrapping_sub(2)).and_then(|s| s.parse().ok()).ok_or_else(bad)?;
                        (if n == 5 { args[2].to_owned() } else { String::new() }, hdr, total)
                    } else {
                        let total: usize = args.get(n - 1).and_then(|s| s.parse().ok()).ok_or_else(bad)?;
                        (if n == 4 { args[2].to_owned() } else { String::new() }, 0, total)
                    };
                    while buf.len() - pos < total + 2 {
                        fill(&self.s.stream, &mut buf, &mut pos).await?;
                    }
                    let body = &buf[pos..pos + total];
                    let mut m = Msg { subject, reply, payload: body[hdr_len.min(total)..].to_vec(), ..Msg::default() };
                    if hdr_len > 0 {
                        parse_headers(&body[..hdr_len.min(total)], &mut m);
                    }
                    pos += total + 2;
                    self.dispatch(sid, m).await;
                }
                "-ERR" => {
                    let e = line[4..].trim().trim_matches('\'').to_owned();
                    // Permission errors are per subject; others end the
                    // connection.
                    if !e.to_ascii_lowercase().contains("permissions violation") {
                        return Err(unavailable(format!("nats: {e}")));
                    }
                }
                // INFO updates, PONG, +OK.
                _ => {}
            }
        }
    }

    async fn dispatch(&self, sid: u64, m: Msg) {
        if sid == 0 {
            let token = m.subject.rsplit('.').next().unwrap_or("").to_owned();
            if let Some(tx) = self.s.pending.borrow_mut().remove(&token) {
                let _ = tx.send(m);
            }
            return;
        }
        let tx = self.s.subs.borrow().get(&sid).cloned();
        if let Some(tx) = tx {
            if tx.send(m).await.is_err() {
                self.s.subs.borrow_mut().remove(&sid);
            }
        }
    }
}

fn frame(subject: &str, reply: &str, headers: &BTreeMap<String, String>, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + payload.len());
    let reply = if reply.is_empty() { String::new() } else { format!(" {reply}") };
    if headers.is_empty() {
        out.extend_from_slice(format!("PUB {subject}{reply} {}\r\n", payload.len()).as_bytes());
    } else {
        let mut h = b"NATS/1.0\r\n".to_vec();
        for (k, v) in headers {
            // A header value may not span lines.
            let v: String = v.chars().filter(|c| *c != '\r' && *c != '\n').collect();
            h.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
        }
        h.extend_from_slice(b"\r\n");
        out.extend_from_slice(format!("HPUB {subject}{reply} {} {}\r\n", h.len(), h.len() + payload.len()).as_bytes());
        out.extend_from_slice(&h);
    }
    out.extend_from_slice(payload);
    out.extend_from_slice(b"\r\n");
    out
}

fn parse_headers(raw: &[u8], m: &mut Msg) {
    let text = String::from_utf8_lossy(raw);
    let mut lines = text.split("\r\n");
    if let Some(first) = lines.next() {
        let rest = first.strip_prefix("NATS/1.0").unwrap_or("").trim();
        if let Some((code, desc)) = rest.split_once(' ').or(Some((rest, ""))) {
            m.status = code.parse().unwrap_or(0);
            m.description = desc.trim().to_owned();
        }
    }
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            m.headers.entry(k.trim().to_owned()).or_insert_with(|| v.trim().to_owned());
        }
    }
}

async fn fill(stream: &Net, buf: &mut Vec<u8>, pos: &mut usize) -> Result<()> {
    if *pos > 0 && *pos == buf.len() {
        buf.clear();
        *pos = 0;
    } else if *pos > 64 * 1024 {
        buf.drain(..*pos);
        *pos = 0;
    }
    buf.reserve(32 * 1024);
    let b = std::mem::take(buf);
    let (r, b) = stream.read(b).await;
    *buf = b;
    match r.map_err(io)? {
        0 => Err(unavailable("nats: the server closed the connection")),
        _ => Ok(()),
    }
}

async fn read_line(stream: &Net, buf: &mut Vec<u8>, pos: &mut usize) -> Result<String> {
    loop {
        if let Some(i) = buf[*pos..].windows(2).position(|w| w == b"\r\n") {
            let line = String::from_utf8_lossy(&buf[*pos..*pos + i]).into_owned();
            *pos += i + 2;
            return Ok(line);
        }
        if buf.len() - *pos > 1024 * 1024 {
            return Err(unavailable("nats: protocol line too long"));
        }
        fill(stream, buf, pos).await?;
    }
}

/// A small JSON object builder for protocol messages.
pub(crate) struct JsonObj(String);

pub(crate) fn json_obj(raw: &[(&str, &str)]) -> JsonObj {
    let mut o = JsonObj(String::from("{"));
    for (k, v) in raw {
        o.raw(k, v);
    }
    o
}

impl JsonObj {
    pub(crate) fn raw(&mut self, k: &str, v: &str) -> &mut Self {
        if self.0.len() > 1 {
            self.0.push(',');
        }
        self.0.push_str(&kinetio_http::json::to_string(k));
        self.0.push(':');
        self.0.push_str(v);
        self
    }
    pub(crate) fn str(&mut self, k: &str, v: &str) -> &mut Self {
        let v = kinetio_http::json::to_string(v);
        self.raw(k, &v)
    }
    pub(crate) fn finish(&mut self) -> String {
        let mut s = std::mem::take(&mut self.0);
        s.push('}');
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_and_frames() {
        let o = Options::parse("nats://bob:s%40c@localhost:4223").unwrap();
        assert_eq!(o.addr, ("localhost".into(), 4223));
        assert_eq!(o.user, Some(("bob".into(), "s@c".into())));
        assert_eq!(Options::parse("nats://tok@h").unwrap().token.as_deref(), Some("tok"));
        assert!(!format!("{o:?}").contains("s@c"));
        assert_eq!(frame("a.b", "", &BTreeMap::new(), b"hi"), b"PUB a.b 2\r\nhi\r\n");
        let h = [("K".to_owned(), "v\r\nX: y".to_owned())].into();
        assert_eq!(frame("a", "r", &h, b"x"), b"HPUB a r 22 23\r\nNATS/1.0\r\nK: vX: y\r\n\r\nx\r\n");
        let mut m = Msg::default();
        parse_headers(b"NATS/1.0 404 No Messages\r\nA: 1\r\n\r\n", &mut m);
        assert_eq!((m.status, m.description.as_str(), m.headers.get("A").map(String::as_str)), (404, "No Messages", Some("1")));
    }
}
