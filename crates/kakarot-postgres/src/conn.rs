use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::time::Instant;

use kakarot::encoding::{base64_decode, base64_encode, hex, hmac_sha256, random_bytes, sha256};
use kakarot::net::{Conn as Net, TlsConfig};
use kinetio::sync::Semaphore;

use crate::config::Config;
use crate::error::{Kind, PgError, Result};
use crate::md5;
use crate::row::{Column, Row};
use crate::types::ToSql;

/// The transport and its buffers; taken out of the connection for the
/// length of an exchange, so an exchange cut short leaves none behind.
struct Wire {
    stream: Net,
    rbuf: Vec<u8>,
    pos: usize,
    out: Vec<u8>,
}

struct Frame {
    tag: u8,
    body: Vec<u8>,
}

impl Wire {
    async fn flush(&mut self) -> Result<()> {
        let out = std::mem::take(&mut self.out);
        let (r, mut out) = self.stream.write_all(out).await;
        r?;
        out.clear();
        self.out = out;
        Ok(())
    }

    async fn fill(&mut self) -> Result<()> {
        if self.pos > 0 && self.pos == self.rbuf.len() {
            self.rbuf.clear();
            self.pos = 0;
        } else if self.pos > 64 * 1024 {
            self.rbuf.drain(..self.pos);
            self.pos = 0;
        }
        self.rbuf.reserve(16 * 1024);
        let buf = std::mem::take(&mut self.rbuf);
        let (r, buf) = self.stream.read(buf).await;
        self.rbuf = buf;
        match r? {
            0 => Err(PgError::new(Kind::Io, "the server closed the connection")),
            _ => Ok(()),
        }
    }

    async fn frame(&mut self) -> Result<Frame> {
        loop {
            let avail = &self.rbuf[self.pos..];
            if avail.len() >= 5 {
                let len = u32::from_be_bytes([avail[1], avail[2], avail[3], avail[4]]) as usize;
                if len < 4 {
                    return Err(PgError::new(Kind::Protocol, "bad message length"));
                }
                if avail.len() > len {
                    let tag = avail[0];
                    let body = avail[5..=len].to_vec();
                    self.pos += len + 1;
                    return Ok(Frame { tag, body });
                }
            }
            self.fill().await?;
        }
    }

    fn msg(&mut self, tag: u8, body: impl FnOnce(&mut Vec<u8>)) {
        self.out.push(tag);
        let at = self.out.len();
        self.out.extend_from_slice(&[0; 4]);
        body(&mut self.out);
        let len = u32::try_from(self.out.len() - at).unwrap_or(u32::MAX);
        self.out[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }
}

fn cstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

/// Reads a message body.
struct Body<'a>(&'a [u8]);

impl<'a> Body<'a> {
    fn u8(&mut self) -> Result<u8> {
        let (&b, rest) = self.0.split_first().ok_or_else(short)?;
        self.0 = rest;
        Ok(b)
    }
    fn i16(&mut self) -> Result<i16> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }
    fn i32(&mut self) -> Result<i32> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.0.len() < n {
            return Err(short());
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn cstr(&mut self) -> Result<&'a str> {
        let end = self.0.iter().position(|b| *b == 0).ok_or_else(short)?;
        let s = std::str::from_utf8(&self.0[..end]).map_err(|_| PgError::new(Kind::Protocol, "string is not UTF-8"))?;
        self.0 = &self.0[end + 1..];
        Ok(s)
    }
}

fn short() -> PgError {
    PgError::new(Kind::Protocol, "message too short")
}

fn db_error(body: &[u8]) -> PgError {
    let mut e = PgError::new(Kind::Db, "");
    let mut b = Body(body);
    while let Ok(field) = b.u8() {
        if field == 0 {
            break;
        }
        let Ok(v) = b.cstr() else { break };
        match field {
            b'C' => e.code = v.to_owned(),
            b'M' => e.message = v.to_owned(),
            b'D' => e.detail = v.to_owned(),
            b'n' => e.constraint = v.to_owned(),
            _ => {}
        }
    }
    e
}

/// The outcome of one statement.
#[derive(Clone, Debug, Default)]
pub struct Outcome {
    /// The rows it returned.
    pub rows: Vec<Row>,
    /// The command tag, such as `"INSERT 0 1"`.
    pub tag: String,
}

impl Outcome {
    /// Rows affected, from the command tag.
    #[must_use]
    pub fn affected(&self) -> u64 {
        self.tag.rsplit(' ').next().and_then(|n| n.parse().ok()).unwrap_or(0)
    }
}

/// One connection. Calls queue for it one at a time; a call cut short
/// (cancelled, timed out) breaks it, and a [`Pool`](crate::Pool) then
/// drops it.
pub struct Conn {
    wire: RefCell<Option<Wire>>,
    lock: Semaphore,
    status: Cell<u8>,
    created: Instant,
    pid: i32,
}

impl fmt::Debug for Conn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Conn").field("pid", &self.pid).field("broken", &self.is_broken()).field("tx", &(self.status.get() as char)).finish()
    }
}

/// Ask for TLS as `sslmode` says, before the startup message.
async fn secure(net: Net, cfg: &Config) -> Result<Net> {
    use crate::config::SslMode;
    let wanted = match cfg.ssl_mode {
        SslMode::Disable | SslMode::Allow => false,
        SslMode::Prefer => cfg!(feature = "tls"),
        _ => true,
    };
    if !wanted {
        return Ok(net);
    }
    let tls = tls_config(cfg)?;
    // SSLRequest: length 8, code 80877103.
    let (r, _) = net.write_all(vec![0, 0, 0, 8, 4, 210, 22, 47]).await;
    r?;
    let (r, answer) = net.read(Vec::with_capacity(1)).await;
    r?;
    match answer.first() {
        Some(b'S') if answer.len() == 1 => Ok(net.start_tls(&tls, &cfg.host).await?),
        Some(b'N') if !cfg.ssl_mode.required() => Ok(net),
        Some(b'N') => Err(PgError::new(Kind::Io, "the server does not offer TLS, and sslmode requires it")),
        _ => Err(PgError::new(Kind::Protocol, "unexpected answer to SSLRequest")),
    }
}

fn tls_config(cfg: &Config) -> Result<TlsConfig> {
    use crate::config::SslMode;
    let tls = match (&cfg.ssl_root_cert, cfg.ssl_mode) {
        (Some(path), _) => {
            let pem = std::fs::read_to_string(path).map_err(|e| PgError::new(Kind::Config, format!("sslrootcert {path}: {e}")))?;
            TlsConfig::with_roots_pem(&pem)
        }
        (None, SslMode::VerifyCa | SslMode::VerifyFull) => TlsConfig::system(),
        (None, _) => TlsConfig::unverified(),
    };
    tls.map_err(|e| PgError::new(Kind::Config, format!("TLS: {e}")))
}

impl Conn {
    /// Connect and authenticate.
    ///
    /// # Errors
    /// The network's, the server's, or an unsupported authentication method.
    pub async fn connect(cfg: &Config) -> Result<Conn> {
        let open = async {
            let stream = secure(Net::connect(&cfg.host, cfg.port).await?, cfg).await?;
            let mut w = Wire { stream, rbuf: Vec::with_capacity(16 * 1024), pos: 0, out: Vec::with_capacity(4096) };
            let pid = startup(&mut w, cfg).await?;
            Ok::<_, PgError>((w, pid))
        };
        let (w, pid) = match kinetio::time::timeout(cfg.connect_timeout, open).await {
            Ok(r) => r?,
            Err(_) => return Err(PgError::new(Kind::Io, format!("connecting to {}:{} timed out", cfg.host, cfg.port))),
        };
        Ok(Conn { wire: RefCell::new(Some(w)), lock: Semaphore::new(1), status: Cell::new(b'I'), created: Instant::now(), pid })
    }

    /// Whether an exchange was cut short or the network failed.
    #[must_use]
    pub fn is_broken(&self) -> bool {
        self.wire.borrow().is_none() && self.lock.available_permits() > 0
    }

    /// The transaction status from the last exchange: `b'I'` idle, `b'T'`
    /// in a transaction, `b'E'` in a failed transaction.
    #[must_use]
    pub fn tx_status(&self) -> u8 {
        self.status.get()
    }

    /// When the connection was made.
    #[must_use]
    pub fn created(&self) -> Instant {
        self.created
    }

    /// The server process id.
    #[must_use]
    pub fn pid(&self) -> i32 {
        self.pid
    }

    async fn lease(&self) -> Result<(kinetio::sync::SemaphorePermit, Wire)> {
        let permit = self.lock.acquire().await.map_err(|_| PgError::new(Kind::Io, "connection closed"))?;
        let wire = self.wire.borrow_mut().take().ok_or_else(|| PgError::new(Kind::Io, "the connection is broken"))?;
        Ok((permit, wire))
    }

    /// Put the wire back unless the exchange failed at the transport.
    fn settle<T>(&self, w: Wire, r: Result<T>) -> Result<T> {
        if !matches!(&r, Err(e) if matches!(e.kind, Kind::Io | Kind::Protocol)) {
            *self.wire.borrow_mut() = Some(w);
        }
        r
    }

    /// Run `sql` with `params` (`$1`, `$2`, ...) and return its rows and
    /// command tag. One statement only.
    ///
    /// # Errors
    /// The server's error, or the network's.
    pub async fn run(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Outcome> {
        let (_permit, mut wire) = self.lease().await?;
        let w = &mut wire;
        let n = i16::try_from(params.len()).map_err(|_| PgError::new(Kind::Protocol, "too many parameters"))?;
        w.msg(b'P', |o| {
            cstr(o, "");
            cstr(o, sql);
            o.extend_from_slice(&0i16.to_be_bytes());
        });
        w.msg(b'B', |o| {
            cstr(o, "");
            cstr(o, "");
            o.extend_from_slice(&0i16.to_be_bytes());
            o.extend_from_slice(&n.to_be_bytes());
            for p in params {
                match p.to_sql() {
                    None => o.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        o.extend_from_slice(&i32::try_from(v.len()).unwrap_or(i32::MAX).to_be_bytes());
                        o.extend_from_slice(&v);
                    }
                }
            }
            o.extend_from_slice(&0i16.to_be_bytes());
        });
        w.msg(b'D', |o| {
            o.push(b'P');
            cstr(o, "");
        });
        w.msg(b'E', |o| {
            cstr(o, "");
            o.extend_from_slice(&0i32.to_be_bytes());
        });
        w.msg(b'S', |_| {});
        w.flush().await?;
        let result = self.collect(w).await;
        self.settle(wire, result)
    }

    /// Run one or more statements with no parameters (migrations, `SET`).
    ///
    /// # Errors
    /// The server's first error, or the network's.
    pub async fn batch(&self, sql: &str) -> Result<()> {
        let (_permit, mut wire) = self.lease().await?;
        let w = &mut wire;
        w.msg(b'Q', |o| cstr(o, sql));
        w.flush().await?;
        let result = self.collect(w).await.map(|_| ());
        self.settle(wire, result)
    }

    /// Read until ReadyForQuery, keeping the first error.
    async fn collect(&self, w: &mut Wire) -> Result<Outcome> {
        let mut out = Outcome::default();
        let mut columns: Rc<[Column]> = Rc::from(Vec::new());
        let mut err: Option<PgError> = None;
        loop {
            let f = w.frame().await?;
            match f.tag {
                b'T' => {
                    let mut b = Body(&f.body);
                    let n = b.i16()?;
                    let mut cols = Vec::with_capacity(usize::try_from(n).unwrap_or(0));
                    for _ in 0..n {
                        let name = b.cstr()?.to_owned();
                        b.take(6)?;
                        let oid = b.i32()?;
                        b.take(8)?;
                        cols.push(Column { name, oid: u32::try_from(oid).unwrap_or(0) });
                    }
                    columns = cols.into();
                }
                b'D' => {
                    let mut b = Body(&f.body);
                    let n = b.i16()?;
                    let mut ranges = Vec::with_capacity(usize::try_from(n).unwrap_or(0));
                    let mut data = Vec::new();
                    for _ in 0..n {
                        let len = b.i32()?;
                        if len < 0 {
                            ranges.push(None);
                        } else {
                            let v = b.take(usize::try_from(len).unwrap_or(0))?;
                            ranges.push(Some((data.len(), data.len() + v.len())));
                            data.extend_from_slice(v);
                        }
                    }
                    out.rows.push(Row::new(columns.clone(), data, ranges));
                }
                b'C' => out.tag = Body(&f.body).cstr()?.to_owned(),
                b'E' => {
                    err.get_or_insert(db_error(&f.body));
                }
                b'Z' => {
                    self.status.set(f.body.first().copied().unwrap_or(b'I'));
                    return match err {
                        Some(e) => Err(e),
                        None => Ok(out),
                    };
                }
                // ParseComplete, BindComplete, NoData, EmptyQuery, notices,
                // parameter status, notifications.
                _ => {}
            }
        }
    }

    /// Tell the server goodbye.
    pub async fn close(self) {
        let wire = self.wire.borrow_mut().take();
        if let Some(mut w) = wire {
            w.msg(b'X', |_| {});
            let _ = w.flush().await;
        }
    }
}

async fn startup(w: &mut Wire, cfg: &Config) -> Result<i32> {
    w.out.extend_from_slice(&[0; 4]);
    w.out.extend_from_slice(&196_608i32.to_be_bytes());
    for (k, v) in [
        ("user", cfg.user.as_str()),
        ("database", cfg.database.as_str()),
        ("application_name", cfg.application_name.as_str()),
        ("client_encoding", "UTF8"),
        ("TimeZone", "UTC"),
        ("DateStyle", "ISO, YMD"),
    ] {
        cstr(&mut w.out, k);
        cstr(&mut w.out, v);
    }
    w.out.push(0);
    let len = u32::try_from(w.out.len()).unwrap_or(u32::MAX);
    w.out[..4].copy_from_slice(&len.to_be_bytes());
    w.flush().await?;

    let mut scram: Option<Scram> = None;
    let mut pid = 0;
    loop {
        let f = w.frame().await?;
        match f.tag {
            b'R' => {
                let mut b = Body(&f.body);
                match b.i32()? {
                    0 => {}
                    3 => {
                        need_password(cfg)?;
                        w.msg(b'p', |o| cstr(o, &cfg.password));
                        w.flush().await?;
                    }
                    5 => {
                        need_password(cfg)?;
                        let salt = b.take(4)?;
                        let inner = hex(&md5::digest(format!("{}{}", cfg.password, cfg.user).as_bytes()));
                        let mut salted = inner.into_bytes();
                        salted.extend_from_slice(salt);
                        let hashed = format!("md5{}", hex(&md5::digest(&salted)));
                        w.msg(b'p', |o| cstr(o, &hashed));
                        w.flush().await?;
                    }
                    10 => {
                        need_password(cfg)?;
                        let mut mechs = Vec::new();
                        while let Ok(m) = b.cstr() {
                            if m.is_empty() {
                                break;
                            }
                            mechs.push(m.to_owned());
                        }
                        if !mechs.iter().any(|m| m == "SCRAM-SHA-256") {
                            return Err(PgError::new(Kind::Auth, format!("unsupported SASL mechanisms {mechs:?}")));
                        }
                        let s = Scram::new();
                        let first = s.client_first();
                        w.msg(b'p', |o| {
                            cstr(o, "SCRAM-SHA-256");
                            o.extend_from_slice(&i32::try_from(first.len()).unwrap_or(0).to_be_bytes());
                            o.extend_from_slice(first.as_bytes());
                        });
                        w.flush().await?;
                        scram = Some(s);
                    }
                    11 => {
                        let s = scram.as_mut().ok_or_else(|| PgError::new(Kind::Protocol, "SASL continue without a start"))?;
                        let reply = s.client_final(&cfg.password, b.0)?;
                        w.msg(b'p', |o| o.extend_from_slice(reply.as_bytes()));
                        w.flush().await?;
                    }
                    12 => {
                        let s = scram.as_ref().ok_or_else(|| PgError::new(Kind::Protocol, "SASL final without a start"))?;
                        s.verify(b.0)?;
                    }
                    other => return Err(PgError::new(Kind::Auth, format!("unsupported authentication method {other}"))),
                }
            }
            b'K' => pid = Body(&f.body).i32()?,
            b'E' => {
                let mut e = db_error(&f.body);
                if e.code.starts_with("28") {
                    e.kind = Kind::Auth;
                }
                return Err(e);
            }
            b'Z' => return Ok(pid),
            _ => {}
        }
    }
}

fn need_password(cfg: &Config) -> Result<()> {
    if cfg.password.is_empty() {
        return Err(PgError::new(Kind::Auth, "the server asks for a password and none was given"));
    }
    Ok(())
}

struct Scram {
    nonce: String,
    first_bare: String,
    auth_message: String,
    server_key: [u8; 32],
}

fn pbkdf2(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut s = salt.to_vec();
    s.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256(password, &s);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for (o, x) in out.iter_mut().zip(u.iter()) {
            *o ^= x;
        }
    }
    out
}

impl Scram {
    fn new() -> Scram {
        let nonce = base64_encode(&random_bytes(18));
        Scram { first_bare: format!("n=,r={nonce}"), nonce, auth_message: String::new(), server_key: [0; 32] }
    }

    fn client_first(&self) -> String {
        format!("n,,{}", self.first_bare)
    }

    fn client_final(&mut self, password: &str, server_first: &[u8]) -> Result<String> {
        let bad = || PgError::new(Kind::Auth, "malformed SCRAM server message");
        let sf = std::str::from_utf8(server_first).map_err(|_| bad())?;
        let (mut r, mut s, mut i) = ("", "", 0u32);
        for part in sf.split(',') {
            match part.split_at_checked(2) {
                Some(("r=", v)) => r = v,
                Some(("s=", v)) => s = v,
                Some(("i=", v)) => i = v.parse().map_err(|_| bad())?,
                _ => {}
            }
        }
        if !r.starts_with(&self.nonce) || s.is_empty() || i == 0 {
            return Err(bad());
        }
        let salt = base64_decode(s).ok_or_else(bad)?;
        let salted = pbkdf2(password.as_bytes(), &salt, i);
        let client_key = hmac_sha256(&salted, b"Client Key");
        let stored = sha256(&client_key);
        let without_proof = format!("c=biws,r={r}");
        self.auth_message = format!("{},{sf},{without_proof}", self.first_bare);
        let sig = hmac_sha256(&stored, self.auth_message.as_bytes());
        let proof: Vec<u8> = client_key.iter().zip(sig.iter()).map(|(a, b)| a ^ b).collect();
        self.server_key = hmac_sha256(&salted, b"Server Key");
        Ok(format!("{without_proof},p={}", base64_encode(&proof)))
    }

    fn verify(&self, server_final: &[u8]) -> Result<()> {
        let sf = std::str::from_utf8(server_final).unwrap_or("");
        let expected = base64_encode(&hmac_sha256(&self.server_key, self.auth_message.as_bytes()));
        match sf.strip_prefix("v=") {
            Some(v) if v.trim_end_matches(char::from(0)) == expected => Ok(()),
            _ => Err(PgError::new(Kind::Auth, "the server's SCRAM signature does not match")),
        }
    }
}
