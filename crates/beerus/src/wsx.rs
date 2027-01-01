//! WebSocket transport: a [`BidiStream`] served over a WebSocket, one
//! JSON message per text frame, on an [`httpx::Router`](crate::httpx::Router).
//!
//! ```ignore
//! wsx::handle(&r, "GET /chat", eps.chat, wsx::Options::default());
//! ```
//!
//! The stream's error closes the socket with a status that matches its
//! code; returning `Ok` closes it normally.

use std::pin::pin;

use kinetio::future::{select, Either};
use kinetio_http::json::{self, FromJson, ToJson};
use kinetio_http::stream::{BodyReader, ResponseWriter};
use kinetio_http::ws::{self, close, Message, WebSocket};
use kinetio_http::{Request, Response, StatusCode};

use crate::ctx::Ctx;
use crate::endpoint::{Middleware, Op};
use crate::error::{Code, Error, Result};
use crate::httpx::Router;
use crate::pipe::Pipe;
use crate::stream::{wrap_bidi_stream, BidiStream, Messages, Sink, Yielder};

/// How many messages wait in each direction before the other side is
/// held back.
const BUFFER: usize = 16;

/// Options for [`handle`].
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// The operation name middleware sees; default the pattern.
    pub name: Option<String>,
    /// Cross-origin hosts allowed to connect, such as `"app.example.com"`
    /// or `"*.example.com"`; same-origin only by default.
    pub origin_patterns: Vec<String>,
    /// Endpoint middleware for this route, inside the group's.
    pub middleware: Vec<Middleware>,
}

/// The close status for an error's code.
#[must_use]
pub fn status_for(code: Code) -> u16 {
    match code {
        Code::INVALID => close::INVALID_DATA,
        Code::UNAUTHORIZED | Code::FORBIDDEN => 1008,
        Code::UNAVAILABLE => 1013,
        _ => close::INTERNAL_ERROR,
    }
}

fn host_of(origin: &str) -> &str {
    let rest = origin.split_once("://").map_or(origin, |(_, r)| r);
    rest.split('/').next().unwrap_or(rest)
}

fn matches(pattern: &str, host: &str) -> bool {
    match pattern.strip_prefix("*.") {
        Some(suffix) => host.len() > suffix.len() + 1 && host.ends_with(suffix) && host.as_bytes()[host.len() - suffix.len() - 1] == b'.',
        None => pattern.eq_ignore_ascii_case(host),
    }
}

/// Whether a request's `Origin` may open a socket: no origin (not a
/// browser), the same host, or a host matching a pattern.
#[must_use]
pub fn origin_allowed(req: &Request<'_>, patterns: &[String]) -> bool {
    let Some(origin) = req.header("origin") else { return true };
    let host = host_of(origin);
    if req.header("host").is_some_and(|h| h.eq_ignore_ascii_case(host)) {
        return true;
    }
    patterns.iter().any(|p| matches(p, host))
}

fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Bind a bidirectional stream to `pattern` as a WebSocket.
pub fn handle<In, Out>(r: &Router, pattern: &str, s: BidiStream<In, Out>, o: Options)
where
    In: FromJson + 'static,
    Out: ToJson + 'static,
{
    let name = o.name.clone().unwrap_or_else(|| pattern.to_owned());
    let op = Op::new(r.service(), &name).on("websocket");
    let mut mws = r.endpoint_middleware();
    mws.extend(o.middleware.iter().cloned());
    let s = wrap_bidi_stream(op, s, &mws);
    let patterns = o.origin_patterns;
    r.handle_stream(pattern, async move |ctx: Ctx, req: &Request<'_>, body: BodyReader, w: ResponseWriter| {
        if !origin_allowed(req, &patterns) {
            let resp = Response::text("origin not allowed").status(StatusCode::FORBIDDEN);
            let (status, headers, body) = resp.into_parts();
            let mut w = w;
            w.send_head(status, headers);
            if w.write(body.as_bytes()).await.is_ok() {
                w.finish(None);
            }
            return;
        }
        let Some(socket) = ws::accept(req, body, w) else { return };
        drive(ctx, socket, &s).await;
    });
}

async fn drive<In, Out>(ctx: Ctx, mut socket: WebSocket, s: &BidiStream<In, Out>)
where
    In: FromJson + 'static,
    Out: ToJson + 'static,
{
    let (ctx, cancel) = ctx.with_cancel();
    let inbound: Pipe<Result<In>> = Pipe::new(BUFFER);
    let outbound: Pipe<String> = Pipe::new(BUFFER);
    let input = {
        let inbound = inbound.clone();
        Messages::generate(async move |y: Yielder<In>| {
            while let Some(m) = inbound.pop().await {
                y.send(m?).await;
            }
            Ok(())
        })
    };
    let sink = {
        let outbound = outbound.clone();
        Sink::new(async move |m: Out| {
            outbound.push(json::to_string(&m)).await.map_err(|_| Error::new(Code::CANCELED, "websocket closed"))
        })
    };
    let mut run = pin!(s.call(ctx, input, sink));
    let mut reading = true;
    let mut connected = true;
    let result = loop {
        let io = async {
            if !connected {
                std::future::pending::<()>().await;
            }
            let out = pin!(outbound.pop());
            let read = pin!(async {
                if !reading {
                    std::future::pending::<()>().await;
                }
                inbound.room().await;
                socket.recv().await
            });
            select(out, read).await
        };
        let ev = select(run.as_mut(), pin!(io)).await;
        match ev {
            Either::Left(result) => break result,
            Either::Right(Either::Left(Some(text))) => {
                if socket.send_text(&text).await.is_err() {
                    connected = false;
                    outbound.close();
                    inbound.close();
                    cancel.cancel();
                }
            }
            Either::Right(Either::Left(None)) => {}
            Either::Right(Either::Right(read)) => match read {
                Ok(Some(Message::Text(text))) => {
                    let m = json::from_str(&text).map_err(|e| Error::new(Code::INVALID, "reading message").with_cause(e));
                    let _ = inbound.try_push(m);
                }
                Ok(Some(Message::Binary(_))) => {
                    let _ = inbound.try_push(Err(Error::new(Code::INVALID, "reading message: binary frames are not JSON")));
                }
                Ok(None) => {
                    reading = false;
                    inbound.close();
                }
                Err(_) => {
                    reading = false;
                    connected = false;
                    inbound.close();
                    outbound.close();
                    cancel.cancel();
                }
            },
        }
    };
    outbound.close();
    if !connected {
        return;
    }
    while let Some(text) = outbound.try_pop() {
        if socket.send_text(&text).await.is_err() {
            return;
        }
    }
    match result {
        Ok(()) => socket.close(close::NORMAL, "").await,
        Err(e) => {
            let reason = format!("{}: {}", e.code, e.message);
            socket.close(status_for(e.code), truncate(&reason, 120)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins() {
        assert!(matches("*.example.com", "app.example.com"));
        assert!(!matches("*.example.com", "example.com"));
        assert!(!matches("*.example.com", "evilexample.com"));
        assert_eq!(host_of("https://a.b:8080/x"), "a.b:8080");
        assert_eq!(truncate("héllo", 2), "h");
    }
}

#[cfg(test)]
mod e2e {
    use std::time::Duration;

    use kinetio::net::TcpStream;

    use super::*;
    use crate::testkit::TestServer;

    async fn read_some(s: &TcpStream, into: &mut Vec<u8>) {
        let (r, buf) = s.read(Vec::with_capacity(4096)).await;
        r.unwrap();
        into.extend_from_slice(&buf);
    }

    fn frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
        // Masked with a zero key, which leaves the payload as is.
        let mut f = vec![0x80 | opcode, 0x80 | payload.len() as u8, 0, 0, 0, 0];
        f.extend_from_slice(payload);
        f
    }

    /// Read server frames (unmasked, short) until a close frame.
    fn frames(buf: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        let mut i = 0;
        while i + 2 <= buf.len() {
            let (op, len) = (buf[i] & 0x0f, (buf[i + 1] & 0x7f) as usize);
            if i + 2 + len > buf.len() {
                break;
            }
            out.push((op, buf[i + 2..i + 2 + len].to_vec()));
            i += 2 + len;
        }
        out
    }

    #[test]
    fn echo_doubles_and_closes_with_error_status() {
        kinetio::block_on(async {
            let r = Router::new();
            handle(
                &r,
                "GET /double",
                BidiStream::new(async |_ctx: Ctx, mut input: Messages<i64>, out: Sink<i64>| {
                    while let Some(n) = input.next().await {
                        let n = n?;
                        if n < 0 {
                            return Err(Error::new(Code::INVALID, "negative"));
                        }
                        out.send(n * 2).await?;
                    }
                    Ok(())
                }),
                Options::default(),
            );
            let srv = TestServer::start(r).await;
            let addr = srv.url().trim_start_matches("http://").to_owned();
            let s = TcpStream::connect(addr.as_str()).await.unwrap();
            let hello = format!("GET /double HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n");
            s.write_all(hello.into_bytes()).await.0.unwrap();
            let mut buf = Vec::new();
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                read_some(&s, &mut buf).await;
            }
            let head = String::from_utf8_lossy(&buf).to_string();
            assert!(head.starts_with("HTTP/1.1 101"), "{head}");
            assert!(head.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), "{head}");
            let end = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            buf.drain(..end);

            s.write_all(frame(1, b"21")).await.0.unwrap();
            s.write_all(frame(1, b"-1")).await.0.unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while !frames(&buf).iter().any(|(op, _)| *op == 8) {
                assert!(std::time::Instant::now() < deadline, "no close frame: {buf:?}");
                read_some(&s, &mut buf).await;
            }
            let got = frames(&buf);
            assert_eq!(got[0], (1, b"42".to_vec()));
            let (op, close) = &got[1];
            assert_eq!(*op, 8);
            assert_eq!(u16::from_be_bytes([close[0], close[1]]), close::INVALID_DATA);
            assert_eq!(&close[2..], b"invalid: negative");
            s.write_all(frame(8, &close[..2])).await.0.unwrap();
            srv.stop().await;
        });
    }
}
