use std::rc::Rc;

use kinetio_http::json::{self, FromJson, ToJson};
use kinetio_http::sse::{Event, Sse};
use kinetio_http::stream::{BodyReader, ResponseWriter};
use kinetio_http::{HeaderList, Request, StatusCode};

use super::layer::send;
use super::{json_response, ErrorBody, FromHttp, HttpInput, Kind, Opts, Router, MAX_BODY_BYTES};
use crate::ctx::Ctx;
use crate::error::{Code, Error, Result};
use crate::schema::Schema;
use crate::stream::{wrap_client_stream, wrap_server_stream, ClientStream, Messages, ServerStream, Yielder};

/// Read the whole body of a streamed exchange, up to `limit` bytes.
pub(crate) async fn read_all(body: &mut BodyReader, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let mut piece = Vec::new();
        match body.read(&mut piece).await {
            Ok(0) => return Ok(out),
            Ok(_) => out.extend_from_slice(&piece),
            Err(_) => return Err(Error::new(Code::INVALID, "request body was cut short")),
        }
        if out.len() > limit {
            return Err(Error::new(Code::INVALID, "request body too large"));
        }
    }
}

/// Write an error in-band, after a stream has started: an SSE `error`
/// event, or an NDJSON line `{"error":{...}}`.
pub fn write_stream_error(e: &Error, sse: bool, out: &mut Vec<u8>) {
    let body = json::to_string(&ErrorBody::of(e));
    if sse {
        Event::data(&body).event("error").encode(out);
    } else {
        out.extend_from_slice(body.as_bytes());
        out.push(b'\n');
    }
}

enum Writer {
    Sse(Sse),
    Ndjson(ResponseWriter),
}

impl Writer {
    fn start(mut w: ResponseWriter, sse: bool) -> Writer {
        if sse {
            return Writer::Sse(Sse::start(w));
        }
        let mut headers = HeaderList::new();
        let _ = headers.insert("content-type", "application/x-ndjson");
        w.send_head(StatusCode::OK, headers);
        Writer::Ndjson(w)
    }

    async fn message(&mut self, text: &str) -> bool {
        match self {
            Writer::Sse(s) => s.send(&Event::data(text)).await.is_ok(),
            Writer::Ndjson(w) => {
                let mut line = Vec::with_capacity(text.len() + 1);
                line.extend_from_slice(text.as_bytes());
                line.push(b'\n');
                w.write_vec(&mut line).await.is_ok()
            }
        }
    }

    async fn error(&mut self, e: &Error) {
        match self {
            Writer::Sse(s) => {
                let body = json::to_string(&ErrorBody::of(e));
                let _ = s.send(&Event::data(&body).event("error")).await;
            }
            Writer::Ndjson(w) => {
                let mut out = Vec::new();
                write_stream_error(e, false, &mut out);
                let _ = w.write_vec(&mut out).await;
            }
        }
    }
}

/// Read a request body of newline-delimited JSON as messages, decoded as
/// the reader asks for them. Blank lines are skipped; a line longer than
/// [`MAX_BODY_BYTES`] or malformed ends the sequence with
/// [`Code::INVALID`].
pub fn ndjson<Msg: FromJson + 'static>(mut body: BodyReader) -> Messages<Msg> {
    Messages::generate(async move |y: Yielder<Msg>| {
        let (mut buf, mut line_no, mut done) = (Vec::new(), 0usize, false);
        loop {
            while let Some(nl) = buf.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = buf.drain(..=nl).collect();
                line_no += 1;
                emit(&y, &line[..line.len() - 1], line_no).await?;
            }
            if done {
                if !buf.is_empty() {
                    line_no += 1;
                    emit(&y, &std::mem::take(&mut buf), line_no).await?;
                }
                return Ok(());
            }
            if buf.len() > MAX_BODY_BYTES {
                return Err(Error::new(Code::INVALID, format!("line {}: too long", line_no + 1)));
            }
            let mut piece = Vec::new();
            match body.read(&mut piece).await {
                Ok(0) => done = true,
                Ok(_) => buf.extend_from_slice(&piece),
                Err(_) => return Err(Error::new(Code::INVALID, "reading body: cut short")),
            }
        }
    })
}

async fn emit<Msg: FromJson + 'static>(y: &Yielder<Msg>, line: &[u8], n: usize) -> Result<()> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    let m = json::from_slice(line).map_err(|e| Error::new(Code::INVALID, format!("line {n}: malformed JSON")).with_cause(e))?;
    y.send(m).await;
    Ok(())
}

impl Router {
    /// Bind a server stream. The format follows `Accept`:
    /// `text/event-stream` gets Server-Sent Events, anything else NDJSON.
    /// An error before the first message is a normal error response; a
    /// later one is sent in-band (see [`write_stream_error`]).
    pub fn stream<Req, Msg>(&self, pattern: &str, s: ServerStream<Req, Msg>)
    where
        Req: FromHttp + Clone + 'static,
        Msg: ToJson + Schema + 'static,
    {
        self.stream_with(pattern, s, Opts::new());
    }

    /// [`Router::stream`] with options.
    pub fn stream_with<Req, Msg>(&self, pattern: &str, s: ServerStream<Req, Msg>, opts: Opts)
    where
        Req: FromHttp + Clone + 'static,
        Msg: ToJson + Schema + 'static,
    {
        let op = self.op(pattern, &opts, "http");
        let s = wrap_server_stream(op, s, &self.middleware_for(&opts));
        let on_err = opts.errors.clone().unwrap_or_else(|| self.on_err.clone());
        let mut doc = self.doc(pattern, opts.name.as_ref(), 200, Kind::Stream);
        doc.req = Some(Req::describe);
        doc.resp = Some(Msg::schema);
        let target = super::streamed(move |ctx: Ctx, req: &Request<'_>, mut body: BodyReader, w: ResponseWriter| {
            let (s, on_err) = (s.clone(), on_err.clone());
            Box::pin(async move {
                let input = match read_all(&mut body, MAX_BODY_BYTES).await {
                    Ok(bytes) => Req::from_http(&HttpInput::with_body(req, &bytes)),
                    Err(e) => Err(e),
                };
                let input = match input {
                    Ok(input) => input,
                    Err(e) => return send(w, on_err(&ctx, &e)).await,
                };
                let sse = req.header("accept").is_some_and(|a| a.contains("text/event-stream"));
                let mut messages = s.call(ctx.clone(), input);
                let first = messages.next().await;
                let first = match first {
                    Some(Err(e)) => return send(w, on_err(&ctx, &e)).await,
                    other => other,
                };
                let mut out = Writer::start(w, sse);
                let mut next = first;
                while let Some(m) = next {
                    match m {
                        Ok(m) => {
                            if !out.message(&json::to_string(&m)).await {
                                return; // the client went away
                            }
                        }
                        Err(e) => return out.error(&e).await,
                    }
                    next = messages.next().await;
                }
                if let Writer::Ndjson(w) = out {
                    w.finish(None);
                }
            })
        });
        self.add(pattern, opts.name, target, Some(doc));
    }

    /// Bind a client stream: the request body is NDJSON, one `Msg` per
    /// line, decoded as the endpoint reads it.
    pub fn upload<Msg, Resp>(&self, pattern: &str, s: ClientStream<Msg, Resp>)
    where
        Msg: FromJson + Schema + 'static,
        Resp: ToJson + Schema + 'static,
    {
        self.upload_with(pattern, s, Opts::new());
    }

    /// [`Router::upload`] with options.
    pub fn upload_with<Msg, Resp>(&self, pattern: &str, s: ClientStream<Msg, Resp>, opts: Opts)
    where
        Msg: FromJson + Schema + 'static,
        Resp: ToJson + Schema + 'static,
    {
        let status = Router::status_for(pattern, &opts);
        let op = self.op(pattern, &opts, "http");
        let s = wrap_client_stream(op, s, &self.middleware_for(&opts));
        let on_err = opts.errors.clone().unwrap_or_else(|| self.on_err.clone());
        let mut doc = self.doc(pattern, opts.name.as_ref(), status, Kind::Upload);
        doc.body = Some(Msg::schema);
        doc.resp = Some(Resp::schema);
        let s = Rc::new(s);
        let target = super::streamed(move |ctx: Ctx, _req: &Request<'_>, body: BodyReader, w: ResponseWriter| {
            let (s, on_err) = (s.clone(), on_err.clone());
            Box::pin(async move {
                let resp = match s.call(ctx.clone(), ndjson::<Msg>(body)).await {
                    Ok(resp) => json_response(status, &resp),
                    Err(e) => on_err(&ctx, &e),
                };
                send(w, resp).await;
            })
        });
        self.add(pattern, opts.name, target, Some(doc));
    }
}
