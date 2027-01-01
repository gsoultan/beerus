use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Mutex, PoisonError};

use kinetio_http::json::{self, ObjectWriter, ToJson};
use kinetio_http::{Response, StatusCode};

use crate::ctx::Ctx;
use crate::error::{Code, Error};
use crate::log::Logger;

static STATUS: Mutex<Option<HashMap<Code, u16>>> = Mutex::new(None);

/// Set the HTTP status for a code, typically one made with
/// [`Code::new`]. Call it during startup.
pub fn register_status(code: Code, status: u16) {
    STATUS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(HashMap::new)
        .insert(code, status);
}

/// Map a code to an HTTP status. It is the only place HTTP status codes
/// meet domain errors. Codes registered with [`register_status`] win.
#[must_use]
pub fn status_of(code: Code) -> u16 {
    let custom = STATUS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|m| m.get(&code).copied());
    if let Some(s) = custom {
        return s;
    }
    match code {
        Code::INVALID => 400,
        Code::NOT_FOUND => 404,
        Code::CONFLICT => 409,
        Code::UNAUTHORIZED => 401,
        Code::FORBIDDEN => 403,
        Code::UNAVAILABLE => 503,
        Code::TIMEOUT => 504,
        Code::CANCELED => 499,
        c if c.name() == "rate_limited" => 429,
        _ => 500,
    }
}

/// The default error body: `{"error":{"code","message","fields"}}`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErrorBody {
    /// The code's name.
    pub code: String,
    /// The message.
    pub message: String,
    /// Per-field problems.
    pub fields: std::collections::BTreeMap<String, String>,
}

impl ErrorBody {
    /// The body for `e`.
    #[must_use]
    pub fn of(e: &Error) -> ErrorBody {
        ErrorBody { code: e.code.name().to_owned(), message: e.message.clone(), fields: e.fields.clone() }
    }
}

impl ToJson for ErrorBody {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut outer = ObjectWriter::new(out);
        outer.field("error", &Inner(self));
        outer.end();
    }
}

struct Inner<'a>(&'a ErrorBody);

impl ToJson for Inner<'_> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("code", &self.0.code);
        o.field("message", &self.0.message);
        if !self.0.fields.is_empty() {
            o.field("fields", &self.0.fields);
        }
        o.end();
    }
}

impl json::FromJson for ErrorBody {
    fn from_json(parser: &mut json::Parser<'_>) -> Result<Self, json::Error> {
        let mut body = ErrorBody::default();
        let mut outer = parser.object()?;
        while let Some(k) = outer.next_key(parser)? {
            if &*k != "error" {
                parser.skip_value()?;
                continue;
            }
            let mut o = parser.object()?;
            while let Some(k) = o.next_key(parser)? {
                match &*k {
                    "code" => body.code = json::FromJson::from_json(parser)?,
                    "message" => body.message = json::FromJson::from_json(parser)?,
                    "fields" => body.fields = json::FromJson::from_json(parser)?,
                    _ => parser.skip_value()?,
                }
            }
        }
        Ok(body)
    }
}

impl crate::schema::Schema for ErrorBody {
    fn schema(g: &mut crate::schema::SchemaGen) -> crate::schema::SchemaObject {
        use crate::schema::SchemaObject;
        g.named::<ErrorBody>("Error", |g| {
            let mut inner = SchemaObject::object();
            inner.property("code", g.schema::<String>(), true);
            inner.property("message", g.schema::<String>(), true);
            inner.property("fields", g.schema::<std::collections::BTreeMap<String, String>>(), false);
            let mut s = SchemaObject::object();
            s.property("error", inner, true);
            s
        })
    }
}

/// Writes an error as a response. The default is [`write_error`].
pub type ErrorEncoder = Rc<dyn Fn(&Ctx, &Error) -> Response>;

pub(crate) fn status(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

/// The default error encoder: [`ErrorBody`] as JSON with
/// [`status_of`]. Internal errors are logged with their cause and shown to
/// the caller only as "internal error".
#[must_use]
pub fn write_error(ctx: &Ctx, e: &Error) -> Response {
    if e.code == Code::INTERNAL {
        let log = ctx.value::<Logger>().cloned().unwrap_or_default();
        log.error("internal error", &[("err", e)]);
    }
    Response::json(json::to_vec(&ErrorBody::of(e))).status(status(status_of(e.code)))
}

/// The default encoder: `resp` as JSON with `status`; a 204 has no body.
#[must_use]
pub fn json_response<T: ToJson + ?Sized>(code: u16, resp: &T) -> Response {
    if code == 204 {
        return Response::new(status(code));
    }
    Response::json(json::to_vec(resp)).status(status(code))
}
