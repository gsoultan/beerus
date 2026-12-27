use std::borrow::Cow;

use kinetio_http::json::{self, FromJson};
use kinetio_http::Request;

use crate::error::{Code, Error, Result};
use crate::page::PageRequest;
use crate::schema::{Schema, SchemaGen, SchemaObject};

/// The largest JSON body, and NDJSON line, the default decoders read.
pub const MAX_BODY_BYTES: usize = 4 << 20;

/// Decode `%XX` escapes, and `+` as a space when `plus` is true.
#[must_use]
pub fn percent_decode(input: &str, plus: bool) -> Option<Cow<'_, str>> {
    if !input.bytes().any(|b| b == b'%' || (plus && b == b'+')) {
        return Some(Cow::Borrowed(input));
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hex = input.get(i + 1..i + 3)?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' if plus => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok().map(Cow::Owned)
}

/// What a decoder reads a request from: path parameters, the query, the
/// headers and the body.
#[derive(Clone, Copy, Debug)]
pub struct HttpInput<'a> {
    req: &'a Request<'a>,
    body: &'a [u8],
}

impl<'a> HttpInput<'a> {
    /// Read from `req`, with its own body.
    #[must_use]
    pub fn new(req: &'a Request<'a>) -> HttpInput<'a> {
        HttpInput { req, body: req.body() }
    }

    /// Read from `req`, with `body` in place of its own: for streamed
    /// requests whose body arrived separately.
    #[must_use]
    pub fn with_body(req: &'a Request<'a>, body: &'a [u8]) -> HttpInput<'a> {
        HttpInput { req, body }
    }

    /// The same input with no body, for flattened parameter structs.
    #[must_use]
    pub fn without_body(&self) -> HttpInput<'a> {
        HttpInput { req: self.req, body: &[] }
    }

    /// The underlying request.
    #[must_use]
    pub fn request(&self) -> &'a Request<'a> {
        self.req
    }

    /// The path parameter `name`, percent-decoded.
    #[must_use]
    pub fn path(&self, name: &str) -> Option<Cow<'a, str>> {
        percent_decode(self.req.param(name)?, false)
    }

    /// Every value of the query parameter `name`, percent-decoded.
    #[must_use]
    pub fn query(&self, name: &str) -> Vec<Cow<'a, str>> {
        let Some(q) = self.req.query() else { return Vec::new() };
        q.split('&')
            .filter(|p| !p.is_empty())
            .filter_map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                (percent_decode(k, true)? == name).then(|| percent_decode(v, true)).flatten()
            })
            .collect()
    }

    /// The header `name`.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&'a str> {
        self.req.header(name)
    }

    /// The body.
    #[must_use]
    pub fn body(&self) -> &'a [u8] {
        self.body
    }

    /// Whether there is a non-blank body.
    #[must_use]
    pub fn has_body(&self) -> bool {
        self.body.iter().any(|b| !b.is_ascii_whitespace())
    }
}

/// One parameter of a request, for OpenAPI.
#[derive(Clone, Debug, PartialEq)]
pub struct Param {
    /// Its name.
    pub name: String,
    /// `path`, `query` or `header`.
    pub location: &'static str,
    /// Whether it must be present.
    pub required: bool,
    /// Its schema.
    pub schema: SchemaObject,
}

/// How a request type reads from HTTP, for OpenAPI.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RequestShape {
    /// Path, query and header parameters.
    pub params: Vec<Param>,
    /// The JSON body's schema, when the type reads one.
    pub body: Option<SchemaObject>,
}

/// A request type that can be decoded from HTTP. `#[derive(HttpRequest)]`
/// implements it from field attributes:
///
/// ```ignore
/// #[derive(HttpRequest, Clone, Default)]
/// struct GetOrder {
///     #[http(path = "id")]
///     id: String,
///     #[http(query = "expand")]
///     expand: bool,
///     #[http(header = "X-Tenant")]
///     tenant: String,
///     note: String, // from the JSON body
/// }
/// ```
pub trait FromHttp: Sized {
    /// Decode the request.
    ///
    /// # Errors
    /// [`Code::INVALID`] for a malformed body or parameter.
    fn from_http(input: &HttpInput<'_>) -> Result<Self>;

    /// Describe the parameters and body, for OpenAPI.
    fn describe(g: &mut SchemaGen) -> RequestShape {
        let _ = g;
        RequestShape::default()
    }
}

impl FromHttp for () {
    fn from_http(_: &HttpInput<'_>) -> Result<()> {
        Ok(())
    }
}

impl FromHttp for PageRequest {
    fn from_http(input: &HttpInput<'_>) -> Result<PageRequest> {
        let mut p = PageRequest::default();
        let mut problems = Vec::new();
        ParamField::set(&mut p.cursor, &input.query("cursor")).unwrap_or_else(|e| problems.push(("cursor", e)));
        ParamField::set(&mut p.limit, &input.query("limit")).unwrap_or_else(|e| problems.push(("limit", e)));
        if problems.is_empty() {
            Ok(p)
        } else {
            Err(Error::invalid("invalid request parameters", problems))
        }
    }

    fn describe(g: &mut SchemaGen) -> RequestShape {
        RequestShape {
            params: vec![
                Param { name: "cursor".into(), location: "query", required: false, schema: String::schema(g) },
                Param { name: "limit".into(), location: "query", required: false, schema: i64::schema(g) },
            ],
            body: None,
        }
    }
}

/// A request that is only a JSON body of type `T`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Json<T>(pub T);

impl<T: FromJson + Schema> FromHttp for Json<T> {
    fn from_http(input: &HttpInput<'_>) -> Result<Json<T>> {
        json::from_slice(input.body()).map(Json).map_err(|e| Error::new(Code::INVALID, "malformed JSON body").with_cause(e))
    }

    fn describe(g: &mut SchemaGen) -> RequestShape {
        RequestShape { params: Vec::new(), body: Some(T::schema(g)) }
    }
}

/// A scalar read from one parameter value.
pub trait FromParam: Sized {
    /// Parse `s`; the error says what the value must be.
    ///
    /// # Errors
    /// A short explanation, such as "must be an integer".
    fn from_param(s: &str) -> std::result::Result<Self, String>;
}

impl FromParam for String {
    fn from_param(s: &str) -> std::result::Result<String, String> {
        Ok(s.to_owned())
    }
}

impl FromParam for bool {
    fn from_param(s: &str) -> std::result::Result<bool, String> {
        match s {
            "true" | "1" | "t" | "T" | "TRUE" | "True" => Ok(true),
            "false" | "0" | "f" | "F" | "FALSE" | "False" => Ok(false),
            _ => Err("must be true or false".into()),
        }
    }
}

macro_rules! num_param {
    ($msg:expr => $($ty:ty),*) => {$(
        impl FromParam for $ty {
            fn from_param(s: &str) -> std::result::Result<$ty, String> {
                s.parse().map_err(|_| $msg.to_owned())
            }
        }
    )*};
}

num_param!("must be an integer" => i8, i16, i32, i64, isize);
num_param!("must be a non-negative integer" => u8, u16, u32, u64, usize);
num_param!("must be a number" => f32, f64);

/// A struct field that takes parameter values: a [`FromParam`] scalar
/// (the first value), `Option` of one, or `Vec` of one (every value, for
/// repeated query parameters).
pub trait ParamField {
    /// Set the field from the values present; nothing happens when there
    /// are none.
    ///
    /// # Errors
    /// What the value must be.
    fn set(&mut self, values: &[Cow<'_, str>]) -> std::result::Result<(), String>;
}

macro_rules! scalar_field {
    ($($ty:ty),*) => {$(
        impl ParamField for $ty {
            fn set(&mut self, values: &[Cow<'_, str>]) -> std::result::Result<(), String> {
                if let Some(v) = values.first() {
                    *self = <$ty as FromParam>::from_param(v)?;
                }
                Ok(())
            }
        }
    )*};
}

scalar_field!(String, bool, i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64);

impl<T: FromParam> ParamField for Option<T> {
    fn set(&mut self, values: &[Cow<'_, str>]) -> std::result::Result<(), String> {
        if let Some(v) = values.first() {
            *self = Some(T::from_param(v)?);
        }
        Ok(())
    }
}

impl<T: FromParam> ParamField for Vec<T> {
    fn set(&mut self, values: &[Cow<'_, str>]) -> std::result::Result<(), String> {
        if !values.is_empty() {
            *self = values.iter().map(|v| T::from_param(v)).collect::<std::result::Result<_, _>>()?;
        }
        Ok(())
    }
}

#[doc(hidden)]
pub mod derive {
    //! Helpers for `#[derive(HttpRequest)]`.
    use std::borrow::Cow;

    use super::{FromHttp, HttpInput, Param, ParamField};
    use crate::error::{Code, Error, Result};
    use crate::schema::SchemaObject;

    pub use kinetio_http::json;

    /// A malformed body.
    #[must_use]
    pub fn json_error(e: json::Error) -> Error {
        Error::new(Code::INVALID, "malformed JSON body").with_cause(e)
    }

    /// A body member the type does not have.
    #[must_use]
    pub fn unknown_field(name: &str) -> Error {
        Error::new(Code::INVALID, "malformed JSON body").with_field(name, "unknown field")
    }

    /// A parameter for OpenAPI.
    #[must_use]
    pub fn param(name: &str, location: &'static str, required: bool, schema: SchemaObject) -> Param {
        Param { name: name.to_owned(), location, required, schema }
    }

    /// Read a flattened field from the same parameters, collecting its
    /// field problems.
    ///
    /// # Errors
    /// Its error, when it is not about fields.
    pub fn flatten<T: FromHttp>(field: &mut T, input: &HttpInput<'_>, problems: &mut Vec<(String, String)>) -> Result<()> {
        match T::from_http(&input.without_body()) {
            Ok(v) => *field = v,
            Err(e) if e.fields.is_empty() => return Err(e),
            Err(e) => problems.extend(e.fields),
        }
        Ok(())
    }

    /// Set `field` from the values and record a problem under `name`.
    pub fn set<F: ParamField>(field: &mut F, values: &[Cow<'_, str>], name: &str, problems: &mut Vec<(String, String)>) {
        if let Err(e) = field.set(values) {
            problems.push((name.to_owned(), e));
        }
    }

    #[must_use]
    pub fn one<'a>(v: Option<Cow<'a, str>>) -> Vec<Cow<'a, str>> {
        v.into_iter().collect()
    }

    #[must_use]
    pub fn header<'a>(input: &HttpInput<'a>, name: &str) -> Vec<Cow<'a, str>> {
        input.header(name).filter(|v| !v.is_empty()).map(Cow::Borrowed).into_iter().collect()
    }

    #[must_use]
    pub fn path<'a>(input: &HttpInput<'a>, name: &str) -> Vec<Cow<'a, str>> {
        input.path(name).filter(|v| !v.is_empty()).into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kinetio_http::{Headers, Method, Params, Version};

    #[test]
    fn query_and_path_decode() {
        let req = Request::new(Method::Get, "/x?a=1&b=hello+world&a=2&c=%E2%9C%93", Version::Http11, Headers::empty(), b"");
        let mut params = Params::new();
        params.push("id", "a%2Fb");
        let req = req.with_params(params);
        let input = HttpInput::new(&req);
        assert_eq!(input.query("a"), ["1", "2"]);
        assert_eq!(input.query("b"), ["hello world"]);
        assert_eq!(input.query("c"), ["✓"]);
        assert_eq!(input.path("id").as_deref(), Some("a/b"));
        let mut n: Vec<i32> = Vec::new();
        assert!(n.set(&input.query("a")).is_ok());
        assert_eq!(n, [1, 2]);
        let mut bad = 0i32;
        assert_eq!(bad.set(&input.query("b")), Err("must be an integer".into()));
        let p = PageRequest::from_http(&HttpInput::new(&Request::new(Method::Get, "/x?limit=5&cursor=abc", Version::Http11, Headers::empty(), b"")));
        assert_eq!(p.ok(), Some(PageRequest { cursor: "abc".into(), limit: 5 }));
    }
}
