use std::collections::BTreeMap;
use std::rc::Rc;

use kinetio_http::json::{self, ObjectWriter, ToJson};
use kinetio_http::{Method, Request, Response, StatusCode};

use super::{ErrorBody, Kind, Param, Router, Shared};
use crate::ctx::Ctx;
use crate::schema::{Schema, SchemaGen, SchemaObject};

/// The document's `info` object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Info {
    /// The API's title.
    pub title: String,
    /// The API's version.
    pub version: String,
    /// A description, omitted when empty.
    pub description: String,
}

impl Info {
    /// Title and version.
    #[must_use]
    pub fn new(title: &str, version: &str) -> Info {
        Info { title: title.to_owned(), version: version.to_owned(), description: String::new() }
    }
}

impl ToJson for Info {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("title", &self.title);
        o.field("version", &self.version);
        if !self.description.is_empty() {
            o.field("description", &self.description);
        }
        o.end();
    }
}

/// An OpenAPI 3.1 document.
#[derive(Clone, Debug, Default)]
pub struct Document {
    /// `info`.
    pub info: Info,
    /// `paths`: path, then lower-case method.
    pub paths: BTreeMap<String, BTreeMap<String, Operation>>,
    /// `components.schemas`.
    pub schemas: BTreeMap<String, SchemaObject>,
}

impl ToJson for Document {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("openapi", "3.1.0");
        o.field("info", &self.info);
        o.field("paths", &self.paths);
        o.field("components", &Components(&self.schemas));
        o.end();
    }
}

struct Components<'a>(&'a BTreeMap<String, SchemaObject>);

impl ToJson for Components<'_> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("schemas", self.0);
        o.end();
    }
}

/// One operation.
#[derive(Clone, Debug, Default)]
pub struct Operation {
    /// `operationId`.
    pub operation_id: String,
    /// `tags`: the service name.
    pub tags: Vec<String>,
    /// Path, query and header parameters.
    pub parameters: Vec<Param>,
    /// The request body's media type and schema.
    pub request_body: Option<(&'static str, SchemaObject)>,
    /// Status (or `default`), description and content by media type.
    pub responses: BTreeMap<String, (String, BTreeMap<&'static str, SchemaObject>)>,
}

impl ToJson for Operation {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("operationId", &self.operation_id);
        if !self.tags.is_empty() {
            o.field("tags", &self.tags);
        }
        if !self.parameters.is_empty() {
            o.field("parameters", &self.parameters);
        }
        if let Some((ct, schema)) = &self.request_body {
            o.field("requestBody", &Body { required: true, content: &content([(*ct, schema.clone())]) });
        }
        let responses: BTreeMap<&str, Resp<'_>> = self
            .responses
            .iter()
            .map(|(k, (desc, content))| (k.as_str(), Resp { description: desc, content }))
            .collect();
        o.field("responses", &responses);
        o.end();
    }
}

fn content<const N: usize>(items: [(&'static str, SchemaObject); N]) -> BTreeMap<&'static str, SchemaObject> {
    items.into_iter().collect()
}

struct Body<'a> {
    required: bool,
    content: &'a BTreeMap<&'static str, SchemaObject>,
}

impl ToJson for Body<'_> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("required", &self.required);
        o.field("content", &Media(self.content));
        o.end();
    }
}

struct Media<'a>(&'a BTreeMap<&'static str, SchemaObject>);

impl ToJson for Media<'_> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        for (ct, schema) in self.0 {
            o.field(ct, &Wrapped(schema));
        }
        o.end();
    }
}

struct Wrapped<'a>(&'a SchemaObject);

impl ToJson for Wrapped<'_> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("schema", self.0);
        o.end();
    }
}

struct Resp<'a> {
    description: &'a str,
    content: &'a BTreeMap<&'static str, SchemaObject>,
}

impl ToJson for Resp<'_> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("description", self.description);
        if !self.content.is_empty() {
            o.field("content", &Media(self.content));
        }
        o.end();
    }
}

impl ToJson for Param {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("name", &self.name);
        o.field("in", self.location);
        if self.required {
            o.field("required", &true);
        }
        o.field("schema", &self.schema);
        o.end();
    }
}

fn reason(status: u16) -> String {
    match StatusCode::from_u16(status).map(StatusCode::reason) {
        Some(r) if !r.is_empty() => r.to_owned(),
        _ => "Success".to_owned(),
    }
}

fn op_id(service: &str, name: Option<&String>, pattern: &str) -> String {
    match name {
        Some(n) if service.is_empty() => n.clone(),
        Some(n) => format!("{service}.{n}"),
        None => {
            let mut out = String::new();
            for word in pattern.split(|c: char| !c.is_ascii_alphanumeric()).filter(|w| !w.is_empty()) {
                if !out.is_empty() {
                    out.push('_');
                }
                out.push_str(word);
            }
            out
        }
    }
}

/// `{*rest}` back to `{rest}` for the document.
fn doc_path(path: &str) -> String {
    path.replace("{*", "{")
}

impl Router {
    /// An OpenAPI 3.1 document of every route registered on the router
    /// and its groups, derived from the endpoint types.
    #[must_use]
    pub fn openapi(&self, info: Info) -> Document {
        build(self.shared(), info)
    }

    /// Serve the document as JSON at `pattern` (`"GET /openapi.json"`).
    /// It is built on the first request, after every route exists.
    pub fn serve_openapi(&self, pattern: &str, info: Info) {
        let shared = Rc::downgrade(self.shared());
        let cached: Rc<std::cell::OnceCell<Vec<u8>>> = Rc::default();
        self.handle_fn(pattern, async move |_ctx: Ctx, _req: &Request<'_>| {
            let body = cached.get_or_init(|| match shared.upgrade() {
                Some(shared) => json::to_vec(&build(&shared, info.clone())),
                None => Vec::new(),
            });
            Response::json(body.clone())
        });
    }
}

fn build(shared: &Shared, info: Info) -> Document {
    {
        let mut g = SchemaGen::new();
        let err = ErrorBody::schema(&mut g);
        let mut doc = Document { info, ..Document::default() };
        for d in shared.docs.borrow().iter() {
            let method = d.method.unwrap_or(Method::Get);
            let mut op = Operation { operation_id: op_id(&d.service, d.name.as_ref(), &d.pattern), ..Operation::default() };
            if !d.service.is_empty() {
                op.tags.push(d.service.to_string());
            }
            let has_body = !matches!(method, Method::Get | Method::Delete | Method::Head);
            if let Some(req) = d.req {
                let shape = req(&mut g);
                op.parameters = shape.params;
                if let Some(body) = shape.body.filter(|_| has_body) {
                    op.request_body = Some(("application/json", body));
                }
            }
            if let Some(body) = d.body {
                op.request_body = Some(("application/x-ndjson", body(&mut g)));
            }
            let mut ok = BTreeMap::new();
            if let (Some(resp), true) = (d.resp, d.status != 204) {
                let s = resp(&mut g);
                if d.kind == Kind::Stream {
                    ok.insert("application/x-ndjson", s.clone());
                    ok.insert("text/event-stream", s);
                } else {
                    ok.insert("application/json", s);
                }
            }
            op.responses.insert(d.status.to_string(), (reason(d.status), ok));
            op.responses.insert("default".into(), ("Error".into(), content([("application/json", err.clone())])));
            doc.paths.entry(doc_path(&d.path)).or_default().insert(method.as_str().to_ascii_lowercase(), op);
        }
        doc.schemas = g.defs;
        doc
    }
}
