//! `kakarot proto`: the `.proto` contract of a service's `#[grpc]`
//! methods, for clients in other languages. The Rust types are the source
//! of truth; the file is written from them and `kakarot check` reports it
//! when it falls behind.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use crate::scan::{self, pascal, split, Kind, Service, Struct};

/// The proto type of a field, or the message it names.
enum Field {
    Scalar(&'static str),
    Message(String),
}

fn scalar(name: &str) -> Option<&'static str> {
    Some(match name {
        "String" | "str" => "string",
        "bool" => "bool",
        "i8" | "i16" | "i32" => "int32",
        "i64" | "isize" => "int64",
        "u8" | "u16" | "u32" => "uint32",
        "u64" | "usize" => "uint64",
        "f32" => "float",
        "f64" => "double",
        _ => return None,
    })
}

struct Writer<'a> {
    structs: &'a BTreeMap<String, Struct>,
    messages: BTreeMap<String, String>,
    pending: Vec<(String, syn::Type)>,
    errors: Vec<String>,
}

impl Writer<'_> {
    /// The proto name for `ty`, queueing the message definitions it needs.
    fn name_of(&mut self, ty: &syn::Type) -> Option<String> {
        match self.field(ty)? {
            Field::Scalar(s) => Some(s.to_owned()),
            Field::Message(m) => Some(m),
        }
    }

    fn field(&mut self, ty: &syn::Type) -> Option<Field> {
        let Some((name, args)) = split(ty) else {
            self.errors.push("a field type that is not a path".into());
            return None;
        };
        if let Some(s) = scalar(&name) {
            return Some(Field::Scalar(s));
        }
        if name == "Page" {
            let item = self.name_of(args.first()?)?;
            let page = format!("{item}Page");
            if !self.messages.contains_key(&page) {
                self.messages.insert(page.clone(), format!("message {page} {{\n  repeated {item} items = 1;\n  string next = 2;\n}}\n"));
            }
            return Some(Field::Message(page));
        }
        if name == "PageRequest" {
            self.messages.entry(name.clone()).or_insert_with(|| "message PageRequest {\n  string cursor = 1;\n  int64 limit = 2;\n}\n".into());
            return Some(Field::Message(name));
        }
        if name == "SystemTime" {
            self.errors.push("SystemTime has no proto mapping: use an RFC 3339 String".into());
            return None;
        }
        if !self.messages.contains_key(&name) && !self.pending.iter().any(|(n, _)| *n == name) {
            self.pending.push((name.clone(), ty.clone()));
        }
        Some(Field::Message(name))
    }

    fn line(&mut self, owner: &str, tag: u32, field: &str, ty: &syn::Type) -> Option<String> {
        let (outer, args) = split(ty)?;
        let one = |w: &mut Self, t: &syn::Type| w.name_of(t);
        let decl = match (outer.as_str(), args.as_slice()) {
            ("Vec", [inner]) if split(inner).is_some_and(|(n, _)| n == "u8") => "bytes".to_owned(),
            ("Vec", [inner]) => format!("repeated {}", one(self, inner)?),
            ("Option", [inner]) => format!("optional {}", one(self, inner)?),
            ("BTreeMap" | "HashMap", [k, v]) => format!("map<{}, {}>", one(self, k)?, one(self, v)?),
            ("Box" | "Rc" | "Arc", [inner]) => one(self, inner)?,
            _ => one(self, ty)?,
        };
        let _ = owner;
        Some(format!("  {decl} {field} = {tag};\n"))
    }

    fn drain(&mut self) {
        while let Some((name, _)) = self.pending.pop() {
            if self.messages.contains_key(&name) {
                continue;
            }
            let Some(st) = self.structs.get(&name) else {
                self.errors.push(format!("{name}: no struct of that name in the crate"));
                self.messages.insert(name, String::new());
                continue;
            };
            if !st.tagged {
                self.errors.push(format!("{name}: no #[proto(N)] fields: derive Message and tag them"));
            }
            let fields = st.fields.clone();
            self.messages.insert(name.clone(), String::new());
            let mut body = format!("message {name} {{\n");
            for (tag, field, ty) in &fields {
                match self.line(&name, *tag, field, ty) {
                    Some(l) => body.push_str(&l),
                    None => self.errors.push(format!("{name}.{field}: no proto mapping for its type")),
                }
            }
            body.push_str("}\n");
            self.messages.insert(name, body);
        }
    }
}

/// The `.proto` for one service, or `None` when it has no `#[grpc]`
/// method.
///
/// # Errors
/// A type with no proto mapping.
pub fn render(svc: &Service, structs: &BTreeMap<String, Struct>) -> Result<Option<String>, String> {
    let methods: Vec<_> = svc.methods.iter().filter(|m| m.grpc).collect();
    if methods.is_empty() {
        return Ok(None);
    }
    let mut w = Writer { structs, messages: BTreeMap::new(), pending: Vec::new(), errors: Vec::new() };
    let mut rpcs = String::new();
    for m in &methods {
        let (Some(i), Some(o)) = (w.name_of(&m.input), w.name_of(&m.output)) else { continue };
        let (si, so) = match m.kind {
            Kind::Unary => ("", ""),
            Kind::ServerStream => ("", "stream "),
            Kind::ClientStream => ("stream ", ""),
            Kind::Bidi => ("stream ", "stream "),
        };
        let _ = writeln!(rpcs, "  rpc {}({si}{i}) returns ({so}{o});", pascal(&m.name));
        w.drain();
    }
    let mut errors: BTreeSet<String> = w.errors.into_iter().collect();
    for (name, body) in &w.messages {
        if body.is_empty() {
            errors.insert(format!("{name}: no definition"));
        }
    }
    if !errors.is_empty() {
        return Err(errors.into_iter().map(|e| format!("{}: {e}", svc.file.display())).collect::<Vec<_>>().join("\n"));
    }
    let mut out = format!(
        "// The {} contract for gRPC clients. Written by `kakarot proto` from {}; edit\n// the Rust types and run it again.\nsyntax = \"proto3\";\n\npackage {};\n\nservice {} {{\n{rpcs}}}\n",
        svc.name,
        svc.file.display(),
        svc.group,
        svc.name
    );
    for body in w.messages.values() {
        out.push('\n');
        out.push_str(body);
    }
    Ok(Some(out))
}

/// Every `.proto` the crate at `dir` should have, by path.
///
/// # Errors
/// A source that does not parse, or a type with no mapping.
pub fn expected(dir: &Path) -> Result<BTreeMap<PathBuf, String>, String> {
    let srcs = scan::sources(dir)?;
    let structs = scan::structs(&srcs);
    let mut out = BTreeMap::new();
    for svc in scan::services(&srcs) {
        if let Some(text) = render(&svc, &structs)? {
            out.insert(dir.join("api").join(format!("{}.proto", svc.group)), text);
        }
    }
    Ok(out)
}

/// Write them.
///
/// # Errors
/// As [`expected`], or the file system's.
pub fn write(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let files = expected(dir)?;
    if files.is_empty() {
        return Err(format!("kakarot proto: no service with #[grpc] methods in {}", dir.display()));
    }
    let mut written = Vec::new();
    for (path, text) in files {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("{}: {e}", parent.display()))?;
        }
        fs::write(&path, text).map_err(|e| format!("{}: {e}", path.display()))?;
        written.push(path);
    }
    Ok(written)
}
