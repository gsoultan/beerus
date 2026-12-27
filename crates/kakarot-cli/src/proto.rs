//! `kakarot proto`: the `.proto` contract of a service's `#[grpc]`
//! methods, for clients in other languages. The Rust types are the source
//! of truth; the file is written from them and `kakarot check` reports it
//! when it falls behind.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use crate::scan::{self, pascal, snake, split, Enum, Field, Kind, ProtoAttr, Service, Struct};

fn scalar(name: &str, mode: &str) -> Option<&'static str> {
    Some(match (name, mode) {
        ("String" | "str", _) => "string",
        ("bool", _) => "bool",
        ("i8" | "i16" | "i32", "sint") => "sint32",
        ("i8" | "i16" | "i32", "fixed") => "sfixed32",
        ("i8" | "i16" | "i32", _) => "int32",
        ("i64" | "isize", "sint") => "sint64",
        ("i64" | "isize", "fixed") => "sfixed64",
        ("i64" | "isize", _) => "int64",
        ("u8" | "u16" | "u32", "fixed") => "fixed32",
        ("u8" | "u16" | "u32", _) => "uint32",
        ("u64" | "usize", "fixed") => "fixed64",
        ("u64" | "usize", _) => "uint64",
        ("f32", _) => "float",
        ("f64", _) => "double",
        _ => return None,
    })
}

/// The protobuf JSON name protoc gives `name`: underscores dropped and the
/// letter after each capitalized.
fn json_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut upper = false;
    for c in name.chars() {
        if c == '_' {
            upper = true;
        } else if upper {
            out.push(c.to_ascii_uppercase());
            upper = false;
        } else {
            out.push(c);
        }
    }
    out
}

/// A well-known type: its name and the file that declares it.
fn well_known(wkt: &str, st: &Struct) -> Option<(String, &'static str)> {
    let (name, file) = match wkt {
        "timestamp" => ("Timestamp", "timestamp"),
        "duration" => ("Duration", "duration"),
        "field_mask" => ("FieldMask", "field_mask"),
        "struct" => ("Struct", "struct"),
        "list" => ("ListValue", "struct"),
        "value" => ("Value", "struct"),
        "any" => ("Any", "any"),
        "empty" => ("Empty", "empty"),
        "wrapper" => {
            let ty = &st.fields.iter().find(|f| f.name == "value")?.ty;
            let (outer, args) = split(ty)?;
            let inner = if outer == "Vec" { args.first().and_then(split).map(|(n, _)| n) } else { None };
            let name = match (outer.as_str(), inner.as_deref()) {
                ("String", _) => "StringValue",
                ("bool", _) => "BoolValue",
                ("i32", _) => "Int32Value",
                ("i64", _) => "Int64Value",
                ("u32", _) => "UInt32Value",
                ("u64", _) => "UInt64Value",
                ("f32", _) => "FloatValue",
                ("f64", _) => "DoubleValue",
                ("Vec", Some("u8")) => "BytesValue",
                _ => return None,
            };
            (name, "wrappers")
        }
        _ => return None,
    };
    Some((format!("google.protobuf.{name}"), file))
}

struct Writer<'a> {
    structs: &'a BTreeMap<String, Struct>,
    enums: &'a BTreeMap<String, Enum>,
    /// Definitions, messages and enums, by `.proto` name.
    defs: BTreeMap<String, String>,
    imports: BTreeSet<String>,
    /// Rust names still to define.
    pending: Vec<String>,
    errors: Vec<String>,
}

impl Writer<'_> {
    /// The `.proto` name of the struct called `rust`.
    fn message_name(&self, rust: &str) -> String {
        let named = self.structs.get(rust).and_then(|s| s.attr.options.get("name"));
        named.map_or_else(|| rust.to_owned(), |n| n.rsplit('.').next().unwrap_or(n).to_owned())
    }

    /// The proto name for `ty`, encoded as `mode` (`sint`, `fixed` or
    /// none), queueing the definitions it needs.
    fn name_of(&mut self, ty: &syn::Type, mode: &str) -> Option<String> {
        let Some((name, args)) = split(ty) else {
            self.errors.push("a field type that is not a path".into());
            return None;
        };
        if let Some(s) = scalar(&name, mode) {
            return Some(s.to_owned());
        }
        if name == "Page" {
            let item = self.name_of(args.first()?, "")?;
            let page = format!("{item}Page");
            self.defs.entry(page.clone()).or_insert_with(|| format!("message {page} {{\n  repeated {item} items = 1;\n  string next = 2;\n}}\n"));
            return Some(page);
        }
        if name == "PageRequest" {
            self.defs.entry(name.clone()).or_insert_with(|| "message PageRequest {\n  string cursor = 1;\n  int64 limit = 2;\n}\n".into());
            return Some(name);
        }
        if name == "SystemTime" {
            self.errors.push("SystemTime has no proto mapping: use an RFC 3339 String, or a struct with #[proto(wkt = \"timestamp\")]".into());
            return None;
        }
        if let Some(Enum::Enumeration(values)) = self.enums.get(&name) {
            if !self.defs.contains_key(&name) {
                let mut body = format!("enum {name} {{\n");
                for (value, n) in values {
                    let _ = writeln!(body, "  {value} = {n};");
                }
                body.push_str("}\n");
                self.defs.insert(name.clone(), body);
            }
            return Some(name);
        }
        if let Some(st) = self.structs.get(&name) {
            if let Some(wkt) = st.attr.options.get("wkt") {
                let Some((full, file)) = well_known(wkt, st) else {
                    self.errors.push(format!("{name}: no proto mapping for wkt = {wkt:?}"));
                    return None;
                };
                self.imports.insert(format!("google/protobuf/{file}.proto"));
                return Some(full);
            }
        }
        let proto = self.message_name(&name);
        if !self.defs.contains_key(&proto) && !self.pending.contains(&name) {
            self.pending.push(name);
        }
        Some(proto)
    }

    /// ` [json_name = "..."]` when the JSON name is not protoc's default.
    fn json_option(attr: &ProtoAttr, proto: &str) -> String {
        match attr.options.get("json") {
            Some(j) if *j != json_name(proto) => format!(" [json_name = \"{j}\"]"),
            _ => String::new(),
        }
    }

    fn mode(attr: &ProtoAttr, key: bool) -> &'static str {
        match (key, attr.has("sint"), attr.has("fixed"), attr.has("key_sint"), attr.has("key_fixed")) {
            (false, true, ..) => "sint",
            (false, _, true, ..) => "fixed",
            (true, _, _, true, _) => "sint",
            (true, _, _, _, true) => "fixed",
            _ => "",
        }
    }

    fn line(&mut self, f: &Field) -> Option<String> {
        let proto = f.attr.options.get("name").cloned().unwrap_or_else(|| f.name.clone());
        if f.attr.has("oneof") {
            return self.oneof(f, &proto);
        }
        let (outer, args) = split(&f.ty)?;
        let mode = Self::mode(&f.attr, false);
        let decl = match (outer.as_str(), args.as_slice()) {
            ("Vec", [inner]) if split(inner).is_some_and(|(n, _)| n == "u8") => "bytes".to_owned(),
            ("Vec", [inner]) => format!("repeated {}", self.name_of(inner, mode)?),
            ("Option", [inner]) => format!("optional {}", self.name_of(inner, mode)?),
            ("BTreeMap" | "HashMap", [k, v]) => format!("map<{}, {}>", self.name_of(k, Self::mode(&f.attr, true))?, self.name_of(v, mode)?),
            ("Box" | "Rc" | "Arc", [inner]) => self.name_of(inner, mode)?,
            _ => self.name_of(&f.ty, mode)?,
        };
        Some(format!("  {decl} {proto} = {}{};\n", f.attr.tag?, Self::json_option(&f.attr, &proto)))
    }

    fn oneof(&mut self, f: &Field, proto: &str) -> Option<String> {
        let (outer, args) = split(&f.ty)?;
        let inner = if outer == "Option" { split(args.first()?)?.0 } else { outer };
        let Some(Enum::Oneof(members)) = self.enums.get(&inner) else {
            self.errors.push(format!("{}: #[proto(oneof)] needs Option<E> where E derives Oneof", f.name));
            return None;
        };
        let mut out = format!("  oneof {proto} {{\n");
        for (name, tag, ty, attr) in members {
            let t = self.name_of(ty, Self::mode(attr, false))?;
            let _ = writeln!(out, "    {t} {name} = {tag}{};", Self::json_option(attr, name));
        }
        out.push_str("  }\n");
        Some(out)
    }

    /// Where a field sorts: its number, or a oneof's lowest.
    fn order(&self, f: &Field) -> u32 {
        if let Some(t) = f.attr.tag {
            return t;
        }
        let inner = split(&f.ty).and_then(|(_, a)| a.first().and_then(split)).map(|(n, _)| n);
        match inner.and_then(|n| self.enums.get(&n)) {
            Some(Enum::Oneof(members)) => members.iter().map(|m| m.1).min().unwrap_or(u32::MAX),
            _ => u32::MAX,
        }
    }

    fn drain(&mut self) {
        while let Some(name) = self.pending.pop() {
            let proto = self.message_name(&name);
            if self.defs.contains_key(&proto) {
                continue;
            }
            let Some(st) = self.structs.get(&name) else {
                self.errors.push(format!("{name}: no struct or enum of that name in the crate"));
                self.defs.insert(proto, String::new());
                continue;
            };
            if !st.tagged {
                self.errors.push(format!("{name}: no #[proto(N)] fields: derive Message and tag them"));
            }
            let mut fields = st.fields.clone();
            fields.sort_by_key(|f| self.order(f));
            self.defs.insert(proto.clone(), String::new());
            let mut body = format!("message {proto} {{\n");
            for f in &fields {
                match self.line(f) {
                    Some(l) => body.push_str(&l),
                    None => self.errors.push(format!("{name}.{}: no proto mapping for its type", f.name)),
                }
            }
            body.push_str("}\n");
            self.defs.insert(proto, body);
        }
    }
}

/// The `.proto` for one service, or `None` when it has no `#[grpc]`
/// method.
///
/// # Errors
/// A type with no proto mapping.
pub fn render(svc: &Service, structs: &BTreeMap<String, Struct>, enums: &BTreeMap<String, Enum>) -> Result<Option<String>, String> {
    let methods: Vec<_> = svc.methods.iter().filter(|m| m.grpc).collect();
    if methods.is_empty() {
        return Ok(None);
    }
    let mut w = Writer { structs, enums, defs: BTreeMap::new(), imports: BTreeSet::new(), pending: Vec::new(), errors: Vec::new() };
    let mut rpcs = String::new();
    for m in &methods {
        let (Some(i), Some(o)) = (w.name_of(&m.input, ""), w.name_of(&m.output, "")) else { continue };
        // Fully qualified: inside the service, a message named like a
        // method (`rpc Pay(Pay)`) would name the method.
        let qualify = |t: String| if t.contains('.') { format!(".{t}") } else { format!(".{}.{t}", svc.group) };
        let (i, o) = (qualify(i), qualify(o));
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
    for (name, body) in &w.defs {
        if body.is_empty() {
            errors.insert(format!("{name}: no definition"));
        }
    }
    if !errors.is_empty() {
        return Err(errors.into_iter().map(|e| format!("{}: {e}", svc.file.display())).collect::<Vec<_>>().join("\n"));
    }
    let imports: String = w.imports.iter().map(|i| format!("import \"{i}\";\n")).collect();
    let imports = if imports.is_empty() { imports } else { format!("\n{imports}") };
    let mut out = format!(
        "// The {} contract for gRPC clients. Written by `kakarot proto` from {}; edit\n// the Rust types and run it again.\nsyntax = \"proto3\";\n\npackage {};\n{imports}\nservice {} {{\n{rpcs}}}\n",
        svc.name,
        svc.file.display(),
        svc.group,
        svc.name
    );
    for body in w.defs.values() {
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
    let enums = scan::enums(&srcs);
    let mut out = BTreeMap::new();
    let services = scan::services(&srcs);
    for svc in &services {
        let Some(text) = render(svc, &structs, &enums)? else { continue };
        // Two services in one group get a file each.
        let shared = services.iter().filter(|s| s.group == svc.group && s.methods.iter().any(|m| m.grpc)).count() > 1;
        let file = if shared { format!("{}_{}.proto", svc.group, snake(&svc.name)) } else { format!("{}.proto", svc.group) };
        out.insert(dir.join("api").join(file), text);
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
