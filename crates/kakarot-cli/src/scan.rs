//! Reads a crate's sources: which layer each file is in, what it uses,
//! its structs and its `#[kakarot::service]` traits.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use syn::visit::Visit;

/// One `.rs` file under `src/`.
pub struct Source {
    /// Relative to the project.
    pub rel: PathBuf,
    /// `domain`, `usecase`, ... or `""` for the crate root and `main`.
    pub layer: String,
    /// The parsed file.
    pub file: syn::File,
}

/// A path the file refers to, with its line.
pub struct Ref {
    /// `crate::data::PgOrders`, `kakarot_data::outbox`, ...
    pub path: Vec<String>,
    /// 1-based.
    pub line: usize,
}

/// What a `#[proto(...)]` attribute says: a field number, flags such as
/// `sint` or `oneof`, and options such as `json = "..."`.
#[derive(Clone, Default)]
pub struct ProtoAttr {
    /// The field number.
    pub tag: Option<u32>,
    /// `sint`, `fixed`, `key_sint`, `key_fixed`, `oneof`.
    pub flags: Vec<String>,
    /// `json`, `name`, `wkt`.
    pub options: BTreeMap<String, String>,
}

impl ProtoAttr {
    /// Whether `flag` is set.
    pub fn has(&self, flag: &str) -> bool {
        self.flags.iter().any(|f| f == flag)
    }
}

/// A protobuf field of a struct.
#[derive(Clone)]
pub struct Field {
    /// The Rust name.
    pub name: String,
    /// Its type.
    pub ty: syn::Type,
    /// Its `#[proto]`.
    pub attr: ProtoAttr,
}

/// A struct and its protobuf fields.
pub struct Struct {
    /// Its fields, in source order.
    pub fields: Vec<Field>,
    /// Whether any field has a `#[proto]` attribute, or the struct has
    /// none at all.
    pub tagged: bool,
    /// The struct's own `#[proto(name = ..., wkt = ...)]`.
    pub attr: ProtoAttr,
}

/// An enum that derives `Enumeration` or `Oneof`.
pub enum Enum {
    /// Values: the `.proto` name and the number.
    Enumeration(Vec<(String, i64)>),
    /// Members: the `.proto` name, the field number, the type and its
    /// `#[proto]`.
    Oneof(Vec<(String, u32, syn::Type, ProtoAttr)>),
}

/// What kind of call a service method is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `async fn(ctx, In) -> Result<Out>`.
    Unary,
    /// `fn(ctx, In) -> Messages<Out>`.
    ServerStream,
    /// `async fn(ctx, Messages<In>) -> Result<Out>`.
    ClientStream,
    /// `async fn(ctx, Messages<In>, Sink<Out>) -> Result<()>`.
    Bidi,
}

/// One method of a service trait.
pub struct Method {
    /// The Rust name.
    pub name: String,
    /// `METHOD /path`, when exposed over HTTP.
    pub http: Option<(String, usize)>,
    /// The topic, when it handles a queue.
    pub queue: Option<(String, usize)>,
    /// Whether it is exposed over gRPC.
    pub grpc: bool,
    /// The call shape.
    pub kind: Kind,
    /// The message type in.
    pub input: syn::Type,
    /// The message type out.
    pub output: syn::Type,
    /// Its line.
    pub line: usize,
}

/// A `#[kakarot::service("group")]` trait.
pub struct Service {
    /// The group, which is also the proto package.
    pub group: String,
    /// The trait's name.
    pub name: String,
    /// Its methods.
    pub methods: Vec<Method>,
    /// Where it is.
    pub file: PathBuf,
}

/// Every source file of the crate at `dir`.
///
/// # Errors
/// When there is no `src/`, or a file does not parse.
pub fn sources(dir: &Path) -> Result<Vec<Source>, String> {
    let src = dir.join("src");
    if !src.is_dir() {
        return Err(format!("kakarot: no src/ in {}", dir.display()));
    }
    let mut files = Vec::new();
    walk(&src, &mut files).map_err(|e| format!("kakarot: {}: {e}", src.display()))?;
    files.sort();
    let mut out = Vec::new();
    for path in files {
        let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let rel = path.strip_prefix(dir).unwrap_or(&path).to_path_buf();
        let file = syn::parse_file(&text).map_err(|e| format!("{}:{}: {e}", rel.display(), e.span().start().line))?;
        let under = path.strip_prefix(&src).unwrap_or(&path);
        let first = under.components().next().map(|c| c.as_os_str().to_string_lossy().into_owned()).unwrap_or_default();
        let layer = first.strip_suffix(".rs").unwrap_or(&first).to_owned();
        let layer = if matches!(layer.as_str(), "lib" | "main" | "bin") { String::new() } else { layer };
        out.push(Source { rel, layer, file });
    }
    Ok(out)
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for e in fs::read_dir(dir)? {
        let p = e?.path();
        if p.is_dir() {
            walk(&p, out)?;
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
    Ok(())
}

struct Paths(Vec<Ref>);

impl<'a> Visit<'a> for Paths {
    fn visit_path(&mut self, p: &'a syn::Path) {
        let segs: Vec<String> = p.segments.iter().map(|s| s.ident.to_string()).collect();
        if segs.len() > 1 {
            let line = p.segments.first().map_or(0, |s| s.ident.span().start().line);
            self.0.push(Ref { path: segs, line });
        }
        syn::visit::visit_path(self, p);
    }

    fn visit_item_use(&mut self, u: &'a syn::ItemUse) {
        let line = u.use_token.span.start().line;
        flatten(&u.tree, &mut Vec::new(), line, &mut self.0);
    }
}

fn flatten(t: &syn::UseTree, prefix: &mut Vec<String>, line: usize, out: &mut Vec<Ref>) {
    match t {
        syn::UseTree::Path(p) => {
            prefix.push(p.ident.to_string());
            flatten(&p.tree, prefix, line, out);
            prefix.pop();
        }
        syn::UseTree::Name(n) => out.push(Ref { path: [prefix.as_slice(), &[n.ident.to_string()]].concat(), line }),
        syn::UseTree::Rename(r) => out.push(Ref { path: [prefix.as_slice(), &[r.ident.to_string()]].concat(), line }),
        syn::UseTree::Glob(_) => out.push(Ref { path: prefix.clone(), line }),
        syn::UseTree::Group(g) => {
            for t in &g.items {
                flatten(t, prefix, line, out);
            }
        }
    }
}

/// The paths `file` refers to, in `use` items and in code.
pub fn refs(file: &syn::File) -> Vec<Ref> {
    let mut v = Paths(Vec::new());
    v.visit_file(file);
    v.0
}

fn items<'a>(items: &'a [syn::Item], out: &mut Vec<&'a syn::Item>) {
    for it in items {
        out.push(it);
        if let syn::Item::Mod(m) = it {
            if let Some((_, inner)) = &m.content {
                self::items(inner, out);
            }
        }
    }
}

fn all_items(file: &syn::File) -> Vec<&syn::Item> {
    let mut out = Vec::new();
    items(&file.items, &mut out);
    out
}

/// The `#[proto(...)]` among `attrs`, if there is one.
pub fn proto_attr(attrs: &[syn::Attribute]) -> Option<ProtoAttr> {
    use syn::punctuated::Punctuated;
    let a = attrs.iter().find(|a| a.path().is_ident("proto"))?;
    let mut out = ProtoAttr::default();
    let args = a.parse_args_with(Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated).ok()?;
    for e in args {
        match e {
            syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Int(i), .. }) => out.tag = i.base10_parse().ok(),
            syn::Expr::Path(p) => out.flags.extend(p.path.get_ident().map(ToString::to_string)),
            syn::Expr::Assign(a) => {
                let (syn::Expr::Path(k), syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(v), .. })) = (&*a.left, &*a.right) else { continue };
                if let Some(k) = k.path.get_ident() {
                    out.options.insert(k.to_string(), v.value());
                }
            }
            _ => {}
        }
    }
    Some(out)
}

fn derives(attrs: &[syn::Attribute], what: &str) -> bool {
    use syn::punctuated::Punctuated;
    attrs.iter().filter(|a| a.path().is_ident("derive")).any(|a| {
        a.parse_args_with(Punctuated::<syn::Path, syn::Token![,]>::parse_terminated)
            .is_ok_and(|ps| ps.iter().any(|p| p.segments.last().is_some_and(|s| s.ident == what)))
    })
}

/// `InProgress` as `in_progress`, as kinetio-http names enum values and
/// oneof members.
pub fn snake(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// The `Enumeration` and `Oneof` enums of every file, by name.
pub fn enums(srcs: &[Source]) -> BTreeMap<String, Enum> {
    let mut out = BTreeMap::new();
    for s in srcs {
        for it in all_items(&s.file) {
            let syn::Item::Enum(e) = it else { continue };
            let name = e.ident.to_string();
            if derives(&e.attrs, "Enumeration") {
                let values = e
                    .variants
                    .iter()
                    .filter_map(|v| {
                        let syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Int(n), .. }) = &v.discriminant.as_ref()?.1 else { return None };
                        let ident = v.ident.to_string();
                        let proto = proto_attr(&v.attrs).and_then(|a| a.options.get("name").cloned()).unwrap_or_else(|| snake(ident.trim_start_matches("r#")).to_ascii_uppercase());
                        Some((proto, n.base10_parse().ok()?))
                    })
                    .collect();
                out.insert(name, Enum::Enumeration(values));
            } else if derives(&e.attrs, "Oneof") {
                let members = e
                    .variants
                    .iter()
                    .filter_map(|v| {
                        let attr = proto_attr(&v.attrs)?;
                        let ty = v.fields.iter().next()?.ty.clone();
                        let ident = v.ident.to_string();
                        let proto = attr.options.get("name").cloned().unwrap_or_else(|| snake(ident.trim_start_matches("r#")));
                        Some((proto, attr.tag?, ty, attr))
                    })
                    .collect();
                out.insert(name, Enum::Oneof(members));
            }
        }
    }
    out
}

/// The structs of every file, by name.
pub fn structs(srcs: &[Source]) -> BTreeMap<String, Struct> {
    let mut out = BTreeMap::new();
    for s in srcs {
        for it in all_items(&s.file) {
            let syn::Item::Struct(st) = it else { continue };
            let mut fields = Vec::new();
            let mut any = false;
            for f in &st.fields {
                any = true;
                if let (Some(attr), Some(name)) = (proto_attr(&f.attrs), &f.ident) {
                    if attr.tag.is_some() || attr.has("oneof") {
                        fields.push(Field { name: name.to_string().trim_start_matches("r#").to_owned(), ty: f.ty.clone(), attr });
                    }
                }
            }
            let tagged = !fields.is_empty() || !any;
            // Names repeat across layers (a usecase called after its input
            // type): the one with protobuf tags is the message.
            let name = st.ident.to_string();
            if out.get(&name).is_some_and(|s: &Struct| !s.fields.is_empty() || (s.tagged && !tagged)) {
                continue;
            }
            out.insert(name, Struct { fields, tagged, attr: proto_attr(&st.attrs).unwrap_or_default() });
        }
    }
    out
}

/// The last segment of a type path and its generic arguments.
pub fn split(ty: &syn::Type) -> Option<(String, Vec<syn::Type>)> {
    let syn::Type::Path(p) = ty else { return None };
    let last = p.path.segments.last()?;
    let args = match &last.arguments {
        syn::PathArguments::AngleBracketed(a) => a
            .args
            .iter()
            .filter_map(|g| match g {
                syn::GenericArgument::Type(t) => Some(t.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    Some((last.ident.to_string(), args))
}

fn attr_str(attrs: &[syn::Attribute], name: &str) -> Option<(String, usize)> {
    let a = attrs.iter().find(|a| a.path().is_ident(name))?;
    let lit = a.parse_args::<syn::LitStr>().ok()?;
    Some((lit.value(), a.pound_token.span.start().line))
}

fn group_of(attrs: &[syn::Attribute]) -> Option<String> {
    let a = attrs.iter().find(|a| a.path().segments.last().is_some_and(|s| s.ident == "service"))?;
    a.parse_args::<syn::LitStr>().ok().map(|l| l.value())
}

fn method(f: &syn::TraitItemFn) -> Option<Method> {
    let inputs: Vec<&syn::Type> = f
        .sig
        .inputs
        .iter()
        .filter_map(|a| match a {
            syn::FnArg::Typed(t) => Some(&*t.ty),
            syn::FnArg::Receiver(_) => None,
        })
        .collect();
    let ret = match &f.sig.output {
        syn::ReturnType::Type(_, t) => (**t).clone(),
        syn::ReturnType::Default => return None,
    };
    let (ret_name, ret_args) = split(&ret)?;
    let first = |t: &syn::Type| split(t).and_then(|(_, a)| a.into_iter().next());
    let (kind, input, output) = match (inputs.as_slice(), ret_name.as_str()) {
        ([_, i], "Messages") => (Kind::ServerStream, (*i).clone(), ret_args.first()?.clone()),
        ([_, i], _) if split(i)?.0 == "Messages" => (Kind::ClientStream, first(i)?, ret_args.first()?.clone()),
        ([_, i], _) => (Kind::Unary, (*i).clone(), ret_args.first()?.clone()),
        ([_, i, o], _) => (Kind::Bidi, first(i)?, first(o)?),
        _ => return None,
    };
    Some(Method {
        name: f.sig.ident.to_string(),
        http: attr_str(&f.attrs, "http"),
        queue: attr_str(&f.attrs, "queue"),
        grpc: f.attrs.iter().any(|a| a.path().is_ident("grpc")),
        kind,
        input,
        output,
        line: f.sig.ident.span().start().line,
    })
}

/// The service traits of every file.
pub fn services(srcs: &[Source]) -> Vec<Service> {
    let mut out = Vec::new();
    for s in srcs {
        for it in all_items(&s.file) {
            let syn::Item::Trait(t) = it else { continue };
            let Some(group) = group_of(&t.attrs) else { continue };
            let methods = t
                .items
                .iter()
                .filter_map(|i| match i {
                    syn::TraitItem::Fn(f) => method(f),
                    _ => None,
                })
                .collect();
            out.push(Service { group, name: t.ident.to_string(), methods, file: s.rel.clone() });
        }
    }
    out
}

/// `place_order` as `PlaceOrder`, the way the macro names gRPC methods.
pub fn pascal(s: &str) -> String {
    s.split('_')
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut c = w.chars();
            c.next().map(|f| f.to_ascii_uppercase().to_string() + c.as_str()).unwrap_or_default()
        })
        .collect()
}
