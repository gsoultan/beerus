//! A small parser over `proc_macro` tokens: attributes, struct fields,
//! trait methods. Types are kept as token text.

use proc_macro::{Delimiter, Spacing, TokenStream, TokenTree};

pub type Res<T> = Result<T, String>;

/// `#[name(args)]` or `#[name = ...]` or `#[name]`.
#[derive(Clone, Debug)]
pub struct Attr {
    pub name: String,
    pub args: Option<TokenStream>,
}

pub fn is_punct(t: &TokenTree, c: char) -> bool {
    matches!(t, TokenTree::Punct(p) if p.as_char() == c)
}

pub fn is_ident(t: &TokenTree, s: &str) -> bool {
    matches!(t, TokenTree::Ident(i) if i.to_string() == s)
}

/// Read leading attributes from `toks[*i..]`.
pub fn attrs(toks: &[TokenTree], i: &mut usize) -> Vec<Attr> {
    let mut out = Vec::new();
    while *i + 1 < toks.len() && is_punct(&toks[*i], '#') {
        let TokenTree::Group(g) = &toks[*i + 1] else { break };
        if g.delimiter() != Delimiter::Bracket {
            break;
        }
        let inner: Vec<TokenTree> = g.stream().into_iter().collect();
        let name = inner.first().map(ToString::to_string).unwrap_or_default();
        let args = match inner.get(1) {
            Some(TokenTree::Group(a)) if a.delimiter() == Delimiter::Parenthesis => Some(a.stream()),
            _ => None,
        };
        out.push(Attr { name, args });
        *i += 2;
    }
    out
}

/// Skip `pub`, `pub(crate)` and the like.
pub fn skip_vis(toks: &[TokenTree], i: &mut usize) -> String {
    let mut vis = String::new();
    if *i < toks.len() && is_ident(&toks[*i], "pub") {
        vis.push_str("pub");
        *i += 1;
        if let Some(TokenTree::Group(g)) = toks.get(*i) {
            if g.delimiter() == Delimiter::Parenthesis {
                vis = format!("pub({})", g.stream());
                *i += 1;
            }
        }
    }
    vis
}

/// Split at top-level commas, tracking `<...>` depth.
pub fn split_commas(toks: &[TokenTree]) -> Vec<Vec<TokenTree>> {
    let mut out = vec![Vec::new()];
    let mut depth = 0i32;
    let mut prev_dash = false;
    for t in toks {
        match t {
            TokenTree::Punct(p) if p.as_char() == '<' => depth += 1,
            TokenTree::Punct(p) if p.as_char() == '>' && !prev_dash => depth -= 1,
            TokenTree::Punct(p) if p.as_char() == ',' && depth == 0 => {
                out.push(Vec::new());
                prev_dash = false;
                continue;
            }
            _ => {}
        }
        prev_dash = matches!(t, TokenTree::Punct(p) if p.as_char() == '-' && p.spacing() == Spacing::Joint);
        out.last_mut().expect("one group").push(t.clone());
    }
    out.retain(|v| !v.is_empty());
    out
}

pub fn text(toks: &[TokenTree]) -> String {
    toks.iter().cloned().collect::<TokenStream>().to_string()
}

/// `key = "value"` pairs and bare flags of an attribute's arguments.
pub fn kv(args: &TokenStream) -> Res<Vec<(String, Option<String>)>> {
    let toks: Vec<TokenTree> = args.clone().into_iter().collect();
    let mut out = Vec::new();
    for part in split_commas(&toks) {
        match part.as_slice() {
            [TokenTree::Ident(k)] => out.push((k.to_string(), None)),
            [TokenTree::Ident(k), eq, TokenTree::Literal(v)] if is_punct(eq, '=') => out.push((k.to_string(), Some(unquote(&v.to_string())?))),
            [TokenTree::Literal(v)] => out.push((String::new(), Some(unquote(&v.to_string())?))),
            other => return Err(format!("unexpected attribute argument `{}`", text(other))),
        }
    }
    Ok(out)
}

pub fn unquote(lit: &str) -> Res<String> {
    lit.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .map(|s| s.replace("\\\"", "\"").replace("\\\\", "\\"))
        .ok_or_else(|| format!("expected a string literal, got {lit}"))
}

/// A named field of a struct.
#[derive(Debug)]
pub struct Field {
    pub attrs: Vec<Attr>,
    pub name: String,
    pub ty: String,
}

/// A struct with named fields.
#[derive(Debug)]
pub struct Struct {
    pub name: String,
    pub generics: bool,
    pub fields: Vec<Field>,
}

/// A unit-only enum.
#[derive(Debug)]
pub struct Enum {
    pub name: String,
    pub variants: Vec<(String, Vec<Attr>)>,
    pub unit_only: bool,
}

pub enum Item {
    Struct(Struct),
    Enum(Enum),
}

pub fn item(input: TokenStream) -> Res<Item> {
    let toks: Vec<TokenTree> = input.into_iter().collect();
    let mut i = 0;
    attrs(&toks, &mut i);
    skip_vis(&toks, &mut i);
    let kind = toks.get(i).map(ToString::to_string).unwrap_or_default();
    i += 1;
    let name = toks.get(i).map(ToString::to_string).ok_or("expected a name")?;
    i += 1;
    let generics = toks.get(i).is_some_and(|t| is_punct(t, '<'));
    let body = toks[i..]
        .iter()
        .find_map(|t| match t {
            TokenTree::Group(g) if g.delimiter() == Delimiter::Brace => Some(g.stream()),
            _ => None,
        })
        .ok_or("expected a struct with named fields or an enum")?;
    let body: Vec<TokenTree> = body.into_iter().collect();
    match kind.as_str() {
        "struct" => {
            let mut fields = Vec::new();
            for part in split_commas(&body) {
                let mut j = 0;
                let fattrs = attrs(&part, &mut j);
                skip_vis(&part, &mut j);
                let fname = part.get(j).map(ToString::to_string).ok_or("expected a field name")?;
                if !part.get(j + 1).is_some_and(|t| is_punct(t, ':')) {
                    return Err("expected `name: Type`".into());
                }
                fields.push(Field { attrs: fattrs, name: fname, ty: text(&part[j + 2..]) });
            }
            Ok(Item::Struct(Struct { name, generics, fields }))
        }
        "enum" => {
            let mut variants = Vec::new();
            let mut unit_only = true;
            for part in split_commas(&body) {
                let mut j = 0;
                let vattrs = attrs(&part, &mut j);
                let vname = part.get(j).map(ToString::to_string).ok_or("expected a variant")?;
                if part.len() > j + 1 && !is_punct(&part[j + 1], '=') {
                    unit_only = false;
                }
                variants.push((vname, vattrs));
            }
            Ok(Item::Enum(Enum { name, variants, unit_only }))
        }
        _ => Err("expected a struct or an enum".into()),
    }
}

/// The generic argument of `Outer<...>` when `ty`'s last path segment is
/// `outer`.
pub fn generic_of(ty: &str, outer: &str) -> Option<String> {
    let t = ty.replace(' ', "");
    let pat = format!("{outer}<");
    let start = t.match_indices(&pat).map(|(p, _)| p).find(|&p| p == 0 || t[..p].ends_with("::"))?;
    if !t[..start].chars().all(|c| c.is_alphanumeric() || c == ':' || c == '_') {
        return None;
    }
    let inner = &t[start + outer.len() + 1..];
    let inner = inner.strip_suffix('>')?;
    Some(inner.to_owned())
}

pub fn pascal(snake: &str) -> String {
    snake
        .trim_start_matches("r#")
        .split('_')
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut c = w.chars();
            c.next().map(|f| f.to_ascii_uppercase().to_string() + c.as_str()).unwrap_or_default()
        })
        .collect()
}

pub fn shouty(snake: &str) -> String {
    snake.trim_start_matches("r#").to_ascii_uppercase()
}

pub fn compile_error(msg: &str) -> TokenStream {
    format!("::core::compile_error!({msg:?});").parse().expect("compile_error parses")
}
