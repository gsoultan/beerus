use std::fmt::Write;

use proc_macro::TokenStream;

use crate::parse::{self, kv, Item, Res};
use crate::schema::json_name;

enum Source {
    Body,
    Path(String),
    Query(String),
    Header(String),
    Flatten,
}

pub fn derive(input: TokenStream) -> Res<String> {
    let Item::Struct(s) = parse::item(input)? else {
        return Err("#[derive(HttpRequest)] needs a struct with named fields".into());
    };
    if s.generics {
        return Err("#[derive(HttpRequest)] does not support generic types".into());
    }
    const D: &str = "::kakarot::httpx::derive";
    let (mut body_arms, mut params, mut describe, mut body_schema) = (String::new(), String::new(), String::new(), String::new());
    for f in &s.fields {
        let mut src = Source::Body;
        for a in f.attrs.iter().filter(|a| a.name == "http") {
            let args = a.args.as_ref().ok_or("expected #[http(path = \"...\")], query, header or flatten")?;
            for (k, v) in kv(args)? {
                src = match (k.as_str(), v) {
                    ("path", Some(v)) => Source::Path(v),
                    ("query", Some(v)) => Source::Query(v),
                    ("header", Some(v)) => Source::Header(v),
                    ("flatten", None) => Source::Flatten,
                    (other, _) => return Err(format!("unknown #[http({other})]; expected path, query, header or flatten")),
                };
            }
        }
        let (name, ty) = (&f.name, &f.ty);
        let json = json_name(name, &f.attrs)?;
        if !matches!(src, Source::Flatten) {
            let _ = write!(body_arms, "{json:?} => out.{name} = {D}::json::FromJson::from_json(&mut p).map_err({D}::json_error)?,");
        }
        match &src {
            Source::Body => {
                let _ = write!(body_schema, "s.property({json:?}, g.schema::<{ty}>(), !<{ty} as ::kakarot::Schema>::optional());");
            }
            Source::Path(p) => {
                let _ = write!(params, "{D}::set(&mut out.{name}, &{D}::path(input, {p:?}), {p:?}, &mut problems);");
                let _ = write!(describe, "params.push({D}::param({p:?}, \"path\", true, g.schema::<{ty}>()));");
            }
            Source::Query(q) => {
                let _ = write!(params, "{D}::set(&mut out.{name}, &input.query({q:?}), {q:?}, &mut problems);");
                let _ = write!(describe, "params.push({D}::param({q:?}, \"query\", false, g.schema::<{ty}>()));");
            }
            Source::Header(h) => {
                let _ = write!(params, "{D}::set(&mut out.{name}, &{D}::header(input, {h:?}), {h:?}, &mut problems);");
                let _ = write!(describe, "params.push({D}::param({h:?}, \"header\", false, g.schema::<{ty}>()));");
            }
            Source::Flatten => {
                let _ = write!(params, "{D}::flatten(&mut out.{name}, input, &mut problems)?;");
                let _ = write!(describe, "params.extend(<{ty} as ::kakarot::httpx::FromHttp>::describe(g).params);");
            }
        }
    }
    let n = &s.name;
    let body = if body_schema.is_empty() {
        "None".to_owned()
    } else {
        format!("{{ let mut s = ::kakarot::SchemaObject::object(); {body_schema} Some(s) }}")
    };
    Ok(format!(
        "impl ::kakarot::httpx::FromHttp for {n} {{
            fn from_http(input: &::kakarot::httpx::HttpInput<'_>) -> ::kakarot::Result<Self> {{
                let mut out: Self = ::core::default::Default::default();
                if input.has_body() {{
                    let mut p = {D}::json::Parser::new(input.body());
                    let mut obj = p.object().map_err({D}::json_error)?;
                    while let Some(k) = obj.next_key(&mut p).map_err({D}::json_error)? {{
                        match &*k {{
                            {body_arms}
                            other => return Err({D}::unknown_field(other)),
                        }}
                    }}
                    p.finish().map_err({D}::json_error)?;
                }}
                let mut problems: ::std::vec::Vec<(::std::string::String, ::std::string::String)> = ::std::vec::Vec::new();
                {params}
                if problems.is_empty() {{ Ok(out) }} else {{ Err(::kakarot::Error::invalid(\"invalid request parameters\", problems)) }}
            }}
            fn describe(g: &mut ::kakarot::SchemaGen) -> ::kakarot::httpx::RequestShape {{
                let _ = &g;
                let mut params = ::std::vec::Vec::new();
                {describe}
                ::kakarot::httpx::RequestShape {{ params, body: {body} }}
            }}
        }}"
    ))
}
