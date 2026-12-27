use std::fmt::Write;

use proc_macro::TokenStream;

use crate::parse::{self, kv, Attr, Item, Res};

/// The JSON name: `#[json(rename = "...")]` or the field name.
pub fn json_name(name: &str, attrs: &[Attr]) -> Res<String> {
    for a in attrs.iter().filter(|a| a.name == "json") {
        if let Some(args) = &a.args {
            for (k, v) in kv(args)? {
                if k == "rename" {
                    return v.ok_or_else(|| "expected #[json(rename = \"...\")]".to_owned());
                }
            }
        }
    }
    Ok(name.trim_start_matches("r#").to_owned())
}

pub fn derive(input: TokenStream) -> Res<String> {
    match parse::item(input)? {
        Item::Struct(s) => {
            if s.generics {
                return Err("#[derive(Schema)] does not support generic types; implement kakarot::Schema by hand".into());
            }
            let mut props = String::new();
            for f in &s.fields {
                let name = json_name(&f.name, &f.attrs)?;
                let ty = &f.ty;
                let _ = write!(props, "s.property({name:?}, g.schema::<{ty}>(), !<{ty} as ::kakarot::Schema>::optional());");
            }
            let n = &s.name;
            Ok(format!(
                "impl ::kakarot::Schema for {n} {{ fn schema(g: &mut ::kakarot::SchemaGen) -> ::kakarot::SchemaObject {{ \
                 g.named::<{n}>({n:?}, |g| {{ let _ = &g; let mut s = ::kakarot::SchemaObject::object(); {props} s }}) }} }}"
            ))
        }
        Item::Enum(e) => {
            if !e.unit_only {
                return Err("#[derive(Schema)] supports enums of unit variants only".into());
            }
            let mut values = String::new();
            for (v, attrs) in &e.variants {
                let _ = write!(values, "{:?}.to_owned(),", json_name(v, attrs)?);
            }
            let n = &e.name;
            Ok(format!(
                "impl ::kakarot::Schema for {n} {{ fn schema(g: &mut ::kakarot::SchemaGen) -> ::kakarot::SchemaObject {{ \
                 g.named::<{n}>({n:?}, |_| {{ let mut s = ::kakarot::SchemaObject::of(\"string\"); s.enum_values = vec![{values}]; s }}) }} }}"
            ))
        }
    }
}
