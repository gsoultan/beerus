//! Type descriptions: JSON Schema for OpenAPI documents, built from Rust
//! types through the [`Schema`] trait. `#[derive(Schema)]` implements it
//! for structs and enums.

use std::any::TypeId;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use kinetio_http::json::{ObjectWriter, ToJson};

/// A JSON Schema (the OpenAPI 3.1 dialect), the subset kakarot writes.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SchemaObject {
    /// `$ref` to a named schema.
    pub reference: Option<String>,
    /// `type`; two entries make a nullable type such as `["string","null"]`.
    pub types: Vec<&'static str>,
    /// `format`, such as `date-time` or `int64`.
    pub format: Option<&'static str>,
    /// `properties` of an object.
    pub properties: BTreeMap<String, SchemaObject>,
    /// `required` properties.
    pub required: Vec<String>,
    /// `items` of an array.
    pub items: Option<Box<SchemaObject>>,
    /// `additionalProperties` of a map.
    pub additional_properties: Option<Box<SchemaObject>>,
    /// `enum` values of a string enum.
    pub enum_values: Vec<String>,
}

impl SchemaObject {
    /// A schema of one JSON type.
    #[must_use]
    pub fn of(ty: &'static str) -> SchemaObject {
        SchemaObject { types: vec![ty], ..SchemaObject::default() }
    }

    /// This schema with a `format`.
    #[must_use]
    pub fn format(mut self, format: &'static str) -> SchemaObject {
        self.format = Some(format);
        self
    }

    /// A reference to a named schema.
    #[must_use]
    pub fn reference(name: &str) -> SchemaObject {
        SchemaObject { reference: Some(format!("#/components/schemas/{name}")), ..SchemaObject::default() }
    }

    /// An empty object schema, to add properties to.
    #[must_use]
    pub fn object() -> SchemaObject {
        SchemaObject::of("object")
    }

    /// Add a property; `required` lists it in `required`.
    pub fn property(&mut self, name: &str, schema: SchemaObject, required: bool) {
        self.properties.insert(name.to_owned(), schema);
        if required {
            self.required.push(name.to_owned());
        }
    }

    /// This schema allowing `null` too.
    #[must_use]
    pub fn nullable(mut self) -> SchemaObject {
        if self.reference.is_none() && !self.types.contains(&"null") && !self.types.is_empty() {
            self.types.push("null");
        }
        self
    }
}

impl ToJson for SchemaObject {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        if let Some(r) = &self.reference {
            o.field("$ref", r);
        }
        match self.types.as_slice() {
            [] => {}
            [one] => o.field("type", one),
            many => o.field("type", many),
        }
        if let Some(f) = self.format {
            o.field("format", f);
        }
        if !self.properties.is_empty() {
            o.field("properties", &self.properties);
        }
        if !self.required.is_empty() {
            o.field("required", &self.required);
        }
        if let Some(i) = &self.items {
            o.field("items", &**i);
        }
        if let Some(a) = &self.additional_properties {
            o.field("additionalProperties", &**a);
        }
        if !self.enum_values.is_empty() {
            o.field("enum", &self.enum_values);
        }
        o.end();
    }
}

/// Collects named schemas while types are described, so a type used in
/// many places is written once under `components/schemas`.
#[derive(Debug, Default)]
pub struct SchemaGen {
    /// The named schemas so far.
    pub defs: BTreeMap<String, SchemaObject>,
    names: HashMap<TypeId, String>,
}

impl SchemaGen {
    /// An empty generator.
    #[must_use]
    pub fn new() -> SchemaGen {
        SchemaGen::default()
    }

    /// The schema of `T`.
    pub fn schema<T: Schema + ?Sized>(&mut self) -> SchemaObject {
        T::schema(self)
    }

    /// A reference to the named schema of `T`, building it with `build`
    /// the first time. Recursive types are fine.
    pub fn named<T: 'static + ?Sized>(&mut self, name: &str, build: impl FnOnce(&mut SchemaGen) -> SchemaObject) -> SchemaObject {
        if let Some(n) = self.names.get(&TypeId::of::<T>()) {
            return SchemaObject::reference(n);
        }
        let base: String = name.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
        let mut n = base.clone();
        let mut i = 2;
        while self.defs.contains_key(&n) {
            n = format!("{base}{i}");
            i += 1;
        }
        self.names.insert(TypeId::of::<T>(), n.clone());
        self.defs.insert(n.clone(), SchemaObject::default());
        let s = build(self);
        self.defs.insert(n.clone(), s);
        SchemaObject::reference(&n)
    }
}

/// A type that can describe itself as JSON Schema.
pub trait Schema {
    /// This type's schema.
    fn schema(g: &mut SchemaGen) -> SchemaObject;
    /// Whether a struct field of this type may be absent or null; true for
    /// `Option`.
    fn optional() -> bool {
        false
    }
}

macro_rules! leaf {
    ($ty:ty, $json:expr) => {
        impl Schema for $ty {
            fn schema(_: &mut SchemaGen) -> SchemaObject {
                SchemaObject::of($json)
            }
        }
    };
    ($ty:ty, $json:expr, $format:expr) => {
        impl Schema for $ty {
            fn schema(_: &mut SchemaGen) -> SchemaObject {
                SchemaObject::of($json).format($format)
            }
        }
    };
}

leaf!(String, "string");
leaf!(str, "string");
leaf!(char, "string");
leaf!(bool, "boolean");
leaf!(i8, "integer", "int32");
leaf!(i16, "integer", "int32");
leaf!(i32, "integer", "int32");
leaf!(u8, "integer", "int32");
leaf!(u16, "integer", "int32");
leaf!(u32, "integer", "int32");
leaf!(i64, "integer", "int64");
leaf!(u64, "integer", "int64");
leaf!(isize, "integer", "int64");
leaf!(usize, "integer", "int64");
leaf!(f32, "number");
leaf!(f64, "number");

impl Schema for () {
    fn schema(_: &mut SchemaGen) -> SchemaObject {
        SchemaObject::object()
    }
}

impl<T: Schema> Schema for Option<T> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        T::schema(g).nullable()
    }
    fn optional() -> bool {
        true
    }
}

impl<T: Schema> Schema for Vec<T> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        SchemaObject { items: Some(Box::new(T::schema(g))), ..SchemaObject::of("array") }
    }
}

impl<T: Schema> Schema for [T] {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        Vec::<T>::schema(g)
    }
}

impl<T: Schema + ?Sized> Schema for Box<T> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        T::schema(g)
    }
}

impl<T: Schema + ?Sized> Schema for Rc<T> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        T::schema(g)
    }
}

impl<K, V: Schema> Schema for BTreeMap<K, V> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        SchemaObject { additional_properties: Some(Box::new(V::schema(g))), ..SchemaObject::object() }
    }
}

impl<K, V: Schema, S> Schema for HashMap<K, V, S> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        BTreeMap::<K, V>::schema(g)
    }
}

impl<T: Schema + 'static> Schema for crate::page::Page<T> {
    fn schema(g: &mut SchemaGen) -> SchemaObject {
        let mut s = SchemaObject::object();
        s.property("items", Vec::<T>::schema(g), true);
        s.property("next", SchemaObject::of("string"), false);
        s
    }
}

impl Schema for kinetio_http::json::Value {
    fn schema(_: &mut SchemaGen) -> SchemaObject {
        SchemaObject::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kinetio_http::json;

    #[test]
    fn named_schemas_are_written_once() {
        struct Node;
        impl Schema for Node {
            fn schema(g: &mut SchemaGen) -> SchemaObject {
                g.named::<Node>("Node", |g| {
                    let mut s = SchemaObject::object();
                    s.property("children", Vec::<Node>::schema(g), true);
                    s.property("label", Option::<String>::schema(g), false);
                    s
                })
            }
        }
        let mut g = SchemaGen::new();
        let r = g.schema::<Node>();
        assert_eq!(json::to_string(&r), r##"{"$ref":"#/components/schemas/Node"}"##);
        assert_eq!(
            json::to_string(&g.defs["Node"]),
            r##"{"type":"object","properties":{"children":{"type":"array","items":{"$ref":"#/components/schemas/Node"}},"label":{"type":["string","null"]}},"required":["children"]}"##
        );
    }
}
