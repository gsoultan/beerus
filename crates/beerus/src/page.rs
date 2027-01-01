//! Keyset pagination: [`Page`], [`PageRequest`] and opaque, typed cursors.

use kinetio_http::json::{self, FromJson, ObjectWriter, ToJson};

use crate::encoding::{base64url_decode, base64url_encode};
use crate::error::{Error, Result};

/// One page of a keyset-paginated list. `next` is empty on the last page;
/// pass it back as the cursor to read the following page.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Page<T> {
    /// The items on this page.
    pub items: Vec<T>,
    /// The cursor of the next page; empty on the last one.
    pub next: String,
}

impl<T: ToJson> ToJson for Page<T> {
    fn write_json(&self, out: &mut Vec<u8>) {
        let mut o = ObjectWriter::new(out);
        o.field("items", &self.items);
        if !self.next.is_empty() {
            o.field("next", &self.next);
        }
        o.end();
    }
}

impl<T: FromJson> FromJson for Page<T> {
    fn from_json(parser: &mut json::Parser<'_>) -> std::result::Result<Self, json::Error> {
        let mut page = Page { items: Vec::new(), next: String::new() };
        let mut object = parser.object()?;
        while let Some(key) = object.next_key(parser)? {
            match &*key {
                "items" => page.items = FromJson::from_json(parser)?,
                "next" => page.next = FromJson::from_json(parser)?,
                _ => parser.skip_value()?,
            }
        }
        Ok(page)
    }
}

/// The page part of a list request: `?cursor=&limit=`. Flatten it into a
/// request with `#[http(flatten)]`.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct PageRequest {
    /// The cursor of the page to read; empty for the first.
    pub cursor: String,
    /// The page size asked for; 0 for the default.
    pub limit: i64,
}

impl PageRequest {
    /// The page size clamped to `[1, max]`, `default` when none was asked.
    #[must_use]
    pub fn size(&self, default: i64, max: i64) -> i64 {
        match self.limit {
            l if l <= 0 => default,
            l if l > max => max,
            l => l,
        }
    }
}

/// Protobuf: `repeated T items = 1; string next = 2;`, so a page can be
/// a gRPC response.
impl<T: kinetio_http::protobuf::Message> kinetio_http::protobuf::Message for Page<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        use kinetio_http::protobuf::{field, Plain};
        field::encode_repeated::<Plain, T>(1, &self.items, out);
        field::encode_single::<Plain, String>(2, &self.next, out);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire: kinetio_http::protobuf::WireType,
        reader: &mut kinetio_http::protobuf::Reader<'_>,
    ) -> std::result::Result<(), kinetio_http::protobuf::DecodeError> {
        use kinetio_http::protobuf::{field, Plain};
        match tag {
            1 => field::merge_repeated::<Plain, T>(&mut self.items, wire, reader),
            2 => field::merge_single::<Plain, String>(&mut self.next, wire, reader),
            _ => reader.skip(wire),
        }
    }
}

/// Protobuf: `string cursor = 1; int64 limit = 2;`, so a list request can
/// embed it as a message field.
impl kinetio_http::protobuf::Message for PageRequest {
    fn encode(&self, out: &mut Vec<u8>) {
        use kinetio_http::protobuf::{field, Plain};
        field::encode_single::<Plain, String>(1, &self.cursor, out);
        field::encode_single::<Plain, i64>(2, &self.limit, out);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire: kinetio_http::protobuf::WireType,
        reader: &mut kinetio_http::protobuf::Reader<'_>,
    ) -> std::result::Result<(), kinetio_http::protobuf::DecodeError> {
        use kinetio_http::protobuf::{field, Plain};
        match tag {
            1 => field::merge_single::<Plain, String>(&mut self.cursor, wire, reader),
            2 => field::merge_single::<Plain, i64>(&mut self.limit, wire, reader),
            _ => reader.skip(wire),
        }
    }
}

/// Turn a typed position, usually the last row's sort key, into an opaque
/// cursor. Cursors are encoded, not signed or encrypted: a client can read
/// and forge one. Use a cursor only as a position inside a query that is
/// already filtered to what the caller may see, never as proof of access.
pub fn encode_cursor<C: ToJson>(c: &C) -> String {
    base64url_encode(&json::to_vec(c))
}

/// Read a cursor made by [`encode_cursor`]. An empty cursor is `None`
/// (the first page).
///
/// # Errors
/// [`Code::INVALID`](crate::Code) with a `cursor` field problem when
/// malformed.
pub fn decode_cursor<C: FromJson>(s: &str) -> Result<Option<C>> {
    if s.is_empty() {
        return Ok(None);
    }
    base64url_decode(s)
        .and_then(|b| json::from_slice(&b).ok())
        .map(Some)
        .ok_or_else(|| Error::invalid("malformed cursor", [("cursor", "malformed")]))
}

/// Build a [`Page`] from rows fetched with `limit + 1`: the extra row only
/// signals that another page exists. `cursor_of` gives the position of the
/// last item on this page.
pub fn next_page<Row, T, C: ToJson>(
    mut rows: Vec<Row>,
    limit: usize,
    to_item: impl Fn(&Row) -> T,
    cursor_of: impl Fn(&Row) -> C,
) -> Page<T> {
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next = match rows.last() {
        Some(last) if more => encode_cursor(&cursor_of(last)),
        _ => String::new(),
    };
    Page { items: rows.iter().map(to_item).collect(), next }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Code;

    #[test]
    fn next_page_sets_the_cursor_only_when_more_rows_exist() {
        let p = next_page(vec![1, 2, 3], 2, |r| r * 10, |r| *r);
        assert_eq!(p.items, [10, 20]);
        assert_eq!(decode_cursor::<i64>(&p.next).ok().flatten(), Some(2));
        let last = next_page(vec![1, 2], 2, |r| *r, |r| *r);
        assert!(last.next.is_empty());
        assert_eq!(json::to_string(&last), r#"{"items":[1,2]}"#);
        assert_eq!(json::to_string(&p), format!(r#"{{"items":[10,20],"next":"{}"}}"#, p.next));
    }

    #[test]
    fn pages_travel_as_protobuf() {
        use kinetio_http::protobuf::Message;
        #[derive(Clone, Debug, Default, PartialEq, kinetio_http::protobuf::Message)]
        struct Item {
            #[proto(1)]
            id: String,
        }
        let p = Page { items: vec![Item { id: "a".into() }, Item { id: "b".into() }], next: "c".into() };
        assert_eq!(Page::<Item>::decode(&p.encode_to_vec()).unwrap(), p);
        let r = PageRequest { cursor: "x".into(), limit: 5 };
        assert_eq!(PageRequest::decode(&r.encode_to_vec()).unwrap(), r);
    }

    #[test]
    fn cursors_round_trip_and_reject_garbage() {
        let c = encode_cursor(&vec!["2026-01-01".to_owned(), "42".to_owned()]);
        assert_eq!(decode_cursor::<Vec<String>>(&c).ok().flatten().map(|v| v.len()), Some(2));
        assert_eq!(decode_cursor::<i64>("").ok(), Some(None));
        let e = decode_cursor::<i64>("%%%").err();
        assert_eq!(e.as_ref().map(|e| e.code), Some(Code::INVALID));
        assert!(e.is_some_and(|e| e.fields.contains_key("cursor")));
    }

    #[test]
    fn size_clamps() {
        let p = |limit| PageRequest { cursor: String::new(), limit };
        assert_eq!(p(0).size(20, 100), 20);
        assert_eq!(p(500).size(20, 100), 100);
        assert_eq!(p(7).size(20, 100), 7);
    }
}
