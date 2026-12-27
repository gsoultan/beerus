# Protobuf clients

A kakarot gRPC service is defined by a Rust trait, and its domain types derive kinetio-http's `Message`, so the server speaks protobuf from the start; it also answers gRPC calls encoded as JSON, gRPC-Web and Connect. Clients in other languages want a `.proto` file. `kakarot proto` writes it from the same types, with no protoc step on the Rust side.

## Write the file

`kakarot proto [dir]` writes `api/<group>.proto` for every service with `#[grpc]` methods. The group is the one named in `#[kakarot::service("order")]`, so that gives `api/order.proto`, with `package order;` and `service OrderService`. Two services in the same group get `api/<group>_<service>.proto` each (`api/shop_payment_service.proto`).

```console
$ kakarot proto        # writes api/order.proto
$ kakarot check        # fails when api/order.proto is out of date
```

Commit the file. A change that would break existing clients then shows up as a diff of the `.proto` file in review, and `kakarot check` in CI catches a file nobody regenerated. The file compiles with protoc, and `examples/orders/api/order.proto` is the contract a Python client built with `grpcio-tools` uses against the orders example.

Methods are named in PascalCase (`place_order` is `PlaceOrder`), and the rpc lines name their messages fully qualified (`rpc PlaceOrder(.order.PlaceOrder) returns (.order.Order)`), because inside a service protoc would read a message named like its method as the method.

## How Rust types map

| Rust | Protobuf |
|---|---|
| `String` | `string` |
| `bool` | `bool` |
| `i32` (`i8`, `i16`) / `i64` | `int32` / `int64`; with `sint`: `sint32` / `sint64`; with `fixed`: `sfixed32` / `sfixed64` |
| `u32` (`u8`, `u16`) / `u64` | `uint32` / `uint64`; with `fixed`: `fixed32` / `fixed64` |
| `f32` / `f64` | `float` / `double` |
| `Vec<u8>` | `bytes` |
| a struct deriving `Message` | `message`, named after the struct, or the last part of `#[proto(name = "pkg.Msg")]` |
| an enum deriving `Enumeration` | `enum` |
| `Option<T>` | `optional T` (the client can tell "not sent" from zero) |
| `Option<E>` with `#[proto(oneof)]`, `E` deriving `Oneof` | `oneof` |
| `Vec<T>` | `repeated T` |
| `BTreeMap<K, V>`, `HashMap<K, V>` | `map<K, V>`; `key_sint` / `key_fixed` for the key's encoding |
| `Box<T>`, `Rc<T>`, `Arc<T>` | `T` |
| a struct with `#[proto(wkt = "timestamp")]` | `google.protobuf.Timestamp`, imported; also `duration`, `field_mask`, `struct`, `list`, `value`, `any`, `empty`, and `wrapper` (`StringValue`, `Int64Value`, ... by the type of its `value` field) |
| `Page<T>` | `message TPage { repeated T items = 1; string next = 2; }` |
| `PageRequest` | `message PageRequest { string cursor = 1; int64 limit = 2; }` |
| `Messages<T>` in or out | `stream T` |

Further rules:

- **Field names** are the Rust names, or `#[proto(N, name = "...")]`. The JSON name is protoc's default (`customer_id` is `customerId`) unless `json = "..."` says otherwise, which the file then carries as `[json_name = "..."]`.
- **Left out:** fields without a `#[proto]` attribute.
- **Enum values** are the variant names in SHOUTING_SNAKE_CASE (`InProgress` is `IN_PROGRESS`), or `#[proto(name = "...")]`, with the variant's number.
- `SystemTime` has no mapping: carry an RFC 3339 `String` (`kakarot::encoding::rfc3339`), or a struct with `wkt = "timestamp"`.

`kakarot proto` fails with the struct and field it cannot map, and the name of a type it cannot find in the crate.

## Field numbers

Every field carries its number, `#[proto(N)]`, so fields can be reordered and renamed freely without breaking clients. Never reuse a number: when a field is removed, leave its number unused.

```rust
#[derive(Clone, Debug, Default, ToJson, FromJson, Message)]
pub struct Order {
    #[proto(1)]
    pub id: String,
    #[proto(3)]
    pub status: Status,
    #[proto(7)]
    pub note: String,
}
```

## Enums

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Enumeration)]
pub enum Status {
    #[default]
    Unspecified = 0,
    Pending = 1,
    Paid = 2,
}
```

```proto
enum Status {
  UNSPECIFIED = 0;
  PENDING = 1;
  PAID = 2;
}
```

Every variant needs its number, and the default is number 0. A number this enum does not know decodes as the default. Protobuf scopes enum values by package, not by enum, so two enums in one package cannot both have `UNSPECIFIED`: name them `#[proto(name = "STATUS_UNSPECIFIED")]`.

## Oneof

```rust
#[derive(Clone, Debug, Oneof)]
pub enum Method {
    #[proto(2)]
    Card(Card),
    #[proto(3)]
    Voucher(String),
}

#[derive(Clone, Debug, Default, Message)]
pub struct Pay {
    #[proto(1)]
    pub order_id: String,
    #[proto(oneof)]
    pub method: Option<Method>,
}
```

```proto
message Pay {
  string order_id = 1;
  oneof method {
    Card card = 2;
    string voucher = 3;
  }
}
```

The member names are the snake_case of the variants. Check in `Validate` that one is set if the operation needs it, so the rule also holds over HTTP.
