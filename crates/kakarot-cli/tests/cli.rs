//! The `kakarot` command, end to end on a scaffolded project.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn kakarot(args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kakarot")).args(args).output().unwrap();
    (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr))
}

fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("kakarot-cli-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn edit(path: &Path, from: &str, to: &str) {
    let text = fs::read_to_string(path).unwrap();
    assert!(text.contains(from), "{from:?} not in {}", path.display());
    fs::write(path, text.replacen(from, to, 1)).unwrap();
}

#[test]
fn a_new_project_checks_clean_and_has_a_proto() {
    let dir = temp("new");
    let d = dir.to_str().unwrap();
    let (ok, out) = kakarot(&["new", "notes-api", d]);
    assert!(ok, "{out}");
    assert!(fs::read_to_string(dir.join("Cargo.toml")).unwrap().contains("name = \"notes-api\""));
    assert!(fs::read_to_string(dir.join("src/main.rs")).unwrap().contains("use notes_api::app"));
    let (ok, out) = kakarot(&["check", d]);
    assert!(ok, "{out}");

    let (ok, out) = kakarot(&["proto", d]);
    assert!(ok, "{out}");
    let proto = fs::read_to_string(dir.join("api/note.proto")).unwrap();
    for want in ["package note;", "service NoteService {", "rpc ListNotes(.note.ListNotes) returns (.note.NotePage);", "message PageRequest {", "string title = 2;"] {
        assert!(proto.contains(want), "{want:?} missing:\n{proto}");
    }
    assert!(kakarot(&["check", d]).0);

    // A changed message makes the .proto stale.
    edit(&dir.join("src/domain.rs"), "    pub body: String,\n    /// When", "    pub body: String,\n    /// Tags.\n    #[proto(5)]\n    pub tags: Vec<String>,\n    /// When");
    let (ok, out) = kakarot(&["check", d]);
    assert!(!ok && out.contains("api/note.proto: out of date"), "{out}");

    // It refuses to overwrite.
    let (ok, out) = kakarot(&["new", "notes-api", d]);
    assert!(!ok && out.contains("already exists"), "{out}");
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn check_reports_layer_and_route_problems() {
    let dir = temp("check");
    let d = dir.to_str().unwrap();
    assert!(kakarot(&["new", "svc", d]).0);
    edit(&dir.join("src/domain.rs"), "use kakarot::middleware::Validate;", "use kakarot::middleware::Validate;\nuse crate::data::PgNotes;\nuse kakarot_data::kakarot_postgres::Pool;");
    edit(&dir.join("src/usecase.rs"), "use std::rc::Rc;", "use std::rc::Rc;\nuse kakarot::httpx::Router;");
    edit(&dir.join("src/data.rs"), "/// Notes in PostgreSQL.", "fn leak(_: &crate::service::Notes<PgNotes>) {}\n\n/// Notes in PostgreSQL.");
    edit(&dir.join("src/service.rs"), "#[http(\"GET /notes/{id}\")]", "#[http(\"POST /notes\")]");
    edit(&dir.join("src/service.rs"), "#[http(\"GET /notes\")]", "#[http(\"FETCH /notes\")]");
    let (ok, out) = kakarot(&["check", d]);
    assert!(!ok);
    for want in [
        "src/domain.rs:4: domain must not use crate::data",
        "src/domain.rs:5: domain must not use kakarot_data",
        "src/usecase.rs:6: usecase must not use kakarot::httpx",
        "data must not use crate::service",
        "get_note: POST /notes is also bound at src/service.rs:",
        "list_notes: \"FETCH\" is not an HTTP method",
        "kakarot check: 6 problem(s)",
    ] {
        assert!(out.contains(want), "{want:?} missing:\n{out}");
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_examples_check_clean() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    for ex in ["orders", "wallet", "checkout"] {
        let (ok, out) = kakarot(&["check", root.join(ex).to_str().unwrap()]);
        assert!(ok, "{ex}: {out}");
    }
}

/// What kinetio-http's protobuf derives can say beyond plain fields:
/// enums, oneofs, well-known types, sint and fixed encodings, JSON and
/// `.proto` names, and two services in one group.
#[test]
fn proto_maps_every_protobuf_option() {
    let dir = temp("proto");
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("Cargo.toml"), "[package]\nname = \"shop\"\nversion = \"0.1.0\"\nedition = \"2021\"\n").unwrap();
    fs::write(dir.join("src/lib.rs"), "pub mod domain;\npub mod service;\n").unwrap();
    fs::write(
        dir.join("src/domain.rs"),
        r#"
#[derive(Clone, Copy, Default, Enumeration)]
pub enum Status {
    #[default]
    Unspecified = 0,
    InProgress = 1,
    #[proto(name = "STATUS_DONE")]
    Done = 2,
}

#[derive(Default, Message)]
#[proto(wkt = "timestamp")]
pub struct Timestamp {
    #[proto(1)]
    pub seconds: i64,
    #[proto(2)]
    pub nanos: i32,
}

#[derive(Default, Message)]
#[proto(wkt = "wrapper")]
pub struct Note {
    #[proto(1)]
    pub value: String,
}

#[derive(Clone, Oneof)]
pub enum Method {
    #[proto(4)]
    Card(CardInfo),
    #[proto(5, json = "voucherCode")]
    VoucherCode(String),
}

#[derive(Default, Message)]
#[proto(name = "shop.Card")]
pub struct CardInfo {
    #[proto(1)]
    pub number: String,
}

#[derive(Default, Message)]
pub struct Pay {
    #[proto(1, name = "order_id", json = "orderID")]
    pub order: String,
    #[proto(oneof)]
    pub method: Option<Method>,
    #[proto(2, sint)]
    pub delta: i64,
    #[proto(3, fixed)]
    pub checksum: u32,
    #[proto(6, key_sint)]
    pub counts: std::collections::BTreeMap<i32, u64>,
    #[proto(7)]
    pub status: Status,
    #[proto(8)]
    pub at: Timestamp,
    #[proto(9)]
    pub note: Option<Note>,
}

#[derive(Default, Message)]
pub struct Paid {
    #[proto(1)]
    pub status: Status,
}
"#,
    )
    .unwrap();
    fs::write(
        dir.join("src/service.rs"),
        r#"
use crate::domain::{Paid, Pay};

#[kakarot::service("shop")]
pub trait PaymentService {
    #[grpc]
    async fn pay(&self, ctx: Ctx, req: Pay) -> Result<Paid>;
}

#[kakarot::service("shop")]
pub trait RefundService {
    #[grpc]
    async fn refund(&self, ctx: Ctx, req: Paid) -> Result<Paid>;
}
"#,
    )
    .unwrap();
    let d = dir.to_str().unwrap();
    let (ok, out) = kakarot(&["proto", d]);
    assert!(ok, "{out}");
    assert!(dir.join("api/shop_refund_service.proto").exists());
    let proto = fs::read_to_string(dir.join("api/shop_payment_service.proto")).unwrap();
    let want = r#"syntax = "proto3";

package shop;

import "google/protobuf/timestamp.proto";
import "google/protobuf/wrappers.proto";

service PaymentService {
  rpc Pay(.shop.Pay) returns (.shop.Paid);
}

message Card {
  string number = 1;
}

message Paid {
  Status status = 1;
}

message Pay {
  string order_id = 1 [json_name = "orderID"];
  sint64 delta = 2;
  fixed32 checksum = 3;
  oneof method {
    Card card = 4;
    string voucher_code = 5;
  }
  map<sint32, uint64> counts = 6;
  Status status = 7;
  google.protobuf.Timestamp at = 8;
  optional google.protobuf.StringValue note = 9;
}

enum Status {
  UNSPECIFIED = 0;
  IN_PROGRESS = 1;
  STATUS_DONE = 2;
}
"#;
    assert!(proto.ends_with(want), "{proto}");
    fs::remove_dir_all(&dir).unwrap();
}
