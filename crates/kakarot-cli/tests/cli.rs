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
    for want in ["package note;", "service NoteService {", "rpc ListNotes(ListNotes) returns (NotePage);", "message PageRequest {", "string title = 2;"] {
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
