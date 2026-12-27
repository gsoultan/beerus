//! `kakarot new`: a layered notes service to start from.

use std::fs;
use std::path::Path;

/// The skeleton: where each file goes and its template.
const FILES: &[(&str, &str)] = &[
    ("Cargo.toml", include_str!("../skeleton/Cargo.toml.tmpl")),
    ("src/lib.rs", include_str!("../skeleton/lib.rs.tmpl")),
    ("src/domain.rs", include_str!("../skeleton/domain.rs.tmpl")),
    ("src/usecase.rs", include_str!("../skeleton/usecase.rs.tmpl")),
    ("src/service.rs", include_str!("../skeleton/service.rs.tmpl")),
    ("src/data.rs", include_str!("../skeleton/data.rs.tmpl")),
    ("src/app.rs", include_str!("../skeleton/app.rs.tmpl")),
    ("src/main.rs", include_str!("../skeleton/main.rs.tmpl")),
    ("tests/api.rs", include_str!("../skeleton/test.rs.tmpl")),
    ("AGENTS.md", include_str!("../skeleton/AGENTS.md.tmpl")),
    ("README.md", include_str!("../skeleton/README.md.tmpl")),
];

const KINETIO: &str = "kinetio = \"0.3.3\"\nkinetio-http = \"0.2.3\"\n";

fn valid(name: &str) -> bool {
    let mut c = name.chars();
    c.next().is_some_and(|f| f.is_ascii_lowercase()) && c.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

/// The `[dependencies]` lines: from crates.io, or from a checkout of the
/// kakarot workspace at `local`.
fn deps(local: Option<&Path>) -> Result<String, String> {
    let Some(root) = local else {
        return Ok(format!("{KINETIO}kakarot = \"0.1\"\nkakarot-data = \"0.1\"\n"));
    };
    let root = fs::canonicalize(root).map_err(|e| format!("kakarot new: {}: {e}", root.display()))?;
    let crate_dir = |c: &str| root.join("crates").join(c);
    if !crate_dir("kakarot").join("Cargo.toml").is_file() {
        return Err(format!("kakarot new: {} is not a kakarot checkout (no crates/kakarot)", root.display()));
    }
    let path = |c: &str| crate_dir(c).display().to_string().replace('\\', "/");
    Ok(format!("{KINETIO}kakarot = {{ path = \"{}\" }}\nkakarot-data = {{ path = \"{}\" }}\n", path("kakarot"), path("kakarot-data")))
}

/// Write the skeleton for `name` into `dir`. It refuses to overwrite a
/// file.
///
/// # Errors
/// An invalid name, an existing file, or the file system's.
pub fn scaffold(name: &str, dir: &Path, local: Option<&Path>) -> Result<(), String> {
    if !valid(name) {
        return Err(format!("kakarot new: {name:?} is not a crate name: use lower case letters, digits, - and _"));
    }
    let deps = deps(local)?;
    for (rel, _) in FILES {
        let dst = dir.join(rel);
        if dst.exists() {
            return Err(format!("kakarot new: {} already exists", dst.display()));
        }
    }
    let ident = name.replace('-', "_");
    for (rel, tmpl) in FILES {
        let dst = dir.join(rel);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("kakarot new: {}: {e}", parent.display()))?;
        }
        let text = tmpl.replace("{{deps}}", deps.trim_end()).replace("{{crate}}", &ident).replace("{{name}}", name);
        fs::write(&dst, text).map_err(|e| format!("kakarot new: {}: {e}", dst.display()))?;
    }
    Ok(())
}
