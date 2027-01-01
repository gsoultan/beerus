//! `beerus`: scaffold a layered service, check that its layers stay
//! apart, and write the `.proto` contract for clients in other languages.
//!
//! ```text
//! beerus new <name> [dir] [--path <beerus checkout>]
//! beerus check [project dir]
//! beerus proto [project dir]
//! ```
//!
//! The endpoint and transport code that `kakarot gen` writes in Go comes
//! from the `#[beerus::service]` macro here, so there is nothing to
//! generate or keep in step except the `.proto`.

mod check;
mod new;
mod proto;
mod scan;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "usage:
  beerus new <name> [dir] [--path <beerus checkout>]
                          write a layered service called <name> into [dir]
                          (default <name>); --path uses a local checkout
                          of the beerus crates instead of crates.io
  beerus check [dir]     check the layer rules, the routes and topics, and
                          that api/*.proto matches the service
  beerus proto [dir]     write api/<group>.proto for every service with
                          #[grpc] methods";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let dir = |i: usize| PathBuf::from(args.get(i).map_or(".", String::as_str));
    match args.first().map(String::as_str) {
        Some("new") => {
            let mut rest: Vec<&str> = Vec::new();
            let mut path = None;
            let mut it = args[1..].iter();
            while let Some(a) = it.next() {
                if a == "--path" {
                    path = Some(PathBuf::from(it.next().ok_or("beerus new: --path needs a directory")?));
                } else {
                    rest.push(a);
                }
            }
            let name = rest.first().ok_or_else(|| USAGE.to_owned())?;
            let dest = PathBuf::from(rest.get(1).copied().unwrap_or(name));
            new::scaffold(name, &dest, path.as_deref())?;
            println!("created {}: cd {} && cargo test", name, dest.display());
            Ok(())
        }
        Some("check") => {
            let problems = check::check(&dir(1))?;
            if problems.is_empty() {
                return Ok(());
            }
            for p in &problems {
                eprintln!("{p}");
            }
            Err(format!("beerus check: {} problem(s)", problems.len()))
        }
        Some("proto") => {
            for path in proto::write(&dir(1))? {
                println!("wrote {}", path.display());
            }
            Ok(())
        }
        Some("help" | "-h" | "--help") => {
            println!("{USAGE}");
            Ok(())
        }
        Some(other) => Err(format!("beerus: unknown command {other:?}\n\n{USAGE}")),
        None => Err(USAGE.to_owned()),
    }
}
