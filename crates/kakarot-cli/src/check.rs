//! `kakarot check`: the layer rules, the routes and topics, and the
//! `.proto` files.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::{proto, scan};

/// A layer, what it must not use, and why.
struct Rule {
    layer: &'static str,
    layers: &'static [&'static str],
    libs: &'static [&'static str],
    why: &'static str,
}

/// What the inner layers must not touch: databases, brokers, transports.
const INFRA: &[&str] = &[
    "kakarot_postgres",
    "kakarot_data",
    "kakarot_nats",
    "kakarot_kafka",
    "kakarot_sqs",
    "kakarot_otel",
    "kakarot::httpx",
    "kakarot::grpcx",
    "kakarot::wsx",
    "kakarot::queue",
    "kinetio::net",
    "kinetio_http::client",
    "kinetio_http::grpc",
    "kinetio_http::Request",
    "kinetio_http::Response",
    "kinetio_http::Router",
];

/// Transports, which the data layer must not touch.
const TRANSPORT: &[&str] = &[
    "kakarot::httpx",
    "kakarot::grpcx",
    "kakarot::wsx",
    "kinetio_http::grpc",
    "kinetio_http::Request",
    "kinetio_http::Response",
    "kinetio_http::Router",
];

/// A layer may use the layers below it, never the ones above or beside it.
const RULES: &[Rule] = &[
    Rule {
        layer: "domain",
        layers: &["usecase", "service", "data", "app"],
        libs: INFRA,
        why: "domain types are shared by every layer and must stand alone",
    },
    Rule {
        layer: "usecase",
        layers: &["service", "data", "app"],
        libs: INFRA,
        why: "business rules reach the outside only through ports (traits declared in usecase)",
    },
    Rule {
        layer: "service",
        layers: &["data", "app"],
        libs: INFRA,
        why: "the service is the API contract and knows no transport or database",
    },
    Rule {
        layer: "data",
        layers: &["service", "app"],
        libs: TRANSPORT,
        why: "repositories implement usecase ports and know no transport",
    },
];

const METHODS: &[&str] = &["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"];

fn starts_with(path: &[String], prefix: &str) -> bool {
    let want: Vec<&str> = prefix.split("::").collect();
    path.len() >= want.len() && path.iter().zip(&want).all(|(a, b)| a == b)
}

fn route_problem(pattern: &str) -> Option<String> {
    let Some((method, path)) = pattern.split_once(' ') else {
        return Some(format!("{pattern:?} is not \"METHOD /path\""));
    };
    if !METHODS.contains(&method) {
        return Some(format!("{method:?} is not an HTTP method"));
    }
    if !path.starts_with('/') || path.contains(' ') {
        return Some(format!("{path:?} must start with / and hold no spaces"));
    }
    let mut depth = 0i32;
    for c in path.chars() {
        depth += match c {
            '{' => 1,
            '}' => -1,
            _ => 0,
        };
        if !(0..=1).contains(&depth) {
            return Some(format!("{path:?} has unbalanced braces"));
        }
    }
    (depth != 0).then(|| format!("{path:?} has unbalanced braces"))
}

/// Every problem in the crate at `dir`, one per line as `file:line:
/// message`.
///
/// # Errors
/// When the sources cannot be read or parsed.
pub fn check(dir: &Path) -> Result<Vec<String>, String> {
    let srcs = scan::sources(dir)?;
    let mut problems = Vec::new();
    for s in &srcs {
        let Some(rule) = RULES.iter().find(|r| r.layer == s.layer) else { continue };
        let mut seen = BTreeMap::new();
        for r in scan::refs(&s.file) {
            let bad = if r.path.first().is_some_and(|p| p == "crate") {
                r.path.get(1).filter(|l| rule.layers.contains(&l.as_str())).map(|l| format!("crate::{l}"))
            } else {
                rule.libs.iter().find(|lib| starts_with(&r.path, lib)).map(|l| (*l).to_owned())
            };
            if let Some(bad) = bad {
                seen.entry((r.line, bad)).or_insert(());
            }
        }
        for (line, bad) in seen.into_keys() {
            problems.push(format!("{}:{line}: {} must not use {bad}: {}", s.rel.display(), s.layer, rule.why));
        }
    }

    let mut routes: BTreeMap<String, String> = BTreeMap::new();
    let mut topics: BTreeMap<String, String> = BTreeMap::new();
    for svc in scan::services(&srcs) {
        for m in &svc.methods {
            let at = |line: usize| format!("{}:{line}", svc.file.display());
            if let Some((pattern, line)) = &m.http {
                if let Some(p) = route_problem(pattern) {
                    problems.push(format!("{}: {}: {p}", at(*line), m.name));
                } else if let Some(first) = routes.insert(pattern.clone(), at(*line)) {
                    problems.push(format!("{}: {}: {pattern} is also bound at {first}", at(*line), m.name));
                }
            }
            if let Some((topic, line)) = &m.queue {
                if topic.is_empty() || topic.contains(char::is_whitespace) {
                    problems.push(format!("{}: {}: {topic:?} is not a topic name", at(*line), m.name));
                } else if let Some(first) = topics.insert(topic.clone(), at(*line)) {
                    problems.push(format!("{}: {}: topic {topic} is also handled at {first}", at(*line), m.name));
                }
            }
            if m.http.is_none() && m.queue.is_none() && !m.grpc {
                problems.push(format!("{}: {}: bound to no transport: add #[http], #[grpc] or #[queue]", at(m.line), m.name));
            }
        }
    }

    // The .proto files are written from the types: report one that fell
    // behind, but only where the project keeps them.
    match proto::expected(dir) {
        Ok(files) => {
            for (path, want) in files {
                let rel = path.strip_prefix(dir).unwrap_or(&path).display().to_string();
                match fs::read_to_string(&path) {
                    Ok(have) if have == want => {}
                    Ok(_) => problems.push(format!("{rel}: out of date with the service: run kakarot proto")),
                    Err(_) if dir.join("api").is_dir() => problems.push(format!("{rel}: missing: run kakarot proto")),
                    Err(_) => {}
                }
            }
        }
        Err(e) => problems.extend(e.lines().map(str::to_owned)),
    }
    Ok(problems)
}
