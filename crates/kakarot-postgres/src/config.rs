use std::time::Duration;

use crate::error::{Kind, PgError, Result};

/// Where and how to connect, parsed once from a URL such as
/// `postgres://user:secret@localhost:5432/app?connect_timeout=5`.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    /// Host name or address.
    pub host: String,
    /// Port; default 5432.
    pub port: u16,
    /// User; default `postgres`.
    pub user: String,
    /// Password; empty for none.
    pub password: String,
    /// Database; default the user's name.
    pub database: String,
    /// `application_name`; default `kakarot`.
    pub application_name: String,
    /// How long connecting may take; default 10 s.
    pub connect_timeout: Duration,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the password.
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

fn decode(s: &str) -> Result<String> {
    kakarot::httpx::percent_decode(s, false).map(|c| c.into_owned()).ok_or_else(|| PgError::new(Kind::Config, "bad percent-encoding"))
}

impl Config {
    /// Parse a `postgres://` or `postgresql://` URL. Only `sslmode`
    /// `disable` and `prefer` are accepted: this client speaks plain TCP.
    ///
    /// # Errors
    /// [`Kind::Config`] for a malformed URL.
    pub fn parse(url: &str) -> Result<Config> {
        let bad = |why: &str| PgError::new(Kind::Config, format!("connection string: {why}"));
        let rest = url.strip_prefix("postgres://").or_else(|| url.strip_prefix("postgresql://")).ok_or_else(|| bad("must start with postgres://"))?;
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (auth_host, db) = rest.split_once('/').unwrap_or((rest, ""));
        let (auth, hostport) = match auth_host.rsplit_once('@') {
            Some((a, h)) => (Some(a), h),
            None => (None, auth_host),
        };
        let (user, password) = match auth {
            Some(a) => match a.split_once(':') {
                Some((u, p)) => (decode(u)?, decode(p)?),
                None => (decode(a)?, String::new()),
            },
            None => ("postgres".to_owned(), String::new()),
        };
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) if !h.ends_with(']') || h.starts_with('[') => (h.trim_matches(['[', ']']).to_owned(), p.parse().map_err(|_| bad("bad port"))?),
            _ => (hostport.trim_matches(['[', ']']).to_owned(), 5432),
        };
        let mut c = Config {
            host: if host.is_empty() { "localhost".into() } else { host },
            port,
            database: if db.is_empty() { user.clone() } else { decode(db)? },
            user,
            password,
            application_name: "kakarot".into(),
            connect_timeout: Duration::from_secs(10),
        };
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let v = decode(v)?;
            match k {
                "sslmode" if v == "disable" || v == "prefer" || v == "allow" => {}
                "sslmode" => return Err(bad("TLS is not supported; use sslmode=disable or a local proxy")),
                "application_name" => c.application_name = v,
                "connect_timeout" => c.connect_timeout = Duration::from_secs(v.parse().map_err(|_| bad("bad connect_timeout"))?),
                "user" => c.user = v,
                "password" => c.password = v,
                "dbname" => c.database = v,
                _ => {}
            }
        }
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses() {
        let c = Config::parse("postgres://bob:p%40ss@db.local:6543/app?sslmode=disable&connect_timeout=3").unwrap();
        assert_eq!((c.user.as_str(), c.password.as_str(), c.host.as_str(), c.port, c.database.as_str()), ("bob", "p@ss", "db.local", 6543, "app"));
        assert_eq!(c.connect_timeout, Duration::from_secs(3));
        let c = Config::parse("postgresql://localhost").unwrap();
        assert_eq!((c.user.as_str(), c.port, c.database.as_str()), ("postgres", 5432, "postgres"));
        assert!(Config::parse("postgres://x/y?sslmode=require").is_err());
        assert!(!format!("{c:?}").contains("password"));
    }
}
