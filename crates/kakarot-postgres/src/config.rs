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
    /// Whether to encrypt, from `sslmode`; default [`SslMode::Prefer`].
    pub ssl_mode: SslMode,
    /// A PEM file of the certificates to trust, from `sslrootcert`;
    /// default the system's.
    pub ssl_root_cert: Option<String>,
}

/// PostgreSQL's `sslmode`. TLS needs the `tls` feature; without it every
/// mode but `require`, `verify-ca` and `verify-full` connects in plain text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SslMode {
    /// Never encrypt.
    Disable,
    /// Plain text; libpq would try TLS only after plain text fails.
    Allow,
    /// Encrypt when the server offers it, without checking its certificate.
    Prefer,
    /// Always encrypt; check the certificate only when `sslrootcert` names
    /// the roots, as libpq does.
    Require,
    /// Encrypt and check the certificate against the roots. This client
    /// also checks that it names the host, as `verify-full` does.
    VerifyCa,
    /// Encrypt, check the certificate and that it names the host.
    VerifyFull,
}

impl SslMode {
    /// Whether the connection must be encrypted.
    #[must_use]
    pub fn required(self) -> bool {
        matches!(self, SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull)
    }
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
    /// Parse a `postgres://` or `postgresql://` URL, with the parameters
    /// `sslmode`, `sslrootcert`, `application_name`, `connect_timeout`,
    /// `user`, `password` and `dbname`.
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
            ssl_mode: SslMode::Prefer,
            ssl_root_cert: None,
        };
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let v = decode(v)?;
            match k {
                "sslmode" => {
                    c.ssl_mode = match v.as_str() {
                        "disable" => SslMode::Disable,
                        "allow" => SslMode::Allow,
                        "prefer" => SslMode::Prefer,
                        "require" => SslMode::Require,
                        "verify-ca" => SslMode::VerifyCa,
                        "verify-full" => SslMode::VerifyFull,
                        _ => return Err(bad("bad sslmode")),
                    }
                }
                "sslrootcert" => c.ssl_root_cert = Some(v),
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
        assert_eq!(c.ssl_mode, SslMode::Prefer);
        let c = Config::parse("postgres://x/y?sslmode=verify-full&sslrootcert=/etc/ca.pem").unwrap();
        assert_eq!((c.ssl_mode, c.ssl_root_cert.as_deref()), (SslMode::VerifyFull, Some("/etc/ca.pem")));
        assert!(Config::parse("postgres://x/y?sslmode=sometimes").is_err());
        assert!(!format!("{c:?}").contains("password"));
    }
}
