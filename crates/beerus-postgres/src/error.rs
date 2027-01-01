use std::fmt;

/// What went wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The network failed or the connection is gone.
    Io,
    /// The server reported an error; see [`PgError::code`].
    Db,
    /// The server sent something this client does not understand.
    Protocol,
    /// Authentication failed or is not supported.
    Auth,
    /// A value could not be converted.
    Decode,
    /// The connection string is malformed.
    Config,
    /// The call was cancelled or ran out of time; the connection was
    /// dropped mid-exchange.
    Canceled,
    /// A query expected one row and got none.
    NoRows,
}

/// An error from the client or the server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgError {
    /// The kind.
    pub kind: Kind,
    /// The SQLSTATE, for [`Kind::Db`]; such as `"23505"`.
    pub code: String,
    /// The message.
    pub message: String,
    /// The server's detail, if any.
    pub detail: String,
    /// The violated constraint, if any.
    pub constraint: String,
}

impl PgError {
    pub(crate) fn new(kind: Kind, message: impl Into<String>) -> PgError {
        PgError { kind, code: String::new(), message: message.into(), detail: String::new(), constraint: String::new() }
    }

    /// Whether the server reported SQLSTATE `code`.
    #[must_use]
    pub fn is(&self, code: &str) -> bool {
        self.kind == Kind::Db && self.code == code
    }
}

impl fmt::Display for PgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            Kind::Db => write!(f, "postgres {}: {}", self.code, self.message)?,
            k => write!(f, "postgres {k:?}: {}", self.message)?,
        }
        if !self.detail.is_empty() {
            write!(f, " ({})", self.detail)?;
        }
        Ok(())
    }
}

impl std::error::Error for PgError {}

impl From<std::io::Error> for PgError {
    fn from(e: std::io::Error) -> PgError {
        PgError::new(Kind::Io, e.to_string())
    }
}

/// A result with [`PgError`].
pub type Result<T> = std::result::Result<T, PgError>;

impl PgError {
    /// The error for a query that was expected to return a row and did not.
    #[must_use]
    pub fn no_rows() -> PgError {
        PgError::new(Kind::NoRows, "no rows in result set")
    }
}
