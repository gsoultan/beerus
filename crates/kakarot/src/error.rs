//! Domain errors: a [`Code`] that every transport maps once, a message safe
//! to show callers, per-field problems, and a cause kept for logs.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

/// The result of every kakarot operation.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Classifies an error independently of any transport. Each transport maps
/// codes to its own status values exactly once.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Code(u8);

static NAMES: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

const BUILT_IN: [&str; 9] = [
    "internal",
    "invalid",
    "not_found",
    "conflict",
    "unauthorized",
    "forbidden",
    "unavailable",
    "timeout",
    "canceled",
];

fn with_names<R>(f: impl FnOnce(&mut Vec<&'static str>) -> R) -> R {
    let mut names = NAMES.lock().unwrap_or_else(PoisonError::into_inner);
    if names.is_empty() {
        names.extend(BUILT_IN);
    }
    f(&mut names)
}

impl Code {
    /// A failure of the server itself. Its cause is never shown to callers.
    pub const INTERNAL: Code = Code(0);
    /// A bad input, optionally per field.
    pub const INVALID: Code = Code(1);
    /// The named thing does not exist.
    pub const NOT_FOUND: Code = Code(2);
    /// A clash with existing state: a duplicate key, a stale version.
    pub const CONFLICT: Code = Code(3);
    /// The caller is not authenticated.
    pub const UNAUTHORIZED: Code = Code(4);
    /// The caller may not do this.
    pub const FORBIDDEN: Code = Code(5);
    /// Try again later.
    pub const UNAVAILABLE: Code = Code(6);
    /// The operation ran out of time.
    pub const TIMEOUT: Code = Code(7);
    /// The caller cancelled the operation.
    pub const CANCELED: Code = Code(8);

    /// Register an application code such as `"quota_exceeded"`, or return
    /// the code already registered under that name, so calling it twice is
    /// harmless. Transports map it with their own registry
    /// ([`crate::httpx::register_status`]).
    ///
    /// # Panics
    /// When more than 256 codes exist, which is a programming error.
    #[must_use]
    pub fn new(name: &str) -> Code {
        with_names(|names| {
            if let Some(i) = names.iter().position(|n| *n == name) {
                return Code(u8::try_from(i).unwrap_or(u8::MAX));
            }
            assert!(names.len() < 256, "kakarot: too many error codes");
            names.push(Box::leak(name.to_owned().into_boxed_str()));
            Code(u8::try_from(names.len() - 1).unwrap_or(u8::MAX))
        })
    }

    /// Find a code by its name, built in or registered with [`Code::new`].
    /// Transports use it to restore a code that crossed the wire as text.
    #[must_use]
    pub fn lookup(name: &str) -> Option<Code> {
        with_names(|names| {
            names
                .iter()
                .position(|n| *n == name)
                .and_then(|i| u8::try_from(i).ok())
                .map(Code)
        })
    }

    /// The code's name, such as `"not_found"`.
    #[must_use]
    pub fn name(self) -> &'static str {
        with_names(|names| names.get(usize::from(self.0)).copied().unwrap_or("unknown"))
    }

    /// Whether a retry may succeed: unavailable, timeout or conflict.
    #[must_use]
    pub fn is_transient(self) -> bool {
        matches!(self, Code::UNAVAILABLE | Code::TIMEOUT | Code::CONFLICT)
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl fmt::Debug for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Code({})", self.name())
    }
}

/// The cause behind an error, kept for logs and never sent to callers.
pub type Cause = Arc<dyn std::error::Error + Send + Sync>;

/// A domain error: a code, a message safe to show callers, per-field
/// problems for [`Code::INVALID`], and an optional cause kept for logs.
#[derive(Clone)]
pub struct Error {
    /// What kind of failure this is.
    pub code: Code,
    /// A message that is safe to show the caller.
    pub message: String,
    /// Per-field problems, for [`Code::INVALID`].
    pub fields: BTreeMap<String, String>,
    /// What went wrong underneath, for logs.
    pub cause: Option<Cause>,
}

impl Error {
    /// An error with `code` and `message`.
    pub fn new(code: Code, message: impl Into<String>) -> Error {
        Error {
            code,
            message: message.into(),
            fields: BTreeMap::new(),
            cause: None,
        }
    }

    /// This error with `cause` attached.
    #[must_use]
    pub fn with_cause(mut self, cause: impl std::error::Error + Send + Sync + 'static) -> Error {
        self.cause = Some(Arc::new(cause));
        self
    }

    /// This error with a problem reported for `field`.
    #[must_use]
    pub fn with_field(mut self, field: impl Into<String>, problem: impl Into<String>) -> Error {
        self.fields.insert(field.into(), problem.into());
        self
    }

    /// An internal error caused by `cause`. Callers see only "internal
    /// error"; the cause is logged.
    pub fn internal(cause: impl std::error::Error + Send + Sync + 'static) -> Error {
        Error::new(Code::INTERNAL, "internal error").with_cause(cause)
    }

    /// An internal error described by `message`, which stays in logs.
    pub fn internal_msg(message: impl Into<String>) -> Error {
        Error::internal(Message(message.into()))
    }

    /// The named thing does not exist: `not_found("order", "42")`.
    pub fn not_found(kind: &str, id: &str) -> Error {
        Error::new(Code::NOT_FOUND, format!("{kind} {id} not found"))
    }

    /// A bad input, with per-field problems.
    pub fn invalid<K, V>(message: impl Into<String>, fields: impl IntoIterator<Item = (K, V)>) -> Error
    where
        K: Into<String>,
        V: Into<String>,
    {
        let mut e = Error::new(Code::INVALID, message);
        e.fields = fields
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        e
    }

    /// A clash with existing state.
    pub fn conflict(message: impl Into<String>) -> Error {
        Error::new(Code::CONFLICT, message)
    }

    /// Whether this error has `code`.
    #[must_use]
    pub fn is(&self, code: Code) -> bool {
        self.code == code
    }
}

/// Whether `result` failed with `code`; false on success, so it is safe on
/// a result that may have succeeded.
pub fn is<T>(result: &Result<T>, code: Code) -> bool {
    matches!(result, Err(e) if e.code == code)
}

/// A plain message used as a cause.
#[derive(Debug, Clone)]
pub struct Message(pub String);

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Message {}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)?;
        if let Some(cause) = &self.cause {
            write!(f, ": {cause}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Error");
        d.field("code", &self.code).field("message", &self.message);
        if !self.fields.is_empty() {
            d.field("fields", &self.fields);
        }
        if let Some(c) = &self.cause {
            d.field("cause", &c.to_string());
        }
        d.finish()
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|c| c as &(dyn std::error::Error + 'static))
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Error {
        match e.kind() {
            std::io::ErrorKind::TimedOut => Error::new(Code::TIMEOUT, "timed out").with_cause(e),
            _ => Error::internal(e),
        }
    }
}

impl From<kinetio_http::json::Error> for Error {
    fn from(e: kinetio_http::json::Error) -> Error {
        Error::new(Code::INVALID, "malformed JSON").with_cause(e)
    }
}

/// Turn any error into a kakarot [`Error`].
pub trait ResultExt<T> {
    /// Map the error to [`Code::INTERNAL`], keeping it as the cause.
    ///
    /// # Errors
    /// The mapped error.
    fn internal(self) -> Result<T>;
    /// Map the error to `code` with `message`, keeping it as the cause.
    ///
    /// # Errors
    /// The mapped error.
    fn code(self, code: Code, message: &str) -> Result<T>;
}

impl<T, E: std::error::Error + Send + Sync + 'static> ResultExt<T> for std::result::Result<T, E> {
    fn internal(self) -> Result<T> {
        self.map_err(Error::internal)
    }
    fn code(self, code: Code, message: &str) -> Result<T> {
        self.map_err(|e| Error::new(code, message).with_cause(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_register_once_and_round_trip() {
        let a = Code::new("quota_exceeded");
        let b = Code::new("quota_exceeded");
        assert_eq!(a, b);
        assert_eq!(a.name(), "quota_exceeded");
        assert_eq!(Code::lookup("quota_exceeded"), Some(a));
        assert_eq!(Code::lookup("not_found"), Some(Code::NOT_FOUND));
        assert_eq!(Code::NOT_FOUND.to_string(), "not_found");
        assert_eq!(Code::lookup("nope"), None);
    }

    #[test]
    fn display_and_is() {
        let e = Error::not_found("order", "7");
        assert_eq!(e.to_string(), "not_found: order 7 not found");
        let r: Result<()> = Err(e);
        assert!(is(&r, Code::NOT_FOUND));
        assert!(!is(&Ok::<(), Error>(()), Code::NOT_FOUND));
        let e = Error::internal_msg("db down");
        assert_eq!(e.message, "internal error");
        assert_eq!(e.to_string(), "internal: internal error: db down");
        let e = Error::invalid("bad", [("title", "required")]);
        assert_eq!(e.fields.get("title").map(String::as_str), Some("required"));
    }
}
