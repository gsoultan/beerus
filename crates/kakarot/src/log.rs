//! A small structured logger. kakarot logs through [`Logger`], which is a
//! handle to any [`Log`] implementation; the default writes `key=value`
//! lines to standard error.

use std::cell::RefCell;
use std::fmt::{self, Display, Write as _};
use std::io::Write as _;
use std::rc::Rc;

/// How severe a log record is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// Detail for debugging.
    Debug,
    /// Normal operation.
    Info,
    /// Something went wrong that the program handled.
    Warn,
    /// Something went wrong that needs attention.
    Error,
}

impl Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        })
    }
}

/// A log destination.
pub trait Log {
    /// Write one record: a message and its attributes.
    fn log(&self, level: Level, message: &str, attrs: &[(&str, &dyn Display)]);
}

/// A handle to a [`Log`]. Cheap to clone; stays on its core.
#[derive(Clone)]
pub struct Logger(Rc<dyn Log>);

impl fmt::Debug for Logger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Logger")
    }
}

impl Default for Logger {
    fn default() -> Self {
        Logger::stderr(Level::Info)
    }
}

impl Logger {
    /// A logger over `log`.
    pub fn new(log: impl Log + 'static) -> Logger {
        Logger(Rc::new(log))
    }

    /// `key=value` lines on standard error, from `min` up.
    #[must_use]
    pub fn stderr(min: Level) -> Logger {
        Logger::new(Text { min })
    }

    /// A logger that drops everything.
    #[must_use]
    pub fn discard() -> Logger {
        Logger::new(Discard)
    }

    /// Write a record.
    pub fn log(&self, level: Level, message: &str, attrs: &[(&str, &dyn Display)]) {
        self.0.log(level, message, attrs);
    }

    /// Write an info record.
    pub fn info(&self, message: &str, attrs: &[(&str, &dyn Display)]) {
        self.log(Level::Info, message, attrs);
    }

    /// Write a warning.
    pub fn warn(&self, message: &str, attrs: &[(&str, &dyn Display)]) {
        self.log(Level::Warn, message, attrs);
    }

    /// Write an error record.
    pub fn error(&self, message: &str, attrs: &[(&str, &dyn Display)]) {
        self.log(Level::Error, message, attrs);
    }
}

struct Discard;

impl Log for Discard {
    fn log(&self, _: Level, _: &str, _: &[(&str, &dyn Display)]) {}
}

struct Text {
    min: Level,
}

/// Format a record as one `key=value` line, without the newline.
#[must_use]
pub fn format_line(level: Level, message: &str, attrs: &[(&str, &dyn Display)]) -> String {
    let mut line = String::with_capacity(96);
    let _ = write!(line, "level={level} msg=");
    quote(&mut line, message);
    for (k, v) in attrs {
        let _ = write!(line, " {k}=");
        quote(&mut line, &v.to_string());
    }
    line
}

fn quote(out: &mut String, s: &str) {
    if !s.is_empty() && s.chars().all(|c| c.is_ascii_graphic() && c != '"' && c != '=') {
        out.push_str(s);
    } else {
        let _ = write!(out, "{s:?}");
    }
}

impl Log for Text {
    fn log(&self, level: Level, message: &str, attrs: &[(&str, &dyn Display)]) {
        if level < self.min {
            return;
        }
        let line = format_line(level, message, attrs);
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    }
}

/// A logger that keeps its lines in memory, for tests.
#[derive(Clone, Default, Debug)]
pub struct Memory(Rc<RefCell<Vec<String>>>);

impl Memory {
    /// A new, empty memory log.
    #[must_use]
    pub fn new() -> Memory {
        Memory::default()
    }

    /// The lines written so far.
    #[must_use]
    pub fn lines(&self) -> Vec<String> {
        self.0.borrow().clone()
    }

    /// A logger writing here.
    #[must_use]
    pub fn logger(&self) -> Logger {
        Logger::new(self.clone())
    }
}

impl Log for Memory {
    fn log(&self, level: Level, message: &str, attrs: &[(&str, &dyn Display)]) {
        self.0.borrow_mut().push(format_line(level, message, attrs));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_quote_when_needed() {
        let m = Memory::new();
        m.logger().info("call failed", &[("op", &"order.Get"), ("n", &3)]);
        assert_eq!(m.lines(), [r#"level=INFO msg="call failed" op=order.Get n=3"#]);
    }
}
