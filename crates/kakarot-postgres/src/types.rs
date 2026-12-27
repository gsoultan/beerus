//! Values in PostgreSQL's text format: parameters are sent as text with
//! their type left for the server to infer (cast in SQL where it cannot,
//! as in `$1::jsonb`), and results are read as text.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A parameter value.
pub trait ToSql {
    /// The text form, or `None` for SQL `NULL`.
    fn to_sql(&self) -> Option<Vec<u8>>;
}

/// A column value.
pub trait FromSql: Sized {
    /// Read the text form; `None` is SQL `NULL`.
    ///
    /// # Errors
    /// What the value should have been.
    fn from_sql(raw: Option<&[u8]>) -> Result<Self, String>;
}

fn text(raw: Option<&[u8]>) -> Result<&str, String> {
    let raw = raw.ok_or("unexpected NULL")?;
    std::str::from_utf8(raw).map_err(|_| "not UTF-8".to_owned())
}

impl<T: ToSql + ?Sized> ToSql for &T {
    fn to_sql(&self) -> Option<Vec<u8>> {
        (**self).to_sql()
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn to_sql(&self) -> Option<Vec<u8>> {
        self.as_ref().and_then(ToSql::to_sql)
    }
}

impl<T: FromSql> FromSql for Option<T> {
    fn from_sql(raw: Option<&[u8]>) -> Result<Self, String> {
        match raw {
            None => Ok(None),
            Some(_) => T::from_sql(raw).map(Some),
        }
    }
}

impl ToSql for str {
    fn to_sql(&self) -> Option<Vec<u8>> {
        Some(self.as_bytes().to_vec())
    }
}

impl ToSql for String {
    fn to_sql(&self) -> Option<Vec<u8>> {
        Some(self.as_bytes().to_vec())
    }
}

impl FromSql for String {
    fn from_sql(raw: Option<&[u8]>) -> Result<Self, String> {
        text(raw).map(str::to_owned)
    }
}

impl ToSql for bool {
    fn to_sql(&self) -> Option<Vec<u8>> {
        Some(if *self { b"t".to_vec() } else { b"f".to_vec() })
    }
}

impl FromSql for bool {
    fn from_sql(raw: Option<&[u8]>) -> Result<Self, String> {
        match text(raw)? {
            "t" | "true" => Ok(true),
            "f" | "false" => Ok(false),
            other => Err(format!("{other:?} is not a boolean")),
        }
    }
}

macro_rules! numbers {
    ($($ty:ty),*) => {$(
        impl ToSql for $ty {
            fn to_sql(&self) -> Option<Vec<u8>> {
                Some(self.to_string().into_bytes())
            }
        }
        impl FromSql for $ty {
            fn from_sql(raw: Option<&[u8]>) -> Result<Self, String> {
                let t = text(raw)?;
                t.parse().map_err(|_| format!("{t:?} is not a {}", stringify!($ty)))
            }
        }
    )*};
}

numbers!(i16, i32, i64, u32, f32, f64);

impl ToSql for [u8] {
    fn to_sql(&self) -> Option<Vec<u8>> {
        let mut out = b"\\x".to_vec();
        out.extend_from_slice(kakarot::encoding::hex(self).as_bytes());
        Some(out)
    }
}

impl ToSql for Vec<u8> {
    fn to_sql(&self) -> Option<Vec<u8>> {
        self.as_slice().to_sql()
    }
}

impl FromSql for Vec<u8> {
    fn from_sql(raw: Option<&[u8]>) -> Result<Self, String> {
        let t = text(raw)?;
        let hex = t.strip_prefix("\\x").ok_or("bytea is not in hex format")?;
        (0..hex.len())
            .step_by(2)
            .map(|i| hex.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()).ok_or_else(|| "bad bytea hex".to_owned()))
            .collect()
    }
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// `t` as `YYYY-MM-DD HH:MM:SS.ffffff+00`.
#[must_use]
pub fn format_timestamp(t: SystemTime) -> String {
    let (secs, micros) = match t.duration_since(UNIX_EPOCH) {
        Ok(d) => (i64::try_from(d.as_secs()).unwrap_or(i64::MAX), i64::from(d.subsec_micros())),
        Err(e) => {
            let d = e.duration();
            let (s, us) = (i64::try_from(d.as_secs()).unwrap_or(i64::MAX), i64::from(d.subsec_micros()));
            if us == 0 { (-s, 0) } else { (-s - 1, 1_000_000 - us) }
        }
    };
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{micros:06}+00", rem / 3600, rem % 3600 / 60, rem % 60)
}

/// Parse `YYYY-MM-DD[ T]HH:MM:SS[.f][+HH[:MM]]` (a `timestamptz` in the
/// session's UTC, or a `timestamp`, read as UTC).
///
/// # Errors
/// When `s` is not such a value.
pub fn parse_timestamp(s: &str) -> Result<SystemTime, String> {
    let bad = || format!("{s:?} is not a timestamp");
    let num = |r: std::ops::Range<usize>| -> Result<i64, String> { s.get(r).and_then(|v| v.parse().ok()).ok_or_else(bad) };
    if s.len() < 19 {
        return Err(bad());
    }
    let (y, mo, d, h, mi, sec) = (num(0..4)?, num(5..7)?, num(8..10)?, num(11..13)?, num(14..16)?, num(17..19)?);
    let mut rest = &s[19..];
    let mut nanos = 0i64;
    if let Some(frac) = rest.strip_prefix('.') {
        let digits: String = frac.chars().take_while(char::is_ascii_digit).collect();
        rest = &frac[digits.len()..];
        let padded = format!("{digits:0<9}");
        nanos = padded[..9].parse().map_err(|_| bad())?;
    }
    let mut offset = 0i64;
    if let Some(sign) = rest.chars().next().filter(|c| *c == '+' || *c == '-') {
        let tz = &rest[1..];
        let (hh, mm) = match tz.split_once(':') {
            Some((h, m)) => (h, m),
            None if tz.len() > 2 => (&tz[..2], &tz[2..]),
            None => (tz, "0"),
        };
        offset = hh.parse::<i64>().map_err(|_| bad())? * 3600 + mm.parse::<i64>().map_err(|_| bad())? * 60;
        if sign == '-' {
            offset = -offset;
        }
    }
    let secs = days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60 + sec - offset;
    let nanos = u32::try_from(nanos).map_err(|_| bad())?;
    Ok(if secs >= 0 {
        UNIX_EPOCH + Duration::new(u64::try_from(secs).map_err(|_| bad())?, nanos)
    } else {
        UNIX_EPOCH - Duration::from_secs(u64::try_from(-secs).map_err(|_| bad())?) + Duration::from_nanos(u64::from(nanos))
    })
}

impl ToSql for SystemTime {
    fn to_sql(&self) -> Option<Vec<u8>> {
        Some(format_timestamp(*self).into_bytes())
    }
}

impl FromSql for SystemTime {
    fn from_sql(raw: Option<&[u8]>) -> Result<Self, String> {
        parse_timestamp(text(raw)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_round_trip() {
        let t = UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_000);
        let s = format_timestamp(t);
        assert_eq!(s, "2023-11-14 22:13:20.123456+00");
        assert_eq!(parse_timestamp(&s).unwrap(), t);
        assert_eq!(parse_timestamp("2023-11-14 23:13:20.123456+01").unwrap(), t);
        assert_eq!(parse_timestamp("1969-12-31 23:59:59+00").unwrap(), UNIX_EPOCH - Duration::from_secs(1));
        assert_eq!(Vec::<u8>::from_sql(Some(b"\\x00ff")).unwrap(), [0, 255]);
        assert_eq!(<Option<i32>>::from_sql(None).unwrap(), None);
        assert!(bool::from_sql(Some(b"t")).unwrap());
    }
}
