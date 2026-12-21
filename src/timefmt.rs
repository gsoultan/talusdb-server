//! Timestamps: nanoseconds since the Unix epoch, to and from text.

use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// The time now.
pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// RFC 3339 in UTC, with as many fraction digits as needed.
pub fn format(ns: u64) -> String {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ns))
        .ok()
        .and_then(|t| t.format(&Rfc3339).ok())
        .unwrap_or_else(|| ns.to_string())
}

/// Parses RFC 3339, or a whole number as [`from_int`] does.
pub fn parse(s: &str) -> Option<u64> {
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
        return from_int(s.parse().ok()?);
    }
    u64::try_from(OffsetDateTime::parse(s, &Rfc3339).ok()?.unix_timestamp_nanos()).ok()
}

/// A whole number of seconds, milliseconds, microseconds or nanoseconds,
/// told apart by size (each unit covers the years 1973 to 5138).
pub fn from_int(n: u64) -> Option<u64> {
    n.checked_mul(match n {
        0..100_000_000_000 => 1_000_000_000,
        100_000_000_000..100_000_000_000_000 => 1_000_000,
        100_000_000_000_000..100_000_000_000_000_000 => 1_000,
        _ => 1,
    })
}

/// Seconds (or milliseconds) with a fraction.
pub fn from_float(f: f64) -> Option<u64> {
    if !(0.0..1e14).contains(&f) {
        return None;
    }
    let unit = if f < 1e11 { 1e9 } else { 1e6 };
    // The whole part is scaled as an integer, which is exact.
    (f.trunc() as u64).checked_mul(unit as u64)?.checked_add((f.fract() * unit).round() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_unit_reads_as_the_same_instant() {
        let ns = 1_766_000_000_000_000_000;
        for t in [
            "1766000000",
            "1766000000000",
            "1766000000000000",
            "1766000000000000000",
            "2025-12-17T19:33:20Z",
            "2025-12-17T20:33:20+01:00",
        ] {
            assert_eq!(parse(t), Some(ns), "{t}");
        }
        assert_eq!(from_float(1_766_000_000.5), Some(ns + 500_000_000));
        assert_eq!(from_float(1_766_000_000_000.5), Some(ns + 500_000));
        assert_eq!(format(ns + 1), "2025-12-17T19:33:20.000000001Z");
        assert_eq!(parse(&format(ns + 1)), Some(ns + 1));
        for bad in ["", "yesterday", "-5", "1960-01-01T00:00:00Z"] {
            assert_eq!(parse(bad), None, "{bad}");
        }
        assert_eq!(from_float(-1.0), None);
        assert_eq!(from_float(f64::NAN), None);
    }
}
