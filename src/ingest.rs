//! JSON lines into rows: one JSON object per line, as Vector, Fluent Bit and
//! plain scripts send them.
//!
//! Nested objects become dotted field names (`http.status`). Four values are
//! taken out as the row's own columns: its time, source, level and message.
//! A line that cannot be stored is reported and skipped; it never holds back
//! the lines around it.

use std::io::{self, BufRead, Read};

use serde::Serialize;
use serde_json::Value as Json;
use talora::{MAX_FIELDS_BYTES, MAX_SOURCE, Value, WriteBatch};

use crate::timefmt;

/// Batches are handed to the engine at this size.
pub(crate) const BATCH_BYTES: usize = 1 << 20;
/// Rows per batch, well under the engine's buffer.
pub(crate) const BATCH_ROWS: usize = 16 << 10;
/// Longest field name and string value the engine stores.
pub(crate) const MAX_KEY: usize = 255;
pub(crate) const MAX_STR: usize = u16::MAX as usize;
/// Line errors returned to the client.
const MAX_ERRORS: usize = 10;

/// Which fields hold a row's own columns. The first one present is used.
#[derive(Debug, Clone)]
pub struct Mapping {
    /// The row's time.
    pub time: Vec<String>,
    /// The log line.
    pub message: Vec<String>,
    /// The severity.
    pub level: Vec<String>,
    /// The source.
    pub source: Vec<String>,
    /// The source of rows that name none.
    pub default_source: String,
}

impl Default for Mapping {
    fn default() -> Self {
        let names = |n: &[&str]| n.iter().map(|s| (*s).to_owned()).collect();
        Self {
            time: names(&["time", "timestamp", "@timestamp", "ts", "date"]),
            message: names(&["message", "msg", "log", "body"]),
            level: names(&["level", "severity"]),
            source: names(&["source"]),
            default_source: String::new(),
        }
    }
}

impl Mapping {
    /// Changes the mapping from URL parameters, such as
    /// `source_field=kubernetes.pod_name`. Unknown parameters are an error,
    /// so a typo is noticed.
    pub fn from_params(query: &str) -> Result<Self, String> {
        let mut m = Self::default();
        for (k, v) in form_urlencoded::parse(query.as_bytes()) {
            let v = v.into_owned();
            match &*k {
                "time_field" => m.time = vec![v],
                "message_field" => m.message = vec![v],
                "level_field" => m.level = vec![v],
                "source_field" => m.source = vec![v],
                "source" if v.len() <= MAX_SOURCE => m.default_source = v,
                "source" => return Err("source is too long".into()),
                _ => return Err(format!("unknown parameter {k:?}")),
            }
        }
        Ok(m)
    }
}

/// A line that was not stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LineError {
    /// Line number, from 1.
    pub line: u64,
    /// What is wrong with it.
    pub error: String,
}

/// What happened to a request's lines.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Report {
    /// Lines stored.
    pub accepted: u64,
    /// Lines refused.
    pub rejected: u64,
    /// The first few refused lines.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<LineError>,
}

/// Why a request stopped part way. Rows counted in its report are stored.
#[derive(Debug)]
pub enum Failure {
    /// The body could not be read (damaged compression).
    Body(io::Error),
    /// The body is over the decompressed size limit.
    TooLarge,
    /// There is no memory free for the body now.
    Busy,
    /// The engine refused a write.
    Store(talora::Error),
}

/// Size limits for one request.
#[derive(Debug, Clone, Copy)]
pub struct Bounds {
    /// Longest line.
    pub line: usize,
    /// Longest body after decompression.
    pub body: u64,
}

/// Reads JSON lines from `body` and passes them to `write` in batches.
/// `now` is the time of rows that have none.
pub fn json_lines(
    mut body: impl BufRead,
    map: &Mapping,
    now: u64,
    bounds: Bounds,
    mut write: impl FnMut(&WriteBatch) -> talora::Result<()>,
) -> (Report, Result<(), Failure>) {
    let mut report = Report::default();
    let mut batch = WriteBatch::new();
    let mut line = Vec::new();
    let mut fields = Vec::new();
    let (mut number, mut total) = (0u64, 0u64);
    let mut flush = |batch: &mut WriteBatch, report: &mut Report| {
        if !batch.is_empty() {
            write(batch).map_err(Failure::Store)?;
            report.accepted += batch.len() as u64;
            batch.clear();
        }
        Ok(())
    };
    let res = loop {
        line.clear();
        let max = bounds.line as u64;
        let n = match (&mut body).take(max + 1).read_until(b'\n', &mut line) {
            Ok(0) => break Ok(()),
            Ok(n) => n as u64,
            Err(e) => break Err(Failure::Body(e)),
        };
        number += 1;
        total += n;
        let whole = line.pop_if(|b| *b == b'\n').is_some();
        let long = line.len() as u64 > max;
        if long && !whole {
            match skip_line(&mut body, bounds.body.saturating_sub(total)) {
                Ok(n) => total += n,
                Err(e) => break Err(Failure::Body(e)),
            }
        }
        if total > bounds.body {
            break Err(Failure::TooLarge);
        }
        if !long && line.trim_ascii().is_empty() {
            continue;
        }
        let row = if long {
            Err(format!("line is longer than {} bytes", bounds.line))
        } else {
            add_row(&line, map, now, &mut fields, &mut batch)
        };
        if let Err(error) = row {
            report.rejected += 1;
            if report.errors.len() < MAX_ERRORS {
                report.errors.push(LineError { line: number, error });
            }
        }
        if (batch.size() >= BATCH_BYTES || batch.len() >= BATCH_ROWS)
            && let Err(e) = flush(&mut batch, &mut report)
        {
            return (report, Err(e));
        }
    };
    // Store what was read before a damaged or oversized end too: the client
    // learns how much was accepted.
    let last = flush(&mut batch, &mut report);
    (report, last.and(res))
}

/// Reads up to and including the next newline, or a little past `max` bytes.
fn skip_line(r: &mut impl BufRead, max: u64) -> io::Result<u64> {
    let mut n = 0;
    while n <= max {
        let buf = r.fill_buf()?;
        if buf.is_empty() {
            break;
        }
        let nl = buf.iter().position(|b| *b == b'\n');
        let used = nl.map_or(buf.len(), |i| i + 1);
        r.consume(used);
        n += used as u64;
        if nl.is_some() {
            break;
        }
    }
    Ok(n)
}

/// Adds one line to `batch`. On an error the batch is unchanged, which is
/// why every limit is checked before the row is pushed.
fn add_row(
    line: &[u8],
    map: &Mapping,
    now: u64,
    fields: &mut Vec<(String, Json)>,
    batch: &mut WriteBatch,
) -> Result<(), String> {
    let json: Json = serde_json::from_slice(line).map_err(|e| format!("not JSON: {e}"))?;
    let Json::Object(obj) = json else { return Err("not a JSON object".into()) };
    fields.clear();
    let mut size = 0;
    for (k, v) in obj {
        flatten(k, v, fields, &mut size)?;
    }

    let ts = match take(fields, &map.time) {
        None => now,
        Some((name, v)) => {
            let ts = match &v {
                Json::String(s) => timefmt::parse(s),
                Json::Number(n) => {
                    n.as_u64().map_or_else(|| n.as_f64().and_then(timefmt::from_float), timefmt::from_int)
                }
                _ => None,
            };
            ts.ok_or_else(|| format!("{name:?} is not a time"))?
        }
    };
    let mut severity = 0;
    if let Some((name, v)) = take(fields, &map.level) {
        match level(&v) {
            Some(s) => severity = s,
            // An unknown name stays searchable as an ordinary field.
            None => fields.push((name, v)),
        }
    }
    let source = take(fields, &map.source).map(|(_, v)| text(v));
    let source = source.as_deref().unwrap_or(&map.default_source);
    if source.len() > MAX_SOURCE {
        return Err("source is too long".into());
    }
    let message = take(fields, &map.message).map(|(_, v)| text(v)).unwrap_or_default();
    if let Some((k, _)) = fields.iter().find(|(_, v)| v.as_str().is_some_and(|s| s.len() > MAX_STR)) {
        return Err(format!("field {k:?} is longer than {MAX_STR} bytes"));
    }

    let mut add = || -> talora::Result<()> {
        batch.push(ts, source.as_bytes(), severity, message.as_bytes())?;
        for (k, v) in fields.iter() {
            match v {
                Json::Bool(b) => batch.field(k, *b)?,
                Json::Number(n) => match (n.as_i64(), n.as_f64()) {
                    (Some(i), _) => batch.field(k, i)?,
                    // Above i64: kept exact, as text.
                    (None, _) if n.is_u64() => batch.field(k, n.to_string().as_str())?,
                    (None, Some(f)) => batch.field(k, f)?,
                    (None, None) => {}
                },
                Json::String(s) => batch.field(k, Value::Str(s.as_bytes()))?,
                _ => {}
            }
        }
        Ok(())
    };
    add().map_err(|e| e.to_string())
}

/// Turns nested objects into dotted names. Arrays are kept as JSON text and
/// nulls are left out. Stops at the engine's limits, so a small line with
/// long repeated prefixes cannot expand into a huge row.
fn flatten(key: String, v: Json, out: &mut Vec<(String, Json)>, size: &mut usize) -> Result<(), String> {
    let v = match v {
        Json::Null => return Ok(()),
        Json::Object(o) => {
            for (k, v) in o {
                flatten(format!("{key}.{k}"), v, out, size)?;
            }
            return Ok(());
        }
        Json::Array(a) => Json::String(Json::Array(a).to_string()),
        v => v,
    };
    if key.len() > MAX_KEY {
        return Err(format!("a field name is longer than {MAX_KEY} bytes"));
    }
    // The message is not a field and may be long, so only names and small
    // values count here; `add_row` checks long strings.
    *size += key.len() + 24 + v.as_str().map_or(0, |s| if s.len() > MAX_STR { 0 } else { s.len() });
    if *size > MAX_FIELDS_BYTES {
        return Err(format!("fields are larger than {MAX_FIELDS_BYTES} bytes"));
    }
    out.push((key, v));
    Ok(())
}

/// Takes the first of `names` out of `fields`.
fn take(fields: &mut Vec<(String, Json)>, names: &[String]) -> Option<(String, Json)> {
    let i = names.iter().find_map(|n| fields.iter().position(|(k, _)| k == n))?;
    Some(fields.swap_remove(i))
}

fn text(v: Json) -> String {
    match v {
        Json::String(s) => s,
        v => v.to_string(),
    }
}

/// The engine's severity (1 trace to 6 fatal) of a level name, or a number
/// from 0 to 255 as it is.
fn level(v: &Json) -> Option<u8> {
    match v {
        Json::Number(n) => n.as_u64().and_then(|n| u8::try_from(n).ok()),
        Json::String(s) => level_number(s).or_else(|| s.parse().ok()),
        _ => None,
    }
}

/// The engine's severity of a level name.
pub(crate) fn level_number(name: &str) -> Option<u8> {
    Some(match name.to_ascii_lowercase().as_str() {
        "trace" => 1,
        "debug" => 2,
        "info" | "information" | "informational" | "notice" => 3,
        "warn" | "warning" => 4,
        "error" | "err" => 5,
        "fatal" | "critical" | "crit" | "alert" | "emerg" | "emergency" | "panic" => 6,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOUNDS: Bounds = Bounds { line: 200_000, body: 1 << 20 };

    /// Runs `input` through the decoder and a real database, and returns the
    /// rows as text.
    fn run(input: &str, map: &Mapping, bounds: Bounds) -> (Report, Vec<String>, bool) {
        let dir = std::env::temp_dir().join(format!(
            "talorad-ingest-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let db = talora::Talora::open(&dir).unwrap();
        let (r, res) = json_lines(input.as_bytes(), map, 7, bounds, |b| db.write(b));
        let mut rows = Vec::new();
        db.scan(&talora::Query::all(), &mut db.scanner(), |row| {
            let mut f: Vec<String> = row
                .fields
                .iter()
                .map(|(k, v)| {
                    let v = match v {
                        Value::Str(s) => format!("{:?}", String::from_utf8_lossy(s)),
                        v => format!("{v:?}"),
                    };
                    format!("{}={v}", String::from_utf8_lossy(k))
                })
                .collect();
            f.sort();
            rows.push(format!(
                "{} {} {} {} | {}",
                row.ts,
                String::from_utf8_lossy(row.source),
                row.severity,
                String::from_utf8_lossy(row.body),
                f.join(" ")
            ));
            true
        })
        .unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        (r, rows, res.is_ok())
    }

    #[test]
    fn maps_columns_and_fields() {
        let (r, rows, ok) = run(
            r#"{"time":"1970-01-01T00:00:00.000000001Z","source":"api","level":"WARN","message":"slow","status":503,"ms":1.5,"ok":false,"http":{"path":"/a","tls":null},"tags":["x",1],"id":18446744073709551615}

{"msg":"bare","level":"loud"}"#,
            &Mapping::default(),
            BOUNDS,
        );
        assert!(ok);
        assert_eq!((r.accepted, r.rejected), (2, 0));
        assert_eq!(
            rows[0],
            r#"1 api 4 slow | http.path="/a" id="18446744073709551615" ms=Float(1.5) ok=Bool(false) status=Int(503) tags="[\"x\",1]""#
        );
        assert_eq!(rows[1], r#"7  0 bare | level="loud""#);
    }

    #[test]
    fn custom_mapping() {
        let m = Mapping::from_params("source_field=k8s.pod&message_field=text&source=none").unwrap();
        let (_, rows, _) = run(
            "{\"k8s\":{\"pod\":\"p1\"},\"text\":\"hi\",\"message\":\"field\"}\n{\"text\":\"x\"}",
            &m,
            BOUNDS,
        );
        assert_eq!(rows, ["7 p1 0 hi | message=\"field\"", "7 none 0 x | "]);
        assert!(Mapping::from_params("sorce=x").is_err());
    }

    #[test]
    fn bad_lines_are_reported_and_skipped() {
        let long_key = "k".repeat(256);
        let long_val = "v".repeat(70_000);
        let wide: Vec<String> = (0..9000).map(|i| format!("\"{i}\":1")).collect();
        let input = format!(
            "{{\"message\":\"first\"}}\nnope\n[1]\n{{\"time\":\"soon\"}}\n{{\"{long_key}\":1}}\n{{\"f\":\"{long_val}\"}}\n{{\"message\":\"{long_val}\"}}\n{{\"{}\":{{{}}}}}\n{{\"message\":\"{}\"}}\n{{\"message\":\"last\"}}",
            "p".repeat(200),
            wide.join(","),
            "x".repeat(250_000),
        );
        let (r, rows, ok) = run(&input, &Mapping::default(), BOUNDS);
        assert!(ok);
        // Long messages are fine; long field values are not.
        assert_eq!((r.accepted, r.rejected), (3, 7));
        let lines: Vec<u64> = r.errors.iter().map(|e| e.line).collect();
        assert_eq!(lines, [2, 3, 4, 5, 6, 8, 9]);
        assert_eq!(rows.first().unwrap(), "7  0 first | ");
        assert_eq!(rows.last().unwrap(), "7  0 last | ");
    }

    #[test]
    fn oversized_body_stops_but_reports_what_was_stored() {
        let input = "{\"message\":\"0123456789\"}\n".repeat(100);
        let (r, rows, ok) = run(&input, &Mapping::default(), Bounds { line: 100, body: 260 });
        assert!(!ok);
        assert_eq!((r.accepted, rows.len()), (10, 10));
        let (r, _, ok) = run(&"x".repeat(5000), &Mapping::default(), Bounds { line: 100, body: 260 });
        assert!(!ok);
        assert_eq!(r.accepted, 0);
    }
}
