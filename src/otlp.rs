//! OpenTelemetry logs (OTLP) into rows, from protobuf or JSON.
//!
//! A log record becomes one row. Its resource's `service.name` is the row's
//! source; the record's attributes and those of its resource and scope
//! become fields, with nested maps as dotted names. Protobuf is decoded in
//! place: a record of plain values is stored without allocating.
//!
//! A record that cannot be stored is counted and skipped, as OTLP's partial
//! success asks. Only a request whose structure is broken fails as a whole.

mod json;
mod proto;

use std::borrow::Cow;
use std::io;

use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use serde_json::json;
use talora::{MAX_FIELDS_BYTES, MAX_SOURCE, WriteBatch};

use crate::ingest::{BATCH_BYTES, BATCH_ROWS, Bounds, Failure, MAX_KEY, MAX_STR, level_number};
use crate::query::level_name;

/// How a request is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Protobuf.
    Proto,
    /// OTLP's JSON form.
    Json,
}

/// What happened to a request's log records.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Records stored.
    pub accepted: u64,
    /// Records refused.
    pub rejected: u64,
    /// Why the first refused record was refused.
    pub error: Option<String>,
}

impl Report {
    /// The `ExportLogsServiceResponse` that tells the client.
    pub fn response(&self, format: Format) -> Vec<u8> {
        let why = self.error.as_deref().unwrap_or_default();
        match format {
            Format::Json if self.rejected == 0 => b"{}".to_vec(),
            // 64-bit integers are strings in protobuf's JSON form.
            Format::Json => json!({ "partialSuccess": {
                "rejectedLogRecords": self.rejected.to_string(),
                "errorMessage": why,
            }})
            .to_string()
            .into_bytes(),
            Format::Proto if self.rejected == 0 => Vec::new(),
            Format::Proto => {
                let mut partial = Vec::new();
                proto::put_varint(&mut partial, 1, self.rejected);
                proto::put_bytes(&mut partial, 2, why.as_bytes());
                let mut out = Vec::new();
                proto::put_bytes(&mut out, 1, &partial);
                out
            }
        }
    }
}

/// The `google.rpc.Status` body of an OTLP/HTTP error.
pub fn status(format: Format, code: u8, message: &str) -> Vec<u8> {
    match format {
        Format::Json => json!({ "code": code, "message": message }).to_string().into_bytes(),
        Format::Proto => {
            let mut out = Vec::new();
            proto::put_varint(&mut out, 1, code.into());
            proto::put_bytes(&mut out, 2, message.as_bytes());
            out
        }
    }
}

/// Reads an `ExportLogsServiceRequest` and passes its rows to `write` in
/// batches. `now` is the time of records that have none. `bounds.line`
/// limits one record or resource, and `bounds.body` also limits the rows
/// made from the request, because every row repeats its resource.
pub fn logs(
    body: &[u8],
    format: Format,
    now: u64,
    bounds: Bounds,
    mut write: impl FnMut(&WriteBatch) -> talora::Result<()>,
) -> (Report, Result<(), Failure>) {
    let mut sink = Sink {
        write: &mut write,
        batch: WriteBatch::new(),
        report: Report::default(),
        fields: Fields::default(),
        now,
        bounds,
        stored: 0,
    };
    let res = match format {
        Format::Proto => proto::request(body, &mut sink),
        Format::Json => json::request(body, &mut sink),
    };
    // What was read before a damaged end is stored and counted too.
    let last = sink.flush();
    (sink.report, last.and(res))
}

fn malformed(why: impl std::fmt::Display) -> Failure {
    Failure::Body(io::Error::new(io::ErrorKind::InvalidData, why.to_string()))
}

/// An attribute value or log body.
#[derive(Debug, Clone, Default, PartialEq)]
enum Any<'a> {
    #[default]
    Empty,
    Str(Cow<'a, str>),
    Bool(bool),
    Int(i64),
    Float(f64),
    Bytes(&'a [u8]),
    List(Vec<Any<'a>>),
    Map(Vec<Attribute<'a>>),
}

type Attribute<'a> = (Cow<'a, str>, Any<'a>);

impl<'a> Any<'a> {
    /// The value as text: strings as they are, bytes as base64, lists and
    /// maps as JSON.
    fn into_text(self) -> Cow<'a, str> {
        match self {
            Self::Empty => Cow::Borrowed(""),
            Self::Str(s) => s,
            Self::Bytes(b) => base64(b).into(),
            v => serde_json::to_string(&v).unwrap_or_default().into(),
        }
    }
}

impl Serialize for Any<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Empty => s.serialize_unit(),
            Self::Str(v) => s.serialize_str(v),
            Self::Bool(v) => s.serialize_bool(*v),
            Self::Int(v) => s.serialize_i64(*v),
            Self::Float(v) => s.serialize_f64(*v),
            Self::Bytes(v) => s.serialize_str(&base64(v)),
            Self::List(v) => {
                let mut l = s.serialize_seq(Some(v.len()))?;
                for v in v {
                    l.serialize_element(v)?;
                }
                l.end()
            }
            Self::Map(v) => {
                let mut m = s.serialize_map(Some(v.len()))?;
                for (k, v) in v {
                    m.serialize_entry(k, v)?;
                }
                m.end()
            }
        }
    }
}

/// Standard base64 with padding.
fn base64(b: &[u8]) -> String {
    const ABC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = c.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - c.len()));
        for i in 0..4 {
            let digit = ABC.get((n >> (18 - 6 * i)) as usize & 63).copied().unwrap_or(b'=');
            out.push(if i > c.len() { '=' } else { char::from(digit) });
        }
    }
    out
}

/// A row's fields, checked against the engine's limits as they are added.
#[derive(Debug, Default)]
struct Fields<'a> {
    list: Vec<Attribute<'a>>,
    /// Encoded size.
    size: usize,
}

impl<'a> Fields<'a> {
    fn clear(&mut self) {
        self.list.clear();
        self.size = 0;
    }

    /// Adds a value. Maps become dotted names, lists JSON text and bytes
    /// base64; empty values are left out.
    fn add(&mut self, key: Cow<'a, str>, v: Any<'a>) -> Result<(), String> {
        // Checked before names are joined, so that a long name over many
        // values cannot grow without bound.
        if key.len() > MAX_KEY {
            return Err(format!("an attribute name is longer than {MAX_KEY} bytes"));
        }
        let v = match v {
            Any::Empty => return Ok(()),
            _ if key.is_empty() => return Ok(()),
            Any::Map(m) => {
                for (k, v) in m {
                    self.add(format!("{key}.{k}").into(), v)?;
                }
                return Ok(());
            }
            v @ (Any::List(_) | Any::Bytes(_)) => Any::Str(v.into_text()),
            v => v,
        };
        let len = match &v {
            Any::Str(s) if s.len() > MAX_STR => {
                return Err(format!("attribute {key:?} is longer than {MAX_STR} bytes"));
            }
            Any::Str(s) => 2 + s.len(),
            _ => 8,
        };
        self.size += 2 + key.len() + len;
        if self.size > MAX_FIELDS_BYTES {
            return Err(format!("attributes are larger than {MAX_FIELDS_BYTES} bytes"));
        }
        self.list.push((key, v));
        Ok(())
    }

    fn put(&self, batch: &mut WriteBatch) -> talora::Result<()> {
        for (k, v) in &self.list {
            match v {
                Any::Str(s) => batch.field(&**k, &**s)?,
                Any::Bool(b) => batch.field(&**k, *b)?,
                Any::Int(i) => batch.field(&**k, *i)?,
                Any::Float(f) => batch.field(&**k, *f)?,
                // `add` turned these into text.
                Any::Empty | Any::Bytes(_) | Any::List(_) | Any::Map(_) => {}
            }
        }
        Ok(())
    }
}

/// What the records of one resource share.
#[derive(Debug, Default)]
struct Resource<'a> {
    source: Cow<'a, str>,
    fields: Fields<'a>,
}

impl<'a> Resource<'a> {
    /// The source is the resource's `service.name`, or else its `host.name`.
    fn new(attributes: Vec<Attribute<'a>>) -> Result<Self, String> {
        let mut r = Self::default();
        let mut host = None;
        for (k, v) in attributes {
            match (&*k, v) {
                ("service.name", v) => r.source = v.into_text(),
                (name, v) => {
                    if name == "host.name" {
                        host = Some(v.clone());
                    }
                    r.fields.add(k, v)?;
                }
            }
        }
        if r.source.is_empty() {
            r.source = host.map(Any::into_text).unwrap_or_default();
        }
        if r.source.len() > MAX_SOURCE {
            return Err(format!("service.name is longer than {MAX_SOURCE} bytes"));
        }
        Ok(r)
    }
}

/// The library or logger the records came from. Its fields are named as
/// OpenTelemetry names them outside OTLP.
fn scope<'a>(
    name: Cow<'a, str>,
    version: Cow<'a, str>,
    attributes: Vec<Attribute<'a>>,
) -> Result<Fields<'a>, String> {
    let mut f = Fields::default();
    for (k, v) in [("otel.scope.name", name), ("otel.scope.version", version)] {
        if !v.is_empty() {
            f.add(k.into(), Any::Str(v))?;
        }
    }
    for (k, v) in attributes {
        f.add(format!("otel.scope.{k}").into(), v)?;
    }
    Ok(f)
}

/// One log record.
#[derive(Debug, Default)]
struct Record<'a> {
    time: u64,
    observed: u64,
    severity: u64,
    severity_text: Cow<'a, str>,
    body: Any<'a>,
    attributes: Vec<Attribute<'a>>,
    dropped: u64,
    flags: u64,
    trace_id: Option<[u8; 16]>,
    span_id: Option<[u8; 8]>,
    event_name: Cow<'a, str>,
}

/// Lower-case hex, or `None` for the all-zero id, which means "no id".
fn hex_id<const N: usize>(id: Option<[u8; N]>) -> Option<Cow<'static, str>> {
    id.filter(|id| *id != [0; N]).map(|id| crate::config::hex(&id).into())
}

/// Turns records into rows and writes them in batches.
struct Sink<'w, 'a> {
    write: &'w mut dyn FnMut(&WriteBatch) -> talora::Result<()>,
    batch: WriteBatch,
    report: Report,
    /// Reused for each record.
    fields: Fields<'a>,
    now: u64,
    bounds: Bounds,
    /// Bytes of rows made so far.
    stored: u64,
}

impl<'a> Sink<'_, 'a> {
    fn flush(&mut self) -> Result<(), Failure> {
        if !self.batch.is_empty() {
            (self.write)(&self.batch).map_err(Failure::Store)?;
            self.report.accepted += self.batch.len() as u64;
            self.batch.clear();
        }
        Ok(())
    }

    fn reject(&mut self, why: String) {
        self.report.rejected += 1;
        self.report.error.get_or_insert(why);
    }

    /// Says why a record or resource of `len` bytes is too large.
    fn fits(&self, len: usize) -> Result<(), String> {
        if len <= self.bounds.line {
            return Ok(());
        }
        Err(format!("a log record or resource is larger than {} bytes", self.bounds.line))
    }

    /// Stores one record. `shared` and `record` may already have failed; the
    /// record is then refused.
    fn record(
        &mut self,
        resource: &Result<Resource<'a>, String>,
        scope: &Result<Fields<'a>, String>,
        record: Result<Record<'a>, String>,
    ) -> Result<(), Failure> {
        let row = match (resource, scope, record) {
            (Ok(r), Ok(s), Ok(record)) => self.row(r, s, record)?,
            (Err(e), _, _) | (_, Err(e), _) => Err(e.clone()),
            (_, _, Err(e)) => Err(e),
        };
        if let Err(why) = row {
            self.reject(why);
        }
        if self.batch.size() >= BATCH_BYTES || self.batch.len() >= BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    /// Adds one row to the batch. The inner error refuses only this record;
    /// the batch is then unchanged, because every limit is checked before
    /// the row is pushed.
    fn row(
        &mut self,
        resource: &Resource<'a>,
        scope: &Fields<'a>,
        mut r: Record<'a>,
    ) -> Result<Result<(), String>, Failure> {
        let severity = match r.severity {
            // OpenTelemetry has four steps per level: 9 to 12 are INFO.
            n @ 1..=24 => (n as u8).div_ceil(4),
            _ => level_number(&r.severity_text).unwrap_or(0),
        };
        let ts = [r.time, r.observed].into_iter().find(|t| *t > 0).unwrap_or(self.now);
        self.fields.clear();
        let attributes = std::mem::take(&mut r.attributes);
        let added = attributes.into_iter().try_for_each(|(k, v)| self.fields.add(k, v));
        if let Err(why) = added.and_then(|()| record_fields(&mut self.fields, severity, &r)) {
            return Ok(Err(why));
        }
        let size = resource.fields.size + scope.size + self.fields.size;
        if size > MAX_FIELDS_BYTES {
            return Ok(Err(format!("attributes are larger than {MAX_FIELDS_BYTES} bytes")));
        }
        let message = r.body.into_text();
        self.stored += (32 + resource.source.len() + message.len() + size) as u64;
        if self.stored > self.bounds.body {
            return Err(Failure::TooLarge);
        }
        let mut push = || -> talora::Result<()> {
            self.batch.push(ts, resource.source.as_bytes(), severity, message.as_bytes())?;
            // The last value of a name counts, so a record's own attributes
            // win over those it shares.
            resource.fields.put(&mut self.batch)?;
            scope.put(&mut self.batch)?;
            self.fields.put(&mut self.batch)
        };
        Ok(push().map_err(|e| e.to_string()))
    }
}

/// The parts of a record, other than its attributes, that become fields.
fn record_fields<'a>(f: &mut Fields<'a>, severity: u8, r: &Record<'a>) -> Result<(), String> {
    // Left out when it only repeats the row's level.
    if !level_name(severity).is_some_and(|n| r.severity_text.eq_ignore_ascii_case(n)) {
        add_text(f, "severity_text", r.severity_text.clone())?;
    }
    add_text(f, "event.name", r.event_name.clone())?;
    if let Some(id) = hex_id(r.trace_id) {
        add_text(f, "trace_id", id)?;
        // The low 8 bits are the trace flags; the rest is reserved.
        f.add("trace_flags".into(), Any::Int((r.flags & 0xff) as i64))?;
    }
    add_text(f, "span_id", hex_id(r.span_id).unwrap_or_default())?;
    if r.dropped > 0 {
        f.add("otel.dropped_attributes_count".into(), Any::Int(r.dropped as i64))?;
    }
    Ok(())
}

fn add_text<'a>(f: &mut Fields<'a>, key: &'static str, v: Cow<'a, str>) -> Result<(), String> {
    if v.is_empty() { Ok(()) } else { f.add(key.into(), Any::Str(v)) }
}

#[cfg(test)]
mod tests;
