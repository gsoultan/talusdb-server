//! OTLP protobuf, read in place. Field numbers are those of
//! `opentelemetry/proto/logs/v1/logs.proto` and `common/v1/common.proto`.

use std::borrow::Cow;

use super::{Any, Attribute, Failure, Fields, Record, Resource, Sink, malformed, scope};

/// Deepest nesting of attribute values.
const MAX_DEPTH: usize = 32;

/// Not valid protobuf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Broken;

impl From<Broken> for Failure {
    fn from(_: Broken) -> Self {
        malformed("not an OTLP protobuf message")
    }
}

impl From<Broken> for String {
    fn from(_: Broken) -> Self {
        "a log record or resource is not valid protobuf".into()
    }
}

/// One field's value.
#[derive(Debug, Clone, Copy)]
enum Wire<'a> {
    /// A varint, or a fixed 32 or 64 bit number.
    Number(u64),
    Bytes(&'a [u8]),
}

impl<'a> Wire<'a> {
    fn number(self) -> Result<u64, Broken> {
        match self {
            Self::Number(n) => Ok(n),
            Self::Bytes(_) => Err(Broken),
        }
    }

    fn bytes(self) -> Result<&'a [u8], Broken> {
        match self {
            Self::Bytes(b) => Ok(b),
            Self::Number(_) => Err(Broken),
        }
    }

    /// Text. Bytes that are not UTF-8 are replaced, so that one bad
    /// character does not cost a log line.
    fn text(self) -> Result<Cow<'a, str>, Broken> {
        self.bytes().map(String::from_utf8_lossy)
    }
}

/// The fields of a message, in order.
struct Message<'a>(&'a [u8]);

impl<'a> Message<'a> {
    fn varint(&mut self) -> Result<u64, Broken> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let (b, rest) = self.0.split_first().ok_or(Broken)?;
            self.0 = rest;
            n |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(n);
            }
        }
        Err(Broken)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], Broken> {
        let (b, rest) = self.0.split_first_chunk().ok_or(Broken)?;
        self.0 = rest;
        Ok(*b)
    }

    fn field(&mut self) -> Result<(u64, Wire<'a>), Broken> {
        let tag = self.varint()?;
        let v = match tag & 7 {
            0 => Wire::Number(self.varint()?),
            1 => Wire::Number(u64::from_le_bytes(self.fixed()?)),
            2 => {
                let len = usize::try_from(self.varint()?).map_err(|_| Broken)?;
                let (b, rest) = self.0.split_at_checked(len).ok_or(Broken)?;
                self.0 = rest;
                Wire::Bytes(b)
            }
            5 => Wire::Number(u32::from_le_bytes(self.fixed()?).into()),
            _ => return Err(Broken),
        };
        Ok((tag >> 3, v))
    }
}

impl<'a> Iterator for Message<'a> {
    type Item = Result<(u64, Wire<'a>), Broken>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let f = self.field();
        if f.is_err() {
            self.0 = &[];
        }
        Some(f)
    }
}

/// The last value of the message field `number`.
fn last(message: &[u8], number: u64) -> Result<Option<&[u8]>, Broken> {
    let mut found = None;
    for f in Message(message) {
        let (n, v) = f?;
        if n == number {
            found = Some(v.bytes()?);
        }
    }
    Ok(found)
}

/// Reads an `ExportLogsServiceRequest`.
pub(super) fn request<'a>(body: &'a [u8], sink: &mut Sink<'_, 'a>) -> Result<(), Failure> {
    for f in Message(body) {
        if let (1, v) = f? {
            resource_logs(v.bytes()?, sink)?;
        }
    }
    Ok(())
}

fn resource_logs<'a>(b: &'a [u8], sink: &mut Sink<'_, 'a>) -> Result<(), Failure> {
    // The resource may follow its logs, so it is looked up first. That skips
    // over the logs without reading them.
    let r = last(b, 1)?.unwrap_or_default();
    let resource = sink.fits(r.len()).and_then(|()| Resource::new(attributes(r, 1)?));
    for f in Message(b) {
        if let (2, v) = f? {
            scope_logs(v.bytes()?, &resource, sink)?;
        }
    }
    Ok(())
}

fn scope_logs<'a>(
    b: &'a [u8],
    resource: &Result<Resource<'a>, String>,
    sink: &mut Sink<'_, 'a>,
) -> Result<(), Failure> {
    let s = last(b, 1)?.unwrap_or_default();
    let scope = sink.fits(s.len()).and_then(|()| read_scope(s));
    for f in Message(b) {
        if let (2, v) = f? {
            let r = v.bytes()?;
            let record = sink.fits(r.len()).and_then(|()| Ok(read_record(r)?));
            sink.record(resource, &scope, record)?;
        }
    }
    Ok(())
}

fn read_scope(b: &[u8]) -> Result<Fields<'_>, String> {
    let (mut name, mut version) = (Cow::default(), Cow::default());
    for f in Message(b) {
        match f? {
            (1, v) => name = v.text()?,
            (2, v) => version = v.text()?,
            _ => {}
        }
    }
    scope(name, version, attributes(b, 3)?)
}

fn read_record(b: &[u8]) -> Result<Record<'_>, Broken> {
    let mut r = Record::default();
    for f in Message(b) {
        match f? {
            (1, v) => r.time = v.number()?,
            (2, v) => r.severity = v.number()?,
            (3, v) => r.severity_text = v.text()?,
            (5, v) => r.body = any(v.bytes()?, 0)?,
            (6, v) => r.attributes.push(attribute(v.bytes()?, 0)?),
            (7, v) => r.dropped = v.number()?,
            (8, v) => r.flags = v.number()?,
            // An id of the wrong length counts as none.
            (9, v) => r.trace_id = v.bytes()?.try_into().ok(),
            (10, v) => r.span_id = v.bytes()?.try_into().ok(),
            (11, v) => r.observed = v.number()?,
            (12, v) => r.event_name = v.text()?,
            _ => {}
        }
    }
    Ok(r)
}

/// The `KeyValue` list in the message field `number`.
fn attributes(message: &[u8], number: u64) -> Result<Vec<Attribute<'_>>, Broken> {
    let mut out = Vec::new();
    for f in Message(message) {
        let (n, v) = f?;
        if n == number {
            out.push(attribute(v.bytes()?, 0)?);
        }
    }
    Ok(out)
}

fn attribute(b: &[u8], depth: usize) -> Result<Attribute<'_>, Broken> {
    let mut out = Attribute::default();
    for f in Message(b) {
        match f? {
            (1, v) => out.0 = v.text()?,
            (2, v) => out.1 = any(v.bytes()?, depth)?,
            _ => {}
        }
    }
    Ok(out)
}

fn any(b: &[u8], depth: usize) -> Result<Any<'_>, Broken> {
    if depth > MAX_DEPTH {
        return Err(Broken);
    }
    let mut out = Any::Empty;
    for f in Message(b) {
        out = match f? {
            (1, v) => Any::Str(v.text()?),
            (2, v) => Any::Bool(v.number()? != 0),
            (3, v) => Any::Int(v.number()? as i64),
            (4, v) => Any::Float(f64::from_bits(v.number()?)),
            (5, v) => {
                let mut list = Vec::new();
                for f in Message(v.bytes()?) {
                    if let (1, v) = f? {
                        list.push(any(v.bytes()?, depth + 1)?);
                    }
                }
                Any::List(list)
            }
            (6, v) => {
                let mut map = Vec::new();
                for f in Message(v.bytes()?) {
                    if let (1, v) = f? {
                        map.push(attribute(v.bytes()?, depth + 1)?);
                    }
                }
                Any::Map(map)
            }
            (7, v) => Any::Bytes(v.bytes()?),
            _ => out,
        };
    }
    Ok(out)
}

fn varint(out: &mut Vec<u8>, mut n: u64) {
    while n > 0x7f {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// Appends a number field.
pub(super) fn put_varint(out: &mut Vec<u8>, number: u64, v: u64) {
    varint(out, number << 3);
    varint(out, v);
}

/// Appends a text, bytes or message field.
pub(super) fn put_bytes(out: &mut Vec<u8>, number: u64, v: &[u8]) {
    varint(out, number << 3 | 2);
    varint(out, v.len() as u64);
    out.extend_from_slice(v);
}
