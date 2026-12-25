//! OTLP's JSON form: protobuf's JSON mapping, except that trace and span ids
//! are hex. The lists of logs are walked one element at a time, so a small
//! body cannot turn into a large tree in memory.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use serde::de::{Deserialize, Deserializer, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;

use super::{Any, Attribute, Failure, Fields, Record, Resource, Sink, malformed, scope};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request<'a> {
    #[serde(borrow, default)]
    resource_logs: Option<&'a RawValue>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceLogs<'a> {
    #[serde(borrow, default)]
    resource: Option<&'a RawValue>,
    #[serde(borrow, default)]
    scope_logs: Option<&'a RawValue>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScopeLogs<'a> {
    #[serde(borrow, default)]
    scope: Option<&'a RawValue>,
    #[serde(borrow, default)]
    log_records: Option<&'a RawValue>,
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct JsonResource {
    attributes: Option<Vec<KeyValue>>,
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct JsonScope {
    name: Option<String>,
    version: Option<String>,
    attributes: Option<Vec<KeyValue>>,
}

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonRecord {
    time_unix_nano: Option<Number>,
    observed_time_unix_nano: Option<Number>,
    severity_number: Option<Number>,
    severity_text: Option<String>,
    body: Option<Any<'static>>,
    attributes: Option<Vec<KeyValue>>,
    dropped_attributes_count: Option<Number>,
    flags: Option<Number>,
    trace_id: Option<String>,
    span_id: Option<String>,
    event_name: Option<String>,
}

#[derive(serde::Deserialize)]
struct KeyValue {
    #[serde(default)]
    key: String,
    #[serde(default)]
    value: Option<Any<'static>>,
}

fn attributes(list: Option<Vec<KeyValue>>) -> Vec<Attribute<'static>> {
    let list = list.unwrap_or_default().into_iter();
    list.map(|a| (a.key.into(), a.value.unwrap_or_default())).collect()
}

/// A number, which may be written as a string.
#[derive(Debug, Clone, Copy)]
enum Number {
    Whole(i128),
    Float(f64),
}

impl Number {
    fn u64(n: Option<Self>) -> Result<u64, String> {
        match n {
            None => Ok(0),
            Some(Self::Whole(n)) => u64::try_from(n).map_err(|_| format!("{n} is out of range")),
            Some(Self::Float(f)) => Err(format!("{f} is not a whole number")),
        }
    }
}

impl<'de> Deserialize<'de> for Number {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = Number;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a number")
            }
            fn visit_u64<E>(self, n: u64) -> Result<Number, E> {
                Ok(Number::Whole(n.into()))
            }
            fn visit_i64<E>(self, n: i64) -> Result<Number, E> {
                Ok(Number::Whole(n.into()))
            }
            fn visit_f64<E>(self, n: f64) -> Result<Number, E> {
                Ok(Number::Float(n))
            }
            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Number, E> {
                // Also reads "NaN" and "Infinity".
                s.parse()
                    .map(Number::Whole)
                    .or_else(|_| s.parse().map(Number::Float))
                    .map_err(|_| E::custom("not a number"))
            }
        }
        d.deserialize_any(V)
    }
}

impl<'de> Deserialize<'de> for Any<'static> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct List<T> {
            values: Option<Vec<T>>,
        }
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Any<'static>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an OTLP value such as {\"stringValue\": \"x\"}")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Self::Value, A::Error> {
                let text = |s: Option<String>| s.map_or(Any::Empty, |s| Any::Str(s.into()));
                let mut out = Any::Empty;
                while let Some(k) = m.next_key::<Cow<'de, str>>()? {
                    out = match &*k {
                        "stringValue" => text(m.next_value()?),
                        // Already base64, which is how bytes are stored.
                        "bytesValue" => text(m.next_value()?),
                        "boolValue" => m.next_value::<Option<bool>>()?.map_or(Any::Empty, Any::Bool),
                        "intValue" => match m.next_value()? {
                            None => Any::Empty,
                            Some(Number::Whole(n)) => {
                                Any::Int(n.try_into().map_err(|_| A::Error::custom("intValue is too large"))?)
                            }
                            Some(Number::Float(_)) => {
                                return Err(A::Error::custom("intValue is not a whole number"));
                            }
                        },
                        "doubleValue" => match m.next_value()? {
                            None => Any::Empty,
                            Some(Number::Whole(n)) => Any::Float(n as f64),
                            Some(Number::Float(f)) => Any::Float(f),
                        },
                        "arrayValue" => {
                            let l: Option<List<Any<'static>>> = m.next_value()?;
                            Any::List(l.and_then(|l| l.values).unwrap_or_default())
                        }
                        "kvlistValue" => {
                            let l: Option<List<KeyValue>> = m.next_value()?;
                            Any::Map(attributes(l.and_then(|l| l.values)))
                        }
                        _ => {
                            m.next_value::<IgnoredAny>()?;
                            out
                        }
                    };
                }
                Ok(out)
            }
        }
        d.deserialize_map(V)
    }
}

/// Calls `f` for each element of the JSON array `list`.
fn each<'a, T: Deserialize<'a>>(
    list: Option<&'a RawValue>,
    mut f: impl FnMut(T) -> Result<(), Failure>,
) -> Result<(), Failure> {
    struct V<'f, T, F>(&'f mut F, &'f mut Option<Failure>, PhantomData<T>);
    impl<'de, T: Deserialize<'de>, F: FnMut(T) -> Result<(), Failure>> Visitor<'de> for V<'_, T, F> {
        type Value = ();
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut s: A) -> Result<(), A::Error> {
            while let Some(v) = s.next_element()? {
                if let Err(e) = (self.0)(v) {
                    *self.1 = Some(e);
                    return Err(A::Error::custom("stopped"));
                }
            }
            Ok(())
        }
    }
    let Some(list) = list else { return Ok(()) };
    let mut stopped = None;
    let mut d = serde_json::Deserializer::from_str(list.get());
    let r = d.deserialize_seq(V(&mut f, &mut stopped, PhantomData));
    r.map_err(|e| stopped.unwrap_or_else(|| invalid(e)))
}

fn invalid(e: serde_json::Error) -> Failure {
    malformed(format_args!("not an OTLP JSON message: {e}"))
}

/// Parses one bounded part. An absent part has its default.
fn part<T: Default + for<'de> Deserialize<'de>>(
    sink: &Sink<'_, '_>,
    raw: Option<&RawValue>,
) -> Result<T, String> {
    let Some(raw) = raw else { return Ok(T::default()) };
    sink.fits(raw.get().len())?;
    serde_json::from_str(raw.get()).map_err(|e| format!("a log record or resource is not valid: {e}"))
}

/// Reads an `ExportLogsServiceRequest`.
pub(super) fn request<'a>(body: &'a [u8], sink: &mut Sink<'_, 'a>) -> Result<(), Failure> {
    let r: Request<'a> = serde_json::from_slice(body).map_err(invalid)?;
    each(r.resource_logs, |r: ResourceLogs<'a>| {
        let resource =
            part(sink, r.resource).and_then(|r: JsonResource| Resource::new(attributes(r.attributes)));
        each(r.scope_logs, |s: ScopeLogs<'a>| {
            let scope = part(sink, s.scope).and_then(read_scope);
            each(s.log_records, |r: &'a RawValue| {
                let record = part(sink, Some(r)).and_then(read_record);
                sink.record(&resource, &scope, record)
            })
        })
    })
}

fn read_scope(s: JsonScope) -> Result<Fields<'static>, String> {
    scope(s.name.unwrap_or_default().into(), s.version.unwrap_or_default().into(), attributes(s.attributes))
}

fn read_record(r: JsonRecord) -> Result<Record<'static>, String> {
    Ok(Record {
        time: Number::u64(r.time_unix_nano)?,
        observed: Number::u64(r.observed_time_unix_nano)?,
        severity: Number::u64(r.severity_number)?,
        severity_text: r.severity_text.unwrap_or_default().into(),
        body: r.body.unwrap_or_default(),
        attributes: attributes(r.attributes),
        dropped: Number::u64(r.dropped_attributes_count)?,
        flags: Number::u64(r.flags)?,
        trace_id: r.trace_id.and_then(|s| from_hex(&s)),
        span_id: r.span_id.and_then(|s| from_hex(&s)),
        event_name: r.event_name.unwrap_or_default().into(),
    })
}

/// An id of the wrong length or with other characters counts as none.
fn from_hex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let mut out = [0; N];
    if s.len() != 2 * N {
        return None;
    }
    let digit = |b: u8| char::from(b).to_digit(16);
    for (o, pair) in out.iter_mut().zip(s.as_bytes().chunks(2)) {
        *o = pair.iter().try_fold(0, |n, b| Some(n << 4 | digit(*b)?))? as u8;
    }
    Some(out)
}
