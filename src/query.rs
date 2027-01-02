//! Runs typed queries and streams the answer as JSON lines.
//!
//! Each result line is a row (or a bucket of an aggregation). The last line
//! is `{"end": …}` when the answer is complete, or `{"error": …}` when it is
//! not, so a cut connection is never mistaken for a full answer.

use std::future::Future;
use std::io::Write as _;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use hyper::body::Bytes;
use kinetio::sync::mpsc;
use serde::Serialize;
use serde_json::json;
use talora::{Bucket, Key, Row, Talora, TextQuery, Value};

use crate::timefmt;

/// Lines are sent in chunks of about this size.
const CHUNK: usize = 32 << 10;
/// A partial chunk is sent when it is this old, so the first rows of a slow
/// query arrive early.
const CHUNK_AGE: Duration = Duration::from_millis(50);

/// What the worker sends. An answer without a [`Message::Last`] was cut
/// short.
#[derive(Debug)]
pub enum Message {
    /// Result lines.
    Chunk(Bytes),
    /// The final lines.
    Last(Bytes),
    /// The engine refused the query. Only ever the first message.
    Refused(talora::Error),
}

/// A query to run.
#[derive(Debug)]
pub struct Job {
    /// The parsed query.
    pub query: TextQuery,
    /// Most rows (or buckets) to return.
    pub max_rows: u64,
    /// When to give up.
    pub deadline: Instant,
    /// Set when the server is stopping.
    pub stopping: Arc<AtomicBool>,
}

struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Waits for `fut` on this (blocking) thread until `deadline`.
fn wait<F: Future>(fut: F, deadline: Instant) -> Option<F::Output> {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(fut);
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return Some(v);
        }
        let left = deadline.checked_duration_since(Instant::now())?;
        std::thread::park_timeout(left);
    }
}

struct Output {
    tx: mpsc::Sender<Message>,
    buf: Vec<u8>,
    since: Instant,
    deadline: Instant,
    stopping: Arc<AtomicBool>,
    rows: u64,
    max_rows: u64,
    truncated: bool,
    failed: Option<&'static str>,
}

impl Output {
    /// Sends what is buffered. False if the client is gone or too slow.
    fn flush(&mut self, message: fn(Bytes) -> Message) -> bool {
        self.since = Instant::now();
        let chunk = Bytes::from(std::mem::replace(&mut self.buf, Vec::with_capacity(CHUNK + 4096)));
        matches!(wait(self.tx.send(message(chunk)), self.deadline), Some(Ok(())))
    }

    /// Adds one result line. False when the query should stop.
    fn line(&mut self, write: impl FnOnce(&mut Vec<u8>)) -> bool {
        if self.rows == self.max_rows {
            self.truncated = true;
            return false;
        }
        let now = Instant::now();
        if now >= self.deadline {
            self.failed = Some("the query ran out of time");
            return false;
        }
        if self.stopping.load(Ordering::Relaxed) {
            self.failed = Some("the server is stopping");
            return false;
        }
        write(&mut self.buf);
        self.buf.push(b'\n');
        self.rows += 1;
        if self.buf.len() >= CHUNK || now.duration_since(self.since) >= CHUNK_AGE {
            return self.flush(Message::Chunk);
        }
        !self.tx.is_closed()
    }
}

/// Runs `job` on the calling thread, sending the answer to `tx`.
pub fn run(db: &Talora, mut job: Job, tx: mpsc::Sender<Message>) {
    let started = Instant::now();
    let mut out = Output {
        tx,
        buf: Vec::with_capacity(CHUNK + 4096),
        since: started,
        deadline: job.deadline,
        stopping: job.stopping,
        rows: 0,
        max_rows: job.max_rows,
        truncated: false,
        failed: None,
    };
    let res = if job.query.aggregate.is_some() {
        let mut agg = db.aggregator();
        let res = db.aggregate_text(&job.query, &mut agg).map(|_| ());
        if res.is_ok() {
            let windowed = job.query.aggregate.as_ref().is_some_and(|a| a.window > 0);
            for b in agg.buckets() {
                if !out.line(|w| write_bucket(w, &b, windowed)) {
                    break;
                }
            }
        }
        res
    } else {
        // One more than is returned, to know whether there was more.
        job.query.limit = job.query.limit.min(job.max_rows.saturating_add(1));
        db.scan_text(&job.query, &mut db.scanner(), |row| out.line(|w| write_row(w, &row))).map(|_| ())
    };
    match (res, out.failed) {
        (Err(e), _) if out.rows == 0 => {
            let _ = wait(out.tx.send(Message::Refused(e)), out.deadline);
            return;
        }
        (Err(e), _) => put(&mut out.buf, &json!({ "error": e.to_string() })),
        (Ok(()), Some(why)) => put(&mut out.buf, &json!({ "error": why })),
        (Ok(()), None) => put(
            &mut out.buf,
            &json!({ "end": {
                "rows": out.rows,
                "truncated": out.truncated,
                "elapsed_ms": started.elapsed().as_secs_f64() * 1e3,
            }}),
        ),
    }
    out.buf.push(b'\n');
    out.flush(Message::Last);
}

/// Writes JSON to memory, which cannot fail for the types used here.
fn put(w: &mut Vec<u8>, v: &(impl Serialize + ?Sized)) {
    let _ = serde_json::to_writer(w, v);
}

fn put_bytes(w: &mut Vec<u8>, b: &[u8]) {
    put(w, &*String::from_utf8_lossy(b));
}

fn put_value(w: &mut Vec<u8>, v: Value<'_>) {
    match v {
        Value::Int(i) => put(w, &i),
        Value::Float(f) => put(w, &f),
        Value::Bool(b) => put(w, &b),
        Value::Str(s) => put_bytes(w, s),
    }
}

/// The name of an engine severity.
pub(crate) fn level_name(s: u8) -> Option<&'static str> {
    Some(match s {
        1 => "trace",
        2 => "debug",
        3 => "info",
        4 => "warn",
        5 => "error",
        6 => "fatal",
        _ => return None,
    })
}

fn put_severity(w: &mut Vec<u8>, s: u8) {
    let _ = write!(w, "\"severity\":{s}");
    if let Some(name) = level_name(s) {
        let _ = write!(w, ",\"level\":\"{name}\"");
    }
}

fn write_row(w: &mut Vec<u8>, row: &Row<'_>) {
    let _ = write!(w, "{{\"time\":\"{}\",", timefmt::format(row.ts));
    put_severity(w, row.severity);
    w.extend_from_slice(b",\"source\":");
    put_bytes(w, row.source);
    w.extend_from_slice(b",\"message\":");
    put_bytes(w, row.body);
    w.extend_from_slice(b",\"fields\":{");
    for (i, (k, v)) in row.fields.iter().enumerate() {
        if i > 0 {
            w.push(b',');
        }
        put_bytes(w, k);
        w.push(b':');
        put_value(w, v);
    }
    w.extend_from_slice(b"}}");
}

fn write_bucket(w: &mut Vec<u8>, b: &Bucket<'_>, windowed: bool) {
    w.push(b'{');
    if windowed {
        let _ = write!(w, "\"time\":\"{}\",", timefmt::format(b.window));
    }
    match b.key {
        Key::All => {}
        Key::Source(s) => {
            w.extend_from_slice(b"\"source\":");
            put_bytes(w, s);
            w.push(b',');
        }
        Key::Severity(s) => {
            put_severity(w, s);
            w.push(b',');
        }
        Key::Value(v) => {
            w.extend_from_slice(b"\"value\":");
            put_value(w, v);
            w.push(b',');
        }
        Key::Missing => w.extend_from_slice(b"\"value\":null,"),
    }
    let _ = write!(w, "\"count\":{}", b.count);
    if let Some(avg) = b.avg() {
        let _ = write!(
            w,
            ",\"measured\":{},\"sum\":{},\"min\":{},\"max\":{},\"avg\":",
            b.measured, b.sum, b.min, b.max
        );
        put(w, &avg);
    }
    w.push(b'}');
}
