//! The HTTP API: routes, logins, limits and status codes.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use http_body_util::BodyExt;
use hyper::body::{Bytes, Incoming};
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Version};
use kinetio::sync::mpsc;
use serde_json::json;
use talora::Durability;

use crate::config::{Config, KeyHash, Limits, Scope, hash_key};
use crate::gate::{Gate, Held};
use crate::ingest::{self, Bounds, Failure, Mapping};
use crate::net::{Activity, Answer, Body, Kind};
use crate::otlp;
use crate::query::{self, Job};
use crate::store::{Counters, Store, Tenant};
use crate::{Error, Result, timefmt};

/// A client may take this long to send a request body.
const BODY_TIMEOUT: Duration = Duration::from_secs(60);
/// Longest query request body.
const MAX_QUERY_BODY: usize = 256 << 10;
/// The one gRPC method served.
const GRPC_LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
const TOO_MUCH: &str = "too much data in flight";
const LOGS_ONLY: &str = "only OpenTelemetry logs are stored here, not traces or metrics";

/// What a key gives access to.
#[derive(Debug)]
pub struct Access {
    /// The key's name, for logs.
    pub key: String,
    /// The key's tenant. Only a `metrics` key has none.
    pub tenant: Option<Arc<Tenant>>,
    /// What it may do.
    pub scopes: Vec<Scope>,
    /// The node id a sync key is tied to.
    pub node: Option<String>,
    /// The node is a hub.
    pub relay: bool,
}

/// State shared by every connection.
#[derive(Debug)]
pub struct App {
    /// Tenants.
    pub store: Store,
    keys: HashMap<KeyHash, Access>,
    limits: Limits,
    /// Set when queries still running should give up.
    pub stopping: Arc<AtomicBool>,
    /// Open HTTP connections.
    pub connections: Arc<Gate>,
    /// Connected nodes and hubs.
    pub sync_connections: Arc<Gate>,
    bytes: Arc<Gate>,
    writes: Arc<Gate>,
    queries: Arc<Gate>,
}

impl App {
    /// Builds the shared state from a checked configuration.
    pub fn new(cfg: &Config, store: Store) -> Result<Self> {
        let mut keys = HashMap::new();
        for (hash, k) in cfg.key_map()? {
            let tenant = match &k.tenant {
                None => None,
                Some(name) => Some(
                    store
                        .tenants
                        .iter()
                        .find(|t| t.name == *name)
                        .cloned()
                        .ok_or_else(|| Error(format!("key {:?}: no tenant {name:?}", k.name)))?,
                ),
            };
            let access = Access {
                key: k.name.clone(),
                tenant,
                scopes: k.scopes.clone(),
                node: k.node.clone(),
                relay: k.relay,
            };
            keys.insert(hash, access);
        }
        let l = cfg.limits.clone();
        Ok(Self {
            store,
            keys,
            stopping: Arc::default(),
            connections: Gate::new(l.max_connections),
            sync_connections: Gate::new(cfg.sync.as_ref().map_or(0, |s| s.max_connections)),
            bytes: Gate::new(l.max_inflight_bytes),
            writes: Gate::new(l.max_writes),
            queries: Gate::new(l.max_queries),
            limits: l,
        })
    }

    fn bounds(&self) -> Bounds {
        Bounds { line: self.limits.max_line_bytes, body: self.limits.max_decompressed_bytes }
    }

    /// What `key` gives access to, if it is valid.
    pub fn access(&self, key: &[u8]) -> Option<&Access> {
        self.keys.get(&hash_key(key))
    }
}

type Reply = Response<Body>;

fn reply(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> Reply {
    let mut r = Response::new(Body { kind: Kind::Full(body.into()), active: None });
    *r.status_mut() = status;
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    r
}

fn reply_json(status: StatusCode, v: &serde_json::Value) -> Reply {
    reply(status, "application/json", v.to_string() + "\n")
}

fn error(status: StatusCode, why: impl std::fmt::Display) -> Reply {
    reply_json(status, &json!({ "error": why.to_string() }))
}

/// Why a request was not served.
#[derive(Debug)]
struct Refused {
    status: StatusCode,
    why: String,
}

impl Refused {
    fn new(status: StatusCode, why: impl std::fmt::Display) -> Self {
        Self { status, why: why.to_string() }
    }

    fn reply(&self) -> Reply {
        error(self.status, &self.why).with_hints()
    }
}

impl From<Refused> for Box<Reply> {
    fn from(r: Refused) -> Self {
        Box::new(r.reply())
    }
}

trait Hints {
    fn with_hints(self) -> Self;
}

impl Hints for Reply {
    /// Adds the headers that tell a client how to go on: log in, or send
    /// the same request again later.
    fn with_hints(mut self) -> Self {
        let (name, value) = match self.status() {
            StatusCode::UNAUTHORIZED => (header::WWW_AUTHENTICATE, "Bearer"),
            StatusCode::TOO_MANY_REQUESTS
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::INSUFFICIENT_STORAGE => (header::RETRY_AFTER, "1"),
            _ => return self,
        };
        self.headers_mut().insert(name, HeaderValue::from_static(value));
        self
    }
}

/// Serves one request.
pub(crate) async fn serve(app: Arc<App>, activity: Activity, req: Request<Incoming>) -> Reply {
    let active = activity.begin();
    if req.version() == Version::HTTP_2 {
        // Not held until the answer is sent: an HTTP/2 client that never
        // reads it is then cut off as idle.
        return grpc(&app, req).await;
    }
    let mut r = route(&app, req).await.unwrap_or_else(|e| *e);
    r.body_mut().active = Some(active);
    r
}

/// The error is a finished response, boxed to keep results small.
type Handled = std::result::Result<Reply, Box<Reply>>;

async fn route(app: &Arc<App>, req: Request<Incoming>) -> Handled {
    let (path, get) = (req.uri().path().to_owned(), req.method() == Method::GET);
    let post = req.method() == Method::POST;
    match path.as_str() {
        "/healthz" if get => Ok(reply(StatusCode::OK, "text/plain", "ok\n")),
        "/metrics" if get => {
            login(app, req.headers(), Scope::Metrics)?;
            Ok(reply(StatusCode::OK, "text/plain; version=0.0.4", metrics(app)))
        }
        "/api/v1/nodes" if get => nodes(app, &req),
        "/api/v1/ingest/json" if post => ingest_json(app, req).await,
        "/api/v1/query" if post => run_query(app, req).await,
        "/v1/logs" if post => Ok(otlp_http(app, req).await),
        "/healthz" | "/metrics" | "/api/v1/nodes" => Ok(not_allowed("GET")),
        "/api/v1/ingest/json" | "/api/v1/query" | "/v1/logs" => Ok(not_allowed("POST")),
        "/v1/traces" | "/v1/metrics" => Ok(error(StatusCode::NOT_FOUND, LOGS_ONLY)),
        _ => Ok(error(StatusCode::NOT_FOUND, "no such path")),
    }
}

fn not_allowed(allow: &'static str) -> Reply {
    let mut r = error(StatusCode::METHOD_NOT_ALLOWED, format_args!("use {allow}"));
    r.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allow));
    r
}

/// Checks `Authorization: Bearer KEY`.
fn login<'a>(app: &'a App, h: &HeaderMap, scope: Scope) -> std::result::Result<&'a Access, Refused> {
    let key = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.as_bytes().split_at_checked(7))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case(b"Bearer "))
        .map(|(_, key)| key.trim_ascii());
    let access = key.and_then(|k| app.access(k)).ok_or_else(|| {
        Refused::new(StatusCode::UNAUTHORIZED, "send a valid key as Authorization: Bearer KEY")
    })?;
    if !access.scopes.contains(&scope) {
        return Err(Refused::new(StatusCode::FORBIDDEN, "this key may not do that"));
    }
    Ok(access)
}

/// Like [`login`], for paths that work on the key's tenant.
fn tenant(app: &App, h: &HeaderMap, scope: Scope) -> std::result::Result<Arc<Tenant>, Refused> {
    login(app, h, scope)?
        .tenant
        .clone()
        .ok_or_else(|| Refused::new(StatusCode::FORBIDDEN, "this key has no tenant"))
}

/// Reads a request body into memory, within `max` and the shared budget.
async fn read_body(
    app: &App,
    body: Incoming,
    max: usize,
) -> std::result::Result<(Vec<Bytes>, usize, Held), Refused> {
    let too_large = || Refused::new(StatusCode::PAYLOAD_TOO_LARGE, format_args!("body is over {max} bytes"));
    let full = || Refused::new(StatusCode::TOO_MANY_REQUESTS, TOO_MUCH);
    if hyper::body::Body::size_hint(&body).lower() > max as u64 {
        return Err(too_large());
    }
    let mut held = app.bytes.take(0).ok_or_else(full)?;
    let read = async {
        let (mut parts, mut len, mut body) = (Vec::new(), 0, body);
        while let Some(frame) = body.frame().await {
            let frame =
                frame.map_err(|_| Refused::new(StatusCode::BAD_REQUEST, "could not read the body"))?;
            let Ok(data) = frame.into_data() else { continue };
            len += data.len();
            if len > max {
                return Err(too_large());
            }
            if !held.grow(data.len()) {
                return Err(full());
            }
            parts.push(data);
        }
        Ok((parts, len))
    };
    match kinetio::time::timeout(BODY_TIMEOUT, read).await {
        Ok(r) => r.map(|(parts, len)| (parts, len, held)),
        Err(_) => Err(Refused::new(StatusCode::REQUEST_TIMEOUT, "the body took too long to arrive")),
    }
}

/// The parts of a body as one reader.
struct Parts(std::collections::VecDeque<Bytes>);

impl Read for Parts {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let mut have = self.fill_buf()?;
        let n = have.read(out)?;
        self.consume(n);
        Ok(n)
    }
}

impl BufRead for Parts {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        while self.0.front().is_some_and(Bytes::is_empty) {
            self.0.pop_front();
        }
        Ok(self.0.front().map_or(&[], |b| b))
    }

    fn consume(&mut self, n: usize) {
        if let Some(b) = self.0.front_mut() {
            *b = b.split_off(n.min(b.len()));
        }
    }
}

#[derive(Clone, Copy)]
enum Encoding {
    Identity,
    Gzip,
    Zstd,
}

impl Encoding {
    /// Reads the header `name`.
    fn of(h: &HeaderMap, name: &str) -> std::result::Result<Self, Refused> {
        match h.get(name).map(|v| v.as_bytes().to_ascii_lowercase()).as_deref() {
            None | Some(b"identity" | b"") => Ok(Self::Identity),
            Some(b"gzip" | b"x-gzip") => Ok(Self::Gzip),
            Some(b"zstd") => Ok(Self::Zstd),
            _ => Err(Refused::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                format_args!("{name} must be gzip or zstd"),
            )),
        }
    }

    fn reader(self, body: Parts) -> std::io::Result<Box<dyn BufRead>> {
        Ok(match self {
            Self::Identity => Box::new(body),
            Self::Gzip => Box::new(BufReader::new(flate2::bufread::MultiGzDecoder::new(body))),
            Self::Zstd => {
                let mut d = zstd::stream::read::Decoder::with_buffer(body)?;
                // Bounds the memory a frame can ask for (8 MiB).
                d.window_log_max(23)?;
                Box::new(BufReader::new(d))
            }
        })
    }
}

/// How durable the client wants its rows to be before the answer.
fn durability(h: &HeaderMap) -> std::result::Result<Durability, Refused> {
    match h.get("x-talora-durability").map(HeaderValue::as_bytes) {
        None | Some(b"synced") => Ok(Durability::Synced),
        Some(b"written") => Ok(Durability::Written),
        _ => Err(Refused::new(StatusCode::BAD_REQUEST, "X-Talora-Durability must be synced or written")),
    }
}

fn write_slot(app: &App) -> std::result::Result<Held, Refused> {
    app.writes.take(1).ok_or_else(|| Refused::new(StatusCode::TOO_MANY_REQUESTS, "too many writes at once"))
}

/// Why storing a request stopped.
fn stopped(e: Failure, bounds: Bounds) -> Refused {
    match e {
        Failure::Body(e) => Refused::new(StatusCode::BAD_REQUEST, format_args!("damaged body: {e}")),
        Failure::TooLarge => Refused::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            format_args!("body is over {} bytes after decompression", bounds.body),
        ),
        Failure::Busy => Refused::new(StatusCode::TOO_MANY_REQUESTS, TOO_MUCH),
        Failure::Store(e) => {
            eprintln!("talorad: write failed: {e}");
            Refused::new(store_status(&e), format_args!("could not store: {e}"))
        }
    }
}

fn count_ingest(t: &Tenant, accepted: u64, rejected: u64, bytes: usize) {
    Counters::add(&t.counters.rows, accepted);
    Counters::add(&t.counters.rejected, rejected);
    Counters::add(&t.counters.bytes, bytes as u64);
}

async fn ingest_json(app: &Arc<App>, req: Request<Incoming>) -> Handled {
    let bad = |why: &str| Box::new(error(StatusCode::BAD_REQUEST, why));
    let tenant = tenant(app, req.headers(), Scope::Write)?;
    let encoding = Encoding::of(req.headers(), "content-encoding")?;
    let durability = durability(req.headers())?;
    let map = Mapping::from_params(req.uri().query().unwrap_or_default()).map_err(|e| bad(&e))?;
    let (parts, len, held) = read_body(app, req.into_body(), app.limits.max_body_bytes).await?;
    let slot = write_slot(app)?;
    let bounds = app.bounds();
    let (report, res) = kinetio::spawn_blocking(move || {
        // Freed when the work ends, even if the client has gone.
        let _held = (held, slot);
        let write = |b: &talora::WriteBatch| tenant.db.write_with(b, durability);
        let (report, res) = match encoding.reader(Parts(parts.into())) {
            Ok(r) => ingest::json_lines(r, &map, timefmt::now(), bounds, write),
            Err(e) => (ingest::Report::default(), Err(Failure::Body(e))),
        };
        count_ingest(&tenant, report.accepted, report.rejected, len);
        (report, res)
    })
    .await;

    let failed = match res {
        Ok(()) if report.accepted == 0 && report.rejected > 0 => {
            Refused::new(StatusCode::BAD_REQUEST, "no line could be stored")
        }
        Ok(()) => return Ok(reply_json(StatusCode::OK, &json!(report))),
        Err(e) => stopped(e, bounds),
    };
    let mut body = json!(report);
    if let Some(o) = body.as_object_mut() {
        o.insert("error".into(), failed.why.into());
    }
    Ok(reply_json(failed.status, &body).with_hints())
}

/// Reads all of a body into memory, within `max` and the shared budget.
fn unpack(
    encoding: Encoding,
    body: Parts,
    max: u64,
    held: &mut Held,
) -> std::result::Result<Vec<u8>, Failure> {
    let mut r = encoding.reader(body).map_err(Failure::Body)?;
    let mut out = Vec::new();
    loop {
        let part = r.fill_buf().map_err(Failure::Body)?;
        let n = part.len();
        if n == 0 {
            return Ok(out);
        }
        if (out.len() + n) as u64 > max || !held.may_grow(n) {
            return Err(Failure::TooLarge);
        }
        if !held.grow(n) {
            return Err(Failure::Busy);
        }
        out.extend_from_slice(part);
        r.consume(n);
    }
}

/// An OpenTelemetry request, once its key and headers are checked.
struct OtlpUpload {
    tenant: Arc<Tenant>,
    durability: Durability,
    encoding: Encoding,
    format: otlp::Format,
    body: Parts,
    len: usize,
    held: Held,
}

/// Stores OpenTelemetry logs.
async fn store_otlp(app: &App, up: OtlpUpload) -> std::result::Result<otlp::Report, Refused> {
    let slot = write_slot(app)?;
    let bounds = app.bounds();
    let (report, res) = kinetio::spawn_blocking(move || {
        // Freed when the work ends, even if the client has gone.
        let (_slot, mut held) = (slot, up.held);
        let write = |b: &talora::WriteBatch| up.tenant.db.write_with(b, up.durability);
        let (report, res) = match unpack(up.encoding, up.body, bounds.body, &mut held) {
            Ok(body) => otlp::logs(&body, up.format, timefmt::now(), bounds, write),
            Err(e) => (otlp::Report::default(), Err(e)),
        };
        count_ingest(&up.tenant, report.accepted, report.rejected, up.len);
        (report, res)
    })
    .await;
    res.map(|()| report.clone()).map_err(|e| {
        let mut r = stopped(e, bounds);
        if report.accepted > 0 {
            let _ = write!(r.why, " ({} log records before that were stored)", report.accepted);
        }
        r
    })
}

/// `POST /v1/logs`: OTLP over HTTP, as protobuf or JSON. The answer, errors
/// included, has the format of the request.
async fn otlp_http(app: &App, req: Request<Incoming>) -> Reply {
    let kind = req.headers().get(header::CONTENT_TYPE).map(|v| v.as_bytes().to_ascii_lowercase());
    let kind = kind.as_deref().and_then(|v| v.split(|b| *b == b';').next()).map(<[u8]>::trim_ascii);
    let (format, content_type) = match kind {
        Some(b"application/x-protobuf") => (otlp::Format::Proto, "application/x-protobuf"),
        Some(b"application/json") => (otlp::Format::Json, "application/json"),
        _ => {
            return error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Content-Type must be application/x-protobuf or application/json",
            );
        }
    };
    let store = async {
        let h = req.headers();
        let tenant = tenant(app, h, Scope::Write)?;
        let (encoding, durability) = (Encoding::of(h, "content-encoding")?, durability(h)?);
        let (parts, len, held) = read_body(app, req.into_body(), app.limits.max_body_bytes).await?;
        let body = Parts(parts.into());
        store_otlp(app, OtlpUpload { tenant, durability, encoding, format, body, len, held }).await
    };
    match store.await {
        Ok(report) => reply(StatusCode::OK, content_type, report.response(format)),
        Err(mut e) => {
            // OpenTelemetry clients send again only after 429, 502, 503 and
            // 504, and drop their logs after anything else.
            if matches!(e.status, StatusCode::REQUEST_TIMEOUT | StatusCode::INSUFFICIENT_STORAGE) {
                e.status = StatusCode::SERVICE_UNAVAILABLE;
            }
            let status = otlp::status(format, grpc_code(e.status), &e.why);
            reply(e.status, content_type, status).with_hints()
        }
    }
}

/// The gRPC code of a refusal. Clients send again after 14 (UNAVAILABLE).
fn grpc_code(s: StatusCode) -> u8 {
    match s {
        StatusCode::BAD_REQUEST => 3,
        StatusCode::FORBIDDEN => 7,
        // Without retry information this means: do not send it again.
        StatusCode::PAYLOAD_TOO_LARGE => 8,
        StatusCode::NOT_FOUND | StatusCode::UNSUPPORTED_MEDIA_TYPE => 12,
        StatusCode::UNAUTHORIZED => 16,
        _ => 14,
    }
}

/// Serves an HTTP/2 request, which can only be a gRPC call.
async fn grpc(app: &App, req: Request<Incoming>) -> Reply {
    const KIND: &str = "application/grpc";
    let kind = req.headers().get(header::CONTENT_TYPE).map(HeaderValue::as_bytes);
    if !kind.is_some_and(|v| v.starts_with(KIND.as_bytes())) {
        let mut r = reply(StatusCode::UNSUPPORTED_MEDIA_TYPE, "text/plain", Bytes::new());
        r.headers_mut().remove(header::CONTENT_TYPE);
        return r;
    }
    let mut r = reply(StatusCode::OK, KIND, Bytes::new());
    r.headers_mut().insert("grpc-accept-encoding", HeaderValue::from_static("identity,gzip,zstd"));
    match grpc_logs(app, req).await {
        Ok(report) => {
            let message = report.response(otlp::Format::Proto);
            // Not compressed, then the length.
            let mut framed = vec![0];
            framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
            framed.extend_from_slice(&message);
            let mut trailers = HeaderMap::new();
            trailers.insert("grpc-status", HeaderValue::from_static("0"));
            r.body_mut().kind = Kind::Grpc(framed.into(), Some(trailers));
        }
        Err(e) => {
            r.headers_mut().insert("grpc-status", HeaderValue::from(u16::from(grpc_code(e.status))));
            if let Ok(why) = HeaderValue::from_str(&percent_encode(&e.why)) {
                r.headers_mut().insert("grpc-message", why);
            }
        }
    }
    r
}

async fn grpc_logs(app: &App, req: Request<Incoming>) -> std::result::Result<otlp::Report, Refused> {
    match req.uri().path() {
        GRPC_LOGS => {}
        p if p.starts_with("/opentelemetry.proto.collector.") => {
            return Err(Refused::new(StatusCode::NOT_FOUND, LOGS_ONLY));
        }
        _ => return Err(Refused::new(StatusCode::NOT_FOUND, "no such method")),
    }
    let h = req.headers();
    let tenant = tenant(app, h, Scope::Write)?;
    let (encoding, durability) = (Encoding::of(h, "grpc-encoding")?, durability(h)?);
    let max = app.limits.max_body_bytes.saturating_add(5);
    let (parts, len, held) = read_body(app, req.into_body(), max).await?;
    let mut body = Parts(parts.into());
    // One message: whether it is compressed, its length, and its bytes.
    let bad = |why: &str| Refused::new(StatusCode::BAD_REQUEST, why);
    let mut head = [0; 5];
    body.read_exact(&mut head).map_err(|_| bad("the call has no message"))?;
    let [compressed, size @ ..] = head;
    if u32::from_be_bytes(size) as usize != len - head.len() {
        return Err(bad("the call must have exactly one whole message"));
    }
    let encoding = if compressed == 0 { Encoding::Identity } else { encoding };
    let format = otlp::Format::Proto;
    store_otlp(app, OtlpUpload { tenant, durability, encoding, format, body, len, held }).await
}

/// Text for the `grpc-message` header.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b' '..=b'~' if b != b'%' => out.push(char::from(b)),
            _ => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

fn store_status(e: &talora::Error) -> StatusCode {
    match e {
        talora::Error::Io(std::io::ErrorKind::StorageFull) => StatusCode::INSUFFICIENT_STORAGE,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}

async fn run_query(app: &Arc<App>, req: Request<Incoming>) -> Handled {
    let bad = |why: &str| Box::new(error(StatusCode::BAD_REQUEST, why));
    let tenant = tenant(app, req.headers(), Scope::Read)?;
    let is_json = req
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().to_ascii_lowercase().starts_with(b"application/json"));
    let (parts, _, _held) = read_body(app, req.into_body(), MAX_QUERY_BODY).await?;
    let body = parts.concat();
    let text = if is_json {
        let v: serde_json::Value =
            serde_json::from_slice(&body).map_err(|e| bad(&format!("not JSON: {e}")))?;
        v.get("query").and_then(|q| q.as_str()).ok_or_else(|| bad("query must be a string"))?.to_owned()
    } else {
        String::from_utf8(body).map_err(|_| bad("the query is not UTF-8"))?
    };
    let parsed = talora::parse_query_at(text.trim_end(), timefmt::now()).map_err(|e| {
        Box::new(reply_json(StatusCode::BAD_REQUEST, &json!({ "error": e.message, "at": e.at })))
    })?;
    let slot = app
        .queries
        .take(1)
        .ok_or_else(|| Refused::new(StatusCode::TOO_MANY_REQUESTS, "too many queries at once"))?;
    Counters::add(&tenant.counters.queries, 1);

    let deadline = Instant::now() + Duration::from_secs(app.limits.query_timeout_secs);
    let job =
        Job { query: parsed, max_rows: app.limits.max_rows, deadline, stopping: Arc::clone(&app.stopping) };
    let (tx, rx) = mpsc::channel(4);
    drop(kinetio::spawn_blocking(move || {
        // Held until the engine is done, which can be after the client left.
        let _slot = slot;
        query::run(&tenant.db, job, tx);
    }));
    match Answer::start(rx, deadline).await {
        Some(Ok(answer)) => {
            let mut r = Response::new(Body { kind: Kind::Stream(answer), active: None });
            r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/x-ndjson"));
            Ok(r)
        }
        Some(Err(e @ talora::Error::InvalidQuery(_))) => Err(bad(&e.to_string())),
        Some(Err(e)) => {
            eprintln!("talorad: query failed: {e}");
            Ok(error(StatusCode::INTERNAL_SERVER_ERROR, e))
        }
        None => Ok(error(StatusCode::GATEWAY_TIMEOUT, "the query ran out of time")),
    }
}

/// The nodes and hubs that sync into the key's tenant.
fn nodes(app: &App, req: &Request<Incoming>) -> Handled {
    let tenant = tenant(app, req.headers(), Scope::Read)?;
    let list: Vec<_> = tenant
        .synced()
        .map(|(n, relay)| json!({ "node": n.node, "relay": relay, "shards": n.shards.len(), "lost": n.lost }))
        .collect();
    Ok(reply_json(StatusCode::OK, &json!({ "nodes": list })))
}

/// Prometheus text format.
fn metrics(app: &App) -> String {
    let mut out = String::new();
    let mut family = |name: &str, kind: &str, help: &str, rows: Vec<(String, u64)>| {
        let _ = writeln!(out, "# HELP talorad_{name} {help}\n# TYPE talorad_{name} {kind}");
        for (labels, v) in rows {
            let _ = writeln!(out, "talorad_{name}{labels} {v}");
        }
    };
    let one = |v: usize| vec![(String::new(), v as u64)];
    family("http_connections", "gauge", "Open HTTP connections.", one(app.connections.used()));
    family("sync_connections", "gauge", "Connected nodes and hubs.", one(app.sync_connections.used()));
    family("inflight_bytes", "gauge", "Request bytes held in memory.", one(app.bytes.used()));
    family("running_writes", "gauge", "Ingest requests being stored.", one(app.writes.used()));
    family("running_queries", "gauge", "Queries running.", one(app.queries.used()));

    // Tenant names need no escaping: the configuration allows only a-z, 0-9, - and _.
    let all: Vec<_> = app.store.tenants.iter().map(|t| (t, t.db.stats())).collect();
    let mut per_tenant = |name: &str, kind: &str, help: &str, f: &dyn Fn(&Tenant, &talora::Stats) -> u64| {
        let rows = all.iter().map(|(t, s)| (format!("{{tenant=\"{}\"}}", t.name), f(t, s))).collect();
        family(name, kind, help, rows);
    };
    let c = Ordering::Relaxed;
    per_tenant("ingest_rows_total", "counter", "Rows stored over HTTP.", &|t, _| t.counters.rows.load(c));
    per_tenant("ingest_rejected_total", "counter", "Lines refused.", &|t, _| t.counters.rejected.load(c));
    per_tenant("ingest_bytes_total", "counter", "Ingest bytes received.", &|t, _| t.counters.bytes.load(c));
    per_tenant("queries_total", "counter", "Queries started.", &|t, _| t.counters.queries.load(c));
    per_tenant("rows", "gauge", "Rows stored.", &|_, s| s.file_rows + s.memory_rows);
    per_tenant("memory_rows", "gauge", "Rows not yet in data files.", &|_, s| s.memory_rows);
    per_tenant("files", "gauge", "Data files.", &|_, s| s.files);
    per_tenant("file_bytes", "gauge", "Bytes of data files.", &|_, s| s.file_bytes);
    per_tenant("sync_lost_total", "counter", "Gaps reported by nodes and hubs.", &|t, _| {
        t.synced().map(|(n, _)| n.lost).sum()
    });
    out
}
