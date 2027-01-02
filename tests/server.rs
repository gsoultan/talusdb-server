#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic)]
//! End to end: a real server, real sockets and real TaloraDB nodes.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use talora::ship::proto::{self, ErrorCode, Message};
use talora::ship::{Shipper, TcpShipper};
use talora::sync::SyncConfig;
use talora::{Lsn, Talora, WriteBatch};
use talorad::config::{Config, new_key};
use talorad::server::Server;

const T0: u64 = 1_766_000_000_000_000_000;

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!("talorad-{name}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Keys by name, and the configuration text that knows them.
struct Setup {
    dir: Dir,
    keys: Vec<(&'static str, String)>,
    text: String,
}

impl Setup {
    fn new(extra: &str) -> Self {
        let dir = Dir::new("server");
        let mut text = format!(
            "data_dir = {:?}\n[http]\nlisten = '127.0.0.1:0'\ncores = 2\n[sync]\nlisten = '127.0.0.1:0'\n\
             [storage]\nshards = 2\nbuffer_mib = 8\n{extra}\n[[tenant]]\nname = 'a'\n[[tenant]]\nname = 'b'\n",
            dir.0.join("data")
        );
        let mut keys = Vec::new();
        for (name, rest) in [
            ("a-write", "tenant = 'a'\nscopes = ['write']"),
            ("a-read", "tenant = 'a'\nscopes = ['read']"),
            ("b", "tenant = 'b'\nscopes = ['read', 'write']"),
            ("web-1", "tenant = 'a'\nscopes = ['sync']\nnode = 'web-1'"),
            ("site", "tenant = 'a'\nscopes = ['sync']\nnode = 'site'\nrelay = true"),
            ("metrics", "scopes = ['metrics']"),
        ] {
            let (key, hash) = new_key().unwrap();
            text += &format!("[[key]]\nname = '{name}'\nhash = '{hash}'\n{rest}\n");
            keys.push((name, key));
        }
        Self { dir, keys, text }
    }

    fn start(&self) -> Server {
        Server::start(&Config::parse(&self.text).unwrap()).unwrap()
    }

    /// Turns TLS on for `section` with a new certificate for `host`.
    /// Returns the certificate's file.
    fn tls(&mut self, section: &str, host: &str) -> PathBuf {
        let made = rcgen::generate_simple_self_signed(vec![host.into()]).unwrap();
        let (c, k) = (self.dir.0.join("cert.pem"), self.dir.0.join("key.pem"));
        std::fs::write(&c, made.cert.pem()).unwrap();
        std::fs::write(&k, made.signing_key.serialize_pem()).unwrap();
        let on = format!("[{section}]\ntls_cert = {c:?}\ntls_key = {k:?}\n");
        self.text = self.text.replacen(&format!("[{section}]\n"), &on, 1);
        c
    }

    fn key(&self, name: &str) -> &str {
        &self.keys.iter().find(|(n, _)| *n == name).unwrap().1
    }
}

struct Reply {
    status: u16,
    head: String,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }

    fn lines(&self) -> Vec<Value> {
        self.body.lines().map(|l| serde_json::from_str(l).unwrap()).collect()
    }
}

/// One request on its own connection.
fn send(mut s: impl Read + Write, method: &str, path: &str, key: &str, headers: &str, body: &[u8]) -> Reply {
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer {key}\r\n\
         Content-Length: {}\r\n{headers}\r\n",
        body.len()
    );
    s.write_all(head.as_bytes()).unwrap();
    // The server may answer and close before it has read a refused body.
    let _ = s.write_all(body);
    let _ = s.flush();
    let mut raw = Vec::new();
    let _ = s.read_to_end(&mut raw);
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("a response");
    let head = String::from_utf8(raw[..at].to_vec()).unwrap().to_lowercase();
    let mut body = raw[at + 4..].to_vec();
    if head.contains("transfer-encoding: chunked") {
        body = unchunk(&body);
    }
    Reply { status: head[9..12].parse().unwrap(), head, body: String::from_utf8(body).unwrap() }
}

fn unchunk(mut b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let nl = b.windows(2).position(|w| w == b"\r\n").unwrap();
        let n = usize::from_str_radix(std::str::from_utf8(&b[..nl]).unwrap(), 16).unwrap();
        if n == 0 {
            return out;
        }
        out.extend_from_slice(&b[nl + 2..nl + 2 + n]);
        b = &b[nl + 4 + n..];
    }
}

fn http(s: &Server, method: &str, path: &str, key: &str, headers: &str, body: &[u8]) -> Reply {
    let c = TcpStream::connect(s.http_addr()).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    send(c, method, path, key, headers, body)
}

fn ingest(s: &Server, key: &str, body: &str) -> Reply {
    http(s, "POST", "/api/v1/ingest/json", key, "", body.as_bytes())
}

fn query(s: &Server, key: &str, q: &str) -> Reply {
    http(s, "POST", "/api/v1/query", key, "", q.as_bytes())
}

fn count(s: &Server, key: &str, q: &str) -> u64 {
    let r = query(s, key, &format!("{q} | count"));
    assert_eq!(r.status, 200, "{}", r.body);
    r.lines()[0]["count"].as_u64().unwrap_or(0)
}

fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(20);
    while !ok() {
        assert!(Instant::now() < until, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn logs_go_in_and_come_out_and_survive_a_restart() {
    let t = Setup::new("");
    let s = t.start();
    let r = ingest(
        &s,
        t.key("a-write"),
        "{\"time\":\"2025-12-17T19:33:20Z\",\"source\":\"api\",\"level\":\"error\",\"message\":\"upstream timeout\",\"status\":503}\n\
         {\"time\":\"2025-12-17T19:33:21Z\",\"source\":\"web\",\"level\":\"info\",\"message\":\"ok\",\"status\":200}\nbroken\n",
    );
    assert_eq!(r.status, 200);
    let j = r.json();
    assert_eq!((&j["accepted"], &j["rejected"], &j["errors"][0]["line"]), (&json!(2), &json!(1), &json!(3)));

    let check = |s: &Server| {
        let r = query(s, t.key("a-read"), "status >= 500 \"timeout\" | sort -ts | limit 10");
        assert!(r.head.contains("application/x-ndjson"));
        let l = r.lines();
        assert_eq!(
            l[0],
            json!({"time": "2025-12-17T19:33:20Z", "severity": 5, "level": "error", "source": "api",
                   "message": "upstream timeout", "fields": {"status": 503}})
        );
        assert_eq!(l.len(), 2);
        assert_eq!((&l[1]["end"]["rows"], &l[1]["end"]["truncated"]), (&json!(1), &json!(false)));
        let l = query(s, t.key("a-read"), "* | histogram 1m by source").lines();
        assert_eq!(l.len(), 3);
        assert_eq!(l[0]["time"], "2025-12-17T19:33:00Z");
    };
    check(&s);
    // The same query as JSON.
    let r = http(
        &s,
        "POST",
        "/api/v1/query",
        t.key("a-read"),
        "Content-Type: application/json\r\n",
        br#"{"query":"level>=error"}"#,
    );
    assert_eq!(r.lines().len(), 2);
    s.stop().unwrap();
    let s = t.start();
    check(&s);
    s.stop().unwrap();
}

#[test]
fn keys_limit_what_a_client_can_do() {
    let t = Setup::new("");
    let s = t.start();
    assert_eq!(ingest(&s, t.key("a-write"), "{\"message\":\"secret of a\"}").status, 200);
    let r = ingest(&s, "tk_wrong", "{\"message\":\"x\"}");
    assert_eq!(r.status, 401);
    assert!(r.head.contains("www-authenticate"));
    assert_eq!(ingest(&s, t.key("a-read"), "{}").status, 403);
    assert_eq!(query(&s, t.key("a-write"), "*").status, 403);
    assert_eq!(query(&s, t.key("metrics"), "*").status, 403);
    assert_eq!(ingest(&s, t.key("web-1"), "{}").status, 403);
    assert_eq!(http(&s, "GET", "/metrics", t.key("a-read"), "", b"").status, 403);
    // Tenant b never sees tenant a.
    assert_eq!(query(&s, t.key("b"), "*").lines().len(), 1);
    assert_eq!(query(&s, t.key("a-read"), "*").lines().len(), 2);

    let m = http(&s, "GET", "/metrics", t.key("metrics"), "", b"").body;
    assert!(m.contains("talorad_ingest_rows_total{tenant=\"a\"} 1\n"), "{m}");
    assert!(m.contains("talorad_ingest_rows_total{tenant=\"b\"} 0\n"));
    assert_eq!(http(&s, "GET", "/healthz", "", "", b"").status, 200);
    assert_eq!(http(&s, "GET", "/nope", "", "", b"").status, 404);
    assert_eq!(http(&s, "GET", "/api/v1/query", t.key("a-read"), "", b"").status, 405);
    s.stop().unwrap();
}

#[test]
fn bad_requests_are_refused_and_explained() {
    let t = Setup::new("[limits]\nmax_body_bytes = 1000\nmax_decompressed_bytes = 5000\nmax_rows = 3\n");
    let s = t.start();
    let r = query(&s, t.key("a-read"), "status >=");
    assert_eq!(r.status, 400);
    assert!(r.json()["at"].is_u64(), "{}", r.body);
    assert_eq!(ingest(&s, t.key("a-write"), "nope\nnope").status, 400);
    assert_eq!(ingest(&s, t.key("a-write"), &"x".repeat(1001)).status, 413);
    let path = "/api/v1/ingest/json";
    let w = t.key("a-write");
    assert_eq!(http(&s, "POST", path, w, "Content-Encoding: br\r\n", b"x").status, 415);
    assert_eq!(http(&s, "POST", path, w, "Content-Encoding: gzip\r\n", b"not gzip").status, 400);
    assert_eq!(http(&s, "POST", path, w, "X-Talora-Durability: maybe\r\n", b"{}").status, 400);
    assert_eq!(http(&s, "POST", "/api/v1/ingest/json?sorce=x", w, "", b"{}").status, 400);

    // Compressed bodies, and a small one that unpacks to too much.
    let gz = |b: &[u8]| {
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        e.write_all(b).unwrap();
        e.finish().unwrap()
    };
    let four = "{\"message\":\"m\"}\n".repeat(4);
    assert_eq!(http(&s, "POST", path, w, "Content-Encoding: gzip\r\n", &gz(four.as_bytes())).status, 200);
    let z = zstd::encode_all(four.as_bytes(), 3).unwrap();
    assert_eq!(http(&s, "POST", path, w, "Content-Encoding: zstd\r\n", &z).status, 200);
    assert_eq!(http(&s, "POST", path, w, "Content-Encoding: gzip\r\n", &gz(&[b' '; 100_000])).status, 413);

    // The row cap is visible to the client.
    let l = query(&s, t.key("a-read"), "*").lines();
    assert_eq!(l.len(), 4);
    assert_eq!(l[3]["end"]["truncated"], true);
    let l = query(&s, t.key("a-read"), "* | limit 3").lines();
    assert_eq!(l[3]["end"]["truncated"], false);
    s.stop().unwrap();
}

#[test]
fn a_second_server_cannot_open_the_same_folder() {
    let t = Setup::new("");
    let s = t.start();
    let e = Server::start(&Config::parse(&t.text).unwrap()).unwrap_err();
    assert!(e.to_string().contains("in use"), "{e}");
    s.stop().unwrap();
    t.start().stop().unwrap();
}

/// Writes `n` rows, numbered from `from`, to a node's database.
fn write_rows(db: &Talora, from: u64, n: u64) {
    let mut b = WriteBatch::new();
    for i in from..from + n {
        b.push(T0 + i, b"app", 3, format!("row {i}").as_bytes()).unwrap();
        b.field("n", i as i64).unwrap();
        // A node cannot pass itself off as another one.
        b.field("node", "someone-else").unwrap();
        if b.len() == 500 {
            db.write(&b).unwrap();
            b.clear();
        }
    }
    db.write(&b).unwrap();
}

/// `ca` is the server's certificate if it uses TLS.
fn enable(dir: &Path, addr: SocketAddr, ca: Option<&Path>, key: &str, node: &str) {
    let scheme = if ca.is_some() { "tls" } else { "tcp" };
    let mut c = SyncConfig::new(format!("{scheme}://{addr}"), key);
    c.ca = ca.map(Path::to_owned);
    c.node = Some(node.into());
    c.poll = Duration::from_millis(20);
    talora::sync::enable(dir, &c).unwrap();
}

#[test]
fn nodes_and_site_hubs_sync_and_resume_after_a_server_restart() {
    sync_and_resume(false);
}

#[test]
fn the_same_over_tls() {
    sync_and_resume(true);
}

fn sync_and_resume(tls: bool) {
    let mut t = Setup::new("");
    let cert = tls.then(|| t.tls("sync", "127.0.0.1"));
    let ca = cert.as_deref();
    let s = t.start();
    // Keep the port, so that nodes find the restarted server.
    let addr = s.sync_addr().unwrap();
    t.text =
        t.text.replacen("listen = '127.0.0.1:0'\n[storage]", &format!("listen = '{addr}'\n[storage]"), 1);
    assert!(t.text.contains(&addr.to_string()));

    let node_dir = t.dir.0.join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    enable(&node_dir, addr, ca, t.key("web-1"), "web-1");
    let node = Talora::open(&node_dir).unwrap();

    // A site hub's database: rows in it already carry node names.
    let site_dir = t.dir.0.join("site");
    std::fs::create_dir_all(&site_dir).unwrap();
    enable(&site_dir, addr, ca, t.key("site"), "site");
    let site = Talora::open(&site_dir).unwrap();
    let mut b = WriteBatch::new();
    b.push(T0, b"device", 3, b"from the edge").unwrap();
    b.field("node", "edge-9").unwrap();
    site.write(&b).unwrap();

    write_rows(&node, 0, 5_000);
    let r = t.key("a-read").to_owned();
    eventually("first rows", || count(&s, &r, "source = app") == 5_000);
    eventually("site rows", || count(&s, &r, "node = edge-9") == 1);
    assert_eq!(count(&s, &r, "node = web-1"), 5_000);
    // One name per row: the client's own was replaced, not added to.
    let row = &query(&s, &r, "source = app | limit 1").lines()[0];
    assert_eq!(row["fields"]["node"], "web-1");
    let l = http(&s, "GET", "/api/v1/nodes", &r, "", b"").json();
    let mut seen: Vec<_> =
        l["nodes"].as_array().unwrap().iter().map(|n| (n["node"].clone(), n["relay"].clone())).collect();
    seen.sort_by_key(|n| n.0.to_string());
    assert_eq!(seen, [(json!("site"), json!(true)), (json!("web-1"), json!(false))]);
    assert_eq!(count(&s, t.key("b"), "*"), 0);

    s.stop().unwrap();
    write_rows(&node, 5_000, 5_000);
    let s = t.start();
    eventually("rows written while the server was down", || count(&s, &r, "source = app") >= 10_000);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(count(&s, &r, "source = app"), 10_000);
    drop((node, site));
    s.stop().unwrap();
}

fn hello<'a>(token: &'a str, node: &'a str) -> Message<'a> {
    Message::Hello {
        version: proto::VERSION,
        token: token.as_bytes(),
        node: node.as_bytes(),
        incarnation: 1,
        shards: 1,
    }
}

/// Sends `msgs` and returns the last answer, or `None` if the server hung up.
fn talk(addr: SocketAddr, msgs: &[Message<'_>]) -> Option<Result<(), ErrorCode>> {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let mut last = None;
    for m in msgs {
        proto::write_message(&mut c, m, &mut Vec::new()).ok()?;
        let mut buf = Vec::new();
        last = Some(match proto::read_message(&mut c, &mut buf).ok()? {
            Message::Error { code, .. } => Err(code),
            _ => Ok(()),
        });
    }
    last
}

#[test]
fn a_sync_key_works_only_for_its_own_node() {
    let t = Setup::new("");
    let s = t.start();
    let a = s.sync_addr().unwrap();
    let k = t.key("web-1");
    let denied = Some(Err(ErrorCode::Unauthorized));
    assert_eq!(talk(a, &[hello(k, "web-1")]), Some(Ok(())));
    assert_eq!(talk(a, &[hello(k, "web-2")]), denied);
    assert_eq!(talk(a, &[hello("tk_wrong", "web-1")]), denied);
    // A key without the sync scope.
    assert_eq!(talk(a, &[hello(t.key("a-write"), "web-1")]), denied);
    let frames = Message::Frames {
        shard: 0,
        end: Lsn { segment: 0, offset: 0 },
        skipped: false,
        codec: 0,
        raw_len: 0,
        data: &[],
    };
    assert_eq!(talk(a, std::slice::from_ref(&frames)), Some(Err(ErrorCode::BadRequest)));
    // Introducing itself again as another node ends the connection.
    let again = talk(a, &[hello(k, "web-1"), frames, hello(k, "web-2")]);
    assert_eq!(again, Some(Err(ErrorCode::BadRequest)));
    let names: Vec<_> = s.app().store.tenants[0].synced().map(|(n, _)| n.node).collect();
    assert_eq!(names, ["web-1"]);

    // Junk, and a length that would need a huge buffer.
    for junk in [&b"GET / HTTP/1.1\r\n\r\n"[..], &[0xff; 64]] {
        let mut c = TcpStream::connect(a).unwrap();
        c.write_all(junk).unwrap();
        let _ = c.read_to_end(&mut Vec::new());
    }
    assert_eq!(talk(a, &[hello(k, "web-1")]), Some(Ok(())));
    s.stop().unwrap();
}

#[test]
fn a_tls_sync_port_takes_nothing_else() {
    let mut t = Setup::new("");
    let ca = t.tls("sync", "127.0.0.1");
    let s = t.start();
    let a = s.sync_addr().unwrap();
    let key = t.key("web-1");
    // A valid key, but in plain text.
    assert_eq!(talk(a, &[hello(key, "web-1")]), None);
    assert_eq!(s.app().store.tenants[0].synced().count(), 0);
    let connect = |key: &str, ca: Option<PathBuf>| {
        TcpShipper::new(&format!("tls://{a}"), key).unwrap().with_ca(ca).hello("web-1", 1, 1)
    };
    // A node that does not trust the certificate.
    assert!(connect(key, None).is_err());
    assert_eq!(s.app().store.tenants[0].synced().count(), 0);
    // Keys count inside TLS too.
    let e = connect("tk_wrong", Some(ca.clone())).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied, "{e}");
    connect(key, Some(ca)).unwrap();
    s.stop().unwrap();
}

#[test]
fn a_client_that_trickles_bytes_without_a_key_is_cut_off() {
    let mut t = Setup::new("");
    for tls in [false, true] {
        if tls {
            t.tls("sync", "127.0.0.1");
        }
        let s = t.start();
        // The start of a long introduction, or of a long TLS record.
        let start: &[u8] = if tls { &[0x16, 3, 1, 0x10, 0] } else { &[0, 0x10, 0, 0] };
        let mut c = TcpStream::connect(s.sync_addr().unwrap()).unwrap();
        c.write_all(start).unwrap();
        c.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
        let began = Instant::now();
        loop {
            assert!(began.elapsed() < Duration::from_secs(15), "still connected, tls={tls}");
            let _ = c.write_all(&[1]);
            match c.read(&mut [0; 64]) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                _ => break,
            }
        }
        assert!(began.elapsed() > Duration::from_secs(8), "cut off early, tls={tls}");
        s.stop().unwrap();
    }
}

#[test]
fn many_clients_at_once_lose_nothing() {
    let t = Setup::new("");
    let s = Arc::new(t.start());
    let (clients, requests, lines) = (8, 25, 40);
    std::thread::scope(|sc| {
        for c in 0..clients {
            let (s, key) = (&s, t.key("a-write"));
            sc.spawn(move || {
                for r in 0..requests {
                    let body: String = (0..lines)
                        .map(|i| format!("{{\"message\":\"m\",\"id\":\"{c}-{r}-{i}\"}}\n"))
                        .collect();
                    assert_eq!(ingest(s, key, &body).status, 200);
                }
            });
        }
    });
    let l = query(&s, t.key("a-read"), "*").lines();
    let ids: std::collections::HashSet<_> = l.iter().filter_map(|r| r["fields"]["id"].as_str()).collect();
    assert_eq!(ids.len(), clients * requests * lines);
    Arc::into_inner(s).unwrap().stop().unwrap();
}

#[test]
fn a_client_that_stops_reading_does_not_block_others_or_shutdown() {
    let t = Setup::new("[limits]\nmax_queries = 1\nquery_timeout_secs = 1\n");
    let s = t.start();
    let big = format!("{{\"message\":\"{}\"}}\n", "x".repeat(10_000)).repeat(1_000);
    assert_eq!(ingest(&s, t.key("a-write"), &big).status, 200);
    let mut c = TcpStream::connect(s.http_addr()).unwrap();
    let head = format!(
        "POST /api/v1/query HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {}\r\nContent-Length: 1\r\n\r\n*",
        t.key("a-read")
    );
    c.write_all(head.as_bytes()).unwrap();
    let r = &mut [0; 100];
    c.read_exact(r).unwrap();
    let busy = query(&s, t.key("a-read"), "*");
    assert_eq!(busy.status, 429);
    assert!(busy.head.contains("retry-after"));
    // The stalled query gives its slot back at the deadline.
    eventually("a free slot", || query(&s, t.key("a-read"), "* | limit 1").status == 200);
    // Its answer ends with an error line, not an end line.
    let mut rest = Vec::new();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let _ = c.read_to_end(&mut rest);
    let tail = String::from_utf8_lossy(&rest[rest.len() - 100..]).into_owned();
    assert!(tail.contains("ran out of time") && !tail.contains("\"end\""), "{tail}");
    drop(c);
    s.stop().unwrap();
}

#[test]
fn https() {
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
    use tokio_rustls::rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
    let mut t = Setup::new("");
    let cert = t.tls("http", "localhost");
    let s = t.start();
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(cert).unwrap()).unwrap();
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connect = || {
        let c =
            ClientConnection::new(Arc::new(cfg.clone()), ServerName::try_from("localhost").unwrap()).unwrap();
        StreamOwned::new(c, TcpStream::connect(s.http_addr()).unwrap())
    };
    let body = "{\"message\":\"over tls\"}\n".repeat(20_000);
    let r = send(connect(), "POST", "/api/v1/ingest/json", t.key("a-write"), "", body.as_bytes());
    assert_eq!(r.json()["accepted"], 20_000);
    let r = send(connect(), "POST", "/api/v1/query", t.key("a-read"), "", b"tls");
    assert_eq!(r.lines().len(), 20_001);
    // Plain HTTP on the TLS port gets nothing.
    let mut c = TcpStream::connect(s.http_addr()).unwrap();
    c.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
    let mut out = Vec::new();
    let _ = c.read_to_end(&mut out);
    assert!(!String::from_utf8_lossy(&out).contains("200"));
    s.stop().unwrap();
}

const LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
const OTLP_JSON: &str = r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"shop"}}]},
    "scopeLogs":[{"logRecords":[{"severityNumber":17,"body":{"stringValue":"it broke"}}]}]}]}"#;

/// `it broke` from `shop`, as an OTLP protobuf message.
fn otlp_proto() -> Vec<u8> {
    let msg = |number: u8, parts: &[&[u8]]| {
        let b = parts.concat();
        [&[number << 3 | 2, b.len() as u8][..], &b].concat()
    };
    let resource = msg(1, &[&msg(1, &[&msg(1, &[b"service.name"]), &msg(2, &[&msg(1, &[b"shop"])])])]);
    let record = msg(2, &[&[2 << 3, 17], &msg(5, &[&msg(1, &[b"it broke"])])]);
    msg(1, &[&resource, &msg(2, &[&record])])
}

fn gzip(b: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    e.write_all(b).unwrap();
    e.finish().unwrap()
}

#[test]
fn opentelemetry_over_http() {
    let t = Setup::new("[limits]\nmax_line_bytes = 500\n");
    let s = t.start();
    let key = t.key("a-write");
    let post = |key: &str, headers: &str, body: &[u8]| http(&s, "POST", "/v1/logs", key, headers, body);
    let (pb, js) = ("Content-Type: application/x-protobuf\r\n", "Content-Type: application/json; x=y\r\n");

    let r = post(key, js, OTLP_JSON.as_bytes());
    assert_eq!((r.status, r.body.as_str()), (200, "{}"));
    let r = post(key, pb, &otlp_proto());
    assert_eq!((r.status, r.body.as_str()), (200, ""));
    assert!(r.head.contains("application/x-protobuf"));
    let r = post(key, &format!("{pb}Content-Encoding: gzip\r\n"), &gzip(&otlp_proto()));
    assert_eq!(r.status, 200);
    assert_eq!(count(&s, t.key("a-read"), "source=shop level=error \"it broke\""), 3);

    // Part of a request refused is still a success, with a note.
    let long = OTLP_JSON.replace("it broke", &"x".repeat(600));
    let r = post(key, js, long.as_bytes());
    assert_eq!(r.status, 200);
    assert_eq!(r.json()["partialSuccess"]["rejectedLogRecords"], "1");

    // Errors come as a Status message in the request's format.
    let r = post(key, js, b"{");
    assert_eq!((r.status, &r.json()["code"]), (400, &json!(3)));
    let r = post("tk_wrong", pb, b"");
    assert_eq!((r.status, r.body.as_bytes()[..2].to_vec()), (401, vec![8, 16]));
    assert!(r.head.contains("www-authenticate"));
    assert_eq!(post(t.key("a-read"), js, b"{}").status, 403);
    assert_eq!(post(key, "", b"{}").status, 415);
    assert_eq!(http(&s, "GET", "/v1/logs", key, "", b"").status, 405);
    let r = http(&s, "POST", "/v1/traces", key, pb, b"");
    assert_eq!(r.status, 404);
    assert!(r.body.contains("only OpenTelemetry logs"));
    s.stop().unwrap();
}

/// Calls made one after another on one HTTP/2 connection. Returns each
/// answer's gRPC status, message and body.
fn grpc(s: &Server, calls: &[(&str, &str, &str, Vec<u8>)]) -> Vec<(String, String, Vec<u8>)> {
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper_util::rt::TokioIo;
    let addr = s.http_addr();
    kinetio::block_on(async move {
        let c = kinetio::net::TcpStream::connect(addr).await.unwrap();
        let io = TokioIo::new(kinetio::io::PollStream::new(c));
        let (mut send, conn) =
            hyper::client::conn::http2::handshake(kinetio::compat::HyperExecutor, io).await.unwrap();
        drop(kinetio::spawn(async move {
            let _ = conn.await;
        }));
        let mut out = Vec::new();
        for (path, key, encoding, body) in calls {
            let req = hyper::Request::post(format!("http://{addr}{path}"))
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .header("grpc-encoding", *encoding)
                .header("authorization", format!("Bearer {key}"))
                .body(Full::new(Bytes::from(body.clone())))
                .unwrap();
            let r = send.send_request(req).await.unwrap();
            assert_eq!(r.status(), 200);
            assert_eq!(r.headers()["content-type"], "application/grpc");
            let (head, body) = r.into_parts();
            // An error is headers alone; a success ends with trailers.
            let failed = head.headers.contains_key("grpc-status");
            assert_eq!(hyper::body::Body::is_end_stream(&body), failed);
            let body = body.collect().await.unwrap();
            let h = body.trailers().cloned().unwrap_or(head.headers);
            let get = |k| h.get(k).map_or("", |v| v.to_str().unwrap()).to_owned();
            out.push((get("grpc-status"), get("grpc-message"), body.to_bytes().to_vec()));
        }
        out
    })
}

fn frame(compressed: u8, message: &[u8]) -> Vec<u8> {
    [&[compressed][..], &(message.len() as u32).to_be_bytes(), message].concat()
}

#[test]
fn opentelemetry_over_grpc() {
    let t = Setup::new("[limits]\nmax_body_bytes = 5000\nmax_decompressed_bytes = 20000\n");
    let s = t.start();
    let key = t.key("a-write");
    let traces = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";
    let got = grpc(
        &s,
        &[
            (LOGS, key, "identity", frame(0, &otlp_proto())),
            (LOGS, key, "gzip", frame(1, &gzip(&otlp_proto()))),
            (LOGS, key, "gzip", frame(0, &otlp_proto())),
            (LOGS, key, "identity", frame(0, b"")),
            (LOGS, "tk_wrong", "identity", frame(0, &otlp_proto())),
            (LOGS, t.key("a-read"), "identity", frame(0, &otlp_proto())),
            (LOGS, key, "snappy", frame(1, b"x")),
            (LOGS, key, "identity", frame(0, b"\x0b")),
            (LOGS, key, "identity", b"\0\0".to_vec()),
            (LOGS, key, "identity", [frame(0, b""), frame(0, b"")].concat()),
            (LOGS, key, "gzip", frame(1, &gzip(&vec![0; 30_000]))),
            (LOGS, key, "identity", frame(0, &vec![0; 5_001])),
            (traces, key, "identity", frame(0, b"")),
        ],
    );
    let codes: Vec<_> = got.iter().map(|(code, ..)| code.as_str()).collect();
    assert_eq!(codes, ["0", "0", "0", "0", "16", "7", "12", "3", "3", "3", "8", "8", "12"]);
    assert_eq!(got[0].2, frame(0, b""));
    assert!(got[4].1.contains("valid key"));
    assert_eq!(count(&s, t.key("a-read"), "source=shop level=error \"it broke\""), 3);
    s.stop().unwrap();
}

#[test]
fn an_overloaded_server_asks_opentelemetry_clients_to_retry() {
    let t = Setup::new("[limits]\nmax_body_bytes = 1000\nmax_inflight_bytes = 1000\n");
    let s = t.start();
    let key = t.key("a-write");
    // Another client holds most of the memory for request bodies.
    let mut c = TcpStream::connect(s.http_addr()).unwrap();
    let head = format!(
        "POST /v1/logs HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {key}\r\n\
         Content-Type: application/json\r\nContent-Length: 1000\r\n\r\n"
    );
    c.write_all(head.as_bytes()).unwrap();
    c.write_all(&[b' '; 990]).unwrap();
    eventually("the bytes to arrive", || {
        http(&s, "GET", "/metrics", t.key("metrics"), "", b"").body.contains("inflight_bytes 990\n")
    });
    let r = http(&s, "POST", "/v1/logs", key, "Content-Type: application/json\r\n", OTLP_JSON.as_bytes());
    assert_eq!(r.status, 429);
    assert!(r.head.contains("retry-after"));
    // 14 is UNAVAILABLE, which clients send again.
    assert_eq!(grpc(&s, &[(LOGS, key, "identity", frame(0, &otlp_proto()))])[0].0, "14");
    drop(c);
    eventually("free memory", || grpc(&s, &[(LOGS, key, "identity", frame(0, &otlp_proto()))])[0].0 == "0");
    s.stop().unwrap();
}
