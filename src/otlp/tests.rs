use super::*;
use proto::{put_bytes, put_varint};

const BOUNDS: Bounds = Bounds { line: 10_000, body: 1 << 20 };

/// Decodes `body` and returns the stored rows as text.
fn run(body: &[u8], format: Format, bounds: Bounds) -> (Report, Vec<String>, Result<(), Failure>) {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("talorad-otlp-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = talora::Talora::open(&dir).unwrap();
    let (r, res) = logs(body, format, 7, bounds, |b| db.write(b));
    let mut rows = Vec::new();
    db.scan(&talora::Query::all(), &mut db.scanner(), |row| {
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        let mut f: Vec<String> = row
            .fields
            .iter()
            .map(|(k, v)| match v {
                talora::Value::Str(s) => format!("{}={:?}", text(k), text(s)),
                v => format!("{}={v:?}", text(k)),
            })
            .collect();
        f.sort();
        rows.push(format!(
            "{} {} {} {} | {}",
            row.ts,
            text(row.source),
            row.severity,
            text(row.body),
            f.join(" ")
        ));
        true
    })
    .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    (r, rows, res)
}

/// A message field holding what `f` writes.
fn msg(number: u64, f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let (mut inner, mut out) = (Vec::new(), Vec::new());
    f(&mut inner);
    put_bytes(&mut out, number, &inner);
    out
}

fn string(number: u64, s: &str) -> Vec<u8> {
    msg(number, |o| put_bytes(o, 1, s.as_bytes()))
}

fn attr(number: u64, key: &str, value: &str) -> Vec<u8> {
    msg(number, |o| {
        put_bytes(o, 1, key.as_bytes());
        o.extend(string(2, value));
    })
}

/// A request of one resource, one scope and `records`, the resource last.
fn request(resource: &[u8], records: &[Vec<u8>]) -> Vec<u8> {
    msg(1, |o| {
        o.extend(msg(2, |o| {
            for r in records {
                put_bytes(o, 2, r);
            }
        }));
        put_bytes(o, 1, resource);
    })
}

#[test]
fn reads_what_the_python_sdk_sends() {
    // Recorded from opentelemetry-sdk 1.46.2.
    let (r, rows, res) = run(include_bytes!("python-sdk.bin"), Format::Proto, BOUNDS);
    res.unwrap();
    assert_eq!((r.accepted, r.rejected), (1, 0));
    assert!(rows[0].starts_with("1766000000000000001 shop 4 slow request http | "), "{}", rows[0]);
    for f in [
        "event.name=\"req.slow\"",
        "host.name=\"h1\"",
        "http.n=Int(-7)",
        "http.path=\"/a\"",
        "ms=Float(1.5)",
        "ok=Bool(false)",
        "otel.scope.name=\"app.log\"",
        "otel.scope.team=\"pay\"",
        "otel.scope.version=\"1.2\"",
        "raw=\"AP8B\"",
        "severity_text=\"WARNING\"",
        "status=Int(503)",
        "tags=\"[\\\"a\\\",\\\"b\\\"]\"",
        "telemetry.sdk.language=\"python\"",
    ] {
        assert!(rows[0].contains(f), "{f} in {}", rows[0]);
    }
    assert!(!rows[0].contains("service.name"));
}

#[test]
fn reads_the_json_form() {
    // `scopeLogs` before `resource`, numbers both bare and as strings,
    // unknown names and nulls.
    let body = br#"{"later":[1],"resourceLogs":[{"scopeLogs":[{"scope":{"name":"lib"},"logRecords":[
        {"timeUnixNano":"5","severityNumber":17,"severityText":"Error","body":{"stringValue":"a\nb"},
         "traceId":"5B8EFFF798038103D269B633813FC60C","spanId":"EEE19B7EC3C1B174","flags":1,"new":{},
         "attributes":[{"key":"n","value":{"intValue":"9007199254740993"}},{"key":"m","value":{"intValue":2}},
          {"key":"d","value":{"doubleValue":3}},{"key":"b","value":{"boolValue":true}},{"key":"x","value":null},
          {"key":"region","value":{"stringValue":"own"}},
          {"key":"o","value":{"kvlistValue":{"values":[{"key":"p","value":{"stringValue":"q"}}]}}},
          {"key":"l","value":{"arrayValue":{"values":[{"intValue":1},{}]}}},{"key":"y","value":{"bytesValue":"AP8B"}}]},
        {"observedTimeUnixNano":6,"severityText":"notice","body":null,"traceId":"00000000000000000000000000000000","spanId":"zz"},
        {"body":{"intValue":3},"droppedAttributesCount":2}]}],
      "resource":{"attributes":[{"key":"host.name","value":{"stringValue":"h1"}},
        {"key":"region","value":{"stringValue":"shared"}}]}}]}"#;
    let (r, mut rows, res) = run(body, Format::Json, BOUNDS);
    res.unwrap();
    assert_eq!((r.accepted, r.rejected), (3, 0), "{r:?}");
    rows.sort();
    assert_eq!(
        rows,
        [
            r#"5 h1 5 a
b | b=Bool(true) d=Float(3.0) host.name="h1" l="[1,null]" m=Int(2) n=Int(9007199254740993) o.p="q" otel.scope.name="lib" region="own" span_id="eee19b7ec3c1b174" trace_flags=Int(1) trace_id="5b8efff798038103d269b633813fc60c" y="AP8B""#,
            r#"6 h1 3  | host.name="h1" otel.scope.name="lib" region="shared" severity_text="notice""#,
            r#"7 h1 0 3 | host.name="h1" otel.dropped_attributes_count=Int(2) otel.scope.name="lib" region="shared""#,
        ]
    );
}

#[test]
fn records_that_do_not_fit_are_refused_alone() {
    let good = string(5, "good");
    let records =
        [good.clone(), attr(6, &"k".repeat(256), "v"), string(5, &"x".repeat(10_001)), vec![0x0f], good];
    let (r, rows, res) = run(&request(&attr(1, "service.name", "s"), &records), Format::Proto, BOUNDS);
    res.unwrap();
    assert_eq!((r.accepted, r.rejected), (2, 3));
    assert_eq!(rows, ["7 s 0 good | ", "7 s 0 good | "]);
    // The client is told how many and why.
    let answer = String::from_utf8(r.response(Format::Json)).unwrap();
    assert!(answer.starts_with(r#"{"partialSuccess":{"#) && answer.contains(r#""rejectedLogRecords":"3""#));
    assert!(answer.contains("name is longer"), "{answer}");
    let answer = r.response(Format::Proto);
    assert_eq!(answer[2..4], [8, 3]);
    assert_eq!(Report::default().response(Format::Proto), b"");

    let json = br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"ok"}},
        {"severityNumber":"INFO"},{"timeUnixNano":-1},7]}]}]}"#;
    let (r, rows, res) = run(json, Format::Json, BOUNDS);
    res.unwrap();
    assert_eq!((r.accepted, r.rejected, rows.len()), (1, 3, 1));

    // Without a usable resource none of its records can be stored.
    let big = attr(1, "a", &"x".repeat(10_001));
    let (r, _, res) = run(&request(&big, &records), Format::Proto, BOUNDS);
    res.unwrap();
    assert_eq!((r.accepted, r.rejected), (0, 5));
}

#[test]
fn a_small_request_cannot_make_huge_rows() {
    // Each empty record would store a copy of the large resource.
    let resource = attr(1, "a", &"x".repeat(9_000));
    let (r, rows, res) = run(&request(&resource, &vec![vec![]; 1_000]), Format::Proto, BOUNDS);
    assert!(matches!(res, Err(Failure::TooLarge)));
    assert_eq!(r.accepted, rows.len() as u64);
    assert!((100..=120).contains(&rows.len()), "{}", rows.len());

    let mut deep = string(5, "x");
    for _ in 0..1_000 {
        deep = msg(5, |o| o.extend(msg(5, |o| put_bytes(o, 1, &deep[2..]))));
    }
    let (r, _, res) = run(&request(&[], &[deep]), Format::Proto, BOUNDS);
    res.unwrap();
    assert_eq!(r.rejected, 1);
}

#[test]
fn broken_input_is_an_error_not_a_panic() {
    let whole = include_bytes!("python-sdk.bin");
    let write = |_: &WriteBatch| Ok(());
    for cut in 1..whole.len() {
        let (_, res) = logs(&whole[..cut], Format::Proto, 7, BOUNDS, write);
        assert!(matches!(res, Err(Failure::Body(_))), "cut {cut}");
    }
    // Every changed byte is read without a panic.
    for i in 0..whole.len() {
        for bit in 0..8 {
            let mut b = whole.to_vec();
            b[i] ^= 1 << bit;
            let _ = logs(&b, Format::Proto, 7, BOUNDS, write);
        }
    }
    for bad in ["", "[{}]", "{", r#"{"resourceLogs":3}"#, r#"{"resourceLogs":[{"scopeLogs":[4]}]}"#] {
        let (_, res) = logs(bad.as_bytes(), Format::Json, 7, BOUNDS, write);
        assert!(matches!(res, Err(Failure::Body(_))), "{bad}");
    }
    assert!(logs(b"", Format::Proto, 7, BOUNDS, write).1.is_ok());
    assert!(logs(b"{}", Format::Json, 7, BOUNDS, write).1.is_ok());
}

#[test]
fn severities_and_base64() {
    for (number, level) in
        [(0, 0), (1, 1), (4, 1), (5, 2), (9, 3), (12, 3), (13, 4), (17, 5), (24, 6), (25, 0)]
    {
        let mut r = Vec::new();
        put_varint(&mut r, 2, number);
        let (_, rows, _) = run(&request(&[], &[r]), Format::Proto, BOUNDS);
        assert_eq!(rows, [format!("7  {level}  | ")], "{number}");
    }
    for (raw, text) in [("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v"), ("foobar", "Zm9vYmFy")] {
        assert_eq!(base64(raw.as_bytes()), text);
    }
}
