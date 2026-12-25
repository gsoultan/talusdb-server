# talusdb-server

`talusd`, the network server for [TalusDB](https://github.com/gsoultan/talusdb).
One program collects logs from many machines into one place and answers
queries over HTTP:

- **TalusDB nodes and hubs** stream their data in over the sync protocol. No
  application code changes, and a node resumes where it stopped after an
  outage.
- **Log shippers and scripts** send JSON lines over HTTP.
- **People and tools** ask questions in the TalusDB
  [query language](https://github.com/gsoultan/talusdb#typed-queries).

Data is searchable as soon as the server confirms it. Each tenant is a
separate database, and every API key belongs to one tenant.

Status: first version, one machine. See [Not built yet](#not-built-yet).

## Run it

Needs Rust 1.89 or later and a C compiler.

```sh
cargo build --release
./target/release/talusd key          # prints a new key and its hash; make one per client
cp talusd.example.toml talusd.toml   # set data_dir, tenants and key hashes
./target/release/talusd check --config talusd.toml
./target/release/talusd serve --config talusd.toml
```

[talusd.example.toml](talusd.example.toml) explains the main settings; all of
them are in [src/config.rs](src/config.rs). SIGTERM or Ctrl-C stops the server
cleanly. After a crash it replays its log at the next start.

## Send logs

```sh
curl https://logs.example.com:8443/api/v1/ingest/json \
  -H "Authorization: Bearer $KEY" --data-binary @- <<'EOF'
{"time":"2026-12-21T10:00:00Z","source":"api-1","level":"error","message":"upstream timeout","status":503}
{"source":"api-1","level":"info","message":"started","http":{"port":8080}}
EOF
```

```json
{"accepted":2,"rejected":0}
```

One JSON object per line. Four values become the row's own columns; the rest
are fields you can filter on, with nested objects as dotted names
(`http.port`).

| Column | Taken from the first of | If missing |
|---|---|---|
| time | `time`, `timestamp`, `@timestamp`, `ts`, `date`: RFC 3339, or seconds, ms, µs or ns since 1970 | the time of arrival |
| message | `message`, `msg`, `log`, `body` | empty |
| level | `level`, `severity`: a name such as `warn`, or 0 to 255 | 0 |
| source | `source` | the `source` parameter, or empty |

Change these with URL parameters: `time_field`, `message_field`,
`level_field`, `source_field` and `source`, for example
`?source_field=kubernetes.pod_name`.

- Bodies may be compressed (`Content-Encoding: gzip` or `zstd`).
- A bad line is skipped and reported by line number; the others are stored.
- A `200` means the rows are synced to disk. With
  `X-Talus-Durability: written` they survive a crash of the server but not a
  power cut.
- `429`, `503` and `507` (disk full) mean: send it again later. If a request
  fails part way, or its answer is lost, sending it again stores the rows that
  were already accepted twice.

Any shipper that posts JSON lines works. For Vector:

```toml
[sinks.talus]
type = "http"
inputs = ["my_logs"]
uri = "https://logs.example.com:8443/api/v1/ingest/json"
framing.method = "newline_delimited"
encoding.codec = "json"
compression = "gzip"
auth.strategy = "bearer"
auth.token = "${TALUS_KEY}"
```

## Query

```sh
curl https://logs.example.com:8443/api/v1/query -H "Authorization: Bearer $KEY" \
  --data-binary 'range=1h level>=warn "timeout" | sort -ts | limit 100'
```

The answer is one JSON object per line: rows, or buckets for `count` and
`histogram`. The last line tells whether the answer is whole:

```json
{"time":"2026-12-21T10:00:00Z","severity":5,"level":"error","source":"api-1","message":"upstream timeout","fields":{"status":503}}
{"end":{"rows":1,"truncated":false,"elapsed_ms":1.2}}
```

`truncated` means there was more than `limits.max_rows`. An answer that ends
with `{"error": …}`, or with neither line, is incomplete.

## Sync TalusDB nodes

Turn on `[sync]` and give each node its own key with the scope `sync` and its
`node` name. On the node (`talus-hub` comes with TalusDB):

```sh
TALUS_HUB_TOKEN=tk_... talus-hub enable /var/lib/myapp/logs --hub tls://logs.example.com:7070 --node web-7
```

Rows get a `node` field with that name. For a site hub that passes on other
nodes' rows, set `relay = true` on its key; the server then keeps the names
the hub added. `GET /api/v1/nodes` lists who has synced and how often each
lost data before sending it.

Sync is encrypted with TLS 1.3 once `[sync]` has `tls_cert` and `tls_key`,
which may be the same files as for `[http]`. A node checks the certificate
before it sends its key. If the certificate is your own rather than from a
public authority, add `--ca cert.pem` on the node;
[TalusDB's sync guide](https://github.com/gsoultan/talusdb/blob/main/docs/SYNC.md#encryption)
shows how to make one. Without TLS the server listens only on its own machine,
unless you set `allow_plaintext = true` for a tunnel such as WireGuard.

**If your nodes sync over `tcp://` today:** add the certificate and restart
the server, then run `talus-hub enable` with the `tls://` address on each node
and restart its application. Nodes built with TalusDB 0.1.0 need the newer
version first. They keep their data while they cannot connect (1 GiB unless
changed). Make new sync keys too, because the old ones crossed the network in
plain text.

If you change a key's `relay` setting, or move a node to another tenant, the
server treats the node as new and it sends again what is still in its log.

## Other paths

| Path | Scope | |
|---|---|---|
| `GET /healthz` | none | `ok` while the server runs |
| `GET /metrics` | `metrics` | Prometheus metrics, all tenants |
| `GET /api/v1/nodes` | `read` | synced nodes and hubs |

## How it is built

- Network I/O runs on [kinetio](https://github.com/gsoultan/kinetio), one
  thread per core, with hyper for HTTP/1.1 and rustls for TLS.
- Engine work runs on blocking threads, so a heavy query does not stall the
  network. Sync uses the `talus-hub` library, one thread per connected node.
- Load is bounded everywhere: connections, bytes in flight, writes, queries,
  rows and time. What does not fit is refused with `429`.
- No `unsafe` code, and the engine's no-panic lints.

## Not built yet

- OpenTelemetry (OTLP), Loki and Elasticsearch intake; the Loki read API for
  Grafana; live tail.
- Changing keys or tenants without a restart.
- Stopping the engine early: a query that finds nothing keeps its slot after
  its time limit until the engine finishes the scan.
- Standby servers. This is a single point of failure for now.

## Test

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```
