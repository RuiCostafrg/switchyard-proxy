# Switchyard Proxy

An environment-configured Rust HTTP migration proxy for two interchangeable web APIs.

## Delivery plan

1. Routing policy, configuration validation and CI gates.
2. HTTP forwarding and bounded shadow traffic with live dummy services.
3. Migration metrics, structured logging and opt-in external test fixtures.
4. Container, Kubernetes deployment, rollout and reset tests.

Each pull request includes reproducible evidence. Treat this as experimental until tested against your API.

## Routing

Set DEFAULT_POLICY to a JSON object and ROUTES to a JSON array. First match wins, using the raw path without query. Prefix rules match whole segments. Each matching policy replaces the default in full. A missing field means zero or false. Restart or roll pods to apply changes.

```sh
export DEFAULT_POLICY='{"b_percent":10,"shadow":true}'
export ROUTES='[{"path":"/orders","method":"POST","policy":{}},{"path":"/orders","prefix":true,"policy":{"b_percent":100}},{"path":"/catalog","policy":{"capture":true}}]'
```

Zero serves A, 100 serves B, intermediate values sample each request independently. The service picked this way is the primary, and its response is always the one sent to the client. Shadow means copy to the other service. The copy never changes or replaces the client response, whether it matches or not. GET, HEAD and OPTIONS qualify by default. Never mirror to a production writer without isolating its side effects.

## Run

```sh
cargo build --locked
SERVICE_A=http://localhost:5000 SERVICE_B=http://localhost:6000 target/debug/switchyard-proxy
# In another terminal, launch independent dummy servers and proxy processes
python3 tests/e2e.py
python3 tests/replay.py
```

SERVICE_A and SERVICE_B must be HTTP(S) origins without credentials or paths. LISTEN defaults to 0.0.0.0:8080. Place this reverse proxy behind a trusted TLS ingress. Only expose it to intended clients. The proxy forwards credentials to either configured service, including mirrors. Isolate shadow destinations, disable downstream side effects and use test credentials. SHADOW_WRITES=true permits all methods on shadow-enabled routes. A copied request carries X-Switchyard-Shadow: 1.

| Setting | Default | Meaning |
| --- | ---: | --- |
| DOWNSTREAM_TCP_NODELAY | false | Set to true to request TCP_NODELAY on accepted client connections. This can reduce delayed ACK stalls for small streamed responses. It can also increase packet counts and slow large transfers. Benchmark with your traffic before enabling it. |
| UPSTREAM_MAX_IDLE_PER_HOST | unset | Optional non-negative cap on idle connections kept per upstream host for reuse. Unset keeps the client default. 0 disables idle upstream reuse. It does not limit active requests. |
| TIMEOUT_MS | 10000 | Upstream deadline including response transfer |
| SHADOW_TIMEOUT_MS | unset | Optional positive deadline in milliseconds for mirrors only, covering connection, headers and response body. Defaults to TIMEOUT_MS. |
| UPLOAD_TIMEOUT_MS | unset | Optional positive deadline in milliseconds for reading the entire request body after headers. Progress does not reset it. Expiry returns 408 and frees the request slot without forwarding. Allow enough time for legitimate slow clients to upload the largest accepted body. |
| RELEASE_UPLOAD_BUFFERS | false | Set to `true` to release buffered uploads after transmission while waiting for upstream headers. Applies to primary and shadow requests only when recording does not need the request body. Uploads are still buffered before forwarding. This disables replay for those bodies and can increase peak memory or latency. Measure with your workload before enabling. |
| MAX_BODY_BYTES | 1048576 | Buffered request limit, excess returns 413 |
| MAX_REQUESTS | 64 | Concurrent handlers through upstream headers, excess returns 503 |
| MAX_SHADOWS | 16 | In-flight mirrors per replica, excess dropped |
| MAX_COMPARISONS | 16 | In-flight response comparisons per replica, excess skipped |
| HEALTH_LISTEN | unset | Optional address for the health endpoints, for example `0.0.0.0:8081`. Unset serves none. |

A shorter shadow deadline frees a MAX_SHADOWS slot by abandoning a slow mirror. It can reduce completed mirrors and connection reuse. Timeout does not guarantee cancellation upstream or undo writes. Observations still report status at headers (504 on timeout before headers). A timeout while draining the body does not change that status.

Responses stream to clients. No automatic failover or redirect following. A failed upstream returns 502, a timeout before headers returns 504. After headers a failed stream terminates. Use an ingress with client timeouts and connection limits. WebSockets, CONNECT, trailers, streaming uploads and URLs requiring normalization are unsupported. Rules use the encoded path and are not an authorization boundary.

`UPSTREAM_MAX_IDLE_PER_HOST` applies only to proxy-to-service clients, not telemetry exporters. It caps connections kept idle for reuse after responses finish; active concurrency is still governed by `MAX_REQUESTS`, so a burst can open more upstream connections while in flight and closes excess connections once they become idle. Later bursts above the cap must open new connections. Lower idle socket retention trades against connection setup on subsequent bursts. Measure against your upstream and traffic before enabling it; this setting targets socket retention, not request latency or process memory.

## Compare responses

Add `compare` to a policy that has `shadow` enabled to check each mirrored response against the primary. `{}` turns it on with no ignored paths.

```sh
export ROUTES='[{"path":"/catalog","policy":{"shadow":true,"compare":{"ignore":["/updated_at","/items/*/etag"]}}}]'
export MISMATCH_FIELDS='{"request_id":"trace","path":"url","primary_status":"a","shadow_status":"b","paths":"changed"}'
```

Status and body are compared, headers are not. If both bodies parse as JSON they are compared by value: key order, whitespace and `1` versus `1.0` do not matter, but array order does. Other bodies must be identical bytes. `ignore` takes JSON Pointers and skips everything below each one. `*` matches one object key or array index. An empty string ignores the whole body, so only the status is compared. Gzip is decoded first. Integers beyond 64 bits are compared as floating point, so very close values can look equal.

Each mismatch writes one JSON event to stdout and, when FLUENT_BIT_URL is set, sends it there. The `access` filter does not apply to it:

```json
{"event":"response_mismatch","hop":"edge","request_id":"6f1c...","route":"/catalog","method":"GET","path":"/catalog","primary":"A","shadow":"B","primary_status":200,"shadow_status":200,"body_match":false,"paths":["/price"],"paths_truncated":false}
```

`paths` lists up to 20 differences. An empty string means the whole body. `body_match` is null when the statuses differ but the bodies could not be compared. MISMATCH_FIELDS selects and renames fields like LOG_FIELDS. The query string and body values are left out, but `path` and JSON key names can still be sensitive. To send the bodies as received, name `primary_base64` and `shadow_base64` in MISMATCH_FIELDS. They can contain personal data and make events large, and they are null for a body over MAX_BODY_BYTES.

With OTEL_EXPORTER_OTLP_ENDPOINT set, the delta counter `switchyard.comparisons` adds one point per comparison with the labels `hop`, `route`, `primary`, `result` and `reason`:

| result | reason |
| --- | --- |
| match | none |
| mismatch | body, status, status_and_body |
| skipped | body_too_large, unsupported_encoding, invalid_encoding, primary_failed, primary_incomplete, shadow_failed, shadow_capacity, comparison_capacity |

Watch the skipped count: those exchanges were not checked. Brotli and zstd bodies that are not byte-identical are skipped.

The client never waits for the shadow or the comparison. Each comparison buffers up to MAX_BODY_BYTES per side until both responses finish, plus decoding and parsing memory. Budget for MAX_COMPARISONS of them. A slow client holds its comparison slot until its download ends. Comparisons still running at shutdown can be lost. Data that changes between the two calls shows up as a mismatch.

## Observability and replay

JSON access events go to stdout synchronously by default. A slow reader can delay responses.

By default, exporter diagnostics also write synchronously to stderr. Set `ASYNC_STDOUT=true` to isolate both access logs and exporter diagnostics from slow readers. Each stream has its own writer thread and FIFO queue of 256 waiting lines. A full queue silently drops new lines for that stream. A write error disables that writer until restart. This can hide exporter failures. After HTTP shutdown and any configured export drain, both writers share one second to drain, then remaining lines may be lost. These drops do not suppress Fluent Bit delivery.

Set FLUENT_BIT_URL to a Fluent Bit HTTP input URL (including its tag path). Set OTEL_EXPORTER_OTLP_ENDPOINT to an OTLP/HTTP base URL such as http://otel-collector:4318. The proxy posts JSON delta histogram points to /v1/metrics. Use the count and sum of switchyard.upstream.duration for throughput and average time to upstream headers in milliseconds. Dimensions are configured route, upstream, status and shadow. This first version emits one observation per call without aggregation or tracing. Compare A and B over a time window. Rejected client requests and stream errors after headers are outside these measurements.

For fixture recording, configure CAPTURE_URL to a trusted external HTTP JSON receiver AND set capture to true in selected policies. This is application-level reverse proxy recording after ingress TLS termination. No certificate interception is required. Only completed primary exchanges within MAX_BODY_BYTES per body are eligible. No local spool or persistent volume. Store records off-cluster via the receiver, with encryption, retention limits and restricted access.

**Sensitive data**. The fixture contains the raw path and query, method, request and response media types, status, upstream and both bodies as Base64. Base64 provides no secrecy. Cookies and authorization headers are never recorded. No other header is either, apart from the content type and encoding, unless you name it in CAPTURE_HEADERS, for example `CAPTURE_HEADERS='["accept-language","location"]'`. Tokens or personal information inside URLs or bodies remain intact. Enable only on approved routes with sanitized data. Use HTTPS and restrict egress. Never replay unsafe methods into live systems. Replay against an isolated service with fresh credentials, comparing the recorded status and decoded response. `switchyard-replay` does this, see [Record and replay](#record-and-replay).

MAX_CAPTURES (16) limits concurrent recording streams. MAX_EXPORTS (32) limits concurrent HTTP deliveries with a three-second timeout. Delivery is best effort. Saturation, shutdown, disconnection, oversized responses or receiver errors can lose records. Capacity-plan memory for buffered requests, shadow copies, recordings and encoded exports. Monitor receiver health and stderr.

After successful collector headers, the exporter releases delivery slots and may read a small acknowledgement to reuse the connection. It skips known bodies over 4096 bytes and close-delimited replies. For HTTP/1.1 chunked replies, it stops requesting data once received chunks total at least 4096 bytes. A single chunk can cross that threshold. Reading takes up to 50 ms, counts against the connection limit and yields to new deliveries. Large or slow replies can cost extra reads without enabling reuse.

Set `EXPORT_DRAIN_MS` to a positive integer (for example, `500`) to give HTTP exports already admitted at the end of graceful HTTP shutdown a shared deadline in milliseconds. By default there is no extra wait. The proxy waits for capture, Fluent Bit and OTLP delivery through response headers or failure, returning early when all export slots are free. It does not join detached shadows, retry failures or guarantee delivery. Late shadow exports can be dropped. With this option, MAX_EXPORTS must fit in a 32-bit unsigned integer.

Allow for this extra time in your termination grace period, plus the separate one-second async writer budget if enabled. The deadline bounds the export wait only. It cannot interrupt synchronous logging or encoding already running on a blocking thread.

Set `MAX_OTLP_EXPORTS` to a positive integer to cap concurrent OTLP metric deliveries below `MAX_EXPORTS`. It is unset by default, leaving metrics eligible for any global slot. Logs and captures ignore this sublimit, and each metric delivery still needs a global slot. Both admissions are nonblocking and happen before constructing the metric payload; refusal emits the existing `export capacity exhausted` diagnostic. Permits are released on delivery failure, timeout or task cancellation. With a slow OTLP collector this can reserve slots for captures and logs by rejecting some metrics early. Measure your collector latency and delivery mix first; it does not increase total export concurrency or make requests faster.

With `ASYNC_STDOUT=true`, batch diagnostics for both sinks are best effort. A full or disconnected stderr queue can hide capacity drops and delivery failures.

Set `OTLP_BATCH_POINTS` to a positive integer to opt in to OTLP/HTTP batching. It caps points per POST and the bounded waiting queue; unset keeps the default one POST per observation unchanged. `OTLP_BATCH_MS` sets an optional positive flush delay in milliseconds from the first queued point (default 50). Points are sent in full batches, idle partial batches after that delay, and partial batches buffered at graceful shutdown when `EXPORT_DRAIN_MS` is configured. Queued points retain their enqueue time, so a partial batch already past its deadline flushes immediately when a delivery permit recovers. Admission is nonblocking and happens before constructing the point; a full queue drops the newest observation and reports `export capacity exhausted`. At most one batch sits in the worker in addition to the bounded queue, and each admitted batch still needs the global and optional OTLP slots, so memory and concurrency stay bounded by the configured limits. The batch worker waits for the OTLP sublimit before a global slot, so a waiting batch does not hold a global slot while the OTLP limit is full. Within a batch, observations with identical attributes (`hop`, `route`, `upstream`, `shadow`, `status`) are aggregated into one histogram point preserving total count, sum and bucket counts; distinct labels get separate points. Each batch uses one delta window per worker from the previous batch end to the current flush time, keeping windows monotonic, contiguous and nonoverlapping so receivers do not deduplicate the batches. Failed batches report one `export failed` diagnostic, are not retried, and release their permits. A continuous stream cannot starve the flush timer because the deadline is fixed from the first queued point. Batching trades a small delivery delay for fewer POSTs and bytes; measure against your collector and traffic before enabling it.

Set `MAX_LOG_EXPORTS` to a positive integer to cap concurrent HTTP access logs sent to `FLUENT_BIT_URL`. By default logs can use any free `MAX_EXPORTS` slot. With the default single-object delivery, when the log limit is full, the proxy immediately drops the HTTP copy and reports `export capacity exhausted`. Stdout (including `ASYNC_STDOUT`), captures and OTLP metrics ignore the log limit. The sink limits are independent and every HTTP export still needs a global slot. For example, with `MAX_EXPORTS=4` and `MAX_LOG_EXPORTS=2`, stalled logs can occupy at most two slots, leaving the others available for captures and metrics at the cost of fewer HTTP logs.

Set `LOG_BATCH_RECORDS` to a positive integer only if your HTTP receiver accepts a JSON array of objects and ingests each element as a separate log. Check its request size limit too. By default each POST contains one object. With batching enabled even a single record travels in an array. Sampling, `LOG_FIELDS` and stdout keep their existing behavior. Repeated records remain separate.

For example, `LOG_BATCH_RECORDS=64` sends up to 64 records per POST. The worker flushes a full batch or a partial batch after `LOG_BATCH_MS` milliseconds from the oldest queued record (positive, default 50). Waiting for `MAX_LOG_EXPORTS` and then `MAX_EXPORTS` can delay delivery further. The worker holds at most one batch plus a queue of up to `LOG_BATCH_RECORDS` waiting records, in addition to in-flight POSTs. A full queue drops the newest HTTP copy and reports `export capacity exhausted`. A failed POST loses the whole batch and reports `export failed` once without retry. Set `EXPORT_DRAIN_MS` to flush partial log and metric batches concurrently within the shared shutdown deadline.

Set `MAX_CAPTURE_EXPORTS` to a positive integer below `MAX_EXPORTS` to limit concurrent fixture uploads to `CAPTURE_URL`. By default they can use any global slot. For example, with four global slots and a capture limit of two, stalled uploads leave two slots available for logs and metrics. The proxy drops excess fixtures before encoding and reports `export capacity exhausted`. This limit covers encoding and HTTP delivery. `MAX_CAPTURES` separately limits recording streams while responses are being read.

Set `OFFLOAD_LARGE_CAPTURES=true` to move Base64 encoding and JSON serialization to Tokio’s blocking pool when selected request and response bodies total at least 2 MiB. The default is false. This can reduce delays for other requests while a large capture finishes, but delivery can take longer. Each job holds a MAX_EXPORTS slot from admission through delivery. Preparation time is outside the three-second HTTP timeout. Concurrent encoders can increase CPU and memory use.

## Health endpoints

Set `HEALTH_LISTEN=0.0.0.0:8081` to serve Kubernetes probes on their own port. The proxy port keeps forwarding every path, including `/livez` and `/readyz`, to your services.

| Path | Answer |
| --- | --- |
| /livez | 200 while the process can answer |
| /readyz | 200 while the proxy accepts traffic, 503 once shutdown starts |

Neither endpoint checks SERVICE_A or SERVICE_B. An upstream outage would otherwise restart the proxy or take every replica out of service at once. Keep this port inside the cluster.

```yaml
ports:
  - name: health
    containerPort: 8081
readinessProbe:
  httpGet: { path: /readyz, port: health }
livenessProbe:
  httpGet: { path: /livez, port: health }
  timeoutSeconds: 3
```

## Docker and Kubernetes

```sh
docker pull ghcr.io/ruicostafrg/switchyard-proxy@sha256:16483ed9a3b1d0d87d3c236eafb3241d42ca713b120a150cb417f71999490a67

# Build and test locally
docker build -t switchyard:ci .
bash tests/container.sh   # Linux host network, ports 19080 to 19082
```

The runtime is distroless Debian with glibc and a numeric non-root user. Rust does not require a separate runtime installation. The manual Publish tested image workflow checks main CI, builds and smoke-tests the image and publishes to GHCR with the full Git SHA. The [Kubernetes example](deploy/kubernetes.yaml) pins the public image built from [e113a87](https://github.com/RuiCostafrg/switchyard-proxy/actions/runs/53307337837) by digest and selects Linux AMD64 nodes. Set both origins to real service DNS names and apply to a staging namespace first. The HPA requires Metrics Server. Probes use the [health endpoints](#health-endpoints), which do not check upstream availability. CI deploys this example to a throwaway [kind](https://kind.sigs.k8s.io) cluster with two dummy services (`tests/kubernetes.sh`).

```sh
kubectl apply -f deploy/kubernetes.yaml
kubectl rollout status deployment/switchyard
kubectl set env deployment/switchyard DEFAULT_POLICY='{"b_percent":5,"shadow":false}'
kubectl rollout status deployment/switchyard
# Emergency reset to A, removing all per-route overrides and recording
kubectl set env deployment/switchyard DEFAULT_POLICY='{}' ROUTES='[]' SHADOW_WRITES=false CAPTURE_URL-
kubectl rollout status deployment/switchyard
```

During a rolling update old and new replicas may serve different policies. Keep both services available through the rollback window. No session affinity is assumed. Place telemetry endpoints behind authenticated infrastructure or an egress sidecar. Configure sensitive values via Secret references. Use NetworkPolicies to allow only the ingress and required upstream and exporter connections.

## Control indexing costs

Each policy accepts independent access (stdout and Fluent Bit) and recording (CAPTURE_URL) filters. Defaults are 100 percent, all statuses. Recording still requires capture=true. Failures are HTTP 400 and above, including gateway 502/504 with an empty response body. Sampling is independent per exchange after filtering. Set percent to 0 to mute or 100 to keep every eligible event. Metrics remain unsampled. Local rejections before forwarding and broken response streams are outside fixture capture.

```sh
export DEFAULT_POLICY='{"capture":true,"recording":{"failures_only":true},"access":{"percent":5}}'
export ROUTES='[{"path":"/checkout","policy":{"capture":true,"recording":{"percent":10},"access":{"failures_only":true}}}]'
export LOG_FIELDS='{"status":"http_code","duration_ms":"latency","upstream":"variant"}'
export CAPTURE_FIELDS='{"status":"code","method":"verb","response_base64":"result"}'
```

Field maps are global allowlists from canonical keys to unique output names. Unset means all fields. LOG_FIELDS accepts route, upstream, shadow, status, duration_ms. CAPTURE_FIELDS accepts request_id, hop, version, upstream, method, target, request_type, request_encoding, request_headers, request_base64, status, response_type, response_encoding, response_headers, response_base64, recorded_at_us. `switchyard-replay` needs them all under their own names. Omitted keys are never sent. This controls top-level fields, not redaction inside encoded bodies. Avoid indexing raw bodies in Elasticsearch. Send full fixtures to restricted object storage via a receiver if replay is required.

## Capture both sides of a dependency

Use two deployments of the same image. Each pair of SERVICE_A and SERVICE_B denotes two versions of one API. The application still decides when to call its dependency.

```text
Internet -> ingress -> edge proxy -> checkout -> tax proxy -> tax API
                         |                         |
                         +------ fixture sink -----+
```

| Variable | Edge deployment | Internal deployment |
|---|---|---|
| PROXY_NAME | edge | tax |
| SERVICE_A | http://checkout:8080 | http://tax:8080 |
| SERVICE_B | http://checkout-next:8080 | http://tax:8080 |
| TRUST_REQUEST_ID | false | true |
| DEFAULT_POLICY | {"capture":true} | {"capture":true} |

Use distinct Kubernetes names, selectors and HPA targets for each copy. Point checkout's tax base URL at the internal proxy Service. Configure CAPTURE_URL on both. Reusing the same origin in both slots is fine with shadow off. Never enable mirroring for identical destinations.

The edge replaces X-Request-ID with a random ID. Checkout must propagate that header on outbound calls. Enable TRUST_REQUEST_ID only on private hops restricted to trusted callers. An absent or invalid ID creates a new one. Keep request_id and hop in CAPTURE_FIELDS. LOG_FIELDS also supports hop. IDs never become metric labels.

Group fixtures by request_id, replay the edge request against isolated checkout-next, and stub tax using the matching inner method, target, request and recorded response. For complete pairs record both hops at 100 percent in a controlled test window. Independent failure filters can omit successful dependency calls even when checkout fails. Delivery is best effort. Repeated indistinguishable calls and concurrent retries need application-level ordering information. Isolate shadow workloads so they cannot trigger real dependency writes.

## Record and replay

Check a new service against real traffic before it goes live. [docs/record-replay/index.html](docs/record-replay/index.html) explains the idea and the migration steps as an animated presentation. Download it and open it in a browser.

`switchyard-replay` has two commands. `record` stores what the proxies send to CAPTURE_URL. `run` sends the recorded requests to a new service, answers its upstream calls from the recordings, and compares the results with what the old service did. It covers HTTP only, not databases or queues.

**1. Record.** Set up the edge and dependency proxies as in [Capture both sides of a dependency](#capture-both-sides-of-a-dependency), with this receiver as CAPTURE_URL on both:

```sh
cargo build --locked
target/debug/switchyard-replay record --out recordings.jsonl --redact email,phone
```

`--redact` replaces the values of these names in JSON bodies, form bodies and query strings, at any depth. Within one `record` process equal values get equal tokens, so they still match between the request and the upstream call. With `--redact`, a recording whose body is neither JSON nor a form is refused, because it cannot be checked. Number tokens have nine digits, so that they fit in 32 bits. Two different numbers can rarely get the same one. Paths, recorded headers and personal data under other names are kept, so review the file before you share it. The receiver has no authentication. It listens on 127.0.0.1:7070 unless you set `--listen`, so keep it on a private network. Do not name headers that carry keys or tokens in CAPTURE_HEADERS.

**2. Replay.** Start the new service with its upstream URLs pointing at addresses of your choice, here `TAX_URL=http://127.0.0.1:9001`. Then run:

```sh
target/debug/switchyard-replay run --recordings recordings.jsonl \
  --target http://127.0.0.1:6000 --upstream tax=127.0.0.1:9001
```

`tax` is the PROXY_NAME of the dependency proxy. The command listens on that address in place of the real API. It exits with 0 when everything matches, 1 on differences and 2 when it could not start, so it works in CI. Similar failures are shown once:

```text
FAIL 2 x GET
     body at /total
     for example /cart/7, request ID 7f3a
40 passed, 2 failed
```

It compares the status, the media type, the body (by the rules in [Compare responses](#compare-responses)) and any response headers named in CAPTURE_HEADERS. Upstream calls must match in method, path, query parameters, media type, body and the request headers named in CAPTURE_HEADERS of their proxy. It reports calls that are missing, unexpected or changed, but not a different order. Requests run one at a time, so this is not a load test. The whole file is held in memory, so record a short window rather than days of traffic.

Only GET, HEAD and OPTIONS are sent unless you add `--allow-writes`. Never point `--target` at a live system. Credentials are not recorded, so add test ones with `--header 'Authorization: Bearer test'`. See `switchyard-replay --help` for the other options.

**3. Accept differences.** First replay against the old service too. A field that differs there changes on every run or depends on stored data, so the new service cannot match it either. List such fields in a file for `--rules`, with a reason, and have a person review changes to it:

```json
[{"hop":"edge","path":"/checkout","ignore":["/updated_at"],"reason":"Generated on each request"}]
```

`path` covers everything below it and `*` matches one segment. An ignored field can hide a real bug, so keep the list short.

**4. Investigate.** `--report report.json` lists each failure by request ID for a script or an AI assistant. It leaves response bodies out unless you add `--include-bodies`. Let the assistant fix the service, not the rules or the recordings.

Recording is best effort, so a lost upstream recording shows up as an unexpected call. If the new service passes on X-Request-ID, late upstream calls are matched to the right request. Without it, a late call counts towards the request running at that moment. Calls made before the first request, such as startup checks, are counted in the output but do not fail the run.

## Tell migrations apart

When several proxies run at once, set a different PROXY_NAME on each, for example `PROXY_NAME=checkout` and `PROXY_NAME=tax`. It becomes the `hop` label on every metric and the `hop` field in every log and fixture, unless LOG_FIELDS, MISMATCH_FIELDS or CAPTURE_FIELDS leaves it out. The default is `edge`. Metric names stay the same, so one dashboard covers all migrations and can filter by `hop`.

## Rollback dashboard

Import [migration.json](grafana/migration.json) in Grafana and select a Prometheus data source. The [example Collector Contrib pipeline](grafana/collector.yaml) accepts OTLP/HTTP on port 4318, converts delta histograms to cumulative values and exposes /metrics on port 8889 for Prometheus. Keep both ports private. Set OTEL_EXPORTER_OTLP_ENDPOINT on each proxy and use different PROXY_NAME values for different hops. For multiple replicas use a collector sidecar per replica and scrape each separately to keep cumulative streams independent.

Check that Prometheus has switchyard_upstream_duration_milliseconds_count and the corresponding _sum. If your exporter uses different unit suffixes, adapt the names in the dashboard. Select a hop and route, check actual primary traffic share, then compare A and B volume, 5xx, 4xx and mean time to headers. The gateway panel includes upstream-generated 502 and 504 responses too. Shadow series are separate. Missing data can mean an exporter outage. Confirm traffic and collector health before making rollout decisions.

If the canary breaches your service objectives, restore the last known good policy on the affected deployment and verify traffic share and errors recover. A per-route override takes precedence over DEFAULT_POLICY. The dashboard is read-only.
