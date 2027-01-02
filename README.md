# Switchyard Proxy

A small HTTP proxy, written in Rust, for moving traffic from one version of an API (A) to another (B). It can:

- send a percentage of requests to B, per path;
- copy requests to the other service without affecting the client;
- compare both responses, count the results and log the differences;
- export metrics over OTLP and logs to Fluent Bit;
- record exchanges for replay tests.

Everything is configured with environment variables. Treat it as experimental until you have tested it against your API.

## Quick start

Run the published image (Linux AMD64). A is the service that answers today, B is the new one:

```sh
docker run --rm -p 8080:8080 -p 8081:8081 \
  --add-host=host.docker.internal:host-gateway \
  -e SERVICE_A=http://host.docker.internal:5000 \
  -e SERVICE_B=http://host.docker.internal:6000 \
  -e HEALTH_LISTEN=0.0.0.0:8081 \
  -e PROXY_NAME=catalog-migration \
  -e ROUTES='[{"path":"/catalog","prefix":true,"policy":{"shadow":true,"compare":{}}}]' \
  ghcr.io/ruicostafrg/switchyard-proxy@sha256:16483ed9a3b1d0d87d3c236eafb3241d42ca713b120a150cb417f71999490a67
```

```sh
curl http://localhost:8080/catalog   # answered by A, copied to B and compared
curl http://localhost:8081/readyz    # ok
```

Or build it from source:

```sh
cargo build --locked
SERVICE_A=http://localhost:5000 SERVICE_B=http://localhost:6000 target/debug/switchyard-proxy
python3 tests/e2e.py   # live tests, they start their own dummy services
```

A typical migration:

1. **Compare.** Turn on `shadow` and `compare` for read paths. A still answers every client. Fix B, or ignore fields that always change, until mismatches stop.
2. **Shift.** Raise `b_percent` in steps, for example 5, 25, 50, and watch errors and latency for both services.
3. **Finish.** Set `b_percent` to 100, then remove the proxy. To go back at any point, set it to 0.

Changes take effect on restart. See [Docker and Kubernetes](#docker-and-kubernetes) for a rollout.

## Ports

| Port | Setting | Purpose |
| --- | --- | --- |
| 8080 | LISTEN | Client traffic. Every path is forwarded. |
| 8081 | HEALTH_LISTEN | `/livez` and `/readyz`. Off until you set it, and you choose the port. |

Both speak plain HTTP. Place the proxy behind a trusted TLS ingress, expose only 8080 to it, and keep the health port inside the cluster. The proxy pushes its metrics and logs, so there is no metrics port to scrape.

## Configuration

Only SERVICE_A and SERVICE_B are required. An invalid value stops the proxy at startup. Leave an optional setting unset instead of empty. Booleans are `true` or `false`, and numbers are positive integers unless noted.

### Traffic

| Setting | Default | Meaning |
| --- | --- | --- |
| SERVICE_A | required | Origin of the current service, such as `http://legacy:8080`. HTTP or HTTPS, without credentials or a path. |
| SERVICE_B | required | Origin of the new service, in the same form. |
| DEFAULT_POLICY | `{}` | Policy for requests that match no route. See [Routing](#routing). |
| ROUTES | `[]` | Rules per path and method. See [Routing](#routing). |
| SHADOW_WRITES | false | Also copy POST, PUT, PATCH, DELETE and other methods on routes with `shadow`. See [Keep writes safe](#keep-writes-safe). |
| LISTEN | `0.0.0.0:8080` | Address for client traffic. |
| HEALTH_LISTEN | unset | Address for the [health endpoints](#health-endpoints), such as `0.0.0.0:8081`. Unset serves none. |
| PROXY_NAME | `edge` | Name of this proxy in metrics, logs and recordings (`hop`). See [Tell migrations apart](#tell-migrations-apart). |
| TRUST_REQUEST_ID | false | Keep a valid incoming X-Request-ID instead of replacing it. Only for private callers you trust. |

### Timeouts and limits

Limits apply to each replica.

| Setting | Default | Meaning |
| --- | --- | --- |
| TIMEOUT_MS | 10000 | Upstream deadline, including the response transfer. |
| SHADOW_TIMEOUT_MS | TIMEOUT_MS | Deadline for copied requests only, covering connection, headers and body. |
| UPLOAD_TIMEOUT_MS | unset | Deadline for reading the whole request body. Progress does not reset it. Expiry returns 408 without forwarding, so allow for slow clients. |
| MAX_BODY_BYTES | 1048576 | Largest request body, excess returns 413. Also the largest body that is compared or recorded. |
| MAX_REQUESTS | 64 | Requests handled at once, up to the upstream headers. Excess returns 503. |
| MAX_SHADOWS | 16 | Copies in flight. Excess copies are dropped. |
| MAX_COMPARISONS | 16 | Comparisons in flight. Excess ones are skipped and counted. |
| MAX_CAPTURES | 16 | Responses being recorded at once. Excess ones are not recorded. |

### Metrics, logs and recordings

[Observability and replay](#observability-and-replay) explains these in detail.

| Setting | Default | Meaning |
| --- | --- | --- |
| OTEL_EXPORTER_OTLP_ENDPOINT | unset | OTLP/HTTP base URL for metrics, such as `http://otel-collector:4318`. `/v1/metrics` is added. |
| FLUENT_BIT_URL | unset | Fluent Bit HTTP input for access and mismatch logs, such as `http://fluent-bit:9880/switchyard`. Logs always go to stdout too. |
| CAPTURE_URL | unset | HTTP receiver for recordings. Also needs `capture` in a policy. |
| LOG_FIELDS | all | Choose and rename access log fields. See [Control indexing costs](#control-indexing-costs). |
| MISMATCH_FIELDS | all but bodies | Choose and rename mismatch log fields. See [Compare responses](#compare-responses). |
| CAPTURE_FIELDS | all | Choose and rename recording fields. |
| MAX_EXPORTS | 32 | HTTP exports in flight, shared by all three receivers. Excess ones are dropped. |
| MAX_OTLP_EXPORTS | unset | Lower limit for metrics, within MAX_EXPORTS. |
| MAX_LOG_EXPORTS | unset | Lower limit for logs, within MAX_EXPORTS. |
| MAX_CAPTURE_EXPORTS | unset | Lower limit for recordings, within MAX_EXPORTS. |
| OTLP_BATCH_POINTS | unset | Send metrics in batches of up to this many points. |
| OTLP_BATCH_MS | 50 | Longest wait before a partial metrics batch is sent. |
| LOG_BATCH_RECORDS | unset | Send logs in JSON arrays of up to this many records. The receiver must split arrays. |
| LOG_BATCH_MS | 50 | Longest wait before a partial log batch is sent. |
| EXPORT_DRAIN_MS | unset | Extra time at shutdown to finish exports. |

### Performance tuning

Measure with your own traffic before changing these.

| Setting | Default | Meaning |
| --- | --- | --- |
| ASYNC_STDOUT | false | Write stdout and stderr from separate threads, so a slow log reader cannot delay responses. Lines can be lost when their queue is full. |
| DOWNSTREAM_TCP_NODELAY | false | Request TCP_NODELAY on client connections. Can speed up small streamed responses, and slow large transfers. |
| UPSTREAM_MAX_IDLE_PER_HOST | client default | Idle connections kept per service for reuse. 0 disables reuse. |
| RELEASE_UPLOAD_BUFFERS | false | Free an upload from memory once sent, unless a recording needs it. Those bodies cannot be resent, and peak memory or latency can rise. |
| OFFLOAD_LARGE_CAPTURES | false | Encode recordings of 2 MiB or more on separate threads. |

## Routing

Set DEFAULT_POLICY to a JSON object and ROUTES to a JSON array. First match wins, using the raw path without query. Prefix rules match whole segments. Each matching policy replaces the default in full. Restart or roll pods to apply changes.

```sh
export DEFAULT_POLICY='{"b_percent":10,"shadow":true}'
export ROUTES='[{"path":"/orders","method":"POST","policy":{}},{"path":"/orders","prefix":true,"policy":{"b_percent":100}},{"path":"/catalog","policy":{"capture":true}}]'
```

Zero serves A, 100 serves B, intermediate values sample each request independently. The service picked this way is the primary, and its response is always the one sent to the client. Shadow means copy to the other service. The copy never changes or replaces the client response, whether it matches or not. GET, HEAD and OPTIONS qualify by default. Never mirror to a production writer without isolating its side effects.

Each rule in ROUTES accepts:

| Field | Default | Meaning |
| --- | --- | --- |
| path | required | Path to match. Starts with `/`, without a query. |
| prefix | false | Also match everything below `path`. Then `path` must not end with `/`. |
| method | any | Match only this HTTP method, for example `POST`. |
| policy | required | What to do with the request. `{}` sends it to A only. |

A policy, in a rule or in DEFAULT_POLICY, accepts:

| Field | Default | Meaning |
| --- | --- | --- |
| b_percent | 0 | Share of requests answered by B, from 0 to 100. |
| shadow | false | Copy requests to the other service. |
| compare | off | [Compare](#compare-responses) both responses. Needs `shadow`. `{}` compares everything, `{"ignore":["/updated_at"]}` skips fields. |
| capture | false | [Record](#observability-and-replay) exchanges to CAPTURE_URL. |
| access | all | [Filter](#control-indexing-costs) access logs: `{"failures_only":true,"percent":10}`. |
| recording | all | The same filter for recordings. |

An unknown field or an invalid value stops the proxy at startup.

### Keep writes safe

Only GET, HEAD and OPTIONS are copied unless SHADOW_WRITES is true. A copied `POST /orders` could create a second order, so leave SHADOW_WRITES off when B writes to real systems. It applies to every route that has `shadow`. To be stricter, turn `shadow` on only for the paths you choose:

```sh
export DEFAULT_POLICY='{}'
export ROUTES='[{"path":"/catalog","prefix":true,"policy":{"shadow":true,"compare":{}}}]'
```

To copy everything except some paths, list those paths first with an empty policy:

```sh
export DEFAULT_POLICY='{"shadow":true,"compare":{}}'
export ROUTES='[{"path":"/orders","prefix":true,"policy":{}}]'
```

## Request handling

The proxy forwards the method, path, query, body and headers, including credentials, to whichever service it calls. That includes copies, so isolate the service that receives them. It changes these headers:

| Header | Change |
| --- | --- |
| Host | Becomes the host of SERVICE_A or SERVICE_B |
| Forwarded, X-Forwarded-For, X-Forwarded-Host, X-Forwarded-Proto | Removed, so your services do not see the client address or original host |
| X-Request-ID | Replaced with a random ID, unless TRUST_REQUEST_ID accepts the incoming one |
| X-Switchyard-Shadow | `1` on copies, removed from everything else |

These statuses can come from the proxy itself. Your services can return them too:

| Status | Cause |
| --- | --- |
| 400 | CONNECT, a WebSocket or other upgrade, or a URL that needs normalization |
| 408 | The upload took longer than UPLOAD_TIMEOUT_MS |
| 413 | The request body is over MAX_BODY_BYTES |
| 502 | The service could not be reached or its response failed |
| 503 | MAX_REQUESTS requests are already in progress |
| 504 | The service sent no headers within TIMEOUT_MS |

A shorter shadow deadline frees a MAX_SHADOWS slot by abandoning a slow mirror. It can reduce completed mirrors and connection reuse. Timeout does not guarantee cancellation upstream or undo writes. Observations still report status at headers (504 on timeout before headers). A timeout while draining the body does not change that status.

Responses stream to clients. No automatic failover or redirect following. After headers a failed stream terminates. Use an ingress with client timeouts and connection limits. WebSockets, CONNECT, trailers, streaming uploads and URLs requiring normalization are unsupported. Rules use the encoded path and are not an authorization boundary.

`UPSTREAM_MAX_IDLE_PER_HOST` applies only to proxy-to-service clients, not telemetry exporters. It caps connections kept idle for reuse after responses finish; active concurrency is still governed by `MAX_REQUESTS`, so a burst can open more upstream connections while in flight and closes excess connections once they become idle. Later bursts above the cap must open new connections. Lower idle socket retention trades against connection setup on subsequent bursts. Measure against your upstream and traffic before enabling it; this setting targets socket retention, not request latency or process memory.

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

`paths` lists up to 20 differences. An empty string means the whole body. `body_match` is null when the statuses differ but the bodies could not be compared. MISMATCH_FIELDS selects and renames the fields shown above, like LOG_FIELDS. Only the fields you name are sent, so leave out `path` if your URLs hold personal data. The query string and body values are left out, but `path` and JSON key names can still be sensitive. To send the bodies as received, name `primary_base64` and `shadow_base64` in MISMATCH_FIELDS. They can contain personal data and make events large, and they are null for a body over MAX_BODY_BYTES.

With OTEL_EXPORTER_OTLP_ENDPOINT set, the delta counter `switchyard.comparisons` adds one point per comparison with the labels `hop`, `route`, `primary`, `result` and `reason`:

| result | reason |
| --- | --- |
| match | none |
| mismatch | body, status, status_and_body |
| skipped | body_too_large, unsupported_encoding, invalid_encoding, primary_failed, primary_incomplete, shadow_failed, shadow_capacity, comparison_capacity |

Watch the skipped count: those exchanges were not checked. Brotli and zstd bodies that are not byte-identical are skipped.

The client never waits for the shadow or the comparison. Each comparison buffers up to MAX_BODY_BYTES per side until both responses finish, plus decoding and parsing memory. Budget for MAX_COMPARISONS of them. A slow client holds its comparison slot until its download ends. Comparisons still running at shutdown can be lost. Data that changes between the two calls shows up as a mismatch.

## Observability and replay

Each call to a service, including copies, writes one JSON access event to stdout:

```json
{"hop":"edge","route":"/catalog","upstream":"A","shadow":false,"status":200,"duration_ms":12.4}
```

`route` is the `path` of the matching rule, or `default`. `duration_ms` is the time to the service's response headers. Writes are synchronous by default, so a slow reader can delay responses.

By default, exporter diagnostics also write synchronously to stderr. Set `ASYNC_STDOUT=true` to isolate both access logs and exporter diagnostics from slow readers. Each stream has its own writer thread and FIFO queue of 256 waiting lines. A full queue silently drops new lines for that stream. A write error disables that writer until restart. This can hide exporter failures. After HTTP shutdown and any configured export drain, both writers share one second to drain, then remaining lines may be lost. These drops do not suppress Fluent Bit delivery.

Set FLUENT_BIT_URL to a Fluent Bit HTTP input URL (including its tag path). Set OTEL_EXPORTER_OTLP_ENDPOINT to an OTLP/HTTP base URL such as http://otel-collector:4318. The proxy posts JSON delta histogram points to /v1/metrics. Use the count and sum of switchyard.upstream.duration for throughput and average time to upstream headers in milliseconds. Dimensions are configured route, upstream, status and shadow. This first version emits one observation per call without aggregation or tracing. Compare A and B over a time window. Rejected client requests and stream errors after headers are outside these measurements.

For fixture recording, configure CAPTURE_URL to a trusted external HTTP JSON receiver AND set capture to true in selected policies. This is application-level reverse proxy recording after ingress TLS termination. No certificate interception is required. Only completed primary exchanges within MAX_BODY_BYTES per body are eligible. No local spool or persistent volume. Store records off-cluster via the receiver, with encryption, retention limits and restricted access.

**Sensitive data**. The fixture contains the raw path and query, method, request and response media types, status, upstream and both bodies as Base64. Base64 provides no secrecy. Cookies and authorization headers are omitted. Tokens or personal information inside URLs or bodies remain intact. Enable only on approved routes with sanitized data. Use HTTPS and restrict egress. Never replay unsafe methods into live systems. Replay against an isolated service with fresh credentials, comparing the recorded status and decoded response. See tests/e2e.py for a working example.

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

## Docker and Kubernetes

```sh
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

Field maps are global allowlists from canonical keys to unique output names. Unset means all fields. LOG_FIELDS accepts hop, route, upstream, shadow, status, duration_ms. CAPTURE_FIELDS accepts request_id, hop, version, upstream, method, target, request_type, request_base64, status, response_type, response_base64. Omitted keys are never sent. This controls top-level fields, not redaction inside encoded bodies. Avoid indexing raw bodies in Elasticsearch. Send full fixtures to restricted object storage via a receiver if replay is required.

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

## Tell migrations apart

When several proxies run at once, set a different PROXY_NAME on each, for example `PROXY_NAME=checkout` and `PROXY_NAME=tax`. It becomes the `hop` label on every metric and the `hop` field in every log and fixture, unless LOG_FIELDS, MISMATCH_FIELDS or CAPTURE_FIELDS leaves it out. The default is `edge`. Metric names stay the same, so one dashboard covers all migrations and can filter by `hop`.

## Rollback dashboard

Import [migration.json](grafana/migration.json) in Grafana and select a Prometheus data source. The [example Collector Contrib pipeline](grafana/collector.yaml) accepts OTLP/HTTP on port 4318, converts delta histograms to cumulative values and exposes /metrics on port 8889 for Prometheus. Keep both ports private. Set OTEL_EXPORTER_OTLP_ENDPOINT on each proxy and use different PROXY_NAME values for different hops. For multiple replicas use a collector sidecar per replica and scrape each separately to keep cumulative streams independent.

Check that Prometheus has switchyard_upstream_duration_milliseconds_count and the corresponding _sum. If your exporter uses different unit suffixes, adapt the names in the dashboard. Select a hop and route, check actual primary traffic share, then compare A and B volume, 5xx, 4xx and mean time to headers. The gateway panel includes upstream-generated 502 and 504 responses too. Shadow series are separate. Missing data can mean an exporter outage. Confirm traffic and collector health before making rollout decisions.

If the canary breaches your service objectives, restore the last known good policy on the affected deployment and verify traffic share and errors recover. A per-route override takes precedence over DEFAULT_POLICY. The dashboard is read-only.
