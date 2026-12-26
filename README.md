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

Zero serves A, 100 serves B, intermediate values sample each request independently. Shadow means copy to the other service. GET, HEAD and OPTIONS qualify by default. Never mirror to a production writer without isolating its side effects.

## Run

```sh
cargo build --locked
SERVICE_A=http://localhost:5000 SERVICE_B=http://localhost:6000 target/debug/switchyard-proxy
# In another terminal, launch independent dummy servers and proxy processes
python3 tests/e2e.py
```

SERVICE_A and SERVICE_B must be HTTP(S) origins without credentials or paths. LISTEN defaults to 0.0.0.0:8080. Place this reverse proxy behind a trusted TLS ingress. Only expose it to intended clients. The proxy forwards credentials to either configured service, including mirrors. Isolate shadow destinations, disable downstream side effects and use test credentials. SHADOW_WRITES=true permits all methods on shadow-enabled routes. A copied request carries X-Switchyard-Shadow: 1.

| Setting | Default | Meaning |
| --- | ---: | --- |
| TIMEOUT_MS | 10000 | Upstream deadline including response transfer |
| MAX_BODY_BYTES | 1048576 | Buffered request limit, excess returns 413 |
| MAX_REQUESTS | 64 | Concurrent handlers through upstream headers, excess returns 503 |
| MAX_SHADOWS | 16 | In-flight mirrors per replica, excess dropped |

Responses stream to clients. No automatic failover or redirect following. A failed upstream returns 502, a timeout before headers returns 504. After headers a failed stream terminates. Use an ingress with client timeouts and connection limits. WebSockets, CONNECT, trailers, streaming uploads and URLs requiring normalization are unsupported. Rules use the encoded path and are not an authorization boundary.
