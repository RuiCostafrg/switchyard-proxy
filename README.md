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
