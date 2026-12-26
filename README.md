# Switchyard Proxy

An environment-configured Rust HTTP migration proxy for two interchangeable web APIs.

## Delivery plan

1. Routing policy, configuration validation and CI gates.
2. HTTP forwarding and bounded shadow traffic with live dummy services.
3. Migration metrics, structured logging and opt-in external test fixtures.
4. Container, Kubernetes deployment, rollout and reset tests.

Each pull request includes reproducible evidence. Treat this as experimental until tested against your API.
