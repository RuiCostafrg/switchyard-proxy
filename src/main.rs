mod comparison;
mod telemetry;
use axum::{
    Router,
    body::{Body, Bytes, HttpBody, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    serve::{Listener, ListenerExt},
};
use reqwest::{Client, Url};
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use switchyard_proxy::{Routes, compare::Outcome};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

struct App {
    export: telemetry::Export,
    routes: Routes,
    upstream: [String; 2],
    client: Client,
    writes: bool,
    release_upload_buffers: bool,
    trust_id: bool,
    shadows: Arc<Semaphore>,
    shadow_timeout: Option<Duration>,
    captures: Arc<Semaphore>,
    comparisons: Arc<Semaphore>,
    requests: Semaphore,
    limit: usize,
    upload_timeout: Option<Duration>,
}

fn setting(name: &str, fallback: &str) -> String {
    env::var(name).unwrap_or_else(|_| fallback.to_owned())
}
fn number(name: &str, fallback: usize) -> usize {
    let n = setting(name, &fallback.to_string())
        .parse()
        .expect("expected positive integer");
    assert!(n > 0, "{name} must be positive");
    n
}
fn timeout_ms(name: &str, value: &str) -> Duration {
    let ms = value
        .parse::<std::num::NonZeroU64>()
        .unwrap_or_else(|_| panic!("{name} must be a positive integer"));
    Duration::from_millis(ms.get())
}
fn idle_limit(raw: &str) -> usize {
    raw.parse()
        .expect("UPSTREAM_MAX_IDLE_PER_HOST must be a non-negative integer")
}
fn url(name: &str) -> Url {
    let u = Url::parse(&env::var(name).unwrap_or_default())
        .unwrap_or_else(|_| panic!("invalid {name}"));
    assert!(
        matches!(u.scheme(), "http" | "https")
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none(),
        "invalid {name}"
    );
    u
}
fn origin(name: &str) -> String {
    let u = url(name);
    assert!(u.path() == "/" && u.query().is_none(), "expected origin");
    u.origin().ascii_serialization()
}
fn clean(h: &mut HeaderMap) {
    let extra: Vec<_> = h
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|s| s.trim().to_owned())
        .collect();
    for key in extra {
        h.remove(key);
    }
    for key in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        h.remove(key);
    }
}
#[derive(Clone)]
struct Call {
    method: axum::http::Method,
    target: String,
    headers: HeaderMap,
    body: Bytes,
    received: std::time::SystemTime,
}
async fn send(
    app: &App,
    call: Call,
    index: usize,
    one_shot: bool,
    timeout: Option<Duration>,
) -> Result<reqwest::Response, StatusCode> {
    let target = format!("{}{}", app.upstream[index], call.target);
    let u = Url::parse(&target).map_err(|_| StatusCode::BAD_REQUEST)?;
    if u.as_str() != target {
        return Err(StatusCode::BAD_REQUEST);
    }
    // Keep the exact length but prevent reqwest from retaining a replay copy
    // while waiting for headers. Redirects are off and upstream is HTTP/1 only.
    let body = reqwest::Body::from(call.body);
    let body = if one_shot {
        reqwest::Body::wrap(body)
    } else {
        body
    };
    let mut request = app
        .client
        .request(call.method, u)
        .headers(call.headers)
        .body(body);
    if let Some(duration) = timeout {
        request = request.timeout(duration);
    }
    request.send().await.map_err(|e| {
        if e.is_timeout() {
            StatusCode::GATEWAY_TIMEOUT
        } else {
            StatusCode::BAD_GATEWAY
        }
    })
}
async fn proxy(State(app): State<Arc<App>>, req: Request) -> Result<Response, StatusCode> {
    let _slot = app
        .requests
        .try_acquire()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let received = std::time::SystemTime::now();
    let (mut parts, body) = req.into_parts();
    if parts.method == "CONNECT"
        || parts.headers.contains_key("upgrade")
        || !parts.uri.path().starts_with('/')
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    // Use Hyper's parsed framing. Unknown lengths are still bounded by to_bytes.
    if body.size_hint().lower() > app.limit as u64 {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let (route, policy) = app.routes.select(parts.method.as_str(), parts.uri.path());
    let access = policy.access;
    let index = usize::from(policy.use_b(rand::random_range(0..100)));
    clean(&mut parts.headers);
    for h in [
        "host",
        "content-length",
        "expect",
        "forwarded",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "x-switchyard-shadow",
    ] {
        parts.headers.remove(h);
    }
    let id = parts
        .headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| {
            app.trust_id
                && !s.is_empty()
                && s.len() <= 128
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{:032x}", rand::random::<u128>()));
    parts.headers.insert("x-request-id", id.parse().unwrap());
    let read = to_bytes(body, app.limit);
    let body = match app.upload_timeout {
        Some(duration) => tokio::time::timeout(duration, read)
            .await
            .map_err(|_| StatusCode::REQUEST_TIMEOUT)?,
        None => read.await,
    }
    .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let mut call = Call {
        method: parts.method,
        target: parts.uri.path_and_query().unwrap().to_string(),
        headers: parts.headers,
        body,
        received,
    };
    let capture = policy.capture && app.export.capture.is_some();
    let one_shot = app.release_upload_buffers
        && !call.body.is_empty()
        && (!capture || !app.export.captures_request_body());
    let mirror = policy.mirror(call.method.as_str(), app.writes);
    let shadow_slot = mirror
        .then(|| app.shadows.clone().try_acquire_owned().ok())
        .flatten();
    let mut primary_sender = None;
    let mut pending = None;
    if let Some(rules) = policy.compare.as_ref().filter(|_| mirror) {
        let exchange = comparison::Exchange {
            route: route.to_owned(),
            request_id: id,
            method: call.method.to_string(),
            path: parts.uri.path().to_owned(),
            primary: index,
        };
        let admitted = if shadow_slot.is_none() {
            Err("shadow_capacity")
        } else {
            app.comparisons
                .clone()
                .try_acquire_owned()
                .map_err(|_| "comparison_capacity")
        };
        match admitted {
            Ok(permit) => {
                let (sender, primary) = tokio::sync::oneshot::channel();
                primary_sender = Some(sender);
                pending = Some(comparison::Pending {
                    exchange,
                    rules: rules.clone(),
                    primary,
                    permit,
                });
            }
            Err(reason) => app
                .export
                .compared(&exchange, &Outcome::Skipped(reason), None),
        }
    }
    if let Some(slot) = shadow_slot {
        let route = route.to_owned();
        let mut copy = call.clone();
        copy.headers
            .insert("x-switchyard-shadow", "1".parse().unwrap());
        let app = app.clone();
        tokio::spawn(async move {
            let slot = slot;
            let start = std::time::Instant::now();
            let result = send(&app, copy, 1 - index, one_shot, app.shadow_timeout).await;
            app.export
                .observe(&route, access, 1 - index, true, status(&result), start);
            let Some(pending) = pending else {
                if let Ok(mut res) = result {
                    while let Ok(Some(_)) = res.chunk().await {}
                }
                return;
            };
            let shadow = match result {
                Ok(res) => comparison::collect(res, app.limit).await,
                Err(_) => Err("shadow_failed"),
            };
            // A slow client must not hold mirror capacity.
            drop(slot);
            pending.finish(app, shadow).await;
        });
    }
    let start = std::time::Instant::now();
    let upstream = call.clone();
    if one_shot {
        call.body = Bytes::new();
    }
    let result = send(&app, upstream, index, one_shot, None).await;
    app.export
        .observe(route, access, index, false, status(&result), start);
    let capture = capture
        && policy
            .recording
            .allows(status(&result), rand::random_range(0..100));
    let mut res = match result {
        Ok(res) => res,
        Err(code) => {
            if let Some(sender) = primary_sender {
                let _ = sender.send(Err("primary_failed"));
            }
            if capture {
                let call = app.export.recorded(call);
                app.export
                    .record(call, index, code, HeaderMap::new(), Vec::new());
            }
            return Err(code);
        }
    };
    clean(res.headers_mut());
    let mut response = res.status().into_response();
    *response.headers_mut() = res.headers().clone();
    let tap = primary_sender.map(|sender| comparison::Tap::new(&res, app.limit, sender));
    let body = if capture
        && res
            .content_length()
            .is_none_or(|len| len <= app.limit as u64)
        && let Ok(slot) = app.captures.clone().try_acquire_owned()
    {
        telemetry::capture_stream(res, app.clone(), call, index, slot)
    } else {
        Body::from_stream(res.bytes_stream())
    };
    *response.body_mut() = match tap {
        Some(tap) => tap.wrap(body),
        None => body,
    };
    Ok(response)
}

fn downstream(
    listener: TcpListener,
    nodelay: bool,
) -> impl Listener<Io = TcpStream, Addr = std::net::SocketAddr> {
    listener.tap_io(move |stream| {
        if nodelay {
            // Keep serving with OS defaults if the socket option is unavailable.
            let _ = stream.set_nodelay(true);
        }
    })
}

/// Kubernetes probes. They never call the upstreams: an upstream outage must not
/// restart the proxy or take every replica out of service.
fn health(draining: Arc<AtomicBool>) -> Router {
    Router::new()
        .route("/livez", get(|| async { "ok\n" }))
        .route(
            "/readyz",
            get(move || async move {
                if draining.load(Ordering::Relaxed) {
                    (StatusCode::SERVICE_UNAVAILABLE, "shutting down\n")
                } else {
                    (StatusCode::OK, "ok\n")
                }
            }),
        )
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.unwrap();
}
#[tokio::main]
async fn main() {
    let (writers, drained) = setting("ASYNC_STDOUT", "false")
        .parse::<bool>()
        .expect("invalid ASYNC_STDOUT")
        .then(telemetry::writers)
        .unzip();
    let mut client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_millis(number("TIMEOUT_MS", 10000) as u64));
    if let Ok(raw) = env::var("UPSTREAM_MAX_IDLE_PER_HOST") {
        client = client.pool_max_idle_per_host(idle_limit(&raw));
    }
    let app = App {
        export: telemetry::Export::new(writers),
        routes: Routes::parse(&setting("DEFAULT_POLICY", "{}"), &setting("ROUTES", "[]"))
            .expect("invalid routing"),
        upstream: [origin("SERVICE_A"), origin("SERVICE_B")],
        trust_id: setting("TRUST_REQUEST_ID", "false").parse().unwrap(),
        writes: setting("SHADOW_WRITES", "false").parse().unwrap(),
        release_upload_buffers: setting("RELEASE_UPLOAD_BUFFERS", "false")
            .parse()
            .expect("invalid RELEASE_UPLOAD_BUFFERS"),
        client: client.build().unwrap(),
        shadows: Arc::new(Semaphore::new(number("MAX_SHADOWS", 16))),
        captures: Arc::new(Semaphore::new(number("MAX_CAPTURES", 16))),
        comparisons: Arc::new(Semaphore::new(number("MAX_COMPARISONS", 16))),
        requests: Semaphore::new(number("MAX_REQUESTS", 64)),
        limit: number("MAX_BODY_BYTES", 1048576),
        shadow_timeout: env::var("SHADOW_TIMEOUT_MS")
            .ok()
            .map(|value| timeout_ms("SHADOW_TIMEOUT_MS", &value)),
        upload_timeout: env::var("UPLOAD_TIMEOUT_MS")
            .ok()
            .map(|value| timeout_ms("UPLOAD_TIMEOUT_MS", &value)),
    };
    let nodelay = setting("DOWNSTREAM_TCP_NODELAY", "false")
        .parse::<bool>()
        .expect("invalid DOWNSTREAM_TCP_NODELAY");
    let listener = TcpListener::bind(setting("LISTEN", "0.0.0.0:8080"))
        .await
        .unwrap();
    let draining = Arc::new(AtomicBool::new(false));
    // Bound after the proxy listener, so a ready answer means it accepts traffic.
    if let Ok(address) = env::var("HEALTH_LISTEN") {
        let probes = TcpListener::bind(address)
            .await
            .expect("cannot bind HEALTH_LISTEN");
        let router = health(draining.clone());
        tokio::spawn(async move { axum::serve(probes, router).await });
    }
    let export_drain = env::var("EXPORT_DRAIN_MS").ok().map(|value| {
        (
            timeout_ms("EXPORT_DRAIN_MS", &value),
            app.export.shutdown_drain(),
        )
    });
    let router = Router::new().fallback(proxy).with_state(Arc::new(app));
    axum::serve(downstream(listener, nodelay), router)
        .with_graceful_shutdown(async move {
            shutdown().await;
            draining.store(true, Ordering::Relaxed);
        })
        .await
        .unwrap();
    if let Some((budget, drain)) = export_drain {
        let _ = tokio::time::timeout(budget, drain).await;
    }
    if let Some(drained) = drained {
        let _ = tokio::time::timeout(Duration::from_secs(1), drained).await;
    }
}
fn status(result: &Result<reqwest::Response, StatusCode>) -> u16 {
    match result {
        Ok(res) => res.status(),
        Err(code) => *code,
    }
    .as_u16()
}

#[tokio::test]
async fn downstream_nodelay_applies_to_each_accepted_socket() {
    for enabled in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut listener = downstream(listener, enabled);
        for _ in 0..2 {
            let _client = TcpStream::connect(addr).await.unwrap();
            let (stream, _) = listener.accept().await;
            assert_eq!(stream.nodelay().unwrap(), enabled);
        }
    }
}

#[test]
fn upstream_idle_limit_parses_non_negative_counts() {
    assert_eq!(idle_limit("0"), 0);
    assert_eq!(idle_limit("4"), 4);
    assert_eq!(idle_limit("128"), 128);
}

#[test]
#[should_panic(expected = "UPSTREAM_MAX_IDLE_PER_HOST")]
fn upstream_idle_limit_rejects_negative_values() {
    idle_limit("-1");
}

#[test]
fn shadow_timeout_uses_milliseconds() {
    assert_eq!(
        timeout_ms("SHADOW_TIMEOUT_MS", "250"),
        Duration::from_millis(250)
    );
}

#[test]
#[should_panic(expected = "SHADOW_TIMEOUT_MS must be a positive integer")]
fn shadow_timeout_rejects_zero() {
    timeout_ms("SHADOW_TIMEOUT_MS", "0");
}
