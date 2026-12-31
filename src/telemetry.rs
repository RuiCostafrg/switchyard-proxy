use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::io::Write;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Default)]
struct Fields(Option<std::collections::BTreeMap<String, String>>);

impl Fields {
    fn read(key: &str, allowed: &[&str]) -> Self {
        let Ok(raw) = env::var(key) else {
            return Self::default();
        };
        let map: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&raw).expect("expected field mapping");
        let mut names = std::collections::HashSet::new();
        assert!(
            !map.is_empty()
                && map.iter().all(|(k, v)| allowed.contains(&k.as_str())
                    && !v.trim().is_empty()
                    && names.insert(v)),
            "invalid {key}"
        );
        Self(Some(map))
    }
    fn includes(&self, key: &str) -> bool {
        self.0.as_ref().is_none_or(|map| map.contains_key(key))
    }

    fn apply(&self, mut event: Value) -> Value {
        let Some(map) = &self.0 else { return event };
        Value::Object(
            map.iter()
                .map(|(key, name)| (name.clone(), event[key].take()))
                .collect(),
        )
    }
}

// Keep blocking pipe writes off Tokio, including its blocking pool, which
// runtime shutdown would otherwise wait for indefinitely.
fn writer<T: AsRef<str> + Send + 'static>(
    mut out: impl Write + Send + 'static,
) -> (SyncSender<T>, tokio::sync::oneshot::Receiver<()>) {
    let (tx, rx) = sync_channel::<T>(256);
    let (done, drained) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        for line in rx {
            if out.write_all(line.as_ref().as_bytes()).is_err() {
                break;
            }
        }
        let _ = done.send(());
    });
    (tx, drained)
}

pub struct Writers {
    stdout: SyncSender<String>,
    stderr: SyncSender<&'static str>,
}

pub fn writers() -> (Writers, impl Future<Output = ()>) {
    let (stdout, logs) = writer(std::io::stdout());
    let (stderr, errors) = writer(std::io::stderr());
    (Writers { stdout, stderr }, async move {
        let _ = tokio::join!(logs, errors);
    })
}

fn diagnostic(stderr: Option<&SyncSender<&'static str>>, line: &'static str) {
    if let Some(stderr) = stderr {
        let _ = stderr.try_send(line);
    } else {
        eprint!("{line}");
    }
}

enum Payload {
    Ready(Value),
    LargeCapture(Box<dyn FnOnce() -> Value + Send>),
}

pub struct Export {
    writers: Option<Writers>,
    hop: String,
    access_fields: Fields,
    capture_fields: Arc<Fields>,
    offload_captures: bool,
    client: Client,
    metrics: Option<Url>,
    logs: Option<Url>,
    pub capture: Option<Url>,
    slots: Arc<Semaphore>,
    capture_slots: Option<Arc<Semaphore>>,
    log_slots: Option<Arc<Semaphore>>,
    metrics_slots: Option<Arc<Semaphore>>,
    connections: Arc<Semaphore>,
    stop_reading: Arc<tokio::sync::Notify>,
}

fn endpoint(key: &str) -> Option<Url> {
    env::var_os(key).map(|_| url(key))
}

fn sublimit(key: &str) -> Option<Arc<Semaphore>> {
    env::var(key).ok().map(|raw| {
        let limit = raw
            .parse::<std::num::NonZeroUsize>()
            .unwrap_or_else(|_| panic!("{key} must be a positive integer"));
        Arc::new(Semaphore::new(limit.get()))
    })
}

impl Export {
    pub fn new(writers: Option<Writers>) -> Self {
        let limit = number("MAX_EXPORTS", 32);
        Self {
            writers,
            hop: setting("PROXY_NAME", "edge"),
            access_fields: Fields::read(
                "LOG_FIELDS",
                &[
                    "route",
                    "upstream",
                    "shadow",
                    "status",
                    "duration_ms",
                    "hop",
                ],
            ),
            offload_captures: setting("OFFLOAD_LARGE_CAPTURES", "false")
                .parse()
                .expect("invalid OFFLOAD_LARGE_CAPTURES"),
            capture_fields: Arc::new(Fields::read(
                "CAPTURE_FIELDS",
                &[
                    "request_id",
                    "hop",
                    "version",
                    "upstream",
                    "method",
                    "target",
                    "request_type",
                    "request_base64",
                    "status",
                    "response_type",
                    "response_base64",
                ],
            )),
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
            metrics: endpoint("OTEL_EXPORTER_OTLP_ENDPOINT").map(|u| {
                Url::parse(&format!("{}/v1/metrics", u.as_str().trim_end_matches('/'))).unwrap()
            }),
            logs: endpoint("FLUENT_BIT_URL"),
            capture: endpoint("CAPTURE_URL"),
            slots: Arc::new(Semaphore::new(limit)),
            metrics_slots: sublimit("MAX_OTLP_EXPORTS"),
            capture_slots: sublimit("MAX_CAPTURE_EXPORTS"),
            log_slots: sublimit("MAX_LOG_EXPORTS"),
            connections: Arc::new(Semaphore::new(limit)),
            stop_reading: Arc::default(),
        }
    }

    // Create before serving, when all permits are free. Retain only the
    // semaphore so the drain cannot keep App or the log writers alive.
    pub fn shutdown_drain(&self) -> impl Future<Output = ()> + use<> {
        let slots = self.slots.clone();
        let limit = u32::try_from(slots.available_permits())
            .expect("MAX_EXPORTS must fit in u32 for shutdown drain");
        async move {
            // Tokio queues this acquisition ahead of new try_acquire calls.
            let _ = slots.acquire_many(limit).await;
        }
    }

    fn post_log(&self, target: &Option<Url>, build: impl FnOnce() -> Value) {
        self.post_payload(target, self.log_slots.as_ref(), || Payload::Ready(build()));
    }

    fn post_metrics(&self, target: &Option<Url>, build: impl FnOnce() -> Value) {
        self.post_payload(target, self.metrics_slots.as_ref(), || {
            Payload::Ready(build())
        });
    }

    fn post_payload(
        &self,
        target: &Option<Url>,
        sublimit: Option<&Arc<Semaphore>>,
        build: impl FnOnce() -> Payload,
    ) {
        let Some(url) = target.clone() else { return };
        let stderr = self.writers.as_ref().map(|w| &w.stderr);
        let Ok(sink_slot) = sublimit
            .map(|slots| slots.clone().try_acquire_owned())
            .transpose()
        else {
            diagnostic(stderr, "export capacity exhausted\n");
            return;
        };
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            diagnostic(stderr, "export capacity exhausted\n");
            return;
        };
        let stderr = stderr.cloned();
        let payload = build();
        let client = self.client.clone();
        let connections = self.connections.clone();
        let stop_reading = self.stop_reading.clone();
        tokio::spawn(async move {
            let (request, slot, sink_slot) = match payload {
                Payload::Ready(data) => (client.post(url).json(&data), slot, sink_slot),
                Payload::LargeCapture(encode) => {
                    // Keep admission with the work even if this task is cancelled.
                    let prepare = move || (client.post(url).json(&encode()), slot, sink_slot);
                    let Ok(prepared) = tokio::task::spawn_blocking(prepare).await else {
                        diagnostic(stderr.as_ref(), "export failed\n");
                        return;
                    };
                    prepared
                }
            };
            // Acknowledgements may borrow idle capacity, but a new delivery
            // takes priority. Keep the connection permit until the body drops.
            let _connection = match connections.try_acquire() {
                Ok(permit) => permit,
                Err(_) => {
                    stop_reading.notify_waiters();
                    connections.acquire().await.unwrap()
                }
            };
            let Ok(mut response) = request.send().await else {
                diagnostic(stderr.as_ref(), "export failed\n");
                return;
            };
            if !response.status().is_success() {
                diagnostic(stderr.as_ref(), "export failed\n");
                return;
            }
            const ACK_LIMIT: u64 = 4096;
            let reusable = match response.content_length() {
                Some(length) => (1..=ACK_LIMIT).contains(&length),
                None => {
                    response.version() == reqwest::Version::HTTP_11
                        && response
                            .headers()
                            .get(reqwest::header::TRANSFER_ENCODING)
                            .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"chunked"))
                }
            };
            if reusable {
                // Register before releasing admission so a replacement POST
                // cannot miss this read. Share one deadline across all chunks.
                let cancelled = stop_reading.notified();
                let deadline = tokio::time::sleep(Duration::from_millis(50));
                tokio::pin!(cancelled, deadline);
                drop(slot);
                drop(sink_slot);
                let mut remaining = ACK_LIMIT;
                while remaining > 0 {
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => break,
                        _ = &mut deadline => break,
                        chunk = response.chunk() => match chunk {
                            Ok(Some(bytes)) => remaining = remaining.saturating_sub(bytes.len() as u64),
                            _ => break,
                        }
                    }
                }
            }
        });
    }

    pub fn observe(
        &self,
        route: &str,
        access: switchyard_proxy::Filter,
        index: usize,
        shadow: bool,
        status: u16,
        start: std::time::Instant,
    ) {
        let ms = start.elapsed().as_secs_f64() * 1000.;
        let service = ["A", "B"][index];
        let event = json!({"hop":self.hop,"route":route,"upstream":service,"shadow":shadow,"status":status,"duration_ms":ms});
        if access.allows(status, rand::random_range(0..100)) {
            let event = self.access_fields.apply(event);
            if let Some(writers) = &self.writers {
                // Drop the newest stdout line on saturation or disconnection.
                let _ = writers.stdout.try_send(format!("{event}\n"));
            } else {
                println!("{event}");
            }
            self.post_log(&self.logs, || event);
        }
        if self.metrics.is_none() {
            return;
        }
        self.post_metrics(&self.metrics, || {
            let attrs: Vec<_> = [
                ("hop", self.hop.clone()),
                ("route", route.to_owned()),
                ("upstream", service.into()),
                ("shadow", shadow.to_string()),
                ("status", status.to_string()),
            ]
            .into_iter()
            .map(|(k, v)| json!({"key":k,"value":{"stringValue":v}}))
            .collect();
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let point = json!({"attributes":attrs,"timeUnixNano":now.to_string(),"startTimeUnixNano":now.saturating_sub(start.elapsed().as_nanos()).to_string(),"count":"1","sum":ms,"bucketCounts":["1"]});
            json!({"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"switchyard-proxy"}}]},"scopeMetrics":[{"metrics":[{"name":"switchyard.upstream.duration","unit":"ms","histogram":{"aggregationTemporality":1,"dataPoints":[point]}}]}]}]})
        });
    }
}

// Keep only replay metadata while the response streams. A parsed header
// value can share the entire request buffer, so copy the content type.
pub(super) struct RecordedRequest {
    method: axum::http::Method,
    target: String,
    request_id: axum::http::HeaderValue,
    request_type: Option<String>,
    body: Bytes,
}

impl From<Call> for RecordedRequest {
    fn from(mut call: Call) -> Self {
        Self {
            method: call.method,
            target: call.target,
            request_id: call.headers.remove("x-request-id").unwrap(),
            request_type: content_type(&call.headers).map(str::to_owned),
            body: call.body,
        }
    }
}

impl Export {
    pub fn captures_request_body(&self) -> bool {
        self.capture_fields.includes("request_base64")
    }

    pub fn record(
        &self,
        mut call: RecordedRequest,
        index: usize,
        status: StatusCode,
        headers: HeaderMap,
        body: Vec<u8>,
    ) {
        // At 1 MiB, handing work to the blocking pool delayed collector delivery.
        const OFFLOAD_BYTES: usize = 2 * 1024 * 1024;
        let keep_request = self.captures_request_body();
        if !keep_request {
            // Gateway errors bypass capture_stream.
            call.body = Bytes::new();
        }
        let offload =
            self.offload_captures && body.len().saturating_add(call.body.len()) >= OFFLOAD_BYTES;
        self.post_payload(&self.capture, self.capture_slots.as_ref(), || {
            let fields = self.capture_fields.clone();
            let hop = self.hop.clone();
            let encode = move || fields.apply(json!({
                "request_id":call.request_id.to_str().unwrap(),"hop":hop,"version":1,"upstream":(["A","B"][index]),"method":call.method.as_str(),
                "target":call.target,"request_type":call.request_type,
                "request_base64":keep_request.then(|| STANDARD.encode(&call.body)),"status":status.as_u16(),
                "response_type":content_type(&headers),"response_base64":fields.includes("response_base64").then(|| STANDARD.encode(body))
            }));
            if offload {
                Payload::LargeCapture(Box::new(encode))
            } else {
                Payload::Ready(encode())
            }
        });
    }
}
fn content_type(headers: &HeaderMap) -> Option<&str> {
    headers.get("content-type").and_then(|v| v.to_str().ok())
}

pub fn capture_stream(
    mut res: reqwest::Response,
    app: Arc<App>,
    mut call: Call,
    index: usize,
    slot: tokio::sync::OwnedSemaphorePermit,
) -> Body {
    let status = res.status();
    let fields = &app.export.capture_fields;
    if !app.export.captures_request_body() {
        call.body = Bytes::new();
    }
    let call = RecordedRequest::from(call);
    let keep_response = fields.includes("response_base64");
    // Hyper can stop polling as soon as the declared byte count is sent.
    // Use the decoded body size hint (zero for HEAD), not the raw header.
    let length = res.content_length();
    // The downstream response already owns its headers. Keep this map only
    // while the recording is eligible, so overflow releases it with the buffer.
    let headers = std::mem::take(res.headers_mut());
    if length == Some(0) {
        app.export.record(call, index, status, headers, Vec::new());
        return Body::empty();
    }
    // All recordings must fit the limit, even when the response bytes are omitted.
    // Overflow drops the permit with the buffer while forwarding continues.
    let state = (res, Some((app.limit, Vec::new(), call, headers, slot)), app);
    Body::from_stream(futures_util::stream::unfold(
        state,
        move |(mut res, mut data, app)| async move {
            match res.chunk().await {
                Ok(Some(chunk)) => {
                    if let Some((mut remaining, mut buf, call, headers, slot)) = data.take()
                        && chunk.len() <= remaining
                    {
                        remaining -= chunk.len();
                        if keep_response {
                            buf.extend_from_slice(&chunk);
                        }
                        if length == Some((app.limit - remaining) as u64) {
                            app.export.record(call, index, status, headers, buf);
                        } else {
                            data = Some((remaining, buf, call, headers, slot));
                        }
                    }
                    Some((Ok(chunk), (res, data, app)))
                }
                Ok(None) => {
                    if let Some((_, buf, call, headers, _slot)) = data {
                        app.export.record(call, index, status, headers, buf);
                    }
                    None
                }
                Err(e) => Some((Err(e), (res, None, app))),
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_export_skips_payload_construction() {
        let mut export = Export::new(None);
        export.slots = Arc::new(Semaphore::new(1));
        let _held = export.slots.try_acquire().unwrap();
        let target = Some(Url::parse("http://localhost/capture").unwrap());
        export.post_payload(&target, None, || {
            panic!("built a payload without an export slot")
        });
    }

    #[test]
    fn saturated_metrics_skips_payload_construction_and_keeps_global_slot() {
        let mut export = Export::new(None);
        export.metrics_slots = Some(Arc::new(Semaphore::new(1)));
        let _held = export
            .metrics_slots
            .as_ref()
            .unwrap()
            .try_acquire()
            .unwrap();
        let target = Some(Url::parse("http://localhost/v1/metrics").unwrap());
        let before = export.slots.available_permits();
        export.post_metrics(&target, || {
            panic!("built a metric payload without a metrics slot")
        });
        assert_eq!(export.slots.available_permits(), before);
    }

    #[test]
    fn global_ceiling_still_rejects_metrics_below_metrics_sublimit() {
        let mut export = Export::new(None);
        export.metrics_slots = Some(Arc::new(Semaphore::new(2)));
        export.slots = Arc::new(Semaphore::new(1));
        let _held = export.slots.try_acquire().unwrap();
        let target = Some(Url::parse("http://localhost/v1/metrics").unwrap());
        export.post_metrics(&target, || {
            panic!("built a metric payload without a global slot")
        });
        assert_eq!(
            export.metrics_slots.as_ref().unwrap().available_permits(),
            2
        );
    }

    #[test]
    fn sublimits_are_unset_by_default() {
        let export = Export::new(None);
        assert!(export.metrics_slots.is_none());
        assert!(export.log_slots.is_none());
        assert!(export.capture_slots.is_none());
    }

    #[test]
    fn global_rejection_returns_log_permit() {
        let mut export = Export::new(None);
        let logs = Arc::new(Semaphore::new(1));
        export.log_slots = Some(logs.clone());
        export.slots = Arc::new(Semaphore::new(1));
        let _held = export.slots.try_acquire().unwrap();
        let target = Some(Url::parse("http://localhost/logs").unwrap());
        export.post_log(&target, || panic!("built a log without a global slot"));
        assert_eq!(logs.available_permits(), 1);
    }

    #[tokio::test]
    async fn failed_metric_export_releases_sublimit_and_global_permits() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        let mut export = Export::new(None);
        export.metrics_slots = Some(Arc::new(Semaphore::new(1)));
        export.slots = Arc::new(Semaphore::new(1));
        let target = Some(Url::parse(&format!("http://{addr}/v1/metrics")).unwrap());
        export.post_metrics(&target, || json!({"resourceMetrics":[]}));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while export.slots.available_permits() != 1
            || export.metrics_slots.as_ref().unwrap().available_permits() != 1
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "failed export leaked permits"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        server.abort();
    }
}
