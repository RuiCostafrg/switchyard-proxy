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

pub struct Export {
    writers: Option<Writers>,
    hop: String,
    access_fields: Fields,
    capture_fields: Fields,
    client: Client,
    metrics: Option<Url>,
    logs: Option<Url>,
    pub capture: Option<Url>,
    slots: Arc<Semaphore>,
    connections: Arc<Semaphore>,
    stop_reading: Arc<tokio::sync::Notify>,
}

fn endpoint(key: &str) -> Option<Url> {
    env::var_os(key).map(|_| url(key))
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
            capture_fields: Fields::read(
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
            ),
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
            connections: Arc::new(Semaphore::new(limit)),
            stop_reading: Arc::default(),
        }
    }

    fn post(&self, target: &Option<Url>, build: impl FnOnce() -> Value) {
        let Some(url) = target.clone() else { return };
        let stderr = self.writers.as_ref().map(|w| &w.stderr);
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            diagnostic(stderr, "export capacity exhausted\n");
            return;
        };
        let stderr = stderr.cloned();
        let data = build();
        let client = self.client.clone();
        let connections = self.connections.clone();
        let stop_reading = self.stop_reading.clone();
        tokio::spawn(async move {
            // Acknowledgements may borrow idle capacity, but a new delivery
            // takes priority. Keep the connection permit until the body drops.
            let _connection = match connections.try_acquire() {
                Ok(permit) => permit,
                Err(_) => {
                    stop_reading.notify_waiters();
                    connections.acquire().await.unwrap()
                }
            };
            let Ok(mut response) = client.post(url).json(&data).send().await else {
                diagnostic(stderr.as_ref(), "export failed\n");
                return;
            };
            if !response.status().is_success() {
                diagnostic(stderr.as_ref(), "export failed\n");
                return;
            }
            // Only drain small, known-length acknowledgements. Register before
            // releasing admission so a replacement POST cannot miss this read.
            if matches!(response.content_length(), Some(1..=4096)) {
                let cancelled = stop_reading.notified();
                drop(slot);
                drop(data);
                tokio::select! {
                    _ = cancelled => {}
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    _ = async { while let Ok(Some(_)) = response.chunk().await {} } => {}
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
            self.post(&self.logs, || event);
        }
        if self.metrics.is_none() {
            return;
        }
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
        self.post(&self.metrics, || json!({"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"switchyard-proxy"}}]},"scopeMetrics":[{"metrics":[{"name":"switchyard.upstream.duration","unit":"ms","histogram":{"aggregationTemporality":1,"dataPoints":[point]}}]}]}]}));
    }
}

impl Export {
    pub fn captures_request_body(&self) -> bool {
        self.capture_fields.includes("request_base64")
    }

    pub fn record(
        &self,
        call: &Call,
        index: usize,
        status: StatusCode,
        headers: &HeaderMap,
        body: &[u8],
    ) {
        self.post(
            &self.capture,
            || self.capture_fields.apply(json!({
                "request_id":call.headers["x-request-id"].to_str().unwrap(),"hop":self.hop,"version":1,"upstream":(["A","B"][index]),"method":call.method.as_str(),
                "target":call.target,"request_type":content_type(&call.headers),
                "request_base64":self.captures_request_body().then(|| STANDARD.encode(&call.body)),"status":status.as_u16(),
                "response_type":content_type(headers),"response_base64":self.capture_fields.includes("response_base64").then(|| STANDARD.encode(body))
            })),
        );
    }
}
fn content_type(headers: &HeaderMap) -> Option<&str> {
    headers.get("content-type").and_then(|v| v.to_str().ok())
}

pub fn capture_stream(
    res: reqwest::Response,
    app: Arc<App>,
    mut call: Call,
    index: usize,
    slot: tokio::sync::OwnedSemaphorePermit,
) -> Body {
    let headers = res.headers().clone();
    let status = res.status();
    let fields = &app.export.capture_fields;
    if !app.export.captures_request_body() {
        call.body = Bytes::new();
    }
    let keep_response = fields.includes("response_base64");
    // Hyper can stop polling as soon as the declared byte count is sent.
    // Use the decoded body size hint (zero for HEAD), not the raw header.
    let length = res.content_length();
    if length == Some(0) {
        app.export.record(&call, index, status, &headers, &[]);
        return Body::empty();
    }
    // All recordings must fit the limit, even when the response bytes are omitted.
    let state = (res, Some((app.limit, Vec::new())), app, call, slot);
    Body::from_stream(futures_util::stream::unfold(
        state,
        move |(mut res, mut data, app, call, slot)| {
            let headers = headers.clone();
            async move {
                match res.chunk().await {
                    Ok(Some(chunk)) => {
                        if let Some((remaining, buf)) = &mut data {
                            if chunk.len() <= *remaining {
                                *remaining -= chunk.len();
                                if keep_response {
                                    buf.extend_from_slice(&chunk);
                                }
                                if length == Some((app.limit - *remaining) as u64) {
                                    app.export.record(&call, index, status, &headers, buf);
                                    data = None;
                                }
                            } else {
                                data = None;
                            }
                        }
                        Some((Ok(chunk), (res, data, app, call, slot)))
                    }
                    Ok(None) => {
                        if let Some((_, buf)) = data {
                            app.export.record(&call, index, status, &headers, &buf);
                        }
                        None
                    }
                    Err(e) => Some((Err(e), (res, None, app, call, slot))),
                }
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
        export.post(&target, || panic!("built a payload without an export slot"));
    }
}
