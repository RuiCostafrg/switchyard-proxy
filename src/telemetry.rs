use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::io::Write;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::{SystemTime, UNIX_EPOCH};
use switchyard_proxy::compare::Reply;
use tokio::sync::{Notify, OwnedSemaphorePermit, mpsc};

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

type Permits = (OwnedSemaphorePermit, Option<OwnedSemaphorePermit>);

fn try_admit(slots: &Arc<Semaphore>, sublimit: Option<&Arc<Semaphore>>) -> Option<Permits> {
    let sink_slot = match sublimit {
        Some(limit) => Some(limit.clone().try_acquire_owned().ok()?),
        None => None,
    };
    let slot = slots.clone().try_acquire_owned().ok()?;
    Some((slot, sink_slot))
}

// Only the batch worker may wait. Take the sink sublimit first so a waiting
// batch never holds a global exhaust slot while the sink is full.
async fn admit(slots: &Arc<Semaphore>, sublimit: Option<&Arc<Semaphore>>) -> Permits {
    let sink_slot = match sublimit {
        Some(limit) => Some(limit.clone().acquire_owned().await.unwrap()),
        None => None,
    };
    let slot = slots.clone().acquire_owned().await.unwrap();
    (slot, sink_slot)
}

fn spawn_delivery(
    client: Client,
    url: Url,
    payload: Payload,
    permits: Permits,
    connections: Arc<Semaphore>,
    stop_reading: Arc<Notify>,
    stderr: Option<SyncSender<&'static str>>,
) {
    tokio::spawn(async move {
        let (request, permits) = match payload {
            Payload::Ready(data) => (client.post(url).json(&data), permits),
            Payload::LargeCapture(encode) => {
                // Keep admission with the work even if this task is cancelled.
                let prepare = move || (client.post(url).json(&encode()), permits);
                match tokio::task::spawn_blocking(prepare).await {
                    Ok(prepared) => prepared,
                    Err(_) => {
                        diagnostic(stderr.as_ref(), "export failed\n");
                        return;
                    }
                }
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
            drop(permits);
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

fn metric_payload(durations: Vec<Value>, comparisons: Vec<Value>) -> Value {
    let mut metrics = Vec::new();
    if !durations.is_empty() {
        metrics.push(json!({"name":"switchyard.upstream.duration","unit":"ms","histogram":{"aggregationTemporality":1,"dataPoints":durations}}));
    }
    if !comparisons.is_empty() {
        metrics.push(json!({"name":"switchyard.comparisons","sum":{"aggregationTemporality":1,"isMonotonic":true,"dataPoints":comparisons}}));
    }
    json!({"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"switchyard-proxy"}}]},"scopeMetrics":[{"metrics":metrics}]}]})
}

fn count_point(attributes: &Value, start_ns: &Value, end_ns: &Value, count: &Value) -> Value {
    json!({"attributes":attributes,"startTimeUnixNano":start_ns,"timeUnixNano":end_ns,"asInt":count})
}

fn string_attributes<const N: usize>(pairs: [(&str, String); N]) -> Vec<Value> {
    pairs
        .into_iter()
        .map(|(k, v)| json!({"key":k,"value":{"stringValue":v}}))
        .collect()
}

struct QueuedPoint {
    comparison: bool,
    attributes: Vec<Value>,
    sum: f64,
}

fn aggregate_points(observations: Vec<QueuedPoint>, start_ns: u128, end_ns: u128) -> Vec<Value> {
    // metric_attributes emits a fixed key order. Borrow those labels for
    // lookup and keep the output in first-observation order.
    let mut indices = std::collections::HashMap::new();
    let mut groups: Vec<(&[Value], u64, f64)> = Vec::new();
    for observation in &observations {
        let attributes = observation.attributes.as_slice();
        // A single busy route often fills the entire batch.
        if let Some((_, count, sum)) = groups.first_mut().filter(|g| g.0 == attributes) {
            *count += 1;
            *sum += observation.sum;
            continue;
        }
        let index = *indices.entry(attributes).or_insert_with(|| {
            groups.push((attributes, 0, 0.0));
            groups.len() - 1
        });
        let (_, count, sum) = &mut groups[index];
        *count += 1;
        *sum += observation.sum;
    }
    groups
        .into_iter()
        .map(|(attributes, count, sum)| {
            json!({
                "attributes": attributes,
                "timeUnixNano": end_ns.to_string(),
                "startTimeUnixNano": start_ns.to_string(),
                "count": count.to_string(),
                "sum": sum,
                "bucketCounts": [count.to_string()],
            })
        })
        .collect()
}

type Queued<T> = (tokio::time::Instant, T);

struct Batcher<T> {
    sender: std::sync::Mutex<Option<mpsc::Sender<Queued<T>>>>,
    worker: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<T: Send + 'static> Batcher<T> {
    fn spawn(
        export: &Export,
        target: &Option<Url>,
        sink_slots: &Option<Arc<Semaphore>>,
        size_key: &str,
        delay_key: &str,
        encode: impl FnMut(Vec<T>) -> Value + Send + 'static,
    ) -> Option<Arc<Self>> {
        let max_items = positive_env(size_key)?.get();
        let url = target.clone()?;
        // Plain unit tests construct Export outside a runtime.
        tokio::runtime::Handle::try_current().ok()?;
        let delay = env::var(delay_key)
            .map(|value| timeout_ms(delay_key, &value))
            .unwrap_or(Duration::from_millis(50));
        let (sender, receiver) = mpsc::channel(max_items);
        let worker = tokio::spawn(
            BatchWorker {
                receiver,
                encode,
                url,
                max_items,
                delay,
                client: export.client.clone(),
                slots: export.slots.clone(),
                sink_slots: sink_slots.clone(),
                connections: export.connections.clone(),
                stop_reading: export.stop_reading.clone(),
                stderr: export.writers.as_ref().map(|w| w.stderr.clone()),
            }
            .run(),
        );
        Some(Arc::new(Self {
            sender: std::sync::Mutex::new(Some(sender)),
            worker: std::sync::Mutex::new(Some(worker)),
        }))
    }

    fn reserve(&self) -> Option<mpsc::OwnedPermit<Queued<T>>> {
        let sender = self.sender.lock().unwrap().as_ref()?.clone();
        sender.try_reserve_owned().ok()
    }

    fn stop(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.sender.lock().unwrap().take();
        self.worker.lock().unwrap().take()
    }
}

struct BatchWorker<T, F> {
    encode: F,
    receiver: mpsc::Receiver<Queued<T>>,
    url: Url,
    max_items: usize,
    delay: Duration,
    client: Client,
    slots: Arc<Semaphore>,
    sink_slots: Option<Arc<Semaphore>>,
    connections: Arc<Semaphore>,
    stop_reading: Arc<Notify>,
    stderr: Option<SyncSender<&'static str>>,
}

// Each OTLP worker owns one contiguous sequence of delta windows.
fn metric_encoder() -> impl FnMut(Vec<QueuedPoint>) -> Value {
    let started = std::time::Instant::now();
    let origin = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut start = origin;
    move |batch| {
        let now = origin.saturating_add(started.elapsed().as_nanos());
        let end = now.max(start.saturating_add(1));
        let (comparisons, durations) = batch.into_iter().partition(|p| p.comparison);
        let durations = aggregate_points(durations, start, end);
        let comparisons = aggregate_points(comparisons, start, end)
            .iter()
            .map(|p| {
                count_point(
                    &p["attributes"],
                    &p["startTimeUnixNano"],
                    &p["timeUnixNano"],
                    &p["count"],
                )
            })
            .collect();
        start = end;
        metric_payload(durations, comparisons)
    }
}

impl<T, F: FnMut(Vec<T>) -> Value> BatchWorker<T, F> {
    async fn run(mut self) {
        let mut batch = Vec::with_capacity(self.max_items);
        let mut deadline: Option<tokio::time::Instant> = None;
        loop {
            if !batch.is_empty()
                && (batch.len() >= self.max_items
                    || deadline.is_some_and(|expires| expires <= tokio::time::Instant::now()))
            {
                while batch.len() < self.max_items {
                    match self.receiver.try_recv() {
                        Ok((_, queued)) => batch.push(queued),
                        Err(_) => break,
                    }
                }
                self.flush(&mut batch).await;
                deadline = None;
                continue;
            }
            let item = match deadline {
                Some(expires) => {
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(expires) => {
                            self.flush(&mut batch).await;
                            deadline = None;
                            continue;
                        }
                        item = self.receiver.recv() => item,
                    }
                }
                None => self.receiver.recv().await,
            };
            let Some((at, queued)) = item else {
                self.flush(&mut batch).await;
                break;
            };
            let item_deadline = at + self.delay;
            deadline = Some(match deadline {
                Some(expires) => expires.min(item_deadline),
                None => item_deadline,
            });
            batch.push(queued);
        }
    }

    async fn flush(&mut self, batch: &mut Vec<T>) {
        if batch.is_empty() {
            return;
        }
        let permits = admit(&self.slots, self.sink_slots.as_ref()).await;
        let payload = (self.encode)(std::mem::take(batch));
        spawn_delivery(
            self.client.clone(),
            self.url.clone(),
            Payload::Ready(payload),
            permits,
            self.connections.clone(),
            self.stop_reading.clone(),
            self.stderr.clone(),
        );
    }
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(worker) = self.0.take() {
            worker.abort();
        }
    }
}

pub struct Export {
    writers: Option<Writers>,
    hop: String,
    access_fields: Fields,
    mismatch_fields: Fields,
    capture_fields: Arc<Fields>,
    capture_headers: Arc<Vec<String>>,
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
    metrics_batcher: Option<Arc<Batcher<QueuedPoint>>>,
    log_batcher: Option<Arc<Batcher<Value>>>,
}

fn endpoint(key: &str) -> Option<Url> {
    env::var_os(key).map(|_| url(key))
}

fn positive_env(key: &str) -> Option<std::num::NonZeroUsize> {
    env::var(key).ok().map(|raw| {
        raw.parse::<std::num::NonZeroUsize>()
            .unwrap_or_else(|_| panic!("{key} must be a positive integer"))
    })
}

fn sublimit(key: &str) -> Option<Arc<Semaphore>> {
    positive_env(key).map(|limit| Arc::new(Semaphore::new(limit.get())))
}

impl Export {
    pub fn new(writers: Option<Writers>) -> Self {
        let limit = number("MAX_EXPORTS", 32);
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let metrics = endpoint("OTEL_EXPORTER_OTLP_ENDPOINT").map(|u| {
            Url::parse(&format!("{}/v1/metrics", u.as_str().trim_end_matches('/'))).unwrap()
        });
        let slots = Arc::new(Semaphore::new(limit));
        let metrics_slots = sublimit("MAX_OTLP_EXPORTS");
        let connections = Arc::new(Semaphore::new(limit));
        let stop_reading = Arc::new(Notify::new());
        let logs = endpoint("FLUENT_BIT_URL");
        let log_slots = sublimit("MAX_LOG_EXPORTS");
        let mut export = Self {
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
            mismatch_fields: Fields::read(
                "MISMATCH_FIELDS",
                &[
                    "event",
                    "hop",
                    "request_id",
                    "route",
                    "method",
                    "path",
                    "primary",
                    "shadow",
                    "primary_status",
                    "shadow_status",
                    "body_match",
                    "paths",
                    "paths_truncated",
                    "primary_base64",
                    "shadow_base64",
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
                    "recorded_at_ms",
                    "request_encoding",
                    "response_encoding",
                    "request_headers",
                    "response_headers",
                ],
            )),
            capture_headers: Arc::new(header_names(&setting("CAPTURE_HEADERS", "[]"))),
            client,
            metrics,
            logs,
            log_batcher: None,
            capture: endpoint("CAPTURE_URL"),
            slots,
            metrics_slots,
            capture_slots: sublimit("MAX_CAPTURE_EXPORTS"),
            log_slots,
            connections,
            stop_reading,
            metrics_batcher: None,
        };
        export.metrics_batcher = Batcher::spawn(
            &export,
            &export.metrics,
            &export.metrics_slots,
            "OTLP_BATCH_POINTS",
            "OTLP_BATCH_MS",
            metric_encoder(),
        );
        export.log_batcher = Batcher::spawn(
            &export,
            &export.logs,
            &export.log_slots,
            "LOG_BATCH_RECORDS",
            "LOG_BATCH_MS",
            Value::Array,
        );
        export
    }

    // Create before serving, when all permits are free.
    pub fn shutdown_drain(&self) -> impl Future<Output = ()> + use<> {
        let slots = self.slots.clone();
        let metrics = self.metrics_batcher.clone();
        let logs = self.log_batcher.clone();
        let limit = u32::try_from(slots.available_permits())
            .expect("MAX_EXPORTS must fit in u32 for shutdown drain");
        async move {
            // Close both queues before waiting so both partial batches can flush.
            let workers = [
                AbortOnDrop(metrics.and_then(|b| b.stop())),
                AbortOnDrop(logs.and_then(|b| b.stop())),
            ];
            for mut worker in workers {
                if let Some(handle) = worker.0.as_mut() {
                    let _ = handle.await;
                }
                worker.0 = None;
            }
            // Tokio queues this acquisition ahead of new try_acquire calls.
            let _ = slots.acquire_many(limit).await;
        }
    }

    fn post_log(&self, target: &Option<Url>, build: impl FnOnce() -> Value) {
        if let Some(batcher) = &self.log_batcher {
            if let Some(permit) = batcher.reserve() {
                drop(permit.send((tokio::time::Instant::now(), build())));
            } else {
                diagnostic(
                    self.writers.as_ref().map(|w| &w.stderr),
                    "export capacity exhausted\n",
                );
            }
            return;
        }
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
        let Some(permits) = try_admit(&self.slots, sublimit) else {
            diagnostic(stderr, "export capacity exhausted\n");
            return;
        };
        let stderr = stderr.cloned();
        let payload = build();
        spawn_delivery(
            self.client.clone(),
            url,
            payload,
            permits,
            self.connections.clone(),
            self.stop_reading.clone(),
            stderr,
        );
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
            self.log(self.access_fields.apply(event));
        }
        if self.metrics.is_none() {
            return;
        }
        if let Some(batcher) = &self.metrics_batcher {
            self.queue_point(batcher, || QueuedPoint {
                comparison: false,
                attributes: self.metric_attributes(route, service, shadow, status),
                sum: ms,
            });
            return;
        }
        self.post_metrics(&self.metrics, || {
            let point = self.metric_point(route, service, shadow, status, start, ms);
            metric_payload(vec![point], Vec::new())
        });
    }

    fn log(&self, event: Value) {
        if let Some(writers) = &self.writers {
            // Drop the newest stdout line on saturation or disconnection.
            let _ = writers.stdout.try_send(format!("{event}\n"));
        } else {
            println!("{event}");
        }
        self.post_log(&self.logs, || event);
    }

    fn queue_point(&self, batcher: &Batcher<QueuedPoint>, build: impl FnOnce() -> QueuedPoint) {
        let Some(permit) = batcher.reserve() else {
            let stderr = self.writers.as_ref().map(|w| &w.stderr);
            diagnostic(stderr, "export capacity exhausted\n");
            return;
        };
        drop(permit.send((tokio::time::Instant::now(), build())));
    }

    /// Count a comparison and log it when the responses differ.
    pub fn compared(
        &self,
        exchange: &comparison::Exchange,
        outcome: &Outcome,
        replies: Option<(&Reply, &Reply)>,
    ) {
        let primary = ["A", "B"][exchange.primary];
        let (result, reason) = match outcome {
            Outcome::Match => ("match", "none"),
            Outcome::Skipped(reason) => ("skipped", *reason),
            Outcome::Mismatch { body_match, .. } => {
                let same_status = replies.is_some_and(|(a, b)| a.status == b.status);
                let reason = match (same_status, body_match) {
                    (true, _) => "body",
                    (false, Some(false)) => "status_and_body",
                    (false, _) => "status",
                };
                ("mismatch", reason)
            }
        };
        if let (
            Outcome::Mismatch {
                body_match,
                paths,
                truncated,
            },
            Some((a, b)),
        ) = (outcome, replies)
        {
            let mut event = json!({
                "event":"response_mismatch","hop":self.hop,"request_id":exchange.request_id,
                "route":exchange.route,"method":exchange.method,"path":exchange.path,
                "primary":primary,"shadow":(["B","A"][exchange.primary]),
                "primary_status":a.status,"shadow_status":b.status,
                "body_match":body_match,"paths":paths,"paths_truncated":truncated
            });
            // Bodies can hold personal data. Send them only when named.
            for (key, reply) in [("primary_base64", a), ("shadow_base64", b)] {
                if self.mismatch_fields.0.is_some() && self.mismatch_fields.includes(key) {
                    event[key] = json!(reply.body.as_ref().map(|body| STANDARD.encode(body)));
                }
            }
            self.log(self.mismatch_fields.apply(event));
        }
        if self.metrics.is_none() {
            return;
        }
        let attributes = || {
            string_attributes([
                ("hop", self.hop.clone()),
                ("route", exchange.route.clone()),
                ("primary", primary.to_owned()),
                ("result", result.to_owned()),
                ("reason", reason.to_owned()),
            ])
        };
        if let Some(batcher) = &self.metrics_batcher {
            self.queue_point(batcher, || QueuedPoint {
                comparison: true,
                attributes: attributes(),
                sum: 0.,
            });
            return;
        }
        self.post_metrics(&self.metrics, || {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let point = count_point(
                &json!(attributes()),
                &json!(now.saturating_sub(1).to_string()),
                &json!(now.to_string()),
                &json!("1"),
            );
            metric_payload(Vec::new(), vec![point])
        });
    }

    fn metric_attributes(
        &self,
        route: &str,
        service: &str,
        shadow: bool,
        status: u16,
    ) -> Vec<Value> {
        string_attributes([
            ("hop", self.hop.clone()),
            ("route", route.to_owned()),
            ("upstream", service.to_owned()),
            ("shadow", shadow.to_string()),
            ("status", status.to_string()),
        ])
    }

    fn metric_point(
        &self,
        route: &str,
        service: &str,
        shadow: bool,
        status: u16,
        start: std::time::Instant,
        ms: f64,
    ) -> Value {
        let attrs = self.metric_attributes(route, service, shadow, status);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        json!({"attributes":attrs,"timeUnixNano":now.to_string(),"startTimeUnixNano":now.saturating_sub(start.elapsed().as_nanos()).to_string(),"count":"1","sum":ms,"bucketCounts":["1"]})
    }
}

/// Header names to record. Credentials are refused, so a typo in a deployment
/// cannot start storing them.
fn header_names(raw: &str) -> Vec<String> {
    let names: Vec<String> =
        serde_json::from_str(raw).expect("CAPTURE_HEADERS must be a JSON array of names");
    let names: std::collections::BTreeSet<String> = names
        .into_iter()
        .map(|name| {
            let name = name
                .parse::<axum::http::HeaderName>()
                .expect("invalid name in CAPTURE_HEADERS");
            assert!(
                ![
                    "authorization",
                    "proxy-authorization",
                    "cookie",
                    "set-cookie"
                ]
                .contains(&name.as_str()),
                "CAPTURE_HEADERS cannot include {name}"
            );
            name.to_string()
        })
        .collect();
    names.into_iter().collect()
}

/// Selected headers as `[name, value]` pairs, which keeps repeated headers.
/// A missing header has a null value, so replay notices when one is added.
fn selected(names: &[String], headers: &HeaderMap) -> Value {
    names
        .iter()
        .flat_map(|name| {
            let values = headers.get_all(name).iter();
            let pairs = values.map(|v| json!([name, String::from_utf8_lossy(v.as_bytes())]));
            let absent = (!headers.contains_key(name)).then(|| json!([name, null]));
            pairs.chain(absent).collect::<Vec<_>>()
        })
        .collect()
}

// Keep only replay metadata while the response streams. A parsed header
// value can share the entire request buffer, so copy the content type.
pub(super) struct RecordedRequest {
    method: axum::http::Method,
    target: String,
    request_id: axum::http::HeaderValue,
    request_type: Option<String>,
    request_encoding: Option<String>,
    headers: Value,
    received_ms: u64,
    body: Bytes,
}

impl Export {
    pub fn recorded(&self, mut call: Call) -> RecordedRequest {
        RecordedRequest {
            headers: selected(&self.capture_headers, &call.headers),
            request_type: text(&call.headers, "content-type").map(str::to_owned),
            request_encoding: text(&call.headers, "content-encoding").map(str::to_owned),
            received_ms: call
                .received
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            method: call.method,
            target: call.target,
            request_id: call.headers.remove("x-request-id").unwrap(),
            body: call.body,
        }
    }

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
            let names = self.capture_headers.clone();
            let encode = move || fields.apply(json!({
                "request_id":call.request_id.to_str().unwrap(),"hop":hop,"version":1,"upstream":(["A","B"][index]),"method":call.method.as_str(),
                "target":call.target,"request_type":call.request_type,
                "request_base64":keep_request.then(|| STANDARD.encode(&call.body)),"status":status.as_u16(),
                "recorded_at_ms":call.received_ms,"request_encoding":call.request_encoding,"request_headers":call.headers,
                "response_encoding":text(&headers, "content-encoding"),"response_headers":selected(&names, &headers),
                "response_type":text(&headers, "content-type"),"response_base64":fields.includes("response_base64").then(|| STANDARD.encode(body))
            }));
            if offload {
                Payload::LargeCapture(Box::new(encode))
            } else {
                Payload::Ready(encode())
            }
        });
    }
}
fn text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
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
    let call = app.export.recorded(call);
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
    use axum::http::HeaderValue;

    #[test]
    fn capture_headers_normalize_names_and_keep_repeats() {
        let names = header_names(r#"["X-Tag","Location","x-tag"]"#);
        assert_eq!(names, ["location", "x-tag"]);
        let mut headers = HeaderMap::new();
        headers.append("x-tag", "1".parse().unwrap());
        headers.append("x-tag", HeaderValue::from_bytes("é".as_bytes()).unwrap());
        headers.append("x-other", "3".parse().unwrap());
        assert_eq!(
            selected(&names, &headers),
            json!([["location", null], ["x-tag", "1"], ["x-tag", "é"]])
        );
    }

    #[test]
    #[should_panic(expected = "CAPTURE_HEADERS cannot include set-cookie")]
    fn capture_headers_refuse_credentials() {
        header_names(r#"["Set-Cookie"]"#);
    }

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
    fn explicit_release_frees_global_and_sublimit_permits_immediately() {
        let slots = Arc::new(Semaphore::new(1));
        let sink = Arc::new(Semaphore::new(1));
        let permits = try_admit(&slots, Some(&sink)).unwrap();
        assert_eq!(slots.available_permits(), 0);
        assert_eq!(sink.available_permits(), 0);
        drop(permits);
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(sink.available_permits(), 1);
    }

    #[tokio::test]
    async fn waiting_batch_admission_takes_sublimit_before_global_slot() {
        let slots = Arc::new(Semaphore::new(1));
        let sink = Arc::new(Semaphore::new(1));
        let held = sink.clone().try_acquire_owned().unwrap();
        let waiter = {
            let slots = slots.clone();
            let sink = sink.clone();
            tokio::spawn(async move { admit(&slots, Some(&sink)).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(slots.available_permits(), 1);
        drop(held);
        let (slot, sink_slot) = waiter.await.unwrap();
        assert_eq!(slots.available_permits(), 0);
        assert!(sink_slot.is_some());
        drop((slot, sink_slot));
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(sink.available_permits(), 1);
    }

    #[test]
    fn batch_aggregates_identical_attributes_and_keeps_distinct_labels() {
        let export = Export::new(None);
        let first = export.metric_attributes("/a", "A", false, 200);
        let second = export.metric_attributes("/b", "A", false, 200);
        let points = aggregate_points(
            vec![
                QueuedPoint {
                    comparison: false,
                    attributes: first.clone(),
                    sum: 1.25,
                },
                QueuedPoint {
                    comparison: false,
                    attributes: second.clone(),
                    sum: 2.5,
                },
                QueuedPoint {
                    comparison: false,
                    attributes: first.clone(),
                    sum: 3.5,
                },
                QueuedPoint {
                    comparison: false,
                    attributes: second.clone(),
                    sum: 0.5,
                },
            ],
            100,
            200,
        );
        assert_eq!(points.len(), 2);
        assert_eq!(points[0]["attributes"], json!(first));
        assert_eq!(points[0]["startTimeUnixNano"], "100");
        assert_eq!(points[0]["timeUnixNano"], "200");
        assert_eq!(points[0]["count"], "2");
        assert_eq!(points[0]["sum"], 4.75);
        assert_eq!(points[0]["bucketCounts"], json!(["2"]));
        assert_eq!(points[1]["attributes"], json!(second));
        assert_eq!(points[1]["startTimeUnixNano"], "100");
        assert_eq!(points[1]["timeUnixNano"], "200");
        assert_eq!(points[1]["count"], "2");
        assert_eq!(points[1]["sum"], 3.0);
        assert_eq!(points[1]["bucketCounts"], json!(["2"]));
    }

    #[test]
    fn metric_payload_preserves_each_point_in_one_scope() {
        let export = Export::new(None);
        let start = std::time::Instant::now();
        let first = export.metric_point("/a", "A", false, 200, start, 1.5);
        let second = export.metric_point("/b", "B", true, 503, start, 2.5);
        let payload = metric_payload(vec![first.clone(), second.clone()], Vec::new());
        assert_eq!(payload["resourceMetrics"].as_array().unwrap().len(), 1);
        let scope = &payload["resourceMetrics"][0]["scopeMetrics"];
        assert_eq!(scope.as_array().unwrap().len(), 1);
        let metric = &scope[0]["metrics"][0];
        assert_eq!(metric["name"], "switchyard.upstream.duration");
        assert_eq!(metric["unit"], "ms");
        assert_eq!(metric["histogram"]["aggregationTemporality"], 1);
        assert_eq!(
            metric["histogram"]["dataPoints"].as_array().unwrap(),
            &[first, second]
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
