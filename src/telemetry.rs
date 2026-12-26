use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct Export {
    client: Client,
    metrics: Option<Url>,
    logs: Option<Url>,
    pub capture: Option<Url>,
    slots: Arc<Semaphore>,
}

fn endpoint(key: &str) -> Option<Url> {
    env::var_os(key).map(|_| url(key))
}

impl Export {
    pub fn new() -> Self {
        Self {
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
            slots: Arc::new(Semaphore::new(number("MAX_EXPORTS", 32))),
        }
    }

    fn post(&self, target: &Option<Url>, data: Value) {
        let Some(url) = target.clone() else { return };
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            eprintln!("export capacity exhausted");
            return;
        };
        let client = self.client.clone();
        tokio::spawn(async move {
            let _slot = slot;
            if !client
                .post(url)
                .json(&data)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                eprintln!("export failed");
            }
        });
    }

    pub fn observe(
        &self,
        route: &str,
        index: usize,
        shadow: bool,
        status: u16,
        start: std::time::Instant,
    ) {
        let ms = start.elapsed().as_secs_f64() * 1000.;
        let service = ["A", "B"][index];
        let event = json!({"route":route,"upstream":service,"shadow":shadow,"status":status,"duration_ms":ms});
        println!("{event}");
        self.post(&self.logs, event);
        if self.metrics.is_none() {
            return;
        }
        let attrs: Vec<_> = [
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
        self.post(&self.metrics,json!({"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"switchyard-proxy"}}]},"scopeMetrics":[{"metrics":[{"name":"switchyard.upstream.duration","unit":"ms","histogram":{"aggregationTemporality":1,"dataPoints":[point]}}]}]}]}));
    }
}

impl Export {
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
            json!({
                "version":1,"upstream":(["A","B"][index]),"method":call.method.as_str(),
                "target":call.target,"request_type":content_type(&call.headers),
                "request_base64":STANDARD.encode(&call.body),"status":status.as_u16(),
                "response_type":content_type(headers),"response_base64":STANDARD.encode(body)
            }),
        );
    }
}
fn content_type(headers: &HeaderMap) -> Option<&str> {
    headers.get("content-type").and_then(|v| v.to_str().ok())
}

pub fn capture_stream(
    res: reqwest::Response,
    app: Arc<App>,
    call: Call,
    index: usize,
    slot: tokio::sync::OwnedSemaphorePermit,
) -> Body {
    let headers = res.headers().clone();
    let status = res.status();
    let state = (res, Some(Vec::new()), app, call, slot);
    Body::from_stream(futures_util::stream::unfold(
        state,
        move |(mut res, mut data, app, call, slot)| {
            let headers = headers.clone();
            async move {
                match res.chunk().await {
                    Ok(Some(chunk)) => {
                        if let Some(buf) = &mut data {
                            if buf.len() + chunk.len() <= app.limit {
                                buf.extend_from_slice(&chunk);
                            } else {
                                data = None;
                            }
                        }
                        Some((Ok(chunk), (res, data, app, call, slot)))
                    }
                    Ok(None) => {
                        if let Some(buf) = data {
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
