//! Collect both responses of a compared exchange without delaying the client.
use super::*;
use futures_util::StreamExt;
use switchyard_proxy::compare::{Compare, Outcome, Reply};
use tokio::sync::{OwnedSemaphorePermit, oneshot};

pub type Collected = Result<Reply, &'static str>;

/// What a comparison reports about its request.
pub struct Exchange {
    pub route: String,
    pub request_id: String,
    pub method: String,
    pub path: String,
    /// Index of the service that answered the client.
    pub primary: usize,
}

pub struct Pending {
    pub exchange: Exchange,
    pub rules: Arc<Compare>,
    pub primary: oneshot::Receiver<Collected>,
    /// Bounds buffered bodies until both sides are done.
    pub permit: OwnedSemaphorePermit,
}

impl Pending {
    pub async fn finish(self, app: Arc<App>, shadow: Collected) {
        // The sender disappears when the client or primary stops early.
        let primary = self.primary.await.unwrap_or(Err("primary_incomplete"));
        let (primary, shadow) = match (primary, shadow) {
            (Ok(primary), Ok(shadow)) => (primary, shadow),
            (Err(reason), _) | (_, Err(reason)) => {
                app.export
                    .compared(&self.exchange, &Outcome::Skipped(reason), None);
                return;
            }
        };
        // Parsing large bodies would hold up other requests on this thread.
        let _ = tokio::task::spawn_blocking(move || {
            let outcome = self.rules.compare(&primary, &shadow, app.limit);
            app.export
                .compared(&self.exchange, &outcome, Some((&primary, &shadow)));
            drop(self.permit);
        })
        .await;
    }
}

fn reply(res: &reqwest::Response) -> Reply {
    Reply {
        status: res.status().as_u16(),
        encoding: res
            .headers()
            .get("content-encoding")
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned()),
        body: Some(Vec::new()),
    }
}

/// Buffer a chunk, or give up on the body once it exceeds the limit.
fn append(body: &mut Option<Vec<u8>>, chunk: &[u8], limit: usize) {
    if let Some(buffer) = body {
        if chunk.len() <= limit - buffer.len() {
            buffer.extend_from_slice(chunk);
        } else {
            *body = None;
        }
    }
}

/// Drain the shadow response fully so its connection can be reused.
pub async fn collect(mut res: reqwest::Response, limit: usize) -> Collected {
    let mut reply = reply(&res);
    loop {
        match res.chunk().await {
            Ok(Some(chunk)) => append(&mut reply.body, &chunk, limit),
            Ok(None) => return Ok(reply),
            Err(_) => return Err("shadow_failed"),
        }
    }
}

/// Copies the primary body while it streams to the client.
pub struct Tap {
    reply: Reply,
    length: Option<u64>,
    limit: usize,
    sender: oneshot::Sender<Collected>,
}

impl Tap {
    pub fn new(res: &reqwest::Response, limit: usize, sender: oneshot::Sender<Collected>) -> Self {
        Self {
            reply: reply(res),
            // Zero for HEAD, unlike the raw header.
            length: res.content_length(),
            limit,
            sender,
        }
    }

    pub fn wrap(self, body: Body) -> Body {
        // Hyper does not poll empty bodies, and stops at the declared length.
        if self.length == Some(0) {
            let _ = self.sender.send(Ok(self.reply));
            return body;
        }
        let state = (body.into_data_stream(), Some(self), 0u64);
        Body::from_stream(futures_util::stream::unfold(
            state,
            |(mut body, mut tap, mut seen)| async move {
                let next = body.next().await;
                match &next {
                    Some(Ok(chunk)) => {
                        seen += chunk.len() as u64;
                        if let Some(tap) = &mut tap {
                            append(&mut tap.reply.body, chunk, tap.limit);
                        }
                        if tap.as_ref().is_some_and(|t| t.length == Some(seen)) {
                            finish(tap.take());
                        }
                    }
                    Some(Err(_)) => tap = None,
                    None => finish(tap.take()),
                }
                next.map(|chunk| (chunk, (body, tap, seen)))
            },
        ))
    }
}

fn finish(tap: Option<Tap>) {
    if let Some(tap) = tap {
        let _ = tap.sender.send(Ok(tap.reply));
    }
}
