//! `GET /api/v1/stream` (port of `internal/gateway/sse.go`): stored events from
//! `ac:events:<id>:log` first, then live ones from the queue's single shared pub/sub
//! subscription, closing after VERDICT. The subscription lives in the response body
//! stream, so a client disconnect drops it at once.

use crate::auth::Identity;
use crate::delivery::{Delivered, terminal_event};
use crate::handlers::{AppState, verify_token};
use ae_queue::Subscription;
use axum::Extension;
use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::time::Duration;
use tokio::time::{Instant, Interval, Sleep};

/// Longest a connection stays open before it returns a verdict or asks the client to reconnect.
pub const SSE_MAX_LIFETIME: Duration = Duration::from_secs(5 * 60);
/// Keepalive comment interval.
pub const SSE_HEARTBEAT: Duration = Duration::from_secs(15);
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);
const HEARTBEAT_FRAME: &[u8] = b": heartbeat\n\n";
const RECONNECT_FRAME: &[u8] = b": reconnect\n\n";

/// Go's `http.Error` with a pre-encoded JSON message: text/plain, nosniff, trailing newline.
pub(crate) fn plain_error(status: StatusCode, json: &str) -> Response {
    (
        status,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            ),
            (
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            ),
        ],
        format!("{json}\n"),
    )
        .into_response()
}

/// Live part of one stream.
struct Live {
    st: AppState,
    job_id: String,
    sub: Option<Subscription>,
    seen: Delivered,
    deadline: Pin<Box<Sleep>>,
    heartbeat: Interval,
    done: bool,
}

impl Live {
    async fn next_frame(&mut self) -> Option<Vec<u8>> {
        if self.done {
            return None;
        }
        let Some(mut sub) = self.sub.take() else {
            self.done = true;
            return Some(RECONNECT_FRAME.to_vec());
        };
        let frame = loop {
            tokio::select! {
                () = &mut self.deadline => {
                    self.done = true;
                    let event = terminal_event(&self.st, &self.job_id, &mut self.seen).await;
                    break Some(event.map_or_else(|| RECONNECT_FRAME.to_vec(), |ev| ev.marshal_sse()));
                }
                _ = self.heartbeat.tick() => break Some(HEARTBEAT_FRAME.to_vec()),
                ev = sub.recv() => {
                    let Some(ev) = ev else {
                        // Redis went away or the client fell behind: tell it to reconnect
                        // with its Last-Event-ID; the log replays what it missed.
                        self.done = true;
                        break Some(RECONNECT_FRAME.to_vec());
                    };
                    if !self.seen.admit(&ev.id) {
                        continue;
                    }
                    if ev.is_terminal() {
                        self.done = true;
                    }
                    break Some(ev.marshal_sse());
                }
            }
        };
        // Released as soon as the stream ends, not when the body is finally dropped.
        if !self.done {
            self.sub = Some(sub);
        }
        frame
    }
}

/// `GET /api/v1/stream?job_id=<uuid>[&stream_token=...]`.
pub async fn stream(
    State(st): State<AppState>,
    identity: Option<Extension<Identity>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let raw = query.get("job_id").map_or("", String::as_str);
    if raw.is_empty() {
        return plain_error(StatusCode::BAD_REQUEST, r#"{"error":"job_id is required"}"#);
    }
    let Ok(parsed) = uuid::Uuid::parse_str(raw) else {
        return plain_error(StatusCode::BAD_REQUEST, r#"{"error":"invalid job_id"}"#);
    };
    // The canonical form, never the raw query value, goes to Redis and Postgres.
    let job_id = parsed.to_string();
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();

    if let Some(Extension(id)) = identity {
        let owner = tokio::time::timeout(
            LOOKUP_TIMEOUT,
            st.db
                .get_owned_submission(&job_id, id.tenant_id, id.user_id),
        )
        .await;
        if !matches!(owner, Ok(Ok(Some(_)))) {
            return plain_error(StatusCode::NOT_FOUND, r#"{"error":"not found"}"#);
        }
    } else {
        let token = query.get("stream_token").map_or("", String::as_str);
        let principal = st.auth.api_key_principal(&headers);
        // Bounded like the identity lookup above: a stalled database must not hold a stream
        // open, and a timeout counts as no match so the stream token still gets checked.
        let owned_by_key = match &principal {
            Some(p) => {
                let found = tokio::time::timeout(
                    LOOKUP_TIMEOUT,
                    st.db.submission_principal(&job_id),
                )
                .await;
                matches!(found, Ok(Ok(Some(ref stored))) if stored == p)
            }
            None => false,
        };
        if !owned_by_key && !verify_token(&st, &job_id, token).await {
            return plain_error(
                StatusCode::UNAUTHORIZED,
                r#"{"error":"invalid or missing stream_token"}"#,
            );
        }
    }

    // Subscribe before reading the log so nothing published in between is lost.
    let sub = match st.queue.subscribe(&job_id).await {
        Ok(s) => Some(s),
        Err(e) => {
            tracing::error!(job_id, error = %e, "sse: subscribe failed");
            None
        }
    };
    let events = st.queue.replay(&job_id).await.unwrap_or_else(|e| {
        tracing::error!(job_id, error = %e, "sse: get event log failed");
        Vec::new()
    });
    let (mut seen, missed, finished) = Delivered::resume(&events, &last_event_id);
    let mut replay = Vec::new();
    let mut terminal = finished;
    for ev in missed.iter().take_while(|_| !finished) {
        if !seen.admit(&ev.id) {
            continue;
        }
        replay.extend_from_slice(&ev.marshal_sse());
        // The stream contract ends at the first VERDICT; later log entries are not sent.
        if ev.is_terminal() {
            terminal = true;
            break;
        }
    }

    let first: Option<Result<Bytes, Infallible>> =
        (!replay.is_empty()).then(|| Ok(Bytes::from(replay)));
    let body = if terminal {
        drop(sub);
        Body::from_stream(futures_util::stream::iter(first))
    } else {
        let live = Live {
            st,
            job_id,
            sub,
            seen,
            deadline: Box::pin(tokio::time::sleep(SSE_MAX_LIFETIME)),
            heartbeat: tokio::time::interval_at(Instant::now() + SSE_HEARTBEAT, SSE_HEARTBEAT),
            done: false,
        };
        let rest = futures_util::stream::unfold(live, |mut live| async move {
            let frame = live.next_frame().await?;
            Some((Ok::<_, Infallible>(Bytes::from(frame)), live))
        });
        Body::from_stream(futures_util::StreamExt::chain(
            futures_util::stream::iter(first),
            rest,
        ))
    };
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
            (header::CONNECTION, HeaderValue::from_static("keep-alive")),
            (
                header::HeaderName::from_static("x-accel-buffering"),
                HeaderValue::from_static("no"),
            ),
        ],
        body,
    )
        .into_response()
}
