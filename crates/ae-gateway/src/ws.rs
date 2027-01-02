//! `GET /api/v1/ws`: WebSocket alternative to [`sse::stream`]; same auth, replay, and live
//! subscribe semantics; each message is JSON matching the SSE `data:` payload.

use crate::auth::Identity;
use crate::delivery::{Delivered, terminal_event};
use crate::handlers::{AppState, verify_token};
use crate::sse::{LOOKUP_TIMEOUT, SSE_HEARTBEAT, SSE_MAX_LIFETIME, plain_error};
use ae_core::eventlog::Event;
use axum::Extension;
use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use tokio::time::{Instant, interval_at};

/// `GET /api/v1/ws?job_id=<uuid>[&stream_token=...]`.
/// Auth / validation run before the WebSocket upgrade (same order as Go), so plain
/// HTTP clients get 400/401 JSON instead of an upgrade rejection.
pub async fn stream(
    State(st): State<AppState>,
    identity: Option<Extension<Identity>>,
    Query(query): Query<HashMap<String, String>>,
    req: Request,
) -> Response {
    let raw = query.get("job_id").map_or("", String::as_str);
    if raw.is_empty() {
        return plain_error(StatusCode::BAD_REQUEST, r#"{"error":"job_id is required"}"#);
    }
    let Ok(parsed) = uuid::Uuid::parse_str(raw) else {
        return plain_error(StatusCode::BAD_REQUEST, r#"{"error":"invalid job_id"}"#);
    };
    let job_id = parsed.to_string();
    let last_event_id = req
        .headers()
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
        let principal = st.auth.api_key_principal(req.headers());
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

    match WebSocketUpgrade::from_request(req, &st).await {
        Ok(ws) => ws.on_upgrade(move |socket| run_socket(socket, st, job_id, last_event_id)),
        Err(rej) => rej.into_response(),
    }
}

async fn run_socket(socket: WebSocket, st: AppState, job_id: String, last_event_id: String) {
    let (mut sink, mut source) = socket.split();

    let sub = match st.queue.subscribe(&job_id).await {
        Ok(s) => Some(s),
        Err(e) => {
            tracing::error!(job_id = %job_id, error = %e, "ws: subscribe failed");
            None
        }
    };

    let events = st.queue.replay(&job_id).await.unwrap_or_else(|e| {
        tracing::error!(job_id = %job_id, error = %e, "ws: get event log failed");
        Vec::new()
    });

    let (mut seen, missed, finished) = Delivered::resume(&events, &last_event_id);
    let mut terminal = finished;
    for ev in missed.iter().take_while(|_| !finished) {
        if !seen.admit(&ev.id) {
            continue;
        }
        if send_event(&mut sink, ev).await.is_err() {
            return;
        }
        if ev.is_terminal() {
            terminal = true;
            break;
        }
    }
    if terminal {
        let _ = sink.close().await;
        return;
    }

    let Some(mut sub) = sub else {
        let _ = sink.close().await;
        return;
    };

    let mut heartbeat = interval_at(Instant::now() + SSE_HEARTBEAT, SSE_HEARTBEAT);
    let deadline = tokio::time::sleep(SSE_MAX_LIFETIME);
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            () = &mut deadline => {
                if let Some(ev) = terminal_event(&st, &job_id, &mut seen).await {
                    let _ = send_event(&mut sink, &ev).await;
                }
                break;
            }
            _ = heartbeat.tick() => {
                if sink.send(Message::Ping(Bytes::new())).await.is_err() {
                    break;
                }
            }
            msg = source.next() => {
                match msg {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
            ev = sub.recv() => {
                let Some(ev) = ev else {
                    break;
                };
                if !seen.admit(&ev.id) {
                    continue;
                }
                if send_event(&mut sink, &ev).await.is_err() {
                    break;
                }
                if ev.is_terminal() {
                    break;
                }
            }
        }
    }
    let _ = sink.close().await;
}

async fn send_event(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    ev: &Event,
) -> Result<(), ()> {
    let payload = ev.to_json();
    let text = String::from_utf8(payload).map_err(|_| ())?;
    sink.send(Message::Text(text.into())).await.map_err(|_| ())
}
