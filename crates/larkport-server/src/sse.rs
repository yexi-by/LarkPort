use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, HeaderName};
use axum::http::{HeaderMap, HeaderValue};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use larkport_types::{DeliveryMode, EventEnvelope, EventStreamQuery, EventType, LarkPortError};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::AppState;
use crate::error::{ApiQuery, ApiResult, AppError};

/// Number of persisted events fetched per batch during SSE catch-up and lag recovery.
const CATCHUP_BATCH_SIZE: usize = 256;
/// Bounded per-client SSE outbound buffer depth.
const SSE_CHANNEL_CAPACITY: usize = 128;

static X_ACCEL_BUFFERING: HeaderName = HeaderName::from_static("x-accel-buffering");

struct SseStreamParams {
    account: Option<String>,
    include_backfill: bool,
    initial_cursor: u64,
    initial_batch: Vec<EventEnvelope>,
    skip_catchup: bool,
    heartbeat_interval: Duration,
}

/// `GET /api/v1/events/stream` — Gap-free SSE event stream.
///
/// Guarantees zero loss and zero duplication across the historical catch-up -> live handoff:
/// 1. Subscribe to `engine.subscribe_events()` FIRST before querying SQLite or reading `latest_seq_id`.
/// 2. Batch-query persisted events after `since_seq` / `Last-Event-ID` (unless `from_now=true`).
/// 3. Switch to live broadcast, dropping duplicates (`<= last_seen_seq`) and recovering from
///    `RecvError::Lagged` or sequence gaps via SQLite catch-up.
/// 4. Emit periodic `heartbeat` frames and disable proxy buffering (`X-Accel-Buffering: no`, `Cache-Control: no-cache`).
pub(crate) async fn stream_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    ApiQuery(query): ApiQuery<EventStreamQuery>,
) -> ApiResult<Response> {
    let last_event_id = parse_last_event_id(&headers)?;
    let account = query
        .account
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    // Step 1: Subscribe to live broadcast BEFORE any storage read so no event can slip through.
    let broadcast_rx = state.engine.subscribe_events().await?;

    let (initial_cursor, skip_catchup, initial_batch) = if let Some(resume_seq) = last_event_id {
        // Explicit Last-Event-ID reconnect always resumes strictly after the client's last event.
        let batch = state
            .engine
            .query_events_after(
                account.as_deref(),
                resume_seq,
                CATCHUP_BATCH_SIZE,
                query.include_backfill,
            )
            .await?;
        (resume_seq, false, batch)
    } else if query.from_now {
        let latest = state.engine.latest_seq_id().await?;
        (latest, true, Vec::new())
    } else {
        let cursor = query.since_seq.unwrap_or(0);
        let batch = state
            .engine
            .query_events_after(
                account.as_deref(),
                cursor,
                CATCHUP_BATCH_SIZE,
                query.include_backfill,
            )
            .await?;
        (cursor, false, batch)
    };

    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(SSE_CHANNEL_CAPACITY);
    let engine = Arc::clone(&state.engine);
    let params = SseStreamParams {
        account,
        include_backfill: query.include_backfill,
        initial_cursor,
        initial_batch,
        skip_catchup,
        heartbeat_interval: state.options.heartbeat_interval,
    };

    tokio::spawn(async move {
        drive_sse_stream(engine, broadcast_rx, tx, params).await;
    });

    let sse = Sse::new(ReceiverStream::new(rx));
    let mut response = sse.into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert(X_ACCEL_BUFFERING.clone(), HeaderValue::from_static("no"));

    Ok(response)
}

fn parse_last_event_id(headers: &HeaderMap) -> ApiResult<Option<u64>> {
    let Some(raw) = headers.get("last-event-id") else {
        return Ok(None);
    };
    let text = raw.to_str().map_err(|_| {
        AppError::new(LarkPortError::InvalidArgument(
            "Last-Event-ID header must be valid ASCII/UTF-8".to_owned(),
        ))
    })?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let seq = trimmed.parse::<u64>().map_err(|_| {
        AppError::new(LarkPortError::InvalidArgument(format!(
            "invalid Last-Event-ID '{trimmed}': expected non-negative integer"
        )))
    })?;
    Ok(Some(seq))
}

async fn drive_sse_stream(
    engine: Arc<dyn larkport_types::LarkPortEngine>,
    mut broadcast_rx: broadcast::Receiver<Arc<EventEnvelope>>,
    tx: mpsc::Sender<Result<Event, Infallible>>,
    params: SseStreamParams,
) {
    let mut last_seen_seq = params.initial_cursor;

    // Phase 1: Drain historical catch-up batches.
    if !params.skip_catchup {
        let first_len = params.initial_batch.len();
        let prev = last_seen_seq;
        if !emit_batch(
            &tx,
            params.initial_batch,
            params.account.as_deref(),
            &mut last_seen_seq,
            params.include_backfill,
        )
        .await
        {
            return;
        }
        if first_len == CATCHUP_BATCH_SIZE
            && last_seen_seq > prev
            && !catchup_and_send(
                engine.as_ref(),
                &tx,
                params.account.as_deref(),
                &mut last_seen_seq,
                params.include_backfill,
            )
            .await
        {
            return;
        }
    }

    // Phase 2: Stream live broadcast events with heartbeat keepalive and gap/lag recovery.
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + params.heartbeat_interval,
        params.heartbeat_interval,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            () = tx.closed() => {
                tracing::debug!("SSE client disconnected");
                break;
            }
            _ = heartbeat.tick() => {
                let latest = engine
                    .latest_seq_id()
                    .await
                    .unwrap_or(last_seen_seq)
                    .max(last_seen_seq);
                let hb = EventEnvelope::heartbeat(latest);
                match encode_sse_event(&hb) {
                    Ok(frame) => {
                        if tx.send(Ok(frame)).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "failed to serialize SSE heartbeat");
                        break;
                    }
                }
            }
            recv = broadcast_rx.recv() => {
                match recv {
                    Ok(event) => {
                        if event.seq_id == 0 || event.seq_id <= last_seen_seq {
                            continue;
                        }
                        if event.seq_id > last_seen_seq.saturating_add(1) {
                            if !catchup_and_send(
                                engine.as_ref(),
                                &tx,
                                params.account.as_deref(),
                                &mut last_seen_seq,
                                params.include_backfill,
                            )
                            .await
                            {
                                break;
                            }
                            if event.seq_id <= last_seen_seq {
                                continue;
                            }
                        }

                        last_seen_seq = event.seq_id;
                        if !matches_filter(&event, params.account.as_deref(), params.include_backfill) {
                            continue;
                        }
                        match encode_sse_event(&event) {
                            Ok(frame) => {
                                if tx.send(Ok(frame)).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                tracing::error!(
                                    error = %err,
                                    seq_id = event.seq_id,
                                    "failed to serialize live SSE event"
                                );
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            skipped,
                            last_seen_seq,
                            "SSE live broadcast receiver lagged; catching up from storage"
                        );
                        if !catchup_and_send(
                            engine.as_ref(),
                            &tx,
                            params.account.as_deref(),
                            &mut last_seen_seq,
                            params.include_backfill,
                        )
                        .await
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        tracing::debug!("event broadcast channel closed; closing SSE stream");
                        break;
                    }
                }
            }
        }
    }
}

async fn catchup_and_send(
    engine: &dyn larkport_types::LarkPortEngine,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
    account_filter: Option<&str>,
    last_seen_seq: &mut u64,
    include_backfill: bool,
) -> bool {
    loop {
        if tx.is_closed() {
            return false;
        }
        let batch = match engine
            .query_events_after(
                account_filter,
                *last_seen_seq,
                CATCHUP_BATCH_SIZE,
                include_backfill,
            )
            .await
        {
            Ok(events) => events,
            Err(err) => {
                tracing::error!(
                    error = %err,
                    cursor = *last_seen_seq,
                    "failed to query persisted events during SSE catch-up"
                );
                return false;
            }
        };

        if batch.is_empty() {
            return true;
        }

        let batch_len = batch.len();
        let prev = *last_seen_seq;
        if !emit_batch(tx, batch, account_filter, last_seen_seq, include_backfill).await {
            return false;
        }

        if batch_len < CATCHUP_BATCH_SIZE || *last_seen_seq <= prev {
            return true;
        }
    }
}

async fn emit_batch(
    tx: &mpsc::Sender<Result<Event, Infallible>>,
    batch: Vec<EventEnvelope>,
    account_filter: Option<&str>,
    last_seen_seq: &mut u64,
    include_backfill: bool,
) -> bool {
    for event in batch {
        if event.seq_id == 0 || event.seq_id <= *last_seen_seq {
            continue;
        }
        *last_seen_seq = event.seq_id;
        if !matches_filter(&event, account_filter, include_backfill) {
            continue;
        }
        match encode_sse_event(&event) {
            Ok(frame) => {
                if tx.send(Ok(frame)).await.is_err() {
                    return false;
                }
            }
            Err(err) => {
                tracing::error!(
                    error = %err,
                    seq_id = event.seq_id,
                    "failed to serialize catch-up SSE event"
                );
                return false;
            }
        }
    }
    true
}

fn matches_filter(
    event: &EventEnvelope,
    account_filter: Option<&str>,
    include_backfill: bool,
) -> bool {
    if !include_backfill && event.delivery_mode == DeliveryMode::Backfill {
        return false;
    }
    if let Some(target_account) = account_filter {
        match event.account_id.as_deref() {
            Some(acc) if acc == target_account => {}
            _ => return false,
        }
    }
    true
}

fn encode_sse_event(envelope: &EventEnvelope) -> Result<Event, serde_json::Error> {
    let payload = serde_json::to_string(envelope)?;
    let mut event = Event::default()
        .event(envelope.event_type().as_str())
        .data(payload);
    // Only attach SSE `id` for persisted events (seq_id > 0); heartbeats carry seq_id == 0
    // and must never overwrite a client's Last-Event-ID cursor.
    if envelope.seq_id > 0 && envelope.event_type() != EventType::Heartbeat {
        event = event.id(envelope.seq_id.to_string());
    }
    Ok(event)
}
