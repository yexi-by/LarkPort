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

/// SSE 补齐与落后追赶阶段每次查询的持久化事件批次大小。
const CATCHUP_BATCH_SIZE: usize = 256;
/// 单个 SSE 客户端有界出站缓冲通道容量。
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

/// `GET /api/v1/events/stream` —— 无间隙 SSE 事件流。
///
/// 在历史补齐向实时流切换的过程中保证不丢事件、不重复投递：
/// 1. 在查询 SQLite 或读取 `latest_seq_id` 之前，先调用 `engine.subscribe_events()` 订阅实时广播。
/// 2. 分批查询 `since_seq` / `Last-Event-ID` 之后的持久化事件（`from_now=true` 时跳过）。
/// 3. 切换至实时广播，丢弃重复事件（`<= last_seen_seq`），并在遇到 `RecvError::Lagged` 或序号缺口时通过 SQLite 补齐。
/// 4. 定期发送 `heartbeat` 心跳帧，并通过响应头禁用代理缓冲（`X-Accel-Buffering: no`、`Cache-Control: no-cache`）。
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

    // 第一步：在任何存储读取之前先订阅实时广播，避免切换窗口内遗漏事件。
    let broadcast_rx = state.engine.subscribe_events().await?;

    let (initial_cursor, skip_catchup, initial_batch) = if let Some(resume_seq) = last_event_id {
        // 显式携带 Last-Event-ID 重连时，始终严格从客户端最后收到的事件之后恢复。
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
    // 使用订阅开始时的水位，首条消息或心跳到达前重启也能从这里续收。
    if skip_catchup {
        response
            .headers_mut()
            .insert("x-larkport-cursor", HeaderValue::from(initial_cursor));
    }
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
            "Last-Event-ID 请求头必须是有效的 ASCII/UTF-8 编码".to_owned(),
        ))
    })?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let seq = trimmed.parse::<u64>().map_err(|_| {
        AppError::new(LarkPortError::InvalidArgument(format!(
            "Last-Event-ID '{trimmed}' 无效：必须为非负整数"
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

    // 阶段 1：清空历史补齐批次。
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

    // 阶段 2：推送实时广播事件，同时维持心跳保活并处理缺口/落后追赶。
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + params.heartbeat_interval,
        params.heartbeat_interval,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            () = tx.closed() => {
                tracing::debug!("SSE 客户端已断开连接");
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
                        tracing::error!(error = %err, "序列化 SSE 心跳事件失败");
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
                                    "序列化实时 SSE 事件失败"
                                );
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            skipped,
                            last_seen_seq,
                            "SSE 实时广播接收端发生落后，正在从持久化存储补齐"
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
                        tracing::debug!("事件广播通道已关闭，结束 SSE 事件流");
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
                    "SSE 补齐阶段查询持久化事件失败"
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
                    "序列化补齐 SSE 事件失败"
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
    // 仅对持久化事件（seq_id > 0）附加 SSE `id`；心跳帧的 seq_id 为 0，
    // 严禁覆盖客户端的 Last-Event-ID 游标。
    if envelope.seq_id > 0 && envelope.event_type() != EventType::Heartbeat {
        event = event.id(envelope.seq_id.to_string());
    }
    Ok(event)
}
