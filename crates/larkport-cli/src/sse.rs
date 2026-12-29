use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use larkport_types::{EventData, EventEnvelope, EventStreamQuery, EventType};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::client::LarkPortClient;
use crate::config_store::write_atomic_file;
use crate::error::{CliError, CliResult, exit_code};
use crate::output::{CliIo, print_event_line};

/// 单条已解析的 SSE（Server-Sent Events）事件帧。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseFrame {
    pub id: Option<String>,
    pub event: Option<String>,
    pub data: String,
    pub retry_ms: Option<u64>,
}

/// 增量式、UTF-8 字符边界安全的 SSE 解析器。
///
/// 按行缓冲原始字节直至遇到换行符（`\n` / `\r\n`），确保跨 TCP 分包拆分的
/// 多字节 UTF-8 字符不会被破坏。
#[derive(Debug, Default)]
pub struct SseParser {
    line_buf: Vec<u8>,
    saw_first_line: bool,
    current_id: Option<String>,
    current_event: Option<String>,
    current_data: Vec<String>,
    current_retry_ms: Option<u64>,
}

impl SseParser {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// 输入来自 HTTP 分块的原始字节，返回目前已解码出的全部完整事件帧。
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<SseFrame> {
        let mut frames = Vec::new();
        for &byte in chunk {
            if byte == b'\n' {
                if self.line_buf.last() == Some(&b'\r') {
                    self.line_buf.pop();
                }
                let line = String::from_utf8_lossy(&self.line_buf).into_owned();
                self.line_buf.clear();
                if let Some(frame) = self.process_line(&line) {
                    frames.push(frame);
                }
            } else {
                self.line_buf.push(byte);
            }
        }
        frames
    }

    /// 在流结束（EOF）时刷新剩余尾部行与待派发的事件帧。
    pub fn finish(&mut self) -> Option<SseFrame> {
        if !self.line_buf.is_empty() {
            if self.line_buf.last() == Some(&b'\r') {
                self.line_buf.pop();
            }
            let line = String::from_utf8_lossy(&self.line_buf).into_owned();
            self.line_buf.clear();
            let _ = self.process_line(&line);
        }
        self.dispatch_current()
    }

    fn process_line(&mut self, raw_line: &str) -> Option<SseFrame> {
        let line = if !self.saw_first_line {
            self.saw_first_line = true;
            raw_line.strip_prefix('\u{feff}').unwrap_or(raw_line)
        } else {
            raw_line
        };

        if line.is_empty() {
            return self.dispatch_current();
        }

        // SSE 注释行（例如 `: keepalive`）
        if line.starts_with(':') {
            return None;
        }

        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };

        match field {
            "event" => {
                self.current_event = Some(value.to_owned());
            }
            "data" => {
                self.current_data.push(value.to_owned());
            }
            "id" => {
                if !value.contains('\0') {
                    self.current_id = Some(value.to_owned());
                }
            }
            "retry" => {
                if let Ok(ms) = value.trim().parse::<u64>() {
                    self.current_retry_ms = Some(ms);
                }
            }
            _ => {}
        }

        None
    }

    fn dispatch_current(&mut self) -> Option<SseFrame> {
        if self.current_data.is_empty() {
            self.current_event = None;
            self.current_id = None;
            self.current_retry_ms = None;
            return None;
        }

        let frame = SseFrame {
            id: self.current_id.take(),
            event: self.current_event.take(),
            data: self.current_data.join("\n"),
            retry_ms: self.current_retry_ms.take(),
        };
        self.current_data.clear();
        Some(frame)
    }
}

/// `larkport watch` 可配置的重连退避与心跳停滞看门狗参数。
#[derive(Debug, Clone, Copy)]
pub struct WatchTiming {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub stall_timeout: Duration,
}

impl Default for WatchTiming {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            stall_timeout: Duration::from_secs(45),
        }
    }
}

/// 控制 `larkport watch` 行为的运行选项。
#[derive(Debug, Clone)]
pub struct WatchOptions {
    pub account: Option<String>,
    pub cursor_file: Option<PathBuf>,
    pub since: Option<u64>,
    pub from_now: bool,
    pub include_backfill: bool,
    pub include_heartbeats: bool,
    pub json: bool,
    pub timing: WatchTiming,
}

/// 若磁盘上的游标文件存在且非空，则读取其中持久化的 `seq_id`。
pub fn load_cursor_file(path: &Path) -> CliResult<Option<u64>> {
    match fs::read_to_string(path) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let seq = trimmed.parse::<u64>().map_err(|err| {
                CliError::invalid_arg(format!(
                    "游标文件 '{}' 格式无效（需要整数 seq_id）：{err}",
                    path.display()
                ))
            })?;
            Ok(Some(seq))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(CliError::invalid_arg(format!(
            "读取游标文件 '{}' 失败：{err}",
            path.display()
        ))),
    }
}

/// 通过同目录临时文件与原子重命名，将 `seq_id` 持久化写入 `cursor_file`。
pub fn save_cursor_file(path: &Path, seq_id: u64) -> CliResult<()> {
    let payload = format!("{seq_id}\n");
    write_atomic_file(path, payload.as_bytes(), false)
}

/// 运行具备容错能力的 `larkport watch` SSE 监听循环，直至收到停机信号或致命错误。
///
/// 可靠性保证：
/// - 每次请求均携带 `Authorization: Bearer <token>`，断线重连时自动附带 `Last-Event-ID` 与 `since_seq`。
/// - 遇到临时网络故障、连接 EOF 或 5xx 错误时采用指数退避（默认 `1s..30s`）。
/// - 内置心跳停滞看门狗（默认连续 `45s` 无任何 SSE 数据或心跳即主动断开并重连）。
/// - 每成功输出一条事件后原子更新游标文件。
/// - 跨断线重连零重复输出（`seq_id <= last_seq_id` 的重复事件直接跳过）。
/// - 严格分离标准流：仅合法 NDJSON / 事件行输出至 `stdout`，所有重连提示与告警均输出至 `stderr`。
pub async fn run_watch(
    client: &LarkPortClient,
    opts: &WatchOptions,
    io: &mut CliIo,
    mut shutdown: watch::Receiver<bool>,
) -> CliResult<()> {
    let mut last_seq_id = match opts.since {
        Some(seq) => Some(seq),
        None => match &opts.cursor_file {
            Some(path) => load_cursor_file(path)?,
            None => None,
        },
    };

    let mut backoff = opts.timing.initial_backoff;

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        let query = EventStreamQuery {
            account: opts.account.clone(),
            since_seq: last_seq_id,
            from_now: last_seq_id.is_none() && opts.from_now,
            include_backfill: opts.include_backfill,
        };

        let open_res = tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
            res = client.open_event_stream(&query, last_seq_id) => res,
        };

        let mut resp = match open_res {
            Ok(resp) => resp,
            Err(err) => {
                if err.is_fatal_for_watch() {
                    return Err(err);
                }
                io.write_stderr_line(&format!(
                    "[larkport watch] 连接失败（{err}），将在 {}ms 后重连...",
                    backoff.as_millis()
                ));
                if wait_backoff_or_shutdown(backoff, &mut shutdown).await {
                    return Ok(());
                }
                backoff = next_backoff(backoff, opts.timing.max_backoff);
                continue;
            }
        };

        if query.from_now
            && let Some(cursor) = resp
                .headers()
                .get("x-larkport-cursor")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
        {
            if let Some(path) = &opts.cursor_file {
                save_cursor_file(path, cursor)?;
            }
            last_seq_id = Some(cursor);
        }

        let mut parser = SseParser::new();
        let mut last_activity = Instant::now();
        let mut received_valid_frame = false;

        let disconnect_reason: Option<String> = loop {
            let deadline = last_activity + opts.timing.stall_timeout;
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                }
                () = tokio::time::sleep_until(deadline) => {
                    break Some(format!(
                        "心跳停滞超时（连续 {} 秒未收到数据）",
                        opts.timing.stall_timeout.as_secs()
                    ));
                }
                chunk_res = resp.chunk() => {
                    match chunk_res {
                        Ok(Some(bytes)) => {
                            if bytes.is_empty() {
                                continue;
                            }
                            last_activity = Instant::now();
                            for frame in parser.push_bytes(&bytes) {
                                received_valid_frame = true;
                                backoff = opts.timing.initial_backoff;
                                match handle_frame(&frame, opts, &mut last_seq_id, io)? {
                                    FrameAction::Continue => {}
                                    FrameAction::StopCleanly => return Ok(()),
                                }
                            }
                        }
                        Ok(None) => {
                            if let Some(frame) = parser.finish() {
                                received_valid_frame = true;
                                backoff = opts.timing.initial_backoff;
                                match handle_frame(&frame, opts, &mut last_seq_id, io)? {
                                    FrameAction::Continue => {}
                                    FrameAction::StopCleanly => return Ok(()),
                                }
                            }
                            break Some("服务端已关闭事件流".to_owned());
                        }
                        Err(err) => {
                            break Some(format!("事件流读取失败：{err}"));
                        }
                    }
                }
            }
        };

        if let Some(reason) = disconnect_reason {
            if received_valid_frame {
                backoff = opts.timing.initial_backoff;
            }
            let cursor_info = last_seq_id
                .map(|s| format!("（游标={s}）"))
                .unwrap_or_default();
            io.write_stderr_line(&format!(
                "[larkport watch] {reason}{cursor_info}，将在 {}ms 后重连...",
                backoff.as_millis()
            ));
            if wait_backoff_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = next_backoff(backoff, opts.timing.max_backoff);
        }
    }
}

enum FrameAction {
    Continue,
    StopCleanly,
}

fn handle_frame(
    frame: &SseFrame,
    opts: &WatchOptions,
    last_seq_id: &mut Option<u64>,
    io: &mut CliIo,
) -> CliResult<FrameAction> {
    let envelope: EventEnvelope = match serde_json::from_str(&frame.data) {
        Ok(env) => env,
        Err(err) => {
            io.write_stderr_line(&format!(
                "[larkport watch] 跳过格式错误的 SSE 事件 JSON：{err}"
            ));
            return Ok(FrameAction::Continue);
        }
    };

    let is_heartbeat = frame.event.as_deref() == Some("heartbeat")
        || envelope.event_type() == EventType::Heartbeat;

    if is_heartbeat {
        if last_seq_id.is_none()
            && opts.from_now
            && let EventData::Heartbeat(hb) = &envelope.data
        {
            // 旧服务端没有初始水位响应头，首个心跳也要同步落盘。
            if let Some(path) = &opts.cursor_file {
                save_cursor_file(path, hb.latest_seq_id)?;
            }
            *last_seq_id = Some(hb.latest_seq_id);
        }
        if opts.include_heartbeats
            && let Err(err) = print_event_line(io, &envelope, opts.json)
        {
            if err.exit_code == exit_code::SUCCESS {
                return Ok(FrameAction::StopCleanly);
            }
            return Err(err);
        }
        return Ok(FrameAction::Continue);
    }

    let effective_seq = if envelope.seq_id > 0 {
        envelope.seq_id
    } else {
        frame
            .id
            .as_deref()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0)
    };

    if effective_seq > 0 && last_seq_id.is_some_and(|prev| effective_seq <= prev) {
        return Ok(FrameAction::Continue);
    }

    if let Err(err) = print_event_line(io, &envelope, opts.json) {
        if err.exit_code == exit_code::SUCCESS {
            return Ok(FrameAction::StopCleanly);
        }
        return Err(err);
    }

    if effective_seq > 0 {
        *last_seq_id = Some(effective_seq);
        if let Some(path) = &opts.cursor_file {
            save_cursor_file(path, effective_seq)?;
        }
    }

    Ok(FrameAction::Continue)
}

fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

async fn wait_backoff_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        _ = shutdown.changed() => *shutdown.borrow(),
        () = tokio::time::sleep(delay) => *shutdown.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_parser_handles_split_utf8_and_crlf() {
        let mut parser = SseParser::new();
        let raw = "id: 42\r\nevent: message.received\r\ndata: {\"msg\":\"你好飞书\"}\r\n\r\n";
        let bytes = raw.as_bytes();

        // 在多字节 UTF-8 字符中间截断（`你` 占 3 字节）。
        let split_pos = raw.find("你").unwrap() + 1;
        let first = parser.push_bytes(&bytes[..split_pos]);
        assert!(first.is_empty());

        let second = parser.push_bytes(&bytes[split_pos..]);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].id.as_deref(), Some("42"));
        assert_eq!(second[0].event.as_deref(), Some("message.received"));
        assert_eq!(second[0].data, r#"{"msg":"你好飞书"}"#);
    }

    #[test]
    fn sse_parser_ignores_comments_and_joins_multiline_data() {
        let mut parser = SseParser::new();
        let raw = ": keepalive\n\nevent: heartbeat\ndata: line1\ndata: line2\n\n";
        let frames = parser.push_bytes(raw.as_bytes());
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].event.as_deref(), Some("heartbeat"));
        assert_eq!(frames[0].data, "line1\nline2");
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let max = Duration::from_secs(30);
        let mut cur = Duration::from_secs(1);
        let mut seq = Vec::new();
        for _ in 0..7 {
            seq.push(cur.as_secs());
            cur = next_backoff(cur, max);
        }
        assert_eq!(seq, vec![1, 2, 4, 8, 16, 30, 30]);
    }
}
