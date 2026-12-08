use std::io::{self, Write};

use larkport_types::{
    AccountSummary, AccountsResponse, ChatDetail, ChatListResponse, CreateP2pResponse,
    EventData, EventEnvelope, ForwardResponse, HealthResponse, HistoryResponse, NormalizedMessage,
    OkResponse, QrLoginPollResponse, RawRpcResponse, SearchResponse, SendMessageResponse,
    StatusResponse,
};
use serde::Serialize;

use crate::config_store::{ConfigMutationOutput, ConfigShowOutput, ConfigUseOutput};
use crate::error::{CliError, CliResult};

/// Injectable stdout/stderr handles so every CLI command can be tested in-process
/// with strict stdout vs stderr separation assertions.
pub struct CliIo {
    pub stdout: Box<dyn Write + Send>,
    pub stderr: Box<dyn Write + Send>,
}

impl CliIo {
    #[must_use]
    pub fn stdio() -> Self {
        Self {
            stdout: Box::new(io::stdout()),
            stderr: Box::new(io::stderr()),
        }
    }

    #[must_use]
    pub fn buffered() -> (Self, SharedBuffer, SharedBuffer) {
        let out = SharedBuffer::default();
        let err = SharedBuffer::default();
        let io = Self {
            stdout: Box::new(out.clone()),
            stderr: Box::new(err.clone()),
        };
        (io, out, err)
    }

    pub fn write_stdout_line(&mut self, line: &str) -> io::Result<()> {
        writeln!(self.stdout, "{line}")?;
        self.stdout.flush()
    }

    pub fn write_stderr_line(&mut self, line: &str) {
        let _ = writeln!(self.stderr, "{line}");
        let _ = self.stderr.flush();
    }

    /// Writes a serialized JSON value to `stdout` as a single valid JSON document.
    pub fn write_json<T: Serialize>(&mut self, value: &T) -> CliResult<()> {
        let serialized = serde_json::to_string(value).map_err(|err| {
            CliError::business("INTERNAL_ERROR", format!("failed to serialize JSON output: {err}"), false)
        })?;
        self.write_stdout_line(&serialized)
            .map_err(|err| map_stdout_io_err(&err))
    }

    /// Writes an error to `stderr`, using structured JSON in `--json` mode.
    pub fn write_error(&mut self, err: &CliError, json_mode: bool) {
        if json_mode {
            self.write_stderr_line(&err.to_json_line());
        } else {
            self.write_stderr_line(&err.to_string());
        }
    }
}

/// Thread-safe cloneable in-memory buffer implementing [`Write`] for integration tests.
#[derive(Debug, Default, Clone)]
pub struct SharedBuffer {
    inner: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
}

impl SharedBuffer {
    #[must_use]
    pub fn as_string(&self) -> String {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        String::from_utf8_lossy(&guard).into_owned()
    }

    #[must_use]
    pub fn bytes(&self) -> Vec<u8> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn map_stdout_io_err(err: &io::Error) -> CliError {
    if err.kind() == io::ErrorKind::BrokenPipe {
        CliError {
            exit_code: crate::error::exit_code::SUCCESS,
            code: "BROKEN_PIPE".to_owned(),
            message: "stdout closed by downstream consumer".to_owned(),
            retryable: false,
            details: None,
            raw_display: None,
        }
    } else {
        CliError::business("INTERNAL_ERROR", format!("failed to write stdout: {err}"), false)
    }
}

/// Download metadata emitted by `larkport download`.
#[derive(Debug, Clone, Serialize)]
pub struct DownloadOutput {
    pub path: String,
    pub bytes: u64,
    pub mime: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    pub chat_id: String,
    pub msg_id: String,
    pub media_key: String,
}

pub fn print_health(io: &mut CliIo, resp: &HealthResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    let state = if resp.ok { "ok" } else { "unhealthy" };
    io.write_stdout_line(&format!("{state} (version {})", resp.version))
        .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_status(io: &mut CliIo, resp: &StatusResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    io.write_stdout_line(&format!(
        "LarkPort v{} | uptime={}s | latest_seq_id={} | accounts={}",
        resp.version,
        resp.uptime_sec,
        resp.latest_seq_id,
        resp.accounts.len()
    ))
    .map_err(|e| map_stdout_io_err(&e))?;
    for acc in &resp.accounts {
        io.write_stdout_line(&format_account_line(acc))
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    Ok(())
}

pub fn print_accounts(io: &mut CliIo, resp: &AccountsResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    if resp.accounts.is_empty() {
        return io
            .write_stdout_line("No accounts configured.")
            .map_err(|e| map_stdout_io_err(&e));
    }
    for acc in &resp.accounts {
        io.write_stdout_line(&format_account_line(acc))
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    Ok(())
}

pub fn print_account_summary(io: &mut CliIo, acc: &AccountSummary, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(acc);
    }
    io.write_stdout_line(&format_account_line(acc))
        .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_qr_login_result(
    io: &mut CliIo,
    resp: &QrLoginPollResponse,
    json: bool,
) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    if let Some(acc) = &resp.account {
        io.write_stdout_line(&format!(
            "Login confirmed: {}",
            format_account_line(acc)
        ))
        .map_err(|e| map_stdout_io_err(&e))
    } else {
        io.write_stdout_line(&format!("Login confirmed (session {})", resp.session_id))
            .map_err(|e| map_stdout_io_err(&e))
    }
}

pub fn print_config_show(io: &mut CliIo, out: &ConfigShowOutput, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(out);
    }
    io.write_stdout_line(&format!("config_path: {}", out.config_path))
        .map_err(|e| map_stdout_io_err(&e))?;
    io.write_stdout_line(&format!(
        "default_profile: {}",
        out.default_profile.as_deref().unwrap_or("(none)")
    ))
    .map_err(|e| map_stdout_io_err(&e))?;
    if out.profiles.is_empty() {
        return io
            .write_stdout_line("No profiles configured.")
            .map_err(|e| map_stdout_io_err(&e));
    }
    for (name, view) in &out.profiles {
        let active = if out.default_profile.as_deref() == Some(name.as_str()) {
            " (active)"
        } else {
            ""
        };
        io.write_stdout_line(&format!(
            "[{name}]{active} url={} token={} account={} timeout={}s",
            view.url,
            if view.token.is_empty() { "(unset)" } else { &view.token },
            view.default_account.as_deref().unwrap_or("(unset)"),
            view.timeout_sec
        ))
        .map_err(|e| map_stdout_io_err(&e))?;
    }
    Ok(())
}

pub fn print_config_mutation(
    io: &mut CliIo,
    out: &ConfigMutationOutput,
    json: bool,
) -> CliResult<()> {
    if json {
        return io.write_json(out);
    }
    io.write_stdout_line(&format!(
        "Saved profile '{}' to {} (url={}, token={}, account={}, timeout={}s)",
        out.profile,
        out.config_path,
        out.settings.url,
        if out.settings.token.is_empty() {
            "(unset)"
        } else {
            &out.settings.token
        },
        out.settings.default_account.as_deref().unwrap_or("(unset)"),
        out.settings.timeout_sec
    ))
    .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_config_use(io: &mut CliIo, out: &ConfigUseOutput, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(out);
    }
    io.write_stdout_line(&format!(
        "Switched default profile to '{}' ({})",
        out.default_profile, out.config_path
    ))
    .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_chats(io: &mut CliIo, resp: &ChatListResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    if resp.chats.is_empty() {
        return io
            .write_stdout_line("No chats found.")
            .map_err(|e| map_stdout_io_err(&e));
    }
    for chat in &resp.chats {
        io.write_stdout_line(&format_chat_line(chat))
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    Ok(())
}

pub fn print_history(io: &mut CliIo, resp: &HistoryResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    if resp.messages.is_empty() {
        return io
            .write_stdout_line(&format!("No messages in chat {}.", resp.chat_id))
            .map_err(|e| map_stdout_io_err(&e));
    }
    for msg in &resp.messages {
        io.write_stdout_line(&format_message_line(msg))
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    if resp.has_more {
        io.write_stdout_line("(more messages available; pass --before <position>)")
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    Ok(())
}

pub fn print_search(io: &mut CliIo, resp: &SearchResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    if resp.users.is_empty() && resp.chats.is_empty() && resp.messages.is_empty() {
        return io
            .write_stdout_line("No results found.")
            .map_err(|e| map_stdout_io_err(&e));
    }
    for u in &resp.users {
        io.write_stdout_line(&format!(
            "[user] {} ({:?}) id={}",
            u.name, u.chatter_type, u.user_id
        ))
        .map_err(|e| map_stdout_io_err(&e))?;
    }
    for c in &resp.chats {
        io.write_stdout_line(&format!("[chat] {}", format_chat_line(c)))
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    for m in &resp.messages {
        io.write_stdout_line(&format!("[msg] {}", format_message_line(m)))
            .map_err(|e| map_stdout_io_err(&e))?;
    }
    Ok(())
}

pub fn print_p2p(io: &mut CliIo, resp: &CreateP2pResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    io.write_stdout_line(&format!("chat_id={} {}", resp.chat_id, format_chat_line(&resp.chat)))
        .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_send_response(
    io: &mut CliIo,
    resp: &SendMessageResponse,
    json: bool,
) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    io.write_stdout_line(&format!(
        "sent msg_id={} cid={} sent_at={}",
        resp.msg_id,
        resp.cid,
        resp.sent_at.to_rfc3339()
    ))
    .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_forward_response(io: &mut CliIo, resp: &ForwardResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    io.write_stdout_line(&format!(
        "forwarded count={} msg_ids=[{}] sent_at={}",
        resp.msg_ids.len(),
        resp.msg_ids.join(","),
        resp.sent_at.to_rfc3339()
    ))
    .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_ok(io: &mut CliIo, resp: &OkResponse, label: &str, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    io.write_stdout_line(&format!("{label}: ok={}", resp.ok))
        .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_download(io: &mut CliIo, out: &DownloadOutput, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(out);
    }
    io.write_stdout_line(&format!(
        "Downloaded {} bytes to {} ({})",
        out.bytes, out.path, out.mime
    ))
    .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_raw_rpc(io: &mut CliIo, resp: &RawRpcResponse, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(resp);
    }
    let pretty = serde_json::to_string_pretty(&resp.payload).unwrap_or_else(|_| "{}".to_owned());
    io.write_stdout_line(&format!(
        "command={} status={}\n{}",
        resp.command, resp.status, pretty
    ))
    .map_err(|e| map_stdout_io_err(&e))
}

pub fn print_event_line(io: &mut CliIo, event: &EventEnvelope, json: bool) -> CliResult<()> {
    if json {
        return io.write_json(event);
    }
    let line = format_event_line(event);
    io.write_stdout_line(&line)
        .map_err(|e| map_stdout_io_err(&e))
}

#[must_use]
pub fn format_event_line(event: &EventEnvelope) -> String {
    let account = event.account_id.as_deref().unwrap_or("-");
    match &event.data {
        EventData::MessageReceived(msg) => {
            let sender = msg.sender.name.as_deref().unwrap_or(&msg.sender.user_id);
            let chat = msg.chat.name.as_deref().unwrap_or(&msg.chat.chat_id);
            let text = msg.content.text.replace('\n', " ");
            format!(
                "#{} [{}] ({}) [{}] {}: {}",
                event.seq_id,
                event.event_type(),
                account,
                chat,
                sender,
                text
            )
        }
        EventData::MessageRecalled(recalled) => format!(
            "#{} [{}] ({}) chat={} msg={}",
            event.seq_id,
            event.event_type(),
            account,
            recalled.chat_id,
            recalled.msg_id
        ),
        EventData::AccountStatusChanged(changed) => format!(
            "#{} [{}] ({}) {} -> {} reason={}",
            event.seq_id,
            event.event_type(),
            account,
            changed.previous_status,
            changed.status,
            changed.reason.as_deref().unwrap_or("-")
        ),
        EventData::Heartbeat(hb) => format!(
            "#{} [heartbeat] server_time={} latest_seq_id={}",
            event.seq_id,
            hb.server_time.to_rfc3339(),
            hb.latest_seq_id
        ),
    }
}

fn format_account_line(acc: &AccountSummary) -> String {
    let user = acc
        .user_name
        .as_deref()
        .or(acc.user_id.as_deref())
        .unwrap_or("-");
    let err_part = acc
        .last_error
        .as_deref()
        .map(|e| format!(" error={e}"))
        .unwrap_or_default();
    format!(
        "{} | region={} | status={} | user={}{}",
        acc.account_id, acc.region, acc.status, user, err_part
    )
}

fn format_chat_line(chat: &ChatDetail) -> String {
    let name = chat.summary.name.as_deref().unwrap_or("(unnamed)");
    format!(
        "{} | {:?} | pos={} | {}",
        chat.summary.chat_id, chat.summary.chat_type, chat.last_position, name
    )
}

fn format_message_line(msg: &NormalizedMessage) -> String {
    let sender = msg.sender.name.as_deref().unwrap_or(&msg.sender.user_id);
    let pos = msg
        .position
        .map(|p| format!("pos={p}"))
        .unwrap_or_else(|| "pos=-".to_owned());
    let text = msg.content.text.replace('\n', " ");
    format!(
        "{} | {} | {} | {}: {}",
        msg.created_at.to_rfc3339(),
        pos,
        msg.msg_id,
        sender,
        text
    )
}
