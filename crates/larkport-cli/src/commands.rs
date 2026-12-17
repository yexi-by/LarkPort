use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::DateTime;
use larkport_types::{
    ChatListQuery, CliOverrides, ContactsQuery, CookieImportRequest, CreateP2pRequest,
    ENV_LARKPORT_ACCOUNT, EventEnvelope, EventReplayQuery, EventReplayResponse, ForwardRequest,
    HistoryQuery, MarkReadRequest, MediaDownloadQuery, MediaUploadKind, QrLoginStartRequest,
    QrLoginStatus, RawRpcRequest, ReactionRequest, RecallRequest, Region, ReplayFormat, ReplyMode,
    ReplyTarget, SearchQuery, SendContent, SendMention, SendMessageRequest, ThreadScope,
    UpdateUserAliasRequest,
};
use reqwest::header::CONTENT_TYPE;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::cli::{
    AccountsArgs, AccountsCommand, AliasArgs, ChatsArgs, Cli, Commands, ConfigArgs, ConfigCommand,
    ContactsArgs, DownloadArgs, ForwardArgs, HistoryArgs, LoginArgs, P2pArgs, ProfileArgs,
    RawRpcArgs, ReactArgs, ReadArgs, RecallArgs, ReplayArgs, SearchArgs, SendArgs, WatchArgs,
};
use crate::client::LarkPortClient;
use crate::config_store::{
    ConfigUpdateParams, config_init, config_set, config_show, config_use,
    resolve_account_or_default, resolve_config_path, resolve_connection_optional,
    resolve_optional_config_path,
};
use crate::error::{CliError, CliResult, exit_code};
use crate::output::{
    CliIo, DownloadOutput, map_stdout_io_err, print_account_summary, print_accounts, print_alias,
    print_chats, print_config_mutation, print_config_show, print_config_use, print_contacts,
    print_download, print_event_line, print_forward_response, print_health, print_history,
    print_ok, print_p2p, print_profile, print_qr_login_result, print_raw_rpc, print_search,
    print_send_response, print_status,
};
use crate::qr::render_qr_terminal;
use crate::serve_wiring;
use crate::sse::{WatchOptions, WatchTiming, run_watch};

static DOWNLOAD_TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

type EnvLookup = Box<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// 注入命令执行流程的运行时钩子，便于在进程内完整测试所有 CLI 命令。
pub struct CliContext {
    env_lookup: EnvLookup,
    pub watch_timing: WatchTiming,
    pub watch_shutdown: Option<watch::Receiver<bool>>,
    pub qr_fast_poll_delay: Duration,
}

impl Default for CliContext {
    fn default() -> Self {
        Self::from_process_env()
    }
}

impl CliContext {
    #[must_use]
    pub fn from_process_env() -> Self {
        Self {
            env_lookup: Box::new(|name| std::env::var(name).ok()),
            watch_timing: WatchTiming::default(),
            watch_shutdown: None,
            qr_fast_poll_delay: Duration::from_millis(250),
        }
    }

    #[must_use]
    pub fn with_env<F>(env_lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String> + Send + Sync + 'static,
    {
        Self {
            env_lookup: Box::new(env_lookup),
            watch_timing: WatchTiming::default(),
            watch_shutdown: None,
            qr_fast_poll_delay: Duration::from_millis(5),
        }
    }

    #[must_use]
    pub fn env_var(&self, name: &str) -> Option<String> {
        (self.env_lookup)(name)
    }
}

/// 分发并执行已解析的 [`Cli`] 命令。
pub async fn execute(cli: Cli, io: &mut CliIo, ctx: &CliContext) -> CliResult<()> {
    let json = cli.json;
    let overrides = CliOverrides {
        profile: cli.profile.clone(),
        url: cli.url.clone(),
        token: cli.token.clone(),
        account: cli.account.clone(),
        timeout_sec: cli.timeout,
    };

    match cli.command {
        Commands::Serve(args) => serve_wiring::run(&args.config).await,
        Commands::Config(args) => {
            handle_config(args, cli.cli_config.as_deref(), &overrides, json, io, ctx)
        }
        Commands::Health => {
            let config_path =
                resolve_optional_config_path(cli.cli_config.as_deref(), |k| ctx.env_var(k));
            let resolved =
                resolve_connection_optional(config_path.as_deref(), &overrides, false, |k| {
                    ctx.env_var(k)
                })?;
            let client = LarkPortClient::new(&resolved.url, "", resolved.timeout_sec)?;
            let resp = client.health().await?;
            print_health(io, &resp, json)?;
            if !resp.ok {
                return Err(CliError::business(
                    "UPSTREAM_ERROR",
                    "服务端报告运行状态异常",
                    true,
                ));
            }
            Ok(())
        }
        Commands::Status => {
            let (client, _) = build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let resp = client.status().await?;
            print_status(io, &resp, json)
        }
        Commands::Login(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_login(&client, &account_id, args, json, io, ctx).await
        }
        Commands::Accounts(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_accounts(
                &client,
                args,
                cli.account.as_deref(),
                resolved.account.as_deref(),
                json,
                io,
                ctx,
            )
            .await
        }
        Commands::Watch(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_watch(&client, args, resolved.account, json, io, ctx).await
        }
        Commands::Replay(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_replay(&client, args, resolved.account, json, io).await
        }
        Commands::Chats(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_chats(&client, args, resolved.account, json, io).await
        }
        Commands::History(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_history(&client, args, resolved.account, json, io).await
        }
        Commands::Search(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_search(&client, args, resolved.account, json, io).await
        }
        Commands::P2p(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_p2p(&client, args, account_id, json, io).await
        }
        Commands::Send(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_send(&client, args, account_id, json, io).await
        }
        Commands::Reply(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_reply(&client, args, account_id, resolved.account, json, io).await
        }
        Commands::React(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_react(&client, args, account_id, json, io).await
        }
        Commands::Recall(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_recall(&client, args, account_id, json, io).await
        }
        Commands::Forward(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_forward(&client, args, account_id, json, io).await
        }
        Commands::Read(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_read(&client, args, account_id, json, io).await
        }
        Commands::Download(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_download(&client, args, account_id, json, io).await
        }
        Commands::Contacts(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_contacts(&client, args, resolved.account, json, io).await
        }
        Commands::Profile(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            handle_profile(&client, args, resolved.account, json, io).await
        }
        Commands::Alias(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_alias(&client, args, account_id, json, io).await
        }
        Commands::RawRpc(args) => {
            let (client, resolved) =
                build_authed_client(cli.cli_config.as_deref(), &overrides, ctx)?;
            let account_id = resolve_account_or_default(&resolved);
            handle_raw_rpc(&client, args, account_id, json, io).await
        }
    }
}

fn build_authed_client(
    cli_config: Option<&Path>,
    overrides: &CliOverrides,
    ctx: &CliContext,
) -> CliResult<(LarkPortClient, larkport_types::ResolvedCliProfile)> {
    let config_path = resolve_optional_config_path(cli_config, |k| ctx.env_var(k));
    let resolved =
        resolve_connection_optional(config_path.as_deref(), overrides, true, |k| ctx.env_var(k))?;
    let client = LarkPortClient::new(&resolved.url, resolved.token.clone(), resolved.timeout_sec)?;
    Ok((client, resolved))
}

fn handle_config(
    args: ConfigArgs,
    cli_config: Option<&Path>,
    overrides: &CliOverrides,
    json: bool,
    io: &mut CliIo,
    ctx: &CliContext,
) -> CliResult<()> {
    let path = resolve_config_path(cli_config, |k| ctx.env_var(k))?;
    match args.action {
        ConfigCommand::Init { force } => {
            let out = config_init(
                &path,
                ConfigUpdateParams {
                    profile: overrides.profile.clone(),
                    url: overrides.url.clone(),
                    token: overrides.token.clone(),
                    account: overrides.account.clone(),
                    timeout_sec: overrides.timeout_sec,
                    set_default: true,
                    force,
                },
            )?;
            print_config_mutation(io, &out, json)
        }
        ConfigCommand::Set { set_default } => {
            let out = config_set(
                &path,
                ConfigUpdateParams {
                    profile: overrides.profile.clone(),
                    url: overrides.url.clone(),
                    token: overrides.token.clone(),
                    account: overrides.account.clone(),
                    timeout_sec: overrides.timeout_sec,
                    set_default,
                    force: false,
                },
                |k| ctx.env_var(k),
            )?;
            print_config_mutation(io, &out, json)
        }
        ConfigCommand::Show { reveal } => {
            let out = config_show(&path, overrides.profile.as_deref(), reveal)?;
            print_config_show(io, &out, json)
        }
        ConfigCommand::Use { profile } => {
            let out = config_use(&path, &profile)?;
            print_config_use(io, &out, json)
        }
    }
}

async fn handle_login(
    client: &LarkPortClient,
    account_id: &str,
    args: LoginArgs,
    json: bool,
    io: &mut CliIo,
    ctx: &CliContext,
) -> CliResult<()> {
    let region = Region::from(args.region);

    if let Some(cookie) = args.cookie {
        if cookie.trim().is_empty() {
            return Err(CliError::invalid_arg("--cookie 不能为空"));
        }
        let summary = client
            .import_cookie(account_id, &CookieImportRequest { region, cookie })
            .await?;
        return print_account_summary(io, &summary, json);
    }

    let start = client
        .start_qr_login(account_id, &QrLoginStartRequest { region })
        .await?;

    let qr = render_qr_terminal(&start.qr_content)?;
    io.write_stderr_line(&format!(
        "请使用 {} 客户端扫描下方二维码登录账号 '{}'（有效期 {} 秒）：",
        region, account_id, start.expires_in
    ));
    io.write_stderr_line(&qr);

    let deadline =
        Instant::now() + Duration::from_secs(start.expires_in.saturating_add(60).max(30));
    let mut last_status: Option<QrLoginStatus> = None;

    loop {
        let tick_start = Instant::now();
        let poll = client
            .poll_qr_login(account_id, &start.session_id, args.poll_wait)
            .await?;

        if last_status != Some(poll.status) {
            last_status = Some(poll.status);
            match poll.status {
                QrLoginStatus::Waiting => {
                    io.write_stderr_line("正在等待扫描二维码...");
                }
                QrLoginStatus::Scanned => {
                    io.write_stderr_line("二维码已扫描，请在手机端确认登录...");
                }
                QrLoginStatus::Confirmed => {
                    io.write_stderr_line("登录已确认。");
                    return print_qr_login_result(io, &poll, json);
                }
                QrLoginStatus::Expired => {
                    let msg = poll
                        .message
                        .unwrap_or_else(|| "二维码登录会话已过期".to_owned());
                    return Err(CliError::business("UPSTREAM_ERROR", msg, false));
                }
                QrLoginStatus::Canceled => {
                    let msg = poll
                        .message
                        .unwrap_or_else(|| "用户已取消二维码登录".to_owned());
                    return Err(CliError::business("UPSTREAM_ERROR", msg, false));
                }
            }
        } else if poll.status == QrLoginStatus::Confirmed {
            return print_qr_login_result(io, &poll, json);
        }

        if Instant::now() >= deadline {
            return Err(CliError::business(
                "UPSTREAM_ERROR",
                "等待二维码登录确认超时",
                true,
            ));
        }

        if tick_start.elapsed() < Duration::from_millis(100) && !ctx.qr_fast_poll_delay.is_zero() {
            tokio::time::sleep(ctx.qr_fast_poll_delay).await;
        }
    }
}

async fn handle_accounts(
    client: &LarkPortClient,
    args: AccountsArgs,
    explicit_flag_account: Option<&str>,
    resolved_account: Option<&str>,
    json: bool,
    io: &mut CliIo,
    ctx: &CliContext,
) -> CliResult<()> {
    match args.action {
        AccountsCommand::List => {
            let resp = client.list_accounts().await?;
            print_accounts(io, &resp, json)
        }
        AccountsCommand::Status { account_id } => {
            let target = account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    explicit_flag_account
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                });

            let resp = client.list_accounts().await?;
            if let Some(target_id) = target {
                let acc = resp
                    .accounts
                    .into_iter()
                    .find(|a| a.account_id == target_id)
                    .ok_or_else(|| {
                        CliError::business(
                            "ACCOUNT_NOT_FOUND",
                            format!("未找到账号 '{target_id}'"),
                            false,
                        )
                    })?;
                print_account_summary(io, &acc, json)
            } else {
                print_accounts(io, &resp, json)
            }
        }
        AccountsCommand::Reconnect { account_id } => {
            let target = account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(resolved_account)
                .unwrap_or("default");
            let resp = client.reconnect_account(target).await?;
            if json {
                return io.write_json(&resp);
            }
            if let Ok(summary) =
                serde_json::from_value::<larkport_types::AccountSummary>(resp.clone())
            {
                return print_account_summary(io, &summary, false);
            }
            io.write_stdout_line(&format!("已为账号 '{target}' 发起重连请求"))
                .map_err(|e| map_stdout_io_err(&e))
        }
        AccountsCommand::Remove {
            account_id,
            purge_data,
        } => {
            let env_account = ctx
                .env_var(ENV_LARKPORT_ACCOUNT)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            let target = account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    explicit_flag_account
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
                .or(env_account)
                .ok_or_else(|| {
                    CliError::invalid_arg(
                        "缺少要移除的 account_id；请传入 <account_id> 或 --account <id>",
                    )
                })?;

            let resp = client.delete_account(&target, purge_data).await?;
            let label = if purge_data {
                format!("移除账号 '{target}'（同时清除历史数据）")
            } else {
                format!("移除账号 '{target}'")
            };
            print_ok(io, &resp, &label, json)
        }
    }
}

async fn handle_watch(
    client: &LarkPortClient,
    args: WatchArgs,
    resolved_account: Option<String>,
    json: bool,
    io: &mut CliIo,
    ctx: &CliContext,
) -> CliResult<()> {
    let account = if args.all_accounts {
        None
    } else {
        resolved_account
    };

    let opts = WatchOptions {
        account,
        cursor_file: args.cursor_file,
        since: args.since,
        from_now: args.from_now,
        include_backfill: !args.no_backfill,
        include_heartbeats: args.include_heartbeats,
        json,
        timing: ctx.watch_timing,
    };

    if let Some(shutdown_rx) = ctx.watch_shutdown.clone() {
        return run_watch(client, &opts, io, shutdown_rx).await;
    }

    let (tx, rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = tx.send(true);
        }
    });

    let result = run_watch(client, &opts, io, rx).await;
    signal_task.abort();
    result
}

async fn handle_replay(
    client: &LarkPortClient,
    args: ReplayArgs,
    resolved_account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let since_ts = match args.since_time {
        Some(raw) => Some(parse_rfc3339(&raw, "--since-time")?),
        None => None,
    };
    let until_ts = match args.until_time {
        Some(raw) => Some(parse_rfc3339(&raw, "--until-time")?),
        None => None,
    };

    let query = EventReplayQuery {
        account: resolved_account,
        chat_id: args.chat,
        limit: args.last,
        since_seq: args.since,
        since_ts,
        until_ts,
        format: Some(if json {
            ReplayFormat::Ndjson
        } else {
            ReplayFormat::Json
        }),
    };

    let mut resp = client.open_replay(&query).await?;
    let content_type = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    let is_json_envelope =
        content_type.contains("application/json") && !content_type.contains("ndjson");

    if is_json_envelope {
        let body = resp
            .text()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        let parsed: EventReplayResponse = serde_json::from_str(&body).map_err(|err| {
            CliError::business("UPSTREAM_ERROR", format!("解析回放响应失败：{err}"), false)
        })?;
        for ev in &parsed.events {
            if let Err(err) = print_event_line(io, ev, json) {
                if err.exit_code == exit_code::SUCCESS {
                    return Ok(());
                }
                return Err(err);
            }
        }
        return Ok(());
    }

    // 使用 UTF-8 字符边界安全的行缓冲逐行流式解析 NDJSON。
    let mut line_buf: Vec<u8> = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|err| CliError::from_reqwest(&err))?
    {
        for &byte in &chunk {
            if byte == b'\n' {
                if line_buf.last() == Some(&b'\r') {
                    line_buf.pop();
                }
                if !emit_replay_ndjson_line(&line_buf, json, io)? {
                    return Ok(());
                }
                line_buf.clear();
            } else {
                line_buf.push(byte);
            }
        }
    }

    if !line_buf.is_empty() {
        if line_buf.last() == Some(&b'\r') {
            line_buf.pop();
        }
        let _ = emit_replay_ndjson_line(&line_buf, json, io)?;
    }

    Ok(())
}

fn emit_replay_ndjson_line(buf: &[u8], json: bool, io: &mut CliIo) -> CliResult<bool> {
    let raw = String::from_utf8_lossy(buf);
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(true);
    }

    let envelope: EventEnvelope = serde_json::from_str(trimmed).map_err(|err| {
        CliError::business(
            "UPSTREAM_ERROR",
            format!("服务端返回了无效的 NDJSON 事件行：{err}"),
            false,
        )
    })?;

    match print_event_line(io, &envelope, json) {
        Ok(()) => Ok(true),
        Err(err) if err.exit_code == exit_code::SUCCESS => Ok(false),
        Err(err) => Err(err),
    }
}

async fn handle_chats(
    client: &LarkPortClient,
    args: ChatsArgs,
    resolved_account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let query = ChatListQuery {
        account: resolved_account,
        query: args.query,
        limit: args.limit,
        refresh: args.refresh,
    };
    let resp = client.list_chats(&query).await?;
    print_chats(io, &resp, json)
}

async fn handle_history(
    client: &LarkPortClient,
    args: HistoryArgs,
    resolved_account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let query = HistoryQuery {
        account: resolved_account,
        limit: args.limit,
        before_position: args.before,
        source: args.source.into(),
    };
    let resp = client.history(&args.chat_id, &query).await?;
    print_history(io, &resp, json)
}

async fn handle_search(
    client: &LarkPortClient,
    args: SearchArgs,
    resolved_account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    if args.query.trim().is_empty() {
        return Err(CliError::invalid_arg("搜索关键词不能为空"));
    }
    let query = SearchQuery {
        account: resolved_account,
        q: args.query,
        scope: args.scope.into(),
        limit: args.limit,
    };
    let resp = client.search(&query).await?;
    print_search(io, &resp, json)
}

async fn handle_p2p(
    client: &LarkPortClient,
    args: P2pArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = client
        .create_p2p(&CreateP2pRequest {
            account_id,
            user_id: args.user_id,
        })
        .await?;
    print_p2p(io, &resp, json)
}

async fn handle_send(
    client: &LarkPortClient,
    args: SendArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let mentions = parse_mentions(&args.mentions)?;

    if args.title.is_some() && args.markdown.is_none() {
        return Err(CliError::invalid_arg("--title 只能与 --markdown 配合使用"));
    }
    if !mentions.is_empty()
        && (args.file.is_some() || args.image.is_some() || args.user_card.is_some())
    {
        return Err(CliError::invalid_arg(
            "--at 提及参数仅支持与 --text 或 --markdown 配合使用",
        ));
    }

    let content = if let Some(text) = args.text {
        SendContent::Text { text, mentions }
    } else if let Some(text) = args.markdown {
        SendContent::Markdown {
            text,
            title: args.title,
            mentions,
        }
    } else if let Some(path) = args.image {
        let (filename, mime, bytes) = read_upload_file(&path)?;
        let uploaded = client
            .upload_media(&account_id, MediaUploadKind::Image, filename, mime, bytes)
            .await?;
        SendContent::Image {
            media_key: uploaded.media_key,
        }
    } else if let Some(path) = args.file {
        let (filename, mime, bytes) = read_upload_file(&path)?;
        let uploaded = client
            .upload_media(&account_id, MediaUploadKind::File, filename, mime, bytes)
            .await?;
        SendContent::File {
            media_key: uploaded.media_key,
            filename: uploaded.filename,
            size: Some(uploaded.size),
            mime: Some(uploaded.mime),
        }
    } else if let Some(user_id) = args.user_card {
        let uid = user_id.trim();
        if uid.is_empty() {
            return Err(CliError::invalid_arg("--user-card 不能为空"));
        }
        SendContent::ShareUser {
            user_id: uid.to_owned(),
        }
    } else {
        return Err(CliError::invalid_arg(
            "必须提供 --text、--markdown、--file、--image 或 --user-card 之一",
        ));
    };

    let reply = if let Some(root_id) = args.root {
        Some(ReplyTarget {
            mode: ReplyMode::Thread,
            target_msg_id: root_id,
        })
    } else {
        args.quote.map(|quote_id| ReplyTarget {
            mode: ReplyMode::Quote,
            target_msg_id: quote_id,
        })
    };

    let req = SendMessageRequest {
        account_id,
        chat_id: args.chat,
        content,
        reply,
    };
    let resp = client.send_message(&req).await?;
    print_send_response(io, &resp, json)
}

async fn handle_reply(
    client: &LarkPortClient,
    args: crate::cli::ReplyArgs,
    account_id: String,
    lookup_account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let mentions = parse_mentions(&args.mentions)?;

    if args.title.is_some() && args.markdown.is_none() {
        return Err(CliError::invalid_arg("--title 只能与 --markdown 配合使用"));
    }

    let (chat_id, reply_target) = if let Some(chat_id) = args.chat {
        let mode = args.mode.map(ReplyMode::from).unwrap_or(ReplyMode::Quote);
        (
            chat_id,
            ReplyTarget {
                mode,
                target_msg_id: args.msg_id,
            },
        )
    } else {
        let orig = client.get_message(&args.msg_id, lookup_account).await?;
        let mode = args.mode.map(ReplyMode::from).unwrap_or_else(|| {
            if orig.thread.scope == ThreadScope::Topic
                || orig.chat.is_thread_chat
                || orig.thread.reply_anchor.is_some()
            {
                ReplyMode::Thread
            } else {
                ReplyMode::Quote
            }
        });
        let target_msg_id = match mode {
            ReplyMode::Thread => orig.thread.reply_anchor.unwrap_or(args.msg_id),
            ReplyMode::Quote => args.msg_id,
        };
        (
            orig.chat.chat_id,
            ReplyTarget {
                mode,
                target_msg_id,
            },
        )
    };

    let content = if let Some(text) = args.text {
        SendContent::Text { text, mentions }
    } else if let Some(text) = args.markdown {
        SendContent::Markdown {
            text,
            title: args.title,
            mentions,
        }
    } else {
        return Err(CliError::invalid_arg(
            "回复消息必须提供 --text 或 --markdown",
        ));
    };

    let req = SendMessageRequest {
        account_id,
        chat_id,
        content,
        reply: Some(reply_target),
    };
    let resp = client.send_message(&req).await?;
    print_send_response(io, &resp, json)
}

async fn handle_react(
    client: &LarkPortClient,
    args: ReactArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = if args.remove {
        client
            .remove_reaction(&args.msg_id, &args.reaction, &account_id)
            .await?
    } else {
        client
            .add_reaction(
                &args.msg_id,
                &ReactionRequest {
                    account_id,
                    reaction: args.reaction.clone(),
                },
            )
            .await?
    };

    let action = if args.remove {
        format!("移除表情回应 '{}'", args.reaction)
    } else {
        format!("添加表情回应 '{}'", args.reaction)
    };
    print_ok(io, &resp, &action, json)
}

async fn handle_recall(
    client: &LarkPortClient,
    args: RecallArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = client
        .recall_message(&args.msg_id, &RecallRequest { account_id })
        .await?;
    print_ok(io, &resp, &format!("撤回消息 {}", args.msg_id), json)
}

async fn handle_forward(
    client: &LarkPortClient,
    args: ForwardArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = client
        .forward_messages(&ForwardRequest {
            account_id,
            msg_ids: args.msg_ids,
            to_chat_id: args.to_chat_id,
            merge: args.merge,
        })
        .await?;
    print_forward_response(io, &resp, json)
}

async fn handle_read(
    client: &LarkPortClient,
    args: ReadArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    if args.max_position.is_none() && args.msg_ids.is_empty() {
        return Err(CliError::invalid_arg(
            "--max-position 与 --msg 至少需要提供一个",
        ));
    }

    let resp = client
        .mark_read(
            &args.chat_id,
            &MarkReadRequest {
                account_id,
                max_position: args.max_position,
                msg_ids: args.msg_ids,
            },
        )
        .await?;
    print_ok(
        io,
        &resp,
        &format!("标记会话 {} 为已读", args.chat_id),
        json,
    )
}

async fn handle_download(
    client: &LarkPortClient,
    args: DownloadArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let query = MediaDownloadQuery {
        account_id,
        chat_id: args.chat.clone(),
        msg_id: args.msg.clone(),
        media_key: args.key.clone(),
    };

    let (mut resp, mime, filename) = client.open_media_download(&query).await?;

    if let Some(parent) = args.output.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|err| {
            CliError::invalid_arg(format!("创建输出目录 '{}' 失败：{err}", parent.display()))
        })?;
    }

    let tmp_path = sibling_temp_path(&args.output);
    let mut written_bytes: u64 = 0;

    let stream_res: CliResult<()> = async {
        let mut file = fs::File::create(&tmp_path).map_err(|err| {
            CliError::invalid_arg(format!(
                "创建临时下载文件 '{}' 失败：{err}",
                tmp_path.display()
            ))
        })?;

        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?
        {
            file.write_all(&chunk).map_err(|err| {
                CliError::business("INTERNAL_ERROR", format!("写入下载文件失败：{err}"), false)
            })?;
            written_bytes = written_bytes.saturating_add(chunk.len() as u64);
        }

        file.sync_all().map_err(|err| {
            CliError::business("INTERNAL_ERROR", format!("刷盘下载文件失败：{err}"), false)
        })?;
        Ok(())
    }
    .await;

    if let Err(err) = stream_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, &args.output) {
        let _ = fs::remove_file(&tmp_path);
        return Err(CliError::invalid_arg(format!(
            "落盘下载文件 '{}' 失败：{err}",
            args.output.display()
        )));
    }

    let out = DownloadOutput {
        path: args.output.display().to_string(),
        bytes: written_bytes,
        mime,
        filename,
        chat_id: args.chat,
        msg_id: args.msg,
        media_key: args.key,
    };
    print_download(io, &out, json)
}

async fn handle_contacts(
    client: &LarkPortClient,
    args: ContactsArgs,
    account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = client
        .list_contacts(&ContactsQuery {
            account,
            limit: args.limit,
        })
        .await?;
    print_contacts(io, &resp, json)
}

async fn handle_profile(
    client: &LarkPortClient,
    args: ProfileArgs,
    account: Option<String>,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = client.get_user_profile(&args.user_id, account).await?;
    print_profile(io, &resp, json)
}

async fn handle_alias(
    client: &LarkPortClient,
    args: AliasArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let resp = client
        .set_user_alias(
            &args.user_id,
            &UpdateUserAliasRequest {
                account_id,
                alias: args.alias,
                memo_text: args.memo,
                contact_token: args.contact_token,
            },
        )
        .await?;
    print_alias(io, &resp, json)
}

async fn handle_raw_rpc(
    client: &LarkPortClient,
    args: RawRpcArgs,
    account_id: String,
    json: bool,
    io: &mut CliIo,
) -> CliResult<()> {
    let payload: serde_json::Value = match args.payload {
        Some(raw) => serde_json::from_str(&raw)
            .map_err(|err| CliError::invalid_arg(format!("--payload 不是合法的 JSON：{err}")))?,
        None => serde_json::json!({}),
    };

    let resp = client
        .raw_rpc(&RawRpcRequest {
            account_id,
            command: args.command,
            payload,
        })
        .await?;
    print_raw_rpc(io, &resp, json)
}

fn parse_rfc3339(raw: &str, flag: &str) -> CliResult<chrono::DateTime<chrono::Utc>> {
    DateTime::parse_from_rfc3339(raw.trim())
        .map(|dt| dt.with_timezone(&chrono::Utc))
        .map_err(|err| {
            CliError::invalid_arg(format!("{flag} 的 RFC3339 时间戳 '{raw}' 格式无效：{err}"))
        })
}

pub fn parse_mentions(entries: &[String]) -> CliResult<Vec<SendMention>> {
    let mut mentions = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some((uid, name)) = entry.split_once(':') else {
            return Err(CliError::invalid_arg(format!(
                "--at 参数值 '{entry}' 格式无效，应为 '<user_id>:<name>'"
            )));
        };
        let uid = uid.trim();
        let name = name.trim();
        if uid.is_empty() || name.is_empty() {
            return Err(CliError::invalid_arg(format!(
                "--at 参数值 '{entry}' 格式无效，user_id 与 name 均不能为空"
            )));
        }
        mentions.push(SendMention {
            user_id: uid.to_owned(),
            name: name.to_owned(),
        });
    }
    Ok(mentions)
}

fn read_upload_file(path: &Path) -> CliResult<(String, &'static str, Vec<u8>)> {
    let bytes = fs::read(path).map_err(|err| {
        CliError::invalid_arg(format!("读取本地文件 '{}' 失败：{err}", path.display()))
    })?;
    let filename = path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("upload.bin")
        .to_owned();
    let mime = guess_mime_from_path(path);
    Ok((filename, mime, bytes))
}

#[must_use]
pub fn guess_mime_from_path(path: &Path) -> &'static str {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase());
    match ext.as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("bmp") => "image/bmp",
        Some("svg") => "image/svg+xml",
        Some("pdf") => "application/pdf",
        Some("txt" | "log") => "text/plain",
        Some("md" | "markdown") => "text/markdown",
        Some("json") => "application/json",
        Some("csv") => "text/csv",
        Some("zip") => "application/zip",
        Some("gz" | "tgz") => "application/gzip",
        Some("mp4") => "video/mp4",
        Some("mp3") => "audio/mpeg",
        Some("wav") => "audio/wav",
        Some("ogg" | "opus") => "audio/ogg",
        _ => "application/octet-stream",
    }
}

fn sibling_temp_path(target: &Path) -> PathBuf {
    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("download");
    let seq = DOWNLOAD_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{file_name}.{}.{seq}.part", std::process::id());
    match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}
