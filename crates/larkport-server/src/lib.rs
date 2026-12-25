//! 基于 Axum 与单密钥 Bearer 鉴权的 HTTP + SSE API v1 服务端。

mod auth;
mod error;
mod routes;
mod sse;
mod web_ui;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::Request;
use axum::middleware;
use axum::routing::{delete, get, post, put};
pub use larkport_types::LarkPortEngine;
use larkport_types::{LarkPortError, Result, ServerConfig};
use tokio::net::TcpListener;
use tower_http::trace::TraceLayer;

pub use crate::web_ui::is_embedded as has_embedded_web_ui;

/// 默认 SSE 心跳发送间隔（15 秒）。
pub const DEFAULT_SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// 默认 multipart 媒体上传请求体上限（200 MiB）。
pub const DEFAULT_MAX_UPLOAD_BYTES: usize = 200 * 1024 * 1024;

/// 用于调整服务端传输限制与 SSE 心跳节奏的运行时选项。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerOptions {
    pub heartbeat_interval: Duration,
    pub max_upload_bytes: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            heartbeat_interval: DEFAULT_SSE_HEARTBEAT_INTERVAL,
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
        }
    }
}

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) engine: Arc<dyn LarkPortEngine>,
    pub(crate) auth_token: Arc<str>,
    pub(crate) options: ServerOptions,
}

/// 构建完整的 API v1 Axum [`Router`]，并启用单密钥 Bearer 鉴权。
///
/// 除 `GET /api/v1/health` 外（保留为公开接口以供 Docker `HEALTHCHECK` 与存活探针使用），
/// 所有 `/api/v1/*` 路由均受 `Authorization: Bearer <auth_token>` 保护。
pub fn build_router(engine: Arc<dyn LarkPortEngine>, auth_token: String) -> Router {
    build_router_with_options(engine, auth_token, ServerOptions::default())
}

/// 使用自定义 [`ServerOptions`] 构建 API v1 [`Router`]（便于在测试与部署中调整心跳间隔或上传上限）。
pub fn build_router_with_options(
    engine: Arc<dyn LarkPortEngine>,
    auth_token: String,
    options: ServerOptions,
) -> Router {
    let state = AppState {
        engine,
        auth_token: Arc::from(auth_token),
        options,
    };

    let media_upload_route =
        post(routes::upload_media).layer(DefaultBodyLimit::max(options.max_upload_bytes));

    let trace_layer = TraceLayer::new_for_http().make_span_with(|request: &Request<_>| {
        // 仅记录请求方法与路径，省略查询字符串与 Authorization 请求头以防密钥泄漏。
        tracing::info_span!(
            "http_request",
            method = %request.method(),
            path = %request.uri().path(),
        )
    });

    let api_v1_router = Router::new()
        // 公开健康探针与 Web 控制台会话管理（在 require_bearer_auth 中放行）
        .route("/health", get(routes::health))
        .route(
            "/web/session",
            get(routes::web_session_status)
                .post(routes::web_session_login)
                .delete(routes::web_session_logout),
        )
        // 系统状态
        .route("/status", get(routes::status))
        // 账号管理与远程扫码登录
        .route("/accounts", get(routes::list_accounts))
        .route(
            "/accounts/{account_id}/qr-login/start",
            post(routes::start_qr_login),
        )
        .route(
            "/accounts/{account_id}/qr-login/{session_id}",
            get(routes::poll_qr_login),
        )
        .route(
            "/accounts/{account_id}/cookie-import",
            post(routes::import_cookie),
        )
        .route(
            "/accounts/{account_id}/reconnect",
            post(routes::reconnect_account),
        )
        .route("/accounts/{account_id}", delete(routes::delete_account))
        // 事件流（SSE）与历史回放
        .route("/events/stream", get(sse::stream_events))
        .route("/events/replay", get(routes::replay_events))
        // 会话、历史消息、单条消息查询、搜索与单聊
        .route("/chats", get(routes::list_chats))
        .route("/chats/p2p", post(routes::create_p2p))
        .route("/chats/{chat_id}", get(routes::get_chat))
        .route("/chats/{chat_id}/messages", get(routes::get_chat_messages))
        .route("/messages/{msg_id}", get(routes::get_message))
        .route("/search", get(routes::search))
        // 出站消息操作
        .route("/messages/send", post(routes::send_message))
        .route("/messages/{msg_id}/recall", post(routes::recall_message))
        .route("/messages/{msg_id}/reactions", post(routes::add_reaction))
        .route(
            "/messages/{msg_id}/reactions/{reaction}",
            delete(routes::remove_reaction),
        )
        .route("/messages/forward", post(routes::forward_messages))
        .route("/chats/{chat_id}/read", post(routes::mark_read))
        // 媒体中转
        .route("/media/upload", media_upload_route)
        .route("/media/download", get(routes::download_media))
        // 联系人、用户资料与备注管理
        .route("/contacts", get(routes::list_contacts))
        .route("/users/{user_id}/profile", get(routes::get_user_profile))
        .route("/users/{user_id}/alias", put(routes::set_user_alias))
        // 动态原始 RPC 逃生通道
        .route("/raw/rpc", post(routes::raw_rpc))
        .fallback(error::not_found_handler)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_bearer_auth,
        ))
        .with_state(state);

    Router::new()
        .nest("/api/v1", api_v1_router)
        .fallback(web_ui::serve_web_asset)
        .layer(trace_layer)
}

/// 绑定 `config.server.bind` 并运行 API v1 服务，直至收到 Ctrl+C 或 SIGTERM 信号。
pub async fn run_server(config: ServerConfig, engine: Arc<dyn LarkPortEngine>) -> Result<()> {
    run_server_with_shutdown(config, engine, shutdown_signal()).await
}

/// 绑定 `config.server.bind` 并运行 API v1 服务，直至 `shutdown` Future 完成。
pub async fn run_server_with_shutdown<F>(
    config: ServerConfig,
    engine: Arc<dyn LarkPortEngine>,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    config.validate()?;
    let auth_token = config.resolve_auth_token()?;
    let router = build_router(engine, auth_token);

    let listener = TcpListener::bind(&config.server.bind)
        .await
        .map_err(|err| {
            LarkPortError::Internal(format!(
                "HTTP 服务监听 '{}' 失败: {err}",
                config.server.bind
            ))
        })?;

    let local_addr = listener.local_addr().ok();
    tracing::info!(
        bind = %config.server.bind,
        local_addr = ?local_addr,
        web_ui_embedded = web_ui::is_embedded(),
        "LarkPort HTTP + SSE API v1 与 Web 控制台服务已开始监听"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|err| LarkPortError::Internal(format!("HTTP 服务异常终止: {err}")))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "注册 Ctrl+C 信号处理器失败");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "注册 SIGTERM 信号处理器失败");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {
            tracing::info!("收到 Ctrl+C 信号，开始优雅停机");
        }
        () = terminate => {
            tracing::info!("收到 SIGTERM 信号，开始优雅停机");
        }
    }
}
