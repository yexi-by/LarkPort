//! Axum HTTP + SSE API v1 server with single-key Bearer authentication.

mod auth;
mod error;
mod routes;
mod sse;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::DefaultBodyLimit;
use axum::http::Request;
use axum::middleware;
use axum::routing::{delete, get, post};
use axum::Router;
pub use larkport_types::LarkPortEngine;
use larkport_types::{LarkPortError, Result, ServerConfig};
use tokio::net::TcpListener;
use tower_http::trace::TraceLayer;

/// Default SSE heartbeat emission interval (15 seconds).
pub const DEFAULT_SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// Default maximum multipart media upload body size (200 MiB).
pub const DEFAULT_MAX_UPLOAD_BYTES: usize = 200 * 1024 * 1024;

/// Runtime options tuning server transport limits and SSE keepalive cadence.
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

/// Builds the complete API v1 Axum [`Router`] with single-key Bearer authentication.
///
/// Every `/api/v1/*` route is protected by `Authorization: Bearer <auth_token>` EXCEPT
/// `GET /api/v1/health`, which remains public for Docker `HEALTHCHECK` and liveness probes.
pub fn build_router(engine: Arc<dyn LarkPortEngine>, auth_token: String) -> Router {
    build_router_with_options(engine, auth_token, ServerOptions::default())
}

/// Builds the API v1 [`Router`] with custom [`ServerOptions`] (useful for tuning heartbeat
/// intervals or upload limits in tests and deployments).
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
        // Log only method and path (omit query string and Authorization header so secrets never leak).
        tracing::info_span!(
            "http_request",
            method = %request.method(),
            path = %request.uri().path(),
        )
    });

    Router::new()
        // Public health probe (exempted inside require_bearer_auth for GET /api/v1/health)
        .route("/api/v1/health", get(routes::health))
        // System status
        .route("/api/v1/status", get(routes::status))
        // Accounts & remote QR login
        .route("/api/v1/accounts", get(routes::list_accounts))
        .route(
            "/api/v1/accounts/{account_id}/qr-login/start",
            post(routes::start_qr_login),
        )
        .route(
            "/api/v1/accounts/{account_id}/qr-login/{session_id}",
            get(routes::poll_qr_login),
        )
        .route(
            "/api/v1/accounts/{account_id}/cookie-import",
            post(routes::import_cookie),
        )
        .route(
            "/api/v1/accounts/{account_id}/reconnect",
            post(routes::reconnect_account),
        )
        .route("/api/v1/accounts/{account_id}", delete(routes::delete_account))
        // Event stream (SSE) & historical replay
        .route("/api/v1/events/stream", get(sse::stream_events))
        .route("/api/v1/events/replay", get(routes::replay_events))
        // Chats, history, single message lookup, search & P2P
        .route("/api/v1/chats", get(routes::list_chats))
        .route("/api/v1/chats/p2p", post(routes::create_p2p))
        .route("/api/v1/chats/{chat_id}", get(routes::get_chat))
        .route(
            "/api/v1/chats/{chat_id}/messages",
            get(routes::get_chat_messages),
        )
        .route("/api/v1/messages/{msg_id}", get(routes::get_message))
        .route("/api/v1/search", get(routes::search))
        // Outbound message operations
        .route("/api/v1/messages/send", post(routes::send_message))
        .route(
            "/api/v1/messages/{msg_id}/recall",
            post(routes::recall_message),
        )
        .route(
            "/api/v1/messages/{msg_id}/reactions",
            post(routes::add_reaction),
        )
        .route(
            "/api/v1/messages/{msg_id}/reactions/{reaction}",
            delete(routes::remove_reaction),
        )
        .route("/api/v1/messages/forward", post(routes::forward_messages))
        .route("/api/v1/chats/{chat_id}/read", post(routes::mark_read))
        // Media relay
        .route("/api/v1/media/upload", media_upload_route)
        .route("/api/v1/media/download", get(routes::download_media))
        // Dynamic raw RPC escape hatch
        .route("/api/v1/raw/rpc", post(routes::raw_rpc))
        .fallback(error::not_found_handler)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_bearer_auth,
        ))
        .with_state(state)
        .layer(trace_layer)
}

/// Binds `config.server.bind` and runs the API v1 server until Ctrl+C or SIGTERM is received.
pub async fn run_server(config: ServerConfig, engine: Arc<dyn LarkPortEngine>) -> Result<()> {
    run_server_with_shutdown(config, engine, shutdown_signal()).await
}

/// Binds `config.server.bind` and runs the API v1 server until `shutdown` completes.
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
                "failed to bind HTTP server on '{}': {err}",
                config.server.bind
            ))
        })?;

    let local_addr = listener.local_addr().ok();
    tracing::info!(
        bind = %config.server.bind,
        local_addr = ?local_addr,
        "LarkPort HTTP + SSE API v1 server listening"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|err| LarkPortError::Internal(format!("HTTP server terminated with error: {err}")))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to register Ctrl+C signal handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to register SIGTERM signal handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {
            tracing::info!("received Ctrl+C signal; starting graceful shutdown");
        }
        () = terminate => {
            tracing::info!("received SIGTERM signal; starting graceful shutdown");
        }
    }
}
