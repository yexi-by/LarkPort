//! Feishu / Lark Web private protocol client crate.
//!
//! Provides pure-HTTP QR login & cookie import, dual-region cookie-isolated HTTP transport,
//! Frontier WebSocket event streaming (`cmd=6`, `cmd=6000`, `cmd=134`, heartbeat & ACK),
//! `/im/gateway/` Protobuf RPCs, token-bucket send rate limiting with jitter, and streaming
//! media download / CRC32 chunked upload.

pub mod auth;
pub mod client;
pub mod endpoints;
pub mod gateway;
pub mod media;
pub mod rate_limit;
pub mod ticket;
pub mod ws;

pub use auth::FeishuQrLoginDriver;
pub use client::{FeishuGatewayFactory, FeishuWebClient};
pub use endpoints::{EndpointOverrides, parse_cookie_header};
pub use larkport_types::{FeishuAccountClient, FeishuClientFactory, QrLoginDriver};
pub use media::DEFAULT_UPLOAD_CHUNK_SIZE;
pub use rate_limit::SendRateLimiter;
pub use ticket::{FrontierTicket, fetch_frontier_ticket};
pub use ws::{
    DEFAULT_HEARTBEAT_INTERVAL, FRONTIER_ACCESS_KEY_SALT, build_frontier_ws_url,
    compute_frontier_access_key,
};

/// Canonical alias for the `[feishu]` server configuration section.
pub type FeishuConfig = larkport_types::FeishuSection;

#[cfg(test)]
mod tests;
