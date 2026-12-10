//! 飞书 / Lark Web 私有协议客户端 crate。
//!
//! 提供纯 HTTP 扫码登录与 Cookie 导入、双区域 Cookie 隔离的 HTTP 传输层、
//! Frontier WebSocket 事件流（`cmd=6`、`cmd=6000`、`cmd=134`、心跳与 ACK）、
//! `/im/gateway/` Protobuf RPC、带随机抖动的令牌桶发送限流，
//! 以及流式媒体下载与 CRC32 分片上传能力。

pub mod auth;
pub mod client;
pub mod endpoints;
pub mod gateway;
pub mod media;
pub mod rate_limit;
pub mod ticket;
pub mod ws;
mod ws_proxy;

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

/// 服务端配置中 `[feishu]` 分节的标准类型别名。
pub type FeishuConfig = larkport_types::FeishuSection;

#[cfg(test)]
mod tests;
