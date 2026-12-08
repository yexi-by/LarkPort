//! 核心多账号编排、SQLite WAL 持久化、消息补拉引擎、
//! 防自环指纹、媒体磁盘缓存与无间隙事件广播总线。

pub mod credentials;
pub mod engine;
pub mod media_cache;
pub mod store;
pub mod supervisor;

mod idempotency;
mod qr;

pub use credentials::CredentialStore;
pub use engine::LarkPortCore;
pub use larkport_types::LarkPortEngine;
pub use media_cache::MediaCache;
pub use store::Store;
pub use supervisor::CoreTiming;

#[cfg(test)]
mod tests;
