pub mod account;
pub mod api;
pub mod config;
pub mod error;
pub mod event;
pub mod message;
pub mod region;
pub mod traits;

pub use account::*;
pub use api::*;
pub use async_trait::async_trait;
pub use config::*;
pub use error::*;
pub use event::*;
pub use message::*;
pub use region::*;
pub use traits::*;

/// 通过健康检查与状态接口对外暴露的工作区标准版本号。
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests;
