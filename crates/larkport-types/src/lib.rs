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

/// Canonical workspace crate version string exposed in health/status endpoints.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests;
