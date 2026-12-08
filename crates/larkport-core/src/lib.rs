//! Core multi-account orchestration, SQLite WAL persistence, backfill engine,
//! loop-prevention fingerprints, media disk cache, and gap-free event broadcast bus.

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
