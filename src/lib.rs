// src/lib.rs — BTDLib public API surface.

pub mod auth;
pub mod builder;
pub mod cache;
pub mod client;
pub mod dispatcher;
pub mod error;
pub mod ffi;
pub mod models;
pub mod network;
pub mod options;
pub mod proto;
pub mod runtime;
pub mod social;
pub mod state;
pub mod storage;
pub mod sync;
pub mod updates;

// Re-export high-level public interface
pub use builder::BtClientBuilder;
pub use client::BtClient;
pub use error::{BtdError, BtdResult};
pub use options::{BtdOptions, NetworkOptions, RetryPolicy};
pub use proto::{AuthorizationState, ConnectionState, SyncState};
pub use state::ClientLifecycleState;
pub use updates::Update;
