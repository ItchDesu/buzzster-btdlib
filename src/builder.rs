// src/builder.rs — BTDLib client builder.

use std::time::Duration;

use crate::auth::AuthCredentials;
use crate::client::BtClient;
use crate::error::BtdResult;
use crate::options::BtdOptions;

pub struct BtClientBuilder {
    options: BtdOptions,
    credentials: Option<AuthCredentials>,
}

impl BtClientBuilder {
    pub fn new() -> Self {
        Self {
            options: BtdOptions::default(),
            credentials: None,
        }
    }

    /// Sets the server network endpoint.
    pub fn endpoint(mut self, host: impl Into<String>, port: u32) -> Self {
        self.options.network.host = host.into();
        self.options.network.port = port;
        self
    }

    /// Sets the server Ed25519 public key hex string.
    pub fn server_pubkey(mut self, pubkey_hex: impl Into<String>) -> Self {
        self.options.network.server_pubkey = Some(pubkey_hex.into());
        self
    }

    /// Sets the local SQLite database file path.
    /// If not specified, BTDLib runs with an in-memory database.
    pub fn storage_path(mut self, path: impl Into<String>) -> Self {
        self.options.storage_path = Some(path.into());
        self
    }

    /// Sets whether the client should operate in offline mode (read-only SQLite cache access).
    pub fn offline_mode(mut self, offline: bool) -> Self {
        self.options.offline_mode = offline;
        self
    }

    /// Sets the client authentication credentials.
    /// If connected, BTDLib will auto-authenticate using these.
    pub fn credentials(mut self, identity: impl Into<String>, credential: impl Into<Vec<u8>>) -> Self {
        self.credentials = Some(AuthCredentials::new(identity, credential));
        self
    }

    /// Sets the global RPC call request timeout.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.options.request_timeout = timeout;
        self
    }

    /// Builds and initializes the BtClient instance.
    pub fn build(self) -> BtdResult<BtClient> {
        BtClient::new(self.options, self.credentials)
    }
}

impl Default for BtClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}
