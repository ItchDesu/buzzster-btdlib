// src/options.rs — BTDLib options and policies configuration.

use crate::proto::ClientOptions as ProtoClientOptions;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct NetworkOptions {
    pub host: String,
    pub port: u32,
    pub server_pubkey: Option<String>,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
}

impl Default for NetworkOptions {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 9090,
            server_pubkey: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub multiplier: f32,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(30),
            multiplier: 2.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct BtdOptions {
    pub network: NetworkOptions,
    pub retry: RetryPolicy,
    pub storage_path: Option<String>,
    pub offline_mode: bool,
    pub request_timeout: Duration,
}

impl Default for BtdOptions {
    fn default() -> Self {
        Self {
            network: NetworkOptions::default(),
            retry: RetryPolicy::default(),
            storage_path: None,
            offline_mode: false,
            request_timeout: Duration::from_secs(10),
        }
    }
}

impl From<&ProtoClientOptions> for BtdOptions {
    fn from(proto: &ProtoClientOptions) -> Self {
        let storage_path = if proto.storage_path.is_empty() {
            None
        } else {
            Some(proto.storage_path.clone())
        };

        let server_pubkey = if proto.server_pubkey.is_empty() {
            None
        } else {
            Some(proto.server_pubkey.clone())
        };

        let timeout_val = if proto.timeout_secs == 0 {
            10
        } else {
            proto.timeout_secs
        };

        let max_retries = if proto.max_retries == 0 {
            5
        } else {
            proto.max_retries
        };

        Self {
            network: NetworkOptions {
                host: proto.host.clone(),
                port: proto.port,
                server_pubkey,
                connect_timeout: Duration::from_secs(5),
                read_timeout: Duration::from_secs(timeout_val as u64),
                write_timeout: Duration::from_secs(timeout_val as u64),
            },
            retry: RetryPolicy {
                max_attempts: max_retries,
                initial_delay: Duration::from_millis(500),
                max_delay: Duration::from_secs(30),
                multiplier: 2.0,
            },
            storage_path,
            offline_mode: proto.offline_mode,
            request_timeout: Duration::from_secs(timeout_val as u64),
        }
    }
}
