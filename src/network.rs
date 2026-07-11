// src/network.rs — BTDLib connection establishment and handshake.

use ed25519_dalek::VerifyingKey;
use std::time::Duration;
use tokio::io::{split, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::error::{BtdError, BtdResult};
use crate::options::NetworkOptions;

pub struct ConnectedSession {
    pub session: btproto::session::Session,
    pub reader: ReadHalf<TcpStream>,
    pub writer: WriteHalf<TcpStream>,
}

/// Parses a 64-character hex public key into an Ed25519 VerifyingKey.
pub fn parse_verifying_key(hex_str: &str) -> BtdResult<VerifyingKey> {
    if hex_str.len() != 64 {
        return Err(BtdError::Internal(format!(
            "Server public key must be 64 hex characters, got {}",
            hex_str.len()
        )));
    }

    let bytes: Option<Vec<u8>> = (0..hex_str.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex_str[i..i + 2], 16).ok())
        .collect();

    let bytes = bytes.ok_or_else(|| {
        BtdError::Internal("Server public key contains invalid hex characters".into())
    })?;

    let arr: [u8; 32] = bytes.try_into().map_err(|_| {
        BtdError::Internal("Failed to convert parsed key bytes into 32-byte array".into())
    })?;

    VerifyingKey::from_bytes(&arr)
        .map_err(|e| BtdError::Internal(format!("Invalid Ed25519 public key: {e}")))
}

/// Connects to the BTProto server and completes the client cryptographic handshake.
pub async fn connect_and_handshake(
    opts: &NetworkOptions,
) -> BtdResult<ConnectedSession> {
    let addr = format!("{}:{}", opts.host, opts.port);
    tracing::info!("Connecting to server at {}...", addr);

    let stream = timeout(opts.connect_timeout, TcpStream::connect(&addr))
        .await
        .map_err(|_| BtdError::Timeout)?
        .map_err(BtdError::Io)?;

    tracing::info!("TCP connection established. Running handshake...");

    // Get verifying key
    let pubkey_str = opts
        .server_pubkey
        .as_deref()
        .ok_or_else(|| BtdError::Internal("Server public key is required for handshake".into()))?;
    
    let verifying_key = parse_verifying_key(pubkey_str)?;

    let mut stream = stream;
    let handshake_fut = btproto::handshake::client_handshake(&mut stream, &verifying_key);
    let result = timeout(
        Duration::from_secs(btproto::handshake::HANDSHAKE_TIMEOUT_SECS),
        handshake_fut,
    )
    .await
    .map_err(|_| BtdError::Timeout)?
    .map_err(BtdError::Protocol)?;

    tracing::info!("Handshake completed successfully.");

    let (reader, writer) = split(stream);
    let session = btproto::session::Session::new(result.session_id, result.keys, true);

    Ok(ConnectedSession {
        session,
        reader,
        writer,
    })
}
