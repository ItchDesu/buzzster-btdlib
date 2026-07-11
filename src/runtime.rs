// src/runtime.rs — BTDLib async runtime manager and tasks.

use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::sleep;

use crate::auth::AuthCredentials;
use crate::cache::Cache;
use crate::dispatcher::{ApplyCommand, Dispatcher, PendingRequest};
use crate::error::{BtdError, BtdResult};
use crate::models::SessionInfo;
use crate::network::connect_and_handshake;
use crate::options::BtdOptions;
use crate::proto::{AuthorizationState, ConnectionState};
use crate::state::ClientState;
use crate::storage::Storage;
use crate::updates;

#[derive(Debug)]
pub struct OutgoingRequest {
    pub request_id: u64,
    pub method_id: u32,
    pub payload: Vec<u8>,
}

/// A synchronous in-memory reader that implements AsyncRead.
/// Used to pass pre-read raw frames to the stateful Session decryptor without blocking or yielding.
struct CursorReader {
    buf: Vec<u8>,
    pos: usize,
}

impl AsyncRead for CursorReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let remaining = self.buf.len() - self.pos;
        let to_read = std::cmp::min(remaining, buf.remaining());
        if to_read > 0 {
            buf.put_slice(&self.buf[self.pos..self.pos + to_read]);
            self.pos += to_read;
        }
        std::task::Poll::Ready(Ok(()))
    }
}

pub struct Runtime {
    options: BtdOptions,
    state: Arc<RwLock<ClientState>>,
    cache: Arc<RwLock<Cache>>,
    storage: Storage,
    pending_requests: Arc<Mutex<HashMap<u64, PendingRequest>>>,
    update_bcast: broadcast::Sender<updates::Update>,
    auth_credentials: Arc<Mutex<Option<AuthCredentials>>>,
    shutdown_rx: watch::Receiver<bool>,
}

impl Runtime {
    pub fn new(
        options: BtdOptions,
        state: Arc<RwLock<ClientState>>,
        cache: Arc<RwLock<Cache>>,
        storage: Storage,
        pending_requests: Arc<Mutex<HashMap<u64, PendingRequest>>>,
        update_bcast: broadcast::Sender<updates::Update>,
        auth_credentials: Arc<Mutex<Option<AuthCredentials>>>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            options,
            state,
            cache,
            storage,
            pending_requests,
            update_bcast,
            auth_credentials,
            shutdown_rx,
        }
    }

    /// Spawns the connection manager, dispatcher, and update applier tasks.
    /// Returns the channels and the list of JoinHandles for the tasks.
    pub fn start(self) -> (mpsc::Sender<OutgoingRequest>, mpsc::Sender<ApplyCommand>, Vec<tokio::task::JoinHandle<()>>) {
        let (outgoing_tx, outgoing_rx) = mpsc::channel::<OutgoingRequest>(128);
        let (incoming_tx, incoming_rx) = mpsc::channel::<Vec<u8>>(128);
        let (apply_tx, apply_rx) = mpsc::channel::<ApplyCommand>(256);
        let mut handles = Vec::new();

        // Arc clone for tasks
        let dispatcher = Dispatcher::new(Arc::clone(&self.pending_requests), apply_tx.clone());

        // 1. Spawn Dispatcher Task
        let mut shutdown_rx_disp = self.shutdown_rx.clone();
        let mut incoming_rx_disp = incoming_rx;
        let handle_disp = tokio::spawn(async move {
            tracing::info!("DispatcherTask started.");
            loop {
                tokio::select! {
                    _ = shutdown_rx_disp.changed() => {
                        if *shutdown_rx_disp.borrow() {
                            break;
                        }
                    }
                    payload = incoming_rx_disp.recv() => {
                        if let Some(data) = payload {
                            if let Err(e) = dispatcher.dispatch_envelope(&data).await {
                                tracing::error!("Error dispatching envelope: {:?}", e);
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
            tracing::info!("DispatcherTask stopped.");
        });
        handles.push(handle_disp);

        // 2. Spawn Update Applier Task
        let mut shutdown_rx_app = self.shutdown_rx.clone();
        let mut apply_rx_app = apply_rx;
        let cache_app = Arc::clone(&self.cache);
        let storage_app = self.storage.clone();
        let state_app = Arc::clone(&self.state);
        let update_bcast_app = self.update_bcast.clone();
        let pending_req_app = Arc::clone(&self.pending_requests);

        let handle_app = tokio::spawn(async move {
            tracing::info!("UpdateApplierTask started.");
            loop {
                tokio::select! {
                    _ = shutdown_rx_app.changed() => {
                        if *shutdown_rx_app.borrow() {
                            break;
                        }
                    }
                    cmd = apply_rx_app.recv() => {
                        if let Some(command) = cmd {
                            match command {
                                ApplyCommand::UpdateProfile(p) => {
                                    let proto_p = crate::proto::UserProfile::from(p.clone());
                                    // Transactional safety: persist to disk first, update memory cache only on success
                                    match storage_app.save_profile(p.clone()).await {
                                        Ok(_) => {
                                            {
                                                let mut c = cache_app.write().unwrap();
                                                c.set_profile(p);
                                            }
                                            let _ = update_bcast_app.send(updates::profile_changed(proto_p));
                                        }
                                        Err(e) => {
                                            tracing::error!("Failed to persist profile to SQLite: {:?}", e);
                                        }
                                    }
                                }
                                ApplyCommand::UpdateBalance(b) => {
                                    let proto_b = crate::proto::BalanceSnapshot::from(b.clone());
                                    // Transactional safety: persist to disk first, update memory cache only on success
                                    match storage_app.save_balance(b.clone()).await {
                                        Ok(_) => {
                                            {
                                                let mut c = cache_app.write().unwrap();
                                                c.set_balance(b);
                                            }
                                            let _ = update_bcast_app.send(updates::balance_changed(proto_b));
                                        }
                                        Err(e) => {
                                            tracing::error!("Failed to persist balance to SQLite: {:?}", e);
                                        }
                                    }
                                }
                                ApplyCommand::AddTransaction(t) => {
                                    let proto_t = crate::proto::Transaction::from(t.clone());
                                    // Transactional safety: persist to disk first, update memory cache only on success
                                    match storage_app.save_transaction(t.clone()).await {
                                        Ok(_) => {
                                            {
                                                let mut c = cache_app.write().unwrap();
                                                c.add_transaction(t);
                                            }
                                            let _ = update_bcast_app.send(updates::transaction_added(proto_t));
                                        }
                                        Err(e) => {
                                            tracing::error!("Failed to persist transaction to SQLite: {:?}", e);
                                        }
                                    }
                                }
                                ApplyCommand::UpdateConnection(conn_state) => {
                                    {
                                        let mut s = state_app.write().unwrap();
                                        s.set_connection(conn_state);
                                    }
                                    let _ = update_bcast_app.send(updates::connection_state(conn_state));
                                }
                                ApplyCommand::UpdateAuth(auth_state) => {
                                    {
                                        let mut s = state_app.write().unwrap();
                                        s.set_authorization(auth_state);
                                    }
                                    let _ = update_bcast_app.send(updates::auth_state(auth_state));
                                }
                                ApplyCommand::SessionExpired => {
                                    {
                                        let mut s = state_app.write().unwrap();
                                        s.set_authorization(AuthorizationState::SessionExpired);
                                    }
                                    let _ = storage_app.clear_active_session().await;
                                    let _ = update_bcast_app.send(updates::session_expired());

                                    // Cancel all pending calls
                                    let mut pending = pending_req_app.lock().unwrap();
                                    for (_, req) in pending.drain() {
                                        let _ = req.response_tx.send(Err(BtdError::Timeout));
                                    }
                                }
                                ApplyCommand::Broadcast(update) => {
                                    let _ = update_bcast_app.send(update);
                                }
                                ApplyCommand::SyncProgress(state, pct, msg) => {
                                    {
                                        let mut s = state_app.write().unwrap();
                                        s.set_sync(state);
                                    }
                                    let _ = update_bcast_app.send(updates::sync_progress(state, pct, msg));
                                }
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
            tracing::info!("UpdateApplierTask stopped.");
        });
        handles.push(handle_app);

        // 3. Spawn Network Task (Connection Manager)
        let offline_mode = self.options.offline_mode;
        let shutdown_rx_net = self.shutdown_rx.clone();
        let options_net = self.options.clone();
        let storage_net = self.storage.clone();
        let apply_tx_net = apply_tx.clone();
        let auth_creds_net = Arc::clone(&self.auth_credentials);

        let handle_net = tokio::spawn(async move {
            tracing::info!("NetworkTask started.");
            if offline_mode {
                tracing::info!("Client is operating in OFFLINE mode. Network task idling.");
                let _ = apply_tx_net.send(ApplyCommand::UpdateConnection(
                    ConnectionState::Disconnected,
                )).await;
                return;
            }

            let mut shutdown = shutdown_rx_net;
            let mut outgoing_rx_net = outgoing_rx;
            let mut backoff = options_net.retry.initial_delay;
            let mut attempt = 0;

            loop {
                if *shutdown.borrow() {
                    break;
                }

                // Connect & handshake
                let _ = apply_tx_net.send(ApplyCommand::UpdateConnection(
                    ConnectionState::Connecting,
                )).await;

                match connect_and_handshake(&options_net.network).await {
                    Ok(mut conn) => {
                        // Connection success
                        tracing::info!("Network connected and authenticated.");
                        attempt = 0;
                        backoff = options_net.retry.initial_delay;

                        let _ = apply_tx_net.send(ApplyCommand::UpdateConnection(
                            ConnectionState::Connected,
                        )).await;

                        // Save session to SQLite
                        let session_info = SessionInfo {
                            session_id: conn.session.session_id.to_vec(),
                            created_at_ms: std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_millis() as u64,
                            key_epoch: 0,
                            server_ver: 1,
                            rtt_hint_us: 1000,
                            active: true,
                        };
                        let _ = storage_net.save_session(session_info).await;

                        // Auto authenticate if credentials exist
                        let creds = {
                            let guard = auth_creds_net.lock().unwrap();
                            guard.clone()
                        };

                        if let Some(c) = creds {
                            let _ = apply_tx_net.send(ApplyCommand::UpdateAuth(
                                AuthorizationState::Authenticating,
                            )).await;

                            let auth_env = btproto::proto::BtEnvelope {
                                method_id: btproto::proto::MethodId::MethodAuthReq as u32,
                                request_id: 1, // handshake-specific request ID
                                payload: btproto::proto::AuthRequest {
                                    identity: c.identity,
                                    credential: c.credential,
                                    client_ver: 1,
                                    totp_code: String::new(),
                                }
                                .encode_to_vec(),
                            };

                            let mut writer = &mut conn.writer;
                            if let Err(e) = conn.session.send_data(&mut writer, &auth_env.encode_to_vec(), 0).await {
                                tracing::error!("Failed to send auth payload: {:?}", e);
                                // will fall back to reconnect logic below
                            }
                        }

                        // Run full-duplex reader/writer loop
                        let loop_res = Self::connection_loop(
                            &mut conn.session,
                            conn.reader,
                            &mut conn.writer,
                            &incoming_tx,
                            &mut outgoing_rx_net,
                            &mut shutdown,
                        )
                        .await;

                        if let Err(e) = loop_res {
                            tracing::error!("Connection loop exited with error: {:?}", e);
                        }

                        let _ = apply_tx_net.send(ApplyCommand::UpdateConnection(
                            ConnectionState::Disconnected,
                        )).await;
                    }
                    Err(e) => {
                        attempt += 1;
                        tracing::warn!(
                            "Connection attempt {} failed: {:?}. Retrying in {:?}...",
                            attempt,
                            e,
                            backoff
                        );

                        if attempt >= options_net.retry.max_attempts {
                            tracing::error!("Max connection attempts reached. Giving up.");
                            let _ = apply_tx_net.send(ApplyCommand::UpdateConnection(
                                ConnectionState::Disconnected,
                            )).await;
                            break;
                        }

                        let _ = apply_tx_net.send(ApplyCommand::UpdateConnection(
                            ConnectionState::Reconnecting,
                        )).await;

                        sleep(backoff).await;
                        backoff = std::cmp::min(
                            Duration::from_secs_f32(backoff.as_secs_f32() * options_net.retry.multiplier),
                            options_net.retry.max_delay,
                        );
                    }
                }
            }

            tracing::info!("NetworkTask stopped.");
        });
        handles.push(handle_net);

        (outgoing_tx, apply_tx, handles)
    }

    /// Full-duplex cancel-safe connection loop.
    /// Spawns a dedicated task to read raw frames from the TCP ReadHalf to prevent select! cancellation bugs,
    /// and uses synchronous in-memory CursorReaders to safely decrypt frames without desynchronization.
    async fn connection_loop(
        session: &mut btproto::session::Session,
        reader: tokio::io::ReadHalf<tokio::net::TcpStream>,
        writer: &mut tokio::io::WriteHalf<tokio::net::TcpStream>,
        dispatcher_tx: &mpsc::Sender<Vec<u8>>,
        outgoing_rx: &mut mpsc::Receiver<OutgoingRequest>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> BtdResult<()> {
        let (raw_tx, mut raw_rx) = mpsc::channel::<Vec<u8>>(128);
        let mut reader = reader;

        // Spawn a dedicated, cancel-safe raw frame reader task
        let reader_handle = tokio::spawn(async move {
            loop {
                match btproto::transport::read_raw_frame(&mut reader).await {
                    Ok((header, ciphertext)) => {
                        let mut raw = header.to_bytes().to_vec();
                        raw.extend(ciphertext);
                        if raw_tx.send(raw).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::debug!("TCP stream read ended or failed: {:?}", e);
                        break;
                    }
                }
            }
        });

        let mut status = Ok(());

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        // Send SessionClose frame if possible
                        let close = btproto::proto::SessionClose {
                            code: 0,
                            reason: "Client shutdown".into(),
                        };
                        let env = btproto::proto::BtEnvelope {
                            method_id: btproto::proto::MethodId::MethodSessionClose as u32,
                            request_id: 0,
                            payload: close.encode_to_vec(),
                        };
                        let _ = session.send_close(writer, &env.encode_to_vec()).await;
                        break;
                    }
                }
                raw_frame = raw_rx.recv() => {
                    if let Some(bytes) = raw_frame {
                        let mut cursor = CursorReader { buf: bytes, pos: 0 };
                        // recv_frame will read synchronously from the memory buffer
                        match session.recv_frame(&mut cursor).await {
                            Ok((_, plaintext)) => {
                                if dispatcher_tx.send(plaintext).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                status = Err(BtdError::Protocol(e));
                                break;
                            }
                        }
                    } else {
                        status = Err(BtdError::Internal("TCP reader task ended unexpectedly".into()));
                        break;
                    }
                }
                req = outgoing_rx.recv() => {
                    if let Some(r) = req {
                        let envelope = btproto::proto::BtEnvelope {
                            method_id: r.method_id,
                            request_id: r.request_id,
                            payload: r.payload,
                        };
                        if let Err(e) = session.send_data(writer, &envelope.encode_to_vec(), 0).await {
                            status = Err(BtdError::Protocol(e));
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
        }

        // Abort the reader task if it's still running
        reader_handle.abort();
        status
    }
}
