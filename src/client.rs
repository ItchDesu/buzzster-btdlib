// src/client.rs — BTDLib stateful client engine.

use prost::Message;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::auth::AuthCredentials;
use crate::cache::Cache;
use crate::dispatcher::{ApplyCommand, PendingRequest};
use crate::error::{BtdError, BtdResult};
use crate::models::{BalanceSnapshot, UserProfile};
use crate::options::BtdOptions;
use crate::proto::{
    self, client_request, client_response, AuthorizationState, ClientRequest,
    ClientResponse, ConnectionState,
};
use crate::runtime::{OutgoingRequest, Runtime};
use crate::state::{ClientLifecycleState, ClientState};
use crate::storage::Storage;
use crate::sync::SyncManager;
use crate::updates;

#[derive(Clone)]
pub struct BtClient {
    pub inner: Arc<BtClientInner>,
}

pub struct BtClientInner {
    pub options: BtdOptions,
    pub state: Arc<RwLock<ClientState>>,
    pub cache: Arc<RwLock<Cache>>,
    pub storage: Storage,
    pub pending_requests: Arc<Mutex<HashMap<u64, PendingRequest>>>,
    pub update_bcast: broadcast::Sender<updates::Update>,
    pub update_rx: Mutex<broadcast::Receiver<updates::Update>>,
    pub auth_credentials: Arc<Mutex<Option<AuthCredentials>>>,
    pub outgoing_tx: Mutex<Option<mpsc::Sender<OutgoingRequest>>>,
    pub apply_tx: Mutex<Option<mpsc::Sender<ApplyCommand>>>,
    pub shutdown_tx: watch::Sender<bool>,
    pub request_counter: AtomicU64,
    pub task_handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    pub rt: Mutex<Option<tokio::runtime::Runtime>>,
}

impl BtClient {
    /// Creates a new client instance and initializes its own dedicated Tokio Runtime.
    pub fn new(options: BtdOptions, credentials: Option<AuthCredentials>) -> BtdResult<Self> {
        let storage = Storage::open(options.storage_path.clone())?;
        let state = Arc::new(RwLock::new(ClientState::new()));
        let cache = Arc::new(RwLock::new(Cache::new()));
        let (update_bcast, _) = broadcast::channel::<updates::Update>(256);
        let update_rx = update_bcast.subscribe();
        let (shutdown_tx, _) = watch::channel(false);

        // Build a dedicated multi-threaded runtime that lives exactly as long as the client handle
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("btdlib-worker")
            .build()
            .map_err(|e| BtdError::Internal(format!("Failed to build Tokio runtime: {}", e)))?;

        let inner = Arc::new(BtClientInner {
            options,
            state,
            cache,
            storage,
            pending_requests: Arc::new(Mutex::new(HashMap::new())),
            update_bcast,
            update_rx: Mutex::new(update_rx),
            auth_credentials: Arc::new(Mutex::new(credentials)),
            outgoing_tx: Mutex::new(None),
            apply_tx: Mutex::new(None),
            shutdown_tx,
            request_counter: AtomicU64::new(1000), // starts above system reserve IDs
            task_handles: Mutex::new(Vec::new()),
            rt: Mutex::new(Some(rt)),
        });

        Ok(Self { inner })
    }

    /// Returns a new BtClientBuilder to configure parameters.
    pub fn builder() -> crate::builder::BtClientBuilder {
        crate::builder::BtClientBuilder::new()
    }

    /// Starts the asynchronous runtime tasks and performs initial storage loads.
    pub async fn start(&self) -> BtdResult<()> {
        // Extract the runtime handle and enter its context without holding any locks across awaits
        let handle = {
            let guard = self.inner.rt.lock().unwrap();
            guard.as_ref().ok_or_else(|| BtdError::NotRunning)?.handle().clone()
        };
        let _guard = handle.enter();

        // Load initial data from SQLite storage to populate the memory cache
        self.load_cache_from_storage().await?;

        // Transition client lifecycle state
        {
            let mut s = self.inner.state.write().unwrap();
            s.set_lifecycle(ClientLifecycleState::Running);
        }

        // Initialize and run the runtime
        let runtime = Runtime::new(
            self.inner.options.clone(),
            Arc::clone(&self.inner.state),
            Arc::clone(&self.inner.cache),
            self.inner.storage.clone(),
            Arc::clone(&self.inner.pending_requests),
            self.inner.update_bcast.clone(),
            Arc::clone(&self.inner.auth_credentials),
            self.inner.shutdown_tx.subscribe(),
        );

        let (outgoing_tx, apply_tx, handles) = runtime.start();
        
        {
            let mut otx = self.inner.outgoing_tx.lock().unwrap();
            *otx = Some(outgoing_tx.clone());
        }
        {
            let mut atx = self.inner.apply_tx.lock().unwrap();
            *atx = Some(apply_tx.clone());
        }
        {
            let mut th = self.inner.task_handles.lock().unwrap();
            *th = handles;
        }

        // Start the reactive synchronization manager
        let sync = SyncManager::new(
            self.inner.options.clone(),
            self.inner.storage.clone(),
            outgoing_tx,
            apply_tx,
        );
        
        // Listen to connection/auth updates to run background sync when authenticated
        let mut update_rx = self.inner.update_bcast.subscribe();
        let shutdown_rx = self.inner.shutdown_tx.subscribe();
        
        let sync_listener_handle = tokio::spawn(async move {
            let mut shutdown = shutdown_rx;
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    res = update_rx.recv() => {
                        if let Ok(update) = res {
                            if let Some(proto::client_update::Payload::AuthState(auth)) = update.payload {
                                if auth.state == AuthorizationState::Authenticated as i32 {
                                    tracing::info!("Authentication state Authenticated: triggering sync pipeline...");
                                    if let Err(e) = sync.run_sync().await {
                                        tracing::error!("Reactive background sync failed: {:?}", e);
                                    }
                                }
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
        });

        // Store sync listener handle as well to prevent any task leaks
        {
            let mut th = self.inner.task_handles.lock().unwrap();
            th.push(sync_listener_handle);
        }

        Ok(())
    }

    /// Loads initial values from SQLite to populate cache on client initialization.
    async fn load_cache_from_storage(&self) -> BtdResult<()> {
        let storage = &self.inner.storage;
        let cache = &self.inner.cache;

        // Load profile
        if let Some(profile) = storage.get_profile().await? {
            let mut c = cache.write().unwrap();
            c.set_profile(profile);
        }

        // Load balances
        let balances = storage.get_all_balances().await?;
        {
            let mut c = cache.write().unwrap();
            for bal in balances {
                c.set_balance(bal);
            }
        }

        // Restore active session state
        if let Some(session) = storage.get_active_session().await? {
            let mut s = self.inner.state.write().unwrap();
            s.set_authorization(AuthorizationState::Authenticated);
            let session_hex: String = session.session_id.iter().map(|b| format!("{:02x}", b)).collect();
            tracing::info!(
                "Restored active authentication session from storage ID: {:?}",
                session_hex
            );
        }

        Ok(())
    }

    /// Subscribes to the client's updates stream.
    pub fn subscribe(&self) -> broadcast::Receiver<updates::Update> {
        self.inner.update_bcast.subscribe()
    }

    /// Invokes a high-level ClientRequest. Serves read calls directly from the local
    /// cache/storage if disconnected or in offline mode.
    pub async fn invoke(&self, request: ClientRequest) -> BtdResult<ClientResponse> {
        let payload = request.payload.ok_or_else(|| {
            BtdError::Serialization("Request contains an empty payload".into())
        })?;

        // 1. Intercept read calls for local/offline processing
        if self.inner.options.offline_mode || !self.is_connected() {
            if let Some(response) = self.try_local_resolve(&payload, request.request_id).await? {
                return Ok(response);
            }
            if self.inner.options.offline_mode {
                return Err(BtdError::OfflineMode);
            }
        }

        // 2. Prepare outgoing network message serialization
        let request_id = if request.request_id == 0 {
            self.inner.request_counter.fetch_add(1, Ordering::SeqCst)
        } else {
            request.request_id
        };

        let (method_id, data) = match payload {
            client_request::Payload::Ping(c) => (
                btproto::proto::MethodId::MethodPing as u32,
                btproto::proto::Ping {
                    timestamp_ms: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64,
                    echo_data: c.echo_data,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::Auth(c) => (
                btproto::proto::MethodId::MethodAuthReq as u32,
                btproto::proto::AuthRequest {
                    identity: c.identity,
                    credential: c.credential,
                    client_ver: 1,
                    totp_code: c.totp_code,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetBalance(c) => (
                btproto::proto::MethodId::MethodWalletBalance as u32,
                btproto::proto::WalletBalanceRequest { currency: c.currency }.encode_to_vec(),
            ),
            client_request::Payload::Transfer(c) => (
                btproto::proto::MethodId::MethodWalletTransfer as u32,
                btproto::proto::TransferRequest {
                    recipient_id: c.recipient_id,
                    currency: c.currency,
                    amount_minor: c.amount_minor,
                    reference: c.reference,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetHistory(c) => (
                btproto::proto::MethodId::MethodWalletHistory as u32,
                btproto::proto::HistoryRequest {
                    currency: c.currency,
                    from_epoch: c.from_epoch,
                    to_epoch: c.to_epoch,
                    page_size: c.page_size,
                    page_token: c.page_token,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::Register(c) => (
                btproto::proto::MethodId::MethodSocialRegister as u32,
                btproto::proto::SocialRegisterRequest {
                    handle: c.handle,
                    password: c.password,
                    display_name: c.display_name,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::CreatePost(c) => (
                btproto::proto::MethodId::MethodSocialCreatePost as u32,
                btproto::proto::SocialCreatePostRequest {
                    text: c.text,
                    reply_to_post_id: c.reply_to_post_id,
                    media_ids: c.media_ids,
                    quoted_post_id: c.quoted_post_id,
                    poll_options: c.poll_options,
                    poll_duration_hours: c.poll_duration_hours,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::UploadMedia(c) => (
                btproto::proto::MethodId::MethodSocialMediaUpload as u32,
                btproto::proto::SocialMediaUploadRequest {
                    file_name: c.file_name,
                    mime: c.mime,
                    size_bytes: c.size_bytes,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetFeed(c) => (
                btproto::proto::MethodId::MethodSocialGetFeed as u32,
                btproto::proto::SocialGetFeedRequest {
                    kind: c.kind,
                    actor_handle: c.actor_handle,
                    cursor: c.cursor,
                    limit: c.limit,
                    hashtag: c.hashtag,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetTrends(c) => (
                btproto::proto::MethodId::MethodSocialGetTrends as u32,
                btproto::proto::SocialGetTrendsRequest { limit: c.limit }.encode_to_vec(),
            ),
            client_request::Payload::Like(c) => (
                btproto::proto::MethodId::MethodSocialLike as u32,
                btproto::proto::SocialLikeRequest { post_id: c.post_id, undo: c.undo }
                    .encode_to_vec(),
            ),
            client_request::Payload::Repost(c) => (
                btproto::proto::MethodId::MethodSocialRepost as u32,
                btproto::proto::SocialRepostRequest { post_id: c.post_id, undo: c.undo }
                    .encode_to_vec(),
            ),
            client_request::Payload::Follow(c) => (
                btproto::proto::MethodId::MethodSocialFollow as u32,
                btproto::proto::SocialFollowRequest { handle: c.handle, undo: c.undo }
                    .encode_to_vec(),
            ),
            client_request::Payload::GetActor(c) => (
                btproto::proto::MethodId::MethodSocialGetProfile as u32,
                btproto::proto::SocialGetProfileRequest { handle: c.handle }.encode_to_vec(),
            ),
            client_request::Payload::GetThread(c) => (
                btproto::proto::MethodId::MethodSocialGetThread as u32,
                btproto::proto::SocialGetThreadRequest { post_id: c.post_id }.encode_to_vec(),
            ),
            client_request::Payload::SearchActors(c) => (
                btproto::proto::MethodId::MethodSocialSearchActors as u32,
                btproto::proto::SocialSearchActorsRequest { query: c.query, limit: c.limit }
                    .encode_to_vec(),
            ),
            client_request::Payload::GetNotifications(c) => (
                btproto::proto::MethodId::MethodSocialGetNotifications as u32,
                btproto::proto::SocialGetNotificationsRequest {
                    cursor: c.cursor,
                    limit: c.limit,
                    mark_read: c.mark_read,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::UpdateProfile(c) => (
                btproto::proto::MethodId::MethodSocialUpdateProfile as u32,
                btproto::proto::SocialUpdateProfileRequest {
                    display_name: c.display_name,
                    bio: c.bio,
                    avatar_media_id: c.avatar_media_id,
                    banner_media_id: c.banner_media_id,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetFollows(c) => (
                btproto::proto::MethodId::MethodSocialGetFollows as u32,
                btproto::proto::SocialGetFollowsRequest {
                    handle: c.handle,
                    which: c.which,
                    cursor: c.cursor,
                    limit: c.limit,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::EditPost(c) => (
                btproto::proto::MethodId::MethodSocialEditPost as u32,
                btproto::proto::SocialEditPostRequest { post_id: c.post_id, text: c.text }
                    .encode_to_vec(),
            ),
            client_request::Payload::DeletePost(c) => (
                btproto::proto::MethodId::MethodSocialDeletePost as u32,
                btproto::proto::SocialDeletePostRequest { post_id: c.post_id }.encode_to_vec(),
            ),
            client_request::Payload::Bookmark(c) => (
                btproto::proto::MethodId::MethodSocialBookmark as u32,
                btproto::proto::SocialBookmarkRequest { post_id: c.post_id, undo: c.undo }
                    .encode_to_vec(),
            ),
            client_request::Payload::PinPost(c) => (
                btproto::proto::MethodId::MethodSocialPinPost as u32,
                btproto::proto::SocialPinPostRequest { post_id: c.post_id }.encode_to_vec(),
            ),
            client_request::Payload::VotePoll(c) => (
                btproto::proto::MethodId::MethodSocialVotePoll as u32,
                btproto::proto::SocialVotePollRequest {
                    post_id: c.post_id,
                    option_index: c.option_index,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::SearchPosts(c) => (
                btproto::proto::MethodId::MethodSocialSearchPosts as u32,
                btproto::proto::SocialSearchPostsRequest {
                    query: c.query,
                    cursor: c.cursor,
                    limit: c.limit,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::SendDm(c) => (
                btproto::proto::MethodId::MethodSocialSendDm as u32,
                btproto::proto::SocialSendDmRequest { to_handle: c.to_handle, text: c.text }
                    .encode_to_vec(),
            ),
            client_request::Payload::GetConversations(c) => (
                btproto::proto::MethodId::MethodSocialGetConversations as u32,
                btproto::proto::SocialGetConversationsRequest {
                    cursor: c.cursor,
                    limit: c.limit,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetMessages(c) => (
                btproto::proto::MethodId::MethodSocialGetMessages as u32,
                btproto::proto::SocialGetMessagesRequest {
                    peer_handle: c.peer_handle,
                    cursor: c.cursor,
                    limit: c.limit,
                    mark_read: c.mark_read,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::Moderate(c) => (
                btproto::proto::MethodId::MethodSocialModerate as u32,
                btproto::proto::SocialModerateRequest { handle: c.handle, action: c.action }
                    .encode_to_vec(),
            ),

            // ── Account security ─────────────────────────────────────────────
            client_request::Payload::SecurityStatus(_) => (
                btproto::proto::MethodId::MethodSocialSecurityStatus as u32,
                btproto::proto::SocialSecurityStatusRequest {}.encode_to_vec(),
            ),
            client_request::Payload::PasskeyRegister(c) => (
                btproto::proto::MethodId::MethodSocialPasskeyRegister as u32,
                btproto::proto::SocialPasskeyRegisterRequest {
                    credential_id: c.credential_id,
                    public_key: c.public_key,
                    device_name: c.device_name,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::PasskeyList(_) => (
                btproto::proto::MethodId::MethodSocialPasskeyList as u32,
                btproto::proto::SocialPasskeyListRequest {}.encode_to_vec(),
            ),
            client_request::Payload::PasskeyDelete(c) => (
                btproto::proto::MethodId::MethodSocialPasskeyDelete as u32,
                btproto::proto::SocialPasskeyDeleteRequest { credential_id: c.credential_id }
                    .encode_to_vec(),
            ),
            client_request::Payload::PasskeyLoginBegin(c) => (
                btproto::proto::MethodId::MethodAuthPasskeyBegin as u32,
                btproto::proto::AuthPasskeyBeginRequest { handle: c.handle }.encode_to_vec(),
            ),
            client_request::Payload::PasskeyLoginFinish(c) => (
                btproto::proto::MethodId::MethodAuthPasskeyFinish as u32,
                btproto::proto::AuthPasskeyFinishRequest {
                    handle: c.handle,
                    credential_id: c.credential_id,
                    signature: c.signature,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::TotpEnrollBegin(_) => (
                btproto::proto::MethodId::MethodSocialTotpEnrollBegin as u32,
                btproto::proto::SocialTotpEnrollBeginRequest {}.encode_to_vec(),
            ),
            client_request::Payload::TotpEnrollFinish(c) => (
                btproto::proto::MethodId::MethodSocialTotpEnrollFinish as u32,
                btproto::proto::SocialTotpEnrollFinishRequest { code: c.code }.encode_to_vec(),
            ),
            client_request::Payload::TotpDisable(c) => (
                btproto::proto::MethodId::MethodSocialTotpDisable as u32,
                btproto::proto::SocialTotpDisableRequest { code: c.code }.encode_to_vec(),
            ),

            // ── Platform passkeys (WebAuthn) ─────────────────────────────────
            client_request::Payload::PasskeyRegBegin(_) => (
                btproto::proto::MethodId::MethodSocialPasskeyRegBegin as u32,
                btproto::proto::SocialPasskeyRegBeginRequest {}.encode_to_vec(),
            ),
            client_request::Payload::PasskeyRegFinish(c) => (
                btproto::proto::MethodId::MethodSocialPasskeyRegFinish as u32,
                btproto::proto::SocialPasskeyRegFinishRequest {
                    response_json: c.response_json,
                    device_name: c.device_name,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::PasskeyAuthBegin(_) => (
                btproto::proto::MethodId::MethodAuthPasskey2Begin as u32,
                btproto::proto::AuthPasskey2BeginRequest {}.encode_to_vec(),
            ),
            client_request::Payload::PasskeyAuthFinish(c) => (
                btproto::proto::MethodId::MethodAuthPasskey2Finish as u32,
                btproto::proto::AuthPasskey2FinishRequest {
                    flow_id: c.flow_id,
                    response_json: c.response_json,
                }
                .encode_to_vec(),
            ),
            client_request::Payload::GetModerationList(c) => (
                btproto::proto::MethodId::MethodSocialGetModerationList as u32,
                btproto::proto::SocialGetModerationListRequest { kind: c.kind }.encode_to_vec(),
            ),
            _ => {
                return Err(BtdError::Rejected("Unsupported method for network dispatch".into()));
            }
        };

        // 3. Register oneshot channel for dispatcher matching
        let (resp_tx, resp_rx) = oneshot::channel::<BtdResult<ClientResponse>>();
        
        {
            let mut pending = self.inner.pending_requests.lock().unwrap();
            pending.insert(
                request_id,
                PendingRequest {
                    response_tx: resp_tx,
                    method_id,
                },
            );
        }

        // Send payload to network task queue
        // Extract sender copy out of lock guard first to avoid keeping mutex across await
        let sender = {
            let guard = self.inner.outgoing_tx.lock().unwrap();
            guard.clone()
        };

        let sent = if let Some(otx) = sender {
            otx.send(OutgoingRequest {
                request_id,
                method_id,
                payload: data,
            })
            .await
            .is_ok()
        } else {
            false
        };

        if !sent {
            // Clean up pending on send error
            let mut pending = self.inner.pending_requests.lock().unwrap();
            pending.remove(&request_id);
            return Err(BtdError::NotRunning);
        }

        // Await network reply with timeout, cleaning up pending request map on timeout to prevent memory leaks
        let result = match timeout(self.inner.options.request_timeout, resp_rx).await {
            Ok(res) => res.map_err(|_| BtdError::Internal("Pending request oneshot dropped".into()))?,
            Err(_) => {
                let mut pending = self.inner.pending_requests.lock().unwrap();
                pending.remove(&request_id);
                return Err(BtdError::Timeout);
            }
        };

        result
    }

    /// Tries to resolve a read request locally using the storage cache.
    async fn try_local_resolve(
        &self,
        payload: &client_request::Payload,
        request_id: u64,
    ) -> BtdResult<Option<ClientResponse>> {
        match payload {
            client_request::Payload::GetProfile(_) => {
                let profile = {
                    let c = self.inner.cache.read().unwrap();
                    c.get_profile()
                };

                let profile = match profile {
                    Some(p) => Some(p),
                    None => self.inner.storage.get_profile().await?,
                };

                if let Some(p) = profile {
                    let proto_p = crate::proto::UserProfile::from(p);
                    Ok(Some(ClientResponse {
                        request_id,
                        success: true,
                        error_message: String::new(),
                        payload: Some(client_response::Payload::GetProfile(
                            crate::proto::GetProfileResult { profile: Some(proto_p) },
                        )),
                    }))
                } else {
                    Ok(Some(ClientResponse {
                        request_id,
                        success: false,
                        error_message: "No profile cached".to_string(),
                        payload: None,
                    }))
                }
            }
            client_request::Payload::GetBalance(c) => {
                let balance = {
                    let guard = self.inner.cache.read().unwrap();
                    guard.get_balance(&c.currency)
                };

                let balance = match balance {
                    Some(b) => Some(b),
                    None => self.inner.storage.get_balance(&c.currency).await?,
                };

                if let Some(b) = balance {
                    let proto_b = crate::proto::BalanceSnapshot::from(b);
                    Ok(Some(ClientResponse {
                        request_id,
                        success: true,
                        error_message: String::new(),
                        payload: Some(client_response::Payload::GetBalance(
                            crate::proto::GetBalanceResult { balance: Some(proto_b) },
                        )),
                    }))
                } else {
                    Ok(Some(ClientResponse {
                        request_id,
                        success: false,
                        error_message: "Balance cache miss".to_string(),
                        payload: None,
                    }))
                }
            }
            client_request::Payload::GetHistory(c) => {
                // Load historical transactions from storage
                let txs = self.inner.storage.get_transactions(&c.currency).await?;
                let proto_txs = txs
                    .into_iter()
                    .map(crate::proto::Transaction::from)
                    .collect();

                Ok(Some(ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(client_response::Payload::GetHistory(
                        crate::proto::GetHistoryResult {
                            transactions: proto_txs,
                            next_token: String::new(),
                        },
                    )),
                }))
            }
            _ => Ok(None), // Write requests cannot be resolved locally
        }
    }

    // ── Cache direct accessors ──────────────────────────────────────────────────

    pub fn get_cached_balance(&self, currency: &str) -> Option<BalanceSnapshot> {
        let guard = self.inner.cache.read().unwrap();
        guard.get_balance(currency)
    }

    pub fn get_cached_profile(&self) -> Option<UserProfile> {
        let guard = self.inner.cache.read().unwrap();
        guard.get_profile()
    }

    // ── Client Status query ───────────────────────────────────────────────────

    pub fn is_connected(&self) -> bool {
        let guard = self.inner.state.read().unwrap();
        guard.connection() == ConnectionState::Connected
    }

    pub fn authorization_state(&self) -> AuthorizationState {
        let guard = self.inner.state.read().unwrap();
        guard.authorization()
    }

    /// Closes all connection loops, signals background tasks, and awaits their clean termination.
    pub async fn shutdown(&self) -> BtdResult<()> {
        tracing::info!("Shutting down BTDLib...");
        {
            let mut s = self.inner.state.write().unwrap();
            s.set_lifecycle(ClientLifecycleState::ShuttingDown);
        }

        // Broadcast shutdown to tasks
        let _ = self.inner.shutdown_tx.send(true);

        // Cancel all pending calls immediately
        {
            let mut pending = self.inner.pending_requests.lock().unwrap();
            for (_, req) in pending.drain() {
                let _ = req.response_tx.send(Err(BtdError::Timeout));
            }
        }

        // Clear active session in SQLite
        let _ = self.inner.storage.clear_active_session().await;

        // Await the termination of all background task handles to prevent thread leaks
        let handles = {
            let mut th = self.inner.task_handles.lock().unwrap();
            std::mem::take(&mut *th)
        };
        for handle in handles {
            let _ = handle.await;
        }

        {
            let mut s = self.inner.state.write().unwrap();
            s.set_lifecycle(ClientLifecycleState::Shutdown);
        }

        // Safely extract and deallocate the Tokio Runtime in a dedicated OS thread
        // to prevent 'Cannot drop a runtime in a context where blocking is not allowed' panics
        // inside active asynchronous Tokio worker pools.
        let rt_opt = {
            let mut guard = self.inner.rt.lock().unwrap();
            guard.take()
        };
        if let Some(rt) = rt_opt {
            std::thread::spawn(move || {
                drop(rt);
            })
            .join()
            .map_err(|_| BtdError::Internal("Failed to drop Tokio runtime cleanly".into()))?;
        }

        tracing::info!("BTDLib shutdown complete.");
        Ok(())
    }
}
