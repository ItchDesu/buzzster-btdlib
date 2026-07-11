// src/dispatcher.rs — BTDLib message dispatcher task.

use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

use crate::error::{BtdError, BtdResult};
use crate::models::{BalanceSnapshot, Transaction, UserProfile};
use btproto::proto::{
    AuthResponse, BtEnvelope, HistoryResponse, MethodId, Pong, WalletBalanceResponse,
    BtError, BtErrorCode, SessionClose,
};

/// Commands sent to the UpdateApplierTask to apply state changes sequentially.
#[derive(Debug)]
pub enum ApplyCommand {
    UpdateProfile(UserProfile),
    UpdateBalance(BalanceSnapshot),
    AddTransaction(Transaction),
    UpdateConnection(crate::proto::ConnectionState),
    UpdateAuth(crate::proto::AuthorizationState),
    SessionExpired,
    SyncProgress(crate::proto::SyncState, u32, String),
    /// Broadcast an already-built update to subscribers without touching cache/storage.
    Broadcast(crate::updates::Update),
}

/// A pending request awaiting a response from the server.
pub struct PendingRequest {
    pub response_tx: oneshot::Sender<BtdResult<crate::proto::ClientResponse>>,
    pub method_id: u32,
}

pub struct Dispatcher {
    pending_requests: Arc<Mutex<HashMap<u64, PendingRequest>>>,
    apply_tx: mpsc::Sender<ApplyCommand>,
}

impl Dispatcher {
    pub fn new(
        pending_requests: Arc<Mutex<HashMap<u64, PendingRequest>>>,
        apply_tx: mpsc::Sender<ApplyCommand>,
    ) -> Self {
        Self {
            pending_requests,
            apply_tx,
        }
    }

    /// Dispatches an incoming raw frame payload (serialized BtEnvelope) to the correct handler.
    pub async fn dispatch_envelope(&self, payload: &[u8]) -> BtdResult<()> {
        let envelope = BtEnvelope::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
        let request_id = envelope.request_id;
        let method_id = envelope.method_id;

        // Try to get method enum
        let method = MethodId::try_from(method_id as i32).unwrap_or(MethodId::MethodUnknown);
        tracing::debug!(
            request_id,
            method_id,
            ?method,
            payload_len = envelope.payload.len(),
            "Dispatcher received envelope"
        );

        // Check if this is a response matching a pending request
        let pending = {
            let mut pending = self.pending_requests.lock().unwrap();
            pending.remove(&request_id)
        };

        if let Some(pending_req) = pending {
            self.handle_response(envelope, pending_req).await?;
        } else {
            self.handle_server_push(envelope).await?;
        }

        Ok(())
    }

    async fn handle_response(
        &self,
        envelope: BtEnvelope,
        pending: PendingRequest,
    ) -> BtdResult<()> {
        let request_id = envelope.request_id;
        let payload = envelope.payload.as_slice();

        // Match expected method response
        let client_response = match MethodId::try_from(pending.method_id as i32) {
            Ok(MethodId::MethodPing) => {
                let pong = Pong::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let rtt_ms = now.saturating_sub(pong.client_ts_ms);

                let ping_result = crate::proto::PingResult {
                    echo_data: pong.echo_data,
                    rtt_ms,
                };
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::Ping(ping_result)),
                }
            }
            Ok(MethodId::MethodAuthReq) => {
                let resp = AuthResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                if resp.ok {
                    // Update auth state in applier
                    let _ = self.apply_tx.send(ApplyCommand::UpdateAuth(
                        crate::proto::AuthorizationState::Authenticated,
                    )).await;

                    // Update profile
                    let profile = UserProfile {
                        user_id: resp.user_id.clone(),
                        identity: String::new(), // will be populated or sync'd
                        last_seen_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64,
                    };
                    let _ = self.apply_tx.send(ApplyCommand::UpdateProfile(profile)).await;
                }

                let auth_result = crate::proto::AuthResult {
                    authenticated: resp.ok,
                    user_id: resp.user_id,
                };
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Auth(auth_result)),
                }
            }
            Ok(MethodId::MethodWalletBalance) => {
                let resp = WalletBalanceResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                
                let balance = BalanceSnapshot {
                    currency: resp.currency.clone(),
                    amount_minor: resp.amount_minor,
                    decimal_places: resp.decimal_places,
                    updated_at_ms: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64,
                };

                // Queue cache update
                let _ = self.apply_tx.send(ApplyCommand::UpdateBalance(balance.clone())).await;

                let bal_proto = crate::proto::BalanceSnapshot::from(balance);
                let bal_result = crate::proto::GetBalanceResult {
                    balance: Some(bal_proto),
                };
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::GetBalance(bal_result)),
                }
            }
            Ok(MethodId::MethodWalletTransfer) => {
                let resp = btproto::proto::TransferResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                
                let tx_result = crate::proto::TransferResult {
                    tx_id: resp.tx_id,
                };
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Transfer(tx_result)),
                }
            }
            Ok(MethodId::MethodWalletHistory) => {
                let resp = HistoryResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                
                let mut transactions = Vec::new();
                for entry in resp.entries {
                    let tx = Transaction {
                        tx_id: entry.tx_id,
                        timestamp_secs: entry.timestamp,
                        amount_minor: entry.amount_minor,
                        counterpart: entry.counterpart,
                        reference: entry.reference,
                        currency: "USD".to_string(), // Default currency
                    };
                    // Queue transaction updates
                    let _ = self.apply_tx.send(ApplyCommand::AddTransaction(tx.clone())).await;
                    transactions.push(crate::proto::Transaction::from(tx));
                }

                let history_result = crate::proto::GetHistoryResult {
                    transactions,
                    next_token: resp.next_token,
                };
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::GetHistory(history_result)),
                }
            }
            Ok(MethodId::MethodSocialRegister) => {
                let resp = AuthResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                if resp.ok {
                    let _ = self.apply_tx.send(ApplyCommand::UpdateAuth(
                        crate::proto::AuthorizationState::Authenticated,
                    )).await;
                    let profile = UserProfile {
                        user_id: resp.user_id.clone(),
                        identity: String::new(),
                        last_seen_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64,
                    };
                    let _ = self.apply_tx.send(ApplyCommand::UpdateProfile(profile)).await;
                }
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Register(
                        crate::proto::RegisterResult { registered: resp.ok, user_id: resp.user_id },
                    )),
                }
            }
            Ok(MethodId::MethodSocialCreatePost) => {
                let resp = btproto::proto::SocialCreatePostResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::CreatePost(
                        crate::proto::CreatePostResult { post: resp.post.map(crate::social::post) },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetFeed) => {
                let resp = btproto::proto::SocialGetFeedResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::GetFeed(
                        crate::proto::GetFeedResult {
                            items: resp.items.into_iter().map(crate::social::feed_item).collect(),
                            next_cursor: resp.next_cursor,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialLike) => {
                let resp = btproto::proto::SocialLikeResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Like(
                        crate::proto::LikeResult {
                            post_id: resp.post_id,
                            like_count: resp.like_count,
                            viewer_liked: resp.viewer_liked,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialRepost) => {
                let resp = btproto::proto::SocialRepostResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Repost(
                        crate::proto::RepostResult {
                            post_id: resp.post_id,
                            repost_count: resp.repost_count,
                            viewer_reposted: resp.viewer_reposted,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialFollow) => {
                let resp = btproto::proto::SocialFollowResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Follow(
                        crate::proto::FollowResult { actor: resp.actor.map(crate::social::actor) },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetProfile) => {
                let resp = btproto::proto::SocialGetProfileResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::GetActor(
                        crate::proto::GetActorResult { actor: resp.actor.map(crate::social::actor) },
                    )),
                }
            }
            Ok(MethodId::MethodSocialUpdateProfile) => {
                let resp = btproto::proto::SocialUpdateProfileResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::UpdateProfile(
                        crate::proto::UpdateProfileResult { actor: resp.actor.map(crate::social::actor) },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetThread) => {
                let resp = btproto::proto::SocialGetThreadResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::GetThread(
                        crate::proto::GetThreadResult {
                            ancestors: resp.ancestors.into_iter().map(crate::social::post).collect(),
                            post: resp.post.map(crate::social::post),
                            replies: resp.replies.into_iter().map(crate::social::post).collect(),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialSearchActors) => {
                let resp = btproto::proto::SocialSearchActorsResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::SearchActors(
                        crate::proto::SearchActorsResult {
                            actors: resp.actors.into_iter().map(crate::social::actor).collect(),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetFollows) => {
                let resp = btproto::proto::SocialGetFollowsResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::GetFollows(
                        crate::proto::GetFollowsResult {
                            actors: resp.actors.into_iter().map(crate::social::actor).collect(),
                            next_cursor: resp.next_cursor,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialEditPost) => {
                let resp = btproto::proto::SocialEditPostResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::EditPost(
                        crate::proto::EditPostResult { post: resp.post.map(crate::social::post) },
                    )),
                }
            }
            Ok(MethodId::MethodSocialDeletePost) => {
                let resp = btproto::proto::SocialDeletePostResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::DeletePost(
                        crate::proto::DeletePostResult { post_id: resp.post_id },
                    )),
                }
            }
            Ok(MethodId::MethodSocialBookmark) => {
                let resp = btproto::proto::SocialBookmarkResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Bookmark(
                        crate::proto::BookmarkResult {
                            post_id: resp.post_id,
                            viewer_bookmarked: resp.viewer_bookmarked,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialPinPost) => {
                let resp = btproto::proto::SocialPinPostResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PinPost(
                        crate::proto::PinPostResult { pinned_post_id: resp.pinned_post_id },
                    )),
                }
            }
            Ok(MethodId::MethodSocialVotePoll) => {
                let resp = btproto::proto::SocialVotePollResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::VotePoll(
                        crate::proto::VotePollResult {
                            post_id: resp.post_id,
                            poll: resp.poll.map(crate::social::poll),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialSearchPosts) => {
                let resp = btproto::proto::SocialSearchPostsResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::SearchPosts(
                        crate::proto::SearchPostsResult {
                            items: resp.items.into_iter().map(crate::social::feed_item).collect(),
                            next_cursor: resp.next_cursor,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialSendDm) => {
                let resp = btproto::proto::SocialSendDmResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::SendDm(
                        crate::proto::SendDmResult {
                            message: resp.message.map(crate::social::dm_message),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetConversations) => {
                let resp = btproto::proto::SocialGetConversationsResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::GetConversations(
                        crate::proto::GetConversationsResult {
                            conversations: resp
                                .conversations
                                .into_iter()
                                .map(crate::social::conversation)
                                .collect(),
                            next_cursor: resp.next_cursor,
                            total_unread: resp.total_unread,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetMessages) => {
                let resp = btproto::proto::SocialGetMessagesResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::GetMessages(
                        crate::proto::GetMessagesResult {
                            peer: resp.peer.map(crate::social::actor),
                            messages: resp
                                .messages
                                .into_iter()
                                .map(crate::social::dm_message)
                                .collect(),
                            next_cursor: resp.next_cursor,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialModerate) => {
                let resp = btproto::proto::SocialModerateResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Moderate(
                        crate::proto::ModerateResult {
                            actor: resp.actor.map(crate::social::actor),
                        },
                    )),
                }
            }

            // ── Account security ─────────────────────────────────────────────
            Ok(MethodId::MethodSocialSecurityStatus) => {
                let resp = btproto::proto::SocialSecurityStatusResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::SecurityStatus(
                        crate::proto::SecurityStatusResult {
                            totp_enabled: resp.totp_enabled,
                            passkey_count: resp.passkey_count,
                            passkeys: resp.passkeys.into_iter().map(crate::social::passkey).collect(),
                            recovery_remaining: resp.recovery_remaining,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialPasskeyRegister) => {
                let resp = btproto::proto::SocialPasskeyRegisterResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PasskeyRegister(
                        crate::proto::PasskeyRegisterResult {
                            passkey: resp.passkey.map(crate::social::passkey),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialPasskeyList) => {
                let resp = btproto::proto::SocialPasskeyListResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::PasskeyList(
                        crate::proto::PasskeyListResult {
                            passkeys: resp.passkeys.into_iter().map(crate::social::passkey).collect(),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialPasskeyDelete) => {
                let resp = btproto::proto::SocialPasskeyDeleteResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PasskeyDelete(
                        crate::proto::PasskeyDeleteResult {},
                    )),
                }
            }
            Ok(MethodId::MethodAuthPasskeyBegin) => {
                let resp = btproto::proto::AuthPasskeyBeginResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PasskeyLoginBegin(
                        crate::proto::PasskeyLoginBeginResult {
                            challenge: resp.challenge,
                            credential_ids: resp.credential_ids,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodAuthPasskeyFinish) => {
                // The server replies with a normal AuthResponse.
                let resp = AuthResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                if resp.ok {
                    let _ = self.apply_tx.send(ApplyCommand::UpdateAuth(
                        crate::proto::AuthorizationState::Authenticated,
                    )).await;
                    let profile = UserProfile {
                        user_id: resp.user_id.clone(),
                        identity: String::new(),
                        last_seen_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64,
                    };
                    let _ = self.apply_tx.send(ApplyCommand::UpdateProfile(profile)).await;
                }
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Auth(
                        crate::proto::AuthResult {
                            authenticated: resp.ok,
                            user_id: resp.user_id,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialTotpEnrollBegin) => {
                let resp = btproto::proto::SocialTotpEnrollBeginResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::TotpEnrollBegin(
                        crate::proto::TotpEnrollBeginResult {
                            secret_base32: resp.secret_base32,
                            otpauth_uri: resp.otpauth_uri,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialTotpEnrollFinish) => {
                let resp = btproto::proto::SocialTotpEnrollFinishResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::TotpEnrollFinish(
                        crate::proto::TotpEnrollFinishResult {
                            recovery_codes: resp.recovery_codes,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialTotpDisable) => {
                let resp = btproto::proto::SocialTotpDisableResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::TotpDisable(
                        crate::proto::TotpDisableResult {},
                    )),
                }
            }

            // ── Platform passkeys (WebAuthn) ─────────────────────────────────
            Ok(MethodId::MethodSocialPasskeyRegBegin) => {
                let resp = btproto::proto::SocialPasskeyRegBeginResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PasskeyRegBegin(
                        crate::proto::PasskeyRegBeginResult { options_json: resp.options_json },
                    )),
                }
            }
            Ok(MethodId::MethodSocialPasskeyRegFinish) => {
                let resp = btproto::proto::SocialPasskeyRegFinishResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PasskeyRegFinish(
                        crate::proto::PasskeyRegFinishResult {
                            passkey: resp.passkey.map(crate::social::passkey),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodAuthPasskey2Begin) => {
                let resp = btproto::proto::AuthPasskey2BeginResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::PasskeyAuthBegin(
                        crate::proto::PasskeyAuthBeginResult {
                            flow_id: resp.flow_id,
                            options_json: resp.options_json,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetModerationList) => {
                let resp = btproto::proto::SocialGetModerationListResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::GetModerationList(
                        crate::proto::GetModerationListResult {
                            actors: resp.actors.into_iter().map(crate::social::actor).collect(),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodAuthPasskey2Finish) => {
                // El servidor responde con un AuthResponse normal.
                let resp = AuthResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                if resp.ok {
                    let _ = self.apply_tx.send(ApplyCommand::UpdateAuth(
                        crate::proto::AuthorizationState::Authenticated,
                    )).await;
                    let profile = UserProfile {
                        user_id: resp.user_id.clone(),
                        identity: String::new(),
                        last_seen_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64,
                    };
                    let _ = self.apply_tx.send(ApplyCommand::UpdateProfile(profile)).await;
                }
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::Auth(
                        crate::proto::AuthResult {
                            authenticated: resp.ok,
                            user_id: resp.user_id,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetTrends) => {
                let resp = btproto::proto::SocialGetTrendsResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::GetTrends(
                        crate::proto::GetTrendsResult {
                            trends: resp
                                .trends
                                .into_iter()
                                .map(|t| crate::proto::Trend {
                                    tag: t.tag,
                                    post_count: t.post_count,
                                })
                                .collect(),
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialMediaUpload) => {
                let resp = btproto::proto::SocialMediaUploadResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: resp.ok,
                    error_message: resp.reject_reason,
                    payload: Some(crate::proto::client_response::Payload::UploadMedia(
                        crate::proto::UploadMediaResult {
                            media_id: resp.media_id,
                            upload_url: resp.upload_url,
                            get_url: resp.get_url,
                            kind: resp.kind,
                        },
                    )),
                }
            }
            Ok(MethodId::MethodSocialGetNotifications) => {
                let resp = btproto::proto::SocialGetNotificationsResponse::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                crate::proto::ClientResponse {
                    request_id,
                    success: true,
                    error_message: String::new(),
                    payload: Some(crate::proto::client_response::Payload::GetNotifications(
                        crate::proto::GetNotificationsResult {
                            notifications: resp
                                .notifications
                                .into_iter()
                                .map(crate::social::notification)
                                .collect(),
                            next_cursor: resp.next_cursor,
                            unread_count: resp.unread_count,
                        },
                    )),
                }
            }
            _ => {
                // If it's a BtError envelope
                if envelope.method_id == MethodId::MethodError as u32 {
                    let err = BtError::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                    if err.code == BtErrorCode::ErrSessionExpired as i32 {
                        let _ = self.apply_tx.send(ApplyCommand::SessionExpired).await;
                    }
                    crate::proto::ClientResponse {
                        request_id,
                        success: false,
                        error_message: err.message,
                        payload: None,
                    }
                } else {
                    crate::proto::ClientResponse {
                        request_id,
                        success: false,
                        error_message: format!("Unsupported response method_id {}", envelope.method_id),
                        payload: None,
                    }
                }
            }
        };

        let _ = pending.response_tx.send(Ok(client_response));
        Ok(())
    }

    async fn handle_server_push(&self, envelope: BtEnvelope) -> BtdResult<()> {
        let method = MethodId::try_from(envelope.method_id as i32).unwrap_or(MethodId::MethodUnknown);
        let payload = envelope.payload.as_slice();

        match method {
            MethodId::MethodSessionClose => {
                let close = SessionClose::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                tracing::info!("Received server push: SessionClose: code={}, reason={}", close.code, close.reason);
                let _ = self.apply_tx.send(ApplyCommand::SessionExpired).await;
            }
            MethodId::MethodError => {
                let err = BtError::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                tracing::warn!("Received server push: BtError: code={:?}, message={}", err.code, err.message);
                if err.code == BtErrorCode::ErrSessionExpired as i32 {
                    let _ = self.apply_tx.send(ApplyCommand::SessionExpired).await;
                }
            }
            MethodId::MethodAuthResp => {
                let resp = AuthResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                if resp.ok {
                    let _ = self.apply_tx.send(ApplyCommand::UpdateAuth(
                        crate::proto::AuthorizationState::Authenticated,
                    )).await;
                    let profile = UserProfile {
                        user_id: resp.user_id,
                        identity: String::new(),
                        last_seen_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64,
                    };
                    let _ = self.apply_tx.send(ApplyCommand::UpdateProfile(profile)).await;
                }
            }
            MethodId::MethodSocialNotificationPush => {
                let push = btproto::proto::SocialNotificationPush::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                if let Some(n) = push.notification {
                    tracing::info!(kind = %n.kind, "Received server push: SocialNotification");
                    let update = crate::updates::notification_received(crate::social::notification(n));
                    let _ = self.apply_tx.send(ApplyCommand::Broadcast(update)).await;
                }
            }
            MethodId::MethodSocialDmPush => {
                let push = btproto::proto::SocialDmPush::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                if let (Some(from), Some(msg)) = (push.from, push.message) {
                    let update = crate::updates::dm_received(
                        crate::social::actor(from),
                        crate::social::dm_message(msg),
                    );
                    let _ = self.apply_tx.send(ApplyCommand::Broadcast(update)).await;
                }
            }
            MethodId::MethodSocialEventPush => {
                let push = btproto::proto::SocialEventPush::decode(payload)
                    .map_err(|e| BtdError::Serialization(e.to_string()))?;
                let update = crate::updates::social_event(crate::social::event(push));
                let _ = self.apply_tx.send(ApplyCommand::Broadcast(update)).await;
            }
            MethodId::MethodWalletHistory => {
                let resp = HistoryResponse::decode(payload).map_err(|e| BtdError::Serialization(e.to_string()))?;
                for entry in resp.entries {
                    let tx = Transaction {
                        tx_id: entry.tx_id,
                        timestamp_secs: entry.timestamp,
                        amount_minor: entry.amount_minor,
                        counterpart: entry.counterpart,
                        reference: entry.reference,
                        currency: "USD".to_string(),
                    };
                    let _ = self.apply_tx.send(ApplyCommand::AddTransaction(tx)).await;
                }
            }
            _ => {
                tracing::warn!("Received unhandled server push method_id={}", envelope.method_id);
            }
        }

        Ok(())
    }
}
