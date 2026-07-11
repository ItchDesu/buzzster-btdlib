// src/proto.rs — BTDLib generated protobuf structures

pub mod btdlib {
    include!(concat!(env!("OUT_DIR"), "/btdlib.proto.rs"));
}

// Re-export core enums, message types, and nested modules for ease of use
pub use btdlib::{
    client_request, client_response, client_update,
    AuthorizationState, ConnectionState, SyncState, FeedKind,
    ClientOptions, UserProfile, Wallet, BalanceSnapshot, Transaction,
    Actor, Post, FeedItem, Notification, MediaItem, LinkPreview, Trend, PostDigest,
    FollowsWhich, EventKind, ModAction, Poll, PollOption, DmMessage, Conversation,
    ClientRequest, ClientResponse, ClientUpdate,
    PingCall, AuthCall, GetBalanceCall, TransferCall, GetHistoryCall, GetProfileCall, CloseSessionCall,
    RegisterCall, CreatePostCall, GetFeedCall, LikeCall, RepostCall, FollowCall,
    GetActorCall, GetThreadCall, SearchActorsCall, GetNotificationsCall, UpdateProfileCall,
    UploadMediaCall, UploadMediaResult, GetTrendsCall, GetTrendsResult,
    GetFollowsCall, GetFollowsResult, EditPostCall, EditPostResult,
    DeletePostCall, DeletePostResult, BookmarkCall, BookmarkResult,
    PinPostCall, PinPostResult, VotePollCall, VotePollResult,
    SearchPostsCall, SearchPostsResult, SendDmCall, SendDmResult,
    GetConversationsCall, GetConversationsResult, GetMessagesCall, GetMessagesResult,
    ModerateCall, ModerateResult,
    Passkey, SecurityStatusCall, SecurityStatusResult,
    PasskeyRegisterCall, PasskeyRegisterResult, PasskeyListCall, PasskeyListResult,
    PasskeyDeleteCall, PasskeyDeleteResult, PasskeyLoginBeginCall, PasskeyLoginBeginResult,
    PasskeyLoginFinishCall, TotpEnrollBeginCall, TotpEnrollBeginResult,
    TotpEnrollFinishCall, TotpEnrollFinishResult, TotpDisableCall, TotpDisableResult,
    PasskeyRegBeginCall, PasskeyRegBeginResult, PasskeyRegFinishCall, PasskeyRegFinishResult,
    PasskeyAuthBeginCall, PasskeyAuthBeginResult, PasskeyAuthFinishCall,
    GetModerationListCall, GetModerationListResult, ModerationKind,
    PingResult, AuthResult, GetBalanceResult, TransferResult, GetHistoryResult, GetProfileResult,
    RegisterResult, CreatePostResult, GetFeedResult, LikeResult, RepostResult, FollowResult,
    GetActorResult, GetThreadResult, SearchActorsResult, GetNotificationsResult, UpdateProfileResult,
    UpdateConnectionState, UpdateAuthorizationState, UpdateSessionExpired, UpdateWalletChanged,
    UpdateBalanceChanged, UpdateTransactionAdded, UpdateProfileChanged, UpdateError, UpdateSyncProgress,
    UpdateNotificationReceived, UpdateSocialEvent, UpdateDmReceived,
};
