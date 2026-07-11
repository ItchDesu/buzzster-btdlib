// src/updates.rs — BTDLib update creation helper extensions.

use crate::proto::{
    self, client_update, AuthorizationState, ConnectionState, SyncState,
    UpdateAuthorizationState, UpdateBalanceChanged, UpdateConnectionState, UpdateError,
    UpdateProfileChanged, UpdateSessionExpired, UpdateSyncProgress, UpdateTransactionAdded,
    UpdateWalletChanged,
};

/// Type alias for simpler usage
pub type Update = proto::ClientUpdate;

pub fn connection_state(state: ConnectionState) -> Update {
    Update {
        payload: Some(client_update::Payload::ConnectionState(UpdateConnectionState {
            state: state as i32,
        })),
    }
}

pub fn auth_state(state: AuthorizationState) -> Update {
    Update {
        payload: Some(client_update::Payload::AuthState(UpdateAuthorizationState {
            state: state as i32,
        })),
    }
}

pub fn session_expired() -> Update {
    Update {
        payload: Some(client_update::Payload::SessionExpired(UpdateSessionExpired {})),
    }
}

pub fn wallet_changed(wallet: proto::Wallet) -> Update {
    Update {
        payload: Some(client_update::Payload::WalletChanged(UpdateWalletChanged {
            wallet: Some(wallet),
        })),
    }
}

pub fn balance_changed(balance: proto::BalanceSnapshot) -> Update {
    Update {
        payload: Some(client_update::Payload::BalanceChanged(UpdateBalanceChanged {
            balance: Some(balance),
        })),
    }
}

pub fn transaction_added(transaction: proto::Transaction) -> Update {
    Update {
        payload: Some(client_update::Payload::TransactionAdded(UpdateTransactionAdded {
            transaction: Some(transaction),
        })),
    }
}

pub fn profile_changed(profile: proto::UserProfile) -> Update {
    Update {
        payload: Some(client_update::Payload::ProfileChanged(UpdateProfileChanged {
            profile: Some(profile),
        })),
    }
}

pub fn error(code: u32, message: String) -> Update {
    Update {
        payload: Some(client_update::Payload::Error(UpdateError { code, message })),
    }
}

pub fn notification_received(notification: proto::Notification) -> Update {
    Update {
        payload: Some(client_update::Payload::NotificationReceived(
            proto::UpdateNotificationReceived { notification: Some(notification) },
        )),
    }
}

pub fn social_event(event: proto::UpdateSocialEvent) -> Update {
    Update {
        payload: Some(client_update::Payload::SocialEvent(event)),
    }
}

pub fn dm_received(from: proto::Actor, message: proto::DmMessage) -> Update {
    Update {
        payload: Some(client_update::Payload::DmReceived(proto::UpdateDmReceived {
            from: Some(from),
            message: Some(message),
        })),
    }
}

pub fn sync_progress(state: SyncState, progress_pct: u32, message: String) -> Update {
    Update {
        payload: Some(client_update::Payload::SyncProgress(UpdateSyncProgress {
            state: state as i32,
            progress_pct,
            message,
        })),
    }
}
