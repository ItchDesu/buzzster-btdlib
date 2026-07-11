// src/models.rs — BTDLib local state and entity models.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionInfo {
    pub session_id: Vec<u8>,
    pub created_at_ms: u64,
    pub key_epoch: u32,
    pub server_ver: u32,
    pub rtt_hint_us: u64,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserProfile {
    pub user_id: String,
    pub identity: String,
    pub last_seen_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Wallet {
    pub wallet_id: String,
    pub user_id: String,
    pub currency: String,
    pub balance_minor: i64,
    pub decimal_places: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BalanceSnapshot {
    pub currency: String,
    pub amount_minor: i64,
    pub decimal_places: u32,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transfer {
    pub recipient_id: String,
    pub currency: String,
    pub amount_minor: i64,
    pub reference: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub tx_id: String,
    pub timestamp_secs: u64,
    pub amount_minor: i64,
    pub counterpart: String,
    pub reference: String,
    pub currency: String,
}

// ── Conversions to protobuf types ──────────────────────────────────────────────

impl From<UserProfile> for crate::proto::UserProfile {
    fn from(p: UserProfile) -> Self {
        Self {
            user_id: p.user_id,
            identity: p.identity,
            last_seen_ms: p.last_seen_ms,
        }
    }
}

impl From<crate::proto::UserProfile> for UserProfile {
    fn from(p: crate::proto::UserProfile) -> Self {
        Self {
            user_id: p.user_id,
            identity: p.identity,
            last_seen_ms: p.last_seen_ms,
        }
    }
}

impl From<Wallet> for crate::proto::Wallet {
    fn from(w: Wallet) -> Self {
        Self {
            wallet_id: w.wallet_id,
            user_id: w.user_id,
            currency: w.currency,
            balance_minor: w.balance_minor,
            decimal_places: w.decimal_places,
        }
    }
}

impl From<crate::proto::Wallet> for Wallet {
    fn from(w: crate::proto::Wallet) -> Self {
        Self {
            wallet_id: w.wallet_id,
            user_id: w.user_id,
            currency: w.currency,
            balance_minor: w.balance_minor,
            decimal_places: w.decimal_places,
        }
    }
}

impl From<BalanceSnapshot> for crate::proto::BalanceSnapshot {
    fn from(b: BalanceSnapshot) -> Self {
        Self {
            currency: b.currency,
            amount_minor: b.amount_minor,
            decimal_places: b.decimal_places,
            updated_at_ms: b.updated_at_ms,
        }
    }
}

impl From<crate::proto::BalanceSnapshot> for BalanceSnapshot {
    fn from(b: crate::proto::BalanceSnapshot) -> Self {
        Self {
            currency: b.currency,
            amount_minor: b.amount_minor,
            decimal_places: b.decimal_places,
            updated_at_ms: b.updated_at_ms,
        }
    }
}

impl From<Transaction> for crate::proto::Transaction {
    fn from(t: Transaction) -> Self {
        Self {
            tx_id: t.tx_id,
            timestamp_secs: t.timestamp_secs,
            amount_minor: t.amount_minor,
            counterpart: t.counterpart,
            reference: t.reference,
            currency: t.currency,
        }
    }
}

impl From<crate::proto::Transaction> for Transaction {
    fn from(t: crate::proto::Transaction) -> Self {
        Self {
            tx_id: t.tx_id,
            timestamp_secs: t.timestamp_secs,
            amount_minor: t.amount_minor,
            counterpart: t.counterpart,
            reference: t.reference,
            currency: t.currency,
        }
    }
}
