// src/storage.rs — BTDLib local SQLite storage engine.

use rusqlite::{params, Connection};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use crate::error::{BtdError, BtdResult};
use crate::models::{BalanceSnapshot, SessionInfo, Transaction, UserProfile, Wallet};

#[derive(Clone)]
pub struct Storage {
    conn: Arc<Mutex<Connection>>,
}

impl Storage {
    /// Opens or creates the SQLite database at the specified path.
    /// If no path is specified, opens an in-memory database.
    pub fn open(path: Option<String>) -> BtdResult<Self> {
        let conn = match path {
            Some(ref p) => {
                let parent = PathBuf::from(p).parent().map(|d| d.to_path_buf());
                if let Some(dir) = parent {
                    if !dir.exists() {
                        std::fs::create_dir_all(&dir)?;
                    }
                }
                Connection::open(p)?
            }
            None => Connection::open_in_memory()?,
        };

        let storage = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        storage.init_tables()?;
        Ok(storage)
    }

    fn init_tables(&self) -> BtdResult<()> {
        let conn = self.conn.lock().unwrap();

        // Performance optimizations for embedded SQLite writes (safe for clients)
        conn.pragma_update(None, "synchronous", &"NORMAL")?;
        conn.pragma_update(None, "temp_store", &"MEMORY")?;
        conn.pragma_update(None, "journal_mode", &"WAL")?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS session_info (
                session_id BLOB PRIMARY KEY,
                created_at_ms INTEGER NOT NULL,
                key_epoch INTEGER NOT NULL,
                server_ver INTEGER NOT NULL,
                rtt_hint_us INTEGER NOT NULL,
                active INTEGER NOT NULL
            );",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS user_profile (
                user_id TEXT PRIMARY KEY,
                identity TEXT NOT NULL,
                last_seen_ms INTEGER NOT NULL
            );",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS wallets (
                wallet_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                currency TEXT NOT NULL,
                balance_minor INTEGER NOT NULL,
                decimal_places INTEGER NOT NULL
            );",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS balances (
                currency TEXT PRIMARY KEY,
                amount_minor INTEGER NOT NULL,
                decimal_places INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS transactions (
                tx_id TEXT PRIMARY KEY,
                timestamp_secs INTEGER NOT NULL,
                amount_minor INTEGER NOT NULL,
                counterpart TEXT NOT NULL,
                reference TEXT NOT NULL,
                currency TEXT NOT NULL
            );",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS sync_metadata (
                key TEXT PRIMARY KEY,
                val TEXT NOT NULL
            );",
            [],
        )?;

        // Ensure indices for transaction queries
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_transactions_timestamp 
             ON transactions (timestamp_secs DESC);",
            [],
        )?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_transactions_currency 
             ON transactions (currency);",
            [],
        )?;

        Ok(())
    }

    // ── Session Info ──────────────────────────────────────────────────────────

    pub async fn save_session(&self, session: SessionInfo) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT OR REPLACE INTO session_info 
                 (session_id, created_at_ms, key_epoch, server_ver, rtt_hint_us, active) 
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    session.session_id,
                    session.created_at_ms,
                    session.key_epoch,
                    session.server_ver,
                    session.rtt_hint_us,
                    if session.active { 1 } else { 0 }
                ],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn get_active_session(&self) -> BtdResult<Option<SessionInfo>> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare(
                "SELECT session_id, created_at_ms, key_epoch, server_ver, rtt_hint_us, active 
                 FROM session_info WHERE active = 1 LIMIT 1",
            )?;
            let mut rows = stmt.query([])?;
            if let Some(row) = rows.next()? {
                Ok(Some(SessionInfo {
                    session_id: row.get(0)?,
                    created_at_ms: row.get(1)?,
                    key_epoch: row.get(2)?,
                    server_ver: row.get(3)?,
                    rtt_hint_us: row.get(4)?,
                    active: row.get::<_, i32>(5)? == 1,
                }))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn clear_active_session(&self) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute("UPDATE session_info SET active = 0 WHERE active = 1", [])?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    // ── User Profile ──────────────────────────────────────────────────────────

    pub async fn save_profile(&self, profile: UserProfile) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT OR REPLACE INTO user_profile (user_id, identity, last_seen_ms) 
                 VALUES (?1, ?2, ?3)",
                params![profile.user_id, profile.identity, profile.last_seen_ms],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn get_profile(&self) -> BtdResult<Option<UserProfile>> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare(
                "SELECT user_id, identity, last_seen_ms FROM user_profile LIMIT 1",
            )?;
            let mut rows = stmt.query([])?;
            if let Some(row) = rows.next()? {
                Ok(Some(UserProfile {
                    user_id: row.get(0)?,
                    identity: row.get(1)?,
                    last_seen_ms: row.get(2)?,
                }))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    // ── Wallets ───────────────────────────────────────────────────────────────

    pub async fn save_wallet(&self, wallet: Wallet) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT OR REPLACE INTO wallets (wallet_id, user_id, currency, balance_minor, decimal_places) 
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    wallet.wallet_id,
                    wallet.user_id,
                    wallet.currency,
                    wallet.balance_minor,
                    wallet.decimal_places
                ],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    // ── Balances ──────────────────────────────────────────────────────────────

    pub async fn save_balance(&self, balance: BalanceSnapshot) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT OR REPLACE INTO balances (currency, amount_minor, decimal_places, updated_at_ms) 
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    balance.currency,
                    balance.amount_minor,
                    balance.decimal_places,
                    balance.updated_at_ms
                ],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn get_balance(&self, currency: &str) -> BtdResult<Option<BalanceSnapshot>> {
        let conn = Arc::clone(&self.conn);
        let curr = currency.to_string();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare(
                "SELECT currency, amount_minor, decimal_places, updated_at_ms 
                 FROM balances WHERE currency = ?1",
            )?;
            let mut rows = stmt.query(params![curr])?;
            if let Some(row) = rows.next()? {
                Ok(Some(BalanceSnapshot {
                    currency: row.get(0)?,
                    amount_minor: row.get(1)?,
                    decimal_places: row.get(2)?,
                    updated_at_ms: row.get(3)?,
                }))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn get_all_balances(&self) -> BtdResult<Vec<BalanceSnapshot>> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare(
                "SELECT currency, amount_minor, decimal_places, updated_at_ms FROM balances",
            )?;
            let mut rows = stmt.query([])?;
            let mut results = Vec::new();
            while let Some(row) = rows.next()? {
                results.push(BalanceSnapshot {
                    currency: row.get(0)?,
                    amount_minor: row.get(1)?,
                    decimal_places: row.get(2)?,
                    updated_at_ms: row.get(3)?,
                });
            }
            Ok(results)
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    // ── Transactions ──────────────────────────────────────────────────────────

    pub async fn save_transaction(&self, tx: Transaction) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT OR REPLACE INTO transactions 
                 (tx_id, timestamp_secs, amount_minor, counterpart, reference, currency) 
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    tx.tx_id,
                    tx.timestamp_secs,
                    tx.amount_minor,
                    tx.counterpart,
                    tx.reference,
                    tx.currency
                ],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn get_transactions(&self, currency: &str) -> BtdResult<Vec<Transaction>> {
        let conn = Arc::clone(&self.conn);
        let curr = currency.to_string();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare(
                "SELECT tx_id, timestamp_secs, amount_minor, counterpart, reference, currency 
                 FROM transactions WHERE currency = ?1 ORDER BY timestamp_secs DESC",
            )?;
            let mut rows = stmt.query(params![curr])?;
            let mut results = Vec::new();
            while let Some(row) = rows.next()? {
                results.push(Transaction {
                    tx_id: row.get(0)?,
                    timestamp_secs: row.get(1)?,
                    amount_minor: row.get(2)?,
                    counterpart: row.get(3)?,
                    reference: row.get(4)?,
                    currency: row.get(5)?,
                });
            }
            Ok(results)
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    // ── Sync Metadata ─────────────────────────────────────────────────────────

    pub async fn save_sync_metadata(&self, key: &str, val: &str) -> BtdResult<()> {
        let conn = Arc::clone(&self.conn);
        let k = key.to_string();
        let v = val.to_string();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT OR REPLACE INTO sync_metadata (key, val) VALUES (?1, ?2)",
                params![k, v],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }

    pub async fn get_sync_metadata(&self, key: &str) -> BtdResult<Option<String>> {
        let conn = Arc::clone(&self.conn);
        let k = key.to_string();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare("SELECT val FROM sync_metadata WHERE key = ?1")?;
            let mut rows = stmt.query(params![k])?;
            if let Some(row) = rows.next()? {
                Ok(Some(row.get(0)?))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| BtdError::Internal(e.to_string()))?
    }
}
