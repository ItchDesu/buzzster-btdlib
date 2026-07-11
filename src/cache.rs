// src/cache.rs — BTDLib in-memory entity cache.

use std::collections::HashMap;
use crate::models::{BalanceSnapshot, Transaction, UserProfile};

#[derive(Debug, Default, Clone)]
pub struct Cache {
    profile: Option<UserProfile>,
    balances: HashMap<String, BalanceSnapshot>,
    transactions: HashMap<String, Vec<Transaction>>,
}

impl Cache {
    pub fn new() -> Self {
        Self {
            profile: None,
            balances: HashMap::new(),
            transactions: HashMap::new(),
        }
    }

    // ── Profile ───────────────────────────────────────────────────────────────

    pub fn get_profile(&self) -> Option<UserProfile> {
        self.profile.clone()
    }

    pub fn set_profile(&mut self, profile: UserProfile) {
        self.profile = Some(profile);
    }

    pub fn clear_profile(&mut self) {
        self.profile = None;
    }

    // ── Balances ──────────────────────────────────────────────────────────────

    pub fn get_balance(&self, currency: &str) -> Option<BalanceSnapshot> {
        self.balances.get(currency).cloned()
    }

    pub fn get_all_balances(&self) -> Vec<BalanceSnapshot> {
        self.balances.values().cloned().collect()
    }

    pub fn set_balance(&mut self, balance: BalanceSnapshot) {
        self.balances.insert(balance.currency.clone(), balance);
    }

    pub fn clear_balances(&mut self) {
        self.balances.clear();
    }

    // ── Transactions ──────────────────────────────────────────────────────────

    pub fn get_transactions(&self, currency: &str) -> Vec<Transaction> {
        self.transactions.get(currency).cloned().unwrap_or_default()
    }

    pub fn set_transactions(&mut self, currency: &str, txs: Vec<Transaction>) {
        self.transactions.insert(currency.to_string(), txs);
    }

    pub fn add_transaction(&mut self, tx: Transaction) {
        let entry = self.transactions.entry(tx.currency.clone()).or_insert_with(Vec::new);
        
        // Avoid duplicate transaction entries in cache
        if !entry.iter().any(|t| t.tx_id == tx.tx_id) {
            entry.push(tx);
            // Keep sorted newest first
            entry.sort_by(|a, b| b.timestamp_secs.cmp(&a.timestamp_secs));
        }
    }

    pub fn clear_transactions(&mut self) {
        self.transactions.clear();
    }

    // ── Bulk clear ────────────────────────────────────────────────────────────

    pub fn clear_all(&mut self) {
        self.profile = None;
        self.balances.clear();
        self.transactions.clear();
    }
}
