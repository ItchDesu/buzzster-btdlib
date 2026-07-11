// examples/minimal_client.rs — Minimal client example demonstrating BTDLib usage.
//
// Usage:
//   export BTPROTO_SERVER_PUBKEY=<server_hex_pubkey>
//   cargo run --example minimal_client
//
// If BTPROTO_SERVER_PUBKEY is not set, the example runs in OFFLINE mode
// to demonstrate local database and in-memory cache operations.

use std::time::Duration;
use btdlib::proto::{ClientRequest, client_request, client_response};
use btdlib::{BtClient, BtdResult};

#[tokio::main]
async fn main() -> BtdResult<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("btdlib=info".parse().unwrap()),
        )
        .init();

    // Check if server public key is set. If not, fallback to offline demo.
    let pubkey_opt = std::env::var("BTPROTO_SERVER_PUBKEY").ok();
    let offline = pubkey_opt.is_none();

    let mut builder = BtClient::builder()
        .storage_path("btdlib_demo.db")
        .request_timeout(Duration::from_secs(5));

    if offline {
        println!("\n>>> RUNNING IN OFFLINE MODE (No server pubkey set) <<<");
        builder = builder.offline_mode(true);
    } else {
        let pubkey = pubkey_opt.unwrap();
        println!("\n>>> RUNNING IN ONLINE MODE (Server pubkey: {}) <<<", pubkey);
        builder = builder
            .offline_mode(false)
            .endpoint("127.0.0.1", 9090)
            .server_pubkey(pubkey)
            .credentials("alice@buzzster.io", b"secret".to_vec());
    }

    let client = builder.build()?;

    // 1. Subscribe to updates broadcast
    let mut update_rx = client.subscribe();
    tokio::spawn(async move {
        while let Ok(update) = update_rx.recv().await {
            if let Some(payload) = update.payload {
                match payload {
                    btdlib::proto::client_update::Payload::ConnectionState(c) => {
                        println!("[Update] ConnectionState: {:?}", c.state);
                    }
                    btdlib::proto::client_update::Payload::AuthState(a) => {
                        println!("[Update] AuthState: {:?}", a.state);
                    }
                    btdlib::proto::client_update::Payload::BalanceChanged(b) => {
                        if let Some(bal) = b.balance {
                            println!("[Update] Balance changed: {} = {}", bal.currency, bal.amount_minor);
                        }
                    }
                    btdlib::proto::client_update::Payload::SyncProgress(s) => {
                        println!("[Update] Sync progress: {:?} ({}%) - {}", s.state, s.progress_pct, s.message);
                    }
                    other => {
                        println!("[Update] Other push event: {:?}", other);
                    }
                }
            }
        }
    });

    // 2. Start client tasks
    client.start().await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // 3. Invoke Auth dummy credentials (if online mode)
    if !offline {
        println!("\n--- Invoking Auth Call ---");
        let auth_req = ClientRequest {
            request_id: 0,
            payload: Some(client_request::Payload::Auth(btdlib::proto::AuthCall {
                identity: "alice@buzzster.io".to_string(),
                credential: b"secret".to_vec(),
            })),
        };

        match client.invoke(auth_req).await {
            Ok(resp) => {
                if resp.success {
                    if let Some(client_response::Payload::Auth(r)) = resp.payload {
                        println!("Auth successful! Canonical user ID: {}", r.user_id);
                    }
                } else {
                    println!("Auth rejected: {}", resp.error_message);
                }
            }
            Err(e) => println!("Auth failed: {:?}", e),
        }
    }

    // 4. Populate cache/storage dummy balance if offline (so get_balance has data to read)
    if offline {
        println!("\n--- Setting up Local Storage Balance for Offline read demo ---");
        // We write to cache & DB directly to simulate cache entries
        let db = btdlib::storage::Storage::open(Some("btdlib_demo.db".to_string()))?;
        db.save_balance(btdlib::models::BalanceSnapshot {
            currency: "USD".to_string(),
            amount_minor: 750000, // 7500.00
            decimal_places: 2,
            updated_at_ms: 123456789,
        }).await?;
    }

    // 5. Query Balance (offline served from DB, online fetched via network)
    println!("\n--- Querying USD Balance ---");
    let bal_req = ClientRequest {
        request_id: 0,
        payload: Some(client_request::Payload::GetBalance(btdlib::proto::GetBalanceCall {
            currency: "USD".to_string(),
            force_refresh: false,
        })),
    };

    match client.invoke(bal_req).await {
        Ok(resp) => {
            if let Some(client_response::Payload::GetBalance(r)) = resp.payload {
                if let Some(bal) = r.balance {
                    let amount = bal.amount_minor as f64 / 10f64.powi(bal.decimal_places as i32);
                    println!("USD Balance: {:.2}", amount);
                }
            }
        }
        Err(e) => println!("Balance query failed: {:?}", e),
    }

    // 6. Demonstrate instant local cache retrieval
    if let Some(cached) = client.get_cached_balance("USD") {
        let amount = cached.amount_minor as f64 / 10f64.powi(cached.decimal_places as i32);
        println!("Verified Cached USD Balance: {:.2}", amount);
    }

    // 7. Cleanup shutdown
    tokio::time::sleep(Duration::from_millis(500)).await;
    println!("\nShutting down client...");
    client.shutdown().await?;

    Ok(())
}
