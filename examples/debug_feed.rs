// examples/debug_feed.rs — imprime avatar_url de los autores del discover.
use std::time::Duration;
use btdlib::proto::{client_request, client_response, ClientRequest};
use btdlib::BtClient;

#[tokio::main]
async fn main() {
    let pubkey = std::env::var("BTPROTO_SERVER_PUBKEY").unwrap();
    let client = BtClient::builder()
        .endpoint("127.0.0.1", 9090)
        .server_pubkey(pubkey)
        .request_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    client.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;

    let auth = client.invoke(ClientRequest {
        request_id: 0,
        payload: Some(client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: "buzzster".into(),
            credential: b"buzzster123".to_vec(),
        })),
    }).await.unwrap();
    assert!(auth.success, "{}", auth.error_message);

    let resp = client.invoke(ClientRequest {
        request_id: 0,
        payload: Some(client_request::Payload::GetFeed(btdlib::proto::GetFeedCall {
            kind: btdlib::proto::FeedKind::FeedDiscover as i32,
            actor_handle: String::new(),
            cursor: String::new(),
            limit: 30,
            hashtag: String::new(),
        })),
    }).await.unwrap();

    if let Some(client_response::Payload::GetFeed(r)) = resp.payload {
        for item in &r.items {
            let p = item.post.as_ref().unwrap();
            let a = p.author.as_ref().unwrap();
            println!(
                "@{:<14} verified={:<5} avatar={:<3} | {}",
                a.handle,
                a.verified,
                if a.avatar_url.is_empty() { "NO" } else { "SÍ" },
                p.text.chars().take(40).collect::<String>()
            );
        }
    }
    // Actor concreto: kevvogeek
    let resp = client.invoke(ClientRequest {
        request_id: 0,
        payload: Some(client_request::Payload::GetActor(btdlib::proto::GetActorCall {
            handle: "kevvogeek".into(),
        })),
    }).await.unwrap();
    if let Some(client_response::Payload::GetActor(r)) = resp.payload {
        let a = r.actor.unwrap();
        println!("\nkevvogeek verified={} avatar_url={}", a.verified, a.avatar_url);
    }
    client.shutdown().await.ok();
}
