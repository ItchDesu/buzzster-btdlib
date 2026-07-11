// examples/gork_test.rs — prueba que Gork responde a menciones y DMs.
use std::time::Duration;
use btdlib::proto::{client_request, client_response, ClientRequest};
use btdlib::BtClient;

fn req(p: client_request::Payload) -> ClientRequest {
    ClientRequest { request_id: 0, payload: Some(p) }
}

#[tokio::main]
async fn main() {
    let pubkey = std::env::var("BTPROTO_SERVER_PUBKEY").unwrap();
    let suffix = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .unwrap().as_secs() % 100000;
    let handle = format!("tester{suffix}");

    let c = BtClient::builder().endpoint("127.0.0.1", 9090)
        .server_pubkey(pubkey).request_timeout(Duration::from_secs(70))
        .storage_path(std::env::temp_dir().join(format!("gork_{suffix}.db")).to_string_lossy().to_string())
        .build().unwrap();
    c.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;

    // Suscripción para ver DMs entrantes de Gork.
    let mut up = c.subscribe();
    tokio::spawn(async move {
        while let Ok(u) = up.recv().await {
            if let Some(btdlib::proto::client_update::Payload::DmReceived(d)) = u.payload {
                println!("💬 DM de @{}: {}", d.from.unwrap().handle, d.message.unwrap().text);
            }
        }
    });

    let r = c.invoke(req(client_request::Payload::Register(btdlib::proto::RegisterCall{
        handle: handle.clone(), password: "secret123".into(), display_name: "Tester".into(),
    }))).await.unwrap();
    assert!(r.success, "registro: {}", r.error_message);
    println!("[ok] registrado @{handle}");

    // 1) Mención pública a @gork
    let r = c.invoke(req(client_request::Payload::CreatePost(btdlib::proto::CreatePostCall{
        text: "Hey @gork, preséntate en una frase y dime un dato curioso sobre Rust 🦀".into(),
        reply_to_post_id: String::new(), media_ids: vec![],
        quoted_post_id: String::new(), poll_options: vec![], poll_duration_hours: 0,
    }))).await.unwrap();
    let post_id = if let Some(client_response::Payload::CreatePost(x)) = r.payload {
        x.post.unwrap().post_id } else { panic!() };
    println!("[ok] mención publicada, esperando a Gork…");

    // Esperar a que Gork responda (poll del hilo)
    let mut answered = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let t = c.invoke(req(client_request::Payload::GetThread(btdlib::proto::GetThreadCall{
            post_id: post_id.clone(),
        }))).await.unwrap();
        if let Some(client_response::Payload::GetThread(x)) = t.payload {
            if let Some(reply) = x.replies.iter().find(|p| p.author.as_ref().map(|a| a.handle.as_str()) == Some("gork")) {
                println!("\n🤖 GORK respondió al post:\n   \"{}\"\n   (verified={})", reply.text, reply.author.as_ref().unwrap().verified);
                answered = true;
                break;
            }
        }
    }
    assert!(answered, "Gork no respondió al post en 60s");

    // 2) DM a Gork
    let r = c.invoke(req(client_request::Payload::SendDm(btdlib::proto::SendDmCall{
        to_handle: "gork".into(), text: "¿Cuál es la capital de Francia y por qué el cielo es azul? Sé breve.".into(),
    }))).await.unwrap();
    assert!(r.success, "dm: {}", r.error_message);
    println!("\n[ok] DM enviado a @gork, esperando respuesta en vivo…");
    tokio::time::sleep(Duration::from_secs(40)).await;

    c.shutdown().await.ok();
    println!("\n✅ Prueba de Gork completada");
}
