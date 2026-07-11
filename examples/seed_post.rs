// examples/seed_post.rs — siembra un usuario demo con un post con imagen.
//
// Uso:
//   BTPROTO_SERVER_PUBKEY=<hex> SEED_IMAGE=/ruta/demo.png cargo run --example seed_post

use std::time::Duration;

use btdlib::proto::{client_request, client_response, ClientRequest};
use btdlib::BtClient;

#[tokio::main]
async fn main() {
    let pubkey = std::env::var("BTPROTO_SERVER_PUBKEY").expect("falta BTPROTO_SERVER_PUBKEY");
    let image_path = std::env::var("SEED_IMAGE").expect("falta SEED_IMAGE");
    let image = std::fs::read(&image_path).expect("no se pudo leer SEED_IMAGE");

    let client = BtClient::builder()
        .endpoint("127.0.0.1", 9090)
        .server_pubkey(pubkey)
        .request_timeout(Duration::from_secs(5))
        .build()
        .expect("builder");
    client.start().await.expect("start");
    tokio::time::sleep(Duration::from_millis(600)).await;

    let invoke = |payload| {
        let client = client.clone();
        async move {
            let resp = client
                .invoke(ClientRequest { request_id: 0, payload: Some(payload) })
                .await
                .expect("invoke");
            if !resp.success {
                panic!("rechazado: {}", resp.error_message);
            }
            resp
        }
    };

    // Registro (o login si ya existe).
    let reg = client
        .invoke(ClientRequest {
            request_id: 0,
            payload: Some(client_request::Payload::Register(btdlib::proto::RegisterCall {
                handle: "buzzster".into(),
                password: "buzzster123".into(),
                display_name: "Buzzster Oficial".into(),
            })),
        })
        .await
        .expect("register");
    if !reg.success {
        println!("registro: {} — probando login", reg.error_message);
        invoke(client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: "buzzster".into(),
            credential: b"buzzster123".to_vec(),
        }))
        .await;
    }

    // Upload + PUT a MinIO.
    let resp = invoke(client_request::Payload::UploadMedia(btdlib::proto::UploadMediaCall {
        file_name: "bienvenida.png".into(),
        mime: "image/png".into(),
        size_bytes: image.len() as u64,
    }))
    .await;
    let up = match resp.payload {
        Some(client_response::Payload::UploadMedia(r)) => r,
        _ => panic!("respuesta inesperada"),
    };
    let put = reqwest::Client::new()
        .put(&up.upload_url)
        .header("content-type", "image/png")
        .body(image)
        .send()
        .await
        .expect("PUT");
    assert!(put.status().is_success(), "PUT: {}", put.status());

    let resp = invoke(client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
        text: "¡Novedades en #buzzster! 🎉 Hashtags, menciones y previews de links \
               al estilo Twitter. Mira el protocolo que nos inspira: \
               https://github.com/bluesky-social/atproto"
            .into(),
        reply_to_post_id: String::new(),
        media_ids: vec![up.media_id],
    }))
    .await;
    if let Some(client_response::Payload::CreatePost(r)) = resp.payload {
        let p = r.post.unwrap();
        println!("✅ post sembrado: {} con {} media", p.post_id, p.media.len());
    }

    client.shutdown().await.ok();
}
