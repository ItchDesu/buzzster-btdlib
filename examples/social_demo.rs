// examples/social_demo.rs — end-to-end smoke test of the Buzzster social API.
//
// Requires a running btserver:
//   cd ../btserver && cargo run
// Then:
//   export BTPROTO_SERVER_PUBKEY=<hex printed by the server>
//   cargo run --example social_demo

use std::time::Duration;

use btdlib::proto::{client_request, client_response, ClientRequest};
use btdlib::{BtClient, BtdResult};

fn req(payload: client_request::Payload) -> ClientRequest {
    ClientRequest { request_id: 0, payload: Some(payload) }
}

async fn must(
    client: &BtClient,
    what: &str,
    payload: client_request::Payload,
) -> btdlib::proto::ClientResponse {
    let resp = client.invoke(req(payload)).await.unwrap_or_else(|e| panic!("{what}: {e:?}"));
    if !resp.success {
        panic!("{what} rechazado: {}", resp.error_message);
    }
    println!("[ok] {what}");
    resp
}

#[tokio::main]
async fn main() -> BtdResult<()> {
    tracing_subscriber::fmt()
        .with_env_filter("btdlib=warn")
        .init();

    let pubkey = std::env::var("BTPROTO_SERVER_PUBKEY")
        .expect("exporta BTPROTO_SERVER_PUBKEY (lo imprime btserver al arrancar)");

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        % 100_000;
    let alice = format!("alice{suffix}");
    let bob = format!("bob{suffix}");

    let tmp = std::env::temp_dir();
    let mk_client = |db: String| {
        BtClient::builder()
            .endpoint("127.0.0.1", 9090)
            .server_pubkey(pubkey.clone())
            .storage_path(tmp.join(db).to_string_lossy().to_string())
            .request_timeout(Duration::from_secs(5))
            .build()
    };

    // ── Alice: registro y primer post ─────────────────────────────────────────
    let ca = mk_client(format!("social_demo_{alice}.db"))?;
    ca.start().await?;
    tokio::time::sleep(Duration::from_millis(600)).await;

    // Suscripción de Alice a updates: notificaciones + eventos en vivo.
    let mut alice_updates = ca.subscribe();
    let push_counter = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let push_counter2 = push_counter.clone();
    let ev_created = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let ev_counts = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let ev_deleted = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let dm_count = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let dmc = dm_count.clone();
    let (evc, evn, evd) = (ev_created.clone(), ev_counts.clone(), ev_deleted.clone());
    tokio::spawn(async move {
        use std::sync::atomic::Ordering::SeqCst;
        while let Ok(u) = alice_updates.recv().await {
            match u.payload {
                Some(btdlib::proto::client_update::Payload::NotificationReceived(n)) => {
                    let n = n.notification.unwrap_or_default();
                    let actor = n.actor.map(|a| a.handle).unwrap_or_default();
                    println!("[push→alice] {} de @{} {}", n.kind, actor, n.post_text);
                    push_counter2.fetch_add(1, SeqCst);
                }
                Some(btdlib::proto::client_update::Payload::DmReceived(d)) => {
                    let from = d.from.map(|a| a.handle).unwrap_or_default();
                    let text = d.message.map(|m| m.text).unwrap_or_default();
                    println!("[dm→alice] @{from}: {text}");
                    dmc.fetch_add(1, SeqCst);
                }
                Some(btdlib::proto::client_update::Payload::SocialEvent(e)) => {
                    match btdlib::proto::EventKind::try_from(e.kind) {
                        Ok(btdlib::proto::EventKind::EvPostCreated) => {
                            evc.fetch_add(1, SeqCst);
                        }
                        Ok(btdlib::proto::EventKind::EvPostDeleted) => {
                            evd.fetch_add(1, SeqCst);
                        }
                        _ => {
                            evn.fetch_add(1, SeqCst);
                        }
                    }
                }
                _ => {}
            }
        }
    });

    must(
        &ca,
        &format!("registro @{alice}"),
        client_request::Payload::Register(btdlib::proto::RegisterCall {
            handle: alice.clone(),
            password: "secret123".into(),
            display_name: "Alice Demo".into(),
        }),
    )
    .await;

    // Subida de media: alice adjunta un PNG de 1x1 a su primer post.
    let png_bytes: Vec<u8> = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48,
        0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00,
        0x00, 0x1F, 0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x44, 0x41, 0x54, 0x78,
        0x9C, 0x62, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00,
        0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    let resp = must(
        &ca,
        "alice registra subida de imagen",
        client_request::Payload::UploadMedia(btdlib::proto::UploadMediaCall {
            file_name: "pixel.png".into(),
            mime: "image/png".into(),
            size_bytes: png_bytes.len() as u64,
        }),
    )
    .await;
    let upload = match resp.payload {
        Some(client_response::Payload::UploadMedia(r)) => r,
        _ => panic!("respuesta inesperada"),
    };
    assert_eq!(upload.kind, "image");

    // PUT directo a MinIO con la URL prefirmada.
    let png_len = png_bytes.len();
    let http = reqwest::Client::new();
    let put = http
        .put(&upload.upload_url)
        .header("content-type", "image/png")
        .body(png_bytes)
        .send()
        .await
        .expect("PUT a MinIO falló");
    assert!(put.status().is_success(), "PUT a MinIO: {}", put.status());
    println!("[ok] imagen subida a MinIO ({})", put.status());

    let resp = must(
        &ca,
        "alice publica (imagen + hashtag + link)",
        client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
            text: "¡Hola Buzzster! Mi primer post 🚀 #bienvenida https://example.com".into(),
            reply_to_post_id: String::new(),
            media_ids: vec![upload.media_id.clone()],
            quoted_post_id: String::new(),
            poll_options: vec![],
            poll_duration_hours: 0,
        }),
    )
    .await;
    let alice_post = match resp.payload {
        Some(client_response::Payload::CreatePost(r)) => r.post.unwrap(),
        _ => panic!("respuesta inesperada"),
    };
    let alice_post_id = alice_post.post_id.clone();
    assert_eq!(alice_post.media.len(), 1, "el post debería llevar 1 media");
    assert_eq!(alice_post.media[0].kind, "image");
    let preview = alice_post.link_preview.clone().expect("debería tener link preview");
    assert!(!preview.title.is_empty(), "el preview debería tener título");
    println!(
        "      preview: \"{}\" ({}) img={}",
        preview.title,
        preview.site_name,
        if preview.image_url.is_empty() { "no" } else { "sí" }
    );

    // La URL GET prefirmada debe servir la imagen.
    let got = http
        .get(&alice_post.media[0].url)
        .send()
        .await
        .expect("GET de media falló");
    assert!(got.status().is_success(), "GET media: {}", got.status());
    let body = got.bytes().await.unwrap();
    assert_eq!(body.len(), png_len, "la descarga debe medir lo mismo que la subida");
    println!("[ok] media descargada de MinIO ({} bytes)", body.len());

    // ── Bob: registro, discover, follow, like, reply ──────────────────────────
    let cb = mk_client(format!("social_demo_{bob}.db"))?;
    cb.start().await?;
    tokio::time::sleep(Duration::from_millis(600)).await;

    must(
        &cb,
        &format!("registro @{bob}"),
        client_request::Payload::Register(btdlib::proto::RegisterCall {
            handle: bob.clone(),
            password: "secret123".into(),
            display_name: "Bob Demo".into(),
        }),
    )
    .await;

    let resp = must(
        &cb,
        "bob lee discover",
        client_request::Payload::GetFeed(btdlib::proto::GetFeedCall {
            kind: btdlib::proto::FeedKind::FeedDiscover as i32,
            actor_handle: String::new(),
            cursor: String::new(),
            limit: 20,
            hashtag: String::new(),
        }),
    )
    .await;
    let n_items = match &resp.payload {
        Some(client_response::Payload::GetFeed(r)) => r.items.len(),
        _ => panic!("respuesta inesperada"),
    };
    assert!(n_items >= 1, "discover debería contener el post de alice");
    println!("      discover tiene {n_items} posts");

    must(
        &cb,
        "bob sigue a alice",
        client_request::Payload::Follow(btdlib::proto::FollowCall {
            handle: alice.clone(),
            undo: false,
        }),
    )
    .await;

    must(
        &cb,
        "bob da like",
        client_request::Payload::Like(btdlib::proto::LikeCall {
            post_id: alice_post_id.clone(),
            undo: false,
        }),
    )
    .await;

    must(
        &cb,
        "bob responde",
        client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
            text: "¡Bienvenida Alice! 👋".into(),
            reply_to_post_id: alice_post_id.clone(),
            media_ids: vec![],
            quoted_post_id: String::new(),
            poll_options: vec![],
            poll_duration_hours: 0,
        }),
    )
    .await;

    must(
        &cb,
        "bob repostea",
        client_request::Payload::Repost(btdlib::proto::RepostCall {
            post_id: alice_post_id.clone(),
            undo: false,
        }),
    )
    .await;

    // Post con hashtag + mención → alice recibe push de "mention".
    must(
        &cb,
        "bob publica con hashtag y mención",
        client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
            text: format!("Probando #bienvenida junto a @{alice} 🎉"),
            reply_to_post_id: String::new(),
            media_ids: vec![],
            quoted_post_id: String::new(),
            poll_options: vec![],
            poll_duration_hours: 0,
        }),
    )
    .await;

    // Feed por hashtag.
    let resp = must(
        &cb,
        "bob abre el feed #bienvenida",
        client_request::Payload::GetFeed(btdlib::proto::GetFeedCall {
            kind: btdlib::proto::FeedKind::FeedHashtag as i32,
            actor_handle: String::new(),
            cursor: String::new(),
            limit: 20,
            hashtag: "bienvenida".into(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetFeed(r)) => {
            assert!(r.items.len() >= 2, "#bienvenida debería tener ≥2 posts");
            println!("      #bienvenida tiene {} posts", r.items.len());
        }
        _ => panic!("respuesta inesperada"),
    }

    // Tendencias.
    let resp = must(
        &cb,
        "bob consulta tendencias",
        client_request::Payload::GetTrends(btdlib::proto::GetTrendsCall { limit: 10 }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetTrends(r)) => {
            assert!(
                r.trends.iter().any(|t| t.tag == "bienvenida" && t.post_count >= 2),
                "bienvenida debería estar en tendencias"
            );
            let tags: Vec<String> =
                r.trends.iter().map(|t| format!("#{} ({})", t.tag, t.post_count)).collect();
            println!("      tendencias: {}", tags.join(", "));
        }
        _ => panic!("respuesta inesperada"),
    }

    // ── Verificaciones ────────────────────────────────────────────────────────
    let resp = must(
        &cb,
        "bob lee su timeline (following)",
        client_request::Payload::GetFeed(btdlib::proto::GetFeedCall {
            kind: btdlib::proto::FeedKind::FeedFollowing as i32,
            actor_handle: String::new(),
            cursor: String::new(),
            limit: 20,
            hashtag: String::new(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetFeed(r)) => {
            assert!(!r.items.is_empty(), "el timeline de bob no debería estar vacío");
            println!("      timeline de bob: {} items", r.items.len());
            for item in &r.items {
                let p = item.post.as_ref().unwrap();
                let author = p.author.as_ref().unwrap();
                let rb = if item.reposted_by_handle.is_empty() {
                    String::new()
                } else {
                    format!(" (repost de @{})", item.reposted_by_handle)
                };
                println!(
                    "        @{}: {} [♥{} ↻{} 💬{}]{}",
                    author.handle, p.text, p.like_count, p.repost_count, p.reply_count, rb
                );
            }
        }
        _ => panic!("respuesta inesperada"),
    }

    let resp = must(
        &cb,
        "bob abre el hilo",
        client_request::Payload::GetThread(btdlib::proto::GetThreadCall {
            post_id: alice_post_id.clone(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetThread(r)) => {
            let p = r.post.as_ref().unwrap();
            assert_eq!(p.reply_count, 1);
            assert_eq!(r.replies.len(), 1);
            assert!(p.viewer_liked && p.viewer_reposted);
            println!("      hilo ok: {} respuestas, ♥{}", r.replies.len(), p.like_count);
        }
        _ => panic!("respuesta inesperada"),
    }

    let resp = must(
        &cb,
        "bob busca actores",
        client_request::Payload::SearchActors(btdlib::proto::SearchActorsCall {
            query: "alice".into(),
            limit: 10,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::SearchActors(r)) => {
            assert!(r.actors.iter().any(|a| a.handle == alice));
            println!("      búsqueda encontró a @{alice}");
        }
        _ => panic!("respuesta inesperada"),
    }

    let resp = must(
        &cb,
        "perfil de alice visto por bob",
        client_request::Payload::GetActor(btdlib::proto::GetActorCall { handle: alice.clone() }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetActor(r)) => {
            let a = r.actor.as_ref().unwrap();
            assert!(a.viewer_following);
            assert_eq!(a.followers_count, 1);
            println!(
                "      @{}: {} seguidores, {} posts, viewer_following={}",
                a.handle, a.followers_count, a.posts_count, a.viewer_following
            );
        }
        _ => panic!("respuesta inesperada"),
    }

    // Alice consulta sus notificaciones (follow + like + reply + repost = 4)
    tokio::time::sleep(Duration::from_millis(400)).await;
    let resp = must(
        &ca,
        "alice lee notificaciones",
        client_request::Payload::GetNotifications(btdlib::proto::GetNotificationsCall {
            cursor: String::new(),
            limit: 20,
            mark_read: true,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetNotifications(r)) => {
            println!(
                "      alice tiene {} notificaciones ({} sin leer antes del mark_read)",
                r.notifications.len(),
                r.unread_count
            );
            assert_eq!(r.notifications.len(), 5); // el quote llega después
            for n in &r.notifications {
                let actor = n.actor.as_ref().map(|a| a.handle.clone()).unwrap_or_default();
                println!("        [{}] @{} → {}", n.kind, actor, n.post_text);
            }
        }
        _ => panic!("respuesta inesperada"),
    }

    // ── Funciones nuevas ──────────────────────────────────────────────────────

    // Seguidores / siguiendo.
    let resp = must(
        &ca,
        "alice consulta sus seguidores",
        client_request::Payload::GetFollows(btdlib::proto::GetFollowsCall {
            handle: String::new(),
            which: btdlib::proto::FollowsWhich::FollowsFollowers as i32,
            cursor: String::new(),
            limit: 20,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetFollows(r)) => {
            assert!(r.actors.iter().any(|a| a.handle == bob));
            println!("      seguidores de alice: {}", r.actors.len());
        }
        _ => panic!("respuesta inesperada"),
    }

    // Avatar: subir imagen y actualizar el perfil.
    let resp = must(
        &ca,
        "alice registra subida de avatar",
        client_request::Payload::UploadMedia(btdlib::proto::UploadMediaCall {
            file_name: "avatar.png".into(),
            mime: "image/png".into(),
            size_bytes: 67,
        }),
    )
    .await;
    let av = match resp.payload {
        Some(client_response::Payload::UploadMedia(r)) => r,
        _ => panic!("respuesta inesperada"),
    };
    let tiny_png: Vec<u8> = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48,
        0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00,
        0x00, 0x1F, 0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x44, 0x41, 0x54, 0x78,
        0x9C, 0x62, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00,
        0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    http.put(&av.upload_url)
        .header("content-type", "image/png")
        .body(tiny_png)
        .send()
        .await
        .expect("PUT avatar");
    let resp = must(
        &ca,
        "alice pone su avatar",
        client_request::Payload::UpdateProfile(btdlib::proto::UpdateProfileCall {
            display_name: "Alice Demo".into(),
            bio: "probando avatares".into(),
            avatar_media_id: av.media_id,
            banner_media_id: String::new(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::UpdateProfile(r)) => {
            let a = r.actor.as_ref().unwrap();
            assert!(!a.avatar_url.is_empty(), "avatar_url debería estar poblado");
            println!("      avatar_url ok ({} chars)", a.avatar_url.len());
        }
        _ => panic!("respuesta inesperada"),
    }

    // Guardar (bookmark) + feed de guardados.
    must(
        &cb,
        "bob guarda el post de alice",
        client_request::Payload::Bookmark(btdlib::proto::BookmarkCall {
            post_id: alice_post_id.clone(),
            undo: false,
        }),
    )
    .await;
    let resp = must(
        &cb,
        "bob abre sus guardados",
        client_request::Payload::GetFeed(btdlib::proto::GetFeedCall {
            kind: btdlib::proto::FeedKind::FeedBookmarks as i32,
            actor_handle: String::new(),
            cursor: String::new(),
            limit: 20,
            hashtag: String::new(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetFeed(r)) => {
            assert_eq!(r.items.len(), 1);
            let p = r.items[0].post.as_ref().unwrap();
            assert!(p.viewer_bookmarked, "viewer_bookmarked debería ser true");
            println!("      guardados de bob: {}", r.items.len());
        }
        _ => panic!("respuesta inesperada"),
    }

    // Editar un post propio.
    let resp = must(
        &cb,
        "bob edita su respuesta",
        client_request::Payload::EditPost(btdlib::proto::EditPostCall {
            post_id: {
                // recuperar la respuesta de bob desde el hilo
                let t = must(
                    &cb,
                    "releyendo hilo",
                    client_request::Payload::GetThread(btdlib::proto::GetThreadCall {
                        post_id: alice_post_id.clone(),
                    }),
                )
                .await;
                match &t.payload {
                    Some(client_response::Payload::GetThread(r)) => {
                        r.replies[0].post_id.clone()
                    }
                    _ => panic!("respuesta inesperada"),
                }
            },
            text: "¡Bienvenida Alice! 👋 (editado con #buzzster)".into(),
        }),
    )
    .await;
    let bob_reply_id = match &resp.payload {
        Some(client_response::Payload::EditPost(r)) => {
            let p = r.post.as_ref().unwrap();
            assert!(p.edited, "el post debería marcar edited=true");
            assert!(p.text.contains("editado"));
            println!("      post editado ok (edited={})", p.edited);
            p.post_id.clone()
        }
        _ => panic!("respuesta inesperada"),
    };

    // Eliminar un post propio (la respuesta editada).
    must(
        &cb,
        "bob elimina su respuesta",
        client_request::Payload::DeletePost(btdlib::proto::DeletePostCall {
            post_id: bob_reply_id,
        }),
    )
    .await;
    let resp = must(
        &cb,
        "hilo tras el borrado",
        client_request::Payload::GetThread(btdlib::proto::GetThreadCall {
            post_id: alice_post_id.clone(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetThread(r)) => {
            assert_eq!(r.replies.len(), 0, "la respuesta borrada no debe aparecer");
            println!("      borrado verificado: 0 respuestas en el hilo");
        }
        _ => panic!("respuesta inesperada"),
    }

    // ── Lote nuevo: quote, encuesta, pin, vistas, DMs, mute, búsqueda ────────

    // Quote: bob cita el post de alice → notificación "quote".
    let resp = must(
        &cb,
        "bob cita el post de alice",
        client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
            text: "Totalmente de acuerdo 💯".into(),
            reply_to_post_id: String::new(),
            media_ids: vec![],
            quoted_post_id: alice_post_id.clone(),
            poll_options: vec![],
            poll_duration_hours: 0,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::CreatePost(r)) => {
            let p = r.post.as_ref().unwrap();
            let q = p.quoted_post.as_ref().expect("debería llevar el post citado");
            assert_eq!(q.post_id, alice_post_id);
            println!("      quote ok: cita a \"{}\"", q.text.chars().take(30).collect::<String>());
        }
        _ => panic!("respuesta inesperada"),
    }

    // Encuesta: alice publica una, bob vota.
    let resp = must(
        &ca,
        "alice publica una encuesta",
        client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
            text: "¿Mejor stack para Buzzster?".into(),
            reply_to_post_id: String::new(),
            media_ids: vec![],
            quoted_post_id: String::new(),
            poll_options: vec!["Rust 🦀".into(), "Go".into(), "Zig".into()],
            poll_duration_hours: 24,
        }),
    )
    .await;
    let poll_post_id = match &resp.payload {
        Some(client_response::Payload::CreatePost(r)) => {
            let p = r.post.as_ref().unwrap();
            let poll = p.poll.as_ref().expect("debería llevar encuesta");
            assert_eq!(poll.options.len(), 3);
            p.post_id.clone()
        }
        _ => panic!("respuesta inesperada"),
    };
    let resp = must(
        &cb,
        "bob vota en la encuesta",
        client_request::Payload::VotePoll(btdlib::proto::VotePollCall {
            post_id: poll_post_id.clone(),
            option_index: 0,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::VotePoll(r)) => {
            let poll = r.poll.as_ref().unwrap();
            assert_eq!(poll.total_votes, 1);
            assert_eq!(poll.viewer_vote, 0);
            assert_eq!(poll.options[0].votes, 1);
            println!("      encuesta ok: Rust 🦀 = {} voto", poll.options[0].votes);
        }
        _ => panic!("respuesta inesperada"),
    }
    // Re-votar debe fallar.
    let revote = cb
        .invoke(req(client_request::Payload::VotePoll(btdlib::proto::VotePollCall {
            post_id: poll_post_id.clone(),
            option_index: 1,
        })))
        .await
        .unwrap();
    assert!(!revote.success, "no debería poder votar dos veces");
    println!("[ok] re-voto rechazado ({})", revote.error_message);

    // Pin: alice fija su primer post.
    must(
        &ca,
        "alice fija su post",
        client_request::Payload::PinPost(btdlib::proto::PinPostCall {
            post_id: alice_post_id.clone(),
        }),
    )
    .await;
    let resp = must(
        &cb,
        "perfil de alice muestra el pin",
        client_request::Payload::GetActor(btdlib::proto::GetActorCall { handle: alice.clone() }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetActor(r)) => {
            assert_eq!(r.actor.as_ref().unwrap().pinned_post_id, alice_post_id);
            println!("      pin ok");
        }
        _ => panic!("respuesta inesperada"),
    }

    // Vistas: el hilo se abrió antes → el post debe tener vistas.
    let resp = must(
        &cb,
        "vistas del post",
        client_request::Payload::GetThread(btdlib::proto::GetThreadCall {
            post_id: alice_post_id.clone(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetThread(r)) => {
            let v = r.post.as_ref().unwrap().views;
            assert!(v >= 1, "debería tener vistas, tiene {v}");
            println!("      vistas ok: {v}");
        }
        _ => panic!("respuesta inesperada"),
    }

    // DMs: bob escribe a alice (push en vivo) y alice lee.
    must(
        &cb,
        "bob envía un DM a alice",
        client_request::Payload::SendDm(btdlib::proto::SendDmCall {
            to_handle: alice.clone(),
            text: "¡Hola Alice! Probando los mensajes 🔐".into(),
        }),
    )
    .await;
    let resp = must(
        &ca,
        "alice lista conversaciones",
        client_request::Payload::GetConversations(btdlib::proto::GetConversationsCall {
            cursor: String::new(),
            limit: 20,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetConversations(r)) => {
            assert_eq!(r.conversations.len(), 1);
            assert_eq!(r.total_unread, 1, "debería tener 1 sin leer");
            let c = &r.conversations[0];
            assert_eq!(c.peer.as_ref().unwrap().handle, bob);
            println!("      conversaciones ok: 1 (sin leer: {})", r.total_unread);
        }
        _ => panic!("respuesta inesperada"),
    }
    let resp = must(
        &ca,
        "alice abre el chat (mark_read)",
        client_request::Payload::GetMessages(btdlib::proto::GetMessagesCall {
            peer_handle: bob.clone(),
            cursor: String::new(),
            limit: 50,
            mark_read: true,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetMessages(r)) => {
            assert_eq!(r.messages.len(), 1);
            assert!(!r.messages[0].mine, "el mensaje es de bob");
            println!("      chat ok: {} mensajes", r.messages.len());
        }
        _ => panic!("respuesta inesperada"),
    }

    // Moderación: carol publica, bob la silencia → desaparece de discover.
    let carol = format!("carol{suffix}");
    let cc = mk_client(format!("social_demo_{carol}.db"))?;
    cc.start().await?;
    tokio::time::sleep(Duration::from_millis(600)).await;
    must(
        &cc,
        &format!("registro @{carol}"),
        client_request::Payload::Register(btdlib::proto::RegisterCall {
            handle: carol.clone(),
            password: "secret123".into(),
            display_name: "Carol Demo".into(),
        }),
    )
    .await;
    must(
        &cc,
        "carol publica",
        client_request::Payload::CreatePost(btdlib::proto::CreatePostCall {
            text: "Hola, soy Carol 🌸".into(),
            reply_to_post_id: String::new(),
            media_ids: vec![],
            quoted_post_id: String::new(),
            poll_options: vec![],
            poll_duration_hours: 0,
        }),
    )
    .await;
    must(
        &cb,
        "bob silencia a carol",
        client_request::Payload::Moderate(btdlib::proto::ModerateCall {
            handle: carol.clone(),
            action: btdlib::proto::ModAction::ModMute as i32,
        }),
    )
    .await;
    let resp = must(
        &cb,
        "discover de bob sin carol",
        client_request::Payload::GetFeed(btdlib::proto::GetFeedCall {
            kind: btdlib::proto::FeedKind::FeedDiscover as i32,
            actor_handle: String::new(),
            cursor: String::new(),
            limit: 50,
            hashtag: String::new(),
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetFeed(r)) => {
            assert!(
                !r.items.iter().any(|i| i.post.as_ref().unwrap().author.as_ref().unwrap().handle == carol),
                "carol no debería aparecer silenciada"
            );
            println!("      mute ok: carol filtrada del discover");
        }
        _ => panic!("respuesta inesperada"),
    }

    // Lista de silenciados: carol debe aparecer.
    let resp = must(
        &cb,
        "bob lista silenciados",
        client_request::Payload::GetModerationList(btdlib::proto::GetModerationListCall {
            kind: btdlib::proto::ModerationKind::ModListMuted as i32,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetModerationList(r)) => {
            assert!(r.actors.iter().any(|a| a.handle == carol), "carol debería estar en silenciados");
            assert!(r.actors.iter().all(|a| a.viewer_muted), "todos deberían venir marcados como muted");
            println!("      lista de silenciados ok: {} cuenta(s)", r.actors.len());
        }
        _ => panic!("respuesta inesperada"),
    }
    // Bloquear a carol y comprobar la lista de bloqueados.
    must(
        &cb,
        "bob bloquea a carol",
        client_request::Payload::Moderate(btdlib::proto::ModerateCall {
            handle: carol.clone(),
            action: btdlib::proto::ModAction::ModBlock as i32,
        }),
    )
    .await;
    let resp = must(
        &cb,
        "bob lista bloqueados",
        client_request::Payload::GetModerationList(btdlib::proto::GetModerationListCall {
            kind: btdlib::proto::ModerationKind::ModListBlocked as i32,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetModerationList(r)) => {
            assert!(r.actors.iter().any(|a| a.handle == carol && a.viewer_blocked));
            println!("      lista de bloqueados ok: {} cuenta(s)", r.actors.len());
        }
        _ => panic!("respuesta inesperada"),
    }
    // Desbloquear y desmutear.
    must(
        &cb,
        "bob desbloquea a carol",
        client_request::Payload::Moderate(btdlib::proto::ModerateCall {
            handle: carol.clone(),
            action: btdlib::proto::ModAction::ModUnblock as i32,
        }),
    )
    .await;
    must(
        &cb,
        "bob desmutea a carol",
        client_request::Payload::Moderate(btdlib::proto::ModerateCall {
            handle: carol.clone(),
            action: btdlib::proto::ModAction::ModUnmute as i32,
        }),
    )
    .await;
    let resp = must(
        &cb,
        "listas vacías tras deshacer",
        client_request::Payload::GetModerationList(btdlib::proto::GetModerationListCall {
            kind: btdlib::proto::ModerationKind::ModListBlocked as i32,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::GetModerationList(r)) => {
            assert!(!r.actors.iter().any(|a| a.handle == carol), "carol ya no debería estar bloqueada");
            println!("      unblock/unmute ok: carol fuera de las listas");
        }
        _ => panic!("respuesta inesperada"),
    }

    // Búsqueda de posts full-text.
    let resp = must(
        &cb,
        "búsqueda de posts",
        client_request::Payload::SearchPosts(btdlib::proto::SearchPostsCall {
            query: "Buzzster".into(),
            cursor: String::new(),
            limit: 20,
        }),
    )
    .await;
    match &resp.payload {
        Some(client_response::Payload::SearchPosts(r)) => {
            assert!(!r.items.is_empty(), "la búsqueda debería encontrar posts");
            println!("      búsqueda de posts ok: {} resultados", r.items.len());
        }
        _ => panic!("respuesta inesperada"),
    }

    // DM push en vivo comprobado.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        dm_count.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "alice debería haber recibido 1 DM en vivo"
    );

    // Eventos en vivo recibidos por alice sin recargar nada.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (c, n, d) = (
        ev_created.load(std::sync::atomic::Ordering::SeqCst),
        ev_counts.load(std::sync::atomic::Ordering::SeqCst),
        ev_deleted.load(std::sync::atomic::Ordering::SeqCst),
    );
    println!("\n[eventos→alice] created={c} counts/updated={n} deleted={d}");
    assert!(c >= 2, "alice debería haber visto posts nuevos en vivo");
    assert!(n >= 3, "alice debería haber visto contadores en vivo");
    assert!(d >= 1, "alice debería haber visto el borrado en vivo");

    let pushes = push_counter.load(std::sync::atomic::Ordering::SeqCst);
    println!("[push] alice recibió {pushes} notificaciones en tiempo real");
    assert!(pushes >= 6, "alice debería haber recibido >=6 pushes en vivo, tiene {pushes}");

    ca.shutdown().await?;
    cb.shutdown().await?;
    cc.shutdown().await?;
    println!("\n✅ SOCIAL DEMO COMPLETADA SIN ERRORES");
    Ok(())
}
