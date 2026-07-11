// examples/security_demo.rs — prueba e2e de TOTP (2FA) y passkeys.
//
//   cd ../btserver && cargo run          # arranca el servidor
//   export BTPROTO_SERVER_PUBKEY=<hex>
//   cargo run --example security_demo

use std::time::Duration;

use btdlib::proto::{client_request, client_response, ClientRequest};
use btdlib::{BtClient, BtdResult};

use ed25519_dalek::{Signer, SigningKey};
use hmac::{Hmac, Mac};
use sha1::Sha1;

fn req(p: client_request::Payload) -> ClientRequest {
    ClientRequest { request_id: 0, payload: Some(p) }
}

async fn invoke(c: &BtClient, p: client_request::Payload) -> btdlib::proto::ClientResponse {
    c.invoke(req(p)).await.expect("invoke")
}

/// TOTP RFC 6238 (SHA1, 6 dígitos, 30 s) — para simular la app de autenticación.
fn totp_now(secret_base32: &str) -> String {
    let secret =
        base32::decode(base32::Alphabet::Rfc4648 { padding: false }, &secret_base32.to_uppercase())
            .unwrap();
    let step = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        / 30;
    let mut mac = Hmac::<Sha1>::new_from_slice(&secret).unwrap();
    mac.update(&step.to_be_bytes());
    let d = mac.finalize().into_bytes();
    let off = (d[d.len() - 1] & 0x0f) as usize;
    let bin = ((d[off] as u32 & 0x7f) << 24)
        | ((d[off + 1] as u32) << 16)
        | ((d[off + 2] as u32) << 8)
        | (d[off + 3] as u32);
    format!("{:06}", bin % 1_000_000)
}

async fn mk_client(pubkey: &str, tag: &str) -> BtdResult<BtClient> {
    let c = BtClient::builder()
        .endpoint("127.0.0.1", 9090)
        .server_pubkey(pubkey)
        .storage_path(
            std::env::temp_dir().join(format!("sec_{tag}.db")).to_string_lossy().to_string(),
        )
        .request_timeout(Duration::from_secs(10))
        .build()?;
    c.start().await?;
    tokio::time::sleep(Duration::from_millis(600)).await;
    Ok(c)
}

#[tokio::main]
async fn main() -> BtdResult<()> {
    tracing_subscriber::fmt().with_env_filter("btdlib=warn").init();
    let pubkey = std::env::var("BTPROTO_SERVER_PUBKEY").expect("falta BTPROTO_SERVER_PUBKEY");
    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        % 100_000;
    let handle = format!("secuser{suffix}");
    let password = "supersecret123";

    // ── Registro ──────────────────────────────────────────────────────────────
    let c = mk_client(&pubkey, &format!("reg{suffix}")).await?;
    let r = invoke(
        &c,
        client_request::Payload::Register(btdlib::proto::RegisterCall {
            handle: handle.clone(),
            password: password.into(),
            display_name: "Sec Tester".into(),
        }),
    )
    .await;
    assert!(r.success, "registro: {}", r.error_message);
    println!("[ok] registrado @{handle}");

    // ── TOTP: enroll ──────────────────────────────────────────────────────────
    let r = invoke(&c, client_request::Payload::TotpEnrollBegin(btdlib::proto::TotpEnrollBeginCall {}))
        .await;
    let secret = match r.payload {
        Some(client_response::Payload::TotpEnrollBegin(x)) => {
            assert!(r.success, "totp begin: {}", r.error_message);
            println!("[ok] TOTP secreto emitido, otpauth: {}", &x.otpauth_uri[..40.min(x.otpauth_uri.len())]);
            x.secret_base32
        }
        _ => panic!("respuesta inesperada"),
    };
    // Confirmar con un código de la "app".
    let code = totp_now(&secret);
    let r = invoke(
        &c,
        client_request::Payload::TotpEnrollFinish(btdlib::proto::TotpEnrollFinishCall { code }),
    )
    .await;
    let recovery = match r.payload {
        Some(client_response::Payload::TotpEnrollFinish(x)) => {
            assert!(r.success, "totp finish: {}", r.error_message);
            assert_eq!(x.recovery_codes.len(), 10);
            println!("[ok] 2FA activado, {} códigos de recuperación (ej: {})", x.recovery_codes.len(), x.recovery_codes[0]);
            x.recovery_codes
        }
        _ => panic!("respuesta inesperada"),
    };
    c.shutdown().await.ok();

    // ── Login SIN 2FA debe pedir el código ────────────────────────────────────
    let c2 = mk_client(&pubkey, &format!("l1{suffix}")).await?;
    let r = invoke(
        &c2,
        client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: handle.clone(),
            credential: password.as_bytes().to_vec(),
            totp_code: String::new(),
        }),
    )
    .await;
    assert!(!r.success && r.error_message == "totp_required", "esperaba totp_required, got: {} / {}", r.success, r.error_message);
    println!("[ok] login sin código rechazado (totp_required)");

    // ── Login CON código TOTP ─────────────────────────────────────────────────
    let r = invoke(
        &c2,
        client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: handle.clone(),
            credential: password.as_bytes().to_vec(),
            totp_code: totp_now(&secret),
        }),
    )
    .await;
    assert!(r.success, "login 2fa: {}", r.error_message);
    println!("[ok] login con código TOTP correcto");
    c2.shutdown().await.ok();

    // ── Login con código de recuperación ──────────────────────────────────────
    let c3 = mk_client(&pubkey, &format!("l2{suffix}")).await?;
    let r = invoke(
        &c3,
        client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: handle.clone(),
            credential: password.as_bytes().to_vec(),
            totp_code: recovery[0].clone(),
        }),
    )
    .await;
    assert!(r.success, "login recovery: {}", r.error_message);
    println!("[ok] login con código de recuperación correcto");
    // El recovery ya se consumió: reusarlo debe fallar.
    c3.shutdown().await.ok();
    let c3b = mk_client(&pubkey, &format!("l2b{suffix}")).await?;
    let r = invoke(
        &c3b,
        client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: handle.clone(),
            credential: password.as_bytes().to_vec(),
            totp_code: recovery[0].clone(),
        }),
    )
    .await;
    assert!(!r.success, "el recovery no debería reutilizarse");
    println!("[ok] código de recuperación de un solo uso (reuso rechazado)");
    c3b.shutdown().await.ok();

    // ── Passkey: registrar en sesión autenticada ──────────────────────────────
    let c4 = mk_client(&pubkey, &format!("pk{suffix}")).await?;
    let r = invoke(
        &c4,
        client_request::Payload::Auth(btdlib::proto::AuthCall {
            identity: handle.clone(),
            credential: password.as_bytes().to_vec(),
            totp_code: totp_now(&secret),
        }),
    )
    .await;
    assert!(r.success, "login para registrar passkey: {}", r.error_message);

    // Generamos el par Ed25519 (esto lo haría el Keystore del móvil).
    let sk = SigningKey::generate(&mut rand::rngs::OsRng);
    let pubkey_bytes = sk.verifying_key().to_bytes().to_vec();
    let cred_id = format!("cred-{suffix}");
    let r = invoke(
        &c4,
        client_request::Payload::PasskeyRegister(btdlib::proto::PasskeyRegisterCall {
            credential_id: cred_id.clone(),
            public_key: pubkey_bytes,
            device_name: "Pixel 9a (test)".into(),
        }),
    )
    .await;
    assert!(r.success, "passkey register: {}", r.error_message);
    println!("[ok] passkey registrada");
    c4.shutdown().await.ok();

    // ── Login SIN contraseña usando la passkey ────────────────────────────────
    let c5 = mk_client(&pubkey, &format!("pl{suffix}")).await?;
    let r = invoke(
        &c5,
        client_request::Payload::PasskeyLoginBegin(btdlib::proto::PasskeyLoginBeginCall {
            handle: handle.clone(),
        }),
    )
    .await;
    let (challenge, ids) = match r.payload {
        Some(client_response::Payload::PasskeyLoginBegin(x)) => {
            assert!(r.success, "passkey begin: {}", r.error_message);
            assert!(x.credential_ids.contains(&cred_id));
            (x.challenge, x.credential_ids)
        }
        _ => panic!("respuesta inesperada"),
    };
    // Firmamos el challenge con la clave privada (el móvil pediría biometría).
    let signature = sk.sign(&challenge).to_bytes().to_vec();
    let r = invoke(
        &c5,
        client_request::Payload::PasskeyLoginFinish(btdlib::proto::PasskeyLoginFinishCall {
            handle: handle.clone(),
            credential_id: ids[0].clone(),
            signature,
        }),
    )
    .await;
    assert!(r.success, "passkey login: {}", r.error_message);
    if let Some(client_response::Payload::Auth(a)) = r.payload {
        println!("[ok] login por passkey SIN contraseña ✓ (user_id={})", a.user_id);
    }

    // Firma inválida debe fallar.
    let r = invoke(
        &c5,
        client_request::Payload::PasskeyLoginBegin(btdlib::proto::PasskeyLoginBeginCall {
            handle: handle.clone(),
        }),
    )
    .await;
    if let Some(client_response::Payload::PasskeyLoginBegin(_)) = r.payload {
        let bad = invoke(
            &c5,
            client_request::Payload::PasskeyLoginFinish(btdlib::proto::PasskeyLoginFinishCall {
                handle: handle.clone(),
                credential_id: cred_id.clone(),
                signature: vec![0u8; 64],
            }),
        )
        .await;
        assert!(!bad.success, "una firma inválida no debería autenticar");
        println!("[ok] firma de passkey inválida rechazada");
    }
    c5.shutdown().await.ok();

    println!("\n✅ SECURITY DEMO COMPLETADA — TOTP + recovery + passkeys OK");
    Ok(())
}
