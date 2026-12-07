use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;

// X-Identity vaut {contenu}.{signature} : le contenu est un JSON en base64url avec `sub` et `exp`

pub fn sign(id: i64, expires_at: i64, secret: &str) -> laravel::Result<String> {
    let payload = URL_SAFE_NO_PAD.encode(json!({ "sub": id, "exp": expires_at }).to_string());
    let signature = hex::encode(mac(secret, &payload)?.finalize().into_bytes());

    Ok(format!("{payload}.{signature}"))
}

pub fn user_id(header: &str, secret: &str, now: i64) -> Option<i64> {
    let (payload, signature) = header.split_once('.')?;

    // comparaison en temps constant
    mac(secret, payload)
        .ok()?
        .verify_slice(&hex::decode(signature).ok()?)
        .ok()?;

    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;

    if claims.get("exp")?.as_i64()? < now {
        return None;
    }

    let subject = claims.get("sub")?;

    subject.as_i64().or_else(|| subject.as_str()?.parse().ok())
}

fn mac(secret: &str, payload: &str) -> laravel::Result<Hmac<Sha256>> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    mac.update(payload.as_bytes());

    Ok(mac)
}
