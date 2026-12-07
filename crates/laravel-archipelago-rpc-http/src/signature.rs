use hmac::{Hmac, Mac};
use sha2::Sha256;

pub(crate) fn sign(secret: &str, timestamp: &str, path: &str, body: &str, context: &str) -> laravel::Result<String> {
    Ok(hex::encode(
        mac(secret, timestamp, path, body, context)?.finalize().into_bytes(),
    ))
}

pub(crate) fn verify(secret: &str, timestamp: &str, path: &str, body: &str, context: &str, signature: &str) -> bool {
    let Ok(signature) = hex::decode(signature) else {
        return false;
    };
    let Ok(mac) = mac(secret, timestamp, path, body, context) else {
        return false;
    };

    mac.verify_slice(&signature).is_ok()
}

fn mac(secret: &str, timestamp: &str, path: &str, body: &str, context: &str) -> laravel::Result<Hmac<Sha256>> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    mac.update([timestamp, path, body, context].join("\n").as_bytes());

    Ok(mac)
}
