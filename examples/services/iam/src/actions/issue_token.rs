use hex::encode;
use laravel::model::create;
use laravel::str::random;
use sha2::{Digest, Sha256};

use crate::config::tokens::Tokens;
use crate::models::{AccessToken, User};

pub fn token_hash(token: &str) -> String {
    encode(Sha256::digest(token.as_bytes()))
}

pub async fn issue_token(user: &User) -> laravel::Result<String> {
    let token = random(40);
    let config = laravel::config();
    let expires_at = laravel::now().timestamp().checked_add(*config.section::<Tokens>().time)?;

    create!(AccessToken { user_id: user.id, token_hash: token_hash(&token), expires_at }).await?;

    Ok(token)
}
