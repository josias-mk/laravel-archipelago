use common::iam::rpc::FindUserByToken;
use laravel_archipelago::rpc::answers;

use crate::actions::issue_token::token_hash;
use crate::models::AccessToken;

#[answers]
pub async fn find_user_by_token(message: FindUserByToken) -> laravel::Result<Option<i64>> {
    let token = AccessToken::query()
        .filter(AccessToken::token_hash.eq(token_hash(&message.token)))
        .filter(AccessToken::expires_at.gt(laravel::now().timestamp()))
        .first()
        .await?;

    Ok(token.map(|token| token.user_id))
}
