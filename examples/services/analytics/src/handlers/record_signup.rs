use common::iam::events::UserRegistered;
use laravel::model::create;
use laravel_archipelago::stream::stream_handler;

use crate::models::Signup;

// une seconde livraison d'Ada trouve sa ligne et n'en écrit pas d'autre
#[stream_handler]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    Signup::first_or_create(Signup::user_id.eq(event.user_id), create!(Signup { .. })).await?;

    Ok(())
}
