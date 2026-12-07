use common::iam::events::UserRegistered;
use laravel::context;
use laravel::db;
use laravel::model::create;
use laravel_archipelago::stream::Event;

use crate::http::handlers::auth::RegisterRequest;
use crate::models::User;

pub async fn register_user(request: &RegisterRequest) -> laravel::Result<User> {
    let name = request.name.as_str();
    let email = request.email.as_str();
    let password = request.password.as_str();
    // posée par set_locale à l'arrivée de la demande
    let locale = context::get::<String>("locale").unwrap_or_else(|| "en".to_owned());
    let locale = locale.as_str();

    db::transaction(async |_tx| {
        let user = create!(User { name, email, password, locale }).await?;

        UserRegistered { user_id: user.id }.emit().await?;

        Ok(user)
    })
    .await
}
