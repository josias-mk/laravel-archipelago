use laravel::hash::Password;
use laravel::prelude::*;
use serde::Serialize;

use crate::actions::issue_token::issue_token;
use crate::actions::register_user::register_user;
use crate::models::User;

#[laravel::input]
#[validate(anyone)]
pub struct RegisterRequest {
    #[validate(required, max_length(255))]
    pub name: String,
    #[validate(required, email, unique(User::email))]
    pub email: String,
    #[validate(required, password)]
    pub password: Password,
}

#[derive(Serialize)]
pub struct Registered {
    pub id: i64,
}

pub async fn register(
    Valid(input): Valid<RegisterRequest>,
) -> laravel::Result<(StatusCode, Json<Registered>)> {
    let user = register_user(&input).await?;

    Ok((StatusCode::CREATED, Json(Registered { id: user.id })))
}

#[laravel::input]
#[validate(anyone)]
pub struct LoginRequest {
    #[validate(required, email)]
    pub email: String,
    #[validate(required)]
    pub password: String,
}

#[derive(Serialize)]
pub struct LoggedIn {
    pub token: String,
}

pub async fn login(Valid(input): Valid<LoginRequest>) -> laravel::Result<Json<LoggedIn>> {
    let user = User::query().filter(User::email.eq(input.email.as_str())).first().await?;

    let Some(user) = user else {
        // le même coût que pour une adresse connue : la réponse ne dit pas si l'adresse existe
        laravel::hash::make(&input.password).await?;

        return Err(laravel::abort_with(401, "Identifiants incorrects."));
    };
    if !laravel::hash::check(&input.password, user.password.as_str()).await {
        return Err(laravel::abort_with(401, "Identifiants incorrects."));
    }

    Ok(Json(LoggedIn { token: issue_token(&user).await? }))
}
