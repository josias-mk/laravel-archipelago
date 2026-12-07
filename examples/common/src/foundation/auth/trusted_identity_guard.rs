use laravel::auth::RequestGuard;
use laravel::container::singleton;
use laravel::prelude::*;

use crate::foundation::auth::user_id;
use crate::foundation::config::Gateway;
use crate::iam::shadows::UserShadow;

#[singleton]
pub struct TrustedIdentity;

impl RequestGuard for TrustedIdentity {
    type User = UserShadow;

    async fn user(&self, request: &Request) -> laravel::Result<Option<UserShadow>> {
        let config = laravel::config();
        let gateway = config.section::<Gateway>();
        let secret = &gateway.secret;
        let now = laravel::now().timestamp().as_second();

        let Some(id) = request.header("x-identity").and_then(|header| user_id(header, secret, now)) else {
            return Ok(None);
        };

        UserShadow::find(id).await
    }
}
