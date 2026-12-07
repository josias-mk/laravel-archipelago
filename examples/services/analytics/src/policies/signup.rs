use common::analytics::AnalyticsPermission;
use common::foundation::auth::allows;
use common::iam::shadows::UserShadow;
use laravel::auth::{Access, policy};

pub struct SignupPolicy;

#[policy]
impl SignupPolicy {
    pub async fn view_any(user: &UserShadow) -> laravel::Result<Access> {
        allows(user.id, AnalyticsPermission::ReadSignups.name()).await
    }
}
