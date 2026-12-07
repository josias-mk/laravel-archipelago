use common::iam::services::IamClient;
use laravel::db::{self, values};

pub async fn assign_role(user_id: i64, role_id: i64) -> laravel::Result<()> {
    db::table("role_user")
        .insert(values! { role_id: role_id, user_id: user_id })
        .await?;

    IamClient::forget_grants(user_id).await
}
