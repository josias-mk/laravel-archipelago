use laravel::auth::Access;

use crate::iam::services::IamClient;

pub async fn allows(user_id: i64, permission: &str) -> laravel::Result<Access> {
    let grants = IamClient::grants(user_id).await?;

    if grants.iter().any(|granted| granted == permission) {
        Ok(Access::allow())
    } else {
        Ok(Access::deny("Cette action demande une permission que vous n'avez pas."))
    }
}
