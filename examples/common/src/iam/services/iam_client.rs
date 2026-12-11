use laravel::time::ToSpan;
use laravel_archipelago::rpc;

use crate::iam::rpc::Grants;

pub struct IamClient;

impl IamClient {
    pub async fn grants(user_id: i64) -> laravel::Result<Vec<String>> {
        let grants = rpc::send(Grants { user_id })
            // Cache for one week; iam invalidates the answer when the user's roles change.
            .remember(Self::grants_key(user_id), 7.days())
            .await?;

        Ok(grants.unwrap_or_default())
    }

    pub async fn forget_grants(user_id: i64) -> laravel::Result<()> {
        rpc::forget(&Self::grants_key(user_id)).await
    }

    // One key per user stores the complete permission list.
    fn grants_key(user_id: i64) -> String {
        format!("iam:grants:{user_id}")
    }
}
