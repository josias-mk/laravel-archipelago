use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// la version 1 rendait les permissions de tous les services
#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", name = "grants", version = 2, answer = Vec<String>)]
pub struct GrantsV2 {
    #[validate(min_value(1))]
    pub user_id: i64,
    #[validate(required)]
    pub service: String,
}
