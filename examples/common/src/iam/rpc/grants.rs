use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// les permissions qu'un utilisateur tient de ses rôles
#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = Vec<String>)]
pub struct Grants {
    #[validate(min_value(1))]
    pub user_id: i64,
}
