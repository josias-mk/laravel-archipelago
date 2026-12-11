use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// The token's user; no answer for an unknown or expired token.
#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = i64)]
pub struct FindUserByToken {
    #[validate(required)]
    pub token: String,
}
