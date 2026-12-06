#![allow(dead_code)]

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel::validation::Validate;
use laravel_microservice::MicroserviceServiceProvider;
use laravel_microservice::rpc::Message;
use serde::{Deserialize, Serialize};

// the permissions a user holds through their roles
#[derive(Debug, Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = Vec<String>)]
pub struct Grants {
    #[validate(min_value(1))]
    pub user_id: i64,
}

// the permissions a user holds in one service
#[derive(Debug, Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", name = "grants", version = 2, answer = Vec<String>)]
pub struct GrantsV2 {
    #[validate(min_value(1))]
    pub user_id: i64,
    #[validate(required)]
    pub service: String,
}

// iam: Ada (42) is an analyst, Bob (7) has no role, nobody else exists
pub fn grants(message: &Grants) -> Option<Vec<String>> {
    match message.user_id {
        42 => Some(vec!["analytics.signups.read".to_owned()]),
        7 => Some(vec![]),
        _ => None,
    }
}

pub fn service(name: &str) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("SERVICE_NAME", name)
        .with_env("RPC_CACHE_CONNECTION", "memory")
        .with_env("EVENT_STREAM_TRANSPORT_DRIVER", "memory")
        .with_env("EVENT_STREAM_PUBLISHER_DRIVER", "direct")
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
}
