use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel::validation::Validate;
use laravel_archipelago::ArchipelagoServiceProvider;
use laravel_archipelago::rpc::{self, Message};
use laravel_archipelago_rpc_http::RpcHttpServiceProvider;
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = i64)]
pub struct FindUserByToken {
    #[validate(required)]
    pub token: String,
}

pub async fn user_of_token(token: &str) -> laravel::Result<Option<i64>> {
    rpc::send(FindUserByToken { token: token.to_owned() }).await
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
            providers.add(RpcHttpServiceProvider);
        })
}

pub mod testing {
    use laravel::Application;

    pub fn create() -> Application {
        super::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_envs([
                ("SERVICE_NAME", "gateway"),
                ("RPC_SECRET", "a-secret-for-tests"),
                ("RPC_CACHE_DRIVER", "memory"),
                ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
                ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ])
            .create()
    }
}
