use laravel::Application;
use laravel::foundation::ApplicationBuilder;

pub fn create() -> Application {
    configure().create()
}

// each test gets an empty in-memory SQLite database; events stay in the process, calls to iam are faked
pub fn configure() -> ApplicationBuilder {
    crate::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", "analytics"),
            ("DATABASE_URL", "sqlite::memory:"),
            ("CACHE_STORE", "memory"),
            ("IAM_HOST", "http://127.0.0.1:9001"),
            ("RPC_SECRET", "a-secret-for-tests"),
            ("RPC_CACHE_DRIVER", "memory"),
            ("GATEWAY_SECRET", "another-secret-for-tests"),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
        ])
        .refresh_database()
}
