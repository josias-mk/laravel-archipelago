use laravel::Application;
use laravel::config::{Config, Env};
use laravel::foundation::ApplicationBuilder;
use laravel_microservice::{Microservice, MicroserviceServiceProvider};

#[test]
fn analytics_knows_where_iam_answers() {
    let app = analytics()
        .with_envs([("SERVICE_NAME", "analytics"), ("IAM_HOST", "http://iam.svc")])
        .create();
    let microservice = app.config().section::<Microservice>();

    assert_eq!(microservice.name, "analytics");
    assert_eq!(microservice.host("iam"), Some("http://iam.svc"));
    assert_eq!(microservice.host("notifications"), None);
}

#[test]
fn an_unset_variable_takes_the_documented_default() {
    let app = analytics()
        .with_envs([("SERVICE_NAME", "analytics"), ("IAM_HOST", "http://iam.svc")])
        .create();
    let microservice = app.config().section::<Microservice>();

    assert_eq!(microservice.rpc_driver, "http");
    assert_eq!(microservice.rpc_cache_connection, "shared");
    assert_eq!(microservice.rpc_cache_prefix, "");
    assert_eq!(microservice.event_stream_driver, "memory");
    assert_eq!(microservice.on_handle_failure, "block");
    assert!(!microservice.single_reader);
    assert_eq!(microservice.backoff, "2,4,8,16,32,60");
    assert_eq!(microservice.failed_driver, "redis");
    assert_eq!(microservice.failed_connection, "shared");
    assert!(!microservice.reliable_publish);
    assert!(!microservice.handle_once);
    assert_eq!(microservice.archive, "file");
}

#[test]
fn the_env_chooses_the_event_stream() {
    let app = analytics()
        .with_envs([
            ("SERVICE_NAME", "analytics"),
            ("IAM_HOST", "http://iam.svc"),
            ("EVENT_STREAM_DRIVER", "redis"),
            ("EVENT_STREAM_HANDLE_ONCE", "true"),
        ])
        .create();
    let microservice = app.config().section::<Microservice>();

    assert_eq!(microservice.event_stream_driver, "redis");
    assert!(microservice.handle_once);
}

#[test]
fn a_service_without_a_name_does_not_start() {
    let error = analytics()
        .with_env("IAM_HOST", "http://iam.svc")
        .try_create()
        .expect_err("analytics should not start without SERVICE_NAME")
        .to_string();

    assert!(error.contains("`SERVICE_NAME` is required, but isn't set"), "{error}");
}

#[test]
fn analytics_does_not_start_without_the_address_of_iam() {
    let error = analytics()
        .with_env("SERVICE_NAME", "analytics")
        .try_create()
        .expect_err("analytics should not start without IAM_HOST")
        .to_string();

    assert!(error.contains("`IAM_HOST` is required, but isn't set"), "{error}");
}

#[tokio::test]
async fn analytics_does_not_start_with_an_unknown_rpc_driver() {
    let error = analytics()
        .with_envs([
            ("SERVICE_NAME", "analytics"),
            ("IAM_HOST", "http://iam.svc"),
            ("RPC_DRIVER", "grpc"),
        ])
        .create()
        .boot()
        .await
        .expect_err("analytics calls iam through a driver nobody registered")
        .to_string();

    assert!(error.contains("RPC_DRIVER is `grpc`"), "{error}");
}

#[tokio::test]
async fn notifications_does_not_start_with_an_unknown_stream_driver() {
    let error = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([("SERVICE_NAME", "notifications"), ("EVENT_STREAM_DRIVER", "kafka")])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .create()
        .boot()
        .await
        .expect_err("no library registers kafka")
        .to_string();

    assert!(error.contains("EVENT_STREAM_DRIVER is `kafka`"), "{error}");
}

#[tokio::test]
async fn notifications_does_not_start_with_an_unknown_conduct_on_failure() {
    let error = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", "notifications"),
            ("EVENT_STREAM_ON_HANDLE_FAILURE", "retry"),
        ])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .create()
        .boot()
        .await
        .expect_err("retry isn't a conduct")
        .to_string();

    assert!(error.contains("EVENT_STREAM_ON_HANDLE_FAILURE is `retry`"), "{error}");
}

async fn boot_error<const N: usize>(envs: [(&str, &str); N]) -> String {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("SERVICE_NAME", "notifications")
        .with_envs(envs)
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .create()
        .boot()
        .await
        .expect_err("notifications should not start")
        .to_string()
}

#[tokio::test]
async fn notifications_does_not_start_with_an_unreadable_backoff() {
    let error = boot_error([("EVENT_STREAM_BACKOFF", "2s,4s")]).await;

    assert!(error.contains("EVENT_STREAM_BACKOFF is `2s,4s`"), "{error}");
}

#[tokio::test]
async fn notifications_does_not_defer_without_the_redis_connection_of_its_notes() {
    let error = boot_error([
        ("EVENT_STREAM_ON_HANDLE_FAILURE", "defer"),
        ("EVENT_STREAM_FAILED_CONNECTION", "notes"),
    ])
    .await;

    assert!(
        error.contains("EVENT_STREAM_FAILED_CONNECTION names `notes`"),
        "{error}"
    );
}

#[tokio::test]
async fn a_service_that_calls_nobody_starts_without_a_driver() {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([("SERVICE_NAME", "notifications"), ("RPC_DRIVER", "grpc")])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .create()
        .boot()
        .await
        .expect("notifications calls nobody");
}

fn analytics() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .with_config(microservice)
}

fn microservice(config: &mut Config, env: &Env) {
    config
        .section_mut::<Microservice>()
        .service("iam", env.require::<String>("IAM_HOST"));
}
