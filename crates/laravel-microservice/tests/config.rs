use std::time::Duration;

use laravel::Application;
use laravel::config::Config;
use laravel::container::Container;
use laravel::foundation::ApplicationBuilder;
use laravel_microservice::rpc::{Call, RpcTransport};
use laravel_microservice::stream::{OnHandleFailure, Stream};
use laravel_microservice::wait::Backoff;
use laravel_microservice::{AnswerStore, Microservice, MicroserviceServiceProvider};
use serde_json::Value;

// a call driver of this test only: an application has it once its configuration holds the Loopback section
#[derive(Clone)]
struct Loopback;

impl RpcTransport for Loopback {
    async fn invoke(&self, _call: &Call) -> laravel::Result<Option<Value>> {
        Ok(None)
    }
}

laravel_microservice::rpc_transport! {
    name: "loopback",
    enabled: |config: &Config| config.get::<Loopback>().is_some(),
    make: |_app: Container| async { Ok(Loopback) },
}

#[test]
fn an_unset_variable_takes_the_documented_default() {
    let app = analytics().with_env("SERVICE_NAME", "analytics").create();
    let microservice = app.config().section::<Microservice>();

    assert_eq!(microservice.name, "analytics");
    assert_eq!(microservice.rpc_driver, "http");
    assert_eq!(microservice.rpc_cache_connection, AnswerStore::Redis("shared".to_owned()));
    assert_eq!(microservice.rpc_cache_prefix, "");
    assert_eq!(Duration::from(microservice.rpc_timeout), Duration::from_secs(2));
    assert_eq!(microservice.rpc_breaker_failure_count, 5);
    assert_eq!(
        Duration::from(microservice.rpc_breaker_open_time),
        Duration::from_secs(10)
    );
    assert_eq!(microservice.transport_driver, "redis");
    assert_eq!(Duration::from(microservice.consumer_wait_time), Duration::from_secs(5));
    assert_eq!(microservice.consumer_pull_size, 50);
    assert_eq!(
        Duration::from(microservice.consumer_takeover_time),
        Duration::from_secs(60)
    );
    assert!(!microservice.consumer_single_active);
    assert_eq!(
        Duration::from(microservice.consumer_handle_once_time),
        Duration::from_secs(7 * 24 * 3600)
    );
    assert_eq!(microservice.consumer_on_failure, OnHandleFailure::Block);
    assert_eq!(microservice.consumer_backoff_times, Backoff::default());
    assert_eq!(microservice.consumer_driver, "direct");
    assert_eq!(microservice.publisher_driver, "outbox");
    assert_eq!(microservice.archive_disk, "");
}

#[test]
fn the_env_chooses_the_event_stream() {
    let app = analytics()
        .with_envs([
            ("SERVICE_NAME", "analytics"),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("EVENT_STREAM_CONSUMER_DRIVER", "inbox"),
            ("EVENT_STREAM_CONSUMER_ON_FAILURE", "defer"),
            ("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", "1,5"),
            ("RPC_CACHE_CONNECTION", "memory"),
        ])
        .create();
    let microservice = app.config().section::<Microservice>();

    assert_eq!(microservice.transport_driver, "memory");
    assert_eq!(microservice.publisher_driver, "direct");
    assert_eq!(microservice.consumer_driver, "inbox");
    assert_eq!(microservice.consumer_on_failure, OnHandleFailure::Defer);
    assert_eq!(microservice.consumer_backoff_times.wait_after(1), Duration::from_secs(1));
    assert_eq!(microservice.consumer_backoff_times.wait_after(9), Duration::from_secs(5));
    assert_eq!(microservice.rpc_cache_connection, AnswerStore::Memory);
}

#[test]
fn a_service_without_a_name_does_not_start() {
    let error = analytics()
        .try_create()
        .expect_err("analytics should not start without SERVICE_NAME")
        .to_string();

    assert!(error.contains("`SERVICE_NAME` is required, but isn't set"), "{error}");
}

#[tokio::test]
async fn analytics_does_not_start_with_a_call_driver_nobody_registered() {
    let error = analytics()
        .with_envs([("SERVICE_NAME", "analytics"), ("RPC_DRIVER", "grpc")])
        .with_config(|config: &mut Config, _env: &laravel::config::Env| {
            config.set(Loopback);
        })
        .create()
        .boot()
        .await
        .expect_err("analytics has the loopback driver, not grpc")
        .to_string();

    assert!(error.contains("RPC_DRIVER is `grpc`, which isn't a registered rpc driver: loopback"), "{error}");
}

#[tokio::test]
async fn a_service_without_any_call_driver_starts_whatever_rpc_driver_says() {
    analytics()
        .with_envs([
            ("SERVICE_NAME", "notifications"),
            ("RPC_DRIVER", "grpc"),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
        ])
        .create()
        .boot()
        .await
        .expect("notifications calls nobody");
}

#[tokio::test]
async fn notifications_does_not_start_with_an_unknown_stream_driver() {
    let error = boot_error([("EVENT_STREAM_TRANSPORT_DRIVER", "kafka")]).await;

    assert!(error.contains("EVENT_STREAM_TRANSPORT_DRIVER is `kafka`"), "{error}");
}

#[tokio::test]
async fn a_forgotten_transport_library_stops_the_service_instead_of_losing_its_events() {
    let error = boot_error([]).await;

    assert!(
        error.contains("EVENT_STREAM_TRANSPORT_DRIVER is `redis`, which isn't a registered stream transport"),
        "{error}"
    );
}

#[tokio::test]
async fn notifications_does_not_start_with_an_unknown_publisher() {
    let error = boot_error([
        ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
        ("EVENT_STREAM_PUBLISHER_DRIVER", "debezium"),
    ])
    .await;

    assert!(error.contains("EVENT_STREAM_PUBLISHER_DRIVER is `debezium`"), "{error}");
}

// outbox, the default publisher, lives in its own library: forgotten, the service stops rather than lose its events
#[tokio::test]
async fn a_forgotten_publisher_library_stops_the_service_instead_of_losing_its_events() {
    let error = boot_error([
        ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
        ("EVENT_STREAM_PUBLISHER_DRIVER", "outbox"),
    ])
    .await;

    assert!(
        error.contains("EVENT_STREAM_PUBLISHER_DRIVER is `outbox`, which isn't a registered stream publisher"),
        "{error}"
    );
}

#[test]
fn notifications_does_not_start_with_an_unknown_conduct_on_failure() {
    let error = start_error([("EVENT_STREAM_CONSUMER_ON_FAILURE", "retry")]);

    assert!(
        error.contains("`EVENT_STREAM_CONSUMER_ON_FAILURE` is set to `retry`, which is invalid: `retry` isn't one of: block, skip, defer"),
        "{error}"
    );
}

#[test]
fn notifications_does_not_start_with_an_unreadable_backoff() {
    let error = start_error([("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", "2s,4s")]);

    assert!(
        error.contains("`EVENT_STREAM_CONSUMER_BACKOFF_TIMES` is set to `2s,4s`, which is invalid"),
        "{error}"
    );
}

// inbox lives in its own library: forgotten, the service stops rather than receive another way than chosen
#[tokio::test]
async fn a_forgotten_consumer_library_stops_the_service() {
    let error = boot_error([
        ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
        ("EVENT_STREAM_CONSUMER_DRIVER", "inbox"),
    ])
    .await;

    assert!(
        error.contains("EVENT_STREAM_CONSUMER_DRIVER is `inbox`, which isn't a registered stream consumer"),
        "{error}"
    );
}

#[tokio::test]
async fn a_stream_declared_with_an_unknown_driver_stops_the_service() {
    let error = notifications([("EVENT_STREAM_TRANSPORT_DRIVER", "memory")])
        .with_config(|config: &mut Config, _env: &laravel::config::Env| {
            config
                .section_mut::<Microservice>()
                .stream("shadows", Stream::driver("kafka"));
        })
        .create()
        .boot()
        .await
        .expect_err("notifications has no kafka transport")
        .to_string();

    assert!(
        error.contains("the `shadows` stream is declared with `kafka`, which isn't a registered stream transport"),
        "{error}"
    );
}

fn analytics() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
}

fn notifications<const N: usize>(envs: [(&str, &str); N]) -> ApplicationBuilder {
    analytics()
        .with_env("SERVICE_NAME", "notifications")
        .with_env("EVENT_STREAM_PUBLISHER_DRIVER", "direct")
        .with_envs(envs)
}

// a setting that can't be read stops the application while it's built, with every such setting at once
fn start_error<const N: usize>(envs: [(&str, &str); N]) -> String {
    notifications(envs)
        .with_env("EVENT_STREAM_TRANSPORT_DRIVER", "memory")
        .try_create()
        .expect_err("notifications should not start")
        .to_string()
}

async fn boot_error<const N: usize>(envs: [(&str, &str); N]) -> String {
    notifications(envs)
        .create()
        .boot()
        .await
        .expect_err("notifications should not start")
        .to_string()
}
