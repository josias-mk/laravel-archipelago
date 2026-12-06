use std::time::Duration;

use laravel::Application;
use laravel_microservice::MicroserviceServiceProvider;
use laravel_microservice::wait::Backoff;
use laravel_microservice_stream_publisher_polling::{PollingPublisher, PollingPublisherServiceProvider, RelayDriver};

fn iam() -> laravel::foundation::ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([("SERVICE_NAME", "iam"), ("EVENT_STREAM_TRANSPORT_DRIVER", "memory")])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
            providers.add(PollingPublisherServiceProvider);
        })
}

async fn boot_error<const N: usize>(envs: [(&str, &str); N]) -> String {
    iam()
        .with_envs(envs)
        .create()
        .boot()
        .await
        .expect_err("iam should not start")
        .to_string()
}

#[test]
fn an_unset_variable_takes_the_documented_default() {
    let app = iam().create();
    let polling = app.config().section::<PollingPublisher>();

    assert_eq!(Duration::from(polling.sleep_time), Duration::from_secs(3));
    assert_eq!(polling.backoff_times, Backoff::default());
    assert_eq!(Duration::from(polling.timeout), Duration::from_secs(30));
    assert_eq!(polling.relay_driver, RelayDriver::Database);
    assert_eq!(polling.relay_redis_connection, "shared");
}

#[tokio::test]
async fn iam_starts_with_the_polling_publisher_registered() {
    iam().create().boot().await.expect("polling is registered by its library");
}

#[test]
fn iam_does_not_start_with_unreadable_waits_between_two_sends() {
    let error = start_error([("EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES", "1m")]);

    assert!(
        error.contains("`EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES` is set to `1m`, which is invalid"),
        "{error}"
    );
}

#[test]
fn iam_does_not_start_with_an_unknown_place_for_its_relays() {
    let error = start_error([("EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER", "zookeeper")]);

    assert!(
        error.contains("`zookeeper` isn't one of: database, redis"),
        "{error}"
    );
}

#[tokio::test]
async fn iam_does_not_note_its_relays_in_redis_without_the_connection() {
    let error = boot_error([
        ("EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER", "redis"),
        ("EVENT_STREAM_PUBLISHER_POLLING_RELAY_REDIS_CONNECTION", "relays"),
    ])
    .await;

    assert!(
        error.contains("EVENT_STREAM_PUBLISHER_POLLING_RELAY_REDIS_CONNECTION names `relays`"),
        "{error}"
    );
}

// a setting written wrong is a mistake to fix, whatever the publisher: the provider is registered
#[test]
fn iam_sending_directly_still_refuses_an_unreadable_polling_setting() {
    let error = start_error([
        ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
        ("EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER", "zookeeper"),
    ]);

    assert!(error.contains("`zookeeper` isn't one of: database, redis"), "{error}");
}

fn start_error<const N: usize>(envs: [(&str, &str); N]) -> String {
    iam()
        .with_envs(envs)
        .try_create()
        .expect_err("iam should not start")
        .to_string()
}
