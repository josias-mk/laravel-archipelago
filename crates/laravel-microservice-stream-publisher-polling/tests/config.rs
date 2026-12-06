use std::time::Duration;

use laravel::Application;
use laravel_microservice::MicroserviceServiceProvider;
use laravel_microservice_stream_publisher_polling::{PollingPublisher, PollingPublisherServiceProvider};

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
    assert_eq!(polling.backoff_times, "2,4,8,16,32,60");
    assert_eq!(Duration::from(polling.timeout), Duration::from_secs(30));
    assert_eq!(polling.lease_driver, "database");
    assert_eq!(polling.lease_redis_connection, "shared");
}

#[tokio::test]
async fn iam_starts_with_the_polling_publisher_registered() {
    iam().create().boot().await.expect("polling is registered by its library");
}

#[tokio::test]
async fn iam_does_not_start_with_unreadable_waits_between_two_sends() {
    let error = boot_error([("EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES", "1m")]).await;

    assert!(
        error.contains("EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES is `1m`"),
        "{error}"
    );
}

#[tokio::test]
async fn iam_does_not_start_with_an_unknown_place_for_its_relays() {
    let error = boot_error([("EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER", "zookeeper")]).await;

    assert!(
        error.contains("EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER is `zookeeper`"),
        "{error}"
    );
}

#[tokio::test]
async fn iam_does_not_note_its_relays_in_redis_without_the_connection() {
    let error = boot_error([
        ("EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER", "redis"),
        ("EVENT_STREAM_PUBLISHER_POLLING_LEASE_REDIS_CONNECTION", "relays"),
    ])
    .await;

    assert!(
        error.contains("EVENT_STREAM_PUBLISHER_POLLING_LEASE_REDIS_CONNECTION names `relays`"),
        "{error}"
    );
}

// a service that sends with `direct` reads none of these settings
#[tokio::test]
async fn iam_sending_directly_ignores_the_polling_settings() {
    iam()
        .with_envs([
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER", "zookeeper"),
        ])
        .create()
        .boot()
        .await
        .expect("direct reads no polling setting");
}
