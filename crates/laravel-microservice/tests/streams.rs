use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use laravel::config::{Config, Env};
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::db;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_microservice::stream::{Consumer, Envelope, Event, Published, StreamTransport, stream_handler};
use laravel_microservice::testing::streams;
use laravel_microservice::{Microservice, MicroserviceServiceProvider};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

// iam announces a registration; version 2 renamed `id` to `user_id`
#[derive(Debug, Clone, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "iam.user.registered", version = 2, upcast = upcast)]
pub struct UserRegistered {
    pub user_id: i64,
}

fn upcast(from: u32, mut value: Value) -> Value {
    if from == 1
        && let Some(fields) = value.as_object_mut()
        && let Some(id) = fields.remove("id")
    {
        fields.insert("user_id".to_owned(), id);
    }

    value
}

#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.erased")]
pub struct UserErased {
    pub user_id: i64,
}

// what analytics records, in the order it receives the registrations; its database may be down for someone
#[derive(Default)]
pub struct Signups {
    recorded: Mutex<Vec<i64>>,
    down_for: Mutex<HashMap<i64, u32>>,
}

impl Signups {
    fn all(&self) -> Vec<i64> {
        self.recorded.lock().expect("signups").clone()
    }

    fn down_for(&self, user_id: i64, times: u32) {
        self.down_for.lock().expect("signups").insert(user_id, times);
    }
}

#[stream_handler]
pub async fn record_signup(event: UserRegistered, signups: Inject<Signups>) -> laravel::Result<()> {
    if let Some(times) = signups.down_for.lock().expect("signups").get_mut(&event.user_id)
        && *times > 0
    {
        *times -= 1;
        return Err(laravel::Error::msg("the analytics database is down"));
    }
    signups.recorded.lock().expect("signups").push(event.user_id);

    Ok(())
}

// a second handler of the same event, which never fails
#[derive(Default)]
pub struct Counted(Mutex<u32>);

#[stream_handler]
pub async fn count_signup(_event: UserRegistered, counted: Inject<Counted>) -> laravel::Result<()> {
    *counted.0.lock().expect("counted") += 1;

    Ok(())
}

fn service(name: &str) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", name),
            ("DATABASE_URL", "sqlite::memory:"),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            // these tests are about receiving: the event leaves at the commit, without an outbox
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("EVENT_STREAM_FAILED_DRIVER", "memory"),
        ])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .with_config(|config: &mut Config, _env: &Env| {
            config.section_mut::<Microservice>().discover(env!("CARGO_CRATE_NAME"));
        })
        .with_services(|app| {
            app.instance(Signups::default());
            app.instance(Counted::default());
        })
}

fn iam() -> Application {
    service("iam").create()
}

fn analytics() -> Application {
    service("analytics").create()
}

fn analytics_deferring() -> Application {
    service("analytics")
        .with_env("EVENT_STREAM_CONSUMER_ON_FAILURE", "defer")
        .create()
}

fn analytics_skipping() -> Application {
    service("analytics")
        .with_env("EVENT_STREAM_CONSUMER_ON_FAILURE", "skip")
        .create()
}

fn registered(version: u32, payload: Value, recipients: &[&str]) -> Envelope {
    Envelope {
        id: Uuid::now_v7().to_string(),
        emitter: "iam".to_owned(),
        name: "iam.user.registered".to_owned(),
        payload,
        headers: BTreeMap::new(),
        emitted_at: "2026-12-02T09:14:03.512Z".parse().expect("a date"),
        recipients: recipients.iter().map(|&recipient| recipient.to_owned()).collect(),
        stream: "default".to_owned(),
        version,
    }
}

#[laravel::test(app = iam)]
async fn ada_is_announced_once_her_registration_commits(_app: Application) -> laravel::Result<()> {
    let streams = streams::fake().await;

    db::transaction(async |_tx| {
        UserRegistered { user_id: 42 }.emit().await?;
        streams.assert_nothing_emitted();

        Ok(())
    })
    .await?;

    streams.assert_emitted_where::<UserRegistered>(|event| event.user_id == 42);
    streams.assert_emitted_times::<UserRegistered>(1);

    Ok(())
}

#[laravel::test(app = iam)]
async fn a_registration_rolled_back_announces_nothing(_app: Application) {
    let streams = streams::fake().await;

    let rolled_back = db::transaction(async |_tx| -> laravel::Result<()> {
        UserRegistered { user_id: 42 }.emit().await?;

        Err(laravel::Error::msg("the email is taken"))
    })
    .await;

    assert!(rolled_back.is_err());
    streams.assert_nothing_emitted();
}

#[laravel::test(app = iam)]
async fn outside_a_transaction_the_event_leaves_at_once(_app: Application) -> laravel::Result<()> {
    let streams = streams::fake().await;

    UserRegistered { user_id: 42 }.emit().await?;

    streams.assert_emitted::<UserRegistered>();
    streams.assert_not_emitted::<UserErased>();

    Ok(())
}

#[laravel::test(app = iam)]
async fn the_envelope_follows_the_documented_format(_app: Application) -> laravel::Result<()> {
    let streams = streams::fake().await;

    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit_to(["analytics"]).await?;

    let envelopes = streams.envelopes();
    let ada = &envelopes[0];
    assert_eq!(
        (
            ada.emitter.as_str(),
            ada.name.as_str(),
            ada.version,
            ada.stream.as_str()
        ),
        ("iam", "iam.user.registered", 2, "default")
    );
    assert_eq!(ada.payload, json!({ "user_id": 42 }));
    assert!(ada.recipients.is_empty());
    assert_eq!(Uuid::parse_str(&ada.id)?.get_version_num(), 7);
    // the other languages read the date in UTC, with six digits of the second
    let json = serde_json::to_value(ada)?;
    let emitted_at = json["emitted_at"].as_str().unwrap_or_default();
    assert_eq!(emitted_at.len(), "2026-12-02T09:14:03.512000Z".len(), "{emitted_at}");
    assert!(emitted_at.ends_with('Z'), "{emitted_at}");
    assert_eq!(&serde_json::from_value::<Envelope>(json)?, ada);
    assert_eq!(envelopes[1].recipients, ["analytics"]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn analytics_records_ada_when_she_is_announced(_app: Application) -> laravel::Result<()> {
    let envelope = streams::envelope(&UserRegistered { user_id: 42 })?;

    streams::receive(&envelope).await?;

    assert_eq!(laravel::resolve::<Signups>().await?.all(), [42]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_version_1_announcement_is_read_as_version_2(_app: Application) -> laravel::Result<()> {
    streams::receive(&registered(1, json!({ "id": 42 }), &[])).await?;

    assert_eq!(laravel::resolve::<Signups>().await?.all(), [42]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_newer_version_waits_for_analytics_to_be_deployed(_app: Application) -> laravel::Result<()> {
    let error = streams::receive(&registered(3, json!({ "user_id": 42 }), &[]))
        .await
        .expect_err("analytics reads up to version 2");

    assert!(error.to_string().contains("deploy analytics first"), "{error}");
    assert!(laravel::resolve::<Signups>().await?.all().is_empty());

    Ok(())
}

#[laravel::test(app = analytics)]
async fn an_announcement_for_another_service_is_not_handled(_app: Application) -> laravel::Result<()> {
    streams::receive(&registered(2, json!({ "user_id": 42 }), &["notifications"])).await?;

    assert!(laravel::resolve::<Signups>().await?.all().is_empty());

    Ok(())
}

#[laravel::test(app = analytics)]
async fn stream_consume_hands_the_events_over_in_order(app: Application) -> laravel::Result<()> {
    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;

    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();

    assert_eq!(laravel::resolve::<Signups>().await?.all(), [42, 7]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn with_block_the_registrations_after_a_failing_one_wait(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, u32::MAX);
    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;

    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
    assert!(signups.all().is_empty(), "Bob waits behind Ada: {:?}", signups.all());

    app.command("stream:skip")
        .await
        .assert_successful()
        .assert_error_output_contains("iam.user.registered");
    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
    assert_eq!(signups.all(), [7]);

    Ok(())
}

fn iam_discarding() -> Application {
    service("iam")
        .with_env("EVENT_STREAM_TRANSPORT_DRIVER", "discard")
        .create()
}

#[laravel::test(app = iam_discarding)]
async fn discard_is_chosen_by_its_name_and_throws_the_events_away(app: Application) -> laravel::Result<()> {
    let microservice = app.config().section::<laravel_microservice::Microservice>().clone();
    assert_eq!(microservice.transport_driver, "discard");

    UserRegistered { user_id: 42 }.emit().await?;
    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
    assert!(laravel::resolve::<Signups>().await?.all().is_empty());

    Ok(())
}

// a driver that only publishes and reads: it can't keep a single reader
struct Plain;

impl StreamTransport for Plain {
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        Published {
            positions: vec![None; envelopes.len()],
            error: None,
        }
    }

    async fn consume(&self, _consumer: &Consumer) -> laravel::Result<()> {
        Ok(())
    }
}

laravel_microservice::stream_transport! {
    name: "plain",
    enabled: |_config: &Config| true,
    make: |_app: laravel::container::Container| async { Ok(Plain) },
}

fn analytics_alone_on_plain() -> Application {
    service("analytics")
        .with_envs([
            ("EVENT_STREAM_TRANSPORT_DRIVER", "plain"),
            ("EVENT_STREAM_CONSUMER_SINGLE", "true"),
        ])
        .create()
}

#[laravel::test(app = analytics_alone_on_plain)]
async fn a_driver_that_cant_keep_a_single_reader_refuses_to_read(app: Application) {
    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_failed()
        .assert_error_output_contains("can't keep a single reader");
}

#[laravel::test(app = analytics_skipping)]
async fn with_skip_a_failing_registration_is_dropped(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 1);

    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;
    streams::receive(&streams::envelope(&UserRegistered { user_id: 7 })?).await?;

    assert_eq!(signups.all(), [7]);
    app.command("stream:failed")
        .await
        .assert_successful()
        .assert_error_output_contains("No failed events.");

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn with_defer_only_the_failing_handler_is_noted_then_retried(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    let counted = laravel::resolve::<Counted>().await?;
    signups.down_for(42, 2);
    let ada = streams::envelope(&UserRegistered { user_id: 42 })?;

    streams::receive(&ada).await?;
    streams::receive(&streams::envelope(&UserRegistered { user_id: 7 })?).await?;
    // delivered a second time, Ada fails again: still one note
    streams::receive(&ada).await?;

    assert_eq!(signups.all(), [7]);
    assert_eq!(*counted.0.lock().expect("counted"), 3);
    app.command("stream:failed")
        .await
        .assert_successful()
        .assert_output_contains(&ada.id)
        .assert_output_contains("record_signup")
        .assert_output_contains("the analytics database is down")
        .assert_output_missing("count_signup");

    app.command(&format!("stream:retry {}", ada.id))
        .await
        .assert_successful();

    assert_eq!(signups.all(), [7, 42]);
    assert_eq!(*counted.0.lock().expect("counted"), 3);
    app.command("stream:failed")
        .await
        .assert_error_output_contains("No failed events.");

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn a_retry_that_fails_again_keeps_the_note(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 2);
    let ada = streams::envelope(&UserRegistered { user_id: 42 })?;
    streams::receive(&ada).await?;

    app.command("stream:retry all")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("failed again");

    assert!(signups.all().is_empty());
    app.command("stream:failed").await.assert_output_contains(&ada.id);

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn failures_are_chosen_by_event_and_handler(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 1);
    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;

    app.command("stream:retry all --handler=count_signup")
        .await
        .assert_successful()
        .assert_error_output_contains("No failed events found.");
    app.command("stream:retry all --event=iam.user.erased")
        .await
        .assert_error_output_contains("No failed events found.");
    assert!(signups.all().is_empty());

    app.command("stream:retry all --event=iam.user.registered --handler=record_signup")
        .await
        .assert_successful();
    assert_eq!(signups.all(), [42]);

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn forget_and_flush_delete_notes(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 1);
    signups.down_for(7, 1);
    let ada = streams::envelope(&UserRegistered { user_id: 42 })?;
    let bob = streams::envelope(&UserRegistered { user_id: 7 })?;
    streams::receive(&ada).await?;
    streams::receive(&bob).await?;

    app.command(&format!("stream:forget {}", ada.id))
        .await
        .assert_successful();
    app.command("stream:failed")
        .await
        .assert_output_missing(&ada.id)
        .assert_output_contains(&bob.id);
    app.command("stream:forget 0193a1f0-0000-7000-8000-000000000000")
        .await
        .assert_exit_code(1);

    app.command("stream:flush --hours=1")
        .await
        .assert_error_output_contains("No failed events found.");
    app.command("stream:flush")
        .await
        .assert_error_output_contains("1 failed event deleted.");

    Ok(())
}
