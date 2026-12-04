use std::collections::BTreeMap;
use std::sync::Mutex;

use laravel::console::Signal;
use laravel::container::Inject;
use laravel::db;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_microservice::stream::{Envelope, Event, stream_handler};
use laravel_microservice::testing::streams;
use laravel_microservice::{MicroserviceServiceProvider, RegistrarExt};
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
#[event(name = "iam.user.erased", reliable_publish)]
pub struct UserErased {
    pub user_id: i64,
}

// what analytics records, in the order it receives the registrations
#[derive(Default)]
pub struct Signups(Mutex<Vec<i64>>);

impl Signups {
    fn all(&self) -> Vec<i64> {
        self.0.lock().expect("signups").clone()
    }
}

#[stream_handler]
pub async fn record_signup(event: UserRegistered, signups: Inject<Signups>) -> laravel::Result<()> {
    signups.0.lock().expect("signups").push(event.user_id);

    Ok(())
}

fn service(name: &str) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([("SERVICE_NAME", name), ("DATABASE_URL", "sqlite::memory:")])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .with_services(|app| {
            app.stream().discover(env!("CARGO_CRATE_NAME"));
            app.instance(Signups::default());
        })
}

fn iam() -> Application {
    service("iam").create()
}

fn analytics() -> Application {
    service("analytics").create()
}

fn registered(version: u32, payload: Value, recipients: &[&str]) -> Envelope {
    Envelope {
        id: Uuid::now_v7().to_string(),
        emitter: "iam".to_owned(),
        name: "iam.user.registered".to_owned(),
        payload,
        headers: BTreeMap::new(),
        emitted_at: "2026-12-02T09:14:03.512000Z".to_owned(),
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
    assert_eq!(
        ada.emitted_at.len(),
        "2026-12-02T09:14:03.512000Z".len(),
        "{}",
        ada.emitted_at
    );
    assert!(ada.emitted_at.ends_with('Z'), "{}", ada.emitted_at);
    assert_eq!(envelopes[1].recipients, ["analytics"]);

    Ok(())
}

#[laravel::test(app = iam)]
async fn an_event_kept_before_sending_needs_the_setting(_app: Application) {
    let streams = streams::fake().await;

    let error = UserErased { user_id: 42 }
        .emit()
        .await
        .expect_err("EVENT_STREAM_RELIABLE_PUBLISH is false");

    assert!(error.to_string().contains("EVENT_STREAM_RELIABLE_PUBLISH"), "{error}");
    streams.assert_nothing_emitted();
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
