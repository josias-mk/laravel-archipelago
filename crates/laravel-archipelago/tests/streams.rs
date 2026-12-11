use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use laravel::config::{Config, Env};
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::db;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_archipelago::stream::{
    EmitNext, Envelope, Event, HandleNext, Hold, OnHandleFailure, PropagateContext, PublishNext, Published, Pulled,
    Reader, ReceiveNext, Stream, StreamInterceptor, StreamTransport, stream_handler,
};
use laravel_archipelago::testing::streams;
use laravel_archipelago::{Archipelago, ArchipelagoServiceProvider, WithInterceptors};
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

// analytics forgets an erased user; its own options: three tries, no wait, then defer
#[derive(Default)]
pub struct Erasures {
    erased: Mutex<Vec<i64>>,
    down_for: Mutex<u32>,
}

#[stream_handler(tries = 3, backoff = [0.seconds()], on_failure = defer, interceptors = [Audited])]
pub async fn forget_signup(event: UserErased, erasures: Inject<Erasures>) -> laravel::Result<()> {
    let mut down_for = erasures.down_for.lock().expect("erasures");
    if *down_for > 0 {
        *down_for -= 1;
        return Err(laravel::Error::msg("the analytics database is down"));
    }
    erasures.erased.lock().expect("erasures").push(event.user_id);

    Ok(())
}

// what the interceptors saw, in order
#[derive(Default)]
pub struct Moments(Mutex<Vec<String>>);

async fn moment(seen: String) -> laravel::Result<()> {
    laravel::resolve::<Moments>().await?.0.lock().expect("moments").push(seen);

    Ok(())
}

async fn moments() -> laravel::Result<Vec<String>> {
    Ok(laravel::resolve::<Moments>().await?.0.lock().expect("moments").clone())
}

// the service's: it notes each moment, and gives the emitted event the locale of the request
pub struct Recorded;

impl StreamInterceptor for Recorded {
    async fn emitting(&self, mut envelope: Envelope, next: EmitNext<'_>) -> laravel::Result<()> {
        moment(format!("emitting {}", envelope.name)).await?;
        envelope.headers.insert("locale".to_owned(), "fr".to_owned());

        next.run(envelope).await
    }

    async fn publishing(&self, envelopes: &[Envelope], next: PublishNext<'_>) -> Published {
        let locale = envelopes[0].headers.get("locale").cloned().unwrap_or_default();
        if let Err(error) = moment(format!("publishing with locale {locale}")).await {
            return Published::failed(error);
        }

        next.run().await
    }

    async fn receiving(&self, envelope: &Envelope, next: ReceiveNext<'_>) -> laravel::Result<()> {
        moment(format!("receiving {}", envelope.name)).await?;
        let received = next.run().await;
        moment(format!("received {}", envelope.name)).await?;

        received
    }

    async fn handling(&self, _envelope: &Envelope, handler: &str, next: HandleNext<'_>) -> laravel::Result<()> {
        let name = handler.rsplit("::").next().unwrap_or(handler).to_owned();
        moment(format!("handling {name}")).await?;

        next.run().await
    }
}

// forget_signup's own
pub struct Audited;

impl StreamInterceptor for Audited {
    async fn handling(&self, _envelope: &Envelope, _handler: &str, next: HandleNext<'_>) -> laravel::Result<()> {
        moment("audited".to_owned()).await?;

        next.run().await
    }
}

// notifications sends a welcome mail once, however many times the invitation comes
#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.invited")]
pub struct UserInvited {
    pub user_id: i64,
}

#[derive(Default)]
pub struct Mails(Mutex<Vec<i64>>);

#[stream_handler(handle_once)]
pub async fn send_welcome(event: UserInvited, mails: Inject<Mails>) -> laravel::Result<()> {
    mails.0.lock().expect("mails").push(event.user_id);

    Ok(())
}

// iam announces the copies of its users on a stream of their own
#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.copied", stream = "shadows")]
pub struct UserCopied {
    pub user_id: i64,
}

// what a welcome handler saw of the locale set during the request that registered the user
#[derive(Default)]
pub struct Locales(Mutex<Vec<Option<String>>>);

#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.welcomed")]
pub struct UserWelcomed {
    pub user_id: i64,
}

#[stream_handler]
pub async fn note_locale(_event: UserWelcomed, locales: Inject<Locales>) -> laravel::Result<()> {
    locales.0.lock().expect("locales").push(laravel::context::get::<String>("locale"));

    Ok(())
}

fn propagating(name: &str) -> Application {
    service(name)
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(PropagateContext);
            });
        })
        .create()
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
        ])
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_config(|config: &mut Config, _env: &Env| {
            config.section_mut::<Archipelago>().discover(env!("CARGO_CRATE_NAME"));
        })
        .with_services(|app| {
            app.instance(Signups::default());
            app.instance(Counted::default());
            app.instance(Erasures::default());
            app.instance(Mails::default());
            app.instance(Moments::default());
            app.instance(Locales::default());
        })
}

fn analytics_intercepted() -> Application {
    service("analytics")
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(Recorded);
            });
        })
        .create()
}

// `stream:consume` handles what is waiting, then stops
async fn consume(app: &Application) {
    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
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
    let archipelago = app.config().section::<laravel_archipelago::Archipelago>().clone();
    assert_eq!(archipelago.transport_driver, "discard");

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

    async fn pull(&self, _reader: &Reader) -> laravel::Result<Vec<Pulled>> {
        Ok(Vec::new())
    }

    async fn renew(&self, _reader: &Reader, pulled: &[Pulled]) -> laravel::Result<Vec<Hold>> {
        Ok(vec![Hold::Held; pulled.len()])
    }

    async fn acknowledge(&self, _reader: &Reader, _pulled: &Pulled) -> laravel::Result<Hold> {
        Ok(Hold::Held)
    }

    async fn release(&self, _reader: &Reader, _pulled: &Pulled) -> laravel::Result<Hold> {
        Ok(Hold::Held)
    }
}

laravel_archipelago::stream_transport! {
    name: "plain",
    enabled: |_config: &Config| true,
    make: |_app: laravel::container::Container| async { Ok(Plain) },
}

fn analytics_alone_on_plain() -> Application {
    service("analytics")
        .with_envs([
            ("EVENT_STREAM_TRANSPORT_DRIVER", "plain"),
            ("EVENT_STREAM_CONSUMER_SINGLE_ACTIVE", "true"),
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
    app.command("stream:list-failures")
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
    app.command("stream:list-failures")
        .await
        .assert_successful()
        .assert_output_contains(&ada.id)
        .assert_output_contains("record_signup")
        .assert_output_contains("the analytics database is down")
        .assert_output_missing("count_signup");

    app.command(&format!("stream:retry-failures {}", ada.id))
        .await
        .assert_successful()
        .assert_error_output_contains("sent back to stream:consume");
    // sent back, not run: the next `stream:consume` runs it
    assert_eq!(signups.all(), [7]);
    consume(&app).await;

    assert_eq!(signups.all(), [7, 42]);
    assert_eq!(*counted.0.lock().expect("counted"), 3);
    app.command("stream:list-failures")
        .await
        .assert_error_output_contains("No failed events.");

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn a_retry_that_fails_again_is_kept_with_one_more_failure(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 2);
    let ada = streams::envelope(&UserRegistered { user_id: 42 })?;
    streams::receive(&ada).await?;

    app.command("stream:retry-failures all").await.assert_successful();
    consume(&app).await;

    assert!(signups.all().is_empty());
    app.command("stream:list-failures")
        .await
        .assert_output_contains(&ada.id)
        .assert_output_contains("┆ 2 ");

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn two_retries_send_a_failure_back_once(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 1);
    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;

    app.command("stream:retry-failures all").await.assert_successful();
    app.command("stream:retry-failures all")
        .await
        .assert_successful()
        .assert_error_output_contains("No failed events found.");
    consume(&app).await;

    assert_eq!(signups.all(), [42]);

    Ok(())
}

#[laravel::test(app = analytics_deferring)]
async fn failures_are_chosen_by_event_and_handler(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 1);
    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;

    app.command("stream:retry-failures all --handler=count_signup")
        .await
        .assert_successful()
        .assert_error_output_contains("No failed events found.");
    app.command("stream:retry-failures all --event=iam.user.erased")
        .await
        .assert_error_output_contains("No failed events found.");
    consume(&app).await;
    assert!(signups.all().is_empty());

    app.command("stream:retry-failures all --event=iam.user.registered --handler=record_signup")
        .await
        .assert_successful();
    consume(&app).await;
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

    app.command(&format!("stream:forget-failure {}", ada.id))
        .await
        .assert_successful();
    app.command("stream:list-failures")
        .await
        .assert_output_missing(&ada.id)
        .assert_output_contains(&bob.id);
    app.command("stream:forget-failure 0193a1f0-0000-7000-8000-000000000000")
        .await
        .assert_exit_code(1);

    app.command("stream:flush-failures --hours=1")
        .await
        .assert_error_output_contains("No failed events found.");
    app.command("stream:flush-failures")
        .await
        .assert_error_output_contains("1 failed event deleted.");

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_handler_s_own_tries_come_before_the_service_s_rule(_app: Application) -> laravel::Result<()> {
    let erasures = laravel::resolve::<Erasures>().await?;
    // the service blocks by default; `forget_signup` tries three times, then defers
    *erasures.down_for.lock().expect("erasures") = 2;

    streams::receive(&streams::envelope(&UserErased { user_id: 42 })?).await?;

    assert_eq!(*erasures.erased.lock().expect("erasures"), [42]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_handler_s_own_rule_defers_once_its_tries_are_spent(app: Application) -> laravel::Result<()> {
    let erasures = laravel::resolve::<Erasures>().await?;
    *erasures.down_for.lock().expect("erasures") = 3;
    let erased = streams::envelope(&UserErased { user_id: 42 })?;

    streams::receive(&erased).await?;

    assert!(erasures.erased.lock().expect("erasures").is_empty());
    app.command("stream:list-failures")
        .await
        .assert_output_contains(&erased.id)
        .assert_output_contains("forget_signup");

    Ok(())
}

fn analytics_with_a_deferring_stream() -> Application {
    service("analytics")
        .with_config(|config: &mut Config, _env: &Env| {
            config.section_mut::<Archipelago>().stream(
                "default",
                Stream::driver("memory")
                    .tries(2)
                    .backoff([Duration::ZERO])
                    .on_failure(OnHandleFailure::Defer),
            );
        })
        .create()
}

#[laravel::test(app = analytics_with_a_deferring_stream)]
async fn the_stream_s_options_come_before_the_service_s_settings(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    signups.down_for(42, 1);
    signups.down_for(7, 2);
    let bob = streams::envelope(&UserRegistered { user_id: 7 })?;

    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;
    streams::receive(&bob).await?;

    // Ada succeeds at her second try; Bob fails twice, and the stream defers him instead of blocking
    assert_eq!(signups.all(), [42]);
    app.command("stream:list-failures").await.assert_output_contains(&bob.id);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_handler_marked_handle_once_runs_once_on_an_event_that_comes_back(_app: Application) -> laravel::Result<()> {
    let invited = streams::envelope(&UserInvited { user_id: 42 })?;

    streams::receive(&invited).await?;
    streams::receive(&invited).await?;
    streams::receive(&streams::envelope(&UserInvited { user_id: 7 })?).await?;

    assert_eq!(*laravel::resolve::<Mails>().await?.0.lock().expect("mails"), [42, 7]);

    Ok(())
}

#[laravel::test(app = iam)]
async fn an_event_of_an_undeclared_stream_isnt_emitted(_app: Application) -> laravel::Result<()> {
    let streams = streams::fake().await;

    let error = UserCopied { user_id: 42 }
        .emit()
        .await
        .expect_err("iam didn't declare the shadows stream");

    assert!(error.to_string().contains("the `shadows` stream isn't declared"), "{error}");
    streams.assert_nothing_emitted();

    Ok(())
}

#[laravel::test(app = analytics)]
async fn stream_consume_refuses_an_undeclared_stream(app: Application) {
    app.command("stream:consume --stream=shadows")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_failed()
        .assert_error_output_contains("the `shadows` stream isn't declared");
}

#[laravel::test(app = analytics_intercepted)]
async fn the_service_s_interceptors_run_at_the_four_moments_in_order(app: Application) -> laravel::Result<()> {
    UserRegistered { user_id: 42 }.emit().await?;
    consume(&app).await;

    let mut seen = moments().await?;
    // the handlers of one event have no order between them
    seen[3..5].sort();
    assert_eq!(
        seen,
        [
            "emitting iam.user.registered",
            "publishing with locale fr",
            "receiving iam.user.registered",
            "handling count_signup",
            "handling record_signup",
            "received iam.user.registered",
        ]
    );

    Ok(())
}

#[laravel::test(app = analytics_intercepted)]
async fn an_envelope_changed_at_its_emission_reaches_the_fake(_app: Application) -> laravel::Result<()> {
    let streams = streams::fake().await;

    UserRegistered { user_id: 42 }.emit().await?;

    assert_eq!(
        streams.envelopes()[0].headers.get("locale").map(String::as_str),
        Some("fr")
    );

    Ok(())
}

#[laravel::test(app = analytics_intercepted)]
async fn a_handler_s_own_interceptor_runs_for_it_alone_after_the_service_s(_app: Application) -> laravel::Result<()> {
    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;
    assert!(!moments().await?.iter().any(|seen| seen == "audited"));

    streams::receive(&streams::envelope(&UserErased { user_id: 42 })?).await?;

    let seen = moments().await?;
    let forget = seen.iter().position(|seen| seen == "handling forget_signup");
    let audited = seen.iter().position(|seen| seen == "audited");
    assert!(forget.is_some() && audited > forget, "{seen:?}");

    Ok(())
}

#[laravel::test(app = analytics_intercepted)]
async fn a_retried_handler_runs_its_interceptors_at_each_try(_app: Application) -> laravel::Result<()> {
    *laravel::resolve::<Erasures>().await?.down_for.lock().expect("erasures") = 2;

    streams::receive(&streams::envelope(&UserErased { user_id: 42 })?).await?;

    let audited = moments().await?.iter().filter(|seen| *seen == "audited").count();
    assert_eq!(audited, 3, "two failures, then the success");

    Ok(())
}

#[laravel::test(app = analytics)]
async fn replay_hands_the_events_again_without_moving_the_service(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    UserRegistered { user_id: 42 }.emit().await?;
    UserErased { user_id: 9 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;
    consume(&app).await;
    assert_eq!(signups.all(), [42, 7]);

    app.command("stream:replay --where=name=iam.user.registered")
        .await
        .assert_successful()
        .assert_error_output_contains("2 events replayed");
    assert_eq!(signups.all(), [42, 7, 42, 7]);
    assert_eq!(*laravel::resolve::<Erasures>().await?.erased.lock().expect("erasures"), [9], "not replayed");

    // the service's position didn't move: nothing new to consume
    consume(&app).await;
    assert_eq!(signups.all(), [42, 7, 42, 7]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn replay_skips_what_a_handle_once_handler_already_did(app: Application) -> laravel::Result<()> {
    UserInvited { user_id: 42 }.emit().await?;
    consume(&app).await;

    app.command("stream:replay").await.assert_successful();

    assert_eq!(*laravel::resolve::<Mails>().await?.0.lock().expect("mails"), [42]);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn trim_removes_only_what_was_acknowledged(app: Application) -> laravel::Result<()> {
    let signups = laravel::resolve::<Signups>().await?;
    UserRegistered { user_id: 42 }.emit().await?;
    consume(&app).await;
    signups.down_for(7, u32::MAX);
    UserRegistered { user_id: 7 }.emit().await?;
    consume(&app).await;

    app.command("stream:trim")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events trimmed");
    app.command("stream:replay")
        .await
        .assert_error_output_contains("1 events replayed");

    Ok(())
}

#[laravel::test(app = analytics)]
async fn trim_stops_at_until(app: Application) -> laravel::Result<()> {
    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;
    consume(&app).await;

    // what the schedule of run/streams.md gives: a week is kept, so nothing sent just now goes
    app.command("stream:trim --hours=168")
        .await
        .assert_successful()
        .assert_error_output_contains("0 events trimmed");
    app.command("stream:trim --hours=168 --until=1")
        .await
        .assert_failed()
        .assert_error_output_contains("can't be given together");
    app.command("stream:trim --until=1")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events trimmed");
    app.command("stream:replay")
        .await
        .assert_error_output_contains("1 events replayed");

    Ok(())
}

fn analytics_archiving() -> Application {
    service("analytics")
        .with_env("EVENT_STREAM_ARCHIVE_DISK", "local")
        .create()
}

#[laravel::test(app = analytics_archiving)]
async fn an_export_imported_again_is_received_again(app: Application) -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    let signups = laravel::resolve::<Signups>().await?;
    UserRegistered { user_id: 42 }.emit().await?;
    consume(&app).await;

    app.command("stream:export events.jsonl")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events exported");
    let archive = String::from_utf8(disk.get("events.jsonl").await?.to_vec())?;
    let line: Envelope = serde_json::from_str(archive.trim())?;
    assert_eq!(line.payload, json!({ "user_id": 42 }));

    app.command("stream:trim").await.assert_successful();
    app.command("stream:import events.jsonl")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events imported");
    consume(&app).await;

    assert_eq!(signups.all(), [42, 42]);

    Ok(())
}

#[laravel::test(app = analytics_archiving)]
async fn an_acknowledged_export_stops_at_what_was_acknowledged(app: Application) -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    let signups = laravel::resolve::<Signups>().await?;
    UserRegistered { user_id: 42 }.emit().await?;
    consume(&app).await;
    signups.down_for(7, u32::MAX);
    UserRegistered { user_id: 7 }.emit().await?;
    consume(&app).await;

    app.command("stream:export events.jsonl --acknowledged")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events exported");
    let archive = String::from_utf8(disk.get("events.jsonl").await?.to_vec())?;
    assert!(archive.contains("\"user_id\":42") && !archive.contains("\"user_id\":7"), "{archive}");

    Ok(())
}

#[laravel::test(app = analytics_archiving)]
async fn until_and_acknowledged_keep_the_older_bound(app: Application) -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    let signups = laravel::resolve::<Signups>().await?;
    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;
    consume(&app).await;
    signups.down_for(9, u32::MAX);
    UserRegistered { user_id: 9 }.emit().await?;
    consume(&app).await;

    app.command("stream:export ada.jsonl --until=1 --acknowledged")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events exported");
    app.command("stream:export confirmed.jsonl --until=3 --acknowledged")
        .await
        .assert_successful()
        .assert_error_output_contains("2 events exported");
    let archive = String::from_utf8(disk.get("confirmed.jsonl").await?.to_vec())?;
    assert!(!archive.contains("\"user_id\":9"), "{archive}");

    Ok(())
}

#[laravel::test(app = analytics_archiving)]
async fn an_export_trims_only_what_it_exported(app: Application) -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    let signups = laravel::resolve::<Signups>().await?;
    UserRegistered { user_id: 42 }.emit().await?;
    consume(&app).await;
    signups.down_for(7, u32::MAX);
    UserRegistered { user_id: 7 }.emit().await?;
    consume(&app).await;

    app.command("stream:export events.jsonl --since=1 --trim").await.assert_failed();
    app.command("stream:export events.jsonl --acknowledged --trim")
        .await
        .assert_successful()
        .assert_error_output_contains("1 events exported")
        .assert_error_output_contains("1 events trimmed");
    let archive = String::from_utf8(disk.get("events.jsonl").await?.to_vec())?;
    let line: Envelope = serde_json::from_str(archive.trim())?;
    assert_eq!(line.payload, json!({ "user_id": 42 }));
    app.command("stream:replay")
        .await
        .assert_error_output_contains("1 events replayed");

    Ok(())
}

#[tokio::test]
async fn the_locale_of_ada_s_registration_reaches_the_handler_of_the_receiving_service() -> laravel::Result<()> {
    let iam = propagating("iam");
    let envelope = iam
        .scope(async || -> laravel::Result<Envelope> {
            let streams = streams::fake().await;
            laravel::context::add("locale", "fr");
            UserWelcomed { user_id: 42 }.emit().await?;

            Ok(streams.envelopes().remove(0))
        })
        .await?;
    assert_eq!(envelope.headers.get("context.locale").map(String::as_str), Some("\"fr\""));

    let notifications = propagating("notifications");
    notifications.scope(async || streams::receive(&envelope).await).await?;
    let locales = notifications.resolve::<Locales>().await;
    assert_eq!(*locales.0.lock().expect("locales"), [Some("fr".to_owned())]);

    Ok(())
}

#[tokio::test]
async fn without_propagate_context_the_event_carries_no_context() -> laravel::Result<()> {
    let iam = service("iam").create();
    let envelope = iam
        .scope(async || -> laravel::Result<Envelope> {
            let streams = streams::fake().await;
            laravel::context::add("locale", "fr");
            UserWelcomed { user_id: 42 }.emit().await?;

            Ok(streams.envelopes().remove(0))
        })
        .await?;

    assert!(!envelope.headers.contains_key("context.locale"));
    // no trace in progress: nothing to carry
    assert!(!envelope.headers.contains_key("traceparent"), "{:?}", envelope.headers);

    Ok(())
}
