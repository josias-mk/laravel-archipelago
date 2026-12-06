use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use laravel::config::redis::ConnectionConfig;
use laravel::config::{Config, Env};
use laravel::console::Signal;
use laravel::container::Container;
use laravel::db::{self, col, values};
use laravel::foundation::ApplicationBuilder;
use laravel::redis;
use laravel::testing::prelude::*;
use laravel_microservice::stream::{Envelope, Event, Hold, Published, Pulled, Reader, StreamTransport};
use laravel_microservice::{Microservice, MicroserviceServiceProvider};
use laravel_microservice_stream_publisher_polling::{PollingPublisher, PollingPublisherServiceProvider};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "iam.user.registered")]
pub struct UserRegistered {
    pub user_id: i64,
}

// what reaches the server, in order; while `down`, every send fails, as when Redis doesn't answer;
// `refused` turns away one user's event only; while `slow`, the server takes two seconds to answer;
// while `busy`, each event takes 20 ms, long enough for two stream:publish to overlap
#[derive(Default)]
pub struct Server {
    received: Mutex<Vec<Envelope>>,
    down: AtomicBool,
    refused: Mutex<Option<i64>>,
    slow: AtomicBool,
    busy: AtomicBool,
}

impl Server {
    fn user_ids(&self) -> Vec<i64> {
        self.received
            .lock()
            .expect("server")
            .iter()
            .map(|envelope| envelope.payload["user_id"].as_i64().expect("a user id"))
            .collect()
    }
}

pub struct ServerHandle(Arc<Server>);

struct Recording(Arc<Server>);

impl Recording {
    async fn publish_one(&self, envelope: &Envelope) -> laravel::Result<Option<String>> {
        if self.0.slow.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        if self.0.busy.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        if self.0.down.load(Ordering::SeqCst) {
            return Err(laravel::Error::msg("the server doesn't answer"));
        }
        if *self.0.refused.lock().expect("server") == envelope.payload["user_id"].as_i64() {
            return Err(laravel::Error::msg("the server refuses this event"));
        }
        let mut received = self.0.received.lock().expect("server");
        received.push(envelope.clone());

        Ok(Some(format!("entry-{}", received.len())))
    }
}

impl StreamTransport for Recording {
    // one by one, stopping at the first refusal, as a server takes a stream's events in order
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        let mut published = Published::default();
        for envelope in envelopes {
            match self.publish_one(envelope).await {
                Ok(position) => published.positions.push(position),
                Err(error) => {
                    published.error = Some(error);
                    break;
                }
            }
        }

        published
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

// each application of a test records into its own server, which it keeps in its container
laravel_microservice::stream_transport! {
    name: "recording",
    enabled: |_config: &Config| true,
    make: |app: Container| async move { Ok(Recording(Arc::clone(&app.resolve::<ServerHandle>().await?.0))) },
}

// each test has its own SQLite file, migrated like an application's database; the tables come from the library
fn iam_with(publisher: &str) -> ApplicationBuilder {
    let database = format!(
        "sqlite://{}/publications-{}.db?mode=rwc",
        env!("CARGO_TARGET_TMPDIR"),
        Uuid::new_v4()
    );

    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", "iam"),
            ("DATABASE_URL", database.as_str()),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "recording"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", publisher),
            ("EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES", "0"),
        ])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
            providers.add(PollingPublisherServiceProvider);
        })
        .with_services(|app| {
            app.instance(ServerHandle(Arc::new(Server::default())));
        })
}

fn iam() -> Application {
    iam_with("polling").create()
}

fn iam_direct() -> Application {
    iam_with("direct").create()
}

// the relays note which one sends each stream in the local Redis, which stands for the shared one; each test has
// its own service name, so its keys are its own
fn iam_relaying_in_redis() -> Application {
    let service = format!("iam-{}", &Uuid::new_v4().simple().to_string()[..8]);

    iam_with("polling")
        .with_env("SERVICE_NAME", &service)
        .with_env("EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER", "redis")
        .with_config(|config: &mut Config, _env: &Env| {
            config
                .redis
                .add_connection("shared", ConnectionConfig::new("redis://127.0.0.1:6379/5"));
        })
        .create()
}

// the stream transport's key rule, from the same EVENT_STREAM_TRANSPORT_REDIS_PREFIX
fn relay_key(stream: &str) -> String {
    let config = laravel::config();
    let service = &config.section::<Microservice>().name;
    let prefix = &config.section::<PollingPublisher>().relay_redis_prefix;

    format!("{prefix}:{stream}:{service}:relay")
}

// a prefix of its own, as a service whose stream transport has EVENT_STREAM_TRANSPORT_REDIS_PREFIX=acme
fn iam_relaying_in_redis_under_its_prefix() -> Application {
    let service = format!("iam-{}", &Uuid::new_v4().simple().to_string()[..8]);

    iam_with("polling")
        .with_env("SERVICE_NAME", &service)
        .with_env("EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER", "redis")
        .with_env("EVENT_STREAM_TRANSPORT_REDIS_PREFIX", "acme")
        .with_config(|config: &mut Config, _env: &Env| {
            config
                .redis
                .add_connection("shared", ConnectionConfig::new("redis://127.0.0.1:6379/5"));
        })
        .create()
}

#[laravel::test(app = iam_relaying_in_redis_under_its_prefix)]
async fn the_relay_key_follows_the_stream_transport_s_prefix(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    let key = relay_key("default");
    assert!(key.starts_with("acme:default:"), "{key}");
    // another relay holds the stream under the prefixed key: this one must see it
    let _: Option<String> = redis::connection("shared")?
        .command("SET")
        .arg(&key)
        .arg("iam:another")
        .arg("PX")
        .arg(60_000)
        .await?;
    UserRegistered { user_id: 42 }.emit().await?;

    publish(&app).await;
    let _: u64 = redis::connection("shared")?.command("DEL").arg(&key).await?;

    assert!(
        server().await?.user_ids().is_empty(),
        "the relay took the stream despite the prefixed key"
    );

    Ok(())
}

fn iam_impatient() -> Application {
    iam_with("polling")
        .with_env("EVENT_STREAM_PUBLISHER_POLLING_TIMEOUT", "1")
        .create()
}

async fn migrated(app: &Application) {
    app.command("migrate").await.assert_successful();
}

// stream:publish runs as in production, until Ctrl+C; the pass under way finishes before it stops
async fn publish(app: &Application) {
    app.command("stream:publish")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
}

async fn server() -> laravel::Result<Arc<Server>> {
    Ok(Arc::clone(&laravel::resolve::<ServerHandle>().await?.0))
}

#[derive(db::FromRow)]
struct Row {
    event_id: String,
    published_at: Option<laravel::time::Timestamp>,
    stream_position: Option<String>,
    failure_count: i64,
    last_error: Option<String>,
}

async fn rows() -> laravel::Result<Vec<Row>> {
    db::table("event_stream_publications")
        .select([
            "event_id",
            "published_at",
            "stream_position",
            "failure_count",
            "last_error",
        ])
        .order_by("id")
        .get()
        .await
}

#[laravel::test(app = iam)]
async fn a_rolled_back_registration_writes_nothing_in_the_outbox(app: Application) -> laravel::Result<()> {
    migrated(&app).await;

    let rolled_back = db::transaction(async |_| -> laravel::Result<()> {
        UserRegistered { user_id: 42 }.emit().await?;

        Err(laravel::Error::msg("the email is taken"))
    })
    .await;

    assert!(rolled_back.is_err());
    assert!(rows().await?.is_empty());

    Ok(())
}

#[laravel::test(app = iam)]
async fn ada_is_written_at_the_commit_then_sent_by_stream_publish(app: Application) -> laravel::Result<()> {
    migrated(&app).await;

    db::transaction(async |_| UserRegistered { user_id: 42 }.emit().await).await?;
    let written = rows().await?;
    assert_eq!(written.len(), 1);
    assert!(written[0].published_at.is_none());
    assert!(
        server().await?.user_ids().is_empty(),
        "nothing leaves before stream:publish"
    );

    publish(&app).await;

    let sent = rows().await?;
    assert!(sent[0].published_at.is_some());
    assert_eq!(sent[0].stream_position.as_deref(), Some("entry-1"));
    let received = server().await?.received.lock().expect("server").clone();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].id, sent[0].event_id);

    Ok(())
}

#[laravel::test(app = iam)]
async fn while_the_server_is_down_ada_waits_then_leaves_before_bob(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    let server = server().await?;
    server.down.store(true, Ordering::SeqCst);

    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;
    publish(&app).await;

    let waiting = rows().await?;
    assert!(waiting.iter().all(|row| row.published_at.is_none()));
    // Ada failed; Bob was never tried, so he can't overtake her
    assert!(waiting[0].failure_count > 0);
    assert_eq!(waiting[1].failure_count, 0);
    app.command("stream:list-publications")
        .await
        .assert_output_contains(&waiting[0].event_id)
        .assert_output_contains("the server doesn't answer");

    server.down.store(false, Ordering::SeqCst);
    publish(&app).await;

    assert_eq!(server.user_ids(), [42, 7]);

    Ok(())
}

#[laravel::test(app = iam)]
async fn two_stream_publish_at_once_send_each_event_once(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    server().await?.busy.store(true, Ordering::SeqCst);
    for user_id in 1..=20 {
        UserRegistered { user_id }.emit().await?;
    }

    tokio::join!(publish(&app), publish(&app));

    assert_eq!(server().await?.user_ids(), (1..=20).collect::<Vec<_>>());

    Ok(())
}

#[laravel::test(app = iam)]
async fn an_event_for_analytics_only_keeps_its_recipient_through_the_outbox(app: Application) -> laravel::Result<()> {
    migrated(&app).await;

    UserRegistered { user_id: 42 }.emit_to(["analytics"]).await?;
    publish(&app).await;

    let received = server().await?.received.lock().expect("server").clone();
    assert_eq!(received[0].recipients, ["analytics"]);

    Ok(())
}

#[laravel::test(app = iam_direct)]
async fn the_direct_publisher_sends_at_the_commit_without_an_outbox(app: Application) -> laravel::Result<()> {
    migrated(&app).await;

    db::transaction(async |_| UserRegistered { user_id: 42 }.emit().await).await?;

    assert_eq!(server().await?.user_ids(), [42]);
    // migrate created neither the outbox nor the relays table
    assert!(db::table("event_stream_publications").count().await.is_err());
    assert!(db::table("event_stream_publication_relays").count().await.is_err());
    app.command("stream:publish")
        .await
        .assert_successful()
        .assert_error_output_contains("nothing to do");

    Ok(())
}

#[laravel::test(app = iam)]
async fn forget_gives_up_an_event_and_prune_removes_old_sent_ones(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    let server = server().await?;
    server.down.store(true, Ordering::SeqCst);
    UserRegistered { user_id: 42 }.emit().await?;
    let ada = rows().await?.remove(0).event_id;

    app.command(&format!("stream:forget-publication {ada}"))
        .await
        .assert_successful();
    assert!(rows().await?.is_empty());

    server.down.store(false, Ordering::SeqCst);
    UserRegistered { user_id: 7 }.emit().await?;
    UserRegistered { user_id: 8 }.emit().await?;
    publish(&app).await;
    // Bob was sent eight days ago
    let bob = rows().await?.remove(0).event_id;
    let eight_days_ago = laravel::now()
        .timestamp()
        .checked_sub(std::time::Duration::from_secs(8 * 86_400))?;
    db::table("event_stream_publications")
        .filter(col("event_id").eq(bob.as_str()))
        .update(values! { published_at: eight_days_ago })
        .await?;

    app.command("stream:prune-publications")
        .await
        .assert_successful()
        .assert_error_output_contains("1 sent publications deleted.");
    assert_eq!(rows().await?.len(), 1);

    Ok(())
}

#[laravel::test(app = iam)]
async fn bob_refused_in_the_middle_of_a_batch_keeps_carla_behind_him(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    let server = server().await?;
    *server.refused.lock().expect("server") = Some(7);
    UserRegistered { user_id: 42 }.emit().await?;
    UserRegistered { user_id: 7 }.emit().await?;
    UserRegistered { user_id: 9 }.emit().await?;

    publish(&app).await;

    assert_eq!(server.user_ids(), [42]);
    let outbox = rows().await?;
    assert!(outbox[0].published_at.is_some());
    assert!(outbox[1].published_at.is_none() && outbox[1].failure_count > 0);
    assert_eq!(outbox[1].last_error.as_deref(), Some("the server refuses this event"));
    assert!(outbox[2].published_at.is_none());
    assert_eq!(outbox[2].failure_count, 0, "Carla was never tried");

    *server.refused.lock().expect("server") = None;
    publish(&app).await;

    assert_eq!(server.user_ids(), [42, 7, 9]);

    Ok(())
}

#[laravel::test(app = iam)]
async fn a_stream_held_by_another_relay_waits_until_its_hold_lapses(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    let in_a_minute = laravel::now()
        .timestamp()
        .checked_add(std::time::Duration::from_secs(60))?;
    db::table("event_stream_publication_relays")
        .insert(values! { stream_name: "default", relay_id: "iam:another", expires_at: in_a_minute })
        .await?;
    UserRegistered { user_id: 42 }.emit().await?;

    publish(&app).await;
    assert!(
        server().await?.user_ids().is_empty(),
        "the other relay holds the stream"
    );

    // the other relay died: its hold lapses
    let a_second_ago = laravel::now()
        .timestamp()
        .checked_sub(std::time::Duration::from_secs(1))?;
    db::table("event_stream_publication_relays")
        .filter(col("stream_name").eq("default"))
        .update(values! { expires_at: a_second_ago })
        .await?;
    publish(&app).await;

    assert_eq!(server().await?.user_ids(), [42]);
    let relays: Vec<Option<String>> = db::table("event_stream_publication_relays").pluck("relay_id").await?;
    assert_eq!(relays, [None], "the stream is handed back after the batch");

    Ok(())
}

#[laravel::test(app = iam_impatient)]
async fn a_server_that_answers_too_late_fails_the_batch(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    server().await?.slow.store(true, Ordering::SeqCst);
    UserRegistered { user_id: 42 }.emit().await?;

    publish(&app).await;

    let ada = rows().await?.remove(0);
    assert!(ada.published_at.is_none());
    assert!(ada.failure_count > 0);
    assert_eq!(
        ada.last_error.as_deref(),
        Some("the stream server didn't answer within 1 s")
    );

    Ok(())
}

#[laravel::test(app = iam_relaying_in_redis)]
async fn two_relays_noting_in_redis_send_each_event_once(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    server().await?.busy.store(true, Ordering::SeqCst);
    for user_id in 1..=20 {
        UserRegistered { user_id }.emit().await?;
    }

    tokio::join!(publish(&app), publish(&app));

    assert_eq!(server().await?.user_ids(), (1..=20).collect::<Vec<_>>());
    let left: u64 = redis::connection("shared")?
        .command("EXISTS")
        .arg(relay_key("default"))
        .await?;
    assert_eq!(left, 0, "the stream is handed back after the batch");

    Ok(())
}

#[laravel::test(app = iam_relaying_in_redis)]
async fn a_stream_held_in_redis_by_another_relay_waits_until_its_hold_lapses(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    let key = relay_key("default");
    let _: Option<String> = redis::connection("shared")?
        .command("SET")
        .arg(&key)
        .arg("iam:another")
        .arg("PX")
        .arg(60_000)
        .await?;
    UserRegistered { user_id: 42 }.emit().await?;

    publish(&app).await;
    assert!(
        server().await?.user_ids().is_empty(),
        "the other relay holds the stream"
    );
    // its hold still stands: this relay did not take it
    let holder: Option<String> = redis::connection("shared")?.command("GET").arg(&key).await?;
    assert_eq!(holder.as_deref(), Some("iam:another"));

    // the other relay died: its key expires
    let _: u64 = redis::connection("shared")?.command("DEL").arg(&key).await?;
    publish(&app).await;

    assert_eq!(server().await?.user_ids(), [42]);

    Ok(())
}

// with the relays in Redis, migrate creates the outbox alone, and stream:publish needs nothing more
#[laravel::test(app = iam_relaying_in_redis)]
async fn with_relays_in_redis_stream_publish_needs_no_relays_table(app: Application) -> laravel::Result<()> {
    migrated(&app).await;
    UserRegistered { user_id: 42 }.emit().await?;

    publish(&app).await;

    assert!(db::table("event_stream_publication_relays").count().await.is_err());
    assert_eq!(server().await?.user_ids(), [42]);

    Ok(())
}

// migrate hasn't run: stream:publish stops and says so
#[laravel::test(app = iam)]
async fn stream_publish_before_migrate_asks_to_run_it(app: Application) -> laravel::Result<()> {
    app.command("stream:publish")
        .await
        .assert_failed()
        .assert_error_output_contains("run migrate");

    Ok(())
}
