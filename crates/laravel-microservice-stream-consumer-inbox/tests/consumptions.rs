use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use laravel::config::{Config, Env};
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::db::{self, col, values};
use laravel::testing::prelude::*;
use laravel::time::{Dates, Timestamp, ToSpan};
use laravel_microservice::stream::{Event, send, stream_handler};
use laravel_microservice::testing::streams;
use laravel_microservice::{Microservice, MicroserviceServiceProvider};
use laravel_microservice_stream_consumer_inbox::InboxConsumerServiceProvider;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const INBOX: &str = "event_stream_consumptions";

// notifications welcomes each invited user, in a table of its own
#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.invited")]
pub struct UserInvited {
    pub user_id: i64,
}

// what the welcome does wrong, when a test asks it to
#[derive(Default)]
pub struct Trouble {
    // fails after writing its row
    failing: AtomicBool,
    // another process takes the inbox row while the welcome runs
    taken_over: AtomicBool,
}

#[stream_handler(on_failure = defer)]
pub async fn send_welcome(event: UserInvited, trouble: Inject<Trouble>) -> laravel::Result<()> {
    db::table("welcomes")
        .insert([values! { user_id: event.user_id }])
        .await?;
    if trouble.taken_over.load(Ordering::SeqCst) {
        db::table(INBOX)
            .filter(col("handler_name").like("%send_welcome"))
            .update(values! { reserved_at: laravel::now().timestamp() })
            .await?;
    }
    if trouble.failing.load(Ordering::SeqCst) {
        return Err(laravel::Error::msg("the mail server is down"));
    }

    Ok(())
}

// notifications reminds each user who hasn't come back, through a slow mail server
#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.reminded")]
pub struct UserReminded {
    pub user_id: i64,
}

#[derive(Default)]
pub struct Reminders(AtomicU32);

#[stream_handler]
pub async fn send_reminder(_event: UserReminded, reminders: Inject<Reminders>) -> laravel::Result<()> {
    tokio::time::sleep(Duration::from_millis(2500)).await;
    reminders.0.fetch_add(1, Ordering::SeqCst);

    Ok(())
}

// notifications stops writing to an erased user; it gives up when that fails
#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.erased")]
pub struct UserErased {
    pub user_id: i64,
}

#[stream_handler(on_failure = skip)]
pub async fn forget_user(_event: UserErased) -> laravel::Result<()> {
    Err(laravel::Error::msg("the mail server is down"))
}

// each test has its own SQLite file, migrated like an application's database; the inbox comes from the library
fn notifications() -> Application {
    notifications_with("60")
}

// a row its process doesn't renew for a second goes to the next process
fn notifications_taking_over_after_a_second() -> Application {
    notifications_with("1")
}

fn notifications_with(takeover_time: &str) -> Application {
    let database = format!(
        "sqlite://{}/consumptions-{}.db?mode=rwc",
        env!("CARGO_TARGET_TMPDIR"),
        Uuid::new_v4()
    );

    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", "notifications"),
            ("DATABASE_URL", database.as_str()),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("EVENT_STREAM_CONSUMER_DRIVER", "inbox"),
            ("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", takeover_time),
        ])
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
            providers.add(InboxConsumerServiceProvider);
        })
        .with_config(|config: &mut Config, _env: &Env| {
            config.section_mut::<Microservice>().discover(env!("CARGO_CRATE_NAME"));
        })
        .with_services(|app| {
            app.instance(Trouble::default());
            app.instance(Reminders::default());
        })
        .create()
}

async fn migrated(app: &Application) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    db::transaction(async |tx| {
        tx.schema()
            .create("welcomes", |table| {
                table.id();
                table.integer("user_id");
            })
            .await
    })
    .await
}

async fn consume(app: &Application) {
    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
}

async fn welcomes() -> laravel::Result<Vec<i64>> {
    db::table("welcomes").order_by("id").pluck::<i64>("user_id").await
}

async fn statuses() -> laravel::Result<Vec<String>> {
    db::table(INBOX).order_by("id").pluck::<String>("status").await
}

#[laravel::test(app = notifications)]
async fn ada_is_written_on_arrival_then_handled_once_in_the_welcome_s_transaction(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;

    UserInvited { user_id: 42 }.emit().await?;
    consume(&app).await;

    assert_eq!(welcomes().await?, [42]);
    assert_eq!(statuses().await?, ["handled"]);
    let kept: Vec<Option<String>> = db::table(INBOX).pluck("envelope").await?;
    assert_eq!(kept, [None], "the envelope goes once handled");

    Ok(())
}

#[laravel::test(app = notifications)]
async fn ada_arriving_twice_is_welcomed_once(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let ada = streams::envelope(&UserInvited { user_id: 42 })?;

    send(&[ada.clone(), ada]).await.into_result()?;
    consume(&app).await;

    assert_eq!(welcomes().await?, [42]);
    assert_eq!(statuses().await?, ["handled"]);

    Ok(())
}

#[laravel::test(app = notifications)]
async fn a_failing_welcome_keeps_nothing_of_what_it_wrote_and_is_deferred(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let trouble = laravel::resolve::<Trouble>().await?;
    trouble.failing.store(true, Ordering::SeqCst);
    let ada = streams::envelope(&UserInvited { user_id: 42 })?;

    send(std::slice::from_ref(&ada)).await.into_result()?;
    consume(&app).await;

    assert!(welcomes().await?.is_empty(), "the welcome's row is rolled back with its failure");
    assert_eq!(statuses().await?, ["failed"]);
    app.command("stream:list-failures")
        .await
        .assert_output_contains(&ada.id)
        .assert_output_contains("the mail server is down");

    trouble.failing.store(false, Ordering::SeqCst);
    app.command("stream:retry-failures all").await.assert_successful();
    consume(&app).await;

    assert_eq!(welcomes().await?, [42]);
    assert_eq!(statuses().await?, ["handled"]);

    Ok(())
}

#[laravel::test(app = notifications)]
async fn a_welcome_whose_row_was_taken_over_keeps_nothing(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    laravel::resolve::<Trouble>().await?.taken_over.store(true, Ordering::SeqCst);

    UserInvited { user_id: 42 }.emit().await?;
    consume(&app).await;

    assert!(welcomes().await?.is_empty(), "another process holds the row: this welcome is rolled back");
    assert_eq!(statuses().await?, ["pending"]);

    Ok(())
}

// a row as a process left it: received and taken, then the process died
async fn left_by_a_dead_process(user_id: i64, reserved_at: Timestamp) -> laravel::Result<()> {
    let ada = streams::envelope(&UserInvited { user_id })?;
    let now = laravel::now().timestamp();
    db::table(INBOX)
        .insert([values! {
            event_id: ada.id.as_str(),
            handler_name: "consumptions::send_welcome",
            event_name: ada.name.as_str(),
            stream_name: "default",
            envelope: serde_json::to_string(&ada)?,
            status: "pending",
            failure_count: 0,
            received_at: now,
            reserved_at: reserved_at,
        }])
        .await?;

    Ok(())
}

#[laravel::test(app = notifications)]
async fn a_row_a_dead_process_left_is_taken_over_after_the_takeover_time(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    // EVENT_STREAM_CONSUMER_TAKEOVER_TIME is 60 s: held two hours ago, the row is free; held now, it isn't
    left_by_a_dead_process(42, laravel::now().minus(2.hours()).timestamp()).await?;
    left_by_a_dead_process(7, laravel::now().timestamp()).await?;

    consume(&app).await;

    assert_eq!(welcomes().await?, [42]);
    assert_eq!(statuses().await?, ["handled", "pending"]);

    Ok(())
}

#[laravel::test(app = notifications_taking_over_after_a_second)]
async fn a_reminder_longer_than_the_takeover_time_is_sent_once(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;

    UserReminded { user_id: 42 }.emit().await?;
    // the second process looks at the row once the first one has held it longer than the takeover time
    tokio::join!(consume(&app), async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        consume(&app).await;
    });

    assert_eq!(laravel::resolve::<Reminders>().await?.0.load(Ordering::SeqCst), 1);
    assert_eq!(statuses().await?, ["handled"]);

    Ok(())
}

#[laravel::test(app = notifications)]
async fn a_handler_given_up_with_skip_is_skipped_not_failed(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;

    UserErased { user_id: 42 }.emit().await?;
    consume(&app).await;

    assert_eq!(statuses().await?, ["skipped"]);
    app.command("stream:list-failures")
        .await
        .assert_error_output_contains("No failed events.");

    Ok(())
}

#[laravel::test(app = notifications)]
async fn prune_consumptions_deletes_old_handled_rows_only(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    UserInvited { user_id: 42 }.emit().await?;
    consume(&app).await;
    left_by_a_dead_process(7, laravel::now().timestamp()).await?;

    app.command("stream:prune-consumptions --days=0")
        .await
        .assert_successful();

    assert_eq!(statuses().await?, ["pending"]);

    Ok(())
}
