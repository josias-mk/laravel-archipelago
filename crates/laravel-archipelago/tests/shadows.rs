use std::sync::Mutex;

use laravel::config::{Config, Env};
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::db;
use laravel::event::{Event as ModelEvent, listener};
use laravel::model::{Updated, create, model, update};
use laravel::prelude::*;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use laravel_archipelago::shadow::{Keeper, shadow, shadowed};
use laravel_archipelago::stream::{Envelope, send};
use laravel_archipelago::{Archipelago, ArchipelagoServiceProvider};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// the language of a user: it chooses the template of their mails
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, Enum)]
#[serde(rename_all = "lowercase")]
pub enum Locale {
    Fr,
    En,
}

// iam's users, which announce the columns of their copy
#[shadowed(UserShadow)]
#[model]
pub struct User {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub locale: Locale,
    pub email_verified_at: Option<Timestamp>,
    pub secret: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

// the copy other services keep: no secret
#[shadow(service = "iam", source = "users", migrations = "tests/database/shadows/users")]
#[model(table = "iam_users")]
pub struct UserShadow {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub locale: Locale,
    pub email_verified_at: Option<Timestamp>,
    pub updated_at: Timestamp,
}

// a keeper that only keeps users who can receive a mail
pub struct MailableUsers;

impl Keeper for MailableUsers {
    type Shadow = UserShadow;

    fn should_be_shadowed(user: &UserShadow) -> bool {
        user.email_verified_at.is_some()
    }
}

// the addresses the copy saw change
#[derive(Default)]
pub struct Changed(Mutex<Vec<String>>);

#[listener]
pub async fn address_changed(event: ModelEvent<Updated<UserShadow>>, changed: Inject<Changed>) -> laravel::Result<()> {
    if event.changes.has(UserShadow::email) {
        changed.0.lock().expect("changed").push(event.model.email.clone());
    }

    Ok(())
}

// one application stands for iam and its keeper: SERVICE_NAME iam announces and keeps its own copy
fn iam_keeping(keep: fn(&mut Archipelago)) -> Application {
    iam_keeping_reading(keep, "100")
}

fn iam_keeping_reading(keep: fn(&mut Archipelago), announce_size: &str) -> Application {
    let database = std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".to_owned());

    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", "iam"),
            ("DATABASE_URL", database.as_str()),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("SHADOW_ANNOUNCE_SIZE", announce_size),
        ])
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_config(move |config: &mut Config, _env: &Env| {
            let archipelago = config.section_mut::<Archipelago>();
            archipelago.discover(env!("CARGO_CRATE_NAME"));
            keep(archipelago);
        })
        .with_services(|app| {
            app.discover(env!("CARGO_CRATE_NAME"));
            app.instance(Changed::default());
        })
        .with_migrations(laravel::db::migrations!("tests/database/migrations"))
        .refresh_database()
        .create()
}

fn keeping_all() -> Application {
    iam_keeping(|archipelago| {
        archipelago.keep::<UserShadow>();
    })
}

// iam reads its users one at a time when it announces them all
fn keeping_all_reading_one_user_at_a_time() -> Application {
    iam_keeping_reading(
        |archipelago| {
            archipelago.keep::<UserShadow>();
        },
        "1",
    )
}

fn keeping_mailable() -> Application {
    iam_keeping(|archipelago| {
        archipelago.keep::<MailableUsers>();
    })
}

async fn migrated(app: &Application) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();

    Ok(())
}

async fn consume(app: &Application) {
    app.command("stream:consume")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
}

async fn copy() -> laravel::Result<Vec<UserShadow>> {
    UserShadow::query().order_by("id").get().await
}

async fn ada() -> laravel::Result<User> {
    create!(User {
        id: 42,
        name: "Ada",
        email: "ada@example.com",
        locale: Locale::Fr,
        email_verified_at: Some(laravel::now().timestamp()),
        secret: "never copied",
    })
    .await
}

#[laravel::test(app = keeping_all)]
async fn ada_s_copy_follows_iam_without_her_secret(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let mut user = ada().await?;
    consume(&app).await;

    let kept = copy().await?;
    assert_eq!(kept.len(), 1);
    assert_eq!((kept[0].id, kept[0].email.as_str(), kept[0].locale), (42, "ada@example.com", Locale::Fr));
    assert_eq!(kept[0].updated_at, user.updated_at, "the copy keeps the source's date");

    update!(user { email: "ada@new.example.com" }).await?;
    consume(&app).await;

    assert_eq!(copy().await?[0].email, "ada@new.example.com");
    assert_eq!(*laravel::resolve::<Changed>().await?.0.lock().expect("changed"), ["ada@new.example.com"]);

    Ok(())
}

#[laravel::test(app = keeping_all)]
async fn an_older_announcement_doesn_t_bring_back_an_old_address(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let mut user = ada().await?;
    consume(&app).await;
    let old = announcement(&user, false)?;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    update!(user { email: "ada@new.example.com" }).await?;
    consume(&app).await;

    // a late copy of the first announcement, as shadows:announce may send
    send(&[old]).await.into_result()?;
    consume(&app).await;

    assert_eq!(copy().await?[0].email, "ada@new.example.com");

    Ok(())
}

#[laravel::test(app = keeping_all)]
async fn a_deleted_user_leaves_the_copy_and_an_older_announcement_doesn_t_bring_her_back(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let user = ada().await?;
    consume(&app).await;
    let old = announcement(&user, false)?;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    user.delete().await?;
    consume(&app).await;
    assert!(copy().await?.is_empty());

    send(&[old]).await.into_result()?;
    consume(&app).await;
    assert!(copy().await?.is_empty(), "Ada came back from an announcement older than her removal");

    Ok(())
}

#[laravel::test(app = keeping_mailable)]
async fn a_keeper_of_the_service_keeps_only_what_it_wants(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let mut user = create!(User {
        id: 7,
        name: "Bob",
        email: "bob@example.com",
        locale: Locale::En,
        email_verified_at: None,
        secret: "never copied",
    })
    .await?;
    consume(&app).await;
    assert!(copy().await?.is_empty(), "an unverified address isn't kept");

    update!(user { email_verified_at: Some(laravel::now().timestamp()) }).await?;
    consume(&app).await;

    assert_eq!(copy().await?.len(), 1);

    Ok(())
}

#[laravel::test(app = keeping_all)]
async fn the_service_can_t_write_its_copy(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;

    let refused = create!(UserShadow {
        id: 1,
        name: "Eve",
        email: "eve@example.com",
        locale: Locale::En,
        email_verified_at: None,
        updated_at: laravel::now().timestamp(),
    })
    .await
    .expect_err("only the package writes the copy");

    assert!(refused.to_string().contains("only laravel-archipelago writes it"), "{refused}");

    Ok(())
}

#[laravel::test(app = keeping_all)]
async fn shadows_announce_fills_an_emptied_copy_again(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    ada().await?;
    consume(&app).await;
    // a bulk delete bypasses the copy's hooks, as a broken copy would be
    db::table("iam_users").delete().await?;

    app.command("shadows:announce users").await.assert_successful();
    consume(&app).await;

    assert_eq!(copy().await?.len(), 1);

    Ok(())
}

#[laravel::test(app = keeping_all_reading_one_user_at_a_time)]
async fn shadows_announce_reads_the_users_by_pages_and_announces_them_all(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    for (id, name) in [(42, "Ada"), (7, "Bob"), (9, "Carla")] {
        create!(User {
            id: id,
            name: name,
            email: format!("{}@example.com", name.to_lowercase()),
            locale: Locale::Fr,
            email_verified_at: Some(laravel::now().timestamp()),
            secret: "never copied",
        })
        .await?;
    }
    copied_three(&app).await?;
    db::table("iam_users").delete().await?;

    app.command("shadows:announce users")
        .await
        .assert_successful()
        .assert_error_output_contains("3 rows of `users` announced.");

    copied_three(&app).await
}

// each stopped stream:consume handles at least one event: as many as it takes for Ada, Bob and Carla
async fn copied_three(app: &Application) -> laravel::Result<()> {
    for _ in 0..10 {
        if copy().await?.len() == 3 {
            return Ok(());
        }
        consume(app).await;
    }
    assert_eq!(copy().await?.len(), 3);

    Ok(())
}

#[laravel::test(app = keeping_all)]
async fn shadows_want_asks_the_owner_to_send_its_rows_again(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    ada().await?;
    consume(&app).await;
    db::table("iam_users").delete().await?;

    app.command("shadows:want --sources=users")
        .await
        .assert_successful()
        .assert_error_output_contains("iam is asked for users");
    // the owner reads the request and announces its rows, then the keeper writes them
    consume(&app).await;
    consume(&app).await;

    assert_eq!(copy().await?.len(), 1);

    Ok(())
}

// what #[shadowed] announced for this row, as an envelope sent again later
fn announcement(user: &User, deleted: bool) -> laravel::Result<Envelope> {
    let announced = laravel_archipelago::shadow::__announced::<UserShadow, User>(user, deleted)?;

    Ok(Envelope {
        id: Uuid::now_v7().to_string(),
        emitter: "iam".to_owned(),
        name: "archipelago.shadow.changed".to_owned(),
        payload: serde_json::to_value(announced)?,
        headers: Default::default(),
        emitted_at: laravel::now().timestamp(),
        recipients: Vec::new(),
        stream: "default".to_owned(),
        version: 1,
    })
}

#[laravel::test(app = keeping_mailable)]
async fn a_test_announcement_goes_through_the_keeper(app: Application) -> laravel::Result<()> {
    migrated(&app).await?;
    let now = laravel::now().timestamp();
    let unverified: UserShadow = serde_json::from_value(serde_json::json!({
        "id": 1, "name": "Bob", "email": "bob@example.com", "locale": "en", "email_verified_at": null, "updated_at": now,
    }))?;
    let verified: UserShadow = serde_json::from_value(serde_json::json!({
        "id": 2, "name": "Ada", "email": "ada@example.com", "locale": "fr", "email_verified_at": now, "updated_at": now,
    }))?;

    laravel_archipelago::testing::shadows::announce(unverified).await?;
    laravel_archipelago::testing::shadows::announce(verified).await?;

    let kept = copy().await?;
    assert_eq!(kept.iter().map(|user| user.id).collect::<Vec<_>>(), [2], "only the mailable user is kept");

    Ok(())
}
