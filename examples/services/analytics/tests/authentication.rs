use common::foundation::auth;
use common::foundation::config::Gateway;
use common::iam::events::UserRegistered;
use common::iam::rpc::Grants;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::{rpc, shadows, streams};
use serde_json::{Value, json};

fn identity(app: &Application, id: i64) -> laravel::Result<String> {
    let expires_at = laravel::now().timestamp().as_second() + 60;
    let secret = &app.config().section::<Gateway>().secret;

    auth::sign(id, expires_at, secret)
}

// iam : Ada (42) est analyste, Bob (7) n'a aucun rôle
fn grants(message: &Grants) -> Option<Vec<String>> {
    Some(match message.user_id {
        42 => vec!["analytics.signups.read".to_owned()],
        _ => vec![],
    })
}

// iam annonce Ada et Bob : le paquet les écrit dans la copie, comme en production
async fn announced_users() -> laravel::Result<()> {
    for (id, name, email, locale) in [(42, "Ada", "ada@example.com", "fr"), (7, "Bob", "bob@example.com", "en")] {
        let user: UserShadow = serde_json::from_value(json!({
            "id": id, "name": name, "email": email, "locale": locale, "updated_at": laravel::now().timestamp(),
        }))?;
        shadows::announce(user).await?;
    }

    Ok(())
}

#[laravel::test]
async fn only_a_user_with_the_permission_reads_the_metrics(app: Application) -> laravel::Result<()> {
    announced_users().await?;
    let calls = rpc::fake().await;
    calls.answer::<Grants>(grants);

    app.get("/api/v1/metrics")
        .header("x-identity", identity(&app, 42)?)
        .await
        .assert_ok();

    app.get("/api/v1/metrics")
        .header("x-identity", identity(&app, 7)?)
        .await
        .assert_status(403);

    Ok(())
}

#[laravel::test]
async fn without_identity_iam_is_not_asked(app: Application) {
    let calls = rpc::fake().await;

    app.get("/api/v1/metrics").await.assert_status(401);

    calls.assert_nothing_sent();
}

#[laravel::test]
async fn the_metrics_read_what_compute_wrote(app: Application) -> laravel::Result<()> {
    announced_users().await?;
    let calls = rpc::fake().await;
    calls.answer::<Grants>(grants);
    streams::receive(&streams::envelope(&UserRegistered { user_id: 42 })?).await?;
    streams::receive(&streams::envelope(&UserRegistered { user_id: 7 })?).await?;
    streams::receive(&streams::envelope(&MailSent { notification_id: 1, user_id: 42, kind: "welcome".to_owned() })?).await?;

    // sans analytics:compute, rien n'est lu
    let before: Value = app
        .get("/api/v1/metrics")
        .header("x-identity", identity(&app, 42)?)
        .await
        .assert_ok()
        .json();
    assert_eq!(before["hours"].as_array().map(Vec::len), Some(0));

    // un jour calculé deux fois finit pareil
    app.command("analytics:compute").await.assert_successful();
    app.command("analytics:compute").await.assert_successful();

    let body: Value = app
        .get("/api/v1/metrics")
        .header("x-identity", identity(&app, 42)?)
        .await
        .assert_ok()
        .json();

    // les trois lignes viennent d'être écrites : elles tombent dans la même heure
    let hours = body["hours"].as_array().expect("hours");
    assert_eq!(hours.len(), 1);
    assert_eq!(
        (hours[0]["signups"].as_i64(), hours[0]["mails"].as_i64(), hours[0]["users_total"].as_i64()),
        (Some(2), Some(1), Some(2))
    );

    Ok(())
}
