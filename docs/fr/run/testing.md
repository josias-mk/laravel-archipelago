# Tester un service

À la fin de cette page, vous testez les traitements d'un service sans les autres services et sans
Redis.

Un test qui a besoin de lancer `iam` pour vérifier `analytics` casse pour des raisons qui ne sont pas
les siennes. Le paquet permet de remplacer le flux et les autres services.

## Un événement reçu

```rust
// services/analytics/tests/signups.rs
use app::models::{Mail, Signup};
use common::iam::events::UserRegistered;
use common::notifications::events::MailSent;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::streams;

#[laravel::test]
async fn a_registration_is_noted_once(_app: Application) -> laravel::Result<()> {
    let envelope = streams::envelope(&UserRegistered { user_id: 42 })?;

    streams::receive(&envelope).await?;
    streams::receive(&envelope).await?;

    assert_eq!(Signup::query().count().await?, 1);

    Ok(())
}

#[laravel::test]
async fn a_mail_is_noted_once(_app: Application) -> laravel::Result<()> {
    let envelope = streams::envelope(&MailSent { notification_id: 1, user_id: 42, kind: "welcome".to_owned() })?;

    streams::receive(&envelope).await?;
    streams::receive(&envelope).await?;

    assert_eq!(Mail::query().count().await?, 1);

    Ok(())
}
```

La table de `record_signup` refuse une seconde ligne pour Ada, et celle de `record_mail` une seconde
ligne pour le même mail : la seconde remise n'ajoute rien.

## Un événement émis

```rust
// services/iam/tests/registration.rs
use common::iam::events::UserRegistered;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::streams;
use serde_json::json;

#[laravel::test]
async fn registering_announces_the_user(app: Application) {
    let streams = streams::fake().await;

    app.post("/api/v1/register")
        .json(json!({ "name": "Ada", "email": "ada@example.com", "password": "correct-horse" }))
        .await
        .assert_created();

    streams.assert_emitted_where::<UserRegistered>(|event| event.user_id > 0);
}
```

Avec `fake()`, les événements restent en mémoire et rien ne part. Comme le fake de Laravel Rust,
il les note à la validation de la transaction, et jamais si elle est annulée. Il vérifie avec
`assert_emitted`, `assert_emitted_where`, `assert_emitted_times`, `assert_not_emitted`,
`assert_not_emitted_where` et `assert_nothing_emitted` ; `emitted::<UserRegistered>()` rend les
événements eux-mêmes, relus depuis leur JSON.

## Un appel à un autre service

```rust
// services/analytics/tests/authentication.rs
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
```

`shadows::announce` envoie l'annonce comme `iam` : le paquet l'écrit dans la copie, par le `Keeper` du
service. Un test ne peut pas écrire la copie lui-même, qui refuse toute écriture sauf celle du paquet.

```rust
// services/analytics/src/lib.rs, rendre la configuration visible des tests
pub mod config;
```

`rpc::fake()` remplace les autres services tant que `calls` existe : aucun appel ne part. Pour chaque
message, `answer` donne la fonction qui joue l'appelé ; ce qu'elle rend devient le résultat de
`rpc::send`, comme si `iam` avait répondu :

```
analytics, dans le test                         la fonction du test
rpc::send(Grants { user_id: 42 })   ──────►   grants(&Grants { user_id: 42 })
                                    ◄──────   Some(["analytics.signups.read"])
```

- Le message est vérifié par ses règles avant de partir : `Grants { user_id: 0 }` donne 422 et
  la fonction n'est pas appelée.
- Les intercepteurs voient l'appel au départ, comme en production.
- Un message sans fonction prévue fait échouer le test, avec son nom et son contenu : un appel
  oublié ne passe pas inaperçu.
- `assert_sent`, `assert_not_sent`, `assert_sent_count` et `assert_nothing_sent` vérifient ce qui
  a été envoyé ; `sent()` rend les appels envoyés, avec leurs en-têtes.
- Une réponse gardée avec `.remember` va où `RPC_CACHE_DRIVER` le dit. Mettez
  `("RPC_CACHE_DRIVER", "memory")` dans `src/testing.rs`, à côté de `CACHE_STORE` : chaque
  test démarre sans réponse gardée, comme son cache.

`answer` accepte aussi une réponse fixe, une suite de réponses données dans l'ordre, ou un service
en panne :

```rust
// Ada perd son rôle : iam répond sa permission, puis plus rien
calls.answer::<Grants>(
    rpc::sequence()
        .push(Some(vec!["analytics.signups.read".to_owned()]))
        .push(Some(vec![])),
);

// iam en panne : rpc::send échoue avec Unavailable, comme quand iam ne répond pas
calls.answer::<Grants>(rpc::unavailable());
```

Une suite épuisée fait échouer l'appel ; `when_empty(réponse)` donne la réponse à rendre ensuite.
