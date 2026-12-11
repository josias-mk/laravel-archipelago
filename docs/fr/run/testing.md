# Tester un service

À la fin de cette page, vous testez les traitements d'un service sans les autres services et sans
Redis.

Un test qui a besoin de lancer `iam` pour vérifier `analytics` casse pour des raisons qui ne sont pas
les siennes. Le paquet permet de remplacer le flux et les autres services.

## Un événement reçu

```rust
// services/notifications/tests/welcome.rs
use app::mail::Welcome;
use app::models::Notification;
use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::mail;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::{shadows, streams};
use serde_json::json;

#[laravel::test]
async fn a_registration_is_welcomed_once(_app: Application) -> laravel::Result<()> {
    // iam announces Ada's copy before UserRegistered arrives.
    let ada: UserShadow = serde_json::from_value(json!({
        "id": 42,
        "name": "Ada",
        "email": "ada@example.com",
        "locale": "fr",
        "created_at": laravel::now().timestamp(),
        "updated_at": laravel::now().timestamp(),
    }))?;
    shadows::announce(ada).await?;
    let mails = mail::fake();
    let streams = streams::fake().await;
    let envelope = streams::envelope(&UserRegistered { user_id: 42 })?;

    streams::receive(&envelope).await?;
    streams::receive(&envelope).await?;

    assert_eq!(Notification::query().count().await?, 1);
    mails.assert_queued_times::<Welcome>(1);
    streams.assert_emitted_times::<MailSent>(1);
    streams.assert_emitted_where::<MailSent>(|event| event.user_id == 42 && event.kind == "welcome");

    Ok(())
}
```

Le test livre deux fois la même annonce d'inscription. La protection `handle_once` de `send_welcome`
écarte la seconde livraison : une seule notification est créée et un seul mail est mis en file.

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

Dans le test d'inscription d'Ada, `streams::fake()` remplace l'envoi des événements par un stockage en
mémoire. Après validation de la transaction d'inscription, la variable `streams` permet de vérifier
que `UserRegistered` a été émis sans envoyer cet événement à Redis. Une transaction annulée n'ajoute
aucun événement à cette liste.

Les méthodes `assert_emitted` et `assert_emitted_where` vérifient la présence d'un événement ;
`assert_emitted_times` vérifie le nombre d'émissions. `assert_not_emitted`, `assert_not_emitted_where`
et `assert_nothing_emitted` vérifient les absences. `emitted::<UserRegistered>()` rend les événements
enregistrés, reconstruits depuis leur contenu JSON.

## Un appel à un autre service

`rpc::fake()` installe une doublure qui répond à la place d'`iam` pendant le test. Le test fournit la
réponse à `Grants`, puis envoie une demande de statistiques à `analytics`. Le contrôle de permission
utilise la liste fournie par le test, sans contacter `iam`.

```rust
// services/analytics/tests/authentication.rs
use common::foundation::auth;
use common::foundation::config::Gateway;
use common::iam::rpc::Grants;
use common::iam::shadows::UserShadow;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::{rpc, shadows};
use serde_json::{Value, json};

fn identity(app: &Application, id: i64) -> laravel::Result<String> {
    let expires_at = laravel::now().timestamp().as_second() + 60;
    let secret = &app.config().section::<Gateway>().secret;

    auth::sign(id, expires_at, secret)
}

// iam: Ada (42) is an analyst; Bob (7) has no role.
fn grants(message: &Grants) -> Option<Vec<String>> {
    Some(match message.user_id {
        42 => vec!["analytics.signups.read".to_owned()],
        _ => vec![],
    })
}

// iam announces Ada and Bob; the package updates their local copies.
async fn announced_users() -> laravel::Result<()> {
    for (id, name, email, locale) in [(42, "Ada", "ada@example.com", "fr"), (7, "Bob", "bob@example.com", "en")] {
        let user: UserShadow = serde_json::from_value(json!({
            "id": id, "name": name, "email": email, "locale": locale, "updated_at": laravel::now().timestamp(),
            "created_at": laravel::now().timestamp(),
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
    app.freeze_time();
    announced_users().await?;
    let calls = rpc::fake().await;
    calls.answer::<Grants>(grants);

    // No results exist before analytics:compute runs.
    let before: Value = app
        .get("/api/v1/metrics")
        .header("x-identity", identity(&app, 42)?)
        .await
        .assert_ok()
        .json();
    assert_eq!(before["hours"].as_array().map(Vec::len), Some(0));

    // Recomputing the same day produces the same results.
    app.command("analytics:compute").await.assert_successful();
    app.command("analytics:compute").await.assert_successful();

    let body: Value = app
        .get("/api/v1/metrics")
        .header("x-identity", identity(&app, 42)?)
        .await
        .assert_ok()
        .json();

    // Both users were created in the same frozen hour.
    let hours = body["hours"].as_array().expect("hours");
    assert_eq!(hours.len(), 1);
    assert_eq!(
        (hours[0]["signups"].as_i64(), hours[0]["users_total"].as_i64()),
        (Some(2), Some(2))
    );

    Ok(())
}
```

`shadows::announce` envoie l'annonce comme `iam` : le paquet l'écrit dans la copie, par le `Keeper` du
service. Un test ne peut pas écrire la copie lui-même, qui refuse toute écriture sauf celle du paquet.

```rust
// services/analytics/src/lib.rs, expose configuration to tests
pub mod config;
```

La variable `calls` garde la doublure active pendant le test. Pour chaque message attendu,
`calls.answer` enregistre une fonction qui produit la réponse. Quand le code testé envoie `Grants`
avec `rpc::send`, le paquet appelle cette fonction et renvoie le résultat au code testé :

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
- Le réglage `RPC_CACHE_DRIVER` choisit le stockage des réponses conservées par `.remember` :
  `memory` conserve les réponses dans l'application de test, `redis` utilise le Redis configuré.
  Mettez `("RPC_CACHE_DRIVER", "memory")` dans `src/testing.rs`, à côté de `CACHE_STORE`, pour
  que chaque test démarre avec un stockage de réponses vide.

`answer` accepte aussi une réponse fixe, une suite de réponses données dans l'ordre, ou un service
en panne :

```rust
// Ada loses her role: iam returns the permission once, then an empty list.
calls.answer::<Grants>(
    rpc::sequence()
        .push(Some(vec!["analytics.signups.read".to_owned()]))
        .push(Some(vec![])),
);

// An unavailable iam makes rpc::send fail with Unavailable.
calls.answer::<Grants>(rpc::unavailable());
```

Une suite épuisée fait échouer l'appel ; `when_empty(réponse)` donne la réponse à rendre ensuite.
