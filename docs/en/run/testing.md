# Testing a service

By the end of this page, you test a service's handling without the other services and without Redis.

A test that needs to start `iam` to check `analytics` breaks for reasons that aren't its own. The
package lets you replace the stream and the other services.

## A received event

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

The test delivers the same signup announcement twice. The `handle_once` protection of `send_welcome`
sets the second delivery aside: a single notification is created and a single mail is queued.

## An emitted event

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

In Ada's signup test, `streams::fake()` replaces the sending of events with in-memory storage. After the
signup transaction commits, the `streams` variable lets you check that `UserRegistered` was emitted
without sending this event to Redis. A rolled-back transaction adds no event to this list.

The `assert_emitted` and `assert_emitted_where` methods check that an event is present;
`assert_emitted_times` checks the number of emissions. `assert_not_emitted`, `assert_not_emitted_where`
and `assert_nothing_emitted` check absences. `emitted::<UserRegistered>()` returns the recorded events,
rebuilt from their JSON contents.

## A call to another service

`rpc::fake()` installs a stand-in that answers in place of `iam` during the test. The test gives the
answer to `Grants`, then sends a statistics request to `analytics`. The permission check uses the list
given by the test, without contacting `iam`.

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

`shadows::announce` sends the announcement as `iam` does: the package writes it in the copy, through the
service's `Keeper`. A test can't write the copy itself, since the copy refuses any write except the
package's.

```rust
// services/analytics/src/lib.rs, expose configuration to tests
pub mod config;
```

The `calls` variable keeps the stand-in active during the test. For each expected message,
`calls.answer` records a function that produces the answer. When the tested code sends `Grants` with
`rpc::send`, the package calls this function and returns the result to the tested code:

```
analytics, in the test                          the test's function
rpc::send(Grants { user_id: 42 })   ──────►   grants(&Grants { user_id: 42 })
                                    ◄──────   Some(["analytics.signups.read"])
```

- The message is checked against its rules before leaving: `Grants { user_id: 0 }` gives 422 and the
  function isn't called.
- The interceptors see the call on the way out, as in production.
- A message without a planned function makes the test fail, with its name and contents: a forgotten
  call doesn't go unnoticed.
- `assert_sent`, `assert_not_sent`, `assert_sent_count` and `assert_nothing_sent` check what was sent;
  `sent()` returns the sent calls, with their headers.
- The `RPC_CACHE_DRIVER` setting chooses where `.remember` keeps answers: `memory` keeps them in the
  test application, `redis` uses the configured Redis. Put `("RPC_CACHE_DRIVER", "memory")` in
  `src/testing.rs`, next to `CACHE_STORE`, so that each test starts with an empty answer storage.

`answer` also accepts a fixed answer, a series of answers given in order, or a service that is down:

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

An exhausted series makes the call fail; `when_empty(answer)` gives the answer to return afterwards.
