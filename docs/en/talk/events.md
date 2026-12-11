# Publishing and handling events

By the end of this page, a signup in `iam` triggers the welcome mail in `notifications`. `analytics`
computes signups per hour from its copy of the users.

```
iam: writes the user and announces UserRegistered ──► stream ──► notifications
        (a single transaction)
```

`iam` doesn't know who listens. Adding a service that reacts to a signup requires no change on its
side.

## The contract

```rust
// common/src/iam/events/mod.rs
mod user_registered;

pub use user_registered::UserRegistered;
```

```rust
// common/src/iam/events/user_registered.rs
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "iam.user.registered", version = 2, upcast = upcast)]
pub struct UserRegistered {
    pub user_id: i64,
}

// Version 1 named this field `id`.
fn upcast(from: u32, mut value: Value) -> Value {
    if from == 1
        && let Some(fields) = value.as_object_mut()
        && let Some(id) = fields.remove("id")
    {
        fields.insert("user_id".to_owned(), id);
    }

    value
}
```

`version` identifies the format of the event's contents: the expected fields and their meaning. Here,
version 1 uses `id` and version 2 uses `user_id`; both versions are encoded as JSON. The `upcast`
function converts the old contents before handling ([evolving an event](#evolving-an-event)).
`UserRegistered` only carries the user's identifier. To prepare the welcome mail, `send_welcome`
reads the name and address in the [copy of the users](/en/talk/copies). These values follow the
changes `iam` announces, instead of staying those of an old signup event.

With `outbox` sending, the default, the signup action writes the event in the database in the same
transaction as the user. The publisher starts sending after the commit; the resume command can find
an event that wasn't sent after the process stopped
([what the package guarantees](#what-the-package-guarantees)).

## iam announces

Signing up is an action, called by the controller:

```rust
// services/iam/src/actions/register_user.rs
use common::iam::events::UserRegistered;
use laravel::context;
use laravel::db;
use laravel::model::create;
use laravel_archipelago::stream::Event;

use crate::http::handlers::auth::RegisterRequest;
use crate::models::User;

pub async fn register_user(request: &RegisterRequest) -> laravel::Result<User> {
    let name = request.name.as_str();
    let email = request.email.as_str();
    let password = request.password.as_str();
    // Set by set_locale when the request arrives.
    let locale = context::get::<String>("locale").unwrap_or_else(|| "en".to_owned());
    let locale = locale.as_str();

    db::transaction(async |_tx| {
        let user = create!(User { name, email, password, locale }).await?;

        UserRegistered { user_id: user.id }.emit().await?;

        Ok(user)
    })
    .await
}
```

```rust
// services/iam/src/actions/mod.rs, alongside existing actions
pub mod register_user;
```

Ada's language is noted by the `set_locale` middleware of [`common`](/en/talk/common#what-foundation-adds)
and kept with her, in the `locale` column of the `users` table, so that her welcome mail goes out in
that language:

```rust
// services/iam/database/migrations/2026_12_01_000000_create_users_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("users", |table| {
            table.id();
            table.string("name");
            table.string("email").unique();
            // Locale recorded at registration.
            table.string("locale").default("en");
            table.timestamp("email_verified_at").nullable();
            table.string("password");
            table.remember_token();
            table.timestamps();
        })
        .await
}
```

```rust
// services/iam/src/lib.rs, alongside existing modules
pub mod actions;
```

```rust
// services/iam/src/http/handlers/auth.rs, registration; login is shown in Other Languages
use laravel::hash::Password;
use laravel::prelude::*;
use serde::Serialize;

use crate::actions::register_user::register_user;
use crate::models::User;

#[laravel::input]
#[validate(anyone)]
pub struct RegisterRequest {
    #[validate(required, max_length(255))]
    pub name: String,
    #[validate(required, email, unique(User::email))]
    pub email: String,
    #[validate(required, password)]
    pub password: Password,
}

#[derive(Serialize)]
pub struct Registered {
    pub id: i64,
}

pub async fn register(
    Valid(input): Valid<RegisterRequest>,
) -> laravel::Result<(StatusCode, Json<Registered>)> {
    let user = register_user(&input).await?;

    Ok((StatusCode::CREATED, Json(Registered { id: user.id })))
}
```

```rust
// services/iam/src/http/handlers/mod.rs, alongside existing modules
pub mod auth;
```

```rust
// services/iam/src/routes/api.rs, registration
use laravel::http::middleware::Throttle;
use laravel::prelude::*;

use crate::http::handlers::auth;

pub fn routes(route: &mut Router) {
    route
        .post("/v1/register", auth::register)
        .middleware(Throttle::per_minute(6));
}
```

The event only leaves once the transaction commits, and never if it is rolled back, as a Laravel Rust
event waits for the commit before its `#[listener]` functions. Outside a transaction, it leaves right
away: what was written before `emit` already is.

```rust
// services/notifications/src/lib.rs, alongside existing modules
pub mod handlers;
```

The function is linked to the event by the type of its argument. It can also ask for services with
`Inject<T>`, like a `#[listener]`. As with them, the functions of the service's `app` library are found
on their own; another library adds its own with
`config.section_mut::<Archipelago>().discover(env!("CARGO_CRATE_NAME"))` in the `config` function of
its provider.

## analytics computes its statistics per hour

The `analytics:compute` command recomputes yesterday's and today's signups from the creation dates of
the users copy. The database groups the signups by hour and computes the users total; the command
updates the results in `datasets`. Running the computation again replaces the measures of the previous
run, without adding them up again. The controller only reads these results.

```rust
// services/analytics/database/migrations/2026_12_02_000002_create_datasets_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("datasets", |table| {
            table.id();
            // One row per hour, containing that hour's measures.
            table.timestamp("bucket").unique();
            table.big_integer("signups_count").default(0);
            table.big_integer("users_total").default(0);
        })
        .await
}
```

```rust
// services/analytics/src/models/dataset.rs
use laravel::model::model;
use laravel::time::Timestamp;

// Registration statistics are computed from the user copy.
#[model]
pub struct Dataset {
    pub id: i64,
    pub bucket: Timestamp,
    pub signups_count: i64,
    pub users_total: i64,
}
```

```rust
// services/analytics/src/actions/compute_datasets.rs
use laravel::db::{self, Driver, sqlx::AssertSqlSafe};
use laravel::time::ToSpan;

pub async fn compute_datasets() -> laravel::Result<usize> {
    let today = laravel::now().in_tz("UTC")?.start_of_day()?;
    let since = today.checked_sub(1.days())?.timestamp();
    let until = today.checked_add(1.days())?.timestamp();
    let connection = db::default_connection()?;
    let (parameters, bucket) = match connection.driver() {
        Driver::Postgres => (
            "SELECT CAST($1 AS timestamptz) AT TIME ZONE 'UTC' AS since, \
             CAST($2 AS timestamptz) AT TIME ZONE 'UTC' AS until",
            "date_trunc('hour', created_at)",
        ),
        Driver::Sqlite => (
            "SELECT ?1 AS since, ?2 AS until",
            "strftime('%Y-%m-%dT%H:00:00.000000000+00:00', created_at)",
        ),
        driver => return Err(laravel::Error::msg(format!("the analytics example does not use {driver}"))),
    };
    let sql = format!(
        "WITH parameters AS ({parameters}),
         counts AS (
             SELECT {bucket} AS bucket, count(*) AS signups_count
             FROM iam_users CROSS JOIN parameters
             WHERE created_at >= parameters.since AND created_at < parameters.until
             GROUP BY 1
         ),
         buckets AS (
             SELECT bucket FROM counts
             UNION
             SELECT bucket FROM datasets CROSS JOIN parameters
             WHERE bucket >= parameters.since AND bucket < parameters.until
         ),
         computed AS (
             SELECT buckets.bucket, coalesce(counts.signups_count, 0) AS signups_count,
                 (SELECT count(*) FROM iam_users CROSS JOIN parameters WHERE created_at < parameters.since)
                 + sum(coalesce(counts.signups_count, 0)) OVER (ORDER BY buckets.bucket) AS users_total
             FROM buckets LEFT JOIN counts ON counts.bucket = buckets.bucket
         )
         INSERT INTO datasets (bucket, signups_count, users_total)
         SELECT bucket, signups_count, users_total FROM computed WHERE true
         ON CONFLICT (bucket) DO UPDATE SET
             signups_count = excluded.signups_count,
             users_total = excluded.users_total"
    );
    let written = connection
        .query(AssertSqlSafe(sql))
        .bind(since)
        .bind(until)
        .statement()
        .await?;

    Ok(usize::try_from(written.rows_affected())?)
}
```

```rust
// services/analytics/src/actions/mod.rs
mod compute_datasets;

pub use compute_datasets::compute_datasets;
```

```rust
// services/analytics/src/console/mod.rs
use laravel::console::{Console, command};
use laravel::schedule::{self, Schedule};

use crate::actions::compute_datasets;

/// Recompute statistics from the user copy.
#[command("analytics:compute")]
pub async fn analytics_compute(console: &mut Console) -> laravel::Result<u8> {
    let buckets = compute_datasets().await?;
    console.success(format!("{buckets} hourly buckets computed."));

    Ok(0)
}

#[schedule::tasks]
fn analytics_maintenance(schedule: &mut Schedule) {
    schedule.command("analytics:compute").hourly();
}
```

The schedule runs with `./analytics schedule:run`, every minute (see [deploying](/en/run/deploying)).
The controller only reads the results in `datasets`, for a user who has the
[permission](/en/talk/calls#analytics-checks-the-identity-and-the-permission):

```rust
// services/analytics/src/http/handlers/metrics.rs
use common::iam::shadows::UserShadow;
use laravel::prelude::*;
use serde::Serialize;

use crate::models::Dataset;
use crate::policies::signup::SignupPolicy;

#[derive(Serialize)]
pub struct Hour {
    pub hour: String,
    pub signups: i64,
    pub users_total: i64,
}

#[derive(Serialize)]
pub struct Metrics {
    pub hours: Vec<Hour>,
}

// The controller reads results prepared by analytics:compute.
pub async fn show(user: Authenticated<UserShadow>) -> laravel::Result<Json<Metrics>> {
    user.authorize(SignupPolicy::view_any, ()).await?;

    let hours = Dataset::query()
        .order_by("bucket")
        .get()
        .await?
        .into_iter()
        .map(|dataset| Hour {
            hour: dataset.bucket.to_string(),
            signups: dataset.signups_count,
            users_total: dataset.users_total,
        })
        .collect();

    Ok(Json(Metrics { hours }))
}
```

```rust
// services/analytics/src/http/handlers/mod.rs, alongside existing modules
pub mod metrics;
```

`models/mod.rs` also declares `dataset`, and `lib.rs` the `actions` and `console` modules.

## Running the consumer

Events are read by a separate process, as jobs are by `queue:work`:

```shell
# Development.
laravel stream:consume
# Production, using the service binary.
./analytics stream:consume
```

With Redis Streams, the transport uses one read group for `analytics` and another for
`notifications`. `analytics`'s consumer resumes at its group's position after a stop, without changing
`notifications`'s. Several `analytics` processes share the events of the same group. To keep the order
between these processes, the [single reader](/en/reference/stream-redis#one-reader-or-several) setting
reserves reading for one process at a time.

## What the package guarantees

**Sending starts after the transaction commits.** The publisher takes charge of the events emitted by
the signup action. The `EVENT_STREAM_PUBLISHER_DRIVER` setting chooses this component: `outbox` keeps
the event in the database before sending; `direct` prepares the send in memory. If the transaction is
rolled back, neither publisher sends the event.

**`outbox` (default)** keeps the event in the same transaction as the user: that's the principle of
the transactional outbox. `emit()` adds the row to `event_stream_publications`. After the commit, the
publisher of the process that received the signup tries to send it to the transport. The row holds the
event and that process's reservation, with an expiry date. The publisher renews this reservation while
it tries. After the process stops and the reservation expires, `stream:publish` resumes the send.

```
iam: transaction { INSERT users (Ada) ; INSERT event_stream_publications (Ada, held by iam) } → COMMIT
iam, right after the commit: Ada joins her stream's queue, in memory
  sends the queue in `id` order, up to EVENT_STREAM_PUBLISHER_OUTBOX_PUSH_SIZE (100) at a time
  sent           → removed from the outbox, in one write
  first failure  → the ones after it stay behind it; new try after the waits of
                   EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES; iam extends its hold at each try
iam dies: its hold is no longer extended, and ends within 2 × EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT
stream:publish: takes the rows whose hold has ended, stream by stream, and sends them the same way;
  with nothing to resume, pauses for EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME (3 s)
```

The publisher therefore tries sending after the commit, without waiting for the resume command.
Several `stream:publish` processes can run on several machines: a reservation names the process
allowed to resume each stream. The `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER` setting chooses where
this reservation is stored: the `event_stream_publication_relays` table with `database` by default, or
Redis with `redis`. `EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT` sets how long to wait for the transport's
answer for a batch, 30 s by default. Without an answer within that delay, the publisher keeps the
unconfirmed events for a new try.

A stream's order is kept within one process: a failed event holds back the ones that process emitted
after it. Two processes that emit into the same stream each send their own.

`outbox`, its command and its tables come from the `laravel-archipelago-stream-publisher-outbox`
library: the service adds [its provider](/en/understand/service#the-providers), and `migrate` creates
its tables.

If `stream:publish` isn't running, what a dead process left behind doesn't leave: `stream:monitor`
shows it among the pending publications. If a process stops between the send and the row's update,
the event goes out a second time with the same `id` in its envelope: a `handle_once` handler ignores
it, the others must cope with receiving it twice.

**`direct`** sends the event right after the commit, without an outbox, like laravel-streamer. It
needs no table and no `stream:publish`. But if the process stops or the transport doesn't answer
between the commit and the send, the event is lost: Laravel Rust keeps its after-commit callbacks in
memory.

Another publisher plugs in through a library: see [writing a driver](/en/extend/driver).

The outbox only keeps what hasn't left yet: nothing to clean up. The package schedules
[no command](/en/run/streams#scheduling).

**Remembering successful handling.** The stream can deliver the same event twice after a stop. The
consumer is the component that receives events and runs the handlers. `EVENT_STREAM_CONSUMER_DRIVER`
chooses `direct` receiving by default, or `inbox` with storage in the database. These consumers
remember success at different moments:

- **`direct`**, with the `#[stream_handler(handle_once)]` marker, asks the transport whether the
  handler has already succeeded for this event. Without a recorded success, the consumer runs the
  handler, then asks the transport to remember the result. `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME`
  sets how long it is kept, 7 days by default. With Redis, the success is stored under the key
  `stream:{stream}:{service}:consumptions:{event_id}:{handler}`.
- **`inbox`** writes one row per event and per handler on arrival. The consumer commits the handler's
  writes and the "handled" state in the same transaction. A new delivery finds the row already
  handled, without needing the `handle_once` marker.

```
direct consumer          send_welcome handler        Redis transport
 │── pull ────────────────────────────────────────────►│
 │◄── Ada ─────────────────────────────────────────────│
 │── was_handled(Ada, send_welcome) ──────────────────►│ no
 │── send_welcome(Ada) ──►│ mail queued
 │── record_handled(Ada, send_welcome, set duration) ─►│
 │── acknowledge(Ada) ────────────────────────────────►│

Ada comes back, delivered a second time
 │── was_handled(Ada, send_welcome) ──────────────────►│ yes: send_welcome doesn't run
```

That's the case of `notifications`'s
[`send_welcome`](/en/talk/copies#notifications-writes-to-the-new-user): its `notifications` table
accepts a second row for Ada, and a second delivery would send a second mail. With the marker, the
second delivery is set aside.

With `direct`, the success is kept right after the handler, outside its transaction: a stop between
the end of the handler and this write lets the handler run again on the next delivery. A handler
without the marker must cope with receiving the same event twice.

**A handler that fails** blocks the stream, drops the event, or sets it aside to retry it alone,
[as you choose](/en/run/streams#a-failing-handler).

**The order is the order of sending.** The events of a single transaction leave in the order they were
emitted. Between two simultaneous requests, nothing is guaranteed.

## Interceptors

An interceptor adds a check or a measure around a step. The `Timing` example measures how long
`send_welcome` runs. The four methods below match emitting, publishing, receiving and each try of a
handler. `next.run()` runs the wrapped step: the interceptor's code can act before and after this
call.

```
iam: UserRegistered                               notifications
 emit ─► [emitting] ─► publisher                    consumer ─► [receiving] ──────────────────┐
                               │ outbox                pull(UserRegistered)                       │
 stream:publish ─► [publishing] ─► transport ─► stream ─► ├─► [handling] ─► send_welcome       │
                                                         └─► acknowledge ◄──────────────────┘
```

| Method | Where | Around |
|---|---|---|
| `emitting` | the emitter, in its request | `emit()`; the envelope can change before going on |
| `publishing` | the emitter | sending a batch to the transport |
| `receiving` | the receiver | one event, from `pull` to its acknowledgement |
| `handling` | the receiver | each try of each handler |

`notifications` measures the time of each handling, to follow its average:

```rust
// services/notifications/src/interceptors.rs
use std::time::Instant;

use laravel_archipelago::stream::{Envelope, HandleNext, StreamInterceptor};

pub struct Timing;

impl StreamInterceptor for Timing {
    async fn handling(&self, envelope: &Envelope, handler: &str, next: HandleNext<'_>) -> laravel::Result<()> {
        let started = Instant::now();
        let handled = next.run().await;
        tracing::info!(
            event = envelope.name.as_str(),
            handler,
            milliseconds = started.elapsed().as_millis() as u64,
            failed = handled.is_err(),
            "event handled"
        );

        handled
    }
}
```

For the whole service, with the call interceptors:

```rust
// services/notifications/src/app.rs, with the interceptor
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};

use crate::interceptors::Timing;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(Timing);
            });
        })
}
```

To measure only `send_welcome`, the function carries the `#[stream_handler(interceptors = [Timing])]`
marker. The global interceptors wrap the interceptors declared on the function. If a try fails, the
`handling` interception runs again on the next try. Interceptors also run with
[the test fake](/en/run/testing): `emitting` and `publishing` on emit, `receiving` and `handling` with
`streams::receive`. `handle_once` isn't an interceptor: the consumer takes care of it.

## Handling in the background

The `send_welcome` function already uses Laravel Rust's mail queue:
[its complete code](/en/talk/copies#notifications-writes-to-the-new-user) queues the mail in the
transaction that creates the notification. The queuing commits with that transaction; a `queue:work`
process then sends the mail.

`send_welcome` succeeding means the mail was queued, not that the recipient received it. After
queuing, sending errors follow the rules of Laravel Rust's queue. The handler's tries and its
`handle_once` protection cover the preparation and the queuing, not the later run of the mail.

## Evolving an event

When `iam` renames an event field, the stream still holds the events published with the old name. The
version number lets the receiving code tell the two contents apart before running the handling
functions.

- **You add an optional field.** Everyone can still read the event: the version doesn't change.
- **You rename a field, remove it or change its meaning.** An already deployed service can no longer
  read it: move to the next version and write how to convert the old contents.

Here version 2 renames `id` to `user_id`:

```rust
// common/src/iam/events/user_registered.rs
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "iam.user.registered", version = 2, upcast = upcast)]
pub struct UserRegistered {
    pub user_id: i64,
}

// Version 1 named this field `id`.
fn upcast(from: u32, mut value: Value) -> Value {
    if from == 1
        && let Some(fields) = value.as_object_mut()
        && let Some(id) = fields.remove("id")
    {
        fields.insert("user_id".to_owned(), id);
    }

    value
}
```

Your handling functions receive the contents converted to their version. Deploy the services that
listen before `iam`: a service that receives a version newer than its own handles nothing, and the
event waits for its deployment.

## Choosing the recipients

By default, every service that has a function for the event handles it. The `emit_to` method lets you
give a list of recipient service names. Only these services' functions receive the event. In this
project, `UserRegistered` is handled by `notifications`; `analytics` uses the users copy announcements
for its signup statistics.

## The trace of a request

The trace of a request follows its calls and its events to the other services when Laravel Rust
traces, that is when its `opentelemetry` feature is enabled and an export address is set
([Laravel Rust tracing](https://github.com/laravel/rust-framework/blob/0.x/docs/tracing.md)). The
package has no feature to enable and nothing to write in the services:

- for a call, Laravel Rust's HTTP client sends `traceparent` as an HTTP header, and `rpc:serve` picks
  it up;
- for an event, the package puts `traceparent` in the envelope's headers when it is announced, and
  picks it up before each try of a handling function.

Ada's signup at `iam` and the sending of her welcome mail by `notifications` thus show up in a single
trace in your tracing tool. The format is W3C Trace Context, which Laravel Rust uses itself.

The format of an event on the network is in [Other languages](/en/talk/other-languages#an-event).

## Carrying the context

During Ada's signup, `iam`'s `set_locale` middleware stores her language in the Laravel context:
`context::add("locale", "fr")`. Every log line of `iam` then carries `locale=fr`. When `notifications`
handles `iam.user.registered`, its context doesn't hold that language: the handling runs in
`notifications`'s context, not in that of `iam`'s request.

The `stream::PropagateContext` interceptor, provided by the package, does what Laravel does for a
queued job: the event takes along the values of the context of the one that announces it. On
announcement, `PropagateContext` adds each value written with `context::add` to the envelope's
headers, under the key `context.<name>`. Before each try of a handling function, it stores these
values in the receiving service's context.

```
iam                                        notifications
context::add("locale", "fr")
UserRegistered { user_id: 42 }.emit()
  PropagateContext, on announcement ─────▶ PropagateContext, before send_welcome
  "headers": {                               context::add("locale", "fr")
    "context.locale": "\"fr\"" }             send_welcome: context::get("locale") is "fr"
                                             notifications's logs: locale=fr
```

Values written with `context::add_hidden` stay in the service. `PropagateContext` isn't active by
default: enable it for the whole service, in the one that announces as well as in the one that
receives.

```rust
// services/iam/src/app.rs and services/notifications/src/app.rs, interceptors
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::stream::PropagateContext;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(PropagateContext);
            });
        })
}
```

For calls, the `rpc::PropagateContext` interceptor does the same
([carrying the context of a call](/en/talk/calls#carrying-the-context)).
