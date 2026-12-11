# Keeping a copy of another service's data

By the end of this page, `send_welcome`, in `notifications`, prepares the welcome mail with an
address read from the local database.

The `send_welcome` function needs Ada's name, address and language to prepare her mail. A local read
lets it prepare this mail even when `iam` is stopped. `notifications` therefore keeps a copy of the
users' shared fields in its own database.

```
iam: a user is saved or deleted
  └─ the named columns leave in an event
       └─ stream
            └─ notifications's consumer ──► its iam_users table
```

## iam names the shared fields {#iam-names-what-leaves}

Nothing is copied without being named: `iam` announces the copy's columns, and only them. The password
and the tokens stay at `iam`.

```rust
// services/iam/src/models/user.rs
use common::iam::shadows::UserShadow;
use laravel::auth::{Authenticatable, RememberToken};
use laravel::hash::PasswordHash;
use laravel::model::model;
use laravel::time::Timestamp;
use laravel_archipelago::shadow::shadowed;

#[shadowed(UserShadow)]
#[model]
#[derive(Authenticatable)]
pub struct User {
    pub id: i64,
    pub name: String,
    pub email: String,
    // Locale recorded at registration.
    pub locale: String,
    pub email_verified_at: Option<Timestamp>,
    #[serde(skip)]
    pub password: PasswordHash,
    #[serde(skip)]
    pub remember_token: Option<RememberToken>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

When the signup action creates Ada, the package emits the announcement of the shared fields in the same
transaction. Changes to and deletion of the `User` model also trigger the announcements the copy needs.
The `#[shadowed]` marker links these operations to Laravel Rust's `Created`, `Updated` and
`Deleted<User>` model events, with `#[listener(at_dispatch)]` to act inside the writing transaction. A
column declared in the copy but missing from `User` stops `iam` from starting.

## The shape of the copy

`iam` describes it once, with its table, for every service that will want to keep it:

```rust
// common/src/iam/shadows/mod.rs
mod user_shadow;

pub use user_shadow::UserShadow;
```

```rust
// common/src/iam/shadows/user_shadow.rs
use laravel::auth::Authenticatable;
use laravel::hash::PasswordHash;
use laravel::model::model;
use laravel::time::Timestamp;
use laravel_archipelago::shadow::shadow;

#[shadow(service = "iam", source = "users", migrations = "src/iam/database/shadows/users")]
#[model(table = "iam_users")]
pub struct UserShadow {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub locale: String,
    pub email_verified_at: Option<Timestamp>,
    pub created_at: Timestamp,
    // Source timestamp: ignore announcements older than the stored row.
    pub updated_at: Timestamp,
}

// The request user authenticates through iam; this copy has no password or token.
impl Authenticatable for UserShadow {
    type Id = i64;

    fn auth_id(&self) -> i64 {
        self.id
    }

    fn auth_password(&self) -> Option<&PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}
```

The copy also serves as the user of a request: `analytics`, which keeps it like `notifications`, finds
there the person named by `X-Identity`
([calls](/en/talk/calls#analytics-checks-the-identity-and-the-permission)). Laravel Rust accepts a user
without a password, when they identified themselves elsewhere.

`analytics` also uses the creation date kept in this copy to compute signups per hour. This date comes
from `iam`, not from the moment the copy is received.

```rust
// common/src/iam/database/shadows/users/2026_12_02_000000_create_iam_users_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("iam_users", |table| {
            table.big_integer("id").primary();
            table.string("name");
            table.string("email");
            table.string("locale");
            table.timestamp("email_verified_at").nullable();
            table.timestamp("created_at");
            table.timestamp("updated_at");
        })
        .await
}
```

## notifications keeps the copy {#notifications-keeps-it}

One line in its [configuration file](/en/reference/configuration#the-configuration-file) is enough.
`laravel migrate` then creates the table, and `stream:consume` keeps it up to date.

```rust
// services/notifications/src/config/archipelago.rs
use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;

pub fn archipelago(config: &mut Config, _env: &Env) {
    // notifications keeps a copy of iam's users.
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
```

## notifications writes to the new user

The copy reads like any model.

```rust
// services/notifications/database/migrations/2026_12_02_000000_create_notifications_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("notifications", |table| {
            table.id();
            table.big_integer("user_id").index();
            table.string("kind");
            table.timestamps();
        })
        .await
}
```

```rust
// services/notifications/src/models/notification.rs
use laravel::model::model;
use laravel::time::Timestamp;

#[model]
pub struct Notification {
    pub id: i64,
    pub user_id: i64,
    pub kind: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

```rust
// services/notifications/src/models/mod.rs, alongside existing models
mod notification;

pub use notification::Notification;
```

```rust
// services/notifications/src/mail/mod.rs
mod welcome;

pub use welcome::Welcome;
```

```rust
// services/notifications/src/mail/welcome.rs
use laravel::mail::{Mailable, Message};
use laravel::view::{data, view};

pub struct Welcome {
    pub name: String,
    pub locale: String,
}

impl Mailable for Welcome {
    fn build(&self) -> laravel::Result<Message> {
        let (subject, template) = match self.locale.as_str() {
            "fr" => ("Bienvenue", "mail.welcome-fr"),
            _ => ("Welcome", "mail.welcome-en"),
        };

        Ok(Message::new()
            .subject(subject)
            .view(view(template, data! { name => self.name })))
    }
}
```

```html
<!-- services/notifications/resources/views/mail/welcome-fr.html -->
<p>Bienvenue, {{ name }}.</p>
```

```html
<!-- services/notifications/resources/views/mail/welcome-en.html -->
<p>Welcome, {{ name }}.</p>
```

The mail goes out in the language Ada had when she signed up: `iam` noted it and sends it with the
copy, like her name and address.

`notifications` in turn announces that the mail was handed to the queue. The event is a contract: it
goes in its folder of [`common`](/en/talk/common#the-library), `common/src/notifications`.

```rust
// common/src/notifications/events/mod.rs
mod mail_sent;

pub use mail_sent::MailSent;
```

```rust
// common/src/notifications/events/mail_sent.rs
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "notifications.mail.sent")]
pub struct MailSent {
    pub notification_id: i64,
    pub user_id: i64,
    pub kind: String,
}
```

```rust
// services/notifications/src/handlers/send_welcome.rs
use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel::{db, mail};
use laravel_archipelago::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// The table allows another row for Ada; handle_once filters repeated deliveries.
#[stream_handler(handle_once)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.user_id).await?;

    // The row, queued mail and event commit together.
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // The queued mail is released only after the transaction commits.
        mail::to(&user.email)
            .queue(Welcome { name: user.name.clone(), locale: user.locale.clone() })
            .await?;

        MailSent {
            notification_id: notification.id,
            user_id: user.id,
            kind: notification.kind,
        }
        .emit()
        .await?;

        Ok(())
    })
    .await
}
```

```rust
// services/notifications/src/handlers/mod.rs
mod send_welcome;
```

```rust
// services/notifications/src/lib.rs, alongside existing modules
pub mod handlers;
pub mod mail;
```

The signup action creates the `User` model before emitting `UserRegistered`. The package therefore
announces Ada's copy before the signup event, in the same transaction and on the same stream. With a
single reader, the consumer handles the copy announcement before calling `send_welcome`. To keep this
order with several `notifications` processes, enable `EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true`: the
transport then reserves reading for one process at a time
([Redis reading](/en/reference/stream-redis#one-reader-or-several)).

## What the copy refuses

- Saving or deleting a `UserShadow` returns an error: only the package writes the copy.
- Bulk writes (`update!` or `delete` on a query) escape this refusal, because Laravel Rust then runs no
  model protection. Don't do them on a copy.

## Deletions and delays

Each row has a version, which the package compares: an announcement older than the kept row is
ignored. By default, the version is `updated_at`, the source's date that the copy keeps; a copy
without `updated_at` has no version. In that case, the synchronisation handling applies the values of
each received announcement without comparing dates.

A user deleted at `iam` is removed from the copy. As Laravel Rust has no soft deletion, the package
keeps the date of the removal in a table of its own, `shadow_removals`, created by `migrate` in a
service that keeps a copy: an announcement older than the removal doesn't make the row reappear. For a
deletion, the version is the more recent of the two dates, `updated_at` and the date of the removal.

## Keeping only a part

By default, `keep::<UserShadow>()` keeps every announced user. A `Keeper` defines the synchronisation
rules of a copy: the accepted rows, their version, and the values computed before writing. To keep only
the users whose address is verified, an application reuses the fields, the table and the migration of
`UserShadow` with the following rule. It's a variant: `notifications`, in the example, keeps every
user.

```rust
// services/notifications/src/shadows/mailable_users.rs
use common::iam::shadows::UserShadow;
use laravel_archipelago::shadow::Keeper;

// iam's user copy filtered to users eligible for email.
pub struct MailableUsers;

impl Keeper for MailableUsers {
    type Shadow = UserShadow;

    fn should_be_shadowed(user: &UserShadow) -> bool {
        user.email_verified_at.is_some()
    }
}
```

```rust
// services/notifications/src/config/archipelago.rs, using this Keeper instead of UserShadow
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;

use crate::shadows::mailable_users::MailableUsers;

pub fn archipelago(config: &mut Config, _env: &Env) {
    config.section_mut::<Archipelago>().keep::<MailableUsers>();
}
```

| `Keeper` method | Role | Default |
|---|---|---|
| `version(row) -> Option<i64>` | the row's version | `updated_at` in milliseconds, if the copy has it |
| `should_be_shadowed(row) -> bool` | keep the row or not; a refused row is never written, and leaves the copy if it was there | keep everything |
| `before_sync(row, previous)` | compute before writing what the source doesn't announce; `previous` is the kept row | change nothing |

`UserShadow` has the `email_verified_at` field for that, which `User` has too.

## Reacting when the copy changes

The package writes the copy through model writes: Laravel Rust then fires `Created`, `Updated` and
`Deleted<UserShadow>`, which a `#[listener]` of the service listens to as for any model.

```rust
// services/notifications/src/listeners/address_changed.rs
use common::iam::shadows::UserShadow;
use laravel::event::{Event, listener};
use laravel::model::Updated;

#[listener]
pub async fn address_changed(event: Event<Updated<UserShadow>>) -> laravel::Result<()> {
    if event.changes.has(UserShadow::email) {
        tracing::info!(user_id = event.model.id, "the address of a user changed at iam");
    }

    Ok(())
}
```

## Filling and repairing

A copy added afterwards is empty, and a bulk write at `iam` isn't announced. The same commands settle
both cases:

```shell
# The application keeping the copy requests the source rows.
./notifications shadows:want --sources=users
# Or the source owner announces the rows.
./iam shadows:announce users --keepers=notifications
```

## A source on its own stream

By default, a copy travels on the `default` stream, with the other events. A table that changes a lot
can delay them; the copy then goes on a separate stream:
`#[shadow(service = "iam", source = "users", stream = "shadows", migrations = …)]`. The owner and those
that keep the copy read the same declaration. This stream is declared, in the
[configuration file](/en/reference/configuration#the-configuration-file), at `iam` and at those that
keep the copy, with `archipelago.stream("shadows", Stream::driver("redis"))`; the latter run a second
consumer:

```shell
./notifications stream:consume --stream=shadows
```

Order only exists within a stream. Here, `send_welcome` needs the copy to be filled before the signup:
keep both on the same stream.
