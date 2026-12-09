# Laravel Archipelago

Crates for [Laravel Rust](https://github.com/laravel/rust-framework) applications that run as separate services. They
add three things: a call from one service to another, an event that many services read, and a read-only copy of
another service's rows. Calls and events use replaceable transports: choose a provided transport or write your own
without changing the code that sends calls or handles events.

## A call

`Grants` is the message shared by `analytics` and `iam`:

```rust
use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = Vec<String>)]
pub struct Grants {
    #[validate(min_value(1))]
    pub user_id: i64,
}
```

`analytics` sends the message to `iam`:

```rust
let grants = rpc::send(Grants { user_id: 42 }).await?;
```

`analytics` asks `iam` for the permissions of user 42. `Grants` is a message that both services depend on. The call is
an HTTP request signed with a secret that the services share. `iam` writes a function marked `#[answers]` that
returns the permissions, and the package serves the route.

## An event

`UserRegistered` is shared by `iam` and the services that listen for registrations:

```rust
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Event, Clone, Serialize, Deserialize)]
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
```

`iam` emits the event when registering a user:

```rust
db::transaction(async |_tx| {
    let user = create!(User { name, email, password, locale }).await?;
    UserRegistered { user_id: user.id }.emit().await?;

    Ok(user)
})
.await
```

With the outbox publisher, `iam` saves the user and `UserRegistered` in one transaction. The publisher sends the
event after the transaction commits; if the process stops first, the event remains in the database for a later attempt.
A service that has a function marked
`#[stream_handler]` for `UserRegistered`, such as `notifications`, receives it. `iam` does not know who listens.

## A read-only copy

```rust
config.section_mut::<Archipelago>().keep::<UserShadow>();
```

`notifications` keeps the users' name, e-mail address and language in a table of its own database. `iam` announces each
change, and the package writes it. `notifications` reads the table like any model, with
`UserShadow::find_or_fail(user_id)`, and cannot write it.

## Choose your transports

The HTTP transport carries calls; the Redis Streams transport carries events. Each transport is a separate crate.
You can use the provided transports or write your own and select it in the configuration.

For example, `analytics` still sends `Grants` with `rpc::send` when you replace the HTTP transport. The transport
changes how the call reaches `iam`; the code that sends `Grants` stays the same.

## Libraries

| Crate | What it does |
|---|---|
| `laravel-archipelago` | calls, events, copies, interceptors and the commands (`stream:consume`, `stream:publish`, `stream:trim`…) |
| `laravel-archipelago-rpc-http` | sends and receives calls over HTTP |
| `laravel-archipelago-stream-transport-redis` | carries events over Redis Streams |
| `laravel-archipelago-stream-publisher-outbox` | writes events in the database, then sends them after the commit |
| `laravel-archipelago-stream-consumer-inbox` | writes events in the database on arrival, then handles them |

## Install

A gateway that only calls `iam` needs no database driver:

```toml
[dependencies]
laravel-rust = { version = "0.1.5", default-features = false }
laravel-archipelago = "0.2"
laravel-archipelago-rpc-http = "0.2"
```

For an RPC-only gateway, set `EVENT_STREAM_PUBLISHER_DRIVER=direct` instead of the default outbox publisher and
`EVENT_STREAM_TRANSPORT_DRIVER=memory` instead of configuring an event transport.

For `notifications` to keep the users of `iam`, enable the core's `database` feature and choose a Laravel Rust
database driver. The outbox and inbox crates enable the core's feature themselves, but do not choose the driver:

```toml
[dependencies]
laravel-rust = { version = "0.1.5", default-features = false, features = ["database-postgres", "redis"] }
laravel-archipelago = { version = "0.2", features = ["database"] }
laravel-archipelago-stream-transport-redis = "0.2"
laravel-archipelago-stream-publisher-outbox = "0.2"
```

## Documentation

The documentation is in [`docs`](docs). It follows one example from start to end: a gateway, an `iam` service that
owns the users, a `notifications` service that welcomes each new user, and an `analytics` service that records
registrations and mails, then calculates statistics each hour. The code of that example is in [`examples`](examples).

To read the documentation in a browser:

```shell
cd docs
npm install
npm run dev
```

## Tests

```shell
cargo test --workspace
```

The tests need a Redis server on `127.0.0.1:6379`. By default they use SQLite in memory. To run them on PostgreSQL
or MySQL, set `DATABASE_URL`, for example `DATABASE_URL=postgres://postgres:secret@127.0.0.1:5432/postgres`.

## License

Laravel Archipelago is open-sourced software licensed under the [MIT license](LICENSE.md).
