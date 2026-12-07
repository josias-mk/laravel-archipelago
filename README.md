# Laravel Archipelago

Crates for [Laravel Rust](https://github.com/laravel/rust-framework) applications that run as separate services. They
add three things: a call from one service to another, an event that many services read, and a read-only copy of
another service's rows.

## A call

```rust
let grants = rpc::send(Grants { user_id: 42 }).await?;
```

`analytics` asks `iam` for the permissions of user 42. `Grants` is a message that both services depend on. The call is
an HTTP request signed with a secret that the services share. `iam` writes a function marked `#[answers]` that
returns the permissions, and the package serves the route.

## An event

```rust
db::transaction(async |_tx| {
    let user = create!(User { name, email, password, locale }).await?;
    UserRegistered { user_id: user.id }.emit().await?;

    Ok(user)
})
.await
```

`iam` saves the user and announces `UserRegistered` in one transaction. The event is written in `iam`'s database with
the user, and sent after the commit, so a crash between the two does not lose it. A service that has a function marked
`#[stream_handler]` for `UserRegistered`, such as `notifications`, receives it. `iam` does not know who listens.

## A read-only copy

```rust
config.section_mut::<Archipelago>().keep::<UserShadow>();
```

`notifications` keeps the users' name, e-mail address and language in a table of its own database. `iam` announces each
change, and the package writes it. `notifications` reads the table like any model, with
`UserShadow::find_or_fail(user_id)`, and cannot write it.

HTTP carries the calls and Redis Streams carries the events, each in its own crate. You can replace them with your own.

## Libraries

| Crate | What it does |
|---|---|
| `laravel-archipelago` | calls, events, copies, interceptors and the commands (`stream:consume`, `stream:publish`, `stream:trim`…) |
| `laravel-archipelago-rpc-http` | sends and receives calls over HTTP |
| `laravel-archipelago-stream-transport-redis` | carries events over Redis Streams |
| `laravel-archipelago-stream-publisher-outbox` | writes events in the database, then sends them after the commit |
| `laravel-archipelago-stream-consumer-inbox` | writes events in the database on arrival, then handles them |

## Install

The crates are not on crates.io yet. Add them from this repository:

```toml
[dependencies]
laravel-archipelago = { git = "https://github.com/josias-mk/laravel-archipelago" }
laravel-archipelago-rpc-http = { git = "https://github.com/josias-mk/laravel-archipelago" }
laravel-archipelago-stream-transport-redis = { git = "https://github.com/josias-mk/laravel-archipelago" }
laravel-archipelago-stream-publisher-outbox = { git = "https://github.com/josias-mk/laravel-archipelago" }
```

## Documentation

The documentation is in [`docs`](docs). It follows one example from start to end: a gateway, an `iam` service that
owns the users, a `notifications` service that welcomes each new user, and an `analytics` service that counts
registrations and mails per hour. The code of that example is in [`examples`](examples), and its tests pass.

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
