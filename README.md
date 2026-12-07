# Laravel Archipelago

Laravel Archipelago lets independent [Laravel Rust](https://github.com/laravel/rust-framework) applications work
together. Each service keeps its own application, its own database and its own deployment, and talks to the others
in three ways:

- **A signed call.** One service asks another a question and waits for the answer. The request carries an HMAC
  signature, so only a service that shares the secret can send it.
- **An event.** A service announces a fact, such as "a user registered". Every service that listens reads it, and
  the announcing service does not know who they are. The event is written in the announcing service's database in
  the same transaction as the data, then sent, so a crash cannot lose it.
- **A read-only copy.** A service keeps, in its own database, a copy of the rows another service owns (for example
  the users). The owner announces each change, and the package updates the copy.

Calls and events travel through transports that you can replace without changing the code of your services. HTTP
carries the calls and Redis Streams carries the events.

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
