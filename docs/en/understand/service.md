# Connecting a service

By the end of this page, `analytics` loads the package, knows how to reach `iam`, and shares the
stream with the other services.

In this example, `analytics` stays an ordinary Laravel Rust application. Add the package, the HTTP
and Redis transports, and stored sending. Then configure the name `analytics`, the address of `iam`,
and the shared Redis for events and remembered answers.

## The dependencies

```toml
# services/analytics/Cargo.toml, under [dependencies]
laravel-archipelago = { version = "0.3", features = ["database"] }
laravel-archipelago-rpc-http = "0.3"
laravel-archipelago-stream-transport-redis = "0.3"
laravel-archipelago-stream-publisher-outbox = "0.3"
common = { path = "../../common" }
```

## The providers

`analytics` enables the core's `database` feature because `keep::<UserShadow>()` keeps the copy of
the users in `analytics`'s database. The outbox also enables this feature for its own table. A gateway
that only makes HTTP calls to `iam` uses the core and `rpc-http` without this feature and without a
Laravel Rust database driver.

A provider enables a library in the application: its settings, its commands, and the components it
needs to work. `analytics` registers the providers of the package, of the transports, and of the
shared code:

```rust
// services/analytics/src/app.rs, providers
use common::foundation::FoundationServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::ArchipelagoServiceProvider;
use laravel_archipelago_rpc_http::RpcHttpServiceProvider;
use laravel_archipelago_stream_publisher_outbox::OutboxPublisherServiceProvider;
use laravel_archipelago_stream_transport_redis::RedisStreamServiceProvider;

use crate::config::archipelago::archipelago;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
            providers.add(RpcHttpServiceProvider);
            providers.add(RedisStreamServiceProvider);
            providers.add(OutboxPublisherServiceProvider);
            providers.add(FoundationServiceProvider);
        })
        .with_config(archipelago)
}
```

`FoundationServiceProvider`, defined in [`common`](/en/talk/common#what-foundation-adds), enables the
gateway's settings, identity checking, and detection of the visitor's language.

`OutboxPublisherServiceProvider` enables sending with storage before publishing, the default choice.
The provider declares the table of events to send and, with
`EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER=database`, the table that reserves each stream for one
resume process. This setting chooses where reservations are stored; `database` is its default value.
The `migrate` command creates these tables from the migrations the library provides.

A service that sends with `EVENT_STREAM_PUBLISHER_DRIVER=direct` doesn't add the library, and doesn't
have these tables.

## The configuration

The provider reads simple values, such as the application name and the shared secret, from the
[`.env`](#the-environment). The configuration file declares the address of `iam` for HTTP calls and
the copy of the users to keep. `with_config(archipelago)` asks Laravel Rust to run this declaration
while it configures the application:

```rust
// services/analytics/src/config/archipelago.rs
use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    // The HTTP driver configures the addresses analytics calls.
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    // The authenticated request user is read from this copy.
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
```

```rust
// services/analytics/src/config/mod.rs, alongside existing configuration files
pub mod archipelago;
```

Only the called services need an address. `analytics` listens to `iam`'s events without having to
reach it for that.

## The shared Redis

The Redis transport opens the connection defined by `EVENT_STREAM_TRANSPORT_REDIS_URL` for events.
Answer storage opens the one defined by `RPC_CACHE_URL`: `analytics` can then reuse an answer, and
`iam` can erase that answer after a change of roles. In the example, both settings point to the same
shared Redis. These connections need no further declaration in `src/config`.

Don't reuse this database for job queues: their keys have no application prefix, and one service
would run another's jobs.

## The environment

```ini
# services/analytics/.env.example
SERVICE_NAME=analytics
SERVER_PORT=8003
DB_CONNECTION=postgres
DATABASE_URL=postgres://postgres@127.0.0.1/analytics
IAM_HOST=http://127.0.0.1:9001
# Use the same values in all services; share RPC_SECRET with the gateway too.
RPC_SECRET=un-long-secret-partage
GATEWAY_SECRET=un-autre-long-secret
EVENT_STREAM_TRANSPORT_DRIVER=redis
# Shared Redis for the event stream and cached RPC answers.
EVENT_STREAM_TRANSPORT_REDIS_URL=redis://127.0.0.1:6379/5
RPC_CACHE_URL=redis://127.0.0.1:6379/5
EVENT_STREAM_CONSUMER_ON_FAILURE=defer
```

`IAM_HOST` points to `iam`'s internal call server, not its web server. In the example, `iam` sets
`RPC_HTTP_PORT=9001` and runs `./iam rpc:serve` to answer permission requests. `iam`'s web server, on
`SERVER_PORT=8001`, receives the login and registration routes.

`SERVICE_NAME` is the name the others use. It appears in the address of its messages
(`/iam/rpc/1/grants`), on the events it emits, and on its read position in the stream: changing it
after going to production makes it read the stream again from the start.

## The tables

The package's tables are created with yours:

```shell
laravel migrate
```

## What next

At startup, the package finds on its own the functions marked `#[answers]` and `#[stream_handler]`,
as Laravel Rust finds `#[listener]` functions. You have nothing more to declare. However, Rust only
compiles declared modules: if you forget the `mod` line, the function is ignored without any message.
