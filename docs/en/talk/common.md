# What the services share

By the end of this page, you know what goes into `common`, what doesn't, and how it's laid out.

To ask for Ada's permissions, `analytics` and `iam` share the definition of the `Grants` message and
of its answer. These contracts live in `common`, a Rust library both applications depend on.
`analytics` can thus send `Grants` without depending on `iam`'s models or controllers. One folder
groups the contracts of each application; `foundation` groups the shared authentication and language
code.

```
common/
├── Cargo.toml
├── build.rs
└── src/
    ├── lib.rs
    ├── foundation/                    what every service uses
    │   ├── auth/                      X-Identity, the guard, permission checks
    │   ├── http/middleware/           the visitor's language
    │   └── provider.rs                what foundation adds to each service
    ├── analytics/                     the permissions analytics checks
    ├── iam/                           what iam publishes
    │   ├── database/shadows/users/    the table of the users copy
    │   ├── events/                    what it announces
    │   ├── rpc/                       the messages it answers
    │   ├── services/                  the clients: how to ask iam
    │   └── shadows/                   the shape of the copy
    └── notifications/                 what notifications publishes
```

## Who depends on what

```
services/analytics ──► common ◄── services/iam
        └──────────── never ──────────┘
```

In the example's dependencies, `analytics` and `iam` use `common`, without depending on the other
application's code. The `User` model stays in the `iam` application; `analytics` uses the `Grants`
contract and the `UserShadow` copy model defined in `common`.

```toml
# services/analytics/Cargo.toml, under [dependencies]
common = { path = "../../common" }
```

## The library

```toml
# common/Cargo.toml
[package]
name = "common"
version = "0.1.0"
edition = "2024"

[dependencies]
laravel-rust = { version = "0.1", default-features = false, features = ["database"] }
laravel-archipelago = { version = "0.3", features = ["database"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
base64 = "0.22"
hex = "0.4"
hmac = "0.12"
sha2 = "0.10"
```

```rust
// common/src/lib.rs
pub mod analytics;
pub mod foundation;
pub mod iam;
pub mod notifications;
```

```rust
// common/src/foundation/mod.rs
pub mod auth;
pub mod config;
pub mod http;
mod provider;

pub use provider::FoundationServiceProvider;
```

```rust
// common/src/iam/mod.rs
pub mod events;
pub mod rpc;
pub mod services;
pub mod shadows;
```

```rust
// common/src/notifications/mod.rs
pub mod events;
```

```rust
// common/build.rs
// Rebuild when a shadow migration changes.
fn main() {
    println!("cargo::rerun-if-changed=src/iam/database");
}
```

The migrations in `src/iam/database/` aren't declared by any `mod`: they aren't library code, the
[`#[shadow]`](/en/talk/copies) attribute reads them.

## What foundation adds

`FoundationServiceProvider` enables `foundation`'s code in each application. Each `app.rs` registers
this provider once ([Connecting a service](/en/understand/service#the-providers)). The provider enables
three things:

- The provider asks Laravel Rust to read the settings written in `common`, such as `Gateway`
  (`GATEWAY_SECRET`), through `config.discover`. Without it, the guard answers the first authenticated
  request with a 500 error.
- The provider asks Laravel Rust to find the markers written in `common`, such as the `#[singleton]` of
  the [`TrustedIdentity` guard](/en/talk/calls#analytics-checks-the-identity-and-the-permission).
  Laravel Rust only looks for them on its own in the application's code; a library asks it to through
  `app.discover`.
- The provider adds `set_locale`, the function run when a request arrives to note the visitor's
  language.

```rust
// common/src/foundation/provider.rs
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

use crate::foundation::http::middleware::set_locale;

pub struct FoundationServiceProvider;

impl ServiceProvider for FoundationServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));

        app.middleware().append(set_locale);
    }
}
```

```rust
// common/src/foundation/http/mod.rs
pub mod middleware;
```

```rust
// common/src/foundation/http/middleware/mod.rs
mod locale;

pub use locale::set_locale;
```

The module is called `locale` and not `set_locale`: `#[middleware]` also creates a type named after
the function, which would conflict with a module of the same name.

```rust
// common/src/foundation/http/middleware/locale.rs
use laravel::context;
use laravel::http::{Next, Request, Response, middleware};

#[middleware]
pub async fn set_locale(request: Request, next: Next) -> laravel::Result<Response> {
    // "fr-FR,fr;q=0.9,en;q=0.8" resolves to "fr".
    let locale = request
        .header("accept-language")
        .and_then(|header| header.split([',', ';', '-']).next())
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
        .unwrap_or("en");

    context::add("locale", locale);

    Ok(next.run(request).await)
}
```

`iam` [keeps this language](/en/talk/events#iam-announces) with the user who signs up.

## What doesn't go in

- **Business logic.** A shared rule forces every service that uses it to be rebuilt and redeployed
  together, which is what splitting was meant to avoid.
- **A service's models, controllers, actions.** Sharing them would amount to reading its database by
  another path.

## Evolving what is shared

A service gets a new version of `common` when it is rebuilt, not before. During a deployment, two
versions of a contract therefore exist at the same time. That's the reason for the versions of
[messages](/en/talk/calls#changing-a-message) and
[events](/en/talk/events#evolving-an-event).
