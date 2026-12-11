# Calling another service

By the end of this page, `analytics` only shows its figures to a user who has the permission.

The gateway passes Ada's identity in the signed `X-Identity` header. `analytics`'s identity check
finds Ada in the [local copy of the users](/en/talk/copies). The statistics read policy then asks
`iam`, where the roles are kept, for Ada's permissions.

```
gateway               analytics                                   iam
    │ GET /api/v1/metrics  │                                       │
    │ with X-Identity      │                                       │
    ├─────────────────────►│ checks the signature, finds Ada       │
    │                      │ in its copy                           │
    │                      │ POST /iam/rpc/1/grants  (signed)      │
    │                      ├──────────────────────────────────────►│ the permissions of 42
    │                      │◄──────────────────────────────────────┤ ["analytics.signups.read"]
    │◄─────────────────────┤ {"signups":12}                        │
```

## The contract

The `Grants` message holds the identifier of the user whose permissions are asked for. The package
checks the message's rules before sending: here, the identifier must be greater than or equal to 1.

```rust
// common/src/iam/rpc/mod.rs, alongside existing messages
mod grants;

pub use grants::Grants;
```

```rust
// common/src/iam/rpc/grants.rs
use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// Permissions granted by the user's roles.
#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = Vec<String>)]
pub struct Grants {
    #[validate(min_value(1))]
    pub user_id: i64,
}
```

The answer is the list of permission names, such as `["analytics.signups.read"]`.

`IamClient` groups the shared functions that ask `iam`. The `grants` function sends the message and
remembers the permission list for the following calls. The `forget_grants` function erases that list
after a change of roles. The remembering choice thus stays in `iam`'s shared code, instead of being
repeated in each caller:

```rust
// common/src/iam/services/mod.rs
mod iam_client;

pub use iam_client::IamClient;
```

```rust
// common/src/iam/services/iam_client.rs
use laravel::time::ToSpan;
use laravel_archipelago::rpc;

use crate::iam::rpc::Grants;

pub struct IamClient;

impl IamClient {
    pub async fn grants(user_id: i64) -> laravel::Result<Vec<String>> {
        let grants = rpc::send(Grants { user_id })
            // Cache for one week; iam invalidates the answer when the user's roles change.
            .remember(Self::grants_key(user_id), 7.days())
            .await?;

        Ok(grants.unwrap_or_default())
    }

    pub async fn forget_grants(user_id: i64) -> laravel::Result<()> {
        rpc::forget(&Self::grants_key(user_id)).await
    }

    // One key per user stores the complete permission list.
    fn grants_key(user_id: i64) -> String {
        format!("iam:grants:{user_id}")
    }
}
```

## iam answers

A user has roles, and a role has permissions. The schema uses five tables, with the two tables that
link users, roles and permissions:

```
users ──< role_user >── roles ──< permission_role >── permissions
 42          (2, 42)    2 "analyst"       (1, 2)       1 "analytics.signups.read"
```

```rust
// services/iam/database/migrations/2026_12_03_000001_create_roles_tables.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("roles", |table| {
            table.id();
            table.string("name").unique();
            table.timestamps();
        })
        .await?;

    tx.schema()
        .create("permissions", |table| {
            table.id();
            table.string("name").unique();
            table.timestamps();
        })
        .await?;

    tx.schema()
        .create("role_user", |table| {
            table.big_integer("role_id").index();
            table.big_integer("user_id").index();
        })
        .await?;

    tx.schema()
        .create("permission_role", |table| {
            table.big_integer("permission_id").index();
            table.big_integer("role_id").index();
        })
        .await
}
```

A function marked `#[answers]` answers the message it receives. The package serves the route.

```rust
// services/iam/src/rpc/mod.rs, alongside existing answers
mod grants;
```

```rust
// services/iam/src/rpc/grants.rs
use common::iam::rpc::Grants;
use laravel::db::{self, col};
use laravel_archipelago::rpc::answers;

#[answers]
pub async fn grants(message: Grants) -> laravel::Result<Option<Vec<String>>> {
    let mut names: Vec<String> = db::table("permissions as p")
        .join("permission_role as pr", col("pr.permission_id").eq(col("p.id")))
        .join("role_user as ru", col("ru.role_id").eq(col("pr.role_id")))
        .filter(col("ru.user_id").eq(message.user_id))
        .pluck::<String>("p.name")
        .await?;

    // Two roles may grant the same permission.
    names.sort();
    names.dedup();

    Ok(Some(names))
}
```

```rust
// services/iam/src/lib.rs, alongside existing modules
pub mod rpc;
```

A user without a role gets an empty list: they have no permission.

## analytics checks the identity and the permission

The gateway signs `X-Identity` with a secret it shares with the services. Every service checks it the
same way: the check is written once, in `common/src/foundation` (declared in
[the `common` library](/en/talk/common#the-library)).

```rust
// common/src/foundation/auth/mod.rs
mod permissions;
mod trusted_identity;
mod trusted_identity_guard;

pub use permissions::allows;
pub use trusted_identity::{sign, user_id};
pub use trusted_identity_guard::TrustedIdentity;
```

```rust
// common/src/foundation/auth/trusted_identity.rs
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;

// X-Identity is {payload}.{signature}; payload is base64url JSON containing sub and exp.

pub fn sign(id: i64, expires_at: i64, secret: &str) -> laravel::Result<String> {
    let payload = URL_SAFE_NO_PAD.encode(json!({ "sub": id, "exp": expires_at }).to_string());
    let signature = hex::encode(mac(secret, &payload)?.finalize().into_bytes());

    Ok(format!("{payload}.{signature}"))
}

pub fn user_id(header: &str, secret: &str, now: i64) -> Option<i64> {
    let (payload, signature) = header.split_once('.')?;

    // Compare signatures in constant time.
    mac(secret, payload)
        .ok()?
        .verify_slice(&hex::decode(signature).ok()?)
        .ok()?;

    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;

    if claims.get("exp")?.as_i64()? < now {
        return None;
    }

    let subject = claims.get("sub")?;

    subject.as_i64().or_else(|| subject.as_str()?.parse().ok())
}

fn mac(secret: &str, payload: &str) -> laravel::Result<Hmac<Sha256>> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    mac.update(payload.as_bytes());

    Ok(mac)
}
```

The gateway's secret is a shared setting:

```rust
// common/src/foundation/config.rs
use laravel::config::Section;

#[derive(Clone, Section)]
pub struct Gateway {
    #[env("GATEWAY_SECRET", required)]
    pub secret: String,
}
```

`TrustedIdentity` is the authentication check that gives Laravel Rust the user of the request. This
check verifies the signature of `X-Identity`, then looks the user up in the local copy. Laravel Rust
calls this kind of check a `RequestGuard`. The `FoundationServiceProvider` provider registers
`common`'s code so that Laravel Rust finds `TrustedIdentity`
([What foundation adds](/en/talk/common#what-foundation-adds)).

```rust
// common/src/foundation/auth/trusted_identity_guard.rs
use laravel::auth::RequestGuard;
use laravel::container::singleton;
use laravel::prelude::*;

use crate::foundation::auth::user_id;
use crate::foundation::config::Gateway;
use crate::iam::shadows::UserShadow;

#[singleton]
pub struct TrustedIdentity;

impl RequestGuard for TrustedIdentity {
    type User = UserShadow;

    async fn user(&self, request: &Request) -> laravel::Result<Option<UserShadow>> {
        let config = laravel::config();
        let gateway = config.section::<Gateway>();
        let secret = &gateway.secret;
        let now = laravel::now().timestamp().as_second();

        let Some(id) = request.header("x-identity").and_then(|header| user_id(header, secret, now)) else {
            return Ok(None);
        };

        UserShadow::find(id).await
    }
}
```

A policy decides whether the user may perform an action. For reading the statistics, the rule allows
Ada when the list returned by `iam` contains the read permission. The following shared function
applies this check to the permissions each policy asks for:

```rust
// common/src/foundation/auth/permissions.rs
use laravel::auth::Access;

use crate::iam::services::IamClient;

pub async fn allows(user_id: i64, permission: &str) -> laravel::Result<Access> {
    let grants = IamClient::grants(user_id).await?;

    if grants.iter().any(|granted| granted == permission) {
        Ok(Access::allow())
    } else {
        Ok(Access::deny("Cette action demande une permission que vous n'avez pas."))
    }
}
```

Each service publishes in `common` the permissions it checks, so that `iam` can give them to roles:

```rust
// common/src/analytics/mod.rs
mod permissions;

pub use permissions::AnalyticsPermission;
```

```rust
// common/src/analytics/permissions.rs
pub enum AnalyticsPermission {
    ReadSignups,
}

impl AnalyticsPermission {
    pub const fn name(self) -> &'static str {
        match self {
            Self::ReadSignups => "analytics.signups.read",
        }
    }
}
```

```rust
// services/analytics/src/policies/signup.rs
use common::analytics::AnalyticsPermission;
use common::foundation::auth::allows;
use common::iam::shadows::UserShadow;
use laravel::auth::{Access, policy};

pub struct SignupPolicy;

#[policy]
impl SignupPolicy {
    pub async fn view_any(user: &UserShadow) -> laravel::Result<Access> {
        allows(user.id, AnalyticsPermission::ReadSignups.name()).await
    }
}
```

```rust
// services/analytics/src/policies/mod.rs
pub mod signup;
```

```rust
// services/analytics/src/lib.rs, alongside existing modules
pub mod policies;
```

The protected route leads to the controller of the
[hourly statistics](/en/talk/events#analytics-computes-its-statistics-per-hour), which checks the
permission with `user.authorize(SignupPolicy::view_any, ())`:

```rust
// services/analytics/src/routes/api.rs
use common::foundation::auth::TrustedIdentity;
use laravel::auth::Authenticate;
use laravel::prelude::*;

use crate::http::handlers::metrics;

pub fn routes(route: &mut Router) {
    route.middleware(Authenticate::via::<TrustedIdentity>()).group(|route| {
        route.get("/v1/metrics", metrics::show);
    });
}
```

The secret is set with `GATEWAY_SECRET`, in each service's
[`.env`](/en/understand/service#the-environment).

## What you get

| Request to `analytics` | Answer |
|---|---|
| valid identity, permission held | 200 |
| without `X-Identity`, forged or expired | 401, nothing goes to `iam` |
| user missing from the copy | 401, nothing goes to `iam` |
| permission missing | 403 |
| `iam` stopped, answer already remembered | 200 |
| `iam` stopped, nothing remembered | 503 |

## Remembering an answer

`.remember(key, duration)` keeps an answer under the given key until the duration expires or the
answer is erased. By default, the storage is the shared Redis. For `Grants`, Ada's following requests
reuse the remembered list without calling `iam`. A missing answer (`None`) isn't remembered. An empty
list is remembered: Ada stays without permission until that answer expires or is erased.

When the validity period is in the answer itself, such as a token's expiry, use
`.remember_until(key, duration)`: `duration` is a function that reads the answer and returns how long
to keep it. A zero duration keeps nothing, and the call answers "nothing".

Remember what is read often and changes rarely. Don't remember what must be exact on every request: a
token that was just revoked must stop working immediately.

In this example, the code calling `IamClient::grants` writes the answer in the shared Redis. The
`assign_role` action, at `iam`, knows when Ada's roles change: this action erases the answer that has
become stale. On the next call to `grants`, the caller asks `iam` for the permissions again and
remembers the new answer.

The `IamClient::forget_grants` method uses the same key computation as `IamClient::grants`; placing it
in the client avoids repeating that computation. The erasing stays triggered by the role assignment
action, not by the applications that read permissions. This mechanism relies on the shared Redis:
erasing an in-memory cache at `iam` wouldn't remove the answer remembered in memory by a caller.

```rust
// services/iam/src/actions/assign_role.rs
use common::iam::services::IamClient;
use laravel::db::{self, values};

pub async fn assign_role(user_id: i64, role_id: i64) -> laravel::Result<()> {
    db::table("role_user")
        .insert(values! { role_id: role_id, user_id: user_id })
        .await?;

    IamClient::forget_grants(user_id).await
}
```

```rust
// services/iam/src/actions/mod.rs, alongside existing actions
pub mod assign_role;
```

Removing a role does the same. When a role's permissions change, `iam` calls
`IamClient::forget_grants` for each user of that role, read from `role_user`.

## Changing a message

`iam` and `analytics` aren't deployed at the same instant. An extra optional field bothers no one: the
old callers don't send it and the version stays the same. If you add a required field, rename or
remove one, or change its meaning, an already deployed caller would send a question that `iam` no
longer understands. Then write a new version next to the old one. Here, version 2 only asks for the
permissions of one service:

```rust
// common/src/iam/rpc/grants_v2.rs
use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// Version 1 returned permissions for every service.
#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", name = "grants", version = 2, answer = Vec<String>)]
pub struct GrantsV2 {
    #[validate(min_value(1))]
    pub user_id: i64,
    #[validate(required)]
    pub service: String,
}
```

```rust
// common/src/iam/rpc/mod.rs, alongside existing messages
mod grants;
mod grants_v2;

pub use grants::Grants;
pub use grants_v2::GrantsV2;
```

`name = "grants"` keeps the address of the first version: without it, the address would come from the
structure's name, `grants-v2`. Version 1 answers `POST /iam/rpc/1/grants`, version 2
`POST /iam/rpc/2/grants`.

`iam` answers both, with one `#[answers]` function each, as long as callers use the first one. Deploy
`iam` first, the callers afterwards.

## When it fails

| Situation | What the caller gets |
|---|---|
| the message doesn't pass its rules | 422, before anything is sent |
| no answer within 2 seconds | 503 |
| several failures in a row | immediate 503 |
| message or version unknown to `iam` | 500 |
| different secrets | 500 |
| `IAM_HOST` missing | the service doesn't start |

A call is never retried automatically: if the first attempt reached `iam` but the answer didn't come
back, retrying it would run the action twice.

## Interceptors

An interceptor adds a check or a change to a call. On the way out, an interceptor can change the
headers. On arrival, `RetryGuard` can refuse a call already received before the `#[answers]` function
runs. Each application enables its own interceptors; the package provides the recipient's name, the
message, the version, the contents and the headers.

### Refusing a call already received

Each call is signed, and refused when its signature is older than `RPC_HTTP_SIGNATURE_TTL`. During
that delay, someone who copied a call on the internal network can send it again as is: its signature
is still good. For `Grants`, it's just one more read. For a call that changes data, the action would
run twice.

The package puts in the headers of each outgoing call a random identifier, `call-id`, signed with the
rest. The `RetryGuard` interceptor, provided by the package, refuses a call whose identifier it has
already seen:

```rust
// crates/laravel-archipelago/src/rpc/interceptors.rs (provided by the package)
use laravel::cache;
use serde_json::Value;

use crate::Archipelago;
use crate::rpc::{Call, Next, RpcInterceptor};

pub struct RetryGuard;

impl RpcInterceptor for RetryGuard {
    fn outgoing(&self, _call: &mut Call) {}

    // Reject an incoming call whose ID has already been received.
    async fn incoming(&self, call: &Call, next: Next<'_>) -> laravel::Result<Option<Value>> {
        let Some(id) = call.headers.get("call-id") else {
            laravel::abort!(403);
        };
        // RPC_RETRY_GUARD_TIME must be at least twice
        // RPC_HTTP_SIGNATURE_TTL, the accepted signature clock skew.
        let remembered = std::time::Duration::from(laravel::config().section::<Archipelago>().rpc_retry_guard_time);
        if !cache::add(&format!("archipelago:call-id:{id}"), true, remembered).await? {
            laravel::abort!(403);
        }

        next.run().await
    }
}
```

`RetryGuard` keeps the identifier of each received call in the service's cache. This cache must be
shared by all the service's instances: set `CACHE_STORE=database` or `redis`. With `memory`, the
default value, each instance has its own cache, and a call copied then sent again to another instance
gets through. `RetryGuard` reads this cache on each received call and isn't active by default. Enable
`RetryGuard` for the answers whose second run must not be accepted.

For all of `iam`'s answers:

```rust
// services/iam/src/app.rs, interceptors
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::rpc::RetryGuard;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.rpc(|rpc| {
                rpc.append(RetryGuard);
            });
        })
}
```

For this answer only, an empty list adds no interceptor; the service's global interceptors stay
active:

```rust
// services/iam/src/rpc/grants.rs, without a response-specific interceptor
use common::iam::rpc::Grants;
use laravel::db::{self, col};
use laravel_archipelago::rpc::answers;

#[answers(interceptors = [])]
pub async fn grants(message: Grants) -> laravel::Result<Option<Vec<String>>> {
    let mut names: Vec<String> = db::table("permissions as p")
        .join("permission_role as pr", col("pr.permission_id").eq(col("p.id")))
        .join("role_user as ru", col("ru.role_id").eq(col("pr.role_id")))
        .filter(col("ru.user_id").eq(message.user_id))
        .pluck::<String>("p.name")
        .await?;

    // Two roles may grant the same permission.
    names.sort();
    names.dedup();

    Ok(Some(names))
}
```

### Carrying the context

In the example, `analytics`'s `set_locale` middleware stores the user's language in the Laravel
context: `context::add("locale", "fr")`. Every log line of `analytics` then carries `locale=fr`. When
`analytics` calls `iam` with `Grants`, `iam`'s context doesn't hold that language: the answer runs in
`iam`'s context, not in the caller's.

The `PropagateContext` interceptor, provided by the package, does what Laravel does for a queued job:
the call takes along the values of the caller's context. On the way out, `PropagateContext` adds each
value written with `context::add` to the call's headers, under the key `context.<name>`. On arrival,
`PropagateContext` stores these values in the called service's context, before the `#[answers]`
function.

```
analytics                                iam
context::add("locale", "fr")
rpc::send(Grants { user_id: 42 })
  PropagateContext, outgoing   ──────▶   PropagateContext, incoming
  {"call-id": "…",                         context::add("locale", "fr")
   "context.locale": "\"fr\""}             grants: context::get("locale") is "fr"
                                           iam's logs: locale=fr
```

Values written with `context::add_hidden` stay in the service. `PropagateContext` isn't active by
default: each service enables it for the whole service, the caller as well as the one that answers.
An interceptor placed on a single answer, with `#[answers(interceptors = [...])]`, only runs on
arrival and would send nothing on the way out.

```rust
// services/iam/src/app.rs and services/analytics/src/app.rs, interceptors
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::rpc::PropagateContext;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.rpc(|rpc| {
                rpc.append(PropagateContext);
            });
        })
}
```

Each `context.*` value is a JSON text, signed with the rest of `X-Rpc-Context`: a value changed on
the way makes the call refused. An object travels as well as a text or a number. A client written in
another language encodes each value as JSON to send it and decodes it to read it, for example in Go:

```go
// Send the caller's locale with the call.
locale, _ := json.Marshal("fr")
context := map[string]string{"call-id": id, "context.locale": string(locale)}
```

## In production

`iam` receives calls on `RPC_HTTP_HOST` and `RPC_HTTP_PORT`, separate from its web server's address:
put `RPC_HTTP_HOST` on the internal network's interface
([the internal call server](/en/reference/rpc-http#the-internal-call-server)). `analytics` then sets
`IAM_HOST` to `iam`'s internal address, such as `http://10.0.0.5:9001`.

In production, Laravel Rust's web server refuses a request whose `Host` header isn't the host of its
`APP_URL`. The call server doesn't read this header: only the signature decides whether a call is
accepted.

The exact format of a call is in [Calls over HTTP](/en/reference/rpc-http#on-the-wire).
