# Programs in other languages

By the end of this page, `iam` issues a token at login and recognises it, and the gateway, a Traefik
module written in Go, asks it and signs the identity the services accept.

Everything that travels between the services is JSON. A program in Go or Node takes part in the system
without a Rust library, by following the formats on this page.

## iam issues the token

When Ada logs in, `iam`'s action generates a token and returns it to the client. The `access_tokens`
table only keeps its SHA-256 hash, Ada's identifier and the expiry date. The generation code and this
table belong to the `iam` application.

Laravel Rust provides `request.bearer_token()` to read a request's token. The `RequestGuard` contract
lets you write the check that finds the user of that request. The example's gateway reads the token,
asks `iam` for the matching user, and signs the identity passed on to the other applications.

```rust
// services/iam/database/migrations/2026_12_03_000002_create_access_tokens_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("access_tokens", |table| {
            table.id();
            table.big_integer("user_id").index();
            table.string("token_hash").unique();
            table.timestamp("expires_at");
            table.timestamps();
        })
        .await
}
```

```rust
// services/iam/src/models/access_token.rs
use laravel::model::model;
use laravel::time::Timestamp;

#[model]
pub struct AccessToken {
    pub id: i64,
    pub user_id: i64,
    pub token_hash: String,
    pub expires_at: Timestamp,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

The token's lifetime is a setting, `IAM_TOKEN_TIME` (in seconds; 2,592,000, that is 30 days, by
default):

```rust
// services/iam/src/config/tokens.rs
use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct Tokens {
    // Token lifetime.
    #[env("IAM_TOKEN_TIME", seconds, default = 2_592_000)]
    pub time: ExactDuration,
}
```

```rust
// services/iam/src/actions/issue_token.rs
use hex::encode;
use laravel::model::create;
use laravel::str::random;
use sha2::{Digest, Sha256};

use crate::config::tokens::Tokens;
use crate::models::{AccessToken, User};

pub fn token_hash(token: &str) -> String {
    encode(Sha256::digest(token.as_bytes()))
}

pub async fn issue_token(user: &User) -> laravel::Result<String> {
    let token = random(40);
    let config = laravel::config();
    let expires_at = laravel::now().timestamp().checked_add(*config.section::<Tokens>().time)?;

    create!(AccessToken { user_id: user.id, token_hash: token_hash(&token), expires_at }).await?;

    Ok(token)
}
```

```rust
// services/iam/src/http/handlers/auth.rs
use laravel::hash::Password;
use laravel::prelude::*;
use serde::Serialize;

use crate::actions::issue_token::issue_token;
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

#[laravel::input]
#[validate(anyone)]
pub struct LoginRequest {
    #[validate(required, email)]
    pub email: String,
    #[validate(required)]
    pub password: String,
}

#[derive(Serialize)]
pub struct LoggedIn {
    pub token: String,
}

pub async fn login(Valid(input): Valid<LoginRequest>) -> laravel::Result<Json<LoggedIn>> {
    let user = User::query().filter(User::email.eq(input.email.as_str())).first().await?;

    let Some(user) = user else {
        // Keep the same cost for unknown addresses to avoid disclosing account existence.
        laravel::hash::make(&input.password).await?;

        return Err(laravel::abort_with(401, "Identifiants incorrects."));
    };
    if !laravel::hash::check(&input.password, user.password.as_str()).await {
        return Err(laravel::abort_with(401, "Identifiants incorrects."));
    }

    Ok(Json(LoggedIn { token: issue_token(&user).await? }))
}
```

```rust
// services/iam/src/routes/api.rs
use laravel::http::middleware::Throttle;
use laravel::prelude::*;

use crate::http::handlers::auth;

pub fn routes(route: &mut Router) {
    route
        .post("/v1/register", auth::register)
        .middleware(Throttle::per_minute(6));
    route
        .post("/v1/login", auth::login)
        .middleware(Throttle::per_minute(6));
}
```

## iam recognises the token

The gateway asks `iam` which user owns the token, with the `FindUserByToken` message. The answer is the
user's identifier, or nothing (404) when the token is unknown or expired:

```rust
// common/src/iam/rpc/find_user_by_token.rs
use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// The token's user; no answer for an unknown or expired token.
#[derive(Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = i64)]
pub struct FindUserByToken {
    #[validate(required)]
    pub token: String,
}
```

```rust
// services/iam/src/rpc/find_user_by_token.rs
use common::iam::rpc::FindUserByToken;
use laravel_archipelago::rpc::answers;

use crate::actions::issue_token::token_hash;
use crate::models::AccessToken;

#[answers]
pub async fn find_user_by_token(message: FindUserByToken) -> laravel::Result<Option<i64>> {
    let token = AccessToken::query()
        .filter(AccessToken::token_hash.eq(token_hash(&message.token)))
        .filter(AccessToken::expires_at.gt(laravel::now().timestamp()))
        .first()
        .await?;

    Ok(token.map(|token| token.user_id))
}
```

`iam` declares these two files in `src/rpc/mod.rs` (`pub mod find_user_by_token;`) and `common` in
`src/iam/rpc/mod.rs`, like [`Grants`](/en/talk/calls#iam-answers).

## Calling a service

The gateway signs its call as the services sign theirs ([calls over HTTP](/en/reference/rpc-http)).
In Go, the whole call fits in one package:

```go
// gateway/plugins/auth/rpc/rpc.go
// Package rpc sends signed HTTP calls to laravel-archipelago-rpc-http.
package rpc

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Client sends calls to Host and signs them with Secret.
type Client struct {
	Host   string
	Secret string
	HTTP   *http.Client
}

// Call returns the answer, or false for 404, refused or unreachable calls.
func (c Client) Call(service string, version int, message string, payload any, now time.Time) (json.RawMessage, bool) {
	path := fmt.Sprintf("/%s/rpc/%d/%s", service, version, message)

	body, err := json.Marshal(map[string]any{"payload": payload})
	if err != nil {
		return nil, false
	}

	id, ok := newCallID()
	if !ok {
		return nil, false
	}

	timestamp := strconv.FormatInt(now.Unix(), 10)
	// RetryGuard rejects calls received again with the same ID.
	context, err := json.Marshal(map[string]string{"call-id": id})
	if err != nil {
		return nil, false
	}

	mac := hmac.New(sha256.New, []byte(c.Secret))
	mac.Write([]byte(strings.Join([]string{timestamp, path, string(body), string(context)}, "\n")))

	request, err := http.NewRequest(http.MethodPost, strings.TrimRight(c.Host, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, false
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-Rpc-Timestamp", timestamp)
	request.Header.Set("X-Rpc-Context", string(context))
	request.Header.Set("X-Rpc-Signature", hex.EncodeToString(mac.Sum(nil)))

	response, err := c.HTTP.Do(request)
	if err != nil {
		return nil, false
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return nil, false
	}

	var answer json.RawMessage
	if json.NewDecoder(response.Body).Decode(&answer) != nil {
		return nil, false
	}

	return answer, true
}

// newCallID creates a version 4 UUID.
func newCallID() (string, bool) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", false
	}
	raw[6] = raw[6]&0x0f | 0x40
	raw[8] = raw[8]&0x3f | 0x80

	text := hex.EncodeToString(raw)

	return text[0:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:], true
}
```

## Signing the identity

```go
// gateway/plugins/auth/trustedidentity/sign.go
// Package trustedidentity signs {sub, exp} using the gateway's shared secret.
package trustedidentity

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Sign returns a signed identity valid for ttl from now.
func Sign(id int64, now time.Time, ttl time.Duration, secret string) (string, error) {
	encoded, err := json.Marshal(map[string]any{"sub": id, "exp": now.Add(ttl).Unix()})
	if err != nil {
		return "", err
	}

	payload := base64.RawURLEncoding.EncodeToString(encoded)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))

	return payload + "." + hex.EncodeToString(mac.Sum(nil)), nil
}
```

## The gateway module

The authentication plugin reads the token in `Authorization: Bearer`, asks `iam` for the matching user,
and signs `X-Identity` before passing the request on. Without a token or with an unknown token, the
plugin answers 401 before reaching the target application. The plugin removes the `X-Identity` header
sent by the client before adding the signed identity.

```go
// gateway/plugins/auth/plugin.go
// Package gatewayauth verifies tokens with iam and forwards a signed identity.
package gatewayauth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/acme/gatewayauth/rpc"
	"github.com/acme/gatewayauth/trustedidentity"
)

// Config holds plugin settings from Traefik's dynamic configuration.
type Config struct {
	// iam RPC address and shared signing secret.
	Rpc       string `json:"rpc,omitempty"`
	RpcSecret string `json:"rpcSecret,omitempty"`
	// X-Identity signing secret shared with receiving applications.
	GatewaySecret string `json:"gatewaySecret,omitempty"`
	Header        string `json:"header,omitempty"`
	// X-Identity lifetime in seconds.
	IdentityTTL int `json:"identityTtl,omitempty"`
	// Maximum wait for iam's reply, in seconds.
	RpcTimeout int `json:"rpcTimeout,omitempty"`
}

// CreateConfig supplies default settings.
func CreateConfig() *Config {
	return &Config{Header: "X-Identity", IdentityTTL: 60, RpcTimeout: 3}
}

type auth struct {
	next   http.Handler
	config *Config
	iam    rpc.Client
}

// New builds the gateway authentication middleware.
func New(_ context.Context, next http.Handler, config *Config, _ string) (http.Handler, error) {
	if config.Rpc == "" || config.RpcSecret == "" || config.GatewaySecret == "" {
		return nil, errors.New("gatewayauth: rpc, rpcSecret and gatewaySecret are required")
	}

	return &auth{
		next:   next,
		config: config,
		iam:    rpc.Client{Host: config.Rpc, Secret: config.RpcSecret, HTTP: &http.Client{Timeout: time.Duration(config.RpcTimeout) * time.Second}},
	}, nil
}

func (a *auth) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	// Forward only the identity signed by the gateway.
	req.Header.Del(a.config.Header)

	identity := a.identity(req.Header.Get("Authorization"))
	if identity == "" {
		rw.WriteHeader(http.StatusUnauthorized)
		return
	}

	req.Header.Set(a.config.Header, identity)
	a.next.ServeHTTP(rw, req)
}

func (a *auth) identity(authorization string) string {
	token := strings.TrimPrefix(authorization, "Bearer ")
	if token == "" || token == authorization {
		return ""
	}

	answer, ok := a.iam.Call("iam", 1, "find-user-by-token", map[string]any{"token": token}, time.Now())
	if !ok {
		return ""
	}

	var id int64
	if json.Unmarshal(answer, &id) != nil {
		return ""
	}

	identity, err := trustedidentity.Sign(id, time.Now(), time.Duration(a.config.IdentityTTL)*time.Second, a.config.GatewaySecret)
	if err != nil {
		return ""
	}

	return identity
}
```

Traefik loads the module and its settings, then routes: registration and login are open, the rest
goes through `auth`. Only the `/{service}/api` routes are routed; the call routes (`/{service}/rpc/…`)
stay inside.

```yaml
# gateway/traefik/traefik.yml
# Traefik static configuration: public entry point, route files and plugin.
entryPoints:
  web:
    address: ":8000"

providers:
  file:
    # Load routes and middleware from dynamic/.
    directory: ./dynamic

experimental:
  localPlugins:
    # gateway/plugins/auth, under plugins-local/src/github.com/acme/gatewayauth
    auth:
      moduleName: github.com/acme/gatewayauth
```

```yaml
# gateway/traefik/dynamic/middlewares.yml
# auth enables the plugin defined in gateway/plugins/auth.
http:
  middlewares:
    auth:
      plugin:
        auth:
          # iam address for FindUserByToken and shared RPC signing secret.
          rpc: {{ env "IAM_HOST" | default "http://127.0.0.1:9001" | quote }}
          rpcSecret: {{ env "RPC_SECRET" | quote }}
          gatewaySecret: {{ env "GATEWAY_SECRET" | quote }}
    # Applications receive /api/v1/ routes without the service-name prefix.
    strip-iam:
      stripPrefix:
        prefixes: ["/iam"]
    strip-notifications:
      stripPrefix:
        prefixes: ["/notifications"]
    strip-analytics:
      stripPrefix:
        prefixes: ["/analytics"]
```

```yaml
# gateway/traefik/dynamic/routers.yml
# Only /{service}/api routes are public; /{service}/rpc calls stay internal.
http:
  routers:
    # Registration and login do not require a signed identity.
    iam:
      rule: Method(`POST`) && (Path(`/iam/api/v1/register`) || Path(`/iam/api/v1/login`))
      middlewares: [strip-iam]
      service: iam
    analytics:
      rule: PathPrefix(`/analytics/api`)
      middlewares: [auth, strip-analytics]
      service: analytics
    notifications:
      rule: PathPrefix(`/notifications/api`)
      middlewares: [auth, strip-notifications]
      service: notifications

  services:
    iam:
      loadBalancer:
        servers: [{ url: "http://127.0.0.1:8001" }]
    notifications:
      loadBalancer:
        servers: [{ url: "http://127.0.0.1:8002" }]
    analytics:
      loadBalancer:
        servers: [{ url: "http://127.0.0.1:8003" }]
```

`gateway/plugins/auth/go.mod` and `.traefik.yml` declare the module (`github.com/acme/gatewayauth`).

## An event

```json
{
  "id": "0191f3c2-8a41-7c2e-9b55-3f1c7d0a4e88",
  "emitter": "iam",
  "name": "iam.user.registered",
  "payload": { "id": 42 },
  "headers": { "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-5e1c2f0a9b3d4e6f-01" },
  "emitted_at": "2026-12-02T09:14:03.512000Z",
  "recipients": [],
  "stream": "default",
  "version": 1
}
```

The `id` identifier stays the same when the publisher tries sending this event again. The consumer,
which receives the events and runs the handling functions, uses this identifier to recognise a new
delivery and find the handling already recorded.

`headers` carries `traceparent` and `tracestate` (W3C Trace Context format) when the announcing service
traces. With the `PropagateContext` interceptor, it also carries one `context.<name>` key per context
value, whose value is a JSON text: `"context.locale": "\"fr\""`. A program written in another language
decodes this text to read the value, and encodes it as JSON to send one.

## The Redis stream

| Item | Value |
|---|---|
| stream key | `stream:{stream}`, `{stream}` being the envelope's `stream` field |
| publishing | `XADD {key} * envelope {json}` |
| reading | one group named after the program |
| group creation | from `0` |
| acknowledgement | `XACK` after handling |

## Announcing rows to copy

A program can be the owner of a copy. It announces each change:

```json
{
  "id": "0191f3c2-8a41-7c2e-9b55-3f1c7d0a4e88",
  "emitter": "iam",
  "name": "archipelago.shadow.changed",
  "payload": {
    "source": "users",
    "key": 42,
    "attributes": { "name": "Ada", "email": "ada@example.com", "updated_at": "2026-12-02T09:14:03Z" }
  },
  "headers": {},
  "emitted_at": "2026-12-02T09:14:03.512000Z",
  "recipients": [],
  "stream": "default",
  "version": 1
}
```

`source` is the original table, `key` the row's identifier, and `attributes` the copied columns. A
deletion is announced with a `deleted_at` among the attributes.

## Remembered answers

Remembered answers are stored in the shared Redis, as JSON. The function that sends the call chooses a
key; the package adds the value of `RPC_CACHE_PREFIX` at the start of that key. An action that changes
the data erases the matching answer to force a new read:

```
GET iam:user:42   →   {"id":42,"name":"Ada"}
DEL iam:user:42
```
