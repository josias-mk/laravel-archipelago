# Programmes dans d'autres langages

À la fin de cette page, `iam` délivre un jeton à la connexion et le reconnaît, et la passerelle, un
module Traefik écrit en Go, l'interroge et signe l'identité que les services acceptent.

Tout ce qui voyage entre les services est du JSON. Un programme en Go ou en Node prend part au
système sans bibliothèque Rust, en respectant les formats de cette page.

## iam délivre le jeton

Ada se connecte avec son adresse et son mot de passe ; `iam` lui rend un jeton et ne garde que son
empreinte SHA-256, jamais le jeton. Une table, `access_tokens`, dit à qui il est et jusqu'à quand. Laravel Rust fournit le garde (`RequestGuard`, `request.bearer_token()`) mais ni la table ni
la génération du jeton : `iam` les écrit.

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

La durée de vie du jeton est un réglage, `IAM_TOKEN_TIME` (en secondes ; 2 592 000, soit 30 jours, par
défaut) :

```rust
// services/iam/src/config/tokens.rs
use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct Tokens {
    // la durée de vie d'un jeton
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
        // le même coût que pour une adresse connue : la réponse ne dit pas si l'adresse existe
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

## iam reconnaît le jeton

La passerelle demande à `iam` à qui est un jeton, par le message `FindUserByToken`. La réponse est
l'identifiant de l'utilisateur, ou rien (404) quand le jeton est inconnu ou périmé :

```rust
// common/src/iam/rpc/find_user_by_token.rs
use laravel::validation::Validate;
use laravel_archipelago::rpc::Message;
use serde::{Deserialize, Serialize};

// l'utilisateur à qui est le jeton ; rien quand le jeton est inconnu ou périmé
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

`iam` déclare ces deux fichiers dans `src/rpc/mod.rs` (`pub mod find_user_by_token;`) et `common` dans
`src/iam/rpc/mod.rs`, comme [`Grants`](/fr/talk/calls#iam-repond).

## Appeler un service

La passerelle signe son appel comme les services signent les leurs ([appels en HTTP](/fr/reference/rpc-http)).
En Go, l'appel entier tient dans un paquet :

```go
// gateway/plugins/auth/rpc/rpc.go
// Package rpc calls a service's message over HTTP, as laravel-archipelago-rpc-http serves it:
// POST {host}/{service}/rpc/{version}/{message} with {"payload": …}, and an HMAC over the timestamp, the path,
// the body and the context, which carries a new call-id.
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

// Client calls the messages of the services behind Host, signing them with Secret.
type Client struct {
	Host   string
	Secret string
	HTTP   *http.Client
}

// Call sends a message and returns the service's answer; false when it answers 404 (nothing to say),
// refuses, or cannot be reached.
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
	// refused by RejectReplays if it comes back a second time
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

// newCallID returns a version 4 UUID.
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

## Signer l'identité

```go
// gateway/plugins/auth/trustedidentity/sign.go
// Package trustedidentity writes the X-Identity the services check: `{payload}.{hmac}`, the payload being
// `{"sub": id, "exp": seconds}` as base64url JSON, signed with the gateway's secret.
package trustedidentity

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Sign returns the X-Identity of a user, valid until now plus ttl.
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

## Le module de la passerelle

Le module lit `Authorization: Bearer`, demande à `iam` à qui est le jeton, signe `X-Identity` et passe la
demande au service. Sans jeton ou avec un jeton inconnu, le service n'est jamais atteint (401). La
passerelle retire toujours l'en-tête `X-Identity` envoyé par le client avant d'ajouter le sien.

```go
// gateway/plugins/auth/plugin.go
// Package gatewayauth is a Traefik middleware that authenticates each request once, at the gateway, and sends
// the service the X-Identity it trusts.
//
// The client's token is opaque: iam answers which user it opens, over RPC (the message FindUserByToken),
// on every request, so a token iam forgot stops at once. The gateway signs `{sub, exp}` with its own secret.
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

// Config is the middleware's settings, from Traefik's dynamic configuration.
type Config struct {
	// Where iam answers its messages over RPC, and the secret every service signs them with.
	Rpc       string `json:"rpc,omitempty"`
	RpcSecret string `json:"rpcSecret,omitempty"`
	// The secret that signs X-Identity, the same in every service (GATEWAY_SECRET).
	GatewaySecret string `json:"gatewaySecret,omitempty"`
	Header        string `json:"header,omitempty"`
	// Seconds an X-Identity lives.
	IdentityTTL int `json:"identityTtl,omitempty"`
	// Seconds the gateway waits for iam.
	RpcTimeout int `json:"rpcTimeout,omitempty"`
}

// CreateConfig gives the defaults.
func CreateConfig() *Config {
	return &Config{Header: "X-Identity", IdentityTTL: 60, RpcTimeout: 3}
}

type auth struct {
	next   http.Handler
	config *Config
	iam    rpc.Client
}

// New builds the middleware.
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
	// The client's own X-Identity is never trusted.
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

Traefik charge le module et ses réglages, puis route : l'inscription et la connexion sont ouvertes, le
reste passe par `auth`. Seules les routes `/{service}/api` sont routées ; les routes d'appel
(`/{service}/rpc/…`) restent à l'intérieur.

```yaml
# gateway/traefik/traefik.yml
# Traefik's static configuration: where clients come in, where the routes are, which plugin loads.
entryPoints:
  web:
    address: ":8000"

providers:
  file:
    # Every file of dynamic/: the routes, the middlewares.
    directory: ./dynamic

experimental:
  localPlugins:
    # gateway/plugins/auth, under plugins-local/src/github.com/acme/gatewayauth
    auth:
      moduleName: github.com/acme/gatewayauth
```

```yaml
# gateway/traefik/dynamic/middlewares.yml
# The middlewares the routers use. `auth` is the plugin of gateway/plugins/auth.
http:
  middlewares:
    auth:
      plugin:
        auth:
          # iam's RPC: the message FindUserByToken, signed with the secret every service shares
          rpc: {{ env "IAM_HOST" | default "http://127.0.0.1:8001" | quote }}
          rpcSecret: {{ env "RPC_SECRET" | quote }}
          gatewaySecret: {{ env "GATEWAY_SECRET" | quote }}
    # a service serves /api/v1/..., without its name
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
# Only the services' /{service}/api routes are routed: the RPC routes ({service}/rpc/…) stay inside.
http:
  routers:
    # Registration and login: no identity yet.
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

`gateway/plugins/auth/go.mod` et `.traefik.yml` déclarent le module (`github.com/acme/gatewayauth`).

## Un événement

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

`id` ne change pas d'un envoi à l'autre : c'est lui qui permet de ne traiter l'événement qu'une fois.

## Le flux Redis

| Élément | Valeur |
|---|---|
| clé du flux | `stream:{stream}`, `{stream}` étant le champ `stream` de l'enveloppe |
| publication | `XADD {clé} * envelope {json}` |
| lecture | un groupe au nom du programme |
| création du groupe | à partir de `0` |
| acquittement | `XACK` après traitement |

## Annoncer des lignes à copier

Un programme peut être le propriétaire d'une copie. Il annonce chaque changement :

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

`source` est la table d'origine, `key` l'identifiant de la ligne et `attributes` les colonnes
copiées. Une suppression s'annonce avec un `deleted_at` parmi les attributs.

## Les réponses gardées

Elles sont dans le Redis commun, en JSON, sous la clé choisie par le client précédée de
`RPC_CACHE_PREFIX`. Un programme qui modifie la donnée les efface :

```
GET iam:user:42   →   {"id":42,"name":"Ada"}
DEL iam:user:42
```
