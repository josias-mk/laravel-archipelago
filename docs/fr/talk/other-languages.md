# Programmes dans d'autres langages

À la fin de cette page, `iam` délivre un jeton à la connexion et le reconnaît, et la passerelle, un
module Traefik écrit en Go, l'interroge et signe l'identité que les services acceptent.

Tout ce qui voyage entre les services est du JSON. Un programme en Go ou en Node prend part au
système sans bibliothèque Rust, en respectant les formats de cette page.

## iam délivre le jeton

À la connexion d'Ada, l'action d'`iam` génère un jeton et renvoie ce jeton au client. La table
`access_tokens` conserve seulement son empreinte SHA-256, l'identifiant d'Ada et la date d'expiration.
Le code de génération et cette table appartiennent à l'application `iam`.

Laravel Rust fournit `request.bearer_token()` pour lire le jeton d'une demande. Le contrat
`RequestGuard` permet d'écrire le contrôle qui retrouve l'utilisateur de cette demande. La passerelle
de l'exemple lit le jeton, demande à `iam` l'utilisateur associé et signe l'identité transmise aux
autres applications.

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

## iam reconnaît le jeton

La passerelle demande à `iam` quel utilisateur possède le jeton, par le message `FindUserByToken`. La réponse est
l'identifiant de l'utilisateur, ou rien (404) quand le jeton est inconnu ou périmé :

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

`iam` déclare ces deux fichiers dans `src/rpc/mod.rs` (`pub mod find_user_by_token;`) et `common` dans
`src/iam/rpc/mod.rs`, comme [`Grants`](/fr/talk/calls#iam-repond).

## Appeler un service

La passerelle signe son appel comme les services signent les leurs ([appels en HTTP](/fr/reference/rpc-http)).
En Go, l'appel entier tient dans un paquet :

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

## Signer l'identité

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

## Le module de la passerelle

Le greffon d'authentification lit le jeton dans `Authorization: Bearer`, demande à `iam` l'utilisateur
associé et signe `X-Identity` avant de transmettre la demande. Sans jeton ou avec un jeton inconnu,
le greffon répond 401 avant de joindre l'application visée. Le greffon retire l'en-tête `X-Identity`
envoyé par le client avant d'ajouter l'identité signée.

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

Traefik charge le module et ses réglages, puis route : l'inscription et la connexion sont ouvertes, le
reste passe par `auth`. Seules les routes `/{service}/api` sont routées ; les routes d'appel
(`/{service}/rpc/…`) restent à l'intérieur.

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

L'identifiant `id` reste le même quand le publisher réessaie l'envoi de cet événement. Le consumer,
qui reçoit les événements et lance les fonctions de traitement, utilise cet identifiant pour
reconnaître une nouvelle livraison et retrouver les traitements déjà enregistrés.

`headers` porte `traceparent` et `tracestate` (format W3C Trace Context) quand le service qui annonce
trace. Avec l'intercepteur `PropagateContext`, il porte aussi une clé `context.<nom>` par valeur du
contexte, dont la valeur est un texte JSON : `"context.locale": "\"fr\""`. Un programme écrit dans un
autre langage décode ce texte pour lire la valeur, et l'encode en JSON pour en envoyer une.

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

Les réponses conservées sont stockées dans le Redis commun, en JSON. La fonction qui envoie l'appel
choisit une clé ; le paquet ajoute la valeur de `RPC_CACHE_PREFIX` au début de cette clé. Une action
qui modifie la donnée efface la réponse correspondante pour forcer une nouvelle lecture :

```
GET iam:user:42   →   {"id":42,"name":"Ada"}
DEL iam:user:42
```
