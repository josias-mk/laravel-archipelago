# Appeler un autre service

À la fin de cette page, `analytics` ne montre ses chiffres qu'à un utilisateur qui en a la permission.

La passerelle transmet l'identité d'Ada dans l'en-tête signé `X-Identity`. Le contrôle d'identité
d'`analytics` retrouve Ada dans la [copie locale des utilisateurs](/fr/talk/copies). La politique de
lecture des statistiques demande ensuite les permissions d'Ada à `iam`, où sont conservés les rôles.

```
passerelle            analytics                                   iam
    │ GET /api/v1/metrics  │                                       │
    │ avec X-Identity      │                                       │
    ├─────────────────────►│ vérifie la signature, trouve Ada      │
    │                      │ dans sa copie                         │
    │                      │ POST /iam/rpc/1/grants  (signé)       │
    │                      ├──────────────────────────────────────►│ les permissions de 42
    │                      │◄──────────────────────────────────────┤ ["analytics.signups.read"]
    │◄─────────────────────┤ {"signups":12}                        │
```

## Le contrat

Le message `Grants` contient l'identifiant de l'utilisateur dont on demande les permissions. Le paquet
vérifie les règles du message avant l'envoi : ici, l'identifiant doit être supérieur ou égal à 1.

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

La réponse est la liste des noms de permissions, comme `["analytics.signups.read"]`.

`IamClient` regroupe les fonctions communes qui interrogent `iam`. La fonction `grants` envoie le
message et conserve la liste de permissions pour les appels suivants. La fonction `forget_grants`
efface cette liste après un changement de rôles. Le choix de conservation reste ainsi dans le code
partagé d'`iam`, au lieu d'être répété chez chaque appelant :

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

## iam répond

Un utilisateur a des rôles, et un rôle a des permissions. Le schéma utilise cinq tables, avec les deux
tables qui relient utilisateurs, rôles et permissions :

```
users ──< role_user >── roles ──< permission_role >── permissions
 42          (2, 42)    2 « analyste »    (1, 2)       1 « analytics.signups.read »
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

Une fonction marquée `#[answers]` répond au message qu'elle reçoit. Le paquet sert la route.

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

Un utilisateur sans rôle reçoit une liste vide : il n'a aucune permission.

## analytics vérifie l'identité et la permission

La passerelle signe `X-Identity` avec un secret qu'elle partage avec les services. Tous les services
le vérifient de la même façon : la vérification est écrite une fois, dans `common/src/foundation`
(déclaré dans [la bibliothèque `common`](/fr/talk/common#la-bibliotheque)).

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

Le secret de la passerelle est un réglage commun :

```rust
// common/src/foundation/config.rs
use laravel::config::Section;

#[derive(Clone, Section)]
pub struct Gateway {
    #[env("GATEWAY_SECRET", required)]
    pub secret: String,
}
```

`TrustedIdentity` est le contrôle d'authentification qui fournit à Laravel Rust l'utilisateur de la
demande. Ce contrôle vérifie la signature de `X-Identity`, puis cherche l'utilisateur dans la copie
locale. Laravel Rust appelle ce type de contrôle un `RequestGuard`. Le fournisseur
`FoundationServiceProvider` enregistre le code de `common` pour que Laravel Rust trouve
`TrustedIdentity` ([Ce que foundation ajoute](/fr/talk/common#ce-que-foundation-ajoute)).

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

Une politique décide si l'utilisateur peut effectuer une action. Pour la lecture des statistiques,
la règle autorise Ada quand la liste renvoyée par `iam` contient la permission de lecture. La fonction
commune suivante applique cette vérification aux permissions demandées par chaque politique :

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

Chaque service publie dans `common` les permissions qu'il vérifie, pour qu'`iam` puisse les donner
aux rôles :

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

La route protégée mène au contrôleur des [statistiques par heure](/fr/talk/events#analytics-calcule-ses-statistiques-par-heure),
qui vérifie la permission avec `user.authorize(SignupPolicy::view_any, ())` :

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

Le secret se règle par `GATEWAY_SECRET`, dans le [`.env`](/fr/understand/service#l-environnement)
de chaque service.

## Ce que ça donne

| Demande à `analytics` | Réponse |
|---|---|
| identité valide, permission tenue | 200 |
| sans `X-Identity`, faux ou périmé | 401, rien ne part vers `iam` |
| utilisateur absent de la copie | 401, rien ne part vers `iam` |
| permission absente | 403 |
| `iam` arrêté, réponse déjà gardée | 200 |
| `iam` arrêté, rien de gardé | 503 |

## Garder une réponse

`.remember(clé, durée)` conserve une réponse sous la clé fournie jusqu'à l'expiration de la durée ou
son effacement. Par défaut, le stockage est le Redis commun. Pour `Grants`, les demandes suivantes
d'Ada réutilisent la liste conservée sans appeler `iam`. Une absence de réponse (`None`) n'est pas
conservée. Une liste vide est conservée : Ada reste sans permission jusqu'à l'expiration ou
l'effacement de cette réponse.

Quand la durée de validité est dans la réponse elle-même, comme l'échéance d'un jeton, utilisez
`.remember_until(clé, durée)` : `durée` est une fonction qui lit la réponse et rend le temps pendant
lequel la garder. Une durée nulle ne garde rien, et l'appel répond « rien ».

Gardez ce qui est lu souvent et change rarement. Ne gardez pas ce qui doit être exact à chaque
demande : un jeton qu'on vient de révoquer doit cesser de fonctionner immédiatement.

Dans cet exemple, le code appelant `IamClient::grants` écrit la réponse dans le Redis partagé.
L'action `assign_role`, chez `iam`, sait quand les rôles d'Ada changent : cette action efface la
réponse devenue périmée. Au prochain appel de `grants`, l'appelant redemande les permissions à `iam`
et conserve la nouvelle réponse.

La méthode `IamClient::forget_grants` utilise le même calcul de clé que `IamClient::grants` ; le
placement dans le client évite de répéter ce calcul. L'effacement reste déclenché par l'action
d'attribution du rôle, pas par les applications qui consultent les permissions. Ce mécanisme repose
sur le Redis partagé : effacer un cache en mémoire chez `iam` ne supprimerait pas la réponse gardée
en mémoire chez un appelant.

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

Retirer un rôle fait de même. Quand les permissions d'un rôle changent, `iam` appelle
`IamClient::forget_grants` pour chaque utilisateur de ce rôle, lu dans `role_user`.

## Changer un message

`iam` et `analytics` ne sont pas déployés au même instant. Un champ facultatif en plus ne gêne
personne : les anciens appelants ne l'envoient pas et la version reste la même. Si vous ajoutez un
champ obligatoire, en renommez ou en retirez un, ou changez son sens, un appelant déjà déployé
enverrait une question qu'`iam` ne comprend plus. Écrivez alors une nouvelle version à côté de
l'ancienne. Ici, la version 2 ne demande que les permissions d'un service :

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

`name = "grants"` garde l'adresse de la première version : sans lui, elle serait tirée du nom de la
structure, `grants-v2`. La version 1 répond à `POST /iam/rpc/1/grants`, la version 2 à
`POST /iam/rpc/2/grants`.

`iam` répond aux deux, avec une fonction `#[answers]` chacune, tant que des appelants utilisent la
première. Déployez `iam` d'abord, les appelants ensuite.

## Quand ça échoue

| Situation | Ce que reçoit l'appelant |
|---|---|
| le message ne passe pas ses règles | 422, avant tout envoi |
| pas de réponse en 2 secondes | 503 |
| plusieurs échecs d'affilée | 503 immédiat |
| message ou version inconnus d'`iam` | 500 |
| secrets différents | 500 |
| `IAM_HOST` absent | le service ne démarre pas |

Un appel n'est jamais relancé automatiquement : si la première tentative a abouti chez `iam` sans que
la réponse revienne, la relancer exécuterait l'action deux fois.

## Les intercepteurs

Un intercepteur ajoute un contrôle ou une modification à un appel. Au départ, un intercepteur peut
modifier les en-têtes. À l'arrivée, `RetryGuard` peut refuser un appel déjà reçu avant l'exécution de
la fonction `#[answers]`. Chaque application active ses propres intercepteurs ; le paquet fournit
le nom du destinataire, le message, la version, le contenu et les en-têtes.

### Refuser un appel déjà reçu

Chaque appel est signé, et refusé quand sa signature a plus de `RPC_HTTP_SIGNATURE_TTL`. Pendant ce délai,
quelqu'un qui a copié un appel sur le réseau interne peut le renvoyer tel quel : sa signature est
encore bonne. Pour `Grants`, ce n'est qu'une lecture de plus. Pour un appel qui change des données,
l'action serait exécutée deux fois.

Le paquet met dans les en-têtes de chaque appel qui part un identifiant tiré au hasard, `call-id`,
signé avec le reste. L'intercepteur `RetryGuard`, fourni par le paquet, refuse un appel dont il a
déjà vu l'identifiant :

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

`RetryGuard` garde l'identifiant de chaque appel reçu dans le cache du service. Ce cache doit être
commun à toutes les instances du service : réglez `CACHE_STORE=database` ou `redis`. Avec `memory`, la
valeur par défaut, chaque instance a son propre cache, et un appel copié puis renvoyé à une autre
instance passe. `RetryGuard` consulte ce cache à chaque appel reçu et n'est pas actif par défaut.
Activez `RetryGuard` pour les réponses dont une seconde exécution ne doit pas être acceptée.

Pour toutes les réponses d'`iam` :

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

Pour cette seule réponse, une liste vide n'ajoute aucun intercepteur ; les intercepteurs globaux du service restent actifs :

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

### Transmettre le contexte

Dans l'exemple, le middleware `set_locale` d'`analytics` range la langue de l'utilisateur dans le
contexte Laravel : `context::add("locale", "fr")`. Chaque ligne de journal d'`analytics` porte alors
`locale=fr`. Quand `analytics` appelle `iam` avec `Grants`, le contexte d'`iam` ne contient pas
cette langue : la réponse s'exécute dans le contexte d'`iam`, pas dans celui de l'appelant.

L'intercepteur `PropagateContext`, fourni par le paquet, fait ce que Laravel fait pour un job mis en
file : l'appel emporte les valeurs du contexte de l'appelant. Au départ, `PropagateContext` ajoute
chaque valeur écrite avec `context::add` aux en-têtes de l'appel, sous la clé `context.<nom>`. À
l'arrivée, `PropagateContext` range ces valeurs dans le contexte du service appelé, avant la
fonction `#[answers]`.

```
analytics                                iam
context::add("locale", "fr")
rpc::send(Grants { user_id: 42 })
  PropagateContext, au départ  ──────▶   PropagateContext, à l'arrivée
  {"call-id": "…",                         context::add("locale", "fr")
   "context.locale": "\"fr\""}             grants : context::get("locale") vaut "fr"
                                           journaux d'iam : locale=fr
```

Les valeurs écrites avec `context::add_hidden` restent dans le service. `PropagateContext` n'est pas
actif par défaut : chaque service l'active pour tout le service, celui qui appelle comme celui qui
répond. Un intercepteur placé sur une seule réponse, avec `#[answers(interceptors = [...])]`, ne
s'exécute qu'à l'arrivée et ne transmettrait rien au départ.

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

Chaque valeur `context.*` est un texte JSON, signé avec le reste de `X-Rpc-Context` : une valeur
modifiée en route fait refuser l'appel. Un objet passe comme un texte ou un nombre. Un client écrit
dans un autre langage encode chaque valeur en JSON pour l'envoyer et la décode pour la lire, par
exemple en Go :

```go
// Send the caller's locale with the call.
locale, _ := json.Marshal("fr")
context := map[string]string{"call-id": id, "context.locale": string(locale)}
```

## En production

`iam` reçoit les appels sur `RPC_HTTP_HOST` et `RPC_HTTP_PORT`, séparés de l'adresse de son serveur
web : placez `RPC_HTTP_HOST` sur l'interface du réseau interne
([le serveur des appels internes](/fr/reference/rpc-http#serveur-des-appels-internes)).
`analytics` règle alors `IAM_HOST` avec l'adresse interne d'`iam`, comme `http://10.0.0.5:9001`.

En production, le serveur web de Laravel Rust refuse une requête dont l'en-tête `Host` n'est pas
l'hôte de son `APP_URL`. Le serveur d'appels ne lit pas cet en-tête : seule la signature décide si un
appel est accepté.

Le format exact d'un appel est dans [Appels en HTTP](/fr/reference/rpc-http#sur-le-fil).
