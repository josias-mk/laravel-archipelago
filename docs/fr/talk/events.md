# Publier et traiter des événements

À la fin de cette page, une inscription dans `iam` est annoncée, et `analytics` la compte.

```
iam : écrit l'utilisateur et annonce UserRegistered ──► flux ─┬─► notifications
        (une seule transaction)                               └─► analytics
```

`iam` ne sait pas qui écoute. Ajouter un service qui réagit à une inscription ne demande aucun
changement chez lui.

## Le contrat

```rust
// common/src/iam/events/mod.rs
mod user_registered;

pub use user_registered::UserRegistered;
```

```rust
// common/src/iam/events/user_registered.rs
use laravel_microservice::stream::Event;
use serde::{Deserialize, Serialize};

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "iam.user.registered", reliable_publish)]
pub struct UserRegistered {
    pub id: i64,
}
```

L'événement ne porte que l'identifiant. Un service qui a besoin du nom ou de l'adresse les lit dans
sa [copie](/fr/talk/copies), tenue à jour, au lieu de les recopier depuis un événement qui peut être
traité longtemps après.

`reliable_publish` le garde en base avant l'envoi, pour qu'aucune inscription ne se perde : `iam`
met donc `EVENT_STREAM_RELIABLE_PUBLISH=true` dans son `.env`
([ce que le paquet garantit](#ce-que-le-paquet-garantit)).

## iam annonce

L'inscription est une action, appelée par le contrôleur :

```rust
// services/iam/src/actions/register_user.rs
use common::iam::events::UserRegistered;
use laravel::context;
use laravel::db;
use laravel::model::create;
use laravel_microservice::stream::Event;

use crate::http::handlers::auth::RegisterRequest;
use crate::models::User;

pub async fn register_user(request: &RegisterRequest) -> laravel::Result<User> {
    let name = request.name.as_str();
    let email = request.email.as_str();
    let password = request.password.as_str();
    // posée par set_locale à l'arrivée de la demande
    let locale = context::get::<String>("locale").unwrap_or_else(|| "en".to_owned());
    let locale = locale.as_str();

    db::transaction(async |_tx| {
        let user = create!(User { name, email, password, locale }).await?;

        UserRegistered { id: user.id }.emit().await?;

        Ok(user)
    })
    .await
}
```

```rust
// services/iam/src/actions/mod.rs
pub mod register_user;
```

La langue d'Ada est notée par le middleware `set_locale` de [`common`](/fr/talk/common#ce-que-foundation-ajoute)
et gardée avec elle, pour que son mail de bienvenue parte dans cette langue :

```rust
// services/iam/database/migrations/2026_12_03_000000_add_locale_to_users_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .alter("users", |table| {
            table.string("locale").default("en");
        })
        .await
}
```

```rust
// services/iam/src/lib.rs, avec les autres modules
pub mod actions;
```

```rust
// services/iam/src/http/handlers/auth.rs
use laravel::hash::Password;
use laravel::prelude::*;
use serde::Serialize;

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
```

```rust
// services/iam/src/http/handlers/mod.rs, avec les autres modules
pub mod auth;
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
}
```

L'événement ne part qu'une fois la transaction validée, et jamais si elle est annulée, comme un
événement de Laravel Rust attend la validation avant ses `#[listener]`. Hors d'une transaction,
il part tout de suite : ce qui a été écrit avant `emit` l'est déjà.

## analytics compte

```rust
// services/analytics/database/migrations/2026_12_02_000000_create_signups_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("signups", |table| {
            table.id();
            table.big_integer("user_id").unique();
            table.timestamps();
        })
        .await
}
```

```rust
// services/analytics/src/models/signup.rs
use laravel::model::model;
use laravel::time::Timestamp;

#[model]
pub struct Signup {
    pub id: i64,
    pub user_id: i64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

```rust
// services/analytics/src/models/mod.rs, avec les autres modèles
mod signup;

pub use signup::Signup;
```

```rust
// services/analytics/src/handlers/mod.rs
mod record_signup;
```

```rust
// services/analytics/src/handlers/record_signup.rs
use common::iam::events::UserRegistered;
use laravel::model::create;
use laravel_microservice::stream::stream_handler;

use crate::models::Signup;

// une inscription ne doit pas être comptée deux fois
#[stream_handler(handle_once)]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    // relue après l'oubli de handle_once (7 jours), la ligne existe déjà
    Signup::first_or_create(Signup::user_id.eq(event.id), create!(Signup { .. })).await?;

    Ok(())
}
```

```rust
// services/analytics/src/lib.rs, avec les autres modules
pub mod handlers;
```

La marque [`handle_once`](#ce-que-le-paquet-garantit) demande `EVENT_STREAM_HANDLE_ONCE=true` dans
le service. La fonction est reliée à l'événement par le type de son argument. Elle peut aussi demander des
services avec `Inject<T>`, comme un `#[listener]`. Comme eux, les fonctions de la bibliothèque `app`
du service sont trouvées toutes seules ; une autre bibliothèque ajoute les siennes avec
`app.stream().discover(env!("CARGO_CRATE_NAME"))` dans son fournisseur.

Le contrôleur lit ce qu'`analytics` a compté, pour un utilisateur qui en a la
[permission](/fr/talk/calls#analytics-verifie-l-identite-et-la-permission) :

```rust
// services/analytics/src/http/handlers/metrics.rs
use common::iam::shadows::UserShadow;
use laravel::prelude::*;
use serde::Serialize;

use crate::models::Signup;
use crate::policies::signup::SignupPolicy;

#[derive(Serialize)]
pub struct Metrics {
    pub signups: u64,
}

pub async fn show(user: Authenticated<UserShadow>) -> laravel::Result<Json<Metrics>> {
    user.authorize(SignupPolicy::view_any, ()).await?;

    let signups = Signup::query().count().await?;

    Ok(Json(Metrics { signups }))
}
```

```rust
// services/analytics/src/http/handlers/mod.rs, avec les autres modules
pub mod metrics;
```

## Lancer le consommateur

Les événements sont lus par un processus à part, comme les jobs le sont par `queue:work` :

```shell
# en développement
laravel stream:consume
# en production, avec le binaire du service
./analytics stream:consume
```

Chaque service garde sa propre position dans le flux. Un service arrêté ou en retard reprend où il
en était, sans retenir les autres. Ce que font plusieurs consommateurs d'un même service dépend du
pilote : avec Redis, ils se partagent les événements et l'ordre n'est plus garanti.

## Ce que le paquet garantit

**Un événement part après la validation de la transaction, jamais si elle est annulée.** Un événement
qui porte `reliable_publish` est aussi gardé en base, ce qui permet de le renvoyer après une panne.

Le réglage est double, comme `handle_once` : l'événement porte la marque, et le service met
`EVENT_STREAM_RELIABLE_PUBLISH=true` (désactivé par défaut), ce qui crée la table `event_stream_publications`.
Un événement sans la marque n'y est jamais écrit : il est perdu si le processus s'arrête, ou si Redis
ne répond pas, entre la validation et l'envoi. Un événement marqué, émis par un service dont la variable
est fausse, fait échouer `emit()` : il se croirait protégé sans l'être.

Un événement marqué est écrit dans `event_stream_publications`, dans la même transaction que les données,
avec `published_at` vide. Une fois l'événement envoyé, `published_at` et `stream_id` (l'identifiant de
l'entrée dans Redis) sont remplis :

| Après la validation | La ligne | Pour le renvoyer |
|---|---|---|
| envoi réussi | `published_at` et `stream_id` remplis | inutile |
| envoi raté | `published_at` vide, `attempts` et `last_error` à jour | `stream:retry --publications` |
| processus arrêté avant l'envoi | `published_at` vide | `stream:retry --publications` |

Toute ligne dont `published_at` est vide est un envoi à refaire : `stream:failed --publications` les
liste. Si le processus s'arrête entre l'envoi et la mise à jour de la ligne, l'événement repart une
seconde fois avec le même `id` dans son enveloppe : un handler `handle_once` l'ignore, les autres
doivent supporter de le recevoir deux fois. Quand seul le dernier état compte, un ancien événement
renvoyé peut écraser une valeur plus récente.

Les lignes publiées restent : `stream:prune-publications` retire les anciennes. Le paquet ne planifie
[aucune de ces commandes](/fr/run/streams#planifier).

**Traiter une seule fois, à la demande.** Le flux peut livrer deux fois le même événement après un
arrêt. Un handler marqué `#[stream_handler(handle_once)]` ne le traite qu'une fois : le paquet ouvre
une transaction autour de lui et y écrit une ligne dans `event_stream_consumptions`. À la seconde livraison,
la ligne existe et le handler n'est pas appelé. S'il échoue, la ligne est annulée avec le reste.

La marque demande `EVENT_STREAM_HANDLE_ONCE=true`. Elle couvre ce que le handler écrit dans sa base,
et les jobs qu'il met en file, qui attendent la validation. Elle ne couvre pas un appel à un autre
service. Un handler sans la marque doit supporter de recevoir deux fois le même événement.

**Un handler qui échoue** bloque le flux, abandonne l'événement ou le met de côté pour le relancer
seul, [selon votre choix](/fr/run/streams#un-handler-qui-echoue).

**L'ordre est celui des envois.** Les événements d'une même transaction partent dans l'ordre où ils
ont été émis. Entre deux demandes simultanées, rien n'est garanti.

## Traiter en tâche de fond

Un traitement long retient les événements suivants. Confiez-le à la file du service :

```rust
// services/analytics/src/handlers/record_signup.rs
use common::iam::events::UserRegistered;
use laravel::model::create;
use laravel_microservice::stream::stream_handler;

use crate::models::Signup;

#[stream_handler(handle_once, queued, tries = 3)]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    Signup::first_or_create(Signup::user_id.eq(event.id), create!(Signup { .. })).await?;

    Ok(())
}
```

Les options sont celles de `#[listener(queued)]`, et un `queue:work` doit tourner. Une tâche de fond
peut s'exécuter dans le désordre : ne l'utilisez pas quand l'ordre compte.

## Faire évoluer un événement

Quand `iam` change la forme d'un événement, `analytics` n'est pas forcément redéployé, et le flux
contient encore des événements écrits sous l'ancienne forme. La version dit à qui lit quelle forme il
a devant lui.

- **Vous ajoutez un champ facultatif.** Tout le monde sait encore lire l'événement : la version ne
  change pas.
- **Vous renommez un champ, le retirez ou changez son sens.** Un service déjà déployé ne sait plus le
  lire : passez à la version suivante et écrivez comment convertir l'ancienne forme.

Ici la version 2 renomme `id` en `user_id` :

```rust
// common/src/iam/events/user_registered.rs
use laravel_microservice::stream::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "iam.user.registered", version = 2, upcast = upcast)]
pub struct UserRegistered {
    pub user_id: i64,
}

// la version 1 appelait ce champ `id`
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

Vos fonctions ne reçoivent que la forme actuelle. Déployez les services qui écoutent avant `iam` :
un service qui reçoit une version plus récente que la sienne ne traite rien, et l'événement attend
son déploiement.

## Choisir les destinataires

Par défaut, tout service qui a une fonction pour l'événement le traite. Pour n'en viser que certains,
par exemple lors d'une reprise, l'action d'`iam` remplace `emit` par `emit_to` :

```rust
// services/iam/src/actions/register_user.rs
use common::iam::events::UserRegistered;
use laravel::context;
use laravel::db;
use laravel::model::create;
use laravel_microservice::stream::Event;

use crate::http::handlers::auth::RegisterRequest;
use crate::models::User;

pub async fn register_user(request: &RegisterRequest) -> laravel::Result<User> {
    let name = request.name.as_str();
    let email = request.email.as_str();
    let password = request.password.as_str();
    // posée par set_locale à l'arrivée de la demande
    let locale = context::get::<String>("locale").unwrap_or_else(|| "en".to_owned());
    let locale = locale.as_str();

    db::transaction(async |_tx| {
        let user = create!(User { name, email, password, locale }).await?;

        UserRegistered { id: user.id }.emit_to(["analytics"]).await?;

        Ok(user)
    })
    .await
}
```

## La trace d'une demande

La trace d'une demande suit ses appels et ses événements jusqu'aux autres services, sans rien à
écrire. Laravel Rust la fait passer d'une requête HTTP à l'autre ; le paquet la met dans les en-têtes
de chaque enveloppe et de chaque appel, et la reprend à l'arrivée. L'inscription d'Ada, son mail de
bienvenue et son comptage apparaissent ainsi dans une seule trace de votre outil de suivi.

Le format d'un événement sur le réseau est dans
[Autres langages](/fr/talk/other-languages#un-evenement).
