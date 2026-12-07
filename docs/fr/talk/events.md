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
#[event(name = "iam.user.registered")]
pub struct UserRegistered {
    pub id: i64,
}
```

L'événement ne porte que l'identifiant. Un service qui a besoin du nom ou de l'adresse les lit dans
sa [copie](/fr/talk/copies), tenue à jour, au lieu de les recopier depuis un événement qui peut être
traité longtemps après.

Par défaut, l'événement est écrit en base avec l'inscription, puis envoyé juste après le commit : aucune
inscription ne se perd ([ce que le paquet garantit](#ce-que-le-paquet-garantit)).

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

## analytics note chaque inscription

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

// une seconde livraison d'Ada trouve sa ligne et n'en écrit pas d'autre
#[stream_handler]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    Signup::first_or_create(Signup::user_id.eq(event.id), create!(Signup { .. })).await?;

    Ok(())
}
```

```rust
// services/analytics/src/lib.rs, avec les autres modules
pub mod handlers;
```

La fonction est reliée à l'événement par le type de son argument. Elle peut aussi demander des
services avec `Inject<T>`, comme un `#[listener]`. Comme eux, les fonctions de la bibliothèque `app`
du service sont trouvées toutes seules ; une autre bibliothèque ajoute les siennes avec
`config.section_mut::<Microservice>().discover(env!("CARGO_CRATE_NAME"))` dans la fonction `config`
de son fournisseur.

Le contrôleur lit ce qu'`analytics` a noté, pour un utilisateur qui en a la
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

**Un événement part après le commit de la transaction, jamais si elle est annulée, et ne se perd
pas.** C'est le rôle du publisher, choisi par `EVENT_STREAM_PUBLISHER_DRIVER`. Les données et
l'événement doivent être écrits ensemble : sinon une inscription peut exister sans jamais être
annoncée, ou être annoncée sans exister.

**`outbox` (défaut)** suit le motif *transactional outbox* : `emit()` écrit l'événement dans la table
`event_stream_publications` (l'outbox), dans la même transaction que les données, et le processus qui
l'a écrit l'envoie juste après le commit, comme NServiceBus et Wolverine. La ligne ne dit que qui tient
l'événement : tant que ce processus vit, il le renvoie lui-même ; s'il meurt, `stream:publish` le
reprend.

```
iam : transaction { INSERT users (Ada) ; INSERT event_stream_publications (Ada, tenue par iam) } → COMMIT
iam, juste après le commit : Ada rejoint la file de son flux, en mémoire
  envoie la file dans l'ordre de `id`, jusqu'à EVENT_STREAM_PUBLISHER_OUTBOX_PUSH_SIZE (100) à la fois
  envoyés      → published_at, stream_position (la place donnée par le serveur), en une écriture
  premier raté → ceux qui le suivent restent derrière lui ; nouvel essai après les attentes de
                 EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES ; iam prolonge sa tenue à chaque essai
iam meurt : sa tenue n'est plus prolongée, et finit au plus 2 × EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT
stream:publish : prend les lignes dont la tenue est finie, flux par flux, et les envoie de la même façon ;
  sans rien à reprendre, pause de EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME (3 s)
```

Un événement part donc juste après son commit, quelle que soit la base. Plusieurs `stream:publish`
peuvent tourner, sur plusieurs machines : un seul reprend un flux donné à la fois. Celui qui le tient
est noté dans la base de l'outbox (table `event_stream_publication_relays`), ou dans Redis avec
`EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER=redis`. Un lot qui n'a pas de réponse du serveur en
`EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT` (30 s) compte comme raté.

L'ordre d'un flux est gardé dans un même processus : un événement raté retient ceux que ce processus a
émis après lui. Deux processus qui émettent dans le même flux envoient chacun le leur.

`outbox`, sa commande et ses tables viennent de la bibliothèque
`laravel-microservice-stream-publisher-outbox` : le service ajoute
[son fournisseur](/fr/understand/service#les-fournisseurs), et `migrate` crée ses tables.

Si `stream:publish` ne tourne pas, ce qu'un processus mort a laissé ne part pas : `stream:monitor`
l'affiche dans les publications en attente. Si un processus s'arrête entre l'envoi et la mise à jour de
la ligne, l'événement repart une seconde fois avec le même `id` dans son enveloppe : un handler
`handle_once` l'ignore, les autres doivent supporter de le recevoir deux fois.

**`direct`** envoie l'événement juste après le commit, sans outbox, comme laravel-streamer. Il ne
demande ni table, ni `stream:publish`. Mais si le processus s'arrête ou si le transport ne répond pas
entre le commit et l'envoi, l'événement est perdu : Laravel Rust garde ses rappels après commit en
mémoire.

Un autre publisher se branche par une bibliothèque : voir [écrire un pilote](/fr/extend/driver).

Les lignes envoyées restent : `stream:prune-publications` retire celles de plus de 7 jours. Le paquet ne
planifie [aucune commande](/fr/run/streams#planifier).

**Traiter une seule fois, à la demande.** Le flux peut livrer deux fois le même événement après un
arrêt. Un handler marqué `#[stream_handler(handle_once)]` ne le traite qu'une fois. Comment, cela
dépend du consumer choisi par `EVENT_STREAM_CONSUMER_DRIVER` :

- **`direct`** (le défaut) demande au transport, avant le handler, si celui-ci a déjà réussi sur cet
  événement ; sinon il le lance, puis fait garder la réussite par le transport pendant 7 jours. Avec
  Redis, c'est la clé `stream:{stream}:{service}:consumptions:{event_id}:{handler}`.
- **`inbox`** écrit l'événement dans sa table à l'arrivée, et passe la ligne à faite dans la transaction
  du handler : chaque handler n'est traité qu'une fois, sans marque.

```
consumer direct          handler send_welcome        transport Redis
 │── pull ────────────────────────────────────────────►│
 │◄── Ada ─────────────────────────────────────────────│
 │── was_handled(Ada, send_welcome) ──────────────────►│ non
 │── send_welcome(Ada) ──►│ mail envoyé
 │── record_handled(Ada, send_welcome, 7 jours) ──────►│
 │── acknowledge(Ada) ────────────────────────────────►│

Ada revient, livrée une seconde fois
 │── was_handled(Ada, send_welcome) ──────────────────►│ oui : send_welcome n'est pas lancé
```

C'est le cas de [`send_welcome`](/fr/talk/copies#notifications-ecrit-au-nouvel-inscrit) de `notifications` :
sa table `notifications` accepte une seconde ligne pour Ada, et une seconde livraison enverrait un second
mail. Avec la marque, la seconde livraison est écartée. `record_signup` n'en a pas besoin : sa table refuse
une seconde ligne pour Ada.

Avec `direct`, la réussite est gardée juste après le handler, hors de sa transaction : un arrêt entre
la fin du handler et cette écriture laisse le handler repartir à la livraison suivante. Un handler sans
la marque doit supporter de recevoir deux fois le même événement.

**Un handler qui échoue** bloque le flux, abandonne l'événement ou le met de côté pour le relancer
seul, [selon votre choix](/fr/run/streams#un-handler-qui-echoue).

**L'ordre est celui des envois.** Les événements d'une même transaction partent dans l'ordre où ils
ont été émis. Entre deux demandes simultanées, rien n'est garanti.

## Les intercepteurs

Un intercepteur entoure un événement à quatre moments : deux chez le service qui émet, deux chez celui
qui reçoit. Chaque méthode fait passer la suite par `next.run()`, et peut agir avant et après.

```
iam                                                      analytics
 emit(Ada) ─► [emitting] ─► publisher                     consumer ─► [receiving] ─────────────────────┐
                               │ outbox                     pull(Ada)                                   │
 stream:publish ─► [publishing] ─► transport ─► flux ───────►  ├─► [handling] ─► record_signup(Ada)    │
                                                               └─► acknowledge(Ada) ◄───────────────────┘
```

| Méthode | Chez qui | Autour de |
|---|---|---|
| `emitting` | l'émetteur, dans sa requête | `emit()` ; l'enveloppe peut changer avant de continuer |
| `publishing` | l'émetteur | l'envoi d'un lot au transport |
| `receiving` | le récepteur | un événement, du `pull` à sa confirmation |
| `handling` | le récepteur | chaque essai de chaque handler |

`analytics` mesure le temps de chaque traitement, pour en suivre la moyenne :

```rust
// services/analytics/src/interceptors.rs
use std::time::Instant;

use laravel_microservice::stream::{Envelope, HandleNext, StreamInterceptor};

pub struct Timing;

impl StreamInterceptor for Timing {
    async fn handling(&self, envelope: &Envelope, handler: &str, next: HandleNext<'_>) -> laravel::Result<()> {
        let started = Instant::now();
        let handled = next.run().await;
        tracing::info!(
            event = envelope.name.as_str(),
            handler,
            milliseconds = started.elapsed().as_millis() as u64,
            failed = handled.is_err(),
            "event handled"
        );

        handled
    }
}
```

Pour tout le service, avec les intercepteurs des appels :

```rust
// services/analytics/src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_microservice::{MicroserviceServiceProvider, WithInterceptors};

use crate::interceptors::Timing;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(Timing);
            });
        })
}
```

Pour un seul handler, le traitement seulement :
`#[stream_handler(interceptors = [Timing])]`. Ceux du service tournent avant ceux du handler. Avec
`tries`, `handling` tourne à chaque essai. Les intercepteurs tournent aussi avec
[le fake des tests](/fr/run/testing) : `emitting` et `publishing` à l'émission, `receiving` et
`handling` avec `streams::receive`. `handle_once` n'est pas un intercepteur : le consumer s'en charge.

## Traiter en tâche de fond

`stream:consume` traite les événements d'un flux l'un après l'autre : un handler long retient les
suivants. Le handler peut confier son travail à la file du service, par un job de Laravel Rust :

```rust
// services/analytics/src/jobs/record_signup.rs
use laravel::model::create;
use laravel::queue::{Queueable, job};

use crate::models::Signup;

#[derive(Queueable)]
pub struct RecordSignup {
    pub user_id: i64,
}

#[job(tries = 3)]
impl RecordSignup {
    async fn handle(self) -> laravel::Result<()> {
        Signup::first_or_create(Signup::user_id.eq(self.user_id), create!(Signup { .. })).await?;

        Ok(())
    }
}
```

```rust
// services/analytics/src/handlers/record_signup.rs
use common::iam::events::UserRegistered;
use laravel_microservice::stream::stream_handler;

use crate::jobs::RecordSignup;

#[stream_handler]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    RecordSignup { user_id: event.id }.dispatch().await
}
```

```
consumer direct        handler record_signup      file de jobs         queue:work
 │── pull ─► Ada
 │── record_signup(Ada) ─►│── RecordSignup(Ada) ─►│
 │── acknowledge(Ada)     │                        │──────────────────►│ RecordSignup(Ada)
 │── pull ─► Bob, aussitôt
```

Le handler réussit dès que le job est en file : Ada est confirmée, et Bob passe. Le travail suit alors
les règles de la file, pas celles du paquet : ses essais, son délai et `failed_jobs` viennent de
`#[job]`, et `tries`, `on_failure` ou `handle_once` du handler ne le couvrent plus. Les jobs tournent
dans le désordre : gardez dans le handler ce qui doit suivre l'ordre du flux. Un `queue:work` doit
tourner. Le paquet n'a pas d'option `queued` : envoyer le job dans le handler montre ce qui quitte les
règles du flux.

Pour traiter plusieurs événements en même temps sans quitter ces règles, lancez plusieurs
`stream:consume` du service : le transport leur répartit les événements, sans ordre entre eux.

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
