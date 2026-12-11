# Publier et traiter des événements

À la fin de cette page, une inscription dans `iam` déclenche le mail de bienvenue dans
`notifications`. `analytics` calcule les inscriptions par heure depuis sa copie des utilisateurs.

```
iam : écrit l'utilisateur et annonce UserRegistered ──► flux ──► notifications
        (une seule transaction)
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
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "iam.user.registered", version = 2, upcast = upcast)]
pub struct UserRegistered {
    pub user_id: i64,
}

// Version 1 named this field `id`.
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

`version` identifie le format du contenu de l'événement : les champs attendus et leur signification.
Ici, la version 1 utilise `id` et la version 2 utilise `user_id` ; les deux versions sont encodées en
JSON. La fonction `upcast` convertit l'ancien contenu avant le traitement
([faire évoluer un événement](#faire-evoluer-un-evenement)). `UserRegistered` ne porte que
l'identifiant de l'utilisateur. Pour préparer le mail de bienvenue, `send_welcome` lit le nom et
l'adresse dans la [copie des utilisateurs](/fr/talk/copies). Ces valeurs suivent les changements
annoncés par `iam`, au lieu de rester celles d'un ancien événement d'inscription.

Avec l'envoi `outbox`, choisi par défaut, l'action d'inscription écrit l'événement en base dans la
même transaction que l'utilisateur. Le publisher commence l'envoi après validation ; la commande de
reprise peut retrouver un événement non envoyé après un arrêt du processus
([ce que le paquet garantit](#ce-que-le-paquet-garantit)).

## iam annonce

L'inscription est une action, appelée par le contrôleur :

```rust
// services/iam/src/actions/register_user.rs
use common::iam::events::UserRegistered;
use laravel::context;
use laravel::db;
use laravel::model::create;
use laravel_archipelago::stream::Event;

use crate::http::handlers::auth::RegisterRequest;
use crate::models::User;

pub async fn register_user(request: &RegisterRequest) -> laravel::Result<User> {
    let name = request.name.as_str();
    let email = request.email.as_str();
    let password = request.password.as_str();
    // Set by set_locale when the request arrives.
    let locale = context::get::<String>("locale").unwrap_or_else(|| "en".to_owned());
    let locale = locale.as_str();

    db::transaction(async |_tx| {
        let user = create!(User { name, email, password, locale }).await?;

        UserRegistered { user_id: user.id }.emit().await?;

        Ok(user)
    })
    .await
}
```

```rust
// services/iam/src/actions/mod.rs, alongside existing actions
pub mod register_user;
```

La langue d'Ada est notée par le middleware `set_locale` de [`common`](/fr/talk/common#ce-que-foundation-ajoute)
et gardée avec elle, dans la colonne `locale` de la table `users`, pour que son mail de bienvenue
parte dans cette langue :

```rust
// services/iam/database/migrations/2026_12_01_000000_create_users_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("users", |table| {
            table.id();
            table.string("name");
            table.string("email").unique();
            // Locale recorded at registration.
            table.string("locale").default("en");
            table.timestamp("email_verified_at").nullable();
            table.string("password");
            table.remember_token();
            table.timestamps();
        })
        .await
}
```

```rust
// services/iam/src/lib.rs, alongside existing modules
pub mod actions;
```

```rust
// services/iam/src/http/handlers/auth.rs, registration; login is shown in Other Languages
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
// services/iam/src/http/handlers/mod.rs, alongside existing modules
pub mod auth;
```

```rust
// services/iam/src/routes/api.rs, registration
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

```rust
// services/notifications/src/lib.rs, alongside existing modules
pub mod handlers;
```

La fonction est reliée à l'événement par le type de son argument. Elle peut aussi demander des
services avec `Inject<T>`, comme un `#[listener]`. Comme eux, les fonctions de la bibliothèque `app`
du service sont trouvées toutes seules ; une autre bibliothèque ajoute les siennes avec
`config.section_mut::<Archipelago>().discover(env!("CARGO_CRATE_NAME"))` dans la fonction `config`
de son fournisseur.

## analytics calcule ses statistiques par heure

La commande `analytics:compute` recalcule les inscriptions d'hier et d'aujourd'hui depuis les dates
de création de la copie des utilisateurs. La base regroupe les inscriptions par heure et calcule le total des utilisateurs ;
la commande actualise les résultats dans `datasets`. Refaire le calcul remplace les mesures du
passage précédent, sans les additionner de nouveau. Le contrôleur lit uniquement ces résultats.

```rust
// services/analytics/database/migrations/2026_12_02_000002_create_datasets_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("datasets", |table| {
            table.id();
            // One row per hour, containing that hour's measures.
            table.timestamp("bucket").unique();
            table.big_integer("signups_count").default(0);
            table.big_integer("users_total").default(0);
        })
        .await
}
```

```rust
// services/analytics/src/models/dataset.rs
use laravel::model::model;
use laravel::time::Timestamp;

// Registration statistics are computed from the user copy.
#[model]
pub struct Dataset {
    pub id: i64,
    pub bucket: Timestamp,
    pub signups_count: i64,
    pub users_total: i64,
}
```

```rust
// services/analytics/src/actions/compute_datasets.rs
use laravel::db::{self, Driver, sqlx::AssertSqlSafe};
use laravel::time::ToSpan;

pub async fn compute_datasets() -> laravel::Result<usize> {
    let today = laravel::now().in_tz("UTC")?.start_of_day()?;
    let since = today.checked_sub(1.days())?.timestamp();
    let until = today.checked_add(1.days())?.timestamp();
    let connection = db::default_connection()?;
    let (parameters, bucket) = match connection.driver() {
        Driver::Postgres => (
            "SELECT CAST($1 AS timestamptz) AT TIME ZONE 'UTC' AS since, \
             CAST($2 AS timestamptz) AT TIME ZONE 'UTC' AS until",
            "date_trunc('hour', created_at)",
        ),
        Driver::Sqlite => (
            "SELECT ?1 AS since, ?2 AS until",
            "strftime('%Y-%m-%dT%H:00:00.000000000+00:00', created_at)",
        ),
        driver => return Err(laravel::Error::msg(format!("the analytics example does not use {driver}"))),
    };
    let sql = format!(
        "WITH parameters AS ({parameters}),
         counts AS (
             SELECT {bucket} AS bucket, count(*) AS signups_count
             FROM iam_users CROSS JOIN parameters
             WHERE created_at >= parameters.since AND created_at < parameters.until
             GROUP BY 1
         ),
         buckets AS (
             SELECT bucket FROM counts
             UNION
             SELECT bucket FROM datasets CROSS JOIN parameters
             WHERE bucket >= parameters.since AND bucket < parameters.until
         ),
         computed AS (
             SELECT buckets.bucket, coalesce(counts.signups_count, 0) AS signups_count,
                 (SELECT count(*) FROM iam_users CROSS JOIN parameters WHERE created_at < parameters.since)
                 + sum(coalesce(counts.signups_count, 0)) OVER (ORDER BY buckets.bucket) AS users_total
             FROM buckets LEFT JOIN counts ON counts.bucket = buckets.bucket
         )
         INSERT INTO datasets (bucket, signups_count, users_total)
         SELECT bucket, signups_count, users_total FROM computed WHERE true
         ON CONFLICT (bucket) DO UPDATE SET
             signups_count = excluded.signups_count,
             users_total = excluded.users_total"
    );
    let written = connection
        .query(AssertSqlSafe(sql))
        .bind(since)
        .bind(until)
        .statement()
        .await?;

    Ok(usize::try_from(written.rows_affected())?)
}
```

```rust
// services/analytics/src/actions/mod.rs
mod compute_datasets;

pub use compute_datasets::compute_datasets;
```

```rust
// services/analytics/src/console/mod.rs
use laravel::console::{Console, command};
use laravel::schedule::{self, Schedule};

use crate::actions::compute_datasets;

/// Recompute statistics from the user copy.
#[command("analytics:compute")]
pub async fn analytics_compute(console: &mut Console) -> laravel::Result<u8> {
    let buckets = compute_datasets().await?;
    console.success(format!("{buckets} hourly buckets computed."));

    Ok(0)
}

#[schedule::tasks]
fn analytics_maintenance(schedule: &mut Schedule) {
    schedule.command("analytics:compute").hourly();
}
```

La planification tourne avec `./analytics schedule:run`, chaque minute (voir
[déployer](/fr/run/deploying)). Le contrôleur ne lit que les résultats dans `datasets` pour un
utilisateur qui en a la [permission](/fr/talk/calls#analytics-verifie-l-identite-et-la-permission) :

```rust
// services/analytics/src/http/handlers/metrics.rs
use common::iam::shadows::UserShadow;
use laravel::prelude::*;
use serde::Serialize;

use crate::models::Dataset;
use crate::policies::signup::SignupPolicy;

#[derive(Serialize)]
pub struct Hour {
    pub hour: String,
    pub signups: i64,
    pub users_total: i64,
}

#[derive(Serialize)]
pub struct Metrics {
    pub hours: Vec<Hour>,
}

// The controller reads results prepared by analytics:compute.
pub async fn show(user: Authenticated<UserShadow>) -> laravel::Result<Json<Metrics>> {
    user.authorize(SignupPolicy::view_any, ()).await?;

    let hours = Dataset::query()
        .order_by("bucket")
        .get()
        .await?
        .into_iter()
        .map(|dataset| Hour {
            hour: dataset.bucket.to_string(),
            signups: dataset.signups_count,
            users_total: dataset.users_total,
        })
        .collect();

    Ok(Json(Metrics { hours }))
}
```

```rust
// services/analytics/src/http/handlers/mod.rs, alongside existing modules
pub mod metrics;
```

`models/mod.rs` déclare aussi `dataset`, et `lib.rs` les modules `actions` et `console`.

## Lancer le consommateur

Les événements sont lus par un processus à part, comme les jobs le sont par `queue:work` :

```shell
# Development.
laravel stream:consume
# Production, using the service binary.
./analytics stream:consume
```

Avec Redis Streams, le transport utilise un groupe de lecture pour `analytics` et un autre pour
`notifications`. Le consommateur d'`analytics` reprend à la position de son groupe après un arrêt,
sans modifier celle de `notifications`. Plusieurs processus d'`analytics` se partagent les événements
du même groupe. Pour conserver l'ordre entre ces processus, le réglage de
[lecteur unique](/fr/reference/stream-redis#un-ou-plusieurs-lecteurs) réserve la lecture à un seul
processus à la fois.

## Ce que le paquet garantit

**L'envoi commence après validation de la transaction.** Le publisher prend en charge les événements
émis par l'action d'inscription. Le réglage `EVENT_STREAM_PUBLISHER_DRIVER` choisit ce composant :
`outbox` conserve l'événement en base avant l'envoi ; `direct` prépare l'envoi en mémoire. Si la
transaction est annulée, aucun des deux publishers n'envoie l'événement.

**`outbox` (défaut)** conserve l'événement dans la même transaction que l'utilisateur : c'est le
principe de la boîte d'envoi transactionnelle. `emit()` ajoute la ligne à `event_stream_publications`.
Après validation, le publisher du processus qui a reçu l'inscription tente l'envoi au transport.
La ligne contient l'événement et la réservation de ce processus, avec une date d'expiration.
Le publisher renouvelle cette réservation pendant ses tentatives. Après un arrêt du processus et
l'expiration de la réservation, `stream:publish` reprend l'envoi.

```
iam : transaction { INSERT users (Ada) ; INSERT event_stream_publications (Ada, tenue par iam) } → COMMIT
iam, juste après le commit : Ada rejoint la file de son flux, en mémoire
  envoie la file dans l'ordre de `id`, jusqu'à EVENT_STREAM_PUBLISHER_OUTBOX_PUSH_SIZE (100) à la fois
  envoyés      → retirés de l'outbox, en une écriture
  premier raté → ceux qui le suivent restent derrière lui ; nouvel essai après les attentes de
                 EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES ; iam prolonge sa tenue à chaque essai
iam meurt : sa tenue n'est plus prolongée, et finit au plus 2 × EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT
stream:publish : prend les lignes dont la tenue est finie, flux par flux, et les envoie de la même façon ;
  sans rien à reprendre, pause de EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME (3 s)
```

Le publisher tente donc l'envoi après validation, sans attendre la commande de reprise. Plusieurs
processus `stream:publish` peuvent tourner sur plusieurs machines : une réservation désigne le
processus autorisé à reprendre chaque flux. Le réglage `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER`
choisit le stockage de cette réservation : la table `event_stream_publication_relays` avec `database`
par défaut, ou Redis avec `redis`. `EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT` fixe l'attente de la
réponse du transport pour un lot, à 30 s par défaut. Sans réponse dans ce délai, le publisher conserve
les événements non confirmés pour une nouvelle tentative.

L'ordre d'un flux est gardé dans un même processus : un événement raté retient ceux que ce processus a
émis après lui. Deux processus qui émettent dans le même flux envoient chacun le leur.

`outbox`, sa commande et ses tables viennent de la bibliothèque
`laravel-archipelago-stream-publisher-outbox` : le service ajoute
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

L'outbox ne garde que ce qui n'est pas encore parti : rien à nettoyer. Le paquet ne
planifie [aucune commande](/fr/run/streams#planifier).

**Mémoriser les traitements réussis.** Le flux peut livrer deux fois le même événement après un arrêt.
Le consumer est le composant qui reçoit les événements et lance les handlers.
`EVENT_STREAM_CONSUMER_DRIVER` choisit la réception `direct` par défaut, ou `inbox` avec stockage en
base. Ces consumers mémorisent la réussite à des moments différents :

- **`direct`**, avec la marque `#[stream_handler(handle_once)]`, demande au transport si le handler a
  déjà réussi pour cet événement. Sans réussite enregistrée, le consumer lance le handler puis
  demande au transport de mémoriser le résultat. `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` fixe la
  durée de conservation, à 7 jours par défaut. Avec Redis, la réussite est stockée sous la clé
  `stream:{stream}:{service}:consumptions:{event_id}:{handler}`.
- **`inbox`** écrit une ligne par événement et par handler à l'arrivée. Le consumer valide les
  écritures du handler et l'état « traité » dans la même transaction. Une nouvelle livraison retrouve
  la ligne déjà traitée, sans exiger la marque `handle_once`.

```
consumer direct          handler send_welcome        transport Redis
 │── pull ────────────────────────────────────────────►│
 │◄── Ada ─────────────────────────────────────────────│
 │── was_handled(Ada, send_welcome) ──────────────────►│ non
 │── send_welcome(Ada) ──►│ mail mis en file
 │── record_handled(Ada, send_welcome, durée réglée) ─►│
 │── acknowledge(Ada) ────────────────────────────────►│

Ada revient, livrée une seconde fois
 │── was_handled(Ada, send_welcome) ──────────────────►│ oui : send_welcome n'est pas lancé
```

C'est le cas de [`send_welcome`](/fr/talk/copies#notifications-ecrit-au-nouvel-inscrit) de `notifications` :
sa table `notifications` accepte une seconde ligne pour Ada, et une seconde livraison enverrait un second
mail. Avec la marque, la seconde livraison est écartée.

Avec `direct`, la réussite est gardée juste après le handler, hors de sa transaction : un arrêt entre
la fin du handler et cette écriture laisse le handler repartir à la livraison suivante. Un handler sans
la marque doit supporter de recevoir deux fois le même événement.

**Un handler qui échoue** bloque le flux, abandonne l'événement ou le met de côté pour le relancer
seul, [selon votre choix](/fr/run/streams#un-handler-qui-echoue).

**L'ordre est celui des envois.** Les événements d'une même transaction partent dans l'ordre où ils
ont été émis. Entre deux demandes simultanées, rien n'est garanti.

## Les intercepteurs

Un intercepteur ajoute un contrôle ou une mesure autour d'une étape. L'exemple `Timing` mesure le
temps d'exécution de `send_welcome`. Les quatre méthodes ci-dessous correspondent à l'émission,
à la publication, à la réception et à chaque essai d'un handler. `next.run()` exécute l'étape entourée :
le code de l'intercepteur peut agir avant et après cet appel.

```
iam : UserRegistered                              notifications
 emit ─► [emitting] ─► publisher                    consumer ─► [receiving] ──────────────────┐
                               │ outbox                pull(UserRegistered)                       │
 stream:publish ─► [publishing] ─► transport ─► flux ─► ├─► [handling] ─► send_welcome         │
                                                       └─► acknowledge ◄────────────────────┘
```

| Méthode | Chez qui | Autour de |
|---|---|---|
| `emitting` | l'émetteur, dans sa requête | `emit()` ; l'enveloppe peut changer avant de continuer |
| `publishing` | l'émetteur | l'envoi d'un lot au transport |
| `receiving` | le récepteur | un événement, du `pull` à sa confirmation |
| `handling` | le récepteur | chaque essai de chaque handler |

`notifications` mesure le temps de chaque traitement, pour en suivre la moyenne :

```rust
// services/notifications/src/interceptors.rs
use std::time::Instant;

use laravel_archipelago::stream::{Envelope, HandleNext, StreamInterceptor};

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
// services/notifications/src/app.rs, with the interceptor
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};

use crate::interceptors::Timing;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(Timing);
            });
        })
}
```

Pour mesurer seulement `send_welcome`, la fonction porte la marque
`#[stream_handler(interceptors = [Timing])]`. Les intercepteurs globaux entourent les intercepteurs
déclarés sur la fonction. Si un essai échoue, l'interception `handling` est exécutée de nouveau à
l'essai suivant. Les intercepteurs tournent aussi avec
[le fake des tests](/fr/run/testing) : `emitting` et `publishing` à l'émission, `receiving` et
`handling` avec `streams::receive`. `handle_once` n'est pas un intercepteur : le consumer s'en charge.

## Traiter en tâche de fond

La fonction `send_welcome` utilise déjà la file de mails de Laravel Rust :
[son code complet](/fr/talk/copies#notifications-ecrit-au-nouvel-inscrit) met le mail en file
dans la transaction qui crée la notification. La mise en file est validée avec cette transaction ;
un processus `queue:work` effectue ensuite l'envoi du mail.

La réussite de `send_welcome` signifie que le mail a été mis en file, pas que le destinataire a reçu
le mail. Après la mise en file, les erreurs d'envoi suivent les règles de la file Laravel Rust.
Les essais du handler et sa protection `handle_once` concernent la préparation et la mise en file,
pas l'exécution ultérieure du mail.

## Faire évoluer un événement

Quand `iam` renomme un champ d'événement, le flux contient encore les événements publiés avec
l'ancien nom. Le numéro de version permet au code de réception de distinguer les deux contenus
avant de lancer les fonctions de traitement.

- **Vous ajoutez un champ facultatif.** Tout le monde sait encore lire l'événement : la version ne
  change pas.
- **Vous renommez un champ, le retirez ou changez son sens.** Un service déjà déployé ne sait plus le
  lire : passez à la version suivante et écrivez comment convertir l'ancien contenu.

Ici la version 2 renomme `id` en `user_id` :

```rust
// common/src/iam/events/user_registered.rs
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "iam.user.registered", version = 2, upcast = upcast)]
pub struct UserRegistered {
    pub user_id: i64,
}

// Version 1 named this field `id`.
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

Vos fonctions de traitement reçoivent le contenu converti vers leur version. Déployez les services qui écoutent avant `iam` :
un service qui reçoit une version plus récente que la sienne ne traite rien, et l'événement attend
son déploiement.

## Choisir les destinataires

Par défaut, tout service qui a une fonction pour l'événement le traite. La méthode `emit_to` permet
de fournir une liste de noms de services destinataires. Seules les fonctions de ces services
reçoivent l'événement. Dans ce projet, `UserRegistered` est traité par `notifications` ; `analytics`
utilise les annonces de copie des utilisateurs pour ses statistiques d'inscriptions.

## La trace d'une demande

La trace d'une demande suit ses appels et ses événements jusqu'aux autres services quand Laravel Rust
trace, c'est-à-dire quand son option `opentelemetry` est active et qu'une adresse d'envoi est réglée
([traces de Laravel Rust](https://github.com/laravel/rust-framework/blob/0.x/docs/tracing.md)). Le
paquet n'a pas d'option à activer et rien à écrire dans les services :

- pour un appel, le client HTTP de Laravel Rust envoie `traceparent` en en-tête HTTP, et `rpc:serve`
  le reprend ;
- pour un événement, le paquet met `traceparent` dans les en-têtes de l'enveloppe au moment de
  l'annonce, et le reprend avant chaque essai d'une fonction de traitement.

L'inscription d'Ada chez `iam` et l'envoi de son mail de bienvenue par `notifications` apparaissent
ainsi dans une seule trace de votre outil de suivi. Le format est celui de W3C Trace Context, que
Laravel Rust utilise lui-même.

Le format d'un événement sur le réseau est dans
[Autres langages](/fr/talk/other-languages#un-evenement).

## Transmettre le contexte

Pendant l'inscription d'Ada, le middleware `set_locale` d'`iam` range sa langue dans le contexte
Laravel : `context::add("locale", "fr")`. Chaque ligne de journal d'`iam` porte alors `locale=fr`.
Quand `notifications` traite `iam.user.registered`, son contexte ne contient pas cette langue : le
traitement s'exécute dans le contexte de `notifications`, pas dans celui de la requête d'`iam`.

L'intercepteur `stream::PropagateContext`, fourni par le paquet, fait ce que Laravel fait pour un job
mis en file : l'événement emporte les valeurs du contexte de celui qui l'annonce. À l'annonce,
`PropagateContext` ajoute chaque valeur écrite avec `context::add` aux en-têtes de l'enveloppe, sous la
clé `context.<nom>`. Avant chaque essai d'une fonction de traitement, il range ces valeurs dans le
contexte du service qui reçoit.

```
iam                                        notifications
context::add("locale", "fr")
UserRegistered { user_id: 42 }.emit()
  PropagateContext, à l'annonce ─────────▶ PropagateContext, avant send_welcome
  "headers": {                               context::add("locale", "fr")
    "context.locale": "\"fr\"" }             send_welcome : context::get("locale") vaut "fr"
                                             journaux de notifications : locale=fr
```

Les valeurs écrites avec `context::add_hidden` restent dans le service. `PropagateContext` n'est pas
actif par défaut : activez-le pour tout le service, chez celui qui annonce comme chez celui qui
reçoit.

```rust
// services/iam/src/app.rs and services/notifications/src/app.rs, interceptors
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::stream::PropagateContext;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.stream(|stream| {
                stream.append(PropagateContext);
            });
        })
}
```

Pour les appels, l'intercepteur `rpc::PropagateContext` fait la même chose
([transmettre le contexte d'un appel](/fr/talk/calls#transmettre-le-contexte)).
