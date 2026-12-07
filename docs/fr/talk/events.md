# Publier et traiter des événements

À la fin de cette page, une inscription dans `iam` est annoncée, `analytics` en garde une ligne, et
ses statistiques par heure se calculent depuis ces lignes.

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
use laravel_archipelago::stream::Event;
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

`version` et `upcast` servent à [faire évoluer un événement](#faire-evoluer-un-evenement) : ignorez-les
pour l'instant. L'événement ne porte que l'identifiant. Un service qui a besoin du nom ou de l'adresse les lit dans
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
use laravel_archipelago::stream::Event;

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

        UserRegistered { user_id: user.id }.emit().await?;

        Ok(user)
    })
    .await
}
```

```rust
// services/iam/src/actions/mod.rs, avec les autres actions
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
            // la langue notée à l'inscription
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
// services/iam/src/lib.rs, avec les autres modules
pub mod actions;
```

```rust
// services/iam/src/http/handlers/auth.rs, l'inscription ; la connexion est dans « Autres langages »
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
// services/iam/src/routes/api.rs, l'inscription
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

## analytics garde une ligne par inscription

`analytics` ne compte rien en recevant l'événement : il écrit une ligne dans un journal, et ses
statistiques se calculent plus tard depuis ces lignes ([plus bas](#analytics-calcule-ses-statistiques-par-heure)).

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
// services/analytics/src/handlers/mod.rs, avec les autres handlers
mod record_signup;
```

```rust
// services/analytics/src/handlers/record_signup.rs
use common::iam::events::UserRegistered;
use laravel::model::create;
use laravel_archipelago::stream::stream_handler;

use crate::models::Signup;

// une seconde livraison d'Ada trouve sa ligne et n'en écrit pas d'autre
#[stream_handler]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    Signup::first_or_create(Signup::user_id.eq(event.user_id), create!(Signup { .. })).await?;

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
`config.section_mut::<Archipelago>().discover(env!("CARGO_CRATE_NAME"))` dans la fonction `config`
de son fournisseur.

## analytics garde aussi une ligne par mail

`notifications` annonce `MailSent` quand il confie un mail à la file ([copies](/fr/talk/copies)).
`analytics` l'écoute comme `UserRegistered` : une ligne par mail, trouvée par `notification_id`.

```rust
// services/analytics/database/migrations/2026_12_02_000001_create_mails_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("mails", |table| {
            table.id();
            table.big_integer("notification_id").unique();
            table.big_integer("user_id").index();
            table.string("kind");
            table.timestamps();
        })
        .await
}
```

```rust
// services/analytics/src/models/mail.rs
use laravel::model::model;
use laravel::time::Timestamp;

#[model(table = "mails")]
pub struct Mail {
    pub id: i64,
    pub notification_id: i64,
    pub user_id: i64,
    pub kind: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

Le nom de la table est écrit parce que Laravel Rust ne met pas `mail` au pluriel.

```rust
// services/analytics/src/handlers/record_mail.rs
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel_archipelago::stream::stream_handler;

use crate::models::Mail;

// une seconde livraison du même mail trouve sa ligne et n'en écrit pas d'autre
#[stream_handler]
pub async fn record_mail(event: MailSent) -> laravel::Result<()> {
    Mail::first_or_create(
        Mail::notification_id.eq(event.notification_id),
        create!(Mail { notification_id: event.notification_id, user_id: event.user_id, kind: event.kind }),
    )
    .await?;

    Ok(())
}
```

`models/mod.rs` et `handlers/mod.rs` déclarent `mail` et `record_mail` à côté des précédents.

## analytics calcule ses statistiques par heure

Les journaux grossissent à chaque événement ; une statistique ne se lit pas dedans. Une commande,
`analytics:compute`, refait chaque heure d'hier et d'aujourd'hui depuis les journaux et l'écrit dans
la table `datasets`, une ligne par heure. Calculé deux fois, un jour finit pareil.

```rust
// services/analytics/database/migrations/2026_12_02_000002_create_datasets_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("datasets", |table| {
            table.id();
            // une ligne par heure, avec toutes les mesures de cette heure
            table.timestamp("bucket").unique();
            table.big_integer("signups_count").default(0);
            table.big_integer("mails_sent_count").default(0);
            table.big_integer("users_total").default(0);
        })
        .await
}
```

```rust
// services/analytics/src/models/dataset.rs
use laravel::model::model;
use laravel::time::Timestamp;

// les chiffres d'une heure, calculés depuis les journaux par analytics:compute
#[model]
pub struct Dataset {
    pub id: i64,
    pub bucket: Timestamp,
    pub signups_count: i64,
    pub mails_sent_count: i64,
    pub users_total: i64,
}
```

```rust
// services/analytics/src/actions/compute_datasets.rs
use std::collections::BTreeMap;

use laravel::db;
use laravel::model::create;
use laravel::time::Timestamp;

use crate::models::{Dataset, Mail, Signup};

const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;

// hier et aujourd'hui sont refaits depuis les journaux : un jour calculé deux fois finit pareil.
// users_total compte les inscriptions jusqu'à la fin de l'heure
pub async fn compute_datasets() -> laravel::Result<usize> {
    let since = (laravel::now().timestamp().as_second().div_euclid(DAY) - 1) * DAY;
    let since_at = Timestamp::from_second(since)?;

    let mut hours: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for signup in Signup::query().filter(Signup::created_at.ge(since_at)).get().await? {
        hours.entry(signup.created_at.as_second().div_euclid(HOUR)).or_default().0 += 1;
    }
    for mail in Mail::query().filter(Mail::created_at.ge(since_at)).get().await? {
        hours.entry(mail.created_at.as_second().div_euclid(HOUR)).or_default().1 += 1;
    }
    let mut total = i64::try_from(Signup::query().filter(Signup::created_at.lt(since_at)).count().await?)?;

    db::transaction(async |_tx| {
        Dataset::query().filter(Dataset::bucket.ge(since_at)).delete().await?;

        for (hour, (signups, mails)) in &hours {
            total += signups;
            create!(Dataset {
                bucket: Timestamp::from_second(hour * HOUR)?,
                signups_count: *signups,
                mails_sent_count: *mails,
                users_total: total,
            })
            .await?;
        }

        Ok(())
    })
    .await?;

    Ok(hours.len())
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

/// Rebuild the hourly datasets of yesterday and today from the journals.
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
[déployer](/fr/run/deploying)). Le contrôleur ne lit que `datasets`, jamais les journaux, pour un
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
    pub mails: i64,
    pub users_total: i64,
}

#[derive(Serialize)]
pub struct Metrics {
    pub hours: Vec<Hour>,
}

// ce que analytics:compute a écrit : les journaux ne sont jamais lus ici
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
            mails: dataset.mails_sent_count,
            users_total: dataset.users_total,
        })
        .collect();

    Ok(Json(Metrics { hours }))
}
```

```rust
// services/analytics/src/http/handlers/mod.rs, avec les autres modules
pub mod metrics;
```

`models/mod.rs` déclare aussi `dataset`, et `lib.rs` les modules `actions` et `console`.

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
  envoyés      → retirés de l'outbox, en une écriture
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
// services/analytics/src/app.rs, avec l'intercepteur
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
// services/analytics/src/handlers/record_signup.rs, en tâche de fond
use common::iam::events::UserRegistered;
use laravel_archipelago::stream::stream_handler;

use crate::jobs::RecordSignup;

#[stream_handler]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    RecordSignup { user_id: event.user_id }.dispatch().await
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
use laravel_archipelago::stream::Event;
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
par exemple lors d'une reprise, l'action d'`iam` remplace `emit` par `emit_to`. L'exemple ne le fait pas :
`notifications` lit aussi `UserRegistered`, et `emit_to(["analytics"])` lui retirerait le mail de bienvenue.

```rust
// services/iam/src/actions/register_user.rs, la ligne de l'annonce
        UserRegistered { user_id: user.id }.emit_to(["analytics"]).await?;
```

## La trace d'une demande

La trace d'une demande suit ses appels et ses événements jusqu'aux autres services, sans rien à
écrire. Laravel Rust la fait passer d'une requête HTTP à l'autre ; le paquet la met dans les en-têtes
de chaque enveloppe et de chaque appel, et la reprend à l'arrivée. L'inscription d'Ada, son mail de
bienvenue et son comptage apparaissent ainsi dans une seule trace de votre outil de suivi.

Le format d'un événement sur le réseau est dans
[Autres langages](/fr/talk/other-languages#un-evenement).
