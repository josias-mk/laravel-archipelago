# Configuration

Les réglages du cœur sont ici. Chaque transport a les siens sur sa page :
[appels en HTTP](/fr/reference/rpc-http) et [flux Redis](/fr/reference/stream-redis).

## Variables

Le fichier `.env` de chaque application fixe les valeurs ci-dessous. Sans valeur explicite, le paquet
utilise la valeur indiquée dans la colonne « Défaut ». Le consumer est le composant qui reçoit les
événements et lance les fonctions de traitement, les handlers. Le publisher prend en charge les
événements émis et organise leur envoi au transport.

Chaque nom dit à qui appartient le réglage : `RPC_`, `EVENT_STREAM_` ou `SHADOW_` (les copies), puis la partie du paquet
(`TRANSPORT`, `CONSUMER` pour la réception, `PUBLISHER` pour l'envoi, `ARCHIVE`), puis le
pilote quand le réglage n'existe que pour lui. Une durée finit par `_TIME` (sauf `TIMEOUT` et `TTL`),
une liste de durées par `_TIMES`, un nombre par `_COUNT`, et le nombre d'éléments qu'une opération
demande à la fois par le nom de l'opération suivi de `_SIZE` (`PULL_SIZE`, `READ_SIZE`, `PUSH_SIZE`,
`ANNOUNCE_SIZE`).

### Appels et réponses conservées

| Variable | Défaut | Rôle |
|---|---|---|
| `SERVICE_NAME` | obligatoire | nom du service |
| `RPC_DRIVER` | `http` | pilote des appels |
| `RPC_CACHE_DRIVER` | `redis` | stockage des réponses : Redis partagé ou mémoire de l'application |
| `RPC_CACHE_URL` | vide | avec `redis` : adresse du Redis commun ; sans elle, le premier `.remember` échoue |
| `RPC_CACHE_PREFIX` | vide | début des clés des réponses conservées |
| `RPC_TIMEOUT` | 2 s | attente maximale d'une réponse |
| `RPC_BREAKER_FAILURE_COUNT` | 5 | échecs de suite avant la mise à l'écart d'un service |
| `RPC_BREAKER_OPEN_TIME` | 10 s | durée de la mise à l'écart |
| `RPC_RETRY_GUARD_TIME` | 60 s | durée de mémorisation des identifiants par `RetryGuard` |

`RetryGuard` refuse les appels dont l'identifiant a déjà été accepté. Avec le transport HTTP, la durée
de mémorisation doit couvrir au moins le double de `RPC_HTTP_SIGNATURE_TTL`, le réglage de validité
des signatures. Une durée plus courte empêche le démarrage de l'application.

### Transport et réception des événements

| Variable | Défaut | Rôle |
|---|---|---|
| `EVENT_STREAM_TRANSPORT_DRIVER` | `redis` | transport utilisé pour les événements |
| `EVENT_STREAM_CONSUMER_WAIT_TIME` | 5 s | attente d'un nouvel événement, interrompue dès qu'il arrive |
| `EVENT_STREAM_CONSUMER_PULL_SIZE` | 50 | événements qu'un processus prend à chaque `pull`, et garde jusqu'à les confirmer |
| `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` | 60 s | délai avant qu'un autre processus reprenne ce qu'un processus arrêté tenait |
| `EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` | 20 s | intervalle de renouvellement ou de vérification des réservations |
| `EVENT_STREAM_CONSUMER_SINGLE_ACTIVE` | `false` | un seul processus du service lit à la fois |
| `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` | 7 jours | conservation des réussites `handle_once` et des lignes d'inbox traitées |
| `EVENT_STREAM_CONSUMER_ON_FAILURE` | `block` | conduite quand un handler a épuisé ses essais : `block`, `skip` ou `defer` |
| `EVENT_STREAM_CONSUMER_BACKOFF_TIMES` | `2,4,8,16,32,60` | secondes d'attente avant chaque nouvel essai d'un handler, et après chaque erreur de lecture du flux ; la dernière se répète |
| `EVENT_STREAM_CONSUMER_DRIVER` | `direct` | réception directe ou réception avec stockage `inbox` |

Le renouvellement indique que le processus travaille encore sur les événements reçus. En attente
d'une réservation, le transport vérifie au même intervalle si la lecture est disponible.
`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` doit être supérieur à zéro et inférieur à
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME` ; sinon l'application refuse de démarrer.

### Envoi des événements

| Variable | Défaut | Rôle |
|---|---|---|
| `EVENT_STREAM_PUBLISHER_DRIVER` | `outbox` | envoi avec stockage `outbox` ou envoi `direct` |
| `EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME` | 3 s | pause de reprise quand aucune publication n'est disponible |
| `EVENT_STREAM_PUBLISHER_OUTBOX_PUSH_SIZE` | 100 | `outbox` : lignes de l'outbox d'un flux que chaque envoi prend |
| `EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES` | `2,4,8,16,32,60` | `outbox` : secondes d'attente avant de renvoyer un événement qui n'est pas parti, et après chaque erreur de lecture de l'outbox ; la dernière se répète |
| `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER` | `database` | `outbox` : où les `stream:publish` d'un service notent lequel envoie chaque flux : `database` (la table `event_stream_publication_relays`) ou `redis` |
| `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL` | vide | adresse Redis des réservations de reprise |
| `EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT` | 30 s | attente maximale de la réponse du transport pour un lot |

Avec les réservations de reprise sur Redis, `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL` doit
désigner le Redis commun aux instances de la même application. Sans cette adresse, l'application ne
démarre pas. Une clé réserve chaque flux à un processus : `stream:{stream}:{service}:relay`. Le début
de la clé suit `EVENT_STREAM_TRANSPORT_REDIS_PREFIX`.

Après un dépassement de `EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT`, le publisher conserve les événements
non confirmés pour réessayer l'envoi. La réservation d'un événement ou d'un flux repris par
`stream:publish` expire au plus après le double de cette durée sans renouvellement.

### Archives et copies

| Variable | Défaut | Rôle |
|---|---|---|
| `EVENT_STREAM_ARCHIVE_DISK` | vide | disque de Laravel Rust des exports ; vide, celui de `FILESYSTEM_DISK` |
| `SHADOW_ANNOUNCE_SIZE` | 100 | lignes de la table source lues à la fois quand le propriétaire les annonce toutes : `shadows:announce`, réponse à `shadows:want` |

- **`RPC_TIMEOUT`**, **`RPC_BREAKER_FAILURE_COUNT`** et **`RPC_BREAKER_OPEN_TIME`** valent pour tout
  pilote d'appels : [quand un appel échoue](/fr/talk/calls#quand-ca-echoue) décrit la mise à l'écart.
- **`EVENT_STREAM_CONSUMER_ON_FAILURE`** et **`EVENT_STREAM_CONSUMER_BACKOFF_TIMES`** s'appliquent aux
  handlers qui ne déclarent pas ces options. Un handler les remplace par ses options
  (`#[stream_handler(tries = 3, backoff = [10.seconds(), 1.minutes()], on_failure = defer)]`), un flux
  par sa déclaration (`Stream::driver("redis").tries(3)…`, plus bas) ; le consumer prend celles du
  handler, sinon celles du flux, sinon ces réglages. Une autre valeur que `block`, `skip` ou `defer`
  empêche le service de démarrer. [Un handler qui échoue](/fr/run/streams#un-handler-qui-echoue)
  détaille les trois.
- **Les attentes** : avec `2,4,8`, le handler est retenté 2 s après le premier échec, 4 s après le
  deuxième, puis toutes les 8 s. Avec `block`, les essais ne s'arrêtent pas, et `stream:skip` débloque le
  service ; avec `skip` et `defer`, ils s'arrêtent après `tries` (1 par défaut). Une valeur illisible
  empêche le service de démarrer ; de même pour `EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES`.
- **`EVENT_STREAM_CONSUMER_DRIVER=direct`** traite chaque événement dès qu'il le tire, puis le confirme :
  le transport le garde entre-temps, rien ne se perd. Ses échecs `defer` et ses traitements
  `handle_once` sont gardés par le transport. `inbox` écrit d'abord l'événement dans la table du service ;
  il vient de la bibliothèque `laravel-archipelago-stream-consumer-inbox`. Un consumer choisi mais non
  enregistré empêche le service de démarrer.
- **`EVENT_STREAM_CONSUMER_WAIT_TIME`**, **`EVENT_STREAM_CONSUMER_PULL_SIZE`**,
  **`EVENT_STREAM_CONSUMER_TAKEOVER_TIME`** et **`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME`** valent pour
  tous les pilotes ; chacun les applique avec les
  moyens de son serveur : [Redis](/fr/reference/stream-redis).
- **`EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true`** garde l'ordre de `block` même quand le service tourne en
  plusieurs processus, et après un redémarrage. Tous les processus du service doivent avoir la même
  valeur. Un pilote qui ne sait pas tenir un lecteur unique fait échouer `stream:consume` : voir
  [écrire un pilote](/fr/extend/driver).
- **`EVENT_STREAM_TRANSPORT_DRIVER`** vaut `redis` par défaut, comme `RPC_DRIVER` vaut `http` : un
  service qui oublie d'ajouter la bibliothèque `laravel-archipelago-stream-transport-redis` refuse de
  démarrer au lieu de perdre ses événements.
- **`EVENT_STREAM_PUBLISHER_DRIVER=outbox`** écrit chaque événement dans l'outbox, dans la transaction
  de l'appelant, puis l'envoie juste après le commit ; `stream:publish` reprend ce qu'un processus mort
  a laissé ; `direct` l'envoie après le commit, sans outbox, et le
  perd si le processus s'arrête avant. Voir
  [ce que le paquet garantit](/fr/talk/events#ce-que-le-paquet-garantit). `outbox` vient de la
  bibliothèque `laravel-archipelago-stream-publisher-outbox`, avec ses réglages
  `EVENT_STREAM_PUBLISHER_OUTBOX_*` : un service qui l'oublie refuse de démarrer au lieu de perdre ses
  événements. Une valeur illisible de ces réglages empêche le service de démarrer, même s'il envoie
  avec `direct`, dès que la bibliothèque est enregistrée.
- **`RPC_DRIVER`** doit nommer un pilote d'appels enregistré, dès que le service en a enregistré un :
  sinon il refuse de démarrer et liste ceux qu'il a. Un service sans aucun pilote d'appels, qui n'appelle
  personne, démarre quelle que soit la valeur.
- Une valeur illisible d'un réglage à choix fermé (`EVENT_STREAM_CONSUMER_ON_FAILURE`,
  `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER`) ou d'une liste d'attentes empêche le service de
  démarrer. Laravel Rust signale alors tous les réglages illisibles d'un coup.
- **`EVENT_STREAM_TRANSPORT_DRIVER=memory`** garde les événements dans le processus : pour les tests,
  qui le règlent eux-mêmes. `discard` les
  jette, comme le pilote du même nom des files, du cache et de la diffusion de Laravel Rust.
- **Un autre nom** que `memory`, `discard` ou `redis` vient d'une bibliothèque de pilote, comme
  `nats` : voir [écrire un pilote](/fr/extend/driver).

## Le fichier de configuration

Le fournisseur du paquet lit les variables ci-dessus et celles du transport, dont le flux `default`,
dans la section `Archipelago`. Le fichier `src/config/archipelago.rs` n'ajoute que ce qu'elles ne
savent pas dire :

```rust
// services/analytics/src/config/archipelago.rs, iam's address
use laravel::config::{Config, Env};
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    // The HTTP driver configures the addresses analytics calls.
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
}
```

```rust
// services/analytics/src/config/mod.rs, alongside existing configuration files
pub mod archipelago;
```

`configure()` le passe à `with_config`, qui s'exécute après le fournisseur du paquet :

```rust
// services/analytics/src/app.rs, configuration
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::ArchipelagoServiceProvider;

use crate::config::archipelago::archipelago;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_config(archipelago)
}
```

| Méthode | Ce qu'elle déclare |
|---|---|
| `keep::<Copie>()` | une [copie](/fr/talk/copies) que ce service garde : la copie elle-même, ou un `Keeper` du service qui la garde autrement |
| `stream(nom, Stream::driver(…))` | un flux en plus du flux `default`, ou `default` avec un autre pilote ou d'autres options |

Un flux se déclare avec son pilote, puis, au besoin, les options d'échec de ses handlers. Chez
`analytics`, la variante suivante sépare le flux des copies d'`iam` et choisit `defer` pour les
événements de `default`. La configuration complète de l'exemple conserve les copies sur `default` ;
cette variante montre la déclaration d'un flux supplémentaire :

```rust
// services/analytics/src/config/archipelago.rs, with declared streams
use laravel::config::{Config, Env};
use laravel::time::ToSpan;
use laravel_archipelago::Archipelago;
use laravel_archipelago::stream::{OnHandleFailure, Stream};
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    config
        .section_mut::<Archipelago>()
        .stream(
            "default",
            Stream::driver("redis")
                .tries(3)
                .backoff([10.seconds(), 1.minutes()])
                .on_failure(OnHandleFailure::Defer),
        )
        .stream("shadows", Stream::driver("redis"));
}
```

`default` existe sans déclaration, avec `EVENT_STREAM_TRANSPORT_DRIVER` et les réglages du service ; le
déclarer remplace son pilote et ses options. Tout autre flux se déclare, chez le service qui envoie et
chez ceux qui lisent : un `emit()` vers un flux non déclaré échoue, dans la transaction de l'appelant,
et `stream:consume --stream=…` refuse de démarrer. Avec Redis, un flux lit et écrit la clé
`stream:{stream}`. L'ordre ne vaut qu'à l'intérieur d'un même flux : lisez
[une source sur son propre flux](/fr/talk/copies#une-source-sur-son-propre-flux) avant d'en ajouter un.

## Les tables

| Table | Créée avec | Contenu |
|---|---|---|
| `event_stream_publications` | `migrate`, avec `EVENT_STREAM_PUBLISHER_DRIVER=outbox` (le défaut) | l'outbox : les événements émis, avec leur état d'envoi |
| `event_stream_publication_relays` | `migrate`, avec `outbox` et `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER=database` (le défaut) | une ligne par flux : le `stream:publish` qui l'envoie en ce moment |
| `event_stream_consumptions` | `migrate`, avec `EVENT_STREAM_CONSUMER_DRIVER=inbox` | l'inbox : les événements reçus, un par handler, avec leur état de traitement |

Un champ qui désigne autre chose que la ligne commence par le nom de cette chose (`event_name`,
`stream_name`) ; une date finit par `_at`, un nombre par `_count`. Le JSON de l'enveloppe, lui, garde
ses propres noms (`id`, `name`, `stream`…).

Avec `direct`, le service n'a aucune table de réception : ses échecs `defer` et ses traitements
`handle_once` sont gardés par le transport. Chez Redis, un échec garde les champs `handler_name`,
`envelope`, `last_error`, `failure_count`, `first_failed_at`, `last_failed_at` ; un deuxième échec du
même handler sur le même événement ajoute un à `failure_count`.

Champs de `event_stream_consumptions` : `id` (clé : l'ordre d'arrivée), `event_id`, `handler_name` (le
couple est unique : une seconde arrivée du même événement est refusée), `event_name`, `stream_name`,
`envelope` (vidé une fois traité), `status` (`pending`, `handled`, `failed`, `skipped`),
`failure_count`, `last_error`, `received_at`, `reserved_at` (le processus qui traite la ligne l'a prise
ou renouvelée à cette heure ; un autre la reprend quand elle est plus vieille que
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME`), `started_at`, `handled_at` (le temps de traitement est
`handled_at − started_at`), `first_failed_at`, `last_failed_at`. La ligne passe à `handled` dans la
transaction du handler, seulement si `reserved_at` est encore celui du processus : si un autre l'a
reprise entre-temps, ce que le handler a écrit est annulé. La bibliothèque déclare elle-même la
migration de sa table, et `migrate` ne la crée qu'avec `EVENT_STREAM_CONSUMER_DRIVER=inbox`.

Champs de `event_stream_publications`, qui ne garde que les événements pas encore partis : une ligne
envoyée en sort dans la même écriture. `id` (clé, nombre croissant donné par la base : l'ordre
d'envoi), `event_id` (l'identifiant de l'événement, celui de l'enveloppe), `event_name`, `stream_name`,
`envelope` (l'enveloppe entière, destinataires et en-têtes compris), `emitted_at`, `held_by` (le processus qui
envoie l'événement : celui qui l'a émis, ou un `stream:publish` qui l'a repris), `held_until` (la fin de
sa réservation, renouvelée à chaque essai ; après expiration, `stream:publish` peut reprendre l'envoi). L'ordre d'envoi suit
`id` plutôt qu'une date : deux instances n'ont jamais tout
à fait la même heure, et la base, elle, numérote dans l'ordre des écritures.

Champs de `event_stream_publication_relays` : `stream_name` (clé), `relay_id` (le `stream:publish` qui
envoie le flux, le *relais* du motif de l'outbox : un identifiant tiré à son démarrage, par exemple
`iam:7f3a…` ; vide quand personne ne l'envoie), `expires_at` (l'heure où un autre relais peut le
prendre s'il n'a pas été rendu, par exemple parce que le processus est mort).

La bibliothèque `laravel-archipelago-stream-publisher-outbox` déclare elle-même les migrations de ses tables, selon ces réglages : `migrate`
ne crée que celles dont le service a besoin. `stream:publish` refuse de démarrer quand l'une d'elles
manque, et demande de lancer `migrate`.

Si ces noms entrent en conflit avec les vôtres, changez-les avec
`tables(publications, consumptions, failures)` dans le fichier de configuration.
