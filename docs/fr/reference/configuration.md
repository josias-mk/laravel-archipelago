# Configuration

Les réglages du cœur sont ici. Chaque transport a les siens sur sa page :
[appels en HTTP](/fr/reference/rpc-http) et [flux Redis](/fr/reference/stream-redis).

## Variables

Chaque nom dit à qui appartient le réglage : `RPC_` ou `EVENT_STREAM_`, puis la partie du paquet
(`TRANSPORT`, `CONSUMER` pour la lecture, `PUBLISHER` pour l'envoi, `FAILED`, `ARCHIVE`), puis le
pilote quand le réglage n'existe que pour lui. Une durée finit par `_TIME` (sauf `TIMEOUT` et `TTL`),
une liste de durées par `_TIMES`, un nombre par `_COUNT`.

| Variable | Défaut | Rôle |
|---|---|---|
| `SERVICE_NAME` | obligatoire | nom du service |
| `RPC_DRIVER` | `http` | pilote des appels |
| `RPC_CACHE_CONNECTION` | `shared` | Redis des réponses gardées ; `memory` pour les tests |
| `RPC_CACHE_PREFIX` | vide | préfixe de leurs clés |
| `RPC_TIMEOUT` | 2 s | attente maximale d'une réponse |
| `RPC_BREAKER_FAILURE_COUNT` | 5 | échecs de suite avant la mise à l'écart d'un service |
| `RPC_BREAKER_OPEN_TIME` | 10 s | durée de la mise à l'écart |
| `EVENT_STREAM_TRANSPORT_DRIVER` | `redis` | vers quel serveur partent les événements |
| `EVENT_STREAM_CONSUMER_WAIT_TIME` | 5 s | attente d'un nouvel événement, interrompue dès qu'il arrive |
| `EVENT_STREAM_CONSUMER_BATCH_COUNT` | 50 | événements lus à la fois |
| `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` | 60 s | délai avant qu'un autre processus reprenne ce qu'un processus arrêté tenait |
| `EVENT_STREAM_CONSUMER_SINGLE` | `false` | un seul processus du service lit à la fois |
| `EVENT_STREAM_CONSUMER_ON_FAILURE` | `block` | conduite quand un handler échoue : `block`, `skip` ou `defer` |
| `EVENT_STREAM_CONSUMER_BACKOFF_TIMES` | `2,4,8,16,32,60` | `block` : secondes d'attente avant chaque nouvel essai ; la dernière se répète |
| `EVENT_STREAM_CONSUMER_HANDLE_ONCE` | `false` | permettre la marque `handle_once` |
| `EVENT_STREAM_PUBLISHER_DRIVER` | `polling` | comment ils partent : `polling` (outbox), `direct` |
| `EVENT_STREAM_PUBLISHER_POLLING_SLEEP_TIME` | 3 s | `polling` : pause de `stream:publish` quand l'outbox est vide |
| `EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES` | `2,4,8,16,32,60` | `polling` : secondes d'attente avant de renvoyer un événement qui n'est pas parti ; la dernière se répète |
| `EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER` | `database` | `polling` : où les `stream:publish` d'un service notent lequel envoie chaque flux : `database` (la table `event_stream_publication_relays`) ou `redis` |
| `EVENT_STREAM_PUBLISHER_POLLING_RELAY_REDIS_CONNECTION` | `shared` | avec `redis` : la connexion, commune aux instances du service ; une clé par service et par flux, `microservice:publication-relay:{service}:{flux}` |
| `EVENT_STREAM_PUBLISHER_POLLING_TIMEOUT` | 30 s | `polling` : attente maximale de la réponse du serveur pour un lot ; au-delà, le lot compte comme raté. Un flux reste tenu au plus le double |
| `EVENT_STREAM_FAILED_DRIVER` | `redis` | où `defer` note les échecs : `redis`, `database` ; `memory` pour les tests |
| `EVENT_STREAM_FAILED_CONNECTION` | `shared` | connexion Redis des échecs notés |
| `EVENT_STREAM_ARCHIVE_DRIVER` | `file` | stockage des exports |

- **`RPC_TIMEOUT`**, **`RPC_BREAKER_FAILURE_COUNT`** et **`RPC_BREAKER_OPEN_TIME`** valent pour tout
  pilote d'appels : [quand un appel échoue](/fr/talk/calls#quand-ca-echoue) décrit la mise à l'écart.
- **`EVENT_STREAM_CONSUMER_ON_FAILURE`** vaut pour tous les pilotes. Une autre valeur empêche le service
  de démarrer. [Un handler qui échoue](/fr/run/streams#un-handler-qui-echoue) détaille les trois.
- **`EVENT_STREAM_CONSUMER_BACKOFF_TIMES`** : avec `2,4,8`, l'événement est retenté 2 s après le premier
  échec, 4 s après le deuxième, puis toutes les 8 s. Les essais ne s'arrêtent pas : c'est ce que promet
  `block`, et `stream:skip` débloque le service. Une valeur illisible empêche le service de démarrer ;
  de même pour `EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES`.
- **`EVENT_STREAM_CONSUMER_WAIT_TIME`**, **`EVENT_STREAM_CONSUMER_BATCH_COUNT`** et
  **`EVENT_STREAM_CONSUMER_TAKEOVER_TIME`** valent pour tous les pilotes ; chacun les applique avec les
  moyens de son serveur : [Redis](/fr/reference/stream-redis).
- **`EVENT_STREAM_CONSUMER_SINGLE=true`** garde l'ordre de `block` même quand le service tourne en
  plusieurs processus, et après un redémarrage. Tous les processus du service doivent avoir la même
  valeur. Un pilote qui ne sait pas tenir un lecteur unique fait échouer `stream:consume` : voir
  [écrire un pilote](/fr/extend/driver).
- **`EVENT_STREAM_FAILED_DRIVER=redis`** note chaque échec dans le Redis commun, sous
  `microservice:failed:{service}`. Avec `defer`, un service dont `EVENT_STREAM_FAILED_CONNECTION` ne
  nomme aucune de ses connexions Redis refuse de démarrer. `database` les note dans la table `event_stream_failures`, créée à
  la migration seulement avec ce réglage.
- **`EVENT_STREAM_TRANSPORT_DRIVER`** vaut `redis` par défaut, comme `RPC_DRIVER` vaut `http` : un
  service qui oublie d'ajouter la bibliothèque `laravel-microservice-stream-transport-redis` refuse de
  démarrer au lieu de perdre ses événements.
- **`EVENT_STREAM_PUBLISHER_DRIVER=polling`** écrit chaque événement dans l'outbox, dans la transaction
  de l'appelant, et `stream:publish` l'envoie ; `direct` l'envoie après le commit, sans outbox, et le
  perd si le processus s'arrête avant. Voir
  [ce que le paquet garantit](/fr/talk/events#ce-que-le-paquet-garantit). `polling` vient de la
  bibliothèque `laravel-microservice-stream-publisher-polling`, avec ses réglages
  `EVENT_STREAM_PUBLISHER_POLLING_*` : un service qui l'oublie refuse de démarrer au lieu de perdre ses
  événements. Une valeur illisible de ces réglages empêche le service de démarrer, même s'il envoie
  avec `direct`, dès que la bibliothèque est enregistrée.
- **`RPC_DRIVER`** doit nommer un pilote d'appels enregistré, dès que le service en a enregistré un :
  sinon il refuse de démarrer et liste ceux qu'il a. Un service sans aucun pilote d'appels, qui n'appelle
  personne, démarre quelle que soit la valeur.
- Une valeur illisible d'un réglage à choix fermé (`EVENT_STREAM_CONSUMER_ON_FAILURE`,
  `EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER`) ou d'une liste d'attentes empêche le service de
  démarrer. Laravel Rust signale alors tous les réglages illisibles d'un coup.
- **`EVENT_STREAM_CONSUMER_HANDLE_ONCE=true`** crée la table `event_stream_consumptions` et permet à un handler de
  porter [`handle_once`](/fr/talk/events#ce-que-le-paquet-garantit). Sans ce réglage, un service qui a
  un handler marqué refuse de démarrer : il se croirait protégé sans l'être.
- **`EVENT_STREAM_TRANSPORT_DRIVER=memory`** garde les événements dans le processus : pour les tests,
  qui le règlent eux-mêmes. `discard` les
  jette, comme le pilote du même nom des files, du cache et de la diffusion de Laravel Rust.
- **Un autre nom** que `memory`, `discard` ou `redis` vient d'une bibliothèque de pilote, comme
  `nats` : voir [écrire un pilote](/fr/extend/driver).

## Le fichier de configuration

Le fournisseur du paquet lit les variables ci-dessus et celles du transport, dont le flux `default`,
dans la section `Microservice`. Le fichier `src/config/microservice.rs` n'ajoute que ce qu'elles ne
savent pas dire :

```rust
// services/analytics/src/config/microservice.rs
use laravel::config::{Config, Env};
use laravel_microservice_rpc_http::RpcHttp;

pub fn microservice(config: &mut Config, env: &Env) {
    // l'adresse des services qu'analytics appelle : elle appartient au pilote HTTP
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
}
```

```rust
// services/analytics/src/config/mod.rs, avec les autres fichiers de configuration
pub mod microservice;
```

`configure()` le passe à `with_config`, qui s'exécute après le fournisseur du paquet :

```rust
// services/analytics/src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_microservice::MicroserviceServiceProvider;

use crate::config::microservice::microservice;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
        })
        .with_config(microservice)
}
```

| Méthode | Ce qu'elle déclare |
|---|---|
| `service(nom, adresse)` | un service que celui-ci appelle |
| `keep::<Copie>()` | une [copie](/fr/talk/copies) que ce service garde |
| `stream(nom, Stream::driver(…))` | un flux en plus du flux `default` |

Un flux en plus lit et écrit la clé `microservice:{nom}`. Il se déclare chez le service qui envoie
et chez ceux qui lisent, et l'ordre ne vaut qu'à l'intérieur d'un même flux : lisez
[une source sur son propre flux](/fr/talk/copies#une-source-sur-son-propre-flux) avant d'en ajouter un.

## Les tables

| Table | Créée avec | Contenu |
|---|---|---|
| `event_stream_publications` | `migrate`, avec `EVENT_STREAM_PUBLISHER_DRIVER=polling` (le défaut) | l'outbox de `polling` : les événements émis, avec leur état d'envoi |
| `event_stream_publication_relays` | `migrate`, avec `polling` et `EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER=database` (le défaut) | une ligne par flux : le `stream:publish` qui l'envoie en ce moment |
| `event_stream_consumptions` | `EVENT_STREAM_CONSUMER_HANDLE_ONCE` | traitements déjà faits |
| `event_stream_failures` | `EVENT_STREAM_FAILED_DRIVER=database` | échecs notés par `defer` |

Un champ qui désigne autre chose que la ligne commence par le nom de cette chose (`event_name`,
`stream_name`) ; une date finit par `_at`, un nombre par `_count`. Le JSON de l'enveloppe, lui, garde
ses propres noms (`id`, `name`, `stream`…).

Champs de `event_stream_failures` : `id` (clé), `event_id`, `event_name`, `stream_name`,
`handler_name`, `envelope` (l'enveloppe entière), `last_error`, `first_failed_at`, `last_failed_at`,
`failure_count`. Le couple `event_id`, `handler_name` est unique : un deuxième échec du même handler
sur le même événement met à jour sa ligne. Une note dans Redis a les mêmes champs.

Champs de `event_stream_publications` : `id` (clé, nombre croissant donné par la base : l'ordre
d'envoi), `event_id` (l'identifiant de l'événement, celui de l'enveloppe), `event_name`, `stream_name`,
`envelope` (l'enveloppe entière, destinataires et en-têtes compris), `emitted_at`, `published_at` (vide
tant que l'événement n'est pas parti), `stream_position` (la place que le serveur a donnée à
l'événement, par exemple l'identifiant d'entrée Redis `1733130000000-0`), `failure_count` (les envois
ratés), `last_error`. L'ordre d'envoi suit `id` plutôt qu'une date : deux instances n'ont jamais tout
à fait la même heure, et la base, elle, numérote dans l'ordre des écritures.

Champs de `event_stream_publication_relays` : `stream_name` (clé), `relay_id` (le `stream:publish` qui
envoie le flux, le *relais* du motif de l'outbox : un identifiant tiré à son démarrage, par exemple
`iam:7f3a…` ; vide quand personne ne l'envoie), `expires_at` (l'heure où un autre relais peut le
prendre s'il n'a pas été rendu, par exemple parce que le processus est mort).

La bibliothèque `polling` déclare elle-même les migrations de ses tables, selon ces réglages : `migrate`
ne crée que celles dont le service a besoin. `stream:publish` refuse de démarrer quand l'une d'elles
manque, et demande de lancer `migrate`.

Si ces noms entrent en conflit avec les vôtres, changez-les avec
`tables(publications, consumptions, failures)` dans le fichier de configuration.
