# Configuration

Les réglages du cœur sont ici. Chaque transport a les siens sur sa page :
[appels en HTTP](/fr/reference/rpc-http) et [flux Redis](/fr/reference/stream-redis).

## Variables

| Variable | Défaut | Rôle |
|---|---|---|
| `SERVICE_NAME` | obligatoire | nom du service |
| `RPC_DRIVER` | `http` | pilote des appels |
| `RPC_CACHE_CONNECTION` | `shared` | Redis des réponses gardées ; `memory` pour les tests |
| `RPC_CACHE_PREFIX` | vide | préfixe de leurs clés |
| `EVENT_STREAM_DRIVER` | `memory` | pilote des événements |
| `EVENT_STREAM_RELIABLE_PUBLISH` | `false` | permettre la marque `reliable_publish` |
| `EVENT_STREAM_HANDLE_ONCE` | `false` | permettre la marque `handle_once` |
| `EVENT_STREAM_ARCHIVE` | `file` | stockage des exports |

- **`EVENT_STREAM_RELIABLE_PUBLISH=true`** crée la table `event_publications` à la migration et
  ajoute une écriture, dans sa transaction, pour chaque événement qui porte `reliable_publish`.
  Sans ce réglage, émettre un événement marqué échoue. Voir
  [ce que le paquet garantit](/fr/talk/events#ce-que-le-paquet-garantit).
- **`EVENT_STREAM_HANDLE_ONCE=true`** crée la table `event_consumptions` et permet à un handler de
  porter [`handle_once`](/fr/talk/events#ce-que-le-paquet-garantit). Sans ce réglage, un service qui a
  un handler marqué refuse de démarrer : il se croirait protégé sans l'être.
- **`EVENT_STREAM_DRIVER=memory`** garde les événements dans le processus : pour les tests. `null` les
  jette.
- **Un autre nom** que `memory`, `null`, `redis` ou `http` vient d'une bibliothèque de pilote, comme
  `nats` : voir [écrire un pilote](/fr/extend/driver).

## Le fichier de configuration

Le fournisseur du paquet lit les variables ci-dessus et celles du transport, dont le flux `default`,
dans la section `Microservice`. Le fichier `src/config/microservice.rs` n'ajoute que ce qu'elles ne
savent pas dire :

```rust
// services/analytics/src/config/microservice.rs
use laravel::config::{Config, Env};
use laravel_microservice::Microservice;

pub fn microservice(config: &mut Config, env: &Env) {
    // les services qu'analytics appelle
    config
        .section_mut::<Microservice>()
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

Un flux en plus lit et écrit la clé `microservices:{nom}`. Il se déclare chez le service qui envoie
et chez ceux qui lisent, et l'ordre ne vaut qu'à l'intérieur d'un même flux : lisez
[une source sur son propre flux](/fr/talk/copies#une-source-sur-son-propre-flux) avant d'en ajouter un.

## Les tables

| Table | Créée avec | Contenu |
|---|---|---|
| `event_publications` | `EVENT_STREAM_RELIABLE_PUBLISH` | événements marqués, avec leur état d'envoi |
| `event_consumptions` | `EVENT_STREAM_HANDLE_ONCE` | traitements déjà faits |

Champs de `event_publications` : `sequence` (clé), `id` (créé à l'émission, il voyage dans
l'enveloppe), `name`, `payload`, `version`, `stream`, `emitted_at`, `published_at` (vide tant que
l'événement n'est pas parti), `stream_id` (identifiant de l'entrée dans Redis), `attempts`,
`last_error`.

Si ces noms entrent en conflit avec les vôtres, changez-les avec
`tables(publications, consumptions)` dans le fichier de configuration.
