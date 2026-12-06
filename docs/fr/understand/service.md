# Brancher un service

À la fin de cette page, `analytics` charge le paquet, sait joindre `iam` et partage le flux avec les
autres services.

Un service reste une application Laravel Rust ordinaire. Vous y ajoutez le paquet et ses transports,
un nom, l'adresse de ceux qu'il appelle et un Redis commun.

## Les dépendances

```toml
# services/analytics/Cargo.toml, sous [dependencies]
laravel-microservice = "0.1"
laravel-microservice-rpc-http = "0.1"
laravel-microservice-stream-transport-redis = "0.1"
laravel-microservice-stream-publisher-polling = "0.1"
common = { path = "../../common" }
```

## Les fournisseurs

Le paquet, ses transports et le code commun s'activent par leurs fournisseurs :

```rust
// services/analytics/src/app.rs
use common::foundation::FoundationServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_microservice::MicroserviceServiceProvider;
use laravel_microservice_rpc_http::RpcHttpServiceProvider;
use laravel_microservice_stream_publisher_polling::PollingPublisherServiceProvider;
use laravel_microservice_stream_transport_redis::RedisStreamServiceProvider;

use crate::config::microservice::microservice;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(MicroserviceServiceProvider);
            providers.add(RpcHttpServiceProvider);
            providers.add(RedisStreamServiceProvider);
            providers.add(PollingPublisherServiceProvider);
            providers.add(FoundationServiceProvider);
        })
        .with_config(microservice)
}
```

`FoundationServiceProvider` vient de [`common`](/fr/talk/common#ce-que-foundation-ajoute) : il ajoute
à chaque service ce que tous partagent.

`PollingPublisherServiceProvider` envoie les événements émis par une outbox, le choix par défaut. Il
apporte ses tables : `migrate` crée l'outbox, et la table des relais avec
`EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER=database` (le défaut). Le service n'écrit aucune migration
pour elles.

Un service qui envoie avec `EVENT_STREAM_PUBLISHER_DRIVER=direct` n'ajoute pas la bibliothèque, et
n'a pas ces tables.

## La configuration

Le fournisseur du paquet lit ses réglages dans le [`.env`](#l-environnement). Ce que le `.env` ne
sait pas dire va dans un fichier de configuration, que `configure()` passe à `with_config`, comme le
squelette de Laravel Rust passe ses routes à `with_routing` :

```rust
// services/analytics/src/config/microservice.rs
use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_microservice::Microservice;
use laravel_microservice_rpc_http::RpcHttp;

pub fn microservice(config: &mut Config, env: &Env) {
    // l'adresse des services qu'analytics appelle, que seul le pilote HTTP utilise
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    // l'utilisateur d'une demande est lu dans cette copie
    config.section_mut::<Microservice>().keep::<UserShadow>();
}
```

```rust
// services/analytics/src/config/mod.rs, avec les autres fichiers de configuration
pub mod microservice;
```

Seuls les services appelés ont besoin d'une adresse. `analytics` écoute les événements d'`iam` sans
avoir à le joindre pour cela.

## Le Redis commun

Le flux d'événements et les réponses gardées doivent être vus de tous les services. Donnez-leur une
connexion à part, `shared` :

```rust
// services/analytics/src/config/redis.rs
use laravel::config::redis::{ConnectionConfig, Redis};
use laravel::config::{self, Env};

#[config::section]
fn redis(env: &Env) -> Redis {
    let mut redis = Redis::from_env(env);
    let shared: String = env.require("SHARED_REDIS_URL");

    redis.add_connection("shared", ConnectionConfig::new(shared));

    redis
}
```

```rust
// services/analytics/src/config/mod.rs, avec les autres modules
mod redis;
```

Ne réutilisez pas cette base pour les files de jobs : leurs clés n'ont aucun préfixe d'application,
et un service exécuterait les jobs d'un autre.

## L'environnement

```ini
# services/analytics/.env
SERVICE_NAME=analytics
SERVER_PORT=8003
IAM_HOST=http://127.0.0.1:8001
# les mêmes dans tous les services ; RPC_SECRET aussi dans la passerelle
RPC_SECRET=un-long-secret-partage
GATEWAY_SECRET=un-autre-long-secret
SHARED_REDIS_URL=redis://127.0.0.1:6379/5
EVENT_STREAM_TRANSPORT_DRIVER=redis
EVENT_STREAM_CONSUMER_ON_FAILURE=defer
```

`SERVICE_NAME` est le nom que les autres utilisent. Il apparaît dans l'adresse de ses messages
(`/iam/rpc/1/grants`), sur les événements qu'il émet et sur sa position de lecture dans le flux :
le changer après la mise en production fait relire le flux depuis le début.

## Les tables

Les tables du paquet sont créées avec les vôtres :

```shell
laravel migrate
```

## Et ensuite

Le paquet trouve seul, au démarrage, les fonctions marquées `#[answers]` et `#[stream_handler]`,
comme Laravel Rust trouve les `#[listener]`. Vous n'avez rien à déclarer de plus. En revanche, Rust
ne compile que les modules déclarés : si vous oubliez la ligne `mod`, la fonction est ignorée sans
aucun message.
