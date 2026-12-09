# Brancher un service

À la fin de cette page, `analytics` charge le paquet, sait joindre `iam` et partage le flux avec les
autres services.

Un service reste une application Laravel Rust ordinaire. Vous y ajoutez le paquet et ses transports,
un nom, l'adresse de ceux qu'il appelle et un Redis commun.

## Les dépendances

```toml
# services/analytics/Cargo.toml, sous [dependencies]
laravel-archipelago = { version = "0.2", features = ["database"] }
laravel-archipelago-rpc-http = "0.2"
laravel-archipelago-stream-transport-redis = "0.2"
laravel-archipelago-stream-publisher-outbox = "0.2"
common = { path = "../../common" }
```

## Les fournisseurs

`analytics` active l'option `database` du cœur parce que `keep::<UserShadow>()` garde la copie des
utilisateurs dans la base d'`analytics`. L'outbox active aussi cette option pour sa propre table. Une
passerelle qui ne fait que des appels HTTP à `iam` utilise le cœur et `rpc-http` sans cette option ni
moteur de base de données Laravel Rust.

Le paquet, ses transports et le code commun s'activent par leurs fournisseurs :

```rust
// services/analytics/src/app.rs, les fournisseurs
use common::foundation::FoundationServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::ArchipelagoServiceProvider;
use laravel_archipelago_rpc_http::RpcHttpServiceProvider;
use laravel_archipelago_stream_publisher_outbox::OutboxPublisherServiceProvider;
use laravel_archipelago_stream_transport_redis::RedisStreamServiceProvider;

use crate::config::archipelago::archipelago;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
            providers.add(RpcHttpServiceProvider);
            providers.add(RedisStreamServiceProvider);
            providers.add(OutboxPublisherServiceProvider);
            providers.add(FoundationServiceProvider);
        })
        .with_config(archipelago)
}
```

`FoundationServiceProvider` vient de [`common`](/fr/talk/common#ce-que-foundation-ajoute) : il ajoute
à chaque service ce que tous partagent.

`OutboxPublisherServiceProvider` envoie les événements émis par une outbox, le choix par défaut. Il
apporte ses tables : `migrate` crée l'outbox, et la table des relais avec
`EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER=database` (le défaut). Le service n'écrit aucune migration
pour elles.

Un service qui envoie avec `EVENT_STREAM_PUBLISHER_DRIVER=direct` n'ajoute pas la bibliothèque, et
n'a pas ces tables.

## La configuration

Le fournisseur du paquet lit ses réglages dans le [`.env`](#l-environnement). Ce que le `.env` ne
sait pas dire va dans un fichier de configuration, que `configure()` passe à `with_config`, comme le
squelette de Laravel Rust passe ses routes à `with_routing` :

```rust
// services/analytics/src/config/archipelago.rs
use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    // l'adresse des services qu'analytics appelle : elle appartient au pilote HTTP
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    // l'utilisateur d'une demande est lu dans cette copie
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
```

```rust
// services/analytics/src/config/mod.rs, avec les autres fichiers de configuration
pub mod archipelago;
```

Seuls les services appelés ont besoin d'une adresse. `analytics` écoute les événements d'`iam` sans
avoir à le joindre pour cela.

## Le Redis commun

Le flux d'événements et les réponses gardées doivent être vus de tous les services. Chaque
bibliothèque ouvre sa connexion à l'adresse que son réglage lui donne : il n'y a rien à écrire dans
`src/config`. Les services qui partagent le même Redis écrivent la même adresse (voir « L'environnement »).

Ne réutilisez pas cette base pour les files de jobs : leurs clés n'ont aucun préfixe d'application,
et un service exécuterait les jobs d'un autre.

## L'environnement

```ini
# services/analytics/.env.example
SERVICE_NAME=analytics
SERVER_PORT=8003
DB_CONNECTION=postgres
DATABASE_URL=postgres://postgres@127.0.0.1/analytics
IAM_HOST=http://127.0.0.1:8001
# les mêmes dans tous les services ; RPC_SECRET aussi dans la passerelle
RPC_SECRET=un-long-secret-partage
GATEWAY_SECRET=un-autre-long-secret
EVENT_STREAM_TRANSPORT_DRIVER=redis
# le Redis commun à tous les services : le flux, puis les réponses gardées
EVENT_STREAM_TRANSPORT_REDIS_URL=redis://127.0.0.1:6379/5
RPC_CACHE_URL=redis://127.0.0.1:6379/5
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
