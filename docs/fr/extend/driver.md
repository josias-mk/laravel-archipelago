# Écrire un pilote

À la fin de cette page, vous savez quoi implémenter pour faire passer les appels ou les événements
par un autre moyen que ceux fournis, et ce que votre pilote doit garantir.

Les appels et les événements passent chacun par une interface. Un pilote est une bibliothèque qui
l'implémente et l'enregistre sous un nom ; la configuration choisit ce nom. Le code des services ne
change pas.

## Les événements

```rust
// s'écrit en JSON tel que le décrit « Autres langages »
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Envelope {
    pub id: String,
    pub emitter: String,
    pub name: String,
    pub payload: serde_json::Value,
    pub headers: std::collections::BTreeMap<String, String>,
    // écrite en UTC avec six chiffres après la seconde : 2026-12-02T09:14:03.512000Z
    pub emitted_at: laravel::time::Timestamp,
    pub recipients: Vec<String>,
    pub stream: String,
    pub version: u32,
}

// ce qu'un envoi a donné : la place de chaque événement envoyé, dans l'ordre, puis l'erreur qui l'a arrêté
#[derive(Default)]
pub struct Published {
    pub positions: Vec<Option<String>>,
    pub error: Option<laravel::Error>,
}

// un événement tiré, que ce processus tient jusqu'à le confirmer ou le rendre
pub struct Pulled {
    pub stream: String,
    // la place que le serveur lui a donnée (Redis : l'identifiant d'entrée)
    pub position: String,
    // vide si le serveur l'a perdu pendant qu'il était tenu
    pub envelope: Option<Envelope>,
    // rempli quand stream:retry-failures l'a renvoyé : seul ce handler repart
    pub retry: Option<Failure>,
}

// encore à ce processus, ou repris par un autre après le délai de reprise
pub enum Hold {
    Held,
    Lost,
}

pub trait StreamTransport: Send + Sync + 'static {
    async fn publish(&self, envelopes: &[Envelope]) -> Published;
    async fn pull(&self, reader: &Reader) -> laravel::Result<Vec<Pulled>>;
    async fn renew(&self, reader: &Reader, pulled: &[Pulled]) -> laravel::Result<Vec<Hold>>;
    async fn acknowledge(&self, reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold>;
    async fn release(&self, reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold>;
}
```

Le transport ne décide rien : le consumer (`direct`, ou `inbox`) l'appelle, jamais l'inverse.

```
consumer direct            handler send_welcome        votre transport
 │── pull(reader) ─────────────────────────────────────►│ les prochains événements, tenus pour ce processus
 │◄── Ada ──────────────────────────────────────────────│
 │── send_welcome(Ada) ──►│
 │── renew(reader, [Ada]) ─────────────────────────────►│ toutes les reader.heartbeat_time(), pendant le handler
 │── acknowledge(reader, Ada) ─────────────────────────►│ Ada ne reviendra plus
```

| Méthode | Ce qu'elle doit faire |
|---|---|
| `publish` | écrire en JSON, sans les transformer, les enveloppes d'un même flux, dans l'ordre, et s'arrêter au premier refus, pour qu'aucun événement ne passe devant un refusé ; rendre la place que le serveur a donnée à chaque envoyé, s'il en donne une, et l'erreur du refus. Le flux est celui de l'enveloppe (`stream`) |
| `pull` | rendre les prochains événements du flux `reader.stream()` pour ce processus, et ceux que `retry_failure` a renvoyés au service ; d'abord ce que ce processus tient déjà, puis ce qu'un processus mort a laissé depuis `reader.takeover_time()`, puis les nouveaux, au plus `reader.pull_size()`. Sans événement, attendre au plus `reader.wait_time()` puis rendre une liste vide |
| `renew` | redire au serveur que ce processus tient encore ces événements ; `Lost` pour un événement qu'un autre a repris, sans jamais le lui reprendre |
| `acknowledge` | confirmer : l'événement ne revient plus ; `Lost` s'il n'était plus à ce processus, sans rien confirmer |
| `release` | rendre : l'événement revient au prochain `pull` |

Chaque processus lit sous `reader.name()`, et chaque service garde sa propre position sous
`reader.service()`. Une attente du pilote passe par `reader.pause(durée)`, qui s'arrête dès que
`stream:consume` doit s'arrêter. Un travail de fond du pilote, comme la prolongation d'un verrou,
s'arrête quand `reader.liveness().is_alive()` devient faux : le processus ne lit plus.

Le pilote se déclare par `laravel_archipelago::stream_transport!`, dans sa bibliothèque, et un service
le choisit avec `EVENT_STREAM_TRANSPORT_DRIVER=nom`, ou pour un flux, par `Stream::driver("nom")`.
[La fin de cette page](#ou-le-paquet-range-les-pilotes) montre comment le paquet le retrouve.

La conduite après un échec ne demande rien au pilote : le consumer retente le handler, puis, selon sa
règle, attend, abandonne, ou demande au transport de garder l'échec.

### Les garanties à tenir

Le paquet ne peut pas les vérifier : c'est à votre pilote de les tenir, ou de dire lesquelles il ne
tient pas.

- **Un événement n'est retiré du flux qu'une fois traité ; s'il échoue, il revient.** Il peut donc
  arriver qu'il soit traité deux fois. Sans cela, « Ada est inscrite » échoue chez `notifications`
  puis disparaît, et Ada ne reçoit jamais son mail de bienvenue.
- **Les événements d'un flux arrivent dans l'ordre où ils ont été annoncés.** Sans cela, « Ada est
  inscrite » peut passer avant « la copie d'Ada change » : la copie est encore vide, et le mail ne
  part pas.
- **Chaque service lit tous les événements du flux, à son rythme, sans en prendre aux autres
  services.** Sans cela, `notifications` et `analytics` se partagent les événements : le mail part,
  mais l'inscription n'arrive pas chez `analytics`, ou l'inverse.
- **Ce que le paquet ajoute à un événement arrive sans changement.** Le paquet y met notamment de
  quoi suivre une demande d'un service à l'autre. Sans cela, votre outil de suivi montre
  l'inscription d'Ada chez `iam`, mais pas ce qu'elle a déclenché chez `notifications` et
  `analytics`.

La page de votre pilote dit aussi ce que fait son serveur quand plusieurs instances d'un même service
lisent le flux.

### Les capacités facultatives

Ce sont des méthodes de `StreamTransport` qui ont un corps par défaut : un pilote ne les écrit que
s'il sait les tenir.

```rust
pub enum Position {
    At(laravel::time::Timestamp),
    Entry(String),
}

pub struct StreamStatus {
    pub lag: Option<u64>,
    pub pending: u64,
    pub oldest_tries: Option<u64>,
}

// gardé par le transport jusqu'à sa relance ou son oubli
pub struct Failure {
    pub envelope: Envelope,
    pub handler_name: String,
    pub last_error: String,
    pub failure_count: u32,
    pub first_failed_at: laravel::time::Timestamp,
    pub last_failed_at: laravel::time::Timestamp,
}

// dans StreamTransport
async fn leave(&self, reader: &Reader) -> laravel::Result<()>;
fn keeps_a_single_reader(&self) -> bool;
async fn skip_oldest(&self, service: &str, stream: &str) -> laravel::Result<Option<Envelope>>;
async fn skip_until(&self, service: &str, stream: &str, until: Position) -> laravel::Result<u64>;
async fn status(&self, service: &str, stream: &str) -> laravel::Result<Option<StreamStatus>>;
async fn record_failure(&self, service: &str, failure: &Failure) -> laravel::Result<()>;
async fn failures(&self, service: &str, stream: &str) -> laravel::Result<Vec<Failure>>;
async fn forget_failure(&self, service: &str, failure: &Failure) -> laravel::Result<bool>;
async fn retry_failure(&self, service: &str, failure: &Failure) -> laravel::Result<bool>;
fn read(&self, stream: &str, range: Range) -> BoxStream<'static, laravel::Result<Pulled>>;
async fn trim(&self, stream: &str, until: &Position) -> laravel::Result<u64>;
async fn was_handled(&self, service: &str, envelope: &Envelope, handler: &str) -> laravel::Result<bool>;
async fn record_handled(&self, service: &str, envelope: &Envelope, handler: &str, ttl: Duration) -> laravel::Result<()>;
```

| Méthode | Active | Sans elle |
|---|---|---|
| `leave` | un arrêt propre de `stream:consume` | ce que le processus tenait attend le délai de reprise |
| `keeps_a_single_reader` | `EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true` | `stream:consume` refuse de lire |
| `skip_oldest`, `skip_until` | `stream:skip` | la commande échoue |
| `status` | `stream:monitor` | le retard du service s'affiche comme inconnu |
| `record_failure`, `failures`, `forget_failure`, `retry_failure` | `defer` avec `direct`, et les commandes des échecs | un échec `defer` n'est pas gardé : l'événement revient, comme avec `block` |
| `was_handled`, `record_handled` | `handle_once` avec `direct` | le handler échoue à chaque livraison |
| `read` | `stream:replay`, `stream:export` | la commande échoue |
| `trim` | `stream:trim`, `stream:export --trim` | la commande échoue |

`record_failure` garde l'échec tel quel, ou, si le même handler a déjà échoué sur le même événement,
ajoute un à l'échec gardé. `retry_failure` retire l'échec et fait revenir son événement au prochain
`pull` du service, avec `retry` rempli ; il répond `false` si l'échec n'était plus là, pour que deux
relances simultanées ne le renvoient qu'une fois. `record_handled` garde la réussite pendant `ttl`.

`read` avec `range.acknowledged` et `trim` s'arrêtent tous deux avant le premier événement qu'un des
services qui lisent le flux n'a pas confirmé ; `range.until` et `until` ne font que les arrêter plus tôt.
Le pilote compare lui-même les deux limites : lui seul sait ordonner ses positions.

`read` rend les événements un à un. Le pilote les demande à son serveur comme celui-ci le permet : par
un curseur s'il en a un, sinon par lots dont il fixe lui-même la taille, comme le pilote Redis avec
`EVENT_STREAM_TRANSPORT_REDIS_READ_SIZE`. La commande qui lit ne garde qu'un événement à la fois.

Un pilote qui répond `true` à `keeps_a_single_reader` lit seul quand `reader.single_active()` est
vrai : le pilote Redis prend une clé de verrou, un pilote RabbitMQ prendrait l'option « Single Active
Consumer » du serveur. En prenant la main, il reprend ce que le service avait en cours avant de lire
les nouveaux événements.

Le `Reader` porte aussi les réglages de lecture communs à tous les pilotes, que chacun applique avec
les moyens de son serveur : `reader.wait_time()` (attente d'un nouvel événement),
`reader.pull_size()` (événements pris à chaque `pull`), `reader.takeover_time()` (délai avant de
reprendre ce qu'un processus arrêté tenait) et `reader.heartbeat_time()` (intervalle entre deux
signes de vie d'un processus, toujours plus court que le délai de reprise).

`stream:trim`, `stream:export` et `stream:replay` ajoutent chacune la leur, de la même façon.

## Les appels

```rust
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Call {
    pub service: String,
    pub message: String,
    pub version: u32,
    pub payload: serde_json::Value,
    pub headers: std::collections::BTreeMap<String, String>,
}

pub trait RpcTransport: Send + Sync + 'static {
    async fn invoke(&self, call: &Call) -> laravel::Result<Option<serde_json::Value>>;
}
```

Il se déclare par `laravel_archipelago::rpc_transport!`, dans sa bibliothèque, et les appels
l'utilisent avec `RPC_DRIVER=nom`. Le paquet ne lui donne que le nom du service appelé : trouver où le
joindre est son affaire. Le pilote HTTP lit l'adresse que le service a déclarée par
`RpcHttp::service("iam", …)` ; un pilote NATS en déduit un sujet.

Il doit aussi fournir le côté appelé : il reconstruit le même `Call`, en-têtes compris, et le passe à
`laravel_archipelago::rpc::answer(call)`, qui vérifie le message, exécute la fonction `#[answers]` et
rend sa réponse comme `invoke` : `laravel::Result<Option<serde_json::Value>>`.
C'est au pilote d'authentifier l'appelant avant cela. Écrire son nom dans une configuration ne suffit
donc pas à joindre un service : chaque service appelé doit avoir ce côté en marche.

Les en-têtes d'un appel, comme ceux d'une enveloppe, doivent arriver tels quels : le paquet y met la
trace de la demande, que le service appelé reprend.

## Les archives

Le paquet n'a pas de pilote d'archive : `stream:export` et `stream:import` écrivent et lisent sur un
disque de Laravel Rust, celui que nomme `EVENT_STREAM_ARCHIVE_DISK` (le disque par défaut quand il est
vide). Un autre stockage, comme S3, est un disque de Laravel Rust de plus (`filesystem.md`).

## Un exemple complet : NATS

[NATS](https://docs.nats.io/) est un serveur de messages que tous les services joignent, comme ils
joignent Redis. L'exemple tient en deux bibliothèques, une par famille comme celles du paquet :
`laravel-archipelago-stream-transport-nats` fait passer les événements par JetStream, la partie de
NATS qui garde les messages ; `laravel-archipelago-rpc-nats` fait passer les appels par la
demande-réponse de NATS. Un service prend l'une, l'autre ou les deux : `notifications` peut lire ses
événements sur NATS et appeler `iam` en HTTP. Les services ne changent pas : seuls leurs fournisseurs
et leur `.env` changent.

```
iam émet « Ada inscrite »
  ─► JetStream, flux ARCHIPELAGO, sujet archipelago.events
       (l'id de l'enveloppe sert d'id au message : envoyé deux fois, il n'est gardé qu'une)
notifications lit avec son consommateur durable « notifications »  ─► sa propre position
analytics     lit avec son consommateur durable « analytics »      ─► sa propre position
  ├─ traité ─► confirmé
  └─ échec  ─► refusé, renvoyé 5 s plus tard ; un seul message en cours : l'ordre tient

analytics appelle iam : Grants { user_id: 42 }
  ─► demande NATS sur le sujet iam.rpc.1.grants ─► iam écoute ce sujet et répond
```

Toutes deux s'appuient sur [`async-nats`](https://docs.rs/async-nats), le client NATS officiel pour
Rust, qui tourne sur Tokio comme Laravel Rust.

### Les événements : `laravel-archipelago-stream-transport-nats`

```toml
# laravel-archipelago-stream-transport-nats/Cargo.toml
[package]
name = "laravel-archipelago-stream-transport-nats"
version = "0.1.0"
edition = "2024"

[dependencies]
laravel-rust = { version = "0.1", default-features = false }
laravel-archipelago = "0.1"
async-nats = "0.53"
futures = "0.3"
serde_json = "1"
```

```rust
// laravel-archipelago-stream-transport-nats/src/lib.rs
mod config;
mod transport;

pub use config::NatsStream;
pub use transport::NatsStreamTransport;

use laravel::config::{Config, Env};
use laravel::container::Container;
use laravel::foundation::ServiceProvider;

pub struct NatsStreamServiceProvider;

impl ServiceProvider for NatsStreamServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }
}

// EVENT_STREAM_TRANSPORT_DRIVER=nats le choisit, chez un service qui a enregistré ce fournisseur :
// c'est lui qui pose la section NatsStream
laravel_archipelago::stream_transport! {
    name: "nats",
    enabled: |config: &Config| config.get::<NatsStream>().is_some(),
    make: |app: Container| async move {
        let nats = app.config().section::<NatsStream>();

        NatsStreamTransport::connect(&nats.url, &nats.stream, &nats.subject).await
    },
}
```

```rust
// laravel-archipelago-stream-transport-nats/src/config.rs
use laravel::config::Section;

#[derive(Clone, Section)]
pub struct NatsStream {
    #[env("EVENT_STREAM_TRANSPORT_NATS_URL", default = "nats://127.0.0.1:4222")]
    pub url: String,
    // le flux JetStream qui garde les événements
    #[env("EVENT_STREAM_TRANSPORT_NATS_STREAM", default = "ARCHIPELAGO")]
    pub stream: String,
    #[env("EVENT_STREAM_TRANSPORT_NATS_SUBJECT", default = "archipelago.events")]
    pub subject: String,
}
```

Chaque service garde sa position dans un consommateur durable qui porte son nom.
Un seul message est en cours à la fois (`max_ack_pending: 1`) : un message rendu revient avant les
suivants, et l'ordre du flux tient. NATS confirme un message par le message lui-même : le pilote garde
ceux qu'il a tirés jusqu'à leur confirmation. Il ne garde ni échecs ni réussites : avec lui, `defer`
et `handle_once` demandent le consumer `inbox`.

| Opération | Chez NATS JetStream |
|---|---|
| `pull` | `fetch` du consommateur durable du service |
| `renew` | `ack_with(AckKind::Progress)` |
| `acknowledge` | `ack` |
| `release` | `ack_with(AckKind::Nak(None))` |

```rust
// laravel-archipelago-stream-transport-nats/src/transport.rs
use std::collections::HashMap;
use std::sync::Mutex;

use async_nats::jetstream::consumer::{AckPolicy, pull};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::{self, AckKind, Message, stream};
use futures::StreamExt;
use laravel_archipelago::stream::{Envelope, Hold, Published, Pulled, Reader, StreamTransport};

pub struct NatsStreamTransport {
    jetstream: jetstream::Context,
    stream: String,
    subject: String,
    // ce que les processus de l'application tiennent, par numéro dans le flux
    held: Mutex<HashMap<String, Message>>,
}

impl NatsStreamTransport {
    pub async fn connect(url: &str, stream: &str, subject: &str) -> laravel::Result<Self> {
        let jetstream = jetstream::new(async_nats::connect(url).await?);

        jetstream
            .get_or_create_stream(stream::Config {
                name: stream.to_owned(),
                subjects: vec![subject.to_owned()],
                ..Default::default()
            })
            .await?;

        Ok(Self {
            jetstream,
            stream: stream.to_owned(),
            subject: subject.to_owned(),
            held: Mutex::default(),
        })
    }

    fn take(&self, pulled: &Pulled) -> Option<Message> {
        self.held.lock().expect("held").remove(&pulled.position)
    }
}

impl NatsStreamTransport {
    async fn publish_one(&self, envelope: &Envelope) -> laravel::Result<Option<String>> {
        let message = PublishMessage::build()
            .payload(serde_json::to_vec(envelope)?.into())
            .message_id(envelope.id.clone());

        // le second await attend que JetStream ait gardé le message ; il rend son numéro dans le flux
        let ack = self.jetstream.send_publish(self.subject.clone(), message).await?.await?;

        Ok(Some(ack.sequence.to_string()))
    }
}

impl StreamTransport for NatsStreamTransport {
    // un par un, dans l'ordre : le premier refus arrête l'envoi
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        let mut published = Published::default();
        for envelope in envelopes {
            match self.publish_one(envelope).await {
                Ok(position) => published.positions.push(position),
                Err(error) => {
                    published.error = Some(error);
                    break;
                }
            }
        }

        published
    }

    async fn pull(&self, reader: &Reader) -> laravel::Result<Vec<Pulled>> {
        let stream = self.jetstream.get_stream(&self.stream).await?;
        let durable = stream
            .get_or_create_consumer(
                reader.service(),
                pull::Config {
                    durable_name: Some(reader.service().to_owned()),
                    ack_policy: AckPolicy::Explicit,
                    // un message non confirmé revient à un autre processus après le délai de reprise
                    ack_wait: reader.takeover_time(),
                    max_ack_pending: 1,
                    ..Default::default()
                },
            )
            .await?;

        // attend au plus EVENT_STREAM_CONSUMER_WAIT_TIME un message
        let mut batch = durable
            .fetch()
            .max_messages(1)
            .expires(reader.wait_time())
            .messages()
            .await?;
        let mut pulled = Vec::new();
        while let Some(message) = batch.next().await {
            let message = message?;
            let position = message.info()?.stream_sequence.to_string();
            let envelope: Envelope = serde_json::from_slice(&message.payload)?;
            self.held.lock().expect("held").insert(position.clone(), message);
            pulled.push(Pulled {
                stream: reader.stream().to_owned(),
                position,
                envelope: Some(envelope),
                retry: None,
            });
        }

        Ok(pulled)
    }

    async fn renew(&self, _reader: &Reader, pulled: &[Pulled]) -> laravel::Result<Vec<Hold>> {
        let mut holds = Vec::new();
        for event in pulled {
            let message = self.held.lock().expect("held").get(&event.position).cloned();
            holds.push(match message {
                Some(message) => {
                    message.ack_with(AckKind::Progress).await?;
                    Hold::Held
                }
                None => Hold::Lost,
            });
        }

        Ok(holds)
    }

    async fn acknowledge(&self, _reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold> {
        let Some(message) = self.take(pulled) else {
            return Ok(Hold::Lost);
        };
        message.ack().await?;

        Ok(Hold::Held)
    }

    async fn release(&self, _reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold> {
        let Some(message) = self.take(pulled) else {
            return Ok(Hold::Lost);
        };
        message.ack_with(AckKind::Nak(None)).await?;

        Ok(Hold::Held)
    }
}
```

### Les appels : `laravel-archipelago-rpc-nats`

L'appelant envoie une demande NATS. Le service appelé écoute ses sujets dans un processus lancé à côté
de son serveur, comme le lecteur d'événements : `./iam nats:listen`. Comme `laravel-archipelago-rpc-http`,
la bibliothèque prend le nom du service dans la section `Archipelago`.

```toml
# laravel-archipelago-rpc-nats/Cargo.toml
[package]
name = "laravel-archipelago-rpc-nats"
version = "0.1.0"
edition = "2024"

[dependencies]
laravel-rust = { version = "0.1", default-features = false }
laravel-archipelago = "0.1"
async-nats = "0.53"
futures = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

```rust
// laravel-archipelago-rpc-nats/src/lib.rs
mod config;
mod listen_command;
mod transport;

pub use config::RpcNats;
pub use transport::{NatsTransport, listen};

use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

pub struct RpcNatsServiceProvider;

impl ServiceProvider for RpcNatsServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        // la commande nats:listen
        app.discover(env!("CARGO_CRATE_NAME"));
    }
}

// RPC_DRIVER=nats le choisit, chez un service qui a enregistré ce fournisseur : c'est lui qui pose la
// section RpcNats
laravel_archipelago::rpc_transport! {
    name: "nats",
    enabled: |config: &Config| config.get::<RpcNats>().is_some(),
    make: |app: Container| async move { NatsTransport::connect(&app.config().section::<RpcNats>().url).await },
}
```

```rust
// laravel-archipelago-rpc-nats/src/config.rs
use laravel::config::Section;

#[derive(Clone, Section)]
pub struct RpcNats {
    #[env("RPC_NATS_URL", default = "nats://127.0.0.1:4222")]
    pub url: String,
}
```

```rust
// laravel-archipelago-rpc-nats/src/transport.rs
use futures::StreamExt;
use laravel_archipelago::rpc::{self, Call, RpcTransport};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// la réponse sur le fil : la réponse d'iam, ou son refus
#[derive(Serialize, Deserialize)]
enum Reply {
    Answer(Option<Value>),
    Failure(String),
}

pub struct NatsTransport {
    client: async_nats::Client,
}

impl NatsTransport {
    pub async fn connect(url: &str) -> laravel::Result<Self> {
        Ok(Self {
            client: async_nats::connect(url).await?,
        })
    }
}

fn subject(service: &str, version: u32, message: &str) -> String {
    format!("{service}.rpc.{version}.{message}")
}

impl RpcTransport for NatsTransport {
    async fn invoke(&self, call: &Call) -> laravel::Result<Option<Value>> {
        let response = self
            .client
            .request(
                subject(&call.service, call.version, &call.message),
                serde_json::to_vec(call)?.into(),
            )
            .await?;

        match serde_json::from_slice(&response.payload)? {
            Reply::Answer(answer) => Ok(answer),
            Reply::Failure(message) => Err(laravel::Error::msg(message)),
        }
    }
}

// le côté appelé, lancé par ./iam nats:listen
pub async fn listen(url: &str, service: &str) -> laravel::Result<()> {
    let client = async_nats::connect(url).await?;
    // plusieurs processus d'iam se partagent les demandes : chacune va à un seul
    let mut requests = client
        .queue_subscribe(format!("{service}.rpc.>"), service.to_owned())
        .await?;

    while let Some(request) = requests.next().await {
        let Some(reply) = request.reply.clone() else {
            continue;
        };

        // une demande refusée répond un refus, elle n'arrête pas l'écoute
        let answer = match serde_json::from_slice::<Call>(&request.payload) {
            Ok(call) => match rpc::answer(call).await {
                Ok(answer) => Reply::Answer(answer),
                Err(error) => Reply::Failure(error.to_string()),
            },
            Err(error) => Reply::Failure(error.to_string()),
        };

        client.publish(reply, serde_json::to_vec(&answer)?.into()).await?;
    }

    Ok(())
}
```

```rust
// laravel-archipelago-rpc-nats/src/listen_command.rs
use laravel::config::Section;
use laravel::console::{Console, command};
use laravel_archipelago::Archipelago;

use crate::{RpcNats, listen};

/// Répondre aux appels reçus par NATS.
#[command("nats:listen")]
pub async fn nats_listen(
    console: &mut Console,
    archipelago: Section<Archipelago>,
    nats: Section<RpcNats>,
) -> laravel::Result<()> {
    console.line(format!("{} écoute ses appels sur {}", archipelago.name, nats.url));

    listen(&nats.url, &archipelago.name).await
}
```

### Dans un service

`iam` prend les deux bibliothèques :

```rust
// services/iam/src/app.rs, avec NATS à la place d'HTTP et de Redis
use common::foundation::FoundationServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::ArchipelagoServiceProvider;
use laravel_archipelago_rpc_nats::RpcNatsServiceProvider;
use laravel_archipelago_stream_transport_nats::NatsStreamServiceProvider;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(ArchipelagoServiceProvider);
        providers.add(NatsStreamServiceProvider);
        providers.add(RpcNatsServiceProvider);
        providers.add(FoundationServiceProvider);
    })
}
```

```ini
# services/iam/.env
EVENT_STREAM_TRANSPORT_DRIVER=nats
RPC_DRIVER=nats
EVENT_STREAM_TRANSPORT_NATS_URL=nats://nats.svc:4222
RPC_NATS_URL=nats://nats.svc:4222
```

Comment ces deux pilotes tiennent chaque garantie :

- **Chaque service lit tous les événements.** NATS garde pour chaque service, sous son nom, l'endroit
  où il en est de sa lecture.
- **Un événement échoué revient.** Un message que le service n'a pas déclaré traité lui est renvoyé.
- **L'ordre tient.** NATS ne remet au service qu'un message à la fois, et attend qu'il soit déclaré
  traité avant d'envoyer le suivant.
- **Ce que le paquet ajoute arrive sans changement.** L'événement et l'appel voyagent entiers, en
  JSON.

Avec NATS, la signature des appels n'a plus cours : c'est le serveur NATS qui authentifie chaque
service, par ses identifiants, et qui limite qui peut écrire sur `iam.rpc.>`.

## Où le paquet range les pilotes

Laravel Rust range ses propres pilotes (mails, cache, sessions) dans des places du `Registrar` de
chaque application, qu'une bibliothèque ne peut pas ajouter. Le paquet fait comme Laravel Rust pour
les canaux de notification d'un paquet (`#[notification::channel(name = "discord")]`) : chaque
pilote est inscrit dans un catalogue fixé quand le programme est construit, et une application n'a
un pilote que si elle a enregistré le fournisseur de sa bibliothèque. Rien ne change pendant que le
programme tourne, et deux applications du même processus, comme deux tests, ne voient pas les pilotes
l'une de l'autre.

```
bibliothèque NATS : stream_transport! { name: "nats", enabled: …, make: … }  ─► catalogue : « nats »
fournisseur NATS  : enregistré par notifications ─► la section NatsStream existe chez notifications
.env              : EVENT_STREAM_TRANSPORT_DRIVER=nats
démarrage         : « nats » est au catalogue, et `enabled` le dit présent chez notifications
premier événement : le paquet appelle `make`, garde le transport
```

`enabled` reçoit la configuration de l'application et dit si elle a le pilote ; le plus simple est
de regarder si la section de la bibliothèque est là. `make` reçoit le conteneur de l'application et
rend le pilote. `rpc_transport!`, `stream_publisher!` et `stream_consumer!` suivent le même modèle. Un nom sans pilote,
comme `EVENT_STREAM_TRANSPORT_DRIVER=kafka`, empêche le service de démarrer :
« EVENT_STREAM_TRANSPORT_DRIVER is `kafka`, which isn't a registered stream transport ».

### Les publishers

Un publisher décide comment un événement émis quitte le service. Il se déclare de la même façon, par
`laravel_archipelago::stream_publisher!`, et `EVENT_STREAM_PUBLISHER_DRIVER=nom` le choisit :

```rust
pub trait Publisher: Send + Sync + 'static {
    // appelé par emit(), dans la transaction de l'appelant s'il y en a une
    async fn emit(&self, envelope: Envelope) -> laravel::Result<()>;

    // pour stream:monitor : les événements émis pas encore envoyés ; None s'il n'en garde pas
    async fn waiting(&self) -> laravel::Result<Option<u64>> { Ok(None) }
}
```

| Publisher | Fourni par | Ce qu'il fait |
|---|---|---|
| `outbox` | `laravel-archipelago-stream-publisher-outbox`, défaut | écrit l'outbox dans la transaction et envoie juste après le commit ; sa commande `stream:publish` reprend ce qu'un processus mort a laissé |
| `direct` | le cœur | envoie après le commit, sans outbox |
| un autre | une bibliothèque | par exemple une outbox lue dans le journal de la base, comme Debezium |

Pour envoyer, un publisher appelle `laravel_archipelago::stream::send(&enveloppes)`, qui passe par le
transport choisi et rend un `Published`. Un publisher qui envoie plus tard apporte sa propre commande,
comme `outbox` apporte `stream:publish`, et ses tables par ses propres migrations. Ses réglages
(pause, attentes entre deux essais) portent son nom : `EVENT_STREAM_PUBLISHER_{NOM}_…`, comme
`EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME`.

### Les consumers

Un consumer décide comment le service reçoit ses événements. Il se déclare par
`laravel_archipelago::stream_consumer!`, et `EVENT_STREAM_CONSUMER_DRIVER=nom` le choisit. Le cœur
garde `stream:consume` et le nom des commandes des échecs, et les transmet au consumer choisi :

```rust
pub trait Consumer: Send + Sync + 'static {
    // stream:consume : tire, traite et confirme jusqu'à l'arrêt
    async fn consume(&self, reader: &Reader) -> laravel::Result<()>;
    // stream:list-failures, les plus récents d'abord
    async fn failed(&self, stream: &str) -> laravel::Result<Vec<Failure>>;
    // stream:retry-failures : chaque échec revient pour son handler seulement ; false s'il n'était plus là
    async fn retry(&self, failures: &[Failure]) -> laravel::Result<Vec<bool>>;
    // stream:forget-failure et stream:flush-failures
    async fn forget(&self, failures: &[Failure]) -> laravel::Result<u64>;
}
```

| Consumer | Fourni par | Ce qu'il fait |
|---|---|---|
| `direct` | le cœur, défaut | traite chaque événement dès qu'il le tire, puis le confirme ; ses échecs et ses réussites `handle_once` sont gardés par le transport |
| `inbox` | `laravel-archipelago-stream-consumer-inbox` | écrit l'événement dans sa table à l'arrivée, le confirme, le traite ; la ligne passe à faite dans la transaction du handler |

Un consumer lance les handlers du service par le module `laravel_archipelago::stream::handling`, que
`direct` et `inbox` utilisent tous les deux :

| Fonction | Ce qu'elle rend |
|---|---|
| `handling::handlers(&enveloppe)` | les handlers du service pour cet événement, aucun s'il est destiné à d'autres |
| `handling::handler(&enveloppe, nom)` | un handler par son nom, pour une relance |
| `handling::transport(flux)` | le transport du flux |
| `handling::receiving(&enveloppe, &travail)` | le travail, entouré des intercepteurs de réception |
| `handler.name()` | son nom, par exemple `analytics::handlers::record_signup` |
| `handler.options(&enveloppe)` | ses `HandlerOptions` : les siennes, puis celles du flux, puis celles du service |
| `handler.run(&enveloppe)` | un essai, entouré des intercepteurs du service puis des siens |

Le consumer applique lui-même `tries`, `backoff`, `on_failure` et `handle_once` : `HandlerOptions` les
donne déjà résolus par `tries()`, `backoff()` et `on_failure()`.
