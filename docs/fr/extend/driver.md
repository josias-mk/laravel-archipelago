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
    pub emitted_at: String,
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

pub trait StreamTransport: Send + Sync + 'static {
    async fn publish(&self, envelopes: &[Envelope]) -> Published;

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()>;
}
```

| Méthode | Ce qu'elle doit faire |
|---|---|
| `publish` | écrire en JSON, sans les transformer, les enveloppes d'un même flux, dans l'ordre, et s'arrêter au premier refus, pour qu'aucun événement ne passe devant un refusé ; rendre la place que le serveur a donnée à chaque envoyé, s'il en donne une (Redis : l'identifiant d'entrée), et l'erreur du refus. Un envoi d'un seul événement est une liste d'un élément. Le pilote Redis envoie toute la liste en un seul échange |
| `consume` | lire jusqu'à ce que `consumer.stopping()` soit vrai |

`consume` garde une position de lecture par `consumer.name()`, remet chaque enveloppe à
`consumer.deliver()` et ne l'acquitte que si cet appel réussit.

Le pilote s'enregistre par `app.stream().extend(nom, fabrique)`, depuis le fournisseur de sa
bibliothèque, comme Laravel Rust enregistre un envoi de mails par `app.mail().extend("postmark", …)`.
Un flux l'utilise avec `EVENT_STREAM_TRANSPORT_DRIVER=nom`, comme `MAIL_MAILER=postmark` choisit cet envoi. La
fabrique ne tourne qu'au premier événement. `app.stream()` vient du trait
`laravel_microservice::RegistrarExt`, que le fournisseur importe ;
[la fin de cette page](#ou-le-paquet-range-les-pilotes) montre où le paquet range les pilotes.

La conduite après un échec ne demande rien au pilote : `consumer.deliver()` l'applique. Avec `block`,
il échoue au premier handler en échec, et le pilote laisse l'événement en attente pour le relire. Avec
`skip` et `defer`, il exécute tous les handlers, note ceux qui ont échoué s'il s'agit de `defer`, puis
réussit, et le pilote confirme l'événement.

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

// dans StreamTransport
fn keeps_a_single_reader(&self) -> bool;
async fn skip_oldest(&self, consumer: &str) -> laravel::Result<Option<Envelope>>;
async fn skip_until(&self, consumer: &str, until: Position) -> laravel::Result<u64>;
async fn status(&self, consumer: &str) -> laravel::Result<Option<StreamStatus>>;
```

| Méthode | Active | Sans elle |
|---|---|---|
| `keeps_a_single_reader` | `EVENT_STREAM_CONSUMER_SINGLE=true` | `stream:consume` refuse de lire |
| `skip_oldest`, `skip_until` | `stream:skip` | la commande échoue |
| `status` | `stream:status` | le retard du service s'affiche comme inconnu |

Un pilote qui répond `true` à `keeps_a_single_reader` lit seul quand `consumer.single()` est
vrai : le pilote Redis prend une clé de verrou, un pilote RabbitMQ prendrait l'option « Single Active
Consumer » du serveur. En prenant la main, il reprend ce que le service avait en cours avant de lire
les nouveaux événements. Avec `block`, il attend `consumer.wait_after(échecs)` entre deux essais.

Le `Consumer` porte aussi les réglages de lecture communs à tous les pilotes, que chacun applique avec
les moyens de son serveur : `consumer.wait_time()` (attente d'un nouvel événement),
`consumer.batch_count()` (événements lus à la fois) et `consumer.takeover_time()` (délai avant de
reprendre ce qu'un processus arrêté tenait).

`stream:trim`, `stream:export` et `stream:replay` ajoutent chacune la leur, de la même façon.

## Les appels

```rust
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Call {
    pub host: String,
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

Il s'enregistre par `app.rpc().extend(nom, fabrique)`, depuis le fournisseur de sa bibliothèque, et
les appels l'utilisent avec `RPC_DRIVER=nom`.

Il doit aussi fournir le côté appelé : il reconstruit le même `Call`, en-têtes compris, et le passe à
`laravel_microservice::rpc::answer(call)`, qui vérifie le message, exécute la fonction `#[answers]` et
rend sa réponse comme `invoke` : `laravel::Result<Option<serde_json::Value>>`.
C'est au pilote d'authentifier l'appelant avant cela. Écrire son nom dans une configuration ne suffit
donc pas à joindre un service : chaque service appelé doit avoir ce côté en marche.

Les en-têtes d'un appel, comme ceux d'une enveloppe, doivent arriver tels quels : le paquet y met la
trace de la demande, que le service appelé reprend.

## Les archives

```rust
pub trait ArchiveStore: Send + Sync + 'static {
    async fn write(&self, target: &str, envelopes: &[Envelope]) -> laravel::Result<()>;

    async fn read(&self, source: &str) -> laravel::Result<Vec<Envelope>>;
}
```

Le stockage `file`, une enveloppe par ligne, est fourni. Un autre s'enregistre par
`app.archives().extend(nom, fabrique)`, et `EVENT_STREAM_ARCHIVE_DRIVER=nom` le choisit.

## Un exemple complet : NATS

[NATS](https://docs.nats.io/) est un serveur de messages que tous les services joignent, comme ils
joignent Redis. La bibliothèque ci-dessous, `laravel-microservice-nats`, fait passer les événements
par JetStream, la partie de NATS qui garde les messages, et les appels par la demande-réponse de NATS.
Les services ne changent pas : seuls leurs fournisseurs et leur `.env` changent.

```
iam émet « Ada inscrite »
  ─► JetStream, flux MICROSERVICE, sujet microservice.events
       (l'id de l'enveloppe sert d'id au message : envoyé deux fois, il n'est gardé qu'une)
notifications lit avec son consommateur durable « notifications »  ─► sa propre position
analytics     lit avec son consommateur durable « analytics »      ─► sa propre position
  ├─ traité ─► confirmé
  └─ échec  ─► refusé, renvoyé 5 s plus tard ; un seul message en cours : l'ordre tient

analytics appelle iam : Grants { user_id: 42 }
  ─► demande NATS sur le sujet iam.rpc.1.grants ─► iam écoute ce sujet et répond
```

Elle s'appuie sur [`async-nats`](https://docs.rs/async-nats), le client NATS officiel pour Rust, qui
tourne sur Tokio comme Laravel Rust.

```toml
# laravel-microservice-nats/Cargo.toml
[package]
name = "laravel-microservice-nats"
version = "0.1.0"
edition = "2024"

[dependencies]
laravel-rust = { version = "0.1", default-features = false }
laravel-microservice = "0.1"
async-nats = "0.53"
futures = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

```rust
// laravel-microservice-nats/src/lib.rs
mod config;
mod listen_command;
mod rpc;
mod stream;

pub use config::Nats;
pub use rpc::{NatsRpc, listen};
pub use stream::NatsStream;

use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
// ajoute stream() et rpc() au Registrar de Laravel Rust
use laravel_microservice::RegistrarExt;

pub struct NatsServiceProvider;

impl ServiceProvider for NatsServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        // la commande nats:listen
        app.discover(env!("CARGO_CRATE_NAME"));

        // EVENT_STREAM_TRANSPORT_DRIVER=nats le choisit pour les événements
        app.stream().extend("nats", |app| async move {
            let nats = app.config().section::<Nats>();

            NatsStream::connect(&nats.stream_url, &nats.stream, &nats.subject).await
        });

        // RPC_DRIVER=nats le choisit pour les appels
        app.rpc().extend("nats", |app| async move {
            let nats = app.config().section::<Nats>();

            NatsRpc::connect(&nats.rpc_url).await
        });
    }
}
```

```rust
// laravel-microservice-nats/src/config.rs
use laravel::config::Section;

#[derive(Clone, Section)]
pub struct Nats {
    // le nom du service, qui préfixe les sujets de ses appels
    #[env("SERVICE_NAME", required)]
    pub service: String,
    // le serveur des événements et celui des appels : le même, ou deux différents
    #[env("EVENT_STREAM_TRANSPORT_NATS_URL", default = "nats://127.0.0.1:4222")]
    pub stream_url: String,
    #[env("RPC_NATS_URL", default = "nats://127.0.0.1:4222")]
    pub rpc_url: String,
    // le flux JetStream qui garde les événements
    #[env("EVENT_STREAM_TRANSPORT_NATS_STREAM", default = "MICROSERVICE")]
    pub stream: String,
    #[env("EVENT_STREAM_TRANSPORT_NATS_SUBJECT", default = "microservice.events")]
    pub subject: String,
}
```

**Les événements.** Chaque service garde sa position dans un consommateur durable qui porte son nom.
Un seul message est en cours à la fois (`max_ack_pending: 1`) : un message refusé revient avant les
suivants, et l'ordre du flux tient.

```rust
// laravel-microservice-nats/src/stream.rs
use std::time::Duration;

use async_nats::jetstream::consumer::{AckPolicy, pull};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::{self, AckKind, stream};
use futures::StreamExt;
use laravel_microservice::stream::{Consumer, Envelope, Published, StreamTransport};

pub struct NatsStream {
    jetstream: jetstream::Context,
    stream: String,
    subject: String,
}

impl NatsStream {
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
        })
    }
}

impl NatsStream {
    async fn publish_one(&self, envelope: &Envelope) -> laravel::Result<Option<String>> {
        let message = PublishMessage::build()
            .payload(serde_json::to_vec(envelope)?.into())
            .message_id(envelope.id.clone());

        // le second await attend que JetStream ait gardé le message ; il rend son numéro dans le flux
        let ack = self.jetstream.send_publish(self.subject.clone(), message).await?.await?;

        Ok(Some(ack.sequence.to_string()))
    }
}

impl StreamTransport for NatsStream {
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

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        let stream = self.jetstream.get_stream(&self.stream).await?;
        let durable = stream
            .get_or_create_consumer(
                consumer.name(),
                pull::Config {
                    durable_name: Some(consumer.name().to_owned()),
                    ack_policy: AckPolicy::Explicit,
                    max_ack_pending: 1,
                    ..Default::default()
                },
            )
            .await?;

        while !consumer.stopping() {
            // attend au plus 5 s un message, puis regarde de nouveau si le service s'arrête
            let mut batch = durable
                .fetch()
                .max_messages(1)
                .expires(Duration::from_secs(5))
                .messages()
                .await?;

            while let Some(message) = batch.next().await {
                let message = message?;
                let envelope: Envelope = serde_json::from_slice(&message.payload)?;

                match consumer.deliver(&envelope).await {
                    Ok(()) => message.ack().await?,
                    Err(_) => {
                        message
                            .ack_with(AckKind::Nak(Some(Duration::from_secs(5))))
                            .await?
                    }
                }
            }
        }

        Ok(())
    }
}
```

**Les appels.** L'appelant envoie une demande NATS. Le service appelé écoute ses sujets dans un
processus lancé à côté de son serveur, comme le lecteur d'événements.

```rust
// laravel-microservice-nats/src/rpc.rs
use futures::StreamExt;
use laravel_microservice::rpc::{self, Call, RpcTransport};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// la réponse sur le fil : la réponse d'iam, ou son refus
#[derive(Serialize, Deserialize)]
enum Reply {
    Answer(Option<Value>),
    Failure(String),
}

pub struct NatsRpc {
    client: async_nats::Client,
}

impl NatsRpc {
    pub async fn connect(url: &str) -> laravel::Result<Self> {
        Ok(Self {
            client: async_nats::connect(url).await?,
        })
    }
}

fn subject(service: &str, version: u32, message: &str) -> String {
    format!("{service}.rpc.{version}.{message}")
}

impl RpcTransport for NatsRpc {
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
// laravel-microservice-nats/src/listen_command.rs
use laravel::config::Section;
use laravel::console::{Console, command};

use crate::{Nats, listen};

/// Répondre aux appels reçus par NATS.
#[command("nats:listen")]
pub async fn nats_listen(console: &mut Console, nats: Section<Nats>) -> laravel::Result<()> {
    console.line(format!("{} écoute ses appels sur {}", nats.service, nats.rpc_url));

    listen(&nats.rpc_url, &nats.service).await
}
```

**Dans un service :**

```rust
// services/iam/src/app.rs
use common::foundation::FoundationServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_microservice::MicroserviceServiceProvider;
use laravel_microservice_nats::NatsServiceProvider;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(MicroserviceServiceProvider);
        providers.add(NatsServiceProvider);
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

Comment ce pilote tient chaque garantie :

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

Laravel Rust range ses propres pilotes (mails, cache, sessions) dans des places de son `Registrar`
qu'une bibliothèque ne peut pas ajouter. Le paquet tient donc sa propre liste, un nom par pilote,
dans laquelle `extend` range la fabrique et que le paquet relit au premier envoi. Pour les
événements :

```
fournisseur NATS : app.stream().extend("nats", fabrique)  ─► liste : « nats » ─► fabrique
.env             : EVENT_STREAM_TRANSPORT_DRIVER=nats
premier événement : le paquet cherche « nats » dans la liste, appelle la fabrique, garde le transport
```

```rust
// laravel-microservice/src/stream/drivers.rs
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use laravel::container::Container;

use crate::stream::{Envelope, StreamTransport};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// la même chose que StreamTransport, sous une forme qu'une liste peut ranger
trait AnyStreamTransport: Send + Sync {
    fn publish<'a>(&'a self, envelope: &'a Envelope) -> BoxFuture<'a, laravel::Result<()>>;
}

impl<T: StreamTransport> AnyStreamTransport for T {
    fn publish<'a>(&'a self, envelope: &'a Envelope) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamTransport::publish(self, envelope))
    }
}

type Factory = Box<
    dyn Fn(Container) -> BoxFuture<'static, laravel::Result<Arc<dyn AnyStreamTransport>>>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct StreamDrivers {
    factories: HashMap<String, Factory>,
}

impl StreamDrivers {
    pub fn extend<T, F, Fut>(&mut self, name: &str, factory: F) -> &mut Self
    where
        T: StreamTransport,
        F: Fn(Container) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<T>> + Send + 'static,
    {
        self.factories.insert(
            name.to_owned(),
            Box::new(move |app| {
                let transport = factory(app);
                Box::pin(async move {
                    Ok(Arc::new(transport.await?) as Arc<dyn AnyStreamTransport>)
                })
            }),
        );
        self
    }
}

// une seule liste pour tout le processus
static STREAM_DRIVERS: OnceLock<Mutex<StreamDrivers>> = OnceLock::new();

pub(crate) fn stream_drivers() -> MutexGuard<'static, StreamDrivers> {
    STREAM_DRIVERS.get_or_init(Default::default).lock().unwrap()
}

// au premier événement : le transport que EVENT_STREAM_TRANSPORT_DRIVER nomme
pub(crate) async fn resolve(
    app: Container,
    name: &str,
) -> laravel::Result<Arc<dyn AnyStreamTransport>> {
    let make = {
        let drivers = stream_drivers();
        let factory = drivers
            .factories
            .get(name)
            .ok_or_else(|| laravel::Error::msg(format!("pilote d'événements inconnu : {name}")))?;
        factory(app)
    };

    make.await
}
```

```rust
// laravel-microservice/src/registrar.rs
use std::sync::MutexGuard;

use laravel::container::Registrar;

use crate::stream::drivers::{StreamDrivers, stream_drivers};

// importé par un fournisseur, il ajoute app.stream() au Registrar de Laravel Rust
pub trait RegistrarExt {
    fn stream(&mut self) -> MutexGuard<'static, StreamDrivers>;
}

impl RegistrarExt for Registrar {
    fn stream(&mut self) -> MutexGuard<'static, StreamDrivers> {
        stream_drivers()
    }
}
```

`app.rpc()` et `app.archives()` suivent le même modèle, avec leurs listes `RpcDrivers` et
`ArchiveStores`. Un nom sans pilote, comme `EVENT_STREAM_TRANSPORT_DRIVER=kafka`, empêche le service
de démarrer : « EVENT_STREAM_TRANSPORT_DRIVER is `kafka`, which isn't a registered stream transport ».

### Les publishers

Un publisher décide comment un événement émis quitte le service. Il se branche de la même façon, par
`app.stream().publisher(nom, fabrique)`, et `EVENT_STREAM_PUBLISHER_DRIVER=nom` le choisit :

```rust
pub trait Publisher: Send + Sync + 'static {
    // appelé par emit(), dans la transaction de l'appelant s'il y en a une
    async fn emit(&self, envelope: Envelope) -> laravel::Result<()>;

    // pour stream:status : les événements émis pas encore envoyés ; None s'il n'en garde pas
    async fn waiting(&self) -> laravel::Result<Option<u64>> { Ok(None) }
}
```

| Publisher | Fourni par | Ce qu'il fait |
|---|---|---|
| `polling` | `laravel-microservice-stream-publisher-polling`, défaut | écrit l'outbox dans la transaction ; sa commande `stream:publish` la lit dans l'ordre de `id` et envoie |
| `direct` | le cœur | envoie après le commit, sans outbox |
| un autre | une bibliothèque | par exemple une outbox réveillée par `NOTIFY` de PostgreSQL |

Pour envoyer, un publisher appelle `laravel_microservice::stream::send(&enveloppes)`, qui passe par le
transport choisi et rend un `Published`. Un publisher qui envoie plus tard apporte sa propre commande,
comme `polling` apporte `stream:publish`, et ses tables par des lignes de migration. Ses réglages
(pause, attentes entre deux essais) portent son nom : `EVENT_STREAM_PUBLISHER_{NOM}_…`, comme
`EVENT_STREAM_PUBLISHER_POLLING_SLEEP_TIME`.
