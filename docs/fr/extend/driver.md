# Écrire un pilote

À la fin de cette page, vous savez quoi implémenter pour faire passer les appels ou les événements
par un autre moyen que ceux fournis, et ce que votre pilote doit garantir.

Pour remplacer HTTP par NATS, votre bibliothèque doit savoir envoyer une demande de permissions à
`iam` et rapporter la réponse à l'appelant. Pour remplacer Redis Streams, votre bibliothèque doit
savoir publier les événements et les livrer séparément à `notifications` et à `analytics`.
Ces bibliothèques sont des pilotes de transport : chaque pilote implémente l'interface d'appels ou
d'événements décrite ci-dessous, puis associe cette implémentation à un nom que la configuration
peut sélectionner.

Le transport des événements ne choisit pas quand publier ni comment traiter un échec : ces décisions
appartiennent respectivement au publisher, le composant chargé de l'envoi, et au consumer, le
composant chargé de la réception et de l'exécution des traitements. Un transport NATS peut ainsi
réutiliser l'envoi avec stockage `outbox` sans réécrire la reprise des publications interrompues.

## Les événements

```rust
// Serialized as JSON using the documented wire format.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Envelope {
    pub id: String,
    pub emitter: String,
    pub name: String,
    pub payload: serde_json::Value,
    pub headers: std::collections::BTreeMap<String, String>,
    // UTC timestamp with six fractional digits: 2026-12-02T09:14:03.512000Z.
    pub emitted_at: laravel::time::Timestamp,
    pub recipients: Vec<String>,
    pub stream: String,
    pub version: u32,
}

// One position per successful send, followed by the error that stopped publication.
#[derive(Default)]
pub struct Published {
    pub positions: Vec<Option<String>>,
    pub error: Option<laravel::Error>,
}

// A delivered event held by this process until acknowledged or released.
pub struct Pulled {
    pub stream: String,
    // Position assigned by the broker; the entry ID for Redis.
    pub position: String,
    // Absent if the broker removed the event while it was reserved.
    pub envelope: Option<Envelope>,
    // Set for a failed-handler retry; only that handler runs again.
    pub retry: Option<Failure>,
}

// Still held by this process, or taken over after the reservation expired.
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

Le consumer appelle le transport pour lire les événements, renouveler leur réservation et confirmer
leur réception. Le consumer choisit quand lancer `send_welcome` et comment réagir à un échec. Le
transport applique les opérations demandées avec les moyens de son serveur, Redis ou un autre système :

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
| `publish` | envoyer les enveloppes d'un flux dans l'ordre, jusqu'au premier refus |
| `pull` | fournir le prochain lot d'événements réservés à ce processus |
| `renew` | redire au serveur que ce processus tient encore ces événements ; `Lost` pour un événement qu'un autre a repris, sans jamais le lui reprendre |
| `acknowledge` | confirmer : l'événement ne revient plus ; `Lost` s'il n'était plus à ce processus, sans rien confirmer |
| `release` | rendre : l'événement revient au prochain `pull` |

`publish` envoie chaque enveloppe complète en JSON, avec son contenu et ses en-têtes, dans le flux
indiqué par son champ `stream`. L'envoi s'arrête au premier échec : l'événement d'inscription d'Ada
ne doit pas dépasser l'événement qui met à jour la copie d'Ada si cette mise à jour n'a pas été envoyée.

Votre méthode `publish` renvoie un résultat `Published`. La liste `positions` de ce résultat indique
les événements envoyés avec succès, dans le même ordre que le lot reçu. Une position est
l'identifiant attribué à un événement dans le flux par le serveur de messages.

Pour chaque événement envoyé, votre transport ajoute à `positions` l'identifiant retourné par le
serveur. Si le serveur ne retourne aucun identifiant, votre transport ajoute `None` : cet élément
compte quand même comme un envoi réussi. Au premier échec, votre transport renseigne `error` et
arrête l'envoi du lot.

Le publisher `outbox` compte les éléments de `positions` pour retirer de sa base les publications
envoyées. Cette liste doit donc contenir exactement un élément par envoi réussi, même quand le
serveur n'attribue pas d'identifiant.

Le consumer appelle `pull` pour obtenir les événements à traiter. Le paramètre `reader` indique
l'application destinataire, le processus qui lit et le flux demandé. Votre méthode doit réserver
les événements rendus à ce processus : un autre processus de la même application ne doit pas traiter
ces événements pendant cette réservation.

La lecture doit reprendre les événements non confirmés avant de livrer les nouveaux : d'abord ceux
déjà réservés à ce processus, puis ceux laissés par un processus dont la réservation a expiré.
Le délai `reader.takeover_time()` détermine quand cette reprise devient possible. La méthode doit
aussi fournir les événements remis en attente par `retry_failure` pour cette application ; leur
champ `retry` indique la fonction à relancer, sans rejouer les autres fonctions de traitement.

Le nombre d'événements rendus doit respecter `reader.pull_size()`. Quand aucun événement n'est
disponible, attendez au plus `reader.wait_time()` avant de rendre un lot vide : le consumer peut
alors vérifier sa demande d'arrêt avant de redemander des événements.

Chaque processus lit sous `reader.name()`, et chaque service garde sa propre position sous
`reader.service()`. Une attente du pilote passe par `reader.pause(durée)`, qui s'arrête dès que
`stream:consume` doit s'arrêter. Un travail de fond du pilote, comme la prolongation d'un verrou,
s'arrête quand `reader.liveness().is_alive()` devient faux : le processus ne lit plus.

Le pilote se déclare par `laravel_archipelago::stream_transport!`, dans sa bibliothèque, et un service
le choisit avec `EVENT_STREAM_TRANSPORT_DRIVER=nom`, ou pour un flux, par `Stream::driver("nom")`.
[La fin de cette page](#ou-le-paquet-range-les-pilotes) montre comment le paquet le retrouve.

Après un échec de `send_welcome`, le consumer décide des nouveaux essais et de la conduite à suivre :
attendre, abandonner ou conserver l'échec pour une relance. Avec la réception `direct`, le transport
doit fournir les opérations de stockage et de relance demandées par le consumer.

### Les garanties à tenir

Le paquet ne peut pas les vérifier : c'est à votre pilote de les tenir, ou de dire lesquelles il ne
tient pas.

- **Une livraison non confirmée peut être reprise.** Le transport conserve l'événement jusqu'à
  la confirmation du consumer. Un processus arrêté avant cette confirmation ne doit pas faire
  disparaître l'événement. Avec `inbox`, le consumer confirme après avoir conservé les traitements
  en base ; la confirmation ne signifie donc pas que toutes les fonctions ont déjà réussi.
- **Les événements d'un flux arrivent dans l'ordre où ils ont été annoncés.** Sans cela, « Ada est
  inscrite » peut passer avant « la copie d'Ada change » : la copie est encore vide, et le mail ne
  part pas.
- **Chaque service lit tous les événements du flux, à son rythme, sans en prendre aux autres
  services.** Une annonce de modification d'utilisateur doit pouvoir mettre à jour les copies de
  `notifications` et d'`analytics`. La lecture de cette annonce par l'une des applications ne doit
  pas retirer l'annonce à l'autre.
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

// Stored by the transport until retried or forgotten.
pub struct Failure {
    pub envelope: Envelope,
    pub handler_name: String,
    pub last_error: String,
    pub failure_count: u32,
    pub first_failed_at: laravel::time::Timestamp,
    pub last_failed_at: laravel::time::Timestamp,
}

// Methods on StreamTransport.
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

Avec la réception `direct`, le consumer est le composant qui exécute les fonctions de traitement.
Quand une fonction épuise ses essais avec la règle `defer`, le consumer construit un `Failure` :
l'événement complet, le nom de la fonction, l'erreur, le compteur d'échecs et les dates.
Le consumer appelle alors votre méthode `record_failure` pour conserver ces données avant de
confirmer la réception de l'événement. Votre transport n'a pas à détecter l'erreur de traitement.

Votre méthode `record_failure` doit distinguer les échecs par service, événement et fonction.
Si le même traitement échoue de nouveau, la méthode augmente le compteur et met à jour l'erreur.
Le transport Redis écrit ces données dans Redis ; un autre pilote doit fournir le stockage
correspondant pour permettre `defer` avec la réception `direct`.

La commande `stream:retry-failures` appelle le consumer, qui appelle votre méthode `retry_failure`.
Cette méthode retire l'échec conservé et prépare sa lecture par `pull`, avec le champ `retry`
contenant le `Failure`. Le consumer retrouve ainsi la fonction à réexécuter, sans lancer les autres
fonctions associées à l'événement. Si l'échec a déjà été relancé ou supprimé, `retry_failure` répond
`false` ; deux commandes simultanées ne doivent pas préparer deux relances du même échec.

Votre méthode `record_handled` conserve la réussite d'une fonction pendant la durée `ttl`, fournie
par le consumer pour la protection `handle_once` contre les doubles traitements.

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

Le consumer appelle `renew` toutes les `reader.heartbeat_time()` pendant le traitement : cet
intervalle entre deux prolongations doit être plus court que `reader.takeover_time()`, pour éviter
qu'un autre processus reprenne un événement encore en cours de traitement.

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

Un transport d'appels a deux côtés : l'envoi chez l'appelant et la réception chez `iam`. Pour une
demande `Grants`, qui demande les permissions d'un utilisateur, le trajet est le suivant :

```text
appelant                  transport choisi           réception chez iam
   |-- rpc::send(Grants) ---->|                              |
   |                         |-- demande pour iam --------->|
   |                         |                              |-- rpc::answer(call)
   |                         |                              |   lance la fonction de réponse
   |                         |<-- réponse JSON -------------|
   |<-- permissions ---------|                              |
```

Le paquet prépare un `Call`, la demande complète avec le destinataire, le nom du message, sa version,
son contenu et ses en-têtes. Votre méthode `invoke` doit acheminer cette demande et attendre la
réponse. Avec HTTP, la configuration `RpcHttp::service` associe `iam` à une adresse de serveur.
Dans l'exemple NATS ci-dessous, `invoke` envoie la demande sur le sujet `iam.rpc.1.grants` ; un sujet
est le nom auquel NATS adresse les messages.

Chez `iam`, votre bibliothèque doit fournir le code qui écoute les demandes, authentifie l'appelant
et retrouve le `Call` transmis. La fonction du cœur `rpc::answer(call)` choisit alors la fonction
annotée `#[answers]`, chargée de répondre au message. Votre code de réception renvoie le résultat à
`invoke`, qui rend la réponse JSON à l'appelant. Dans l'exemple NATS, la commande `nats:listen`
assure cette réception ; sélectionner NATS chez l'appelant ne lance pas cette commande chez `iam`.

Pour rendre votre transport sélectionnable, appelez la macro `laravel_archipelago::rpc_transport!`
dans votre bibliothèque. La macro associe un nom, par exemple `nats`, à la fonction qui construit
votre transport et au contrôle qui vérifie que sa bibliothèque a été activée dans l'application.
Le réglage `RPC_DRIVER=nats` demande ensuite au cœur d'utiliser cette implémentation pour les appels.
La section [d'enregistrement des pilotes](#ou-le-paquet-range-les-pilotes) détaille les trois arguments.

Les en-têtes d'un appel, comme ceux d'une enveloppe, doivent arriver tels quels : le paquet y met la
trace de la demande, que le service appelé reprend.

## Les archives

Le paquet n'a pas de pilote d'archive : `stream:export` et `stream:import` écrivent et lisent sur un
disque de Laravel Rust, celui que nomme `EVENT_STREAM_ARCHIVE_DISK` (le disque par défaut quand il est
vide). Un autre stockage, comme S3, est un disque de Laravel Rust de plus (`filesystem.md`).

## Un exemple complet : NATS

[NATS](https://docs.nats.io/) est un serveur de messages, comme Redis. L'exemple suivant montre deux
bibliothèques à écrire pour relier les applications à NATS :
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
  └─ rendu  ─► demande de remise en attente ; un seul message non confirmé à la fois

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
laravel-archipelago = "0.2"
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

// EVENT_STREAM_TRANSPORT_DRIVER=nats selects this driver when its provider is registered.
// The provider registers the NatsStream configuration section.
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
    // The JetStream stream that stores events.
    #[env("EVENT_STREAM_TRANSPORT_NATS_STREAM", default = "ARCHIPELAGO")]
    pub stream: String,
    #[env("EVENT_STREAM_TRANSPORT_NATS_SUBJECT", default = "archipelago.events")]
    pub subject: String,
}
```

`notifications` et `analytics` doivent recevoir chacune l'annonce qui met à jour leur copie d'Ada. Le transport
crée donc chez NATS une lecture mémorisée par nom d'application, appelée *consommateur durable* :
les confirmations de `notifications` ne font pas avancer la lecture d'`analytics`, et un redémarrage
retrouve la lecture déjà créée.

Dans le code ci-dessous, `max_ack_pending` est la limite NATS du nombre d'événements livrés sans
confirmation. La valeur fixée à un empêche NATS de livrer l'événement suivant avant la confirmation
du précédent. Cette limite porte sur la livraison ; avec `inbox`, la confirmation intervient après
le stockage en base, avant l'exécution des fonctions de traitement.

Le code garde chaque `Message`, l'objet livré par la bibliothèque NATS, jusqu'à la confirmation ou
la remise en attente. Quand le consumer Archipelago demande de prolonger la réservation pendant
`send_welcome`, le transport doit retrouver cet objet pour envoyer la prolongation à NATS.
La [documentation NATS](https://docs.nats.io/learn/jetstream/pull-consumers) décrit cette lecture
par demandes successives de messages.

Cette confirmation concerne la livraison de l'événement, pas la réussite de chaque fonction de
traitement. Avec le consumer `inbox`, Archipelago conserve dans la base de `notifications` une ligne
par événement et par fonction ; une erreur de `send_welcome` peut alors être relancée sans demander
à NATS de gérer les échecs des fonctions. Le transport ci-dessous fournit l'envoi, la lecture,
la prolongation, la confirmation et la remise en attente ; le stockage des traitements appartient
au consumer `inbox`.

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
    // Messages held by this application, indexed by stream sequence.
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

        // The second await confirms storage and returns the stream sequence.
        let ack = self.jetstream.send_publish(self.subject.clone(), message).await?.await?;

        Ok(Some(ack.sequence.to_string()))
    }
}

impl StreamTransport for NatsStreamTransport {
    // Send in order and stop at the first failure.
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
                    // An unacknowledged message becomes available after the takeover delay.
                    ack_wait: reader.takeover_time(),
                    max_ack_pending: 1,
                    ..Default::default()
                },
            )
            .await?;

        // Wait up to EVENT_STREAM_CONSUMER_WAIT_TIME for a message.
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
laravel-archipelago = "0.2"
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
        // Register the nats:listen command.
        app.discover(env!("CARGO_CRATE_NAME"));
    }
}

// RPC_DRIVER=nats selects this driver when its provider registers
// the RpcNats configuration section.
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

// Wire reply: iam's answer or an error.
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

// Receiver started with ./iam nats:listen.
pub async fn listen(url: &str, service: &str) -> laravel::Result<()> {
    let client = async_nats::connect(url).await?;
    // Each request goes to one of iam's listening processes.
    let mut requests = client
        .queue_subscribe(format!("{service}.rpc.>"), service.to_owned())
        .await?;

    while let Some(request) = requests.next().await {
        let Some(reply) = request.reply.clone() else {
            continue;
        };

        // Reply with an error without stopping the listener.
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

/// Answer calls received through NATS.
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
// services/iam/src/app.rs, using NATS instead of HTTP and Redis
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
- **Une livraison non confirmée revient.** NATS redonne un événement dont la livraison n'a pas été
  confirmée. Avec `inbox`, Archipelago confirme après stockage en base ; la relance d'une fonction
  échouée utilise ensuite ce stockage.
- **Les livraisons avancent une à une.** La limite `max_ack_pending` de l'exemple bloque la livraison
  suivante jusqu'à la confirmation de la précédente. Avec `inbox`, cette confirmation ne signifie
  pas que toutes les fonctions de traitement ont réussi.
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
    // Called by emit(), inside the caller's transaction when present.
    async fn emit(&self, envelope: Envelope) -> laravel::Result<()>;

    // For stream:monitor: pending publications, or None when not tracked.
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
    // stream:consume: receive, handle and acknowledge until shutdown.
    async fn consume(&self, reader: &Reader) -> laravel::Result<()>;
    // stream:list-failures, newest first.
    async fn failed(&self, stream: &str) -> laravel::Result<Vec<Failure>>;
    // stream:retry-failures: retry only the failed handler; false if already removed.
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
| `handler.name()` | son nom, par exemple `notifications::handlers::send_welcome` |
| `handler.options(&enveloppe)` | ses `HandlerOptions` : les siennes, puis celles du flux, puis celles du service |
| `handler.run(&enveloppe)` | un essai, entouré des intercepteurs du service puis des siens |

Le consumer applique lui-même `tries`, `backoff`, `on_failure` et `handle_once` : `HandlerOptions` les
donne déjà résolus par `tries()`, `backoff()` et `on_failure()`.
