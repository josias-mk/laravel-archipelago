# Exploiter le flux d'événements

Cette page montre comment reprendre les envois après un arrêt, nettoyer les événements conservés,
relancer une fonction de traitement en échec, relire des événements et archiver le flux. Une fonction
qui traite un événement est appelée *handler*, comme `send_welcome` dans `notifications`.

## Les processus à faire tourner

Comme `queue:work` pour les jobs, chaque service fait tourner des commandes longues, sous un
gestionnaire de processus :

| Commande | Quand | Rôle |
|---|---|---|
| `stream:publish` | envoi `outbox` | reprend les publications après expiration de leur réservation |
| `stream:consume` | si le service lit des événements | les remet à ses handlers ; `--stream=shadows` pour un autre flux que `default`, dans un processus à part |

Avec l'envoi `outbox`, le publisher du processus d'inscription tente l'envoi après validation de la
transaction. Si ce processus s'arrête avant l'envoi, l'événement reste en base avec une réservation
qui expire. `stream:publish` reprend les publications dont la réservation a expiré. Sans cette
commande, ces publications restent affichées comme non envoyées par `stream:monitor`.
Un arrêt demandé par Ctrl+C permet aux commandes de terminer le travail en cours, comme `queue:work`
termine le job en cours.

## Planifier

Le paquet n'enregistre aucune tâche de nettoyage dans la planification. Ajoutez les tâches nécessaires
pour les lignes de réception déjà traitées, les échecs conservés et les anciens événements du flux :

```rust
// services/iam/src/console/mod.rs, alongside existing tasks
use laravel::schedule::{self, Schedule};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // When EVENT_STREAM_CONSUMER_DRIVER=inbox.
    schedule.command("stream:prune-consumptions").daily();
    // For handlers using defer.
    schedule.command("stream:flush-failures --hours=168").daily();
    // Run in iam only; analytics and notifications read the default stream.
    // Keep seven days available for stream:replay.
    schedule
        .command("stream:trim --hours=168 --services=analytics,notifications")
        .daily();
}
```

| Commande | Ce qu'elle évite |
|---|---|
| `stream:prune-consumptions` | une inbox sans fin |
| `stream:flush-failures --hours=168` | des échecs gardés sans fin |
| `stream:trim` | un flux qui remplit la mémoire de Redis |

L'outbox ne demande aucune commande de nettoyage : le publisher supprime les lignes dont l'envoi est confirmé.
`stream:prune-consumptions` garde les lignes `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` (7 jours) :
au-delà, un événement relu serait traité de nouveau. Avec `direct`, les traitements `handle_once`
gardés par le transport expirent d'eux-mêmes après la même durée.
`stream:trim` ne retire que ce que tous les services qui lisent le flux ont confirmé, et rien
après `--until` ou `--hours` (la date de la tâche, lue à chaque passage) : `--hours=168` garde 7 jours, ce que `stream:replay` peut relire. Redis ne connaît un service qu'à son premier
`stream:consume` : `--services` nomme les services qui lisent le flux, et `stream:trim` ne retire rien
tant que l'un d'eux ne l'a jamais lu.

## Un handler qui échoue

Dans l'exemple ci-dessous, le consumer réessaie `send_welcome` jusqu'à trois fois. Après le troisième
échec, la règle `defer` conserve l'échec pour une relance et permet le traitement des événements
suivants. `tries` fixe le nombre d'essais, `backoff` les attentes entre essais et `on_failure` la
conduite après les échecs. Le consumer prend les options du handler, puis celles du flux pour les
options absentes, puis les réglages de l'application :

```rust
// services/notifications/src/handlers/send_welcome.rs, with failure settings
use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel::{db, mail};
use laravel::time::ToSpan;
use laravel_archipelago::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// The table allows another row for Ada; handle_once filters repeated deliveries.
#[stream_handler(handle_once, tries = 3, backoff = [10.seconds(), 1.minutes()], on_failure = defer)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.user_id).await?;

    // The row, queued mail and event commit together.
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // The queued mail is released only after the transaction commits.
        mail::to(&user.email)
            .queue(Welcome { name: user.name.clone(), locale: user.locale.clone() })
            .await?;

        MailSent {
            notification_id: notification.id,
            user_id: user.id,
            kind: notification.kind,
        }
        .emit()
        .await?;

        Ok(())
    })
    .await
}
```

| Règle | Ce qui arrive au handler | Les événements suivants |
|---|---|---|
| `block` (défaut) | retenté jusqu'à réussir, `tries` ne compte pas | attendent |
| `skip` | abandonné pour cet événement | passent |
| `defer` | son échec est gardé pour une relance | passent |

Prenez `block` quand l'ordre compte, ou quand un service pas encore redéployé doit attendre un
événement qu'il ne sait pas encore lire. Si le service tourne en plusieurs processus, ou peut
redémarrer pendant qu'un événement bloque, ajoutez `EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true` : sans lui,
l'ordre n'est pas garanti entre les processus. Les autres handlers de l'événement, déjà passés, ne
sont pas relancés : seul celui qui échoue est retenté. `stream:monitor` affiche combien de fois
l'événement bloquant a été remis au service.

Le renouvellement de la réservation dépend du consumer :

```
consumer direct                 transport Redis
  │── renew(événement d'Ada) ─────►│ renouvelle la réservation des événements reçus
  │◄── réservation renouvelée ─────│

consumer inbox                  base de notifications
  │── renouveler la ligne ────────►│ actualise la réservation du traitement
  │── valider le traitement ──────►│ valide les écritures et l'état « traité » ensemble
```

Avec `direct`, le consumer demande au transport de renouveler la réservation pendant le traitement et
les attentes entre essais. `EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` fixe l'intervalle de renouvellement,
à 20 s par défaut. `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` fixe le délai avant reprise par un autre
processus, à 60 s par défaut. Après des échecs de renouvellement pendant la différence entre ces deux
durées, le consumer abandonne l'exécution en cours.

Avec `inbox`, le consumer renouvelle la réservation de la ligne en base pendant le traitement.
Avant de valider la transaction, le consumer vérifie que la réservation appartient encore à cette
exécution. Si un autre processus a repris la ligne, les écritures de cette transaction sont annulées.

### Avec `defer`

Après l'épuisement des essais de `send_welcome`, le consumer `direct` construit un enregistrement
contenant l'événement `UserRegistered`, le nom `send_welcome` et les informations sur l'erreur.
Le consumer appelle `record_failure`, la méthode du transport chargée de conserver cet échec.
Le transport Redis est le code qui écrit ces données dans le serveur Redis ; le transport ne
décide pas si `send_welcome` a échoué.

```
consumer direct       send_welcome       transport Redis       serveur Redis
 │── exécuter ───────────►│                    │                    │
 │◄── erreur ────────────│                    │                    │
 │ réessaie selon les réglages                │                    │
 │── record_failure ─────────────────────────►│                    │
 │                                           │── écrit l'échec ──►│
 │                                           │◄── confirmation ──│
 │◄── stockage terminé ───────────────────────│                    │
 │── acknowledge ────────────────────────────►│                    │
```

Le consumer confirme la réception après le stockage de l'échec. Si ce stockage échoue, le consumer
ne confirme pas l'événement : le travail à reprendre n'est pas abandonné.

Si plusieurs handlers du service lisent cet événement, seul celui qui a échoué est gardé, et lui seul
sera relancé. Un échec par événement et par handler : livré de nouveau et en échec une seconde fois,
le même handler ajoute un échec au premier au lieu d'en créer un autre. L'échec garde le message
entier : `stream:trim` peut retirer l'événement du flux sans que la relance le perde. Avec le consumer
`inbox`, les échecs sont des lignes de sa table.

```shell
# List notifications failures, newest first.
./notifications stream:list-failures
# Retry all failures or filter by event ID, event name and handler.
./notifications stream:retry-failures all
./notifications stream:retry-failures <identifiant de l'événement>
./notifications stream:retry-failures all --event=iam.user.registered --handler=send_welcome
```

```
commande de relance       consumer direct       transport Redis
 │── relancer l'échec ────────►│                       │
 │                            │── retry_failure ─────►│ prépare la lecture de l'échec
 │                            │                       │ et retire l'échec de la liste

stream:consume (consumer direct)   handler send_welcome     transport Redis
 │── pull ───────────────────────────────────────────────►│
 │◄── UserRegistered, pour send_welcome seulement ────────────────│
 │── send_welcome ─────────►│
 │── acknowledge ────────────────────────────────────────►│
```

Avec `direct` et Redis, le transport copie l'événement dans le flux de relance de `notifications`, puis
retire la fiche d'échec. Le consumer de `notifications` lit ce flux et rappelle seulement `send_welcome`.
Les consumers des autres applications ne lisent pas ce flux de relance.

Avec `inbox`, la commande remet la ligne du traitement en attente dans la base de `notifications`. Le
consumer reprend cette ligne et lance le handler associé. Dans les deux cas, un nouvel échec remet
le traitement dans la liste avec un échec supplémentaire ; une réussite termine le traitement.
Deux commandes de relance simultanées ne remettent le même échec en attente qu'une fois. Si le handler
a été renommé, la commande signale le nom introuvable et conserve l'échec.

Si l'échec ne peut pas être gardé, par exemple quand Redis ne répond pas, l'événement n'est pas
confirmé : il revient, comme avec `block`, jusqu'à ce que l'échec soit gardé.

`defer` ne garde pas l'ordre. Un événement relancé après de plus récents peut écraser une valeur.

### Débloquer un service

Avec `block`, un handler qui échoue toujours retient le flux. Pour débloquer le service avant d'avoir
corrigé :

```shell
# Skip the oldest failed event for this service.
./notifications stream:skip
# Skip all events up to a date, including unread events.
./notifications stream:skip --until="2026-12-02 12:00"
```

## Relire d'anciens événements

```shell
./notifications stream:replay --since="2026-12-02 09:00" --until="2026-12-02 10:00" --where=name=iam.user.registered
```

La commande lit une tranche du flux et la donne aux handlers du service. La position du service ne
bouge pas et les nouveaux événements continuent d'être traités. Un handler `handle_once` ignore ce
qu'il a déjà traité ; les autres sont exécutés de nouveau, et doivent le supporter.

## Voir où en est le service

```shell
# Show lag, failures and pending publications.
./notifications stream:monitor
# Forget one failure without retrying, or failures older than two days.
./notifications stream:forget-failure <identifiant de l'événement>
./notifications stream:flush-failures --hours=48
```

Un service retiré garde sa position, et `stream:trim` conserve tout ce qu'il n'a pas lu. Retirez-le de
`--services`, puis supprimez son groupe dans chaque flux qu'il lisait, `{stream}` étant le nom du flux :

```shell
redis-cli -n 5 XGROUP DESTROY stream:{stream} analytics
```

## Archiver

```shell
./iam stream:export archives/events.jsonl --until="2026-12-01 00:00" --acknowledged --trim --services=analytics,notifications
./iam stream:import archives/events.jsonl
```

L'export copie le contenu du flux, une enveloppe par ligne, sur le disque de Laravel Rust que nomme
`EVENT_STREAM_ARCHIVE_DISK` (le disque par défaut quand il est vide). `--acknowledged` ne garde que ce
que tous les services qui lisent le flux ont confirmé ; avec `--until`, l'export s'arrête à la plus
ancienne des deux limites. `--trim` retire ensuite du flux exactement ce que l'export a lu : lancées
l'une après l'autre, `stream:export` puis `stream:trim` calculeraient chacune sa limite, et un
événement confirmé entre les deux serait retiré sans être archivé. L'import remet une archive dans ses flux, avec les mêmes
identifiants : tous les services la reçoivent de nouveau. Une archive ne garde pas les positions du
flux : à l'import, `--since` et `--until` prennent des dates. Pour qu'un seul service relise, prenez
`stream:replay`.
