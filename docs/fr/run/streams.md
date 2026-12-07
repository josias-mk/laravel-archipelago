# Exploiter le flux d'événements

À la fin de cette page, vous savez ce qui grossit et comment le nettoyer, ce que devient un
événement dont le handler échoue, comment relire et comment archiver.

## Les processus à faire tourner

Comme `queue:work` pour les jobs, chaque service fait tourner des commandes longues, sous un
gestionnaire de processus :

| Commande | Quand | Rôle |
|---|---|---|
| `stream:publish` | avec `EVENT_STREAM_PUBLISHER_DRIVER=outbox` (le défaut) | envoie ce qu'un processus mort du service a laissé dans l'outbox |
| `stream:consume` | si le service lit des événements | les remet à ses handlers ; `--stream=shadows` pour un autre flux que `default`, dans un processus à part |

Chaque processus envoie ce qu'il émet juste après le commit. Sans `stream:publish`, ce qu'un processus
mort a laissé reste dans l'outbox : `stream:monitor` le compte dans « Not yet sent ». Arrêtés par Ctrl+C, `stream:publish` et `stream:consume` finissent ce qu'ils ont en cours,
comme `queue:work` finit ses jobs.

## Planifier

Le paquet ne planifie rien lui-même, et rien n'est effacé tout seul. Ajoutez à chaque service les
tâches qui le concernent :

```rust
// services/iam/src/console/mod.rs, avec les autres tâches
use laravel::schedule::{self, Schedule};
use laravel::time::{Dates, ToSpan};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // avec EVENT_STREAM_PUBLISHER_DRIVER=outbox (le défaut)
    schedule.command("stream:prune-publications").daily();
    // avec EVENT_STREAM_CONSUMER_DRIVER=inbox
    schedule.command("stream:prune-consumptions").daily();
    // avec des handlers en defer
    schedule.command("stream:flush-failures --hours=168").daily();
    // dans un seul service : iam ; analytics et notifications lisent le flux default.
    // garde 7 jours pour stream:replay : schedule:run recalcule la date à chaque passage
    let week_ago = laravel::now().minus(7.days()).datetime();
    schedule
        .command(format!("stream:trim --until='{week_ago}' --services=analytics,notifications"))
        .daily();
}
```

| Commande | Ce qu'elle évite |
|---|---|
| `stream:prune-publications` | une outbox sans fin |
| `stream:prune-consumptions` | une inbox sans fin |
| `stream:flush-failures --hours=168` | des échecs gardés sans fin |
| `stream:trim` | un flux qui remplit la mémoire de Redis |

`stream:prune-publications` retire les anciennes lignes publiées, jamais celles dont l'envoi reste à faire.
`stream:prune-consumptions` garde les lignes `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` (7 jours) :
au-delà, un événement relu serait traité de nouveau. Avec `direct`, les traitements `handle_once`
gardés par le transport expirent d'eux-mêmes après la même durée.
`stream:trim` ne retire que ce que tous les services qui lisent le flux ont confirmé, et rien
après `--until` : la date de la tâche garde 7 jours, ce que `stream:replay` peut relire. Redis ne connaît un service qu'à son premier
`stream:consume` : `--services` nomme les services qui lisent le flux, et `stream:trim` ne retire rien
tant que l'un d'eux ne l'a jamais lu.

## Un handler qui échoue

Un handler qui échoue est retenté jusqu'à `tries` fois, avec une attente entre deux essais ; puis sa
règle s'applique. Les trois se règlent sur le handler, sinon sur la déclaration du flux, sinon par les
réglages du service :

```rust
// services/analytics/src/handlers.rs
#[stream_handler(tries = 3, backoff = [10.seconds(), 1.minutes()], on_failure = defer)]
pub async fn record_signup(event: UserRegistered) -> laravel::Result<()> {
    // …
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

Pendant qu'un handler tourne ou attend, `stream:consume` redit au transport, tous les tiers de
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME`, qu'il tient encore l'événement. S'il n'y arrive pas pendant deux
tiers de ce délai, par exemple coupé de Redis, il arrête lui-même le handler : un autre processus ne
reprend l'événement qu'au bout du délai entier, et les deux ne tournent jamais en même temps.

### Avec `defer`

```
consumer direct          handler record_signup        transport Redis
 │── pull ───────────────────────────────────────────►│
 │◄── Ada ────────────────────────────────────────────│
 │── record_signup(Ada) ──►│ échoue 3 fois
 │── record_failure(Ada, record_signup, erreur) ─────►│ fiche dans stream:{stream}:{service}:failures
 │── acknowledge(Ada) ───────────────────────────────►│ les suivants sont lus
```

Si plusieurs handlers du service lisent cet événement, seul celui qui a échoué est gardé, et lui seul
sera relancé. Un échec par événement et par handler : livré de nouveau et en échec une seconde fois,
le même handler ajoute un échec au premier au lieu d'en créer un autre. L'échec garde le message
entier : `stream:trim` peut retirer l'événement du flux sans que la relance le perde. Avec le consumer
`inbox`, les échecs sont des lignes de sa table.

```shell
# les échecs d'analytics, les plus récents d'abord
./analytics stream:list-failures
# les renvoyer tous, ceux d'un événement, ou les choisir par nom d'événement et par handler
./analytics stream:retry-failures all
./analytics stream:retry-failures <identifiant de l'événement>
./analytics stream:retry-failures all --event=iam.user.registered --handler=record_signup
```

```
stream:retry-failures     consumer direct              transport Redis
 │── retry(échec d'Ada) ──►│
 │                         │── retry_failure ─────────►│ fiche copiée dans stream:{stream}:{service}:retries,
 │                         │                           │ puis effacée

stream:consume (consumer direct)   handler record_signup   transport Redis
 │── pull ───────────────────────────────────────────────►│
 │◄── Ada, pour record_signup seulement ──────────────────│
 │── record_signup(Ada) ──►│
 │── acknowledge ────────────────────────────────────────►│
```

La relance passe par les relances du service, que seul `analytics` lit : les autres services ne
reçoivent rien. Réussie, l'échec est fini ; ratée, il revient dans la liste avec un échec de plus.
Deux relances lancées en même temps ne renvoient un échec qu'une fois. Un handler renommé depuis
l'échec n'est plus trouvé : l'échec reste et la commande le signale.

Si l'échec ne peut pas être gardé, par exemple quand Redis ne répond pas, l'événement n'est pas
confirmé : il revient, comme avec `block`, jusqu'à ce que l'échec soit gardé.

`defer` ne garde pas l'ordre. Un événement relancé après de plus récents peut écraser une valeur.

### Débloquer un service

Avec `block`, un handler qui échoue toujours retient le flux. Pour débloquer le service avant d'avoir
corrigé :

```shell
# écarte le plus ancien en échec : ce service ne le traitera pas
./analytics stream:skip
# écarte tout jusqu'à une date, lu ou non
./analytics stream:skip --until="2026-12-02 12:00"
```

## Relire d'anciens événements

```shell
./analytics stream:replay --since="2026-12-02 09:00" --until="2026-12-02 10:00" --where=name=iam.user.registered
```

La commande lit une tranche du flux et la donne aux handlers du service. La position du service ne
bouge pas et les nouveaux événements continuent d'être traités. Un handler `handle_once` ignore ce
qu'il a déjà traité ; les autres sont exécutés de nouveau, et doivent le supporter.

## Voir où en est le service

```shell
# retard, échecs, envois pas encore partis
./analytics stream:monitor
# abandonner un échec sans le relancer, ou tous ceux de plus de deux jours
./analytics stream:forget-failure <identifiant de l'événement>
./analytics stream:flush-failures --hours=48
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
