# Exploiter le flux d'événements

À la fin de cette page, vous savez ce qui grossit et comment le nettoyer, ce que devient un
événement dont le handler échoue, comment relire et comment archiver.

## Les processus à faire tourner

Comme `queue:work` pour les jobs, chaque service fait tourner des commandes longues, sous un
gestionnaire de processus :

| Commande | Quand | Rôle |
|---|---|---|
| `stream:publish` | avec `EVENT_STREAM_PUBLISHER_DRIVER=polling` (le défaut) | envoie ce que le service a émis, depuis l'outbox |
| `stream:consume` | si le service lit des événements | les remet à ses handlers |

Sans `stream:publish`, les événements restent dans l'outbox : `stream:status` les compte dans « Not yet
sent ». Arrêté par Ctrl+C, `stream:publish` finit le passage en cours, comme `queue:work` finit ses
jobs.

## Planifier

Le paquet ne planifie rien lui-même, et rien n'est effacé tout seul. Ajoutez à chaque service les
tâches qui le concernent :

```rust
// services/iam/src/console/mod.rs, avec les autres tâches
use laravel::schedule::{self, Schedule};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // avec EVENT_STREAM_PUBLISHER_DRIVER=polling (le défaut)
    schedule.command("stream:prune-publications").daily();
    // avec EVENT_STREAM_CONSUMER_HANDLE_ONCE=true
    schedule.command("stream:prune-consumptions").daily();
    // avec EVENT_STREAM_CONSUMER_ON_FAILURE=defer
    schedule.command("stream:flush --hours=168").daily();
    // toujours
    schedule.command("stream:trim").daily();
}
```

| Commande | Ce qu'elle évite |
|---|---|
| `stream:prune-publications` | une outbox sans fin |
| `stream:prune-consumptions` | une table de traitements sans fin |
| `stream:flush --hours=168` | des échecs notés gardés sans fin |
| `stream:trim` | un flux qui remplit la mémoire de Redis |

`stream:prune-publications` retire les anciennes lignes publiées, jamais celles dont l'envoi reste à faire.
`stream:prune-consumptions` garde 7 jours : au-delà, un événement relu serait traité de nouveau par un
handler `handle_once`. `stream:trim` ne retire que ce que tous les services lecteurs ont confirmé.

## Un handler qui échoue

Chaque service choisit sa conduite, pour chaque flux qu'il lit.

| Valeur | Ce qui arrive à l'événement | Les suivants |
|---|---|---|
| `block` (défaut) | retenté jusqu'à réussir | attendent |
| `skip` | confirmé et abandonné | passent |
| `defer` | confirmé, échec noté | passent |

Prenez `block` quand l'ordre compte, ou quand un service pas encore redéployé doit attendre un
événement qu'il ne sait pas encore lire. Si le service tourne en plusieurs processus, ou peut
redémarrer pendant qu'un événement bloque, ajoutez `EVENT_STREAM_CONSUMER_SINGLE=true` : sans lui,
l'ordre n'est pas garanti entre les processus. L'attente entre deux essais se règle par
`EVENT_STREAM_CONSUMER_BACKOFF_TIMES`, et `stream:status` affiche combien de fois l'événement bloquant a été essayé.

### Avec `defer`

```
analytics lit « Ada inscrite »
  record_signup échoue ──► noté dans le Redis commun, sous microservice:failed:analytics
                           (le message entier, le handler, l'erreur, les dates du premier
                           et du dernier échec, le nombre d'échecs)
                      ──► le message est confirmé, les suivants sont lus
```

Si plusieurs handlers du service lisent cet événement, seul celui qui a échoué est noté, et lui seul
sera relancé. Une note par événement et par handler : livré de nouveau et en échec une seconde fois,
le même handler met à jour sa note au lieu d'en ajouter une. La note garde le message entier :
`stream:trim` peut retirer l'événement du flux sans que la relance le perde. Avec
`EVENT_STREAM_FAILED_DRIVER=database`, les notes vont dans la table `event_stream_failures` du service.

```shell
# les échecs d'analytics, les plus récents d'abord
./analytics stream:failed
# les relancer tous, ceux d'un événement, ou les choisir par nom d'événement et par handler
./analytics stream:retry all
./analytics stream:retry <identifiant de l'événement>
./analytics stream:retry all --event=iam.user.registered --handler=record_signup
```

La relance exécute le handler avec le message gardé et n'écrit rien dans le flux : les autres
services ne reçoivent rien. Réussie, elle retire la note ; ratée, elle garde la note avec la nouvelle
erreur. Une seule relance tourne à la fois par service. Un handler renommé depuis l'échec n'est plus
trouvé : la note reste et la commande le signale.

Si la note ne peut pas être écrite, par exemple quand Redis ne répond pas, l'événement n'est pas
confirmé : il revient, comme avec `block`, jusqu'à ce que la note s'écrive.

`defer` ne garde pas l'ordre. Un événement relancé après de plus récents peut écraser une valeur.

### Avec `block` ou `skip`

Avec `block`, l'événement entier revient : les handlers qui avaient réussi sont exécutés de nouveau,
sauf ceux marqués `handle_once`. Pour débloquer un service avant d'avoir corrigé :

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
# retard, échecs de consommation, envois pas encore partis
./analytics stream:status
# abandonner un échec sans le relancer, ou tous ceux de plus de deux jours
./analytics stream:forget <identifiant de l'événement>
./analytics stream:flush --hours=48
```

Un service retiré garde sa position, et `stream:trim` conserve tout ce qu'il n'a pas lu. Supprimez
son groupe :

```shell
redis-cli -n 5 XGROUP DESTROY microservice:events analytics
```

## Archiver

```shell
./iam stream:export storage/events.jsonl --since=2026-11-01 --acknowledged
./iam stream:import storage/events.jsonl
```

L'export copie le contenu du flux, et `--acknowledged` s'arrête à ce que tous les services ont
confirmé. L'import sert à remettre une archive dans un flux : tous les services la reçoivent de
nouveau. Pour qu'un seul service relise, prenez `stream:replay`.
