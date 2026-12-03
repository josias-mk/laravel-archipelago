# Exploiter le flux d'événements

À la fin de cette page, vous savez ce qui grossit et comment le nettoyer, ce que devient un
événement dont le handler échoue, comment relire et comment archiver.

## Planifier

Le paquet ne planifie rien lui-même, et rien n'est effacé tout seul. Ajoutez à chaque service les
tâches qui le concernent :

```rust
// services/iam/src/console/mod.rs, avec les autres tâches
use laravel::schedule::{self, Schedule};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // avec EVENT_STREAM_RELIABLE_PUBLISH=true
    schedule.command("stream:retry --publications").every_minute();
    schedule.command("stream:prune-publications").daily();
    // avec EVENT_STREAM_HANDLE_ONCE=true
    schedule.command("stream:prune-consumptions").daily();
    // toujours
    schedule.command("stream:trim").daily();
}
```

| Commande | Ce qu'elle évite |
|---|---|
| `stream:retry --publications` | un envoi raté ou interrompu jamais repris |
| `stream:prune-publications` | une table d'événements sans fin |
| `stream:prune-consumptions` | une table de traitements sans fin |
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
événement qu'il ne sait pas encore lire.

### Avec `defer`

```
analytics lit « Ada inscrite »
  record_signup échoue ──► noté dans microservices:failed:analytics
                           (le message entier, le handler, l'erreur, la date)
                      ──► le message est confirmé, les suivants sont lus
```

Si plusieurs handlers du service lisent cet événement, seul celui qui a échoué est noté, et lui seul
sera relancé. La note garde le message entier : `stream:trim` peut retirer l'événement du flux sans
que la relance le perde.

```shell
# les échecs d'analytics : message, handler, erreur, date
./analytics stream:failed
# les relancer tous, ou un seul
./analytics stream:retry
./analytics stream:retry <identifiant>
```

La relance exécute le handler avec le message gardé et n'écrit rien dans le flux : les autres
services ne reçoivent rien. Réussie, elle retire la note ; ratée, elle garde la note avec la nouvelle
erreur. Une seule relance tourne à la fois par service. Un handler renommé depuis l'échec n'est plus
trouvé : la note reste et la commande le signale.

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
# abandonner un échec sans le relancer
./analytics stream:forget <identifiant>
```

Un service retiré garde sa position, et `stream:trim` conserve tout ce qu'il n'a pas lu. Supprimez
son groupe :

```shell
redis-cli -n 5 XGROUP DESTROY microservices:events analytics
```

## Archiver

```shell
./iam stream:export storage/events.jsonl --since=2026-11-01 --acknowledged
./iam stream:import storage/events.jsonl
```

L'export copie le contenu du flux, et `--acknowledged` s'arrête à ce que tous les services ont
confirmé. L'import sert à remettre une archive dans un flux : tous les services la reçoivent de
nouveau. Pour qu'un seul service relise, prenez `stream:replay`.
