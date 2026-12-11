# Flux d'événements Redis

`laravel-archipelago-stream-transport-redis` publie et lit les événements avec Redis Streams. Son
fournisseur, `RedisStreamServiceProvider`, enregistre le transport sous le nom `redis`.
La bibliothèque demande Redis 7 ou plus.
Un autre système se branche par son propre pilote : voir [écrire un pilote](/fr/extend/driver).

```toml
laravel-archipelago-stream-transport-redis = "0.2"
```

## Réglages

| Variable | Défaut | Rôle |
|---|---|---|
| `EVENT_STREAM_TRANSPORT_REDIS_URL` | vide | adresse du Redis commun à tous les services ; sans elle, un service dont `EVENT_STREAM_TRANSPORT_DRIVER` vaut `redis` ne démarre pas |
| `EVENT_STREAM_TRANSPORT_REDIS_PREFIX` | `stream` | début de toutes les clés du pilote |
| `EVENT_STREAM_TRANSPORT_REDIS_READ_SIZE` | 500 | entrées demandées par chaque `XRANGE` de `read` (`stream:replay`, `stream:export`) et de `stream:skip` |

## Clés

Chaque clé suit la même règle, du plus large au plus précis : `stream:{stream}`, puis le service, puis
ce qu'il garde.

| Clé | Type | Contenu |
|---|---|---|
| `stream:{stream}` | flux | événements |
| `stream:{stream}:{service}:reader` | verrou | lecteur unique |
| `stream:{stream}:{service}:failures` | index | échecs |
| `stream:{stream}:{service}:failures:{event_id}:{handler}` | fiche | un échec |
| `stream:{stream}:{service}:retries` | flux | relances |
| `stream:{stream}:{service}:consumptions:{event_id}:{handler}` | marque, 7 jours | traitement réussi |

`{stream}` est le nom du flux, `{service}` celui du service. Dans le flux, chaque service lit avec son propre groupe de
lecture, nommé comme lui ; il lit ses relances avec le même groupe. `outbox` tient, quand ses relais
sont dans Redis, la clé `stream:{stream}:{service}:relay`. Toutes ces clés, celle du relais comprise,
commencent par la valeur de `EVENT_STREAM_TRANSPORT_REDIS_PREFIX` : `stream` par défaut. Tous les
services qui partagent un flux doivent avoir la même valeur.

## Lecture

La lecture se règle pour tout pilote, dans [la configuration](/fr/reference/configuration). Le pilote
Redis s'en sert ainsi :

| Variable | Défaut | Chez Redis |
|---|---|---|
| `EVENT_STREAM_CONSUMER_WAIT_TIME` | 5 s | `BLOCK` de `XREADGROUP`, sur une connexion à part ; sans réponse après le double, la connexion est tenue pour perdue |
| `EVENT_STREAM_CONSUMER_PULL_SIZE` | 50 | `COUNT` de chaque `XREADGROUP` et `XAUTOCLAIM`, et des `XPENDING` de la prise de main du lecteur unique |
| `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` | 60 s | plusieurs lecteurs : délai de `XAUTOCLAIM`, et silence au-delà duquel un processus sans événement en cours quitte le groupe ; lecteur unique : durée de la clé du lecteur |
| `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` | 7 jours | durée de la clé `consumptions:{event_id}:{handler}` d'un traitement `handle_once` |

Chaque processus `stream:consume` lit sous le nom `{service}:{uuid}`, tiré à son démarrage. Redis note
sous ce nom chaque événement qu'il lui donne, jusqu'à sa confirmation.

| Opération du transport | Chez Redis |
|---|---|
| `pull` | `XAUTOCLAIM`, puis `XREADGROUP` sur le flux et les relances |
| `renew` | `XCLAIM` de ce que ce processus tient encore |
| `acknowledge` | `XACK` ; une relance est aussi effacée |
| `release` | rien : l'entrée reste à ce processus, relue en premier |
| `record_failure` | `HSET` de la fiche, `ZADD` dans l'index |
| `retry_failure` | fiche copiée dans les relances par `XADD`, puis effacée, en un seul script |
| `was_handled`, `record_handled` | `EXISTS`, `SET … PX` |
| `read` | `XRANGE`, sans rien prendre ; avec `acknowledged`, jusqu'à la limite confirmée au plus |
| `trim` | `XTRIM … MINID`, juste après la plus ancienne de `until` et de la limite confirmée |

Le transport calcule une limite pour chaque groupe de lecture : la dernière position lue si aucun
événement n'attend de confirmation, ou la position précédant le plus ancien événement en attente.
La limite confirmée du flux est la plus ancienne de ces limites. Le nettoyage conserve ainsi les
événements encore nécessaires à au moins un groupe.

L'attente des nouveaux événements bloque la connexion qui la porte : le pilote la fait sur une
connexion à part, comme le demande la doc Redis de Laravel Rust, pour ne pas retenir les autres
commandes du processus. Si Redis ne répond plus, le consumer signale l'erreur et réessaie la lecture.
`EVENT_STREAM_CONSUMER_BACKOFF_TIMES` fixe les attentes entre ces essais : par défaut 2, 4, 8, 16, 32,
puis 60 secondes. Après le dernier délai de la liste, le consumer réutilise ce délai à chaque échec.

## Un ou plusieurs lecteurs

**Plusieurs lecteurs** (par défaut) : chaque processus du service lit en même temps, et Redis leur
répartit les événements. L'ordre n'est pas garanti entre eux. Un processus signale toutes les
`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` qu'il tient encore ce qu'il traite : un autre ne le lui prend
pas, même pendant un long traitement ou une attente entre deux essais. S'il meurt, ce qu'il tenait est
repris par un autre après `EVENT_STREAM_CONSUMER_TAKEOVER_TIME`.

**Lecteur unique** (`EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true`) : un seul processus du service lit à la fois.
Il tient la clé `stream:{stream}:{service}:reader` et la prolonge toutes les
`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` tant qu'il vit ; les autres
attendent, et regardent au même rythme si la clé s'est libérée. En prenant la main, un processus reprend tout ce que le service avait en cours, puis le
traite du plus ancien au plus récent avant les nouveaux :

```
processus notifications:7f3a : send_welcome échoue sur l'inscription d'Ada avec block, puis le processus s'arrête
processus notifications:c21e : attend l'expiration du verrou (EVENT_STREAM_CONSUMER_TAKEOVER_TIME), prend la lecture
  reprend les inscriptions réservées à 7f3a, puis lit les nouvelles inscriptions
```

Un arrêt propre rend la clé tout de suite : l'autre processus prend la main sans attendre.

## Garanties

- **Chaque service lit tous les événements.** Redis garde pour chaque service, sous son nom, l'endroit
  où il en est de sa lecture.
- **Un événement échoué revient.** Un événement que le service n'a pas déclaré traité reste en
  attente et lui revient.
- **L'ordre tient avec un lecteur unique,** redémarrages compris. Avec plusieurs lecteurs, il n'est pas
  garanti.

L'ordre ne vaut qu'à l'intérieur d'un flux. Par défaut tous les événements partent sur un seul.

Après un échec, la conduite se règle sur le handler, sur le flux ou par
`EVENT_STREAM_CONSUMER_ON_FAILURE`, communs à tous les pilotes : voir
[la configuration](/fr/reference/configuration).

| Valeur | Conduite |
|---|---|
| `block` | le handler est retenté avant les événements suivants, après les attentes |
| `skip` | il est abandonné pour cet événement |
| `defer` | l'échec est gardé dans `stream:{stream}:{service}:failures`, puis relancé à la demande |

[Un handler qui échoue](/fr/run/streams#un-handler-qui-echoue) les détaille.

Rien n'est retiré au moment de l'écriture : un service ajouté plus tard peut tout relire, et vous
[nettoyez le flux](/fr/run/streams#planifier) par une tâche planifiée.
