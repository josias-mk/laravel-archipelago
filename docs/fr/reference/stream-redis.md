# Flux d'événements Redis

`laravel-microservice-stream-transport-redis` publie et lit les événements avec Redis Streams. Son
fournisseur, `RedisStreamServiceProvider`, l'enregistre sous le nom `redis`. Il demande Redis 7 ou plus.
Un autre système se branche par son propre pilote : voir [écrire un pilote](/fr/extend/driver).

```toml
laravel-microservice-stream-transport-redis = "0.1"
```

## Réglages

| Variable | Défaut | Rôle |
|---|---|---|
| `EVENT_STREAM_TRANSPORT_REDIS_CONNECTION` | `shared` | connexion Redis |
| `EVENT_STREAM_TRANSPORT_REDIS_KEY` | `microservice:events` | clé du flux `default` |

La lecture se règle pour tout pilote, dans [la configuration](/fr/reference/configuration). Le pilote
Redis s'en sert ainsi :

| Variable | Défaut | Chez Redis |
|---|---|---|
| `EVENT_STREAM_CONSUMER_WAIT_TIME` | 5 s | `BLOCK` de `XREADGROUP`, sur une connexion à part |
| `EVENT_STREAM_CONSUMER_BATCH_COUNT` | 50 | `COUNT` de chaque lecture |
| `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` | 60 s | plusieurs lecteurs : délai de `XAUTOCLAIM` ; lecteur unique : durée de la clé du lecteur |

Chaque processus `stream:consume` lit sous le nom `{service}:{uuid}`, tiré à son démarrage. Redis note
sous ce nom chaque événement qu'il lui donne, jusqu'à sa confirmation.

L'attente des nouveaux événements bloque la connexion qui la porte : le pilote la fait sur une
connexion à part, comme le demande la doc Redis de Laravel Rust, pour ne pas retenir les autres
commandes du processus. Si Redis ne répond plus, `stream:consume` ne s'arrête pas : il réessaie après
1 s, puis 2, 4… jusqu'à 60 s, et signale chaque erreur.

## Un ou plusieurs lecteurs

**Plusieurs lecteurs** (par défaut) : chaque processus du service lit en même temps, et Redis leur
répartit les événements. L'ordre n'est pas garanti entre eux. Un processus signale toutes les
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME / 3` qu'il tient encore ce qu'il traite : un autre ne le lui prend
pas, même pendant un long traitement ou une attente entre deux essais. S'il meurt, ce qu'il tenait est
repris par un autre après `EVENT_STREAM_CONSUMER_TAKEOVER_TIME`.

**Lecteur unique** (`EVENT_STREAM_CONSUMER_SINGLE=true`) : un seul processus du service lit à la fois.
Il tient la clé `{EVENT_STREAM_TRANSPORT_REDIS_KEY}:reader:{service}` et la prolonge toutes les
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME / 3` tant qu'il vit ; les autres
attendent. En prenant la main, un processus reprend tout ce que le service avait en cours, puis le
traite du plus ancien au plus récent avant les nouveaux :

```
analytics:7f3a lit, Ada échoue avec block ; le processus meurt
analytics:c21e attend l'expiration de la clé (EVENT_STREAM_CONSUMER_TAKEOVER_TIME), prend la main
  reprend Ada et Bob, notés au nom de 7f3a → Ada, Bob, puis Carla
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

Après un échec, la conduite se règle par `EVENT_STREAM_CONSUMER_ON_FAILURE`, commune à tous les
pilotes : voir [la configuration](/fr/reference/configuration).

| Valeur | Conduite |
|---|---|
| `block` | l'événement est retenté avant les suivants, après les attentes de `EVENT_STREAM_CONSUMER_BACKOFF_TIMES` |
| `skip` | il est abandonné |
| `defer` | il est noté, puis retenté à la demande |

[Un handler qui échoue](/fr/run/streams#un-handler-qui-echoue) les détaille.

Rien n'est retiré au moment de l'écriture : un service ajouté plus tard peut tout relire, et vous
[nettoyez le flux](/fr/run/streams#planifier) par une tâche planifiée.
