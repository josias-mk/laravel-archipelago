# Flux d'événements Redis

`laravel-microservice-stream-redis` publie et lit les événements avec Redis Streams. Il s'enregistre
sous le nom `redis` et demande Redis 7 ou plus. Un autre système se branche par son propre pilote :
voir [écrire un pilote](/fr/extend/driver).

```toml
laravel-microservice-stream-redis = "0.1"
```

## Réglages

| Variable | Défaut | Rôle |
|---|---|---|
| `EVENT_STREAM_CONNECTION` | `shared` | connexion Redis |
| `EVENT_STREAM_KEY` | `microservices:events` | clé du flux `default` |
| `EVENT_STREAM_BLOCK` | 5 s | attente d'une lecture |
| `EVENT_STREAM_COUNT` | 50 | événements lus à la fois |
| `EVENT_STREAM_CLAIM_AFTER` | 60 s | reprise d'un lecteur disparu |
| `EVENT_STREAM_ON_HANDLE_FAILURE` | `block` | `block`, `skip` ou `defer` |

## Garanties

- **Chaque service lit tous les événements.** Redis garde pour chaque service, sous son nom, l'endroit
  où il en est de sa lecture.
- **Un événement échoué revient.** Un événement que le service n'a pas déclaré traité reste en
  attente et lui revient.
- **L'ordre tient quand une seule instance du service lit.** Le flux est lu dans l'ordre où les
  événements y ont été écrits. Si plusieurs instances lancent `stream:consume`, Redis leur répartit
  les événements : chacune en traite une partie, et l'ordre n'est plus garanti entre elles.

L'ordre ne vaut qu'à l'intérieur d'un flux. Par défaut tous les événements partent sur un seul.

Après un échec :

| Valeur | Conduite |
|---|---|
| `block` | l'événement est retenté avant les suivants |
| `skip` | il est abandonné |
| `defer` | il est noté, puis retenté à la demande |

[Un handler qui échoue](/fr/run/streams#un-handler-qui-echoue) les détaille.

Rien n'est retiré au moment de l'écriture : un service ajouté plus tard peut tout relire, et vous
[nettoyez le flux](/fr/run/streams#planifier) par une tâche planifiée.
