# Appels en HTTP

`laravel-microservice-rpc-http` envoie les appels d'un service et sert une adresse pour chaque message
auquel il répond. Il s'enregistre sous le nom `http`. Un autre système se branche par son propre
pilote : voir [écrire un pilote](/fr/extend/driver).

```toml
laravel-microservice-rpc-http = "0.1"
```

## Réglages

| Variable | Défaut | Rôle |
|---|---|---|
| `RPC_SECRET` | obligatoire | signe chaque appel |
| `RPC_HTTP_PATH` | `{service}/rpc/{version}/{message}` | adresse d'un message |
| `RPC_HTTP_PORT` | vide | port réservé aux appels |
| `RPC_HTTP_SIGNATURE_TTL` | 30 s | durée d'une signature |

`RPC_SECRET` et `RPC_HTTP_PATH` doivent être identiques dans tous les services et dans la passerelle.
L'attente d'une réponse et la mise à l'écart d'un service en panne se règlent pour tout pilote, dans
[la configuration](/fr/reference/configuration) (`RPC_TIMEOUT`, `RPC_BREAKER_FAILURE_COUNT`,
`RPC_BREAKER_OPEN_TIME`).

## L'adresse d'un message

| Partie | D'où elle vient | Pour `Grants` |
|---|---|---|
| `{service}` | `service` du message | `iam` |
| `{version}` | `version`, 1 par défaut | `1` |
| `{message}` | nom de la structure, ou `name` | `grants` |

## Sur le fil

```
POST {host}/iam/rpc/1/grants
Content-Type: application/json
X-Rpc-Timestamp: 1794050000            secondes depuis 1970
X-Rpc-Context:   {"call-id":"<un UUID neuf>","traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
                                       les en-têtes de l'appel
X-Rpc-Signature: hex(hmac_sha256(secret,
                     timestamp + "\n" + path + "\n" + body + "\n" + context))

{"payload": {"user_id": 42}}
```

`path` commence par `/`. Le contenu et le contexte sont signés exactement comme ils sont envoyés.

| Réponse | Sens |
|---|---|
| 200 | la valeur, en JSON |
| 404 | rien à répondre |
| 400 | message ou version inconnus |
| 403 | signature absente, périmée ou fausse ; ou appel déjà reçu, avec [`RejectReplays`](/fr/talk/calls#refuser-un-appel-deja-recu) |
| 422 | message refusé par ses règles |
