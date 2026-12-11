# Appels en HTTP

`laravel-archipelago-rpc-http` envoie les appels d'un service et sert une adresse pour chaque message
auquel il répond. Il s'enregistre sous le nom `http`. Un autre système se branche par son propre
pilote : voir [écrire un pilote](/fr/extend/driver).

```toml
laravel-archipelago-rpc-http = "0.3"
```

## Réglages

| Variable | Défaut | Rôle |
|---|---|---|
| `RPC_SECRET` | obligatoire | signe chaque appel |
| `RPC_HTTP_PATH` | `{service}/rpc/{version}/{message}` | adresse d'un message |
| `RPC_HTTP_HOST` | la valeur de `SERVER_HOST` | adresse sur laquelle `rpc:serve` écoute |
| `RPC_HTTP_PORT` | vide | port obligatoire pour démarrer la réception avec `rpc:serve` |
| `RPC_HTTP_SIGNATURE_TTL` | 30 s | écart maximal accepté entre l'horodatage signé et l'heure de réception |

`RPC_SECRET` et `RPC_HTTP_PATH` doivent être identiques dans tous les services et dans la passerelle.
Le secret sert à calculer la signature ; le destinataire refait ce calcul sur l'horodatage, le chemin,
le contenu et le contexte reçus. `RPC_HTTP_SIGNATURE_TTL` accepte le même écart dans les deux sens,
pour des horloges légèrement décalées : avec le défaut de 30 s, une date antérieure ou postérieure
de plus de 30 s est refusée.

L'attente d'une réponse et la mise à l'écart d'un service en panne se règlent pour tout pilote, dans
[la configuration](/fr/reference/configuration) (`RPC_TIMEOUT`, `RPC_BREAKER_FAILURE_COUNT`,
`RPC_BREAKER_OPEN_TIME`).

## Serveur des appels internes

```
client public ──► serveur HTTP habituel ──► routes applicatives
appel signé   ──► processus rpc:serve   ──► fonction de réponse
```

La réception des appels exige un processus séparé. Fixez `RPC_HTTP_PORT` à un port non nul et
lancez `rpc:serve`. Le serveur web refuse toujours les routes d'appels, même sans ce réglage.
Une application qui envoie uniquement des appels n'a pas besoin de lancer `rpc:serve`.

Le fournisseur `RpcHttpServiceProvider` enregistre la commande `rpc:serve`. La commande prépare
elle-même le serveur interne ; le point d'entrée du service conserve `app::configure().run()`.

```shell
# Application HTTP server.
./iam
# Internal RPC server listening on RPC_HTTP_PORT.
./iam rpc:serve
```

Le serveur web écoute sur `SERVER_HOST` et `SERVER_PORT`, les réglages de Laravel Rust ; le serveur
d'appels écoute sur `RPC_HTTP_HOST` et `RPC_HTTP_PORT`. Pour placer les appels sur un réseau interne,
donnez à `RPC_HTTP_HOST` l'adresse de l'interface de ce réseau, par exemple :

```ini
# services/iam/.env
SERVER_HOST=0.0.0.0
SERVER_PORT=8001
RPC_HTTP_HOST=10.0.0.5
RPC_HTTP_PORT=9001
```

Sans `RPC_HTTP_HOST`, le serveur d'appels écoute sur la même adresse que le serveur web. L'accès par
un réseau réservé dépend aussi du raccordement de la machine ou du conteneur à ce réseau.

`rpc:serve` sert la seule route des appels internes, depuis l'application du service qui exécute
la commande, comme `reverb:start` de Laravel Rust sert ses propres routes. Le serveur d'appels ne
reprend ni les routes applicatives ni leur contrôle de santé `/up`. Chaque appel signé s'exécute
dans cette application, avec ses fonctions de réponse et leurs dépendances. Le fournisseur HTTP
n'ajoute aucune route au serveur web de l'application.

La commande refuse de démarrer sans `RPC_HTTP_PORT`. Chaque appel reste soumis à la vérification
de signature. Ctrl+C ou `SIGTERM` arrêtent le serveur d'appels : il n'accepte plus de connexion et
attend la fin des appels en cours. Les réglages du serveur web de Laravel Rust, comme
`SERVER_SHUTDOWN_TIMEOUT` ou la limite de connexions, ne s'appliquent pas au serveur d'appels.
Une erreur interne pendant une réponse est consignée dans le journal du service ; l'appelant
reçoit seulement son code.

Chaque appel reçu ouvre une entrée de journal `rpc` (message, version, chemin). Quand Laravel Rust
trace (son option `opentelemetry`), cette entrée reprend le `traceparent` envoyé par le client HTTP
de l'appelant : l'appel rejoint la trace de la demande d'origine. Le paquet n'a pas d'option à
activer pour cela.

Les appelants configurent l'adresse d'`iam` avec le port de `rpc:serve`, pas le port du serveur web.
Le réglage `RPC_HTTP_PATH` choisit le chemin des messages reçus par le serveur d'appels.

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
X-Rpc-Context:   {"call-id":"<un UUID neuf>","context.locale":"\"fr\""}
                                       les en-têtes de l'appel ; context.* avec PropagateContext
X-Rpc-Signature: hex(hmac_sha256(secret,
                     timestamp + "\n" + path + "\n" + body + "\n" + context))

{"payload": {"user_id": 42}}
```

`path` commence par `/`. Le contenu et le contexte sont signés exactement comme ils sont envoyés.
Le client HTTP de Laravel Rust ajoute en plus l'en-tête HTTP `traceparent` à chaque requête
sortante ; il ne fait pas partie de `X-Rpc-Context`. Chaque valeur `context.*` est un texte JSON :
un client écrit dans un autre langage l'encode en JSON pour l'envoyer et la décode pour la lire
([transmettre le contexte](/fr/talk/calls#transmettre-le-contexte)).

| Réponse | Sens |
|---|---|
| 200 avec `x-rpc-answer` | la valeur, en JSON |
| 404 avec `x-rpc-answer` | rien à répondre |
| 200 ou 404 sans `x-rpc-answer` | réponse d'un autre serveur (serveur web, proxy, mauvais port) : erreur qui nomme l'adresse appelée |
| 400 | message ou version inconnus |
| 403 | signature absente, périmée ou fausse ; ou appel déjà reçu, avec [`RetryGuard`](/fr/talk/calls#refuser-un-appel-deja-recu) |
| 422 | message refusé par ses règles |

Le destinataire ajoute l'en-tête `x-rpc-answer: 1` à chaque réponse 200 ou 404 qu'il produit. Un
client écrit dans un autre langage lit une valeur, ou l'absence de réponse, seulement quand cet
en-tête est présent : un appel envoyé par erreur au serveur web d'`iam` reçoit un 404 sans cet
en-tête, qui ne doit pas se lire comme « jeton inconnu ».
