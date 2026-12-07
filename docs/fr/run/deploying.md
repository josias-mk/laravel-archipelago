# Déployer un service

À la fin de cette page, vous savez ce qu'il faut faire tourner pour un service et ce que le
déploiement doit garantir, quel que soit l'outil.

## Les processus d'un service

| Processus | Commande | Quand |
|---|---|---|
| serveur | `./notifications` | toujours |
| publication | `./notifications stream:publish` | s'il émet des événements, avec `EVENT_STREAM_PUBLISHER_DRIVER=outbox` (le défaut) |
| consommateur | `./notifications stream:consume` | s'il écoute des événements |
| file | `./notifications queue:work` | s'il met des jobs en file |
| planification | `./notifications schedule:run` | chaque minute |

Les migrations passent avant le démarrage : `./notifications migrate --force`.

## Ce que les services doivent avoir en commun

- **`RPC_SECRET`** : un service qui a un autre secret voit tous ses appels refusés.
- **`GATEWAY_SECRET`** : la passerelle signe, les services vérifient.
- **`EVENT_STREAM_TRANSPORT_REDIS_URL`** : le flux y circule.
- **`RPC_CACHE_URL`** : le propriétaire d'une donnée y efface les réponses que les autres gardent.

## Ce qui doit rester séparé

- **La base de données** de chaque service. Deux services sur la même base finissent par lire les
  tables l'un de l'autre.
- **La base Redis des files.** Les clés des files n'ont aucun préfixe d'application : donnez à chaque
  service un `REDIS_DB` différent de celui du Redis commun.

## Réseau

- Seule la passerelle est exposée au public.
- Les adresses `/{service}/rpc/…` ne passent jamais par elle.
- Avec `RPC_HTTP_PORT`, un service n'accepte les appels que sur ce port, que vous pouvez fermer à
  l'extérieur du réseau interne.
- En production, autorisez les noms d'hôte internes ([voir](/fr/talk/calls#en-production)).

## Plusieurs instances

- Les appels et les demandes se répartissent entre elles.
- Si un service active [`RejectReplays`](/fr/talk/calls#refuser-un-appel-deja-recu), réglez
  `CACHE_STORE` sur `redis` ou `database`. Sinon chaque instance garde pour elle les appels déjà
  reçus, et un appel copié peut être rejoué sur une autre.
- Si vous lancez `stream:consume` sur plusieurs instances d'un service, ce qui se passe dépend du
  serveur qui transporte les événements (Redis, NATS…). Avec Redis, les événements se répartissent
  entre les instances, et l'ordre n'est plus garanti
  ([Flux d'événements Redis](/fr/reference/stream-redis#garanties)).

## Arrêt

Sur `SIGTERM`, le consommateur termine l'événement en cours avant de s'arrêter. Laissez-lui au moins
30 secondes avant de le tuer.

## Ordre de déploiement

| Changement | Déployer d'abord |
|---|---|
| nouvelle version d'un message | le service qui répond |
| nouvelle version d'un événement | les services qui écoutent |
| nouveau service qui garde une copie | lui, puis `shadows:want` |
