# Déployer un service

À la fin de cette page, vous savez ce qu'il faut faire tourner pour un service et ce que le
déploiement doit garantir, quel que soit l'outil.

## Les processus d'un service

| Processus | Commande | Quand |
|---|---|---|
| serveur HTTP | `./notifications` | demandes HTTP |
| serveur des appels internes | `./notifications rpc:serve` | réponses aux appels signés |
| reprise des envois | `./notifications stream:publish` | envoi `outbox` |
| traitement des événements | `./notifications stream:consume` | événements reçus |
| traitement des mails en file | `./notifications queue:work` | mails mis en file |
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
- Lancez `rpc:serve` pour recevoir les appels signés, sur le port fixé par `RPC_HTTP_PORT`.
  Le serveur web refuse toujours les appels internes ; le serveur d'appels refuse les routes
  applicatives. Réservez l'accès au port d'appels au réseau interne
  ([configuration du serveur](/fr/reference/rpc-http#serveur-des-appels-internes)).
- En production, autorisez les noms d'hôte internes ([voir](/fr/talk/calls#en-production)).

## Plusieurs instances

- Le routage vers les instances relève de votre passerelle ou de votre infrastructure réseau. Le
  paquet ne fournit pas de répartiteur de demandes HTTP.
- Si un service active [`RetryGuard`](/fr/talk/calls#refuser-un-appel-deja-recu), réglez
  `CACHE_STORE` sur `redis` ou `database`. Sinon chaque instance garde pour elle les appels déjà
  reçus, et un appel copié peut être rejoué sur une autre.
- Si vous lancez `stream:consume` sur plusieurs instances d'un service, ce qui se passe dépend du
  serveur qui transporte les événements (Redis, NATS…). Avec Redis, les événements se répartissent
  entre les instances, et l'ordre n'est plus garanti
  ([Flux d'événements Redis](/fr/reference/stream-redis#garanties)).

## Arrêt

Sur `SIGTERM`, la commande `stream:consume` reçoit une demande d'arrêt et laisse le traitement en
cours se terminer. Configurez le délai d'arrêt du gestionnaire de processus pour couvrir la durée de
ce traitement avant l'envoi d'un signal d'arrêt forcé. Ce délai dépend du travail effectué par les
handlers de votre application, les fonctions qui traitent les événements reçus.

## Ordre de déploiement

| Changement | Déployer d'abord |
|---|---|
| nouvelle version d'un message | le service qui répond |
| nouvelle version d'un événement | les services qui écoutent |
| nouveau service qui garde une copie | lui, puis `shadows:want` |
