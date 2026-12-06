# Commandes

En développement, lancez-les avec `laravel <commande>` ; en production, avec le binaire du service.

## Événements

| Commande | Effet |
|---|---|
| `stream:consume` | traite les événements reçus |
| `stream:publish` | avec `polling` : envoie les événements de l'outbox, jusqu'à son arrêt |
| `stream:list-publications` | avec `polling` : liste les événements que l'outbox n'a pas encore envoyés |
| `stream:forget-publication <identifiant>` | avec `polling` : renonce à envoyer cet événement |
| `stream:failed` | liste les consommations mises de côté |
| `stream:retry <identifiants…\|all>` | relance ces échecs |
| `stream:forget <identifiant>` | abandonne un échec sans le relancer |
| `stream:flush` | efface les échecs notés |
| `stream:status` | retard du service, échecs de consommation, envois pas encore partis |
| `stream:replay` | relit d'anciens événements |
| `stream:skip` | écarte un événement qui bloque |
| `stream:prune-publications [--days=7]` | avec `polling` : retire de l'outbox les lignes envoyées depuis plus de 7 jours |
| `stream:prune-consumptions` | retire les anciens traitements |
| `stream:trim` | retire du flux ce que tous ont lu |
| `stream:export <fichier>` | copie le flux dans une archive |
| `stream:import <fichier>` | remet une archive dans le flux |

| Option | Commandes |
|---|---|
| `--stream` | `consume`, `replay`, `skip`, `trim`, `export`, `import` |
| `--days` | `prune-consumptions`, `prune-publications` (7 par défaut) |
| `--event` | `retry` : seulement les échecs des événements de ce nom |
| `--handler` | `retry`, `forget` : seulement les échecs de ce handler |
| `--hours` | `flush` : seulement les échecs de plus de tant d'heures |
| `--since` | `replay`, `export`, `import` |
| `--until` | `replay`, `skip`, `export`, `import` |
| `--where` | `replay`, `export`, `import` |
| `--emitter` | `export`, `import` |
| `--acknowledged` | `export` |

`--since` et `--until` prennent une date en UTC (`"2026-12-02 09:00"`), comme l'horloge de Laravel
Rust, ou un identifiant d'entrée du flux (`1733130000000-0`) : l'identifiant vise un événement précis.

Les commandes marquées « avec `polling` » viennent de la bibliothèque
`laravel-microservice-stream-publisher-polling`. Aucune ne relance un envoi : `stream:publish` réessaie
lui-même un envoi raté, après les attentes de `EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES`.
L'identifiant d'un échec est celui de l'événement : un même événement peut avoir échoué dans plusieurs
handlers, et `stream:retry <identifiant>` les relance tous.
`stream:failed`, `stream:retry`, `stream:forget`, `stream:flush`, `stream:status` et `stream:replay` ne concernent que le service qui les lance.

## Copies

| Commande | Lancée chez | Effet |
|---|---|---|
| `shadows:want --sources=users` | le service qui garde | redemande les lignes |
| `shadows:announce users --keepers=notifications` | le propriétaire | renvoie les lignes |

`shadows:want` émet l'événement `microservice.shadow.wanted` ; le propriétaire répond par des
`microservice.shadow.changed`.
