# Commandes

En développement, lancez-les avec `laravel <commande>` ; en production, avec le binaire du service.

## Événements

| Commande | Effet |
|---|---|
| `stream:consume` | traite les événements reçus |
| `stream:publish` | avec `outbox` : envoie ce qu'un processus mort a laissé dans l'outbox, jusqu'à son arrêt |
| `stream:skip` | écarte un événement qui bloque |
| `stream:monitor` | retard du service, échecs, envois pas encore partis |
| `stream:replay` | relit d'anciens événements |
| `stream:trim` | retire du flux ce que tous les services qui le lisent ont confirmé |
| `stream:export <fichier>` | copie le flux dans une archive |
| `stream:import <fichier>` | remet une archive dans le flux |
| `stream:list-failures` | liste les échecs mis de côté par `defer` |
| `stream:retry-failures <identifiants…\|all>` | renvoie ces échecs à `stream:consume`, pour leur handler seulement |
| `stream:forget-failure <identifiant>` | abandonne un échec sans le relancer |
| `stream:flush-failures` | efface les échecs |
| `stream:list-publications` | avec `outbox` : liste les événements pas encore envoyés, et le processus qui tient chacun |
| `stream:forget-publication <identifiant>` | avec `outbox` : renonce à envoyer cet événement |
| `stream:prune-publications [--days=7]` | avec `outbox` : retire de l'outbox les lignes envoyées depuis plus de 7 jours |
| `stream:prune-consumptions [--days]` | avec `inbox` : retire les lignes traitées ou abandonnées depuis plus de `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` (7 jours) |

Une commande qui agit sur le flux lui-même s'appelle `stream:{verbe}` ; une commande qui agit sur ce que
le service garde du flux s'appelle `stream:{verbe}-{objet}`.

| Option | Commandes |
|---|---|
| `--stream` | `consume`, `skip`, `monitor`, `replay`, `trim`, `export`, `import`, et les quatre commandes des échecs : `default` quand elle manque |
| `--days` | `prune-publications` (7 par défaut), `prune-consumptions` (`EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` par défaut) |
| `--event` | `retry-failures` : seulement les échecs des événements de ce nom |
| `--handler` | `retry-failures`, `forget-failure` : seulement les échecs de ce handler |
| `--hours` | `flush-failures` : seulement les échecs de plus de tant d'heures |
| `--since` | `replay`, `export`, `import` |
| `--until` | `replay`, `skip`, `trim`, `export`, `import` |
| `--where` | `replay`, `export`, `import` |
| `--emitter` | `export`, `import` |
| `--acknowledged` | `export` : seulement ce que tous ont confirmé ; avec `--until`, la plus ancienne des deux limites |
| `--trim` | `export` : retire ensuite du flux ce qui a été exporté ; pas avec `--since`, `--where`, `--emitter` |
| `--services` | `trim`, `export --trim` : les services qui lisent le flux ; rien n'est retiré tant que l'un d'eux ne l'a jamais lu |

`--since` et `--until` prennent une date en UTC (`"2026-12-02 09:00"`), comme l'horloge de Laravel
Rust, ou un identifiant d'entrée du flux (`1733130000000-0`) : l'identifiant vise un événement précis.

Les commandes marquées « avec `outbox` » viennent de la bibliothèque
`laravel-microservice-stream-publisher-outbox`, celles marquées « avec `inbox` » de
`laravel-microservice-stream-consumer-inbox`. Aucune ne relance un envoi : le processus qui tient
l'événement réessaie lui-même un envoi raté, après les attentes de
`EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES`.

L'identifiant d'un échec est celui de l'événement : un même événement peut avoir échoué dans plusieurs
handlers, et `stream:retry-failures <identifiant>` les renvoie tous. La commande ne lance aucun handler :
elle rend l'événement au transport, et le prochain `stream:consume` lance le handler qui a échoué, et lui
seul. Un échec renvoyé quitte la liste ; s'il échoue de nouveau, il y revient avec un échec de plus. Deux
`stream:retry-failures` lancées en même temps ne renvoient un échec qu'une fois.

Les commandes des échecs, `stream:monitor` et `stream:replay` ne concernent que le service qui les lance.
Elles passent par le consumer choisi par `EVENT_STREAM_CONSUMER_DRIVER` : avec `direct`, les échecs sont
gardés par le transport ; avec `inbox`, dans la table du service.

## Copies

| Commande | Lancée chez | Effet |
|---|---|---|
| `shadows:want --sources=users` | le service qui garde | redemande les lignes |
| `shadows:announce users --keepers=notifications` | le propriétaire | renvoie les lignes |

`shadows:want` émet l'événement `microservice.shadow.wanted` ; le propriétaire répond par des
`microservice.shadow.changed`.
