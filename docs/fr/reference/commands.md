# Commandes

En développement, lancez-les avec `laravel <commande>` ; en production, avec le binaire du service.

## Événements

| Commande | Effet |
|---|---|
| `stream:consume` | traite les événements reçus |
| `stream:failed` | liste les consommations mises de côté ; avec `--publications`, les envois pas encore partis |
| `stream:retry <identifiants…\|all>` | relance ces échecs ; avec `--publications`, renvoie les envois |
| `stream:forget <identifiant>` | abandonne un échec sans le relancer |
| `stream:flush` | efface les échecs notés |
| `stream:status` | retard du service, échecs de consommation, envois pas encore partis |
| `stream:replay` | relit d'anciens événements |
| `stream:skip` | écarte un événement qui bloque |
| `stream:prune-publications` | retire les anciennes lignes publiées |
| `stream:prune-consumptions` | retire les anciens traitements |
| `stream:trim` | retire du flux ce que tous ont lu |
| `stream:export <fichier>` | copie le flux dans une archive |
| `stream:import <fichier>` | remet une archive dans le flux |

| Option | Commandes |
|---|---|
| `--stream` | `consume`, `replay`, `skip`, `trim`, `export`, `import` |
| `--days` | `prune-consumptions`, `prune-publications` (7 par défaut) |
| `--publications` | `failed`, `retry`, `forget` |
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

`stream:retry --publications` renvoie toute ligne dont `published_at` est vide, après un échec comme après un arrêt.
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
