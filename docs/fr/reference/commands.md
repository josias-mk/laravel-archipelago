# Commandes

En développement, lancez-les avec `laravel <commande>` ; en production, avec le binaire du service.

## Événements

| Commande | Effet |
|---|---|
| `stream:consume` | traite les événements reçus |
| `stream:publish` | avec `outbox` : reprend les envois laissés par un processus arrêté et continue jusqu'à l'arrêt de la commande |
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
| `stream:prune-consumptions [--days]` | avec `inbox` : retire les lignes traitées ou abandonnées depuis plus de `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` (7 jours) |

| Option | Commandes |
|---|---|
| `--stream` | `consume`, `skip`, `monitor`, `replay`, `trim`, `export`, `import`, et les quatre commandes des échecs : `default` quand elle manque |
| `--days` | `prune-consumptions` (`EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` par défaut) |
| `--event` | `retry-failures` : seulement les échecs des événements de ce nom |
| `--handler` | `retry-failures`, `forget-failure` : seulement les échecs de ce handler |
| `--hours` | `flush-failures` : seulement les échecs de plus de tant d'heures ; `trim` : retire jusqu'à tant d'heures avant l'exécution, sans `--until` |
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
`laravel-archipelago-stream-publisher-outbox`, celles marquées « avec `inbox` » de
`laravel-archipelago-stream-consumer-inbox`.

### Reprendre un envoi interrompu

Avec `outbox`, l'action d'inscription conserve l'événement d'Ada dans sa base avant l'envoi.
Si le processus d'envoi s'arrête, `stream:publish` peut reprendre cette publication. La commande
attend que la réservation du processus précédent expire avant de reprendre l'envoi : deux processus
ne doivent pas envoyer simultanément la même publication. Laissez `stream:publish` en marche pour
reprendre aussi les interruptions suivantes.

`stream:list-publications` permet de retrouver l'identifiant d'un événement encore en attente ;
`stream:forget-publication` supprime cette publication quand vous renoncez à l'envoyer. Aucune de
ces deux commandes ne déclenche un envoi. Un processus d'envoi encore actif réessaie lui-même après
les délais du réglage `EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES`.

### Relancer un traitement en échec

L'identifiant d'un échec est celui de l'événement : un même événement peut avoir échoué dans plusieurs
handlers, les fonctions qui traitent un événement. `stream:retry-failures <identifiant>` remet ces
traitements en attente ; `--handler` permet de choisir une seule fonction. La commande prépare la
relance, puis `stream:consume` exécute les fonctions concernées.

```text
commande de relance           stockage des échecs        stream:consume
        |-- remet en attente -------->|                        |
        |                             |<-- lit les relances ---|
        |                             |                        |-- lance les fonctions en échec
```

Laissez `stream:consume` en marche pour exécuter les relances préparées par la commande.
Un traitement remis en attente quitte la liste des échecs. Si la fonction échoue de nouveau,
le traitement revient dans cette liste avec un compteur augmenté. Deux commandes de relance
simultanées ne remettent le même échec en attente qu'une fois.

Le réglage `EVENT_STREAM_CONSUMER_DRIVER` choisit le composant qui exécute les fonctions de traitement,
appelé consumer. Ce choix détermine aussi le stockage des échecs :

- Avec `direct`, le consumer confie l'enregistrement des échecs au pilote de transport. Le pilote
  Redis conserve l'événement, le nom de la fonction et l'erreur dans Redis. Lors d'une relance, le
  pilote Redis déplace ces données vers un flux réservé aux traitements à réexécuter pour ce service.
- Avec `inbox`, le consumer conserve les traitements dans la base de l'application. La relance
  change l'état du traitement de « en échec » à « en attente » ; le consumer retrouve cette ligne
  et réexécute la fonction concernée.

Les commandes des échecs, `stream:monitor` et `stream:replay` concernent le service dont vous lancez
le binaire. Le [parcours d'un traitement en échec](/fr/run/streams#avec-defer) montre les appels
entre la commande, le consumer et le transport.

## Appels

`rpc:serve` vient de `laravel-archipelago-rpc-http`. Cette commande est nécessaire pour recevoir les
appels internes : fixez leur port avec `RPC_HTTP_PORT` et lancez un processus `rpc:serve`.
L'adresse d'écoute se règle avec `SERVER_HOST` au lancement de ce processus ; cette adresse peut
différer de l'adresse du serveur habituel. Sans `RPC_HTTP_PORT`, la commande refuse de démarrer ;
le serveur web ne reçoit jamais les appels à sa place. Voir
[le serveur des appels internes](/fr/reference/rpc-http#serveur-des-appels-internes).

## Copies

| Commande | Lancée chez | Effet |
|---|---|---|
| `shadows:want --sources=users` | le service qui garde | redemande les lignes |
| `shadows:announce users --keepers=notifications` | le propriétaire | renvoie les lignes |

`shadows:want` émet l'événement `archipelago.shadow.wanted` ; le propriétaire répond par des
`archipelago.shadow.changed`.
