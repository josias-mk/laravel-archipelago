# Laravel Archipelago

Laravel Archipelago fait travailler ensemble des applications Laravel Rust en microservices :
chacune possède ses données, et elles ne se parlent que par des appels signés sur des contrats
partagés, des événements fiables et des copies en lecture seule des lignes les unes des autres. Il ne
dépend que de Laravel Rust.

- **Des appels sur contrats.** Un service en interroge un autre avec un message qu'ils partagent.
  L'appel est une requête HTTP signée, et aucun des deux côtés n'écrit de route.
- **Des événements fiables.** Un événement part une fois la transaction validée. Un handler en échec
  peut être relancé seul. À la demande, l'événement est gardé en base pour être renvoyé après une
  panne, et un handler ne le traite qu'une fois.
- **Des copies des lignes d'un autre service.** Un service garde dans sa base les colonnes dont il a
  besoin pour filtrer et joindre, tenues à jour par les événements du propriétaire.
- **N'importe quel transport, n'importe quel langage.** Les appels et les événements passent par des
  pilotes que vous pouvez remplacer. Tout ce qui voyage est du JSON : une passerelle en Go ou en Node
  y prend part.

## Installer

```toml
# services/iam/Cargo.toml, sous [dependencies]
laravel-archipelago = { version = "0.2", features = ["database"] }
laravel-archipelago-rpc-http = "0.2"
laravel-archipelago-stream-transport-redis = "0.2"
laravel-archipelago-stream-publisher-outbox = "0.2"
common = { path = "../../common" }
```

| Bibliothèque | Contenu |
|---|---|
| `laravel-archipelago` | contrats, appels, événements, copies |
| `laravel-archipelago-rpc-http` | appels en HTTP signé |
| `laravel-archipelago-stream-transport-redis` | événements sur Redis Streams |
| `laravel-archipelago-stream-publisher-outbox` | événements écrits en base avec le travail du service, envoyés juste après le commit ; `stream:publish` reprend ce qu'un processus mort a laissé |

Le cœur ne connaît aucun transport, ni l'envoi par outbox. Chacun est une bibliothèque à part, et vous
n'installez que ceux que vous utilisez. Pour un autre système que Redis ou HTTP, comme NATS, voyez
[écrire un pilote](/fr/extend/driver). La suite : [brancher un service](/fr/understand/service).

## Voir l'ensemble

Cette documentation suit un seul projet, du début à la fin : une passerelle, un service `iam` qui
possède les utilisateurs, un service `notifications` qui leur écrit et un service `analytics` qui
enregistre les inscriptions et les mails reçus, puis calcule les statistiques par heure.
[Le projet d'exemple](/fr/understand/example).

## Les patrons appliqués

- **Boîte d'envoi transactionnelle, en option.** L'événement est écrit dans la même transaction que
  les données qu'il annonce, et peut être renvoyé s'il s'est perdu entre la validation et l'envoi.
- **Consommateur idempotent, à la demande.** Un handler marqué laisse une ligne dans la transaction de
  ses écritures. Une seconde livraison trouve la ligne et ne l'appelle pas.
- **Copie par événements.** Le propriétaire annonce chaque changement, et ceux qui gardent une copie
  l'appliquent chez eux.
- **Contrats versionnés.** Les services se déploient séparément : chaque message et chaque événement
  porte la version de sa forme.
- **Disjoncteur.** Un service qui ne répond plus est mis à l'écart quelques secondes, au lieu de
  retenir tous ceux qui l'appellent.

## Ce que le paquet vous laisse

Le rangement du code, les modèles, les contrôleurs, le format des réponses et l'authentification
restent les vôtres. Une fonction entre dans le paquet quand la rater casserait l'une de ses
garanties : publier un événement avant la fin de la transaction pourrait annoncer une écriture
annulée, donc l'envoi lui revient. La passerelle, l'orchestration et le déploiement n'en font pas
partie.
