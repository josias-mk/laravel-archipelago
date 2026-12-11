# Laravel Archipelago

Laravel Archipelago fournit les fondations pour faire communiquer des services distribués écrits
avec Laravel Rust : échanger des appels et des événements, et maintenir des copies locales des
données d'autres services.

Le paquet fournit un transport HTTP signé pour les appels et un transport Redis Streams pour les
événements. Un transport est le composant qui fait passer les demandes ou les événements entre les
applications. Les interfaces du paquet permettent d'écrire un autre transport sans changer les
appels ni les fonctions qui répondent aux demandes ou traitent les événements.

- **Des appels sur contrats partagés.** Un service interroge un autre avec un message partagé qui
  définit les données de la demande et le type de réponse attendu. Le transport HTTP fourni signe
  les appels et reçoit les demandes dans un processus dédié, sans route à écrire.
- **Des événements entre services.** Un événement annonce un fait survenu dans un service.
  D'autres services peuvent déclencher leurs propres traitements en réaction, sans que le service
  émetteur connaisse les destinataires.
- **Des événements conservés jusqu'à leur envoi.** Le composant d'envoi `outbox` enregistre
  l'événement dans la même transaction en base que les données concernées. Si la transaction est
  annulée, l'événement n'est pas envoyé. Après la validation de la transaction, `outbox` commence
  l'envoi et conserve l'événement en base jusqu'à la confirmation du transport. Si le processus
  s'arrête, la commande de reprise `stream:publish` retrouve les événements encore en attente et
  reprend leur envoi.
- **Des copies des lignes d'un autre service.** Un service garde dans sa base les colonnes dont il a
  besoin pour filtrer et joindre, tenues à jour par les événements du propriétaire.
- **Des échanges avec d'autres langages.** Le format JSON des demandes, réponses et événements est
  documenté pour intégrer des services écrits dans d'autres langages.

## Le projet d'exemple

Cette documentation suit un seul projet, du début à la fin : une passerelle, un service `iam` qui
possède les utilisateurs, un service `notifications` qui leur écrit et un service `analytics` qui
calcule les statistiques d'inscriptions depuis sa copie des utilisateurs.
[Le projet d'exemple](/fr/understand/example).

## Installer

```toml
# services/iam/Cargo.toml, under [dependencies]
laravel-archipelago = { version = "0.3", features = ["database"] }
laravel-archipelago-rpc-http = "0.3"
laravel-archipelago-stream-transport-redis = "0.3"
laravel-archipelago-stream-publisher-outbox = "0.3"
common = { path = "../../common" }
```

| Bibliothèque | Contenu |
|---|---|
| `laravel-archipelago` | contrats, appels, événements, copies |
| `laravel-archipelago-rpc-http` | appels en HTTP signé |
| `laravel-archipelago-stream-transport-redis` | événements sur Redis Streams |
| `laravel-archipelago-stream-publisher-outbox` | stockage des événements avant envoi et reprise des envois |

Les transports HTTP et Redis et l'envoi avec stockage sont des bibliothèques distinctes. Installez
les bibliothèques utilisées par votre application. Pour un autre système que Redis ou HTTP, comme NATS, voyez
[écrire un pilote](/fr/extend/driver). La suite : [brancher un service](/fr/understand/service).

## Les patrons appliqués

- **Boîte d'envoi transactionnelle, en option.** L'événement est écrit dans la même transaction que
  les données qu'il annonce, et peut être renvoyé s'il s'est perdu entre la validation et l'envoi.
- **Protection contre les nouvelles livraisons.** Le consumer, le composant qui reçoit les événements
  et lance les handlers, mémorise les traitements réussis. Avec `direct`, la marque `handle_once`
  demande cette mémorisation après la réussite du handler. Avec `inbox`, le consumer conserve les
  événements reçus en base et valide l'état du traitement avec les écritures du handler.
- **Copie par événements.** Le propriétaire annonce chaque changement, et ceux qui gardent une copie
  l'appliquent chez eux.
- **Contrats versionnés.** Chaque message et chaque événement porte une version de son contenu,
  pour distinguer, par exemple, un ancien champ `id` de son remplaçant `user_id`.
- **Disjoncteur.** Un service qui ne répond plus est mis à l'écart quelques secondes, au lieu de
  retenir tous ceux qui l'appellent.

## Ce que le paquet vous laisse

Le rangement du code, les modèles, les contrôleurs, le format des réponses et l'authentification
restent les vôtres. Votre action crée l'utilisateur et émet `UserRegistered` ; le publisher attend la
validation de la transaction avant l'envoi. Une inscription annulée n'est donc pas annoncée aux
autres applications. La passerelle, l'orchestration et le déploiement restent hors du paquet.
