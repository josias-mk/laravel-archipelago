---
layout: home

hero:
  name: Laravel Archipelago
  text: Des services Laravel Rust indépendants
  tagline: Des appels signés, des événements fiables et des copies en lecture seule entre des applications qui gardent chacune leurs données.
  actions:
    - theme: brand
      text: Lire la documentation
      link: /fr/
    - theme: alt
      text: Voir l'exemple complet
      link: /fr/understand/example

features:
  - title: Des appels sur contrats
    details: Un service en interroge un autre avec un message qu'ils partagent. L'appel est une requête HTTP signée, et aucun des deux côtés n'écrit de route.
  - title: Des événements fiables
    details: Un événement part une fois la transaction validée. Un handler en échec est relancé seul, et un événement gardé en base est renvoyé après une panne.
  - title: Des copies en lecture seule
    details: Un service garde dans sa base les colonnes d'un autre dont il a besoin pour filtrer et joindre, tenues à jour par les événements du propriétaire.
  - title: Des transports remplaçables
    details: HTTP porte les appels et Redis Streams les événements. Pour un autre système, comme NATS, vous écrivez un pilote, sans toucher au code de vos services.
---
