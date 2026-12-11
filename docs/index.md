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
    - theme: alt
      text: Read in English
      link: /en/

features:
  - title: Des appels sur contrats
    details: analytics demande les permissions d'un utilisateur à iam avec le message partagé Grants. Le transport HTTP signe l'appel et fournit la route qui reçoit le message.
  - title: Des événements fiables
    details: Avec l'envoi outbox, l'événement est conservé en base avec l'inscription, puis envoyé après validation. La commande de reprise renvoie les événements laissés par un processus arrêté. Une fonction de traitement en échec peut être relancée seule.
  - title: Des copies en lecture seule
    details: Un service garde dans sa base les colonnes d'un autre dont il a besoin pour filtrer et joindre, tenues à jour par les événements du propriétaire.
  - title: Des transports remplaçables
    details: HTTP porte les appels et Redis Streams les événements. Pour un autre système, comme NATS, vous écrivez un pilote, sans toucher au code de vos services.
---
