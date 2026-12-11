# Les mots employés

| Mot | Sens |
|---|---|
| service | une application qui possède une partie des données |
| passerelle | la seule entrée publique du système |
| common | le code partagé entre les services |
| contrat | la forme partagée d'un message, d'un événement ou d'une copie |
| message | les données d'un appel, comme l'identifiant envoyé pour demander des permissions |
| client | les fonctions communes qui envoient les appels, comme `IamClient::grants` |
| événement | un fait qu'un service annonce |
| flux | le canal où circulent les événements |
| enveloppe | le JSON qui transporte un événement |
| copie | des lignes d'un autre, en lecture seule |
| contexte | les valeurs associées à une demande, comme la langue du visiteur |
| transport | le composant qui envoie et reçoit par HTTP, Redis ou un autre système |
| pilote | une implémentation choisie par son nom dans la configuration |
| handler | une fonction qui traite un événement, comme `send_welcome` |
| publisher | le composant qui prend en charge l'envoi d'un événement émis |
| consumer | le composant qui reçoit les événements et lance leurs handlers |
| outbox | la table où le publisher garde un événement avant son envoi |
| inbox | la table où le consumer garde un événement reçu avant son traitement |

Le contrat de `Grants` définit l'identifiant à envoyer et la liste de permissions attendue en réponse.
Le contrat de `UserRegistered` définit le contenu de l'annonce d'une inscription. `UserShadow` définit
les champs de la copie des utilisateurs. Les applications partagent ces contrats, sans partager les
modèles ni les contrôleurs d'`iam`.

Un pilote peut fournir un transport, un publisher ou un consumer. Par exemple, `redis` choisit le
transport d'événements ; `outbox` choisit l'envoi avec stockage avant publication ; `inbox` choisit la
réception avec stockage avant traitement. Ces trois choix répondent à des responsabilités différentes.
