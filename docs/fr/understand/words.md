# Les mots employés

| Mot | Sens |
|---|---|
| service | une application qui possède une partie des données |
| passerelle | la seule entrée publique du système |
| common | le code partagé entre les services |
| contrat | ce que deux services doivent écrire pareil |
| message | une question posée à un service |
| client | la façade par laquelle on la pose |
| événement | un fait qu'un service annonce |
| flux | le canal où circulent les événements |
| enveloppe | le JSON qui transporte un événement |
| copie | des lignes d'un autre, en lecture seule |
| contexte | les valeurs qui suivent une demande |
| transport | le moyen par lequel on communique |
| pilote | la bibliothèque qui fournit un transport |

Les contrats sont de trois sortes : les messages, les événements et la forme des copies. Ce sont les
seules choses qu'un service sait d'un autre.
