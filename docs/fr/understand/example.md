# Le projet d'exemple

À la fin de cette page, vous connaissez le projet que toute la documentation construit : ses quatre
applications, ce qu'elles se disent et où vit leur code.

Le code est dans le dossier `examples/` du dépôt. Les pages suivantes montrent les fichiers de chaque
application et les tests associés.

## Ce qui circule

Les schémas suivants présentent les échanges entre applications. Les pages consacrées aux appels,
aux événements et aux copies détaillent ensuite les fonctions et les transports responsables de
chaque échange.

### Se connecter

Ada envoie son adresse et son mot de passe à la passerelle, qui les passe à `iam`. `iam` rend un
jeton. La passerelle retire le nom du service de l'adresse : `/iam/api/v1/login` devient
`/api/v1/login` chez `iam`. L'inscription (`POST /iam/api/v1/register`) suit le même chemin, sans
jeton.

```
          client                  passerelle                    iam
             │                         │                         │
             │───────── login ────────►│                         │
             │                         │───────── login ────────►│
             │                         │◄──────── jeton ─────────│
             │◄──────── jeton ─────────│                         │
             │                         │                         │
```

### Appeler `analytics` avec le jeton

Le greffon d'authentification de la passerelle demande à `iam` quel utilisateur possède le jeton.
Le greffon signe ensuite l'en-tête `X-Identity` transmis à `analytics`. La politique de lecture des
statistiques demande les permissions d'Ada à `iam` avant d'autoriser la réponse.

```
       client            passerelle              iam              analytics
          │                   │                   │                   │
          │─── GET + jeton ──►│                   │                   │
          │                   │─ FindUserByToken ►│                   │
          │                   │◄────── 42 ────────│                   │
          │                   │────────── GET + X-Identity ──────────►│
          │                   │                   │◄── Grants(42) ────│
          │                   │                   │─── permissions ──►│
          │                   │◄──────────── 200 ou 403 ──────────────│
          │◄── 200 ou 403 ────│                   │                   │
          │                   │                   │                   │
```

### Une inscription

L'action d'inscription d'`iam` écrit l'utilisateur et émet `UserRegistered` dans la même transaction.
Dans `notifications`, `send_welcome` met le mail de bienvenue en file. La commande `analytics:compute`
calcule les inscriptions par heure depuis les dates de création de la copie des utilisateurs.

```
         iam                flux            notifications         analytics
          │                   │                   │                   │
          │─ UserRegistered ─►│                   │                   │
          │                   │─ UserRegistered ─►│                   │
          │                   │                   │                   │
```

### Un utilisateur modifié

Quand le modèle `User` change chez `iam`, le paquet annonce les nouvelles valeurs des champs partagés.
Le traitement des copies applique cette annonce à la table locale de `notifications` et d'`analytics`.

```
         iam                flux            notifications         analytics
          │                   │                   │                   │
          │───── modifié ────►│                   │                   │
          │                   │── copie à jour ──►│                   │
          │                   │──────────── copie à jour ────────────►│
          │                   │                   │                   │
```

## Qui fait quoi

| Application | Données propres | Appels envoyés | Événements traités |
|---|---|---|---|
| passerelle | aucune | `FindUserByToken` | aucun |
| `iam` | utilisateurs, rôles, jetons | aucun | aucun événement métier |
| `notifications` | notifications | aucun | `UserRegistered` |
| `analytics` | statistiques | `Grants` | aucun événement métier |

`notifications` et `analytics` gardent aussi la copie des utilisateurs. Le paquet traite les annonces
nécessaires à cette copie dans chaque application.

La passerelle est la seule porte d'entrée. Elle vérifie le jeton du client une fois, puis transmet à
chaque service un en-tête `X-Identity` qu'elle signe. Les services ne lisent jamais le jeton, et les
adresses d'appel ne sont pas exposées au public.

La passerelle n'appartient pas au paquet. Dans l'exemple, c'est Traefik avec un module en Go, qui parle
[le même format](/fr/talk/other-languages) que les services ; une autre application ou un autre
greffon, en Node par exemple, ferait de même.

## Le dépôt

```
common/                  une seule bibliothèque Rust
└── src/
    ├── foundation/      ce que tous les services utilisent
    ├── iam/             ce qu'iam publie
    └── notifications/   ce que notifications publie
services/
├── iam/
├── notifications/
└── analytics/
gateway/
```

Chaque service est une application Laravel Rust, avec son déploiement. Ce qu'ils ont en commun est
dans [`common`](/fr/talk/common).

## Où chaque partie est montrée

| Ce que vous voulez voir | Page |
|---|---|
| brancher un service | [Brancher un service](/fr/understand/service) |
| `analytics` demande à `iam` | [Appels](/fr/talk/calls) |
| `iam` annonce une inscription | [Événements](/fr/talk/events) |
| `notifications` écrit au nouvel inscrit | [Copies](/fr/talk/copies) |
| la passerelle appelle `iam` | [Autres langages](/fr/talk/other-languages) |
