# Le projet d'exemple

À la fin de cette page, vous connaissez le projet que toute la documentation construit : ses quatre
applications, ce qu'elles se disent et où vit leur code.

Son code est dans le dossier `examples/` du dépôt, et les tests de chaque service passent. Les pages
suivantes en montrent les fichiers.

## Ce qui circule

Quatre parcours, chacun lu de haut en bas. Une colonne est une application, et le `flux` est le
Redis où passent les événements.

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

La passerelle demande à `iam` à qui est le jeton, puis transmet la demande à `analytics` avec un
en-tête `X-Identity` qu'elle signe. `analytics` demande à `iam` les permissions d'Ada avant de
répondre.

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

`iam` écrit l'utilisateur et annonce `UserRegistered` dans la même transaction. `notifications`
envoie le mail de bienvenue et annonce `MailSent`. `analytics` garde une ligne pour l'inscription
et une pour le mail, puis calcule ses statistiques chaque heure depuis ses lignes.

```
         iam                flux            notifications         analytics
          │                   │                   │                   │
          │─ UserRegistered ─►│                   │                   │
          │                   │─ UserRegistered ─►│                   │
          │                   │◄─── MailSent ─────│                   │
          │                   │─────────── UserRegistered ───────────►│
          │                   │────────────── MailSent ──────────────►│
          │                   │                   │                   │
```

### Un utilisateur modifié

`iam` annonce le changement, et chaque service qui garde une copie des utilisateurs la met à jour.

```
         iam                flux            notifications         analytics
          │                   │                   │                   │
          │───── modifié ────►│                   │                   │
          │                   │── copie à jour ──►│                   │
          │                   │──────────── copie à jour ────────────►│
          │                   │                   │                   │
```

## Qui fait quoi

| Application | Possède | Demande ou écoute |
|---|---|---|
| passerelle | rien | `FindUserByToken` |
| `iam` | les utilisateurs, leurs rôles et leurs jetons | rien |
| `notifications` | les notifications | `UserRegistered`, copie des utilisateurs ; annonce `MailSent` |
| `analytics` | une ligne par inscription et par mail, et leurs statistiques par heure | `Grants`, `UserRegistered`, `MailSent`, copie des utilisateurs |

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
