# Le projet d'exemple

À la fin de cette page, vous connaissez le projet que toute la documentation construit : ses quatre
applications, ce qu'elles se disent et où vit leur code.

Son code est dans le dossier `examples/` du dépôt, et les tests de chaque service passent. Les pages
suivantes en montrent les fichiers.

## Ce qui circule

```
client ── POST /iam/api/v1/register ──► passerelle ──────────────────────► iam
client ── POST /iam/api/v1/login ─────► passerelle ──────────────────────► iam : rend un jeton

client ── Bearer <jeton> ──► passerelle ── appel FindUserByToken ──► iam
                                 │
                                 └── X-Identity signé ──► notifications, analytics

analytics ── appel Grants (les permissions d'un utilisateur) ──► iam

iam ── UserRegistered ──► flux ─┬─► notifications : mail de bienvenue ── MailSent ──► flux ──► analytics : une ligne par mail
                                └─► analytics : une ligne par inscription
analytics : chaque heure, calcule ses statistiques depuis ses lignes
iam ── utilisateur modifié ──► flux ─┬─► notifications : met à jour sa copie
                                     └─► analytics : met à jour sa copie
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
