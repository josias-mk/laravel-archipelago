# Garder une copie des données d'un autre service

À la fin de cette page, `send_welcome`, dans `notifications`, prépare le mail de bienvenue avec une
adresse lue dans la base locale.

La fonction `send_welcome` a besoin du nom, de l'adresse et de la langue d'Ada pour préparer son mail.
Une lecture locale permet de préparer ce mail même quand `iam` est arrêté. `notifications` garde donc
une copie des champs partagés des utilisateurs dans sa propre base.

```
iam : un utilisateur est enregistré ou supprimé
  └─ les colonnes désignées partent dans un événement
       └─ flux
            └─ consommateur de notifications ──► sa table iam_users
```

## iam désigne les champs partagés {#iam-designe-ce-qui-sort}

Rien n'est copié sans être nommé : `iam` annonce les colonnes de la copie, et seulement elles. Le mot de
passe et les jetons restent chez `iam`.

```rust
// services/iam/src/models/user.rs
use common::iam::shadows::UserShadow;
use laravel::auth::{Authenticatable, RememberToken};
use laravel::hash::PasswordHash;
use laravel::model::model;
use laravel::time::Timestamp;
use laravel_archipelago::shadow::shadowed;

#[shadowed(UserShadow)]
#[model]
#[derive(Authenticatable)]
pub struct User {
    pub id: i64,
    pub name: String,
    pub email: String,
    // Locale recorded at registration.
    pub locale: String,
    pub email_verified_at: Option<Timestamp>,
    #[serde(skip)]
    pub password: PasswordHash,
    #[serde(skip)]
    pub remember_token: Option<RememberToken>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

Quand l'action d'inscription crée Ada, le paquet émet l'annonce des champs partagés dans la même
transaction. Les modifications et la suppression du modèle `User` déclenchent aussi les annonces
nécessaires à la copie. La marque `#[shadowed]` relie ces opérations aux événements de modèle
`Created`, `Updated` et `Deleted<User>` de Laravel Rust, avec `#[listener(at_dispatch)]` pour intervenir
dans la transaction d'écriture. Une colonne déclarée dans la copie mais absente de `User` empêche
`iam` de démarrer.

## La forme de la copie

`iam` la décrit une fois, avec sa table, pour tous les services qui voudront la garder :

```rust
// common/src/iam/shadows/mod.rs
mod user_shadow;

pub use user_shadow::UserShadow;
```

```rust
// common/src/iam/shadows/user_shadow.rs
use laravel::auth::Authenticatable;
use laravel::hash::PasswordHash;
use laravel::model::model;
use laravel::time::Timestamp;
use laravel_archipelago::shadow::shadow;

#[shadow(service = "iam", source = "users", migrations = "src/iam/database/shadows/users")]
#[model(table = "iam_users")]
pub struct UserShadow {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub locale: String,
    pub email_verified_at: Option<Timestamp>,
    pub created_at: Timestamp,
    // Source timestamp: ignore announcements older than the stored row.
    pub updated_at: Timestamp,
}

// The request user authenticates through iam; this copy has no password or token.
impl Authenticatable for UserShadow {
    type Id = i64;

    fn auth_id(&self) -> i64 {
        self.id
    }

    fn auth_password(&self) -> Option<&PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}
```

La copie sert aussi d'utilisateur d'une demande : `analytics`, qui la garde comme `notifications`, y
trouve la personne nommée par `X-Identity` ([les appels](/fr/talk/calls#analytics-verifie-l-identite-et-la-permission)).
Laravel Rust admet un utilisateur sans mot de passe, quand il s'est identifié ailleurs.

`analytics` utilise aussi la date de création conservée dans cette copie pour calculer les
inscriptions par heure. Cette date vient d'`iam`, pas du moment où la copie est reçue.

```rust
// common/src/iam/database/shadows/users/2026_12_02_000000_create_iam_users_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("iam_users", |table| {
            table.big_integer("id").primary();
            table.string("name");
            table.string("email");
            table.string("locale");
            table.timestamp("email_verified_at").nullable();
            table.timestamp("created_at");
            table.timestamp("updated_at");
        })
        .await
}
```

## notifications conserve la copie {#notifications-la-garde}

Une ligne dans son [fichier de configuration](/fr/reference/configuration#le-fichier-de-configuration)
suffit. `laravel migrate` crée alors la table, et `stream:consume` la tient à jour.

```rust
// services/notifications/src/config/archipelago.rs
use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;

pub fn archipelago(config: &mut Config, _env: &Env) {
    // notifications keeps a copy of iam's users.
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
```

## notifications écrit au nouvel inscrit

La copie se lit comme n'importe quel modèle.

```rust
// services/notifications/database/migrations/2026_12_02_000000_create_notifications_table.rs
use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("notifications", |table| {
            table.id();
            table.big_integer("user_id").index();
            table.string("kind");
            table.timestamps();
        })
        .await
}
```

```rust
// services/notifications/src/models/notification.rs
use laravel::model::model;
use laravel::time::Timestamp;

#[model]
pub struct Notification {
    pub id: i64,
    pub user_id: i64,
    pub kind: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

```rust
// services/notifications/src/models/mod.rs, alongside existing models
mod notification;

pub use notification::Notification;
```

```rust
// services/notifications/src/mail/mod.rs
mod welcome;

pub use welcome::Welcome;
```

```rust
// services/notifications/src/mail/welcome.rs
use laravel::mail::{Mailable, Message};
use laravel::view::{data, view};

pub struct Welcome {
    pub name: String,
    pub locale: String,
}

impl Mailable for Welcome {
    fn build(&self) -> laravel::Result<Message> {
        let (subject, template) = match self.locale.as_str() {
            "fr" => ("Bienvenue", "mail.welcome-fr"),
            _ => ("Welcome", "mail.welcome-en"),
        };

        Ok(Message::new()
            .subject(subject)
            .view(view(template, data! { name => self.name })))
    }
}
```

```html
<!-- services/notifications/resources/views/mail/welcome-fr.html -->
<p>Bienvenue, {{ name }}.</p>
```

```html
<!-- services/notifications/resources/views/mail/welcome-en.html -->
<p>Welcome, {{ name }}.</p>
```

Le mail part dans la langue qu'Ada avait à son inscription : `iam` l'a notée et l'envoie avec la
copie, comme son nom et son adresse.

`notifications` annonce à son tour que le mail est confié à la file. L'événement est un contrat : il
va dans son dossier de [`common`](/fr/talk/common#la-bibliotheque), `common/src/notifications`.

```rust
// common/src/notifications/events/mod.rs
mod mail_sent;

pub use mail_sent::MailSent;
```

```rust
// common/src/notifications/events/mail_sent.rs
use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "notifications.mail.sent")]
pub struct MailSent {
    pub notification_id: i64,
    pub user_id: i64,
    pub kind: String,
}
```

```rust
// services/notifications/src/handlers/send_welcome.rs
use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel::{db, mail};
use laravel_archipelago::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// The table allows another row for Ada; handle_once filters repeated deliveries.
#[stream_handler(handle_once)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.user_id).await?;

    // The row, queued mail and event commit together.
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // The queued mail is released only after the transaction commits.
        mail::to(&user.email)
            .queue(Welcome { name: user.name.clone(), locale: user.locale.clone() })
            .await?;

        MailSent {
            notification_id: notification.id,
            user_id: user.id,
            kind: notification.kind,
        }
        .emit()
        .await?;

        Ok(())
    })
    .await
}
```

```rust
// services/notifications/src/handlers/mod.rs
mod send_welcome;
```

```rust
// services/notifications/src/lib.rs, alongside existing modules
pub mod handlers;
pub mod mail;
```

L'action d'inscription crée le modèle `User` avant d'émettre `UserRegistered`. Le paquet annonce donc
la copie d'Ada avant l'événement d'inscription, dans la même transaction et sur le même flux.
Avec un seul lecteur, le consommateur traite l'annonce de copie avant d'appeler `send_welcome`.
Pour maintenir cet ordre avec plusieurs processus de `notifications`, activez
`EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true` : le transport réserve alors la lecture à un seul processus
à la fois ([lecture Redis](/fr/reference/stream-redis#un-ou-plusieurs-lecteurs)).

## Ce que la copie refuse

- Enregistrer ou supprimer un `UserShadow` renvoie une erreur : seul le paquet écrit la copie.
- Les écritures en masse (`update!` ou `delete` sur une requête) échappent à ce refus, parce que
  Laravel Rust n'exécute alors aucune protection de modèle. N'en faites pas sur une copie.

## Suppressions et retards

Chaque ligne a une version, que le paquet compare : une annonce plus ancienne que la ligne gardée est
ignorée. Par défaut, la version est `updated_at`, la date de la source que la copie garde ; une copie
sans `updated_at` n'a pas de version. Dans ce cas, le traitement de synchronisation applique les
valeurs de chaque annonce reçue sans comparer les dates.

Un utilisateur supprimé chez `iam` est retiré de la copie. Laravel Rust n'ayant pas de suppression
logique, le paquet retient la date du retrait dans une table à lui, `shadow_removals`, créée par
`migrate` chez un service qui garde une copie : une annonce plus ancienne que le retrait ne fait pas
réapparaître la ligne. Pour une suppression, la version est la plus récente des deux dates, `updated_at`
et la date du retrait.

## Ne garder qu'une partie

Par défaut, `keep::<UserShadow>()` conserve tous les utilisateurs annoncés. Un `Keeper` définit les
règles de synchronisation d'une copie : les lignes acceptées, leur version et les valeurs calculées
avant écriture. Pour ne conserver que les utilisateurs dont l'adresse est vérifiée, une application
réutilise les champs, la table et la migration de `UserShadow` avec la règle suivante. C'est une
variante : `notifications`, dans l'exemple, conserve tous les utilisateurs.

```rust
// services/notifications/src/shadows/mailable_users.rs
use common::iam::shadows::UserShadow;
use laravel_archipelago::shadow::Keeper;

// iam's user copy filtered to users eligible for email.
pub struct MailableUsers;

impl Keeper for MailableUsers {
    type Shadow = UserShadow;

    fn should_be_shadowed(user: &UserShadow) -> bool {
        user.email_verified_at.is_some()
    }
}
```

```rust
// services/notifications/src/config/archipelago.rs, using this Keeper instead of UserShadow
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;

use crate::shadows::mailable_users::MailableUsers;

pub fn archipelago(config: &mut Config, _env: &Env) {
    config.section_mut::<Archipelago>().keep::<MailableUsers>();
}
```

| Méthode de `Keeper` | Rôle | Par défaut |
|---|---|---|
| `version(row) -> Option<i64>` | la version de la ligne | `updated_at` en millisecondes, si la copie l'a |
| `should_be_shadowed(row) -> bool` | garder ou non la ligne ; une ligne refusée n'est jamais écrite, et quitte la copie si elle y était | tout garder |
| `before_sync(row, previous)` | calculer avant l'écriture ce que la source n'annonce pas ; `previous` est la ligne gardée | ne rien changer |

`UserShadow` a pour cela le champ `email_verified_at`, que `User` a aussi.

## Réagir quand la copie change

Le paquet écrit la copie par des écritures de modèle : Laravel Rust lance alors `Created`, `Updated` et
`Deleted<UserShadow>`, qu'un `#[listener]` du service écoute comme pour n'importe quel modèle.

```rust
// services/notifications/src/listeners/address_changed.rs
use common::iam::shadows::UserShadow;
use laravel::event::{Event, listener};
use laravel::model::Updated;

#[listener]
pub async fn address_changed(event: Event<Updated<UserShadow>>) -> laravel::Result<()> {
    if event.changes.has(UserShadow::email) {
        tracing::info!(user_id = event.model.id, "the address of a user changed at iam");
    }

    Ok(())
}
```

## Remplir et réparer

Une copie ajoutée après coup est vide, et une écriture en masse chez `iam` n'est pas annoncée. Les
mêmes commandes règlent les deux cas :

```shell
# The application keeping the copy requests the source rows.
./notifications shadows:want --sources=users
# Or the source owner announces the rows.
./iam shadows:announce users --keepers=notifications
```

## Une source sur son propre flux

Par défaut, une copie voyage sur le flux `default`, avec les autres événements. Une table qui change
beaucoup peut les retarder ; la copie se place alors sur un flux à part :
`#[shadow(service = "iam", source = "users", stream = "shadows", migrations = …)]`. Le propriétaire et
ceux qui gardent la copie lisent la même déclaration. Ce flux se déclare, dans le
[fichier de configuration](/fr/reference/configuration#le-fichier-de-configuration), chez `iam` et chez
ceux qui gardent la copie, par `archipelago.stream("shadows", Stream::driver("redis"))` ; ceux-ci
lancent un second consommateur :

```shell
./notifications stream:consume --stream=shadows
```

L'ordre n'existe qu'à l'intérieur d'un flux. Ici, `send_welcome` a besoin que la copie soit remplie
avant l'inscription : gardez les deux sur le même flux.
