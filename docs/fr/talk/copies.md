# Garder une copie des données d'un autre service

À la fin de cette page, `notifications` envoie un mail de bienvenue au nouvel inscrit, avec une
adresse qu'il lit dans sa propre base.

`notifications` écrit aux utilisateurs. S'il demandait leur adresse à `iam` à chaque envoi, aucun
mail ne partirait pendant qu'`iam` est arrêté. Il garde donc une copie des colonnes dont il a besoin.

```
iam : un utilisateur est enregistré ou supprimé
  └─ les colonnes désignées partent dans un événement
       └─ flux
            └─ consommateur de notifications ──► sa table iam_users
```

## iam désigne ce qui sort

Rien n'est copié sans être nommé. Le mot de passe et les jetons restent chez `iam`.

```rust
// services/iam/src/models/user.rs
use laravel::auth::{Authenticatable, RememberToken};
use laravel::hash::PasswordHash;
use laravel::model::model;
use laravel::time::Timestamp;
use laravel_microservice::shadow::shadowed;

#[shadowed(name, email, locale)]
#[model]
#[derive(Authenticatable)]
pub struct User {
    pub id: i64,
    pub name: String,
    pub email: String,
    // la langue notée à l'inscription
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

Chaque écriture qui change une colonne désignée est annoncée, dans la transaction qui l'écrit.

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
use laravel_microservice::shadow::shadow;

#[shadow(service = "iam", source = "users", migrations = "src/iam/database/shadows/users")]
#[model(table = "iam_users")]
pub struct UserShadow {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub locale: String,
}

// l'utilisateur d'une demande : il s'est identifié chez iam, il n'a ici ni mot de passe ni jeton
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
        })
        .await
}
```

## notifications la garde

Une ligne dans son [fichier de configuration](/fr/reference/configuration#le-fichier-de-configuration)
suffit. `laravel migrate` crée alors la table, et `stream:consume` la tient à jour.

```rust
// services/notifications/src/config/microservice.rs
use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_microservice::Microservice;

pub fn microservice(config: &mut Config, _env: &Env) {
    // notifications garde la copie des utilisateurs d'iam
    config.section_mut::<Microservice>().keep::<UserShadow>();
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
// services/notifications/src/models/mod.rs, avec les autres modèles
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
use laravel_microservice::stream::Event;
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
use laravel_microservice::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// sa table accepte une seconde ligne pour Ada : une seconde livraison est écartée
#[stream_handler(handle_once)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.id).await?;

    // la ligne, le mail en file et l'annonce partent ensemble, ou rien ne part
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // en file : le mail n'est envoyé que si la transaction est validée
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
// services/notifications/src/lib.rs, avec les autres modules
pub mod handlers;
pub mod mail;
```

La copie existe quand `send_welcome` s'exécute, parce qu'`iam` annonce l'utilisateur avant
l'inscription, dans la même transaction et sur le même flux.

## Ce que la copie refuse

- Enregistrer ou supprimer un `UserShadow` renvoie une erreur : seul le paquet écrit la copie.
- Les écritures en masse (`update!` ou `delete` sur une requête) échappent à ce refus, parce que
  Laravel Rust n'exécute alors aucune protection de modèle. N'en faites pas sur une copie.

## Suppressions et retards

Un utilisateur supprimé chez `iam` est retiré de la copie. Le paquet retient la date du retrait, pour
qu'une annonce plus ancienne arrivée ensuite ne le fasse pas réapparaître.

De la même façon, une annonce plus ancienne que la ligne présente est ignorée. La comparaison porte
sur la date de modification : un modèle sans `updated_at` n'en annonce pas, et c'est alors la
dernière annonce reçue qui gagne.

## Ne garder qu'une partie

Le service qui garde la copie peut écarter des lignes ou calculer une valeur avant l'écriture, en
enchaînant des fonctions à `keep` :

| Méthode | Fonction attendue | Effet |
|---|---|---|
| `only` | `fn(&UserShadow) -> bool` | écarte les lignes refusées |
| `before_sync` | `fn(&mut UserShadow)` | modifie la ligne avant l'écriture |

Une ligne que `only` refuse n'est jamais écrite, et quitte la copie si elle y était.

## Remplir et réparer

Une copie ajoutée après coup est vide, et une écriture en masse chez `iam` n'est pas annoncée. Les
mêmes commandes règlent les deux cas :

```shell
# le service qui garde redemande les lignes
./notifications shadows:want --sources=users
# ou le propriétaire les renvoie
./iam shadows:announce users --keepers=notifications
```

## Une source sur son propre flux

Par défaut, une copie voyage sur le flux `default`, avec les autres événements. Une table qui change
beaucoup peut les retarder ; `iam` la place alors sur un flux à part en écrivant
`#[shadowed(name, email, locale, stream = "shadows")]`. Ce flux se déclare, dans le
[fichier de configuration](/fr/reference/configuration#le-fichier-de-configuration), chez `iam` et chez
ceux qui gardent la copie, par `microservice.stream("shadows", Stream::driver("redis"))` ; ceux-ci
lancent un second consommateur :

```shell
./notifications stream:consume --stream=shadows
```

L'ordre n'existe qu'à l'intérieur d'un flux. Ici, `send_welcome` a besoin que la copie soit remplie
avant l'inscription : gardez les deux sur le même flux.
