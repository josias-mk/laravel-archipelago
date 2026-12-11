# Ce que les services partagent

À la fin de cette page, vous savez ce qui va dans `common`, ce qui n'y va pas et comment c'est rangé.

Pour demander les permissions d'Ada, `analytics` et `iam` partagent la définition du message `Grants`
et de sa réponse. Ces contrats sont rangés dans `common`, une bibliothèque Rust dont les deux
applications dépendent. `analytics` peut ainsi envoyer `Grants` sans dépendre des modèles ni des
contrôleurs d'`iam`. Un dossier regroupe les contrats de chaque application ; `foundation` regroupe le
code commun d'authentification et de langue.

```
common/
├── Cargo.toml
├── build.rs
└── src/
    ├── lib.rs
    ├── foundation/                    ce que tous les services utilisent
    │   ├── auth/                      X-Identity, le garde, la vérification des permissions
    │   ├── http/middleware/           la langue du visiteur
    │   └── provider.rs                ce que foundation ajoute à chaque service
    ├── analytics/                     les permissions qu'analytics vérifie
    ├── iam/                           ce qu'iam publie
    │   ├── database/shadows/users/    la table de la copie des utilisateurs
    │   ├── events/                    ce qu'il annonce
    │   ├── rpc/                       les messages auxquels il répond
    │   ├── services/                  les clients : comment on interroge iam
    │   └── shadows/                   la forme de la copie
    └── notifications/                 ce que notifications publie
```

## Qui dépend de quoi

```
services/analytics ──► common ◄── services/iam
        └──────────── jamais ─────────┘
```

Dans les dépendances de l'exemple, `analytics` et `iam` utilisent `common`, sans dépendre du code de
l'autre application. Le modèle `User` reste dans l'application `iam` ; `analytics` utilise le contrat
`Grants` et le modèle de copie `UserShadow` définis dans `common`.

```toml
# services/analytics/Cargo.toml, under [dependencies]
common = { path = "../../common" }
```

## La bibliothèque

```toml
# common/Cargo.toml
[package]
name = "common"
version = "0.1.0"
edition = "2024"

[dependencies]
laravel-rust = { version = "0.1", default-features = false, features = ["database"] }
laravel-archipelago = { version = "0.2", features = ["database"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
base64 = "0.22"
hex = "0.4"
hmac = "0.12"
sha2 = "0.10"
```

```rust
// common/src/lib.rs
pub mod analytics;
pub mod foundation;
pub mod iam;
pub mod notifications;
```

```rust
// common/src/foundation/mod.rs
pub mod auth;
pub mod config;
pub mod http;
mod provider;

pub use provider::FoundationServiceProvider;
```

```rust
// common/src/iam/mod.rs
pub mod events;
pub mod rpc;
pub mod services;
pub mod shadows;
```

```rust
// common/src/notifications/mod.rs
pub mod events;
```

```rust
// common/build.rs
// Rebuild when a shadow migration changes.
fn main() {
    println!("cargo::rerun-if-changed=src/iam/database");
}
```

Les migrations de `src/iam/database/` ne sont déclarées par aucun `mod` : ce n'est pas du code de la
bibliothèque, l'attribut [`#[shadow]`](/fr/talk/copies) les lit.

## Ce que foundation ajoute

`FoundationServiceProvider` active le code de `foundation` dans chaque application. Chaque `app.rs`
enregistre ce fournisseur une fois ([Brancher un service](/fr/understand/service#les-fournisseurs)).
Le fournisseur active trois éléments :

- Le fournisseur demande à Laravel Rust de lire les réglages écrits dans `common`, comme `Gateway`
  (`GATEWAY_SECRET`), par `config.discover`. Sans cela, le garde répond par une erreur 500 à la première
  demande authentifiée.
- Le fournisseur demande à Laravel Rust de trouver les marques écrites dans `common`, comme le `#[singleton]` du
  [garde `TrustedIdentity`](/fr/talk/calls#analytics-verifie-l-identite-et-la-permission). Laravel
  Rust ne les cherche seul que dans le code de l'application ; une bibliothèque le lui demande par
  `app.discover`.
- Le fournisseur ajoute `set_locale`, la fonction exécutée à l'arrivée d'une demande pour noter la
  langue du visiteur.

```rust
// common/src/foundation/provider.rs
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

use crate::foundation::http::middleware::set_locale;

pub struct FoundationServiceProvider;

impl ServiceProvider for FoundationServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));

        app.middleware().append(set_locale);
    }
}
```

```rust
// common/src/foundation/http/mod.rs
pub mod middleware;
```

```rust
// common/src/foundation/http/middleware/mod.rs
mod locale;

pub use locale::set_locale;
```

Le module s'appelle `locale` et non `set_locale` : `#[middleware]` crée aussi un type du nom de la
fonction, qui entrerait en conflit avec un module de même nom.

```rust
// common/src/foundation/http/middleware/locale.rs
use laravel::context;
use laravel::http::{Next, Request, Response, middleware};

#[middleware]
pub async fn set_locale(request: Request, next: Next) -> laravel::Result<Response> {
    // "fr-FR,fr;q=0.9,en;q=0.8" resolves to "fr".
    let locale = request
        .header("accept-language")
        .and_then(|header| header.split([',', ';', '-']).next())
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
        .unwrap_or("en");

    context::add("locale", locale);

    Ok(next.run(request).await)
}
```

`iam` [garde cette langue](/fr/talk/events#iam-annonce) avec l'utilisateur qui s'inscrit.

## Ce qui n'y va pas

- **La logique métier.** Une règle partagée oblige à reconstruire et redéployer ensemble tous les
  services qui l'utilisent, ce que le découpage voulait éviter.
- **Les modèles, les contrôleurs, les actions** d'un service. Les partager reviendrait à lire sa base
  par un autre chemin.

## Faire évoluer ce qui est partagé

Un service reçoit une nouvelle version de `common` quand il est reconstruit, pas avant. Pendant un
déploiement, deux versions d'un contrat existent donc en même temps. C'est la raison des versions de
[messages](/fr/talk/calls#changer-un-message) et
d'[événements](/fr/talk/events#faire-evoluer-un-evenement).
