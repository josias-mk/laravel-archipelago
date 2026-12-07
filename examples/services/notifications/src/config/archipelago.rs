use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;

pub fn archipelago(config: &mut Config, _env: &Env) {
    // notifications garde la copie des utilisateurs d'iam
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
