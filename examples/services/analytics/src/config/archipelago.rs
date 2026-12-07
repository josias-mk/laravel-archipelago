use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    // l'adresse des services qu'analytics appelle : elle appartient au pilote HTTP
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    // l'utilisateur d'une demande est lu dans cette copie
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
