use common::iam::shadows::UserShadow;
use laravel::config::{Config, Env};
use laravel_archipelago::Archipelago;
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    // The HTTP driver configures the addresses analytics calls.
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    // The authenticated request user is read from this copy.
    config.section_mut::<Archipelago>().keep::<UserShadow>();
}
