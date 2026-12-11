use std::collections::BTreeMap;
use std::num::NonZeroU16;

use laravel::config::Section;
use laravel::time::ExactDuration;

// what only the HTTP driver has; the wait for an answer and the putting aside come from the core
#[derive(Debug, Clone, Section)]
pub struct RpcHttp {
    #[env("RPC_SECRET", required)]
    pub secret: String,
    #[env("RPC_HTTP_PATH", default = "{service}/rpc/{version}/{message}")]
    pub path: String,
    #[env("RPC_HTTP_HOST")]
    pub host: Option<String>,
    #[env("RPC_HTTP_PORT")]
    pub port: Option<NonZeroU16>,
    #[env("RPC_HTTP_SIGNATURE_TTL", seconds, default = 30)]
    pub signature_ttl: ExactDuration,
    hosts: BTreeMap<String, String>,
}

impl RpcHttp {
    // the address of a service this one calls, such as `http://iam.svc`
    pub fn service(&mut self, name: impl Into<String>, host: impl Into<String>) -> &mut Self {
        self.hosts.insert(name.into(), host.into());

        self
    }

    pub fn host(&self, service: &str) -> Option<&str> {
        self.hosts.get(service).map(String::as_str)
    }

    pub fn path(&self, service: &str, version: &str, message: &str) -> String {
        let path = self
            .path
            .replace("{service}", service)
            .replace("{version}", version)
            .replace("{message}", message);

        format!("/{}", path.trim_start_matches('/'))
    }
}
