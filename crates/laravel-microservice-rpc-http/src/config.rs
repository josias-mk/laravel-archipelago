use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct RpcHttp {
    #[env("RPC_SECRET", required)]
    pub secret: String,
    #[env("RPC_PATH", default = "{service}/rpc/{version}/{message}")]
    pub path: String,
    #[env("RPC_SIGNATURE_TTL", seconds, default = 30)]
    pub signature_ttl: ExactDuration,
    #[env("RPC_TIMEOUT", seconds, default = 2)]
    pub timeout: ExactDuration,
    #[env("RPC_BREAKER_FAILURES", default = 5)]
    pub breaker_failures: u32,
    #[env("RPC_BREAKER_OPEN", seconds, default = 10)]
    pub breaker_open: ExactDuration,
}

impl RpcHttp {
    pub fn path(&self, service: &str, version: &str, message: &str) -> String {
        let path = self
            .path
            .replace("{service}", service)
            .replace("{version}", version)
            .replace("{message}", message);

        format!("/{}", path.trim_start_matches('/'))
    }
}
