use std::collections::BTreeMap;

use laravel::config::Section;

#[derive(Debug, Clone, Section)]
pub struct Microservice {
    #[env("SERVICE_NAME", required)]
    pub name: String,
    #[env("RPC_DRIVER", default = "http")]
    pub rpc_driver: String,
    #[env("RPC_CACHE_CONNECTION", default = "shared")]
    pub rpc_cache_connection: String,
    #[env("RPC_CACHE_PREFIX")]
    pub rpc_cache_prefix: String,
    #[env("EVENT_STREAM_DRIVER", default = "memory")]
    pub event_stream_driver: String,
    #[env("EVENT_STREAM_RELIABLE_PUBLISH", default = false)]
    pub reliable_publish: bool,
    #[env("EVENT_STREAM_HANDLE_ONCE", default = false)]
    pub handle_once: bool,
    #[env("EVENT_STREAM_ARCHIVE", default = "file")]
    pub archive: String,
    services: BTreeMap<String, String>,
}

impl Microservice {
    pub fn service(&mut self, name: impl Into<String>, host: impl Into<String>) -> &mut Self {
        self.services.insert(name.into(), host.into());

        self
    }

    pub fn host(&self, service: &str) -> Option<&str> {
        self.services.get(service).map(String::as_str)
    }

    pub(crate) fn calls_others(&self) -> bool {
        !self.services.is_empty()
    }
}
