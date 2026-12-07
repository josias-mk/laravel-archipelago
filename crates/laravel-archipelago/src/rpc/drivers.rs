use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock};

use futures_util::future::BoxFuture;
use laravel::config::Config;
use laravel::container::Container;
use serde_json::Value;

use crate::rpc::{Call, RpcTransport};

// RpcTransport in a form a catalogue can hold
#[doc(hidden)]
pub trait AnyRpcTransport: Send + Sync {
    fn invoke<'a>(&'a self, call: &'a Call) -> BoxFuture<'a, laravel::Result<Option<Value>>>;
}

impl<T: RpcTransport> AnyRpcTransport for T {
    fn invoke<'a>(&'a self, call: &'a Call) -> BoxFuture<'a, laravel::Result<Option<Value>>> {
        Box::pin(RpcTransport::invoke(self, call))
    }
}

type Made = BoxFuture<'static, laravel::Result<Arc<dyn AnyRpcTransport>>>;

// A call driver a library declares with `rpc_transport!`, fixed when the program is built; an application has it
// once `enabled` says so, that is once it registered the library's provider
#[doc(hidden)]
pub struct __RpcTransport {
    pub name: &'static str,
    pub enabled: fn(&Config) -> bool,
    pub make: fn(Container) -> Made,
}

inventory::collect!(__RpcTransport);

#[doc(hidden)]
pub fn __rpc_transport<T: RpcTransport>(made: impl Future<Output = laravel::Result<T>> + Send + 'static) -> Made {
    Box::pin(async move { Ok(Arc::new(made.await?) as Arc<dyn AnyRpcTransport>) })
}

fn catalogue() -> &'static HashMap<&'static str, &'static __RpcTransport> {
    static INDEX: LazyLock<HashMap<&'static str, &'static __RpcTransport>> =
        LazyLock::new(|| inventory::iter::<__RpcTransport>().map(|driver| (driver.name, driver)).collect());

    &INDEX
}

// the call drivers this application registered, by name
pub(crate) fn rpc_drivers(config: &Config) -> Vec<&'static str> {
    let mut names: Vec<_> = catalogue()
        .values()
        .filter(|driver| (driver.enabled)(config))
        .map(|driver| driver.name)
        .collect();
    names.sort_unstable();

    names
}

pub(crate) async fn resolve(app: Container, name: &str) -> laravel::Result<Arc<dyn AnyRpcTransport>> {
    let driver = catalogue()
        .get(name)
        .filter(|driver| (driver.enabled)(app.config()))
        .ok_or_else(|| {
            laravel::Error::msg(format!(
                "RPC_DRIVER is `{name}`, which isn't a registered rpc driver: add the provider of a driver's library"
            ))
        })?;

    (driver.make)(app).await
}

// declares a call driver of a library, found by its name in RPC_DRIVER
#[macro_export]
macro_rules! rpc_transport {
    (name: $name:expr, enabled: $enabled:expr, make: $make:expr $(,)?) => {
        $crate::__private::inventory::submit! {
            $crate::rpc::__RpcTransport {
                name: $name,
                enabled: $enabled,
                make: |app| $crate::rpc::__rpc_transport(($make)(app)),
            }
        }
    };
}
