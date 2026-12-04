use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use laravel::container::Container;
use serde_json::Value;

use crate::rpc::{Call, RpcTransport};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// RpcTransport in a form a list can hold...
pub(crate) trait AnyRpcTransport: Send + Sync {
    fn invoke<'a>(&'a self, call: &'a Call) -> BoxFuture<'a, laravel::Result<Option<Value>>>;
}

impl<T: RpcTransport> AnyRpcTransport for T {
    fn invoke<'a>(&'a self, call: &'a Call) -> BoxFuture<'a, laravel::Result<Option<Value>>> {
        Box::pin(RpcTransport::invoke(self, call))
    }
}

type Factory = Box<dyn Fn(Container) -> BoxFuture<'static, laravel::Result<Arc<dyn AnyRpcTransport>>> + Send + Sync>;

#[derive(Default)]
pub struct RpcDrivers {
    factories: HashMap<String, Factory>,
}

impl RpcDrivers {
    pub fn extend<T, F, Fut>(&mut self, name: &str, factory: F) -> &mut Self
    where
        T: RpcTransport,
        F: Fn(Container) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<T>> + Send + 'static,
    {
        self.factories.insert(
            name.to_owned(),
            Box::new(move |app| {
                let transport = factory(app);

                Box::pin(async move { Ok(Arc::new(transport.await?) as Arc<dyn AnyRpcTransport>) })
            }),
        );

        self
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.factories.contains_key(name)
    }
}

// one list for the whole process: a driver's factory is the same for every application...
static RPC_DRIVERS: OnceLock<Mutex<RpcDrivers>> = OnceLock::new();

pub(crate) fn rpc_drivers() -> MutexGuard<'static, RpcDrivers> {
    RPC_DRIVERS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

pub(crate) async fn resolve(app: Container, name: String) -> laravel::Result<Arc<dyn AnyRpcTransport>> {
    let make = {
        let drivers = rpc_drivers();
        let factory = drivers
            .factories
            .get(&name)
            .ok_or_else(|| laravel::Error::msg(format!("unknown rpc driver: {name}")))?;

        factory(app)
    };

    make.await
}
