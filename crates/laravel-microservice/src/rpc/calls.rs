use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use laravel::container::Container;
use laravel::redis::{self, Commands, Connection};
use laravel::time::ZonedDateTime;
use tokio::sync::OnceCell;

use crate::Microservice;
use crate::rpc::drivers::{self, AnyRpcTransport};
use crate::testing::rpc::FakeCalls;

// What one application keeps about its calls: its transport, built at the first call, the fakes
// that replace it in a test, and the answers it remembers when they stay in memory...
pub(crate) struct Calls {
    app: Container,
    transport: OnceCell<Arc<dyn AnyRpcTransport>>,
    fakes: Mutex<Vec<Arc<FakeCalls>>>,
    memory: Mutex<HashMap<String, Remembered>>,
}

struct Remembered {
    answer: String,
    expires_at: Option<ZonedDateTime>,
}

impl Calls {
    pub(crate) fn new(app: Container) -> Self {
        Self {
            app,
            transport: OnceCell::new(),
            fakes: Mutex::new(Vec::new()),
            memory: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn transport(&self) -> laravel::Result<&Arc<dyn AnyRpcTransport>> {
        self.transport
            .get_or_try_init(|| {
                let driver = self.app.config().section::<Microservice>().rpc_driver.clone();

                drivers::resolve(self.app.clone(), driver)
            })
            .await
    }

    pub(crate) fn fake(&self) -> Option<Arc<FakeCalls>> {
        lock(&self.fakes).last().cloned()
    }

    pub(crate) fn push_fake(&self, fake: Arc<FakeCalls>) {
        lock(&self.fakes).push(fake);
    }

    pub(crate) fn remove_fake(&self, fake: &Arc<FakeCalls>) {
        lock(&self.fakes).retain(|active| !Arc::ptr_eq(active, fake));
    }

    pub(crate) async fn remembered(&self, key: &str) -> laravel::Result<Option<String>> {
        let key = answer_key(key);
        let Some(mut redis) = answers()? else {
            let now = laravel::now();
            let mut memory = lock(&self.memory);
            memory.retain(|_, kept| kept.expires_at.as_ref().is_none_or(|expires_at| *expires_at > now));

            return Ok(memory.get(&key).map(|kept| kept.answer.clone()));
        };

        Ok(redis.get(&key).await?)
    }

    pub(crate) async fn remember(&self, key: &str, answer: String, ttl: Duration) -> laravel::Result<()> {
        let key = answer_key(key);
        let Some(mut redis) = answers()? else {
            let expires_at = laravel::now().checked_add(ttl).ok();
            lock(&self.memory).insert(key, Remembered { answer, expires_at });

            return Ok(());
        };
        redis.pset_ex(&key, answer, milliseconds(ttl)).await?;

        Ok(())
    }

    pub(crate) async fn forget(&self, key: &str) -> laravel::Result<()> {
        let key = answer_key(key);
        let Some(mut redis) = answers()? else {
            lock(&self.memory).remove(&key);

            return Ok(());
        };
        redis.del(&key).await?;

        Ok(())
    }
}

// the Redis every service sees, so the owner of the data can forget what the others remember;
// `memory` keeps them inside the application, as CACHE_STORE=memory does in tests...
fn answers() -> laravel::Result<Option<Connection>> {
    match laravel::config()
        .section::<Microservice>()
        .rpc_cache_connection
        .as_str()
    {
        "memory" => Ok(None),
        name => redis::connection(name).map(Some),
    }
}

// as Laravel Rust's Redis cache store counts them: Redis rejects zero and lifetimes past i64 once added to now...
fn milliseconds(ttl: Duration) -> u64 {
    u64::try_from(ttl.as_millis())
        .unwrap_or(u64::MAX)
        .clamp(1, i64::MAX as u64 / 2)
}

fn answer_key(key: &str) -> String {
    format!("{}{key}", laravel::config().section::<Microservice>().rpc_cache_prefix)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
