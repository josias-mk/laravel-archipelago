use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::container::Container;
use laravel::redis::{self, Commands, Connection};
use laravel::time::ZonedDateTime;
use tokio::sync::OnceCell;

use crate::__private::redis_milliseconds;
use crate::rpc::drivers::{self, AnyRpcTransport};
use crate::sync::lock;
use crate::testing::rpc::FakeCalls;
use crate::{AnswerStore, Archipelago};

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
                let driver = &self.app.config().section::<Archipelago>().rpc_driver;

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
        redis.pset_ex(&key, answer, redis_milliseconds(ttl)).await?;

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

// the Redis every service sees, so the owner of the data can forget what the others remember
fn answers() -> laravel::Result<Option<Connection>> {
    let config = laravel::config();
    let archipelago = config.section::<Archipelago>();
    match archipelago.rpc_cache_driver {
        AnswerStore::Memory => Ok(None),
        AnswerStore::Redis if archipelago.rpc_cache_url.is_none() => Err(laravel::Error::msg(
            "RPC_CACHE_DRIVER is `redis`, but RPC_CACHE_URL isn't set",
        )),
        AnswerStore::Redis => redis::connection(Archipelago::ANSWERS_CONNECTION).map(Some),
    }
}

fn answer_key(key: &str) -> String {
    format!("{}{key}", laravel::config().section::<Archipelago>().rpc_cache_prefix)
}
