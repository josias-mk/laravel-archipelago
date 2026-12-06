use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use laravel::redis;
use uuid::Uuid;

use crate::Microservice;
use crate::stream::Envelope;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Failure {
    pub(crate) handler_name: String,
    pub(crate) envelope: Envelope,
    pub(crate) last_error: String,
    pub(crate) first_failed_at: String,
    pub(crate) last_failed_at: String,
    pub(crate) failure_count: u32,
}

impl Failure {
    pub(crate) fn member(&self) -> String {
        member(&self.envelope.id, &self.handler_name)
    }

    pub(crate) fn handled_by(&self, handler: &str) -> bool {
        self.handler_name == handler || self.handler_name.ends_with(&format!("::{handler}"))
    }
}

// one note per (event, handler): a second failure of the same pair updates it
fn member(event_id: &str, handler: &str) -> String {
    format!("{event_id}:{handler}")
}

pub(crate) enum Failures {
    // in the process, for tests, like EVENT_STREAM_TRANSPORT_DRIVER=memory
    Memory {
        notes: Mutex<BTreeMap<String, (i64, Failure)>>,
        locked: Mutex<bool>,
    },
    Redis {
        connection: String,
        index: String,
    },
}

const RECORD: &str = "
redis.call('HSETNX', KEYS[1], 'first_failed_at', ARGV[4])
redis.call('HSET', KEYS[1], 'handler_name', ARGV[1], 'envelope', ARGV[2], 'last_error', ARGV[3], 'last_failed_at', ARGV[4])
redis.call('HINCRBY', KEYS[1], 'failure_count', 1)
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[6])
return 1";

const RELEASE: &str = "
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0";

const RENEW: &str = "
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0";

// renewed every third of it while `stream:retry` runs; a crashed command frees the service after this
const RETRY_LEASE: Duration = Duration::from_secs(60);

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

impl Failures {
    pub(crate) fn new(microservice: &Microservice) -> laravel::Result<Self> {
        match microservice.failed_driver.as_str() {
            "memory" => Ok(Self::Memory {
                notes: Mutex::default(),
                locked: Mutex::default(),
            }),
            "redis" => Ok(Self::Redis {
                connection: microservice.failed_connection.clone(),
                index: format!("microservice:failed:{}", microservice.name),
            }),
            driver => Err(laravel::Error::msg(format!(
                "EVENT_STREAM_FAILED_DRIVER is `{driver}`; it takes `redis` or `memory`"
            ))),
        }
    }

    pub(crate) async fn record(
        &self,
        envelope: &Envelope,
        handler: &str,
        error: &laravel::Error,
    ) -> laravel::Result<()> {
        let now = laravel::now();
        let failed_at = now.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
        let score = now.timestamp().as_millisecond();
        let error = format!("{error:#}");

        match self {
            Self::Memory { notes, .. } => {
                let mut notes = lock(notes);
                let note = notes.entry(member(&envelope.id, handler)).or_insert_with(|| {
                    (
                        score,
                        Failure {
                            handler_name: handler.to_owned(),
                            envelope: envelope.clone(),
                            last_error: String::new(),
                            first_failed_at: failed_at.clone(),
                            last_failed_at: String::new(),
                            failure_count: 0,
                        },
                    )
                });
                note.0 = score;
                note.1.last_error = error;
                note.1.last_failed_at = failed_at;
                note.1.failure_count += 1;

                Ok(())
            }
            Self::Redis { connection, index } => {
                let member = member(&envelope.id, handler);
                let () = redis::connection(connection)?
                    .eval::<i64>(RECORD)
                    .key(format!("{index}:{member}"))
                    .key(index.as_str())
                    .arg(handler)
                    .arg(serde_json::to_string(envelope)?)
                    .arg(error)
                    .arg(failed_at)
                    .arg(score)
                    .arg(member)
                    .await
                    .map(drop)?;

                Ok(())
            }
        }
    }

    // most recent first, like `queue:failed`
    pub(crate) async fn all(&self) -> laravel::Result<Vec<Failure>> {
        self.matching(|_| true).await
    }

    // only the notes of this event are read: the index names each note `{event_id}:{handler}`
    pub(crate) async fn of_event(&self, event_id: &str) -> laravel::Result<Vec<Failure>> {
        let prefix = format!("{event_id}:");

        self.matching(|member| member.starts_with(&prefix)).await
    }

    async fn matching(&self, wanted: impl Fn(&str) -> bool) -> laravel::Result<Vec<Failure>> {
        match self {
            Self::Memory { notes, .. } => {
                let mut notes: Vec<_> = lock(notes)
                    .iter()
                    .filter(|(member, _)| wanted(member))
                    .map(|(_, note)| note.clone())
                    .collect();
                notes.sort_by_key(|(score, _)| std::cmp::Reverse(*score));

                Ok(notes.into_iter().map(|(_, failure)| failure).collect())
            }
            Self::Redis { connection, index } => {
                let redis = redis::connection(connection)?;
                let members: Vec<String> = redis.command("ZREVRANGE").arg(index.as_str()).arg(0).arg(-1).await?;
                let mut failures = Vec::new();
                for member in members.iter().filter(|member| wanted(member)) {
                    let fields: HashMap<String, String> =
                        redis.command("HGETALL").arg(format!("{index}:{member}")).await?;
                    if let Some(failure) = failure(fields)? {
                        failures.push(failure);
                    }
                }

                Ok(failures)
            }
        }
    }

    pub(crate) async fn count(&self) -> laravel::Result<u64> {
        match self {
            Self::Memory { notes, .. } => Ok(lock(notes).len() as u64),
            Self::Redis { connection, index } => Ok(redis::connection(connection)?
                .command("ZCARD")
                .arg(index.as_str())
                .await?),
        }
    }

    pub(crate) async fn forget(&self, failure: &Failure) -> laravel::Result<bool> {
        let member = failure.member();

        match self {
            Self::Memory { notes, .. } => Ok(lock(notes).remove(&member).is_some()),
            Self::Redis { connection, index } => {
                let redis = redis::connection(connection)?;
                let () = redis
                    .command("DEL")
                    .arg(format!("{index}:{member}"))
                    .await
                    .map(|_: i64| ())?;
                let removed: i64 = redis.command("ZREM").arg(index.as_str()).arg(member).await?;

                Ok(removed > 0)
            }
        }
    }

    // `before` in milliseconds since the epoch; without it, every note goes
    pub(crate) async fn flush(&self, before: Option<i64>) -> laravel::Result<u64> {
        let before = before.unwrap_or(i64::MAX);

        match self {
            Self::Memory { notes, .. } => {
                let mut notes = lock(notes);
                let count = notes.len();
                notes.retain(|_, (score, _)| *score >= before);

                Ok((count - notes.len()) as u64)
            }
            Self::Redis { connection, index } => {
                let redis = redis::connection(connection)?;
                let members: Vec<String> = redis
                    .command("ZRANGEBYSCORE")
                    .arg(index.as_str())
                    .arg("-inf")
                    .arg(format!("({before}"))
                    .await?;
                for member in &members {
                    let () = redis
                        .command("DEL")
                        .arg(format!("{index}:{member}"))
                        .await
                        .map(|_: i64| ())?;
                    let () = redis
                        .command("ZREM")
                        .arg(index.as_str())
                        .arg(member)
                        .await
                        .map(|_: i64| ())?;
                }

                Ok(members.len() as u64)
            }
        }
    }

    // one `stream:retry` at a time per service, so a note never runs twice at once
    pub(crate) async fn lock(&self) -> laravel::Result<Option<RetryLock<'_>>> {
        match self {
            Self::Memory { locked, .. } => {
                let mut locked = lock(locked);
                if *locked {
                    return Ok(None);
                }
                *locked = true;

                Ok(Some(RetryLock {
                    failures: self,
                    token: String::new(),
                    renewing: None,
                }))
            }
            Self::Redis { connection, index } => {
                let redis = redis::connection(connection)?;
                let key = format!("{index}:lock");
                let token = Uuid::new_v4().to_string();
                let acquired: Option<String> = redis
                    .command("SET")
                    .arg(&key)
                    .arg(token.as_str())
                    .arg("NX")
                    .arg("PX")
                    .arg(millis(RETRY_LEASE))
                    .await?;
                if acquired.is_none() {
                    return Ok(None);
                }

                // the lease lasts as long as the command runs, however long its handlers take
                let renewing = {
                    let token = token.clone();
                    laravel::task::spawn(async move {
                        loop {
                            tokio::time::sleep(RETRY_LEASE / 3).await;
                            let renewed = redis
                                .eval::<i64>(RENEW)
                                .key(&key)
                                .arg(token.as_str())
                                .arg(millis(RETRY_LEASE))
                                .await;
                            if let Err(error) = renewed {
                                laravel::report(error);
                            }
                        }
                    })
                };

                Ok(Some(RetryLock {
                    failures: self,
                    token,
                    renewing: Some(renewing),
                }))
            }
        }
    }
}

pub(crate) struct RetryLock<'a> {
    failures: &'a Failures,
    token: String,
    renewing: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for RetryLock<'_> {
    fn drop(&mut self) {
        if let Some(renewing) = self.renewing.take() {
            renewing.abort();
        }
    }
}

impl RetryLock<'_> {
    pub(crate) async fn release(mut self) -> laravel::Result<()> {
        if let Some(renewing) = self.renewing.take() {
            renewing.abort();
        }
        match self.failures {
            Failures::Memory { locked, .. } => {
                *lock(locked) = false;

                Ok(())
            }
            Failures::Redis { connection, index } => redis::connection(connection)?
                .eval::<i64>(RELEASE)
                .key(format!("{index}:lock"))
                .arg(self.token.as_str())
                .await
                .map(drop),
        }
    }
}

fn failure(mut fields: HashMap<String, String>) -> laravel::Result<Option<Failure>> {
    let Some(envelope) = fields.remove("envelope") else {
        return Ok(None);
    };
    let mut take = |field: &str| fields.remove(field).unwrap_or_default();

    Ok(Some(Failure {
        handler_name: take("handler_name"),
        last_error: take("last_error"),
        first_failed_at: take("first_failed_at"),
        last_failed_at: take("last_failed_at"),
        failure_count: take("failure_count").parse().unwrap_or(0),
        envelope: serde_json::from_str(&envelope)?,
    }))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
