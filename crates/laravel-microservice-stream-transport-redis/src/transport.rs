use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use laravel::redis::client::aio::MultiplexedConnection;
use laravel::redis::client::cmd;
use laravel::redis::client::streams::{
    StreamAutoClaimReply, StreamId, StreamInfoConsumersReply, StreamInfoGroupsReply, StreamPendingCountReply,
    StreamPendingId, StreamRangeReply, StreamReadReply,
};
use laravel::redis::{self, Connection};
use laravel_microservice::__private::redis_milliseconds as millis;
use laravel_microservice::stream::{Consumer, Envelope, Position, Published, StreamStatus, StreamTransport};
use laravel_microservice::wait::error_wait;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::config::RedisStream;

const BATCH: usize = 500;
// the wait for new entries never outlasts EVENT_STREAM_CONSUMER_WAIT_TIME by more than this, as Laravel Rust
// bounds its BLPOP
const BLOCK_SLACK: Duration = Duration::from_secs(5);
// a reader idle that long with nothing pending is gone, as Watermill's ConsumerTimeout
const GONE_READER: Duration = Duration::from_secs(600);

const RENEW_LEAD: &str = "
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0";

const RELEASE_LEAD: &str = "
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0";

// one stream's events in one exchange: stops at the first refusal, so no event overtakes a refused one
const PUBLISH: &str = "
local positions = {}
for _, envelope in ipairs(ARGV) do
    local position = redis.pcall('XADD', KEYS[1], '*', 'envelope', envelope)
    if type(position) == 'table' and position.err then
        return {positions, position.err}
    end
    table.insert(positions, position)
end
return {positions, ''}";

// only what this reader still holds: an entry another reader took meanwhile is never taken back
const RENEW_PENDING: &str = "
local claim = {'XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0}
for _, entry in ipairs(redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', ARGV[3], ARGV[2])) do
    table.insert(claim, entry[1])
end
if #claim == 5 then
    return 0
end
table.insert(claim, 'JUSTID')
redis.call(unpack(claim))
return #claim - 6";

// one Redis stream written by every service, one consumer group per service that reads it
pub struct RedisStreamTransport {
    config: RedisStream,
}

// a handler that fails is tried again after EVENT_STREAM_CONSUMER_BACKOFF_TIMES; Redis failing, after a growing wait
enum Failed {
    Handler(laravel::Error),
    Redis(laravel::Error),
}

#[derive(Default)]
struct State {
    group_ready: bool,
    blocking: Option<MultiplexedConnection>,
    // single reader: the service's lead, renewed in the background while held
    lead: Option<Lead>,
    // several readers: what this reader holds, renewed in the background
    renewal: Option<Renewal>,
    swept: Option<Instant>,
}

struct Lead {
    held: Arc<AtomicBool>,
    _renewal: Renewal,
}

struct Renewal(JoinHandle<()>);

impl Drop for Renewal {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl RedisStreamTransport {
    pub fn new(config: RedisStream) -> Self {
        Self { config }
    }

    fn redis(&self) -> laravel::Result<Connection> {
        redis::connection(&self.config.connection)
    }

    fn lead_key(&self, group: &str) -> String {
        format!("{}:reader:{group}", self.config.key)
    }

    async fn create_group(&self, redis: &Connection, group: &str) -> laravel::Result<()> {
        // from 0: a service added later still reads what was announced before it
        let created = redis
            .command::<String>("XGROUP")
            .arg("CREATE")
            .arg(&self.config.key)
            .arg(group)
            .arg("0")
            .arg("MKSTREAM")
            .await;

        match created {
            Err(error) if !error.to_string().contains("BUSYGROUP") => Err(error),
            _ => Ok(()),
        }
    }

    // `None` while another process of the service reads
    async fn next_entries(
        &self,
        redis: &Connection,
        consumer: &Consumer,
        reader: &str,
        state: &mut State,
    ) -> laravel::Result<Option<Vec<StreamId>>> {
        let group = consumer.name();
        if !state.group_ready {
            self.create_group(redis, group).await?;
            state.group_ready = true;
        }

        if consumer.single() {
            if !state.lead.as_ref().is_some_and(|lead| lead.held.load(Ordering::SeqCst)) {
                state.lead = None;
                let Some(lead) = self.lead(redis, consumer, reader).await? else {
                    return Ok(None);
                };
                state.lead = Some(lead);
                self.take_over(redis, group, reader).await?;
            }
        } else {
            if state.renewal.is_none() {
                state.renewal = Some(self.renew_pending(redis.clone(), consumer, reader));
            }
            if state.swept.is_none_or(|swept| swept.elapsed() >= GONE_READER / 10) {
                self.sweep(redis, group, reader).await?;
                state.swept = Some(Instant::now());
            }
            let claimed = self.claim(redis, consumer, reader).await?;
            if !claimed.is_empty() {
                return Ok(Some(claimed));
            }
        }

        // this reader's unconfirmed entries come back before anything new: `block` retries them first
        let pending = self.read_pending(redis, consumer, reader).await?;
        if !pending.is_empty() {
            return Ok(Some(pending));
        }

        Ok(Some(self.read_new(&mut state.blocking, consumer, reader).await?))
    }

    async fn lead(&self, redis: &Connection, consumer: &Consumer, reader: &str) -> laravel::Result<Option<Lead>> {
        let key = self.lead_key(consumer.name());
        let takeover_time = consumer.takeover_time();
        let taken: Option<String> = redis
            .command("SET")
            .arg(&key)
            .arg(reader)
            .arg("NX")
            .arg("PX")
            .arg(millis(takeover_time))
            .await?;
        if taken.is_none() {
            return Ok(None);
        }

        let held = Arc::new(AtomicBool::new(true));
        let renewal = {
            let (redis, held, reader) = (redis.clone(), Arc::clone(&held), reader.to_owned());
            Renewal(laravel::task::spawn(async move {
                loop {
                    tokio::time::sleep(third(takeover_time)).await;
                    let renewed = redis
                        .eval::<i64>(RENEW_LEAD)
                        .key(&key)
                        .arg(reader.as_str())
                        .arg(millis(takeover_time))
                        .await;
                    match renewed {
                        Ok(1) => {}
                        // the key expired and another process leads now: this one stops before its next read
                        Ok(_) => {
                            held.store(false, Ordering::SeqCst);
                            return;
                        }
                        Err(error) => laravel::report(error),
                    }
                }
            }))
        };

        Ok(Some(Lead {
            held,
            _renewal: renewal,
        }))
    }

    // the only reader by construction: what any process of the service left unconfirmed becomes this
    // reader's, and its pending entries come back oldest first
    async fn take_over(&self, redis: &Connection, group: &str, reader: &str) -> laravel::Result<()> {
        let mut start = "-".to_owned();
        loop {
            let pending = self.pending(redis, group, &start, "+", None).await?;
            let ids: Vec<&str> = pending
                .iter()
                .filter(|entry| entry.consumer != reader)
                .map(|entry| entry.id.as_str())
                .collect();
            if !ids.is_empty() {
                let _: Vec<String> = redis
                    .command("XCLAIM")
                    .arg(&self.config.key)
                    .arg(group)
                    .arg(reader)
                    .arg(0)
                    .arg(&ids)
                    .arg("JUSTID")
                    .await?;
            }
            match pending.last() {
                Some(last) if pending.len() == BATCH => start = format!("({}", last.id),
                _ => return Ok(()),
            }
        }
    }

    // several readers: what this one holds stays its own while it lives, however long a handler or a
    // wait between tries takes
    fn renew_pending(&self, redis: Connection, consumer: &Consumer, reader: &str) -> Renewal {
        let every = third(consumer.takeover_time());
        let (key, group, reader) = (self.config.key.clone(), consumer.name().to_owned(), reader.to_owned());

        Renewal(laravel::task::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let renewed = redis
                    .eval::<i64>(RENEW_PENDING)
                    .key(&key)
                    .arg(group.as_str())
                    .arg(reader.as_str())
                    .arg(BATCH)
                    .await;
                if let Err(error) = renewed {
                    laravel::report(error);
                }
            }
        }))
    }

    // readers that vanished long ago with nothing pending leave the group
    async fn sweep(&self, redis: &Connection, group: &str, reader: &str) -> laravel::Result<()> {
        let readers: StreamInfoConsumersReply = redis
            .command("XINFO")
            .arg("CONSUMERS")
            .arg(&self.config.key)
            .arg(group)
            .await?;
        for gone in readers.consumers.iter().filter(|other| {
            other.name != reader && other.pending == 0 && Duration::from_millis(other.idle as u64) >= GONE_READER
        }) {
            let _: u64 = redis
                .command("XGROUP")
                .arg("DELCONSUMER")
                .arg(&self.config.key)
                .arg(group)
                .arg(&gone.name)
                .await?;
        }

        Ok(())
    }

    // several readers: what a reader left unconfirmed for EVENT_STREAM_CONSUMER_TAKEOVER_TIME is taken over
    async fn claim(&self, redis: &Connection, consumer: &Consumer, reader: &str) -> laravel::Result<Vec<StreamId>> {
        let reply: StreamAutoClaimReply = redis
            .command("XAUTOCLAIM")
            .arg(&self.config.key)
            .arg(consumer.name())
            .arg(reader)
            .arg(millis(consumer.takeover_time()))
            .arg("0-0")
            .arg("COUNT")
            .arg(consumer.batch_count())
            .await?;

        Ok(reply.claimed)
    }

    // answered at once: it stays on the shared connection
    async fn read_pending(
        &self,
        redis: &Connection,
        consumer: &Consumer,
        reader: &str,
    ) -> laravel::Result<Vec<StreamId>> {
        let reply: Option<StreamReadReply> = redis
            .command("XREADGROUP")
            .arg("GROUP")
            .arg(consumer.name())
            .arg(reader)
            .arg("COUNT")
            .arg(consumer.batch_count())
            .arg("STREAMS")
            .arg(&self.config.key)
            .arg("0")
            .await?;

        Ok(ids(reply))
    }

    // Redis holds the answer until an entry arrives, so the wait runs on a connection of its own, taken out
    // during the wait: a wait that fails or is dropped closes it, and the next one opens another
    async fn read_new(
        &self,
        blocking: &mut Option<MultiplexedConnection>,
        consumer: &Consumer,
        reader: &str,
    ) -> laravel::Result<Vec<StreamId>> {
        let mut connection = match blocking.take() {
            Some(connection) => connection,
            None => self.redis()?.dedicated().await?,
        };
        let wait_time = consumer.wait_time();
        let mut read = cmd("XREADGROUP");
        read.arg("GROUP")
            .arg(consumer.name())
            .arg(reader)
            .arg("COUNT")
            .arg(consumer.batch_count())
            .arg("BLOCK")
            .arg(millis(wait_time))
            .arg("STREAMS")
            .arg(&self.config.key)
            .arg(">");
        let reply = tokio::time::timeout(
            wait_time + BLOCK_SLACK,
            read.query_async::<Option<StreamReadReply>>(&mut connection),
        )
        .await
        .map_err(|_| laravel::Error::msg("Redis didn't answer XREADGROUP in time"))??;
        *blocking = Some(connection);

        Ok(ids(reply))
    }

    // the first failure stops the pass: handling the next entry would apply it ahead of the failed one
    async fn handle(&self, redis: &Connection, consumer: &Consumer, entries: Vec<StreamId>) -> Result<(), Failed> {
        for entry in entries {
            // an entry trimmed while pending comes back without its fields: there's nothing left to handle
            if let Some(json) = entry.get::<String>("envelope") {
                let envelope: Envelope = serde_json::from_str(&json).map_err(|error| Failed::Handler(error.into()))?;
                consumer.deliver(&envelope).await.map_err(Failed::Handler)?;
            }
            self.acknowledge(redis, consumer.name(), &[entry.id])
                .await
                .map_err(Failed::Redis)?;
        }

        Ok(())
    }

    async fn acknowledge(&self, redis: &Connection, group: &str, ids: &[String]) -> laravel::Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let _: u64 = redis.command("XACK").arg(&self.config.key).arg(group).arg(ids).await?;

        Ok(())
    }

    // oldest first
    async fn pending(
        &self,
        redis: &Connection,
        group: &str,
        start: &str,
        end: &str,
        reader: Option<&str>,
    ) -> laravel::Result<Vec<StreamPendingId>> {
        let mut command = redis
            .command::<StreamPendingCountReply>("XPENDING")
            .arg(&self.config.key)
            .arg(group)
            .arg(start)
            .arg(end)
            .arg(BATCH);
        if let Some(reader) = reader {
            command = command.arg(reader);
        }

        Ok(command.await?.ids)
    }

    async fn group(&self, redis: &Connection, group: &str) -> laravel::Result<Option<(String, u64, Option<u64>)>> {
        let groups: laravel::Result<StreamInfoGroupsReply> =
            redis.command("XINFO").arg("GROUPS").arg(&self.config.key).await;
        // no stream yet: nobody wrote and nobody read
        let Ok(groups) = groups else {
            return Ok(None);
        };

        Ok(groups.groups.into_iter().find(|info| info.name == group).map(|info| {
            (
                info.last_delivered_id,
                info.pending as u64,
                info.lag.map(|lag| lag as u64),
            )
        }))
    }

    async fn leave(&self, redis: &Connection, group: &str, reader: &str, state: State) -> laravel::Result<()> {
        let State { lead, renewal, .. } = state;
        drop(renewal);
        if let Some(lead) = lead {
            drop(lead);
            // handed over at once: the next process takes the lead without waiting for the key to expire
            let _: i64 = redis.eval(RELEASE_LEAD).key(self.lead_key(group)).arg(reader).await?;
        }
        if self.pending(redis, group, "-", "+", Some(reader)).await?.is_empty() {
            let _: u64 = redis
                .command("XGROUP")
                .arg("DELCONSUMER")
                .arg(&self.config.key)
                .arg(group)
                .arg(reader)
                .await?;
        }

        Ok(())
    }
}

impl StreamTransport for RedisStreamTransport {
    // one stream's events in one exchange, every envelope to the same key; each gets the entry ID Redis gave it,
    // such as 1733130000000-0
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        let Some(first) = envelopes.first() else {
            return Published::default();
        };
        let sent = async {
            let mut script = self
                .redis()?
                .eval::<(Vec<String>, String)>(PUBLISH)
                .key(self.config.key(&first.stream));
            for envelope in envelopes {
                script = script.arg(serde_json::to_string(envelope)?);
            }

            script.await
        }
        .await;

        match sent {
            Ok((positions, error)) => Published {
                positions: positions.into_iter().map(Some).collect(),
                error: (!error.is_empty()).then(|| laravel::Error::msg(error)),
            },
            Err(error) => Published::failed(error),
        }
    }

    fn keeps_a_single_reader(&self) -> bool {
        true
    }

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        let redis = self.redis()?;
        let group = consumer.name();
        // a name for this process only: what it leaves unconfirmed is taken over by name, never shared
        let reader = format!("{group}:{}", Uuid::new_v4());
        let takeover_time = consumer.takeover_time();
        let mut state = State::default();
        let (mut failures, mut errors) = (0, 0);

        while !consumer.stopping() {
            let entries = match self.next_entries(&redis, consumer, &reader, &mut state).await {
                Ok(Some(entries)) => {
                    errors = 0;
                    entries
                }
                // another process of the service leads: try again within a third of the takeover time
                Ok(None) => {
                    consumer.pause(third(takeover_time)).await;
                    continue;
                }
                Err(error) => {
                    laravel::report(error);
                    errors += 1;
                    consumer.pause(error_wait(errors)).await;
                    continue;
                }
            };

            match self.handle(&redis, consumer, entries).await {
                Ok(()) => failures = 0,
                Err(Failed::Handler(error)) => {
                    laravel::report(error);
                    failures += 1;
                    consumer.pause(consumer.wait_after(failures)).await;
                }
                Err(Failed::Redis(error)) => {
                    laravel::report(error);
                    errors += 1;
                    consumer.pause(error_wait(errors)).await;
                }
            }
        }

        if let Err(error) = self.leave(&redis, group, &reader, state).await {
            laravel::report(error);
        }

        Ok(())
    }

    async fn skip_oldest(&self, consumer: &str) -> laravel::Result<Option<Envelope>> {
        let redis = self.redis()?;
        let Some(oldest) = self.pending(&redis, consumer, "-", "+", None).await?.into_iter().next() else {
            return Ok(None);
        };
        let entries: StreamRangeReply = redis
            .command("XRANGE")
            .arg(&self.config.key)
            .arg(&oldest.id)
            .arg(&oldest.id)
            .await?;
        self.acknowledge(&redis, consumer, std::slice::from_ref(&oldest.id))
            .await?;

        entries
            .ids
            .first()
            .and_then(|entry| entry.get::<String>("envelope"))
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(Into::into)
    }

    // the group's position never goes back, which would hand over again what was handled
    async fn skip_until(&self, consumer: &str, until: Position) -> laravel::Result<u64> {
        let redis = self.redis()?;
        let end = match until {
            Position::Entry(id) if is_entry(&id) => id,
            Position::Entry(other) => {
                return Err(laravel::Error::msg(format!(
                    "`{other}` is neither a date nor an entry of the stream, such as 1733130000000-0"
                )));
            }
            Position::At(at) => {
                let now = laravel::now().timestamp().as_millisecond();
                format!("{}-{}", at.as_millisecond().min(now), u64::MAX)
            }
        };

        let mut skipped = 0;
        loop {
            let ids: Vec<String> = self
                .pending(&redis, consumer, "-", &end, None)
                .await?
                .into_iter()
                .map(|pending| pending.id)
                .collect();
            self.acknowledge(&redis, consumer, &ids).await?;
            skipped += ids.len() as u64;
            if ids.len() < BATCH {
                break;
            }
        }

        let Some((delivered, _, _)) = self.group(&redis, consumer).await? else {
            return Ok(skipped);
        };
        if entry(&delivered) >= entry(&end) {
            return Ok(skipped);
        }
        let mut from = format!("({delivered}");
        loop {
            let entries: StreamRangeReply = redis
                .command("XRANGE")
                .arg(&self.config.key)
                .arg(&from)
                .arg(&end)
                .arg("COUNT")
                .arg(BATCH)
                .await?;
            skipped += entries.ids.len() as u64;
            match entries.ids.last() {
                Some(last) if entries.ids.len() == BATCH => from = format!("({}", last.id),
                _ => break,
            }
        }
        let _: String = redis
            .command("XGROUP")
            .arg("SETID")
            .arg(&self.config.key)
            .arg(consumer)
            .arg(&end)
            .await?;

        Ok(skipped)
    }

    async fn status(&self, consumer: &str) -> laravel::Result<Option<StreamStatus>> {
        let redis = self.redis()?;
        let Some((_, pending, lag)) = self.group(&redis, consumer).await? else {
            return Ok(None);
        };
        let oldest = self.pending(&redis, consumer, "-", "+", None).await?.into_iter().next();

        Ok(Some(StreamStatus {
            lag,
            pending,
            oldest_tries: oldest.map(|oldest| oldest.times_delivered as u64),
        }))
    }
}

fn ids(reply: Option<StreamReadReply>) -> Vec<StreamId> {
    reply
        .and_then(|reply| reply.keys.into_iter().next())
        .map(|key| key.ids)
        .unwrap_or_default()
}

// renewals come at a third of the takeover time, never closer than 100 ms, even with a takeover time of zero
fn third(takeover_time: Duration) -> Duration {
    (takeover_time / 3).max(Duration::from_millis(100))
}

// an entry ID as Redis writes it: milliseconds, a dash, then a sequence number
fn is_entry(id: &str) -> bool {
    id.split_once('-').is_some_and(|(ms, seq)| {
        !ms.is_empty() && !seq.is_empty() && ms.bytes().all(|b| b.is_ascii_digit()) && seq.bytes().all(|b| b.is_ascii_digit())
    })
}

fn entry(id: &str) -> (u64, u64) {
    let (ms, seq) = id.split_once('-').unwrap_or((id, "0"));

    (ms.parse().unwrap_or(0), seq.parse().unwrap_or(0))
}
