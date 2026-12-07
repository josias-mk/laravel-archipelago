use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use laravel::redis::client::aio::MultiplexedConnection;
use laravel::redis::client::cmd;
use laravel::redis::client::streams::{
    StreamAutoClaimReply, StreamId, StreamInfoConsumersReply, StreamInfoGroupsReply, StreamPendingCountReply,
    StreamPendingId, StreamRangeReply, StreamReadReply,
};
use laravel::redis::{self, Connection};
use laravel::stream::{BoxStream, StreamExt, try_stream};
use laravel::time::Timestamp;
use laravel_microservice::__private::redis_milliseconds as millis;
use laravel_microservice::stream::{
    Envelope, Failure, Hold, Liveness, Position, Published, Pulled, Range, Reader, StreamStatus, StreamTransport,
};
use tokio::task::JoinHandle;

use crate::config::RedisStream;

// an entry of the service's retries, which the transport tells apart from an entry of the stream
const RETRY: &str = "retry:";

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

// 1 for each entry this reader still holds, renewed; 0 for one another reader took meanwhile, never taken back
const RENEW: &str = "
local held = {}
for index = 3, #ARGV do
    local id = ARGV[index]
    local pending = redis.call('XPENDING', KEYS[1], ARGV[1], id, id, 1)
    if pending[1] and pending[1][2] == ARGV[2] then
        redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, id, 'JUSTID')
        table.insert(held, 1)
    else
        table.insert(held, 0)
    end
end
return held";

// acknowledged only while this reader holds it; a retry, read by this service alone, goes from Redis at once
const ACKNOWLEDGE: &str = "
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if not pending[1] or pending[1][2] ~= ARGV[2] then
    return 0
end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[3])
if ARGV[4] == '1' then
    redis.call('XDEL', KEYS[1], ARGV[3])
end
return 1";

const HOLDS: &str = "
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if pending[1] and pending[1][2] == ARGV[2] then
    return 1
end
return 0";

// a second failure of the same handler on the same event adds one to the kept one
const RECORD_FAILURE: &str = "
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('HINCRBY', KEYS[1], 'failure_count', 1)
    redis.call('HSET', KEYS[1], 'envelope', ARGV[2], 'last_error', ARGV[3], 'last_failed_at', ARGV[6])
else
    redis.call('HSET', KEYS[1], 'handler_name', ARGV[1], 'envelope', ARGV[2], 'last_error', ARGV[3],
        'failure_count', ARGV[4], 'first_failed_at', ARGV[5], 'last_failed_at', ARGV[6])
end
redis.call('ZADD', KEYS[2], ARGV[7], ARGV[8])
return 1";

// moved in one step: two `stream:retry-failures` never send the same failure back twice
const RETRY_FAILURE: &str = "
local fields = redis.call('HGETALL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
if #fields == 0 then
    return 0
end
local add = {'XADD', KEYS[3], '*'}
for _, value in ipairs(fields) do
    table.insert(add, value)
end
redis.call(unpack(add))
redis.call('DEL', KEYS[1])
return 1";

// one Redis stream per stream, written by every service; one consumer group per service that reads it, on the
// stream and on the service's retries
pub struct RedisStreamTransport {
    config: RedisStream,
    // what each process of this application keeps between two pulls, by reader name
    readers: Mutex<HashMap<String, ReaderState>>,
}

#[derive(Default)]
struct ReaderState {
    liveness: Option<Liveness>,
    groups_ready: bool,
    blocking: Option<MultiplexedConnection>,
    // single reader: the service's lead, renewed in the background while held
    lead: Option<Lead>,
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

// the keys a reader reads: its stream, then the retries of its service on that stream
struct Keys {
    stream: String,
    retries: String,
}

impl RedisStreamTransport {
    pub fn new(config: RedisStream) -> Self {
        Self {
            config,
            readers: Mutex::default(),
        }
    }

    fn redis(&self) -> laravel::Result<Connection> {
        redis::connection(&self.config.connection)
    }

    // for `read` with `acknowledged` and for `trim`: the least of every group, what it read or just before the
    // oldest event it still holds; `None` when nothing is
    async fn confirmed_until(&self, stream: &str) -> laravel::Result<Option<String>> {
        let redis = self.redis()?;
        let key = self.config.key(stream);
        let groups: laravel::Result<StreamInfoGroupsReply> = redis.command("XINFO").arg("GROUPS").arg(&key).await;
        let Ok(groups) = groups else {
            return Ok(None);
        };
        let mut confirmed: Option<(u64, u64)> = None;
        for group in groups.groups {
            let oldest = self.pending(&redis, &key, &group.name, "-", "+", 1, None).await?.into_iter().next();
            let until = match oldest {
                Some(oldest) => before(entry(&oldest.id)),
                None => Some(entry(&group.last_delivered_id)),
            };
            let Some(until) = until else {
                return Ok(None);
            };
            confirmed = Some(confirmed.map_or(until, |confirmed| confirmed.min(until)));
        }

        Ok(confirmed
            .filter(|until| *until != (0, 0))
            .map(|(ms, seq)| format!("{ms}-{seq}")))
    }

    // what comes after `range.after`, at most EVENT_STREAM_TRANSPORT_REDIS_READ_SIZE entries
    async fn read_page(&self, stream: &str, range: &Range) -> laravel::Result<Vec<Pulled>> {
        let start = match (&range.after, &range.since) {
            (Some(after), _) => format!("({after}"),
            (None, Some(since)) => bound(since, false)?,
            (None, None) => "-".to_owned(),
        };
        let mut end = range.until.as_ref().map(|until| bound(until, true)).transpose()?;
        if range.acknowledged {
            let Some(confirmed) = self.confirmed_until(stream).await? else {
                return Ok(Vec::new());
            };
            // the older of the two bounds
            end = Some(match end {
                Some(end) if entry(&end) < entry(&confirmed) => end,
                _ => confirmed,
            });
        }
        let end = end.unwrap_or_else(|| "+".to_owned());

        self.redis()?
            .command::<StreamRangeReply>("XRANGE")
            .arg(self.config.key(stream))
            .arg(&start)
            .arg(&end)
            .arg("COUNT")
            .arg(self.config.read_size)
            .await?
            .ids
            .into_iter()
            .map(|entry| {
                Ok(Pulled {
                    stream: stream.to_owned(),
                    envelope: entry
                        .get::<String>("envelope")
                        .map(|json| serde_json::from_str(&json))
                        .transpose()?,
                    position: entry.id,
                    retry: None,
                })
            })
            .collect()
    }

    fn keys(&self, reader: &Reader) -> Keys {
        Keys {
            stream: self.config.key(reader.stream()),
            retries: self.config.service_key(reader.stream(), reader.service(), "retries"),
        }
    }

    // the key and the entry ID of what was pulled
    fn entry(&self, reader: &Reader, pulled: &Pulled) -> (String, String, bool) {
        let keys = self.keys(reader);
        match pulled.position.strip_prefix(RETRY) {
            Some(id) => (keys.retries, id.to_owned(), true),
            None => (keys.stream, pulled.position.clone(), false),
        }
    }

    fn lead_key(&self, reader: &Reader) -> String {
        self.config.service_key(reader.stream(), reader.service(), "reader")
    }

    fn failures_key(&self, service: &str, stream: &str) -> String {
        self.config.service_key(stream, service, "failures")
    }

    fn failure_member(failure: &Failure) -> String {
        format!("{}:{}", failure.envelope.id, failure.handler_name)
    }

    fn handled_key(&self, service: &str, envelope: &Envelope, handler: &str) -> String {
        format!(
            "{}:{}:{handler}",
            self.config.service_key(&envelope.stream, service, "consumptions"),
            envelope.id
        )
    }

    // what readers dropped without leaving kept goes with them, their lead first
    fn take_state(&self, reader: &Reader) -> ReaderState {
        let mut readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        readers.retain(|_, state| state.liveness.as_ref().is_none_or(Liveness::is_alive));

        readers.remove(reader.name()).unwrap_or_else(|| ReaderState {
            liveness: Some(reader.liveness()),
            ..ReaderState::default()
        })
    }

    fn put_state(&self, reader: &Reader, state: ReaderState) {
        self.readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(reader.name().to_owned(), state);
    }

    async fn create_group(&self, redis: &Connection, key: &str, group: &str) -> laravel::Result<()> {
        // from 0: a service added later still reads what was announced before it
        let created = redis
            .command::<String>("XGROUP")
            .arg("CREATE")
            .arg(key)
            .arg(group)
            .arg("0")
            .arg("MKSTREAM")
            .await;

        match created {
            Err(error) if !error.to_string().contains("BUSYGROUP") => Err(error),
            _ => Ok(()),
        }
    }

    async fn pull_with(&self, reader: &Reader, state: &mut ReaderState) -> laravel::Result<Vec<Pulled>> {
        let redis = self.redis()?;
        let keys = self.keys(reader);
        let group = reader.service();
        if !state.groups_ready {
            self.create_group(&redis, &keys.stream, group).await?;
            self.create_group(&redis, &keys.retries, group).await?;
            state.groups_ready = true;
        }

        if reader.single_active() {
            if !state.lead.as_ref().is_some_and(|lead| lead.held.load(Ordering::SeqCst)) {
                state.lead = None;
                let Some(lead) = self.lead(&redis, reader).await? else {
                    // another process of the service reads: try again within a third of the takeover time
                    reader.pause(third(reader.takeover_time())).await;
                    return Ok(Vec::new());
                };
                state.lead = Some(lead);
                self.take_over(&redis, &keys.stream, reader).await?;
                self.take_over(&redis, &keys.retries, reader).await?;
            }
        } else {
            if state.swept.is_none_or(|swept| swept.elapsed() >= third(reader.takeover_time())) {
                self.sweep(&redis, &keys.stream, reader).await?;
                self.sweep(&redis, &keys.retries, reader).await?;
                state.swept = Some(Instant::now());
            }
            let mut claimed = self.claim(&redis, &keys.stream, reader).await?;
            claimed.extend(self.claim(&redis, &keys.retries, reader).await?);
            if !claimed.is_empty() {
                return Ok(claimed);
            }
        }

        // this reader's unconfirmed entries come back before anything new
        let pending = self.read(&redis, &keys, reader, "0").await?;
        if !pending.is_empty() {
            return Ok(pending);
        }

        self.read_new(&mut state.blocking, &keys, reader).await
    }

    async fn lead(&self, redis: &Connection, reader: &Reader) -> laravel::Result<Option<Lead>> {
        let key = self.lead_key(reader);
        let takeover_time = reader.takeover_time();
        let taken: Option<String> = redis
            .command("SET")
            .arg(&key)
            .arg(reader.name())
            .arg("NX")
            .arg("PX")
            .arg(millis(takeover_time))
            .await?;
        if taken.is_none() {
            return Ok(None);
        }

        let held = Arc::new(AtomicBool::new(true));
        let renewal = {
            let (redis, held, name) = (redis.clone(), Arc::clone(&held), reader.name().to_owned());
            let liveness = reader.liveness();
            Renewal(laravel::task::spawn(async move {
                loop {
                    tokio::time::sleep(third(takeover_time)).await;
                    // a process that no longer reads lets the key expire: another takes the lead
                    if !liveness.is_alive() {
                        held.store(false, Ordering::SeqCst);
                        return;
                    }
                    let renewed = redis
                        .eval::<i64>(RENEW_LEAD)
                        .key(&key)
                        .arg(name.as_str())
                        .arg(millis(takeover_time))
                        .await;
                    match renewed {
                        Ok(1) => {}
                        // the key expired and another process leads now: this one stops before its next pull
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
    async fn take_over(&self, redis: &Connection, key: &str, reader: &Reader) -> laravel::Result<()> {
        let size = reader.pull_size() as usize;
        let mut start = "-".to_owned();
        loop {
            let pending = self.pending(redis, key, reader.service(), &start, "+", size, None).await?;
            let ids: Vec<&str> = pending
                .iter()
                .filter(|entry| entry.consumer != reader.name())
                .map(|entry| entry.id.as_str())
                .collect();
            if !ids.is_empty() {
                let _: Vec<String> = redis
                    .command("XCLAIM")
                    .arg(key)
                    .arg(reader.service())
                    .arg(reader.name())
                    .arg(0)
                    .arg(&ids)
                    .arg("JUSTID")
                    .await?;
            }
            match pending.last() {
                Some(last) if pending.len() == size => start = format!("({}", last.id),
                _ => return Ok(()),
            }
        }
    }

    // readers silent for EVENT_STREAM_CONSUMER_TAKEOVER_TIME with nothing pending leave the group
    async fn sweep(&self, redis: &Connection, key: &str, reader: &Reader) -> laravel::Result<()> {
        let readers: StreamInfoConsumersReply = redis
            .command("XINFO")
            .arg("CONSUMERS")
            .arg(key)
            .arg(reader.service())
            .await?;
        for gone in readers.consumers.iter().filter(|other| {
            other.name != reader.name()
                && other.pending == 0
                && Duration::from_millis(other.idle as u64) >= reader.takeover_time()
        }) {
            let _: u64 = redis
                .command("XGROUP")
                .arg("DELCONSUMER")
                .arg(key)
                .arg(reader.service())
                .arg(&gone.name)
                .await?;
        }

        Ok(())
    }

    // several readers: what a reader left unconfirmed for EVENT_STREAM_CONSUMER_TAKEOVER_TIME is taken over
    async fn claim(&self, redis: &Connection, key: &str, reader: &Reader) -> laravel::Result<Vec<Pulled>> {
        let reply: StreamAutoClaimReply = redis
            .command("XAUTOCLAIM")
            .arg(key)
            .arg(reader.service())
            .arg(reader.name())
            .arg(millis(reader.takeover_time()))
            .arg("0-0")
            .arg("COUNT")
            .arg(reader.pull_size())
            .await?;

        reply
            .claimed
            .into_iter()
            .map(|entry| pulled(reader, key != self.keys(reader).stream, entry))
            .collect()
    }

    // answered at once: it stays on the shared connection
    async fn read(&self, redis: &Connection, keys: &Keys, reader: &Reader, from: &str) -> laravel::Result<Vec<Pulled>> {
        let reply: Option<StreamReadReply> = redis
            .command("XREADGROUP")
            .arg("GROUP")
            .arg(reader.service())
            .arg(reader.name())
            .arg("COUNT")
            .arg(reader.pull_size())
            .arg("STREAMS")
            .arg(&keys.stream)
            .arg(&keys.retries)
            .arg(from)
            .arg(from)
            .await?;

        entries(reader, keys, reply)
    }

    // Redis holds the answer until an entry arrives, so the wait runs on a connection of its own, taken out
    // during the wait: a wait that fails or is dropped closes it, and the next one opens another
    async fn read_new(
        &self,
        blocking: &mut Option<MultiplexedConnection>,
        keys: &Keys,
        reader: &Reader,
    ) -> laravel::Result<Vec<Pulled>> {
        let mut connection = match blocking.take() {
            Some(connection) => connection,
            None => self.redis()?.dedicated().await?,
        };
        let wait_time = reader.wait_time();
        let mut read = cmd("XREADGROUP");
        read.arg("GROUP")
            .arg(reader.service())
            .arg(reader.name())
            .arg("COUNT")
            .arg(reader.pull_size())
            .arg("BLOCK")
            .arg(millis(wait_time))
            .arg("STREAMS")
            .arg(&keys.stream)
            .arg(&keys.retries)
            .arg(">")
            .arg(">");
        let reply = tokio::time::timeout(
            // Redis answers within the wait; a second wait more, and the connection is taken for lost
            wait_time * 2,
            read.query_async::<Option<StreamReadReply>>(&mut connection),
        )
        .await
        .map_err(|_| laravel::Error::msg("Redis didn't answer XREADGROUP in time"))??;
        *blocking = Some(connection);

        entries(reader, keys, reply)
    }

    async fn acknowledge_ids(&self, redis: &Connection, key: &str, group: &str, ids: &[String]) -> laravel::Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let _: u64 = redis.command("XACK").arg(key).arg(group).arg(ids).await?;

        Ok(())
    }

    // oldest first, at most `count`
    #[allow(clippy::too_many_arguments)]
    async fn pending(
        &self,
        redis: &Connection,
        key: &str,
        group: &str,
        start: &str,
        end: &str,
        count: usize,
        reader: Option<&str>,
    ) -> laravel::Result<Vec<StreamPendingId>> {
        let mut command = redis
            .command::<StreamPendingCountReply>("XPENDING")
            .arg(key)
            .arg(group)
            .arg(start)
            .arg(end)
            .arg(count);
        if let Some(reader) = reader {
            command = command.arg(reader);
        }

        Ok(command.await?.ids)
    }

    async fn group(
        &self,
        redis: &Connection,
        key: &str,
        group: &str,
    ) -> laravel::Result<Option<(String, u64, Option<u64>)>> {
        let groups: laravel::Result<StreamInfoGroupsReply> = redis.command("XINFO").arg("GROUPS").arg(key).await;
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

    async fn pull(&self, reader: &Reader) -> laravel::Result<Vec<Pulled>> {
        let mut state = self.take_state(reader);
        let pulled = self.pull_with(reader, &mut state).await;
        self.put_state(reader, state);

        pulled
    }

    async fn renew(&self, reader: &Reader, pulled: &[Pulled]) -> laravel::Result<Vec<Hold>> {
        let redis = self.redis()?;
        let mut by_key: HashMap<String, Vec<(usize, String)>> = HashMap::new();
        for (index, event) in pulled.iter().enumerate() {
            let (key, id, _) = self.entry(reader, event);
            by_key.entry(key).or_default().push((index, id));
        }

        let mut holds = vec![Hold::Lost; pulled.len()];
        for (key, entries) in by_key {
            let mut script = redis
                .eval::<Vec<i64>>(RENEW)
                .key(&key)
                .arg(reader.service())
                .arg(reader.name());
            for (_, id) in &entries {
                script = script.arg(id.as_str());
            }
            for ((index, _), held) in entries.iter().zip(script.await?) {
                holds[*index] = if held == 1 { Hold::Held } else { Hold::Lost };
            }
        }

        Ok(holds)
    }

    async fn acknowledge(&self, reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold> {
        let (key, id, retry) = self.entry(reader, pulled);
        let held: i64 = self
            .redis()?
            .eval(ACKNOWLEDGE)
            .key(&key)
            .arg(reader.service())
            .arg(reader.name())
            .arg(id.as_str())
            .arg(if retry { "1" } else { "0" })
            .await?;

        Ok(if held == 1 { Hold::Held } else { Hold::Lost })
    }

    // the entry stays this reader's, and its next pull reads its unconfirmed entries first
    async fn release(&self, reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold> {
        let (key, id, _) = self.entry(reader, pulled);
        let held: i64 = self
            .redis()?
            .eval(HOLDS)
            .key(&key)
            .arg(reader.service())
            .arg(reader.name())
            .arg(id.as_str())
            .await?;

        Ok(if held == 1 { Hold::Held } else { Hold::Lost })
    }

    async fn leave(&self, reader: &Reader) -> laravel::Result<()> {
        let ReaderState { lead, .. } = self.take_state(reader);
        let redis = self.redis()?;
        if let Some(lead) = lead {
            drop(lead);
            // handed over at once: the next process takes the lead without waiting for the key to expire
            let _: i64 = redis
                .eval(RELEASE_LEAD)
                .key(self.lead_key(reader))
                .arg(reader.name())
                .await?;
        }
        let keys = self.keys(reader);
        for key in [&keys.stream, &keys.retries] {
            if self
                .pending(&redis, key, reader.service(), "-", "+", 1, Some(reader.name()))
                .await?
                .is_empty()
            {
                let _: u64 = redis
                    .command("XGROUP")
                    .arg("DELCONSUMER")
                    .arg(key)
                    .arg(reader.service())
                    .arg(reader.name())
                    .await?;
            }
        }

        Ok(())
    }

    fn keeps_a_single_reader(&self) -> bool {
        true
    }

    async fn skip_oldest(&self, service: &str, stream: &str) -> laravel::Result<Option<Envelope>> {
        let redis = self.redis()?;
        let key = self.config.key(stream);
        let Some(oldest) = self
            .pending(&redis, &key, service, "-", "+", 1, None)
            .await?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let entries: StreamRangeReply = redis.command("XRANGE").arg(&key).arg(&oldest.id).arg(&oldest.id).await?;
        self.acknowledge_ids(&redis, &key, service, std::slice::from_ref(&oldest.id))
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
    async fn skip_until(&self, service: &str, stream: &str, until: Position) -> laravel::Result<u64> {
        let redis = self.redis()?;
        let key = self.config.key(stream);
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

        let size = self.config.read_size as usize;
        let mut skipped = 0;
        loop {
            let ids: Vec<String> = self
                .pending(&redis, &key, service, "-", &end, size, None)
                .await?
                .into_iter()
                .map(|pending| pending.id)
                .collect();
            self.acknowledge_ids(&redis, &key, service, &ids).await?;
            skipped += ids.len() as u64;
            if ids.len() < size {
                break;
            }
        }

        let Some((delivered, _, _)) = self.group(&redis, &key, service).await? else {
            return Ok(skipped);
        };
        if entry(&delivered) >= entry(&end) {
            return Ok(skipped);
        }
        let mut from = format!("({delivered}");
        loop {
            let entries: StreamRangeReply = redis
                .command("XRANGE")
                .arg(&key)
                .arg(&from)
                .arg(&end)
                .arg("COUNT")
                .arg(size)
                .await?;
            skipped += entries.ids.len() as u64;
            match entries.ids.last() {
                Some(last) if entries.ids.len() == size => from = format!("({}", last.id),
                _ => break,
            }
        }
        let _: String = redis.command("XGROUP").arg("SETID").arg(&key).arg(service).arg(&end).await?;

        Ok(skipped)
    }

    async fn status(&self, service: &str, stream: &str) -> laravel::Result<Option<StreamStatus>> {
        let redis = self.redis()?;
        let key = self.config.key(stream);
        let Some((_, pending, lag)) = self.group(&redis, &key, service).await? else {
            return Ok(None);
        };
        let oldest = self
            .pending(&redis, &key, service, "-", "+", 1, None)
            .await?
            .into_iter()
            .next();

        Ok(Some(StreamStatus {
            lag,
            pending,
            oldest_tries: oldest.map(|oldest| oldest.times_delivered as u64),
        }))
    }

    // one XRANGE of EVENT_STREAM_TRANSPORT_REDIS_READ_SIZE entries at a time, the next one once these are used
    fn read(&self, stream: &str, range: Range) -> BoxStream<'static, laravel::Result<Pulled>> {
        let transport = Self {
            config: self.config.clone(),
            readers: Mutex::default(),
        };
        let stream = stream.to_owned();

        try_stream! {
            let mut range = range;
            loop {
                let page = transport.read_page(&stream, &range).await?;
                let full = page.len() == transport.config.read_size as usize;
                let Some(last) = page.last() else {
                    break;
                };
                range.after = Some(last.position.clone());
                for pulled in page {
                    yield pulled;
                }
                if !full {
                    break;
                }
            }
        }
        .boxed()
    }

    async fn trim(&self, stream: &str, until: &Position) -> laravel::Result<u64> {
        let Some(confirmed) = self.confirmed_until(stream).await? else {
            return Ok(0);
        };
        let last = entry(&confirmed).min(entry(&bound(until, true)?));
        // MINID keeps the entries from this one on: the one right after `last`
        let (ms, seq) = match last {
            (ms, u64::MAX) => (ms + 1, 0),
            (ms, seq) => (ms, seq + 1),
        };
        let trimmed: u64 = self
            .redis()?
            .command("XTRIM")
            .arg(self.config.key(stream))
            .arg("MINID")
            .arg(format!("{ms}-{seq}"))
            .await?;

        Ok(trimmed)
    }

    async fn record_failure(&self, service: &str, failure: &Failure) -> laravel::Result<()> {
        let index = self.failures_key(service, &failure.envelope.stream);
        let member = Self::failure_member(failure);
        let _: i64 = self
            .redis()?
            .eval(RECORD_FAILURE)
            .key(format!("{index}:{member}"))
            .key(&index)
            .arg(failure.handler_name.as_str())
            .arg(serde_json::to_string(&failure.envelope)?)
            .arg(failure.last_error.as_str())
            .arg(failure.failure_count)
            .arg(failure.first_failed_at.to_string())
            .arg(failure.last_failed_at.to_string())
            .arg(failure.last_failed_at.as_millisecond())
            .arg(member.as_str())
            .await?;

        Ok(())
    }

    async fn failures(&self, service: &str, stream: &str) -> laravel::Result<Vec<Failure>> {
        let redis = self.redis()?;
        let index = self.failures_key(service, stream);
        let members: Vec<String> = redis.command("ZREVRANGE").arg(&index).arg(0).arg(-1).await?;
        let mut failures = Vec::new();
        for member in members {
            let fields: HashMap<String, String> = redis.command("HGETALL").arg(format!("{index}:{member}")).await?;
            if let Some(failure) = failure(fields)? {
                failures.push(failure);
            }
        }

        Ok(failures)
    }

    async fn forget_failure(&self, service: &str, failure: &Failure) -> laravel::Result<bool> {
        let redis = self.redis()?;
        let index = self.failures_key(service, &failure.envelope.stream);
        let member = Self::failure_member(failure);
        let _: u64 = redis.command("DEL").arg(format!("{index}:{member}")).await?;
        let removed: u64 = redis.command("ZREM").arg(&index).arg(&member).await?;

        Ok(removed > 0)
    }

    async fn retry_failure(&self, service: &str, failure: &Failure) -> laravel::Result<bool> {
        let index = self.failures_key(service, &failure.envelope.stream);
        let member = Self::failure_member(failure);
        let moved: i64 = self
            .redis()?
            .eval(RETRY_FAILURE)
            .key(format!("{index}:{member}"))
            .key(&index)
            .key(self.config.service_key(&failure.envelope.stream, service, "retries"))
            .arg(member.as_str())
            .await?;

        Ok(moved == 1)
    }

    async fn was_handled(&self, service: &str, envelope: &Envelope, handler: &str) -> laravel::Result<bool> {
        let exists: u64 = self
            .redis()?
            .command("EXISTS")
            .arg(self.handled_key(service, envelope, handler))
            .await?;

        Ok(exists == 1)
    }

    async fn record_handled(
        &self,
        service: &str,
        envelope: &Envelope,
        handler: &str,
        ttl: Duration,
    ) -> laravel::Result<()> {
        let _: String = self
            .redis()?
            .command("SET")
            .arg(self.handled_key(service, envelope, handler))
            .arg(1)
            .arg("PX")
            .arg(millis(ttl))
            .await?;

        Ok(())
    }
}

fn entries(reader: &Reader, keys: &Keys, reply: Option<StreamReadReply>) -> laravel::Result<Vec<Pulled>> {
    let mut pulled = Vec::new();
    for key in reply.map(|reply| reply.keys).unwrap_or_default() {
        let retry = key.key == keys.retries;
        for entry in key.ids {
            pulled.push(self::pulled(reader, retry, entry)?);
        }
    }
    // the stream's events first, in order, then the retries
    pulled.sort_by_key(|event| event.retry.is_some());

    Ok(pulled)
}

// an entry trimmed while pending comes back without its fields: there's nothing left to handle
fn pulled(reader: &Reader, retry: bool, entry: StreamId) -> laravel::Result<Pulled> {
    if retry {
        let fields: HashMap<String, String> = entry
            .map
            .keys()
            .filter_map(|field| entry.get::<String>(field).map(|value| (field.clone(), value)))
            .collect();
        let failure = failure(fields)?;

        return Ok(Pulled {
            stream: reader.stream().to_owned(),
            position: format!("{RETRY}{}", entry.id),
            envelope: failure.as_ref().map(|failure| failure.envelope.clone()),
            retry: failure,
        });
    }

    Ok(Pulled {
        stream: reader.stream().to_owned(),
        envelope: entry
            .get::<String>("envelope")
            .map(|json| serde_json::from_str(&json))
            .transpose()?,
        position: entry.id,
        retry: None,
    })
}

fn failure(mut fields: HashMap<String, String>) -> laravel::Result<Option<Failure>> {
    let Some(envelope) = fields.remove("envelope") else {
        return Ok(None);
    };
    let mut take = |field: &str| fields.remove(field).unwrap_or_default();
    let date = |value: String| value.parse::<Timestamp>().unwrap_or_default();

    Ok(Some(Failure {
        handler_name: take("handler_name"),
        last_error: take("last_error"),
        failure_count: take("failure_count").parse().unwrap_or(0),
        first_failed_at: date(take("first_failed_at")),
        last_failed_at: date(take("last_failed_at")),
        envelope: serde_json::from_str(&envelope)?,
    }))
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

// a date becomes the first or last entry of its millisecond
fn bound(position: &Position, last: bool) -> laravel::Result<String> {
    match position {
        Position::Entry(id) if is_entry(id) => Ok(id.clone()),
        Position::Entry(other) => Err(laravel::Error::msg(format!(
            "`{other}` is neither a date nor an entry of the stream, such as 1733130000000-0"
        ))),
        Position::At(at) if last => Ok(format!("{}-{}", at.as_millisecond(), u64::MAX)),
        Position::At(at) => Ok(format!("{}-0", at.as_millisecond())),
    }
}

// the entry just before another; `None` before the first one there can be
fn before((ms, seq): (u64, u64)) -> Option<(u64, u64)> {
    match (ms, seq) {
        (0, 0) => None,
        (ms, 0) => Some((ms - 1, u64::MAX)),
        (ms, seq) => Some((ms, seq - 1)),
    }
}

fn entry(id: &str) -> (u64, u64) {
    let (ms, seq) = id.split_once('-').unwrap_or((id, "0"));

    (ms.parse().unwrap_or(0), seq.parse().unwrap_or(0))
}
