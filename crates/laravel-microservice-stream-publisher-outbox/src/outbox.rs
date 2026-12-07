use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use laravel::console::Shutdown;
use laravel::db::{self, col, values};
use laravel::redis;
use laravel::time::Timestamp;
use laravel_microservice::__private::redis_milliseconds;
use laravel_microservice::stream::{Envelope, Published, Publisher, send};
use laravel_microservice::wait::{Backoff, error_wait, pause};
use uuid::Uuid;

use crate::config::{OutboxPublisher, Relays};

// the outbox: each event is written there in the caller's transaction; the process that wrote it sends it once
// the transaction commits, and `stream:publish` sends what a process left behind
pub(crate) const OUTBOX: &str = "event_stream_publications";
// with the `database` relays, one row per stream: which `stream:publish` sends it, and until when
pub(crate) const RELAYS: &str = "event_stream_publication_relays";

// handed back only by the relay that holds it: one whose hold lapsed never frees another's
const RELEASE: &str = "
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0";

#[derive(db::FromRow)]
struct Waiting {
    id: i64,
    envelope: String,
}

// an event the process holds, oldest first in its stream
#[derive(Clone)]
struct Held {
    id: i64,
    json: String,
    envelope: Envelope,
}

// what one send gave: how many of the events went, and the failure that stopped the others
struct Sent {
    count: usize,
    error: Option<laravel::Error>,
}

// the outbox publisher: writes the outbox in the caller's transaction, sends right after the commit, and keeps
// trying from memory while the stream server refuses; the row only says which process holds the event
pub(crate) struct Outbox {
    sender: Arc<Sender>,
    sleep_time: Duration,
    relays: Relays,
}

struct Sender {
    // this process: what it emitted is held by it until sent; drawn at its start
    process_id: String,
    backoff_times: Backoff,
    timeout: Duration,
    push_size: u64,
    // per stream, what this process still has to send, and whether a task sends it
    streams: Mutex<HashMap<String, (VecDeque<Held>, bool)>>,
}

impl Outbox {
    pub(crate) fn new(service: &str, config: &OutboxPublisher) -> Self {
        Self {
            sender: Arc::new(Sender {
                process_id: format!("{service}:{}", Uuid::new_v4()),
                backoff_times: config.backoff_times.clone(),
                timeout: Duration::from(config.timeout),
                push_size: u64::from(config.push_size),
                streams: Mutex::default(),
            }),
            sleep_time: Duration::from(config.sleep_time),
            relays: config.relays(service),
        }
    }

    pub(crate) fn relays(&self) -> &Relays {
        &self.relays
    }

    // `stream:publish`: sends what no living process holds any more; a stop lets the current pass finish, as
    // `queue:work` finishes its running jobs
    pub(crate) async fn run(&self, shutdown: &Shutdown) -> laravel::Result<()> {
        let (mut failures, mut errors) = (0, 0);

        loop {
            let wait = match self.pass().await {
                Ok(pass) => {
                    errors = 0;
                    if let Some(error) = pass.error {
                        laravel::report(error);
                        failures += 1;
                        // EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES: the stream waits before its failed event goes again
                        self.sender.backoff_times.wait_after(failures)
                    } else {
                        failures = 0;
                        if pass.count == 0 {
                            // EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME: nothing was left behind, as `queue:work --sleep`
                            self.sleep_time
                        } else {
                            Duration::ZERO
                        }
                    }
                }
                Err(error) => {
                    laravel::report(error);
                    errors += 1;
                    error_wait(errors)
                }
            };
            pause(shutdown, wait).await;
            if shutdown.is_requested() {
                return Ok(());
            }
        }
    }

    // each stream with events left behind is sent by the one relay that holds it; the others pass
    async fn pass(&self) -> laravel::Result<Sent> {
        let streams: Vec<String> = db::table(OUTBOX)
            .filter(col("published_at").is_null() & lapsed()?)
            .select(["stream_name"])
            .distinct()
            .pluck("stream_name")
            .await?;

        let mut pass = Sent { count: 0, error: None };
        for stream in streams {
            if !self.hold(&stream).await? {
                continue;
            }
            let sent = self.take_over(&stream).await;
            let released = self.release(&stream).await;
            let sent = sent?;
            released?;
            pass.count += sent.count;
            if let Some(error) = sent.error {
                pass.error.get_or_insert(error);
            }
        }

        Ok(pass)
    }

    // the stream's oldest events no living process holds, taken by this relay, then sent in id order
    async fn take_over(&self, stream: &str) -> laravel::Result<Sent> {
        let sender = &self.sender;
        let ids: Vec<i64> = db::table(OUTBOX)
            .filter(col("published_at").is_null() & col("stream_name").eq(stream) & lapsed()?)
            .order_by("id")
            .limit(sender.push_size)
            .pluck("id")
            .await?;
        if ids.is_empty() {
            return Ok(Sent { count: 0, error: None });
        }
        db::table(OUTBOX)
            .filter(col("id").is_in(ids) & lapsed()?)
            .update(values! { held_by: sender.process_id.as_str(), held_until: sender.held_until()? })
            .await?;

        let rows: Vec<Waiting> = db::table(OUTBOX)
            .select(["id", "envelope"])
            .filter(
                col("published_at").is_null()
                    & col("stream_name").eq(stream)
                    & col("held_by").eq(sender.process_id.as_str()),
            )
            .order_by("id")
            .get()
            .await?;
        let mut held = Vec::new();
        for row in rows {
            held.push(Held {
                id: row.id,
                envelope: serde_json::from_str(&row.envelope)?,
                json: row.envelope,
            });
        }

        let sent = sender.send_held(&held).await?;
        // what didn't go is free again for the next pass, after the stream's wait
        let unsent: Vec<i64> = held.iter().skip(sent.count).map(|held| held.id).collect();
        if !unsent.is_empty() {
            db::table(OUTBOX)
                .filter(col("id").is_in(unsent) & col("held_by").eq(sender.process_id.as_str()))
                .update(values! { held_by: None::<String>, held_until: None::<Timestamp> })
                .await?;
        }

        Ok(sent)
    }

    // taken when free or lapsed, in one conditional write; the hold lasts twice
    // EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT, so it never lapses while a batch is sent
    async fn hold(&self, stream: &str) -> laravel::Result<bool> {
        let hold = self.sender.timeout * 2;
        let relay_id = self.sender.process_id.as_str();
        match &self.relays {
            // as Laravel Rust's database queue claims a job
            Relays::Database => {
                db::table(RELAYS)
                    .insert_or_ignore([values! { stream_name: stream }])
                    .await?;
                let now = laravel::now().timestamp();
                let expires_at = now.checked_add(hold)?;
                let taken = db::table(RELAYS)
                    .filter(col("stream_name").eq(stream) & (col("expires_at").is_null() | col("expires_at").le(now)))
                    .update(values! { relay_id: relay_id, expires_at: expires_at })
                    .await?;

                Ok(taken == 1)
            }
            Relays::Redis {
                connection,
                prefix,
                service,
            } => {
                let taken: Option<String> = redis::connection(connection)?
                    .command("SET")
                    .arg(Relays::key(prefix, service, stream))
                    .arg(relay_id)
                    .arg("NX")
                    .arg("PX")
                    .arg(redis_milliseconds(hold))
                    .await?;

                Ok(taken.is_some())
            }
        }
    }

    async fn release(&self, stream: &str) -> laravel::Result<()> {
        let relay_id = self.sender.process_id.as_str();
        match &self.relays {
            Relays::Database => {
                db::table(RELAYS)
                    .filter(col("stream_name").eq(stream) & col("relay_id").eq(relay_id))
                    .update(values! { relay_id: None::<String>, expires_at: None::<Timestamp> })
                    .await?;
            }
            Relays::Redis {
                connection,
                prefix,
                service,
            } => {
                let _: i64 = redis::connection(connection)?
                    .eval(RELEASE)
                    .key(Relays::key(prefix, service, stream))
                    .arg(relay_id)
                    .await?;
            }
        }

        Ok(())
    }
}

// not held, or held by a process that didn't renew its hold in time
fn lapsed() -> laravel::Result<db::Condition> {
    let now = laravel::now().timestamp();

    Ok(col("held_until").is_null() | col("held_until").le(now))
}

impl Sender {
    // twice EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT from now: a send never outlasts its hold
    fn held_until(&self) -> laravel::Result<Timestamp> {
        Ok(laravel::now().timestamp().checked_add(self.timeout * 2)?)
    }

    // after the commit: the event joins its stream's line, and a task sends the line unless one already does
    fn push(self: &Arc<Self>, held: Held) {
        let stream = held.envelope.stream.clone();
        let start = {
            let mut streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
            let (line, sending) = streams.entry(stream.clone()).or_default();
            line.push_back(held);

            !std::mem::replace(sending, true)
        };
        if start {
            let sender = Arc::clone(self);
            laravel::task::spawn(async move { sender.send_line(stream).await });
        }
    }

    // the stream's events in order; a failure keeps the line waiting behind it, retried after
    // EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES while this process lives
    async fn send_line(&self, stream: String) {
        let mut failures = 0;
        loop {
            let batch: Vec<Held> = {
                let mut streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
                let Some((line, sending)) = streams.get_mut(&stream) else {
                    return;
                };
                if line.is_empty() {
                    *sending = false;
                    return;
                }
                line.iter().take(self.push_size as usize).cloned().collect()
            };

            let (done, error) = match self.renew_and_send(&batch).await {
                Ok((done, sent)) => (done, sent.error),
                Err(error) => (0, Some(error)),
            };
            {
                let mut streams = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some((line, _)) = streams.get_mut(&stream) {
                    line.drain(..done.min(line.len()));
                }
            }
            match error {
                Some(error) => {
                    laravel::report(error);
                    failures += 1;
                    tokio::time::sleep(self.backoff_times.wait_after(failures)).await;
                }
                None => failures = 0,
            }
        }
    }

    // the hold renewed first: an event a `stream:publish` took meanwhile is its own, and leaves this line; how
    // many of the batch are done with, sent or left to the relay
    async fn renew_and_send(&self, batch: &[Held]) -> laravel::Result<(usize, Sent)> {
        let ids: Vec<i64> = batch.iter().map(|held| held.id).collect();
        db::table(OUTBOX)
            .filter(col("id").is_in(ids.clone()) & col("held_by").eq(self.process_id.as_str()))
            .update(values! { held_until: self.held_until()? })
            .await?;
        let still: Vec<i64> = db::table(OUTBOX)
            .filter(
                col("id").is_in(ids) & col("held_by").eq(self.process_id.as_str()) & col("published_at").is_null(),
            )
            .order_by("id")
            .pluck("id")
            .await?;
        // the line keeps only its first events this process still holds: later ones would overtake those taken
        let kept = batch.iter().take_while(|held| still.contains(&held.id)).count();
        if kept == 0 {
            let left = batch.iter().take_while(|held| !still.contains(&held.id)).count();
            return Ok((left, Sent { count: 0, error: None }));
        }

        let sent = self.send_held(&batch[..kept]).await?;

        Ok((sent.count, sent))
    }

    // in one exchange with the server; the first failure stops the batch, so no later event of the stream
    // overtakes the failed one
    async fn send_held(&self, held: &[Held]) -> laravel::Result<Sent> {
        let envelopes: Vec<Envelope> = held.iter().map(|held| held.envelope.clone()).collect();

        // EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT: past it, the batch counts as failed
        let published = match tokio::time::timeout(self.timeout, send(&envelopes)).await {
            Ok(published) => published,
            Err(_) => Published::failed(laravel::Error::msg(format!(
                "the stream server didn't answer within {} s",
                self.timeout.as_secs()
            ))),
        };

        let count = published.positions.len();
        if count > 0 {
            let now = laravel::now().timestamp();
            // one write marks the whole batch sent, each row with the place the server gave it
            let rows: Vec<_> = held
                .iter()
                .zip(&published.positions)
                .map(|(held, position)| {
                    values! {
                        id: held.id,
                        event_id: held.envelope.id.as_str(),
                        event_name: held.envelope.name.as_str(),
                        stream_name: held.envelope.stream.as_str(),
                        envelope: held.json.as_str(),
                        emitted_at: held.envelope.emitted_at,
                        published_at: now,
                        stream_position: position.clone(),
                        held_by: None::<String>,
                        held_until: None::<Timestamp>,
                    }
                })
                .collect();
            db::table(OUTBOX)
                .upsert(rows, ["id"], ["published_at", "stream_position", "held_by", "held_until"])
                .await?;
        }

        Ok(Sent {
            count,
            error: published.error,
        })
    }
}

impl Publisher for Outbox {
    // written in the caller's transaction, held by this process; sent once the transaction commits
    async fn emit(&self, envelope: Envelope) -> laravel::Result<()> {
        let sender = &self.sender;
        let json = serde_json::to_string(&envelope)?;
        let id = db::table(OUTBOX)
            .insert_get_id(
                values! {
                    event_id: envelope.id.as_str(),
                    event_name: envelope.name.as_str(),
                    stream_name: envelope.stream.as_str(),
                    envelope: json.as_str(),
                    emitted_at: envelope.emitted_at,
                    held_by: sender.process_id.as_str(),
                    held_until: sender.held_until()?,
                },
                "id",
            )
            .await?;

        let sender = Arc::clone(sender);
        db::after_commit(move || async move {
            sender.push(Held { id, json, envelope });

            Ok(())
        })
        .await
    }

    async fn waiting(&self) -> laravel::Result<Option<u64>> {
        let waiting = db::table(OUTBOX).filter(col("published_at").is_null()).count().await?;

        Ok(Some(waiting))
    }
}
