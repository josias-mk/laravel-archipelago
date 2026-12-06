use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use laravel::db::{self, col, values};
use laravel::redis;
use laravel::time::Timestamp;
use laravel_microservice::stream::{Envelope, Published, Publisher, send, wait_after};
use uuid::Uuid;

use crate::config::{PollingPublisher, Relays};

// the outbox: each event is written there in the caller's transaction, then sent by `stream:publish`
pub(crate) const OUTBOX: &str = "event_stream_publications";
// with the `database` relays, one row per stream: which relay sends it, and until when
pub(crate) const RELAYS: &str = "event_stream_publication_relays";
const BATCH: u64 = 100;

// handed back only by the relay that holds it: one whose hold lapsed never frees another's
const RELEASE: &str = "
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0";

// the database unreachable: 1 s, doubled at each error, up to a minute, as `queue:work` waits
const LONGEST_ERROR_WAIT: Duration = Duration::from_secs(60);

#[derive(db::FromRow)]
struct Waiting {
    id: i64,
    event_id: String,
    event_name: String,
    stream_name: String,
    envelope: String,
    emitted_at: Timestamp,
    failure_count: i64,
    last_error: Option<String>,
}

struct Pass {
    sent: usize,
    error: Option<laravel::Error>,
}

// the polling publisher: writes the outbox, and polls it in id order to send, stream by stream
pub(crate) struct Polling {
    // this stream:publish, the relay of the outbox pattern, drawn at its start
    relay_id: String,
    sleep_time: Duration,
    backoff_times: Vec<Duration>,
    timeout: Duration,
    relays: Relays,
}

impl Polling {
    pub(crate) fn new(service: &str, config: &PollingPublisher) -> laravel::Result<Self> {
        Ok(Self {
            relay_id: format!("{service}:{}", Uuid::new_v4()),
            sleep_time: Duration::from(config.sleep_time),
            backoff_times: config.backoff_times()?,
            timeout: Duration::from(config.timeout),
            relays: config.relays(service)?,
        })
    }

    pub(crate) fn relays(&self) -> &Relays {
        &self.relays
    }

    // a stop lets the current pass finish, as `queue:work` finishes its running jobs
    pub(crate) async fn run(&self, stopping: &AtomicBool) -> laravel::Result<()> {
        let (mut failures, mut errors) = (0, 0);

        loop {
            let wait = match self.pass().await {
                Ok(pass) => {
                    errors = 0;
                    if let Some(error) = pass.error {
                        laravel::report(error);
                        failures += 1;
                        // EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES: the stream waits before its failed event goes again
                        wait_after(&self.backoff_times, failures)
                    } else {
                        failures = 0;
                        if pass.sent == 0 {
                            // EVENT_STREAM_PUBLISHER_POLLING_SLEEP_TIME: the outbox is empty, as `queue:work --sleep`
                            self.sleep_time
                        } else {
                            Duration::ZERO
                        }
                    }
                }
                Err(error) => {
                    laravel::report(error);
                    errors += 1;
                    Duration::from_secs(2u64.saturating_pow(errors - 1)).min(LONGEST_ERROR_WAIT)
                }
            };
            pause(stopping, wait).await;
            if stopping.load(Ordering::SeqCst) {
                return Ok(());
            }
        }
    }

    // each stream with events waiting is sent by the one relay that holds it; the others pass
    async fn pass(&self) -> laravel::Result<Pass> {
        let streams: Vec<String> = db::table(OUTBOX)
            .filter(col("published_at").is_null())
            .select(["stream_name"])
            .distinct()
            .pluck("stream_name")
            .await?;

        let mut pass = Pass { sent: 0, error: None };
        for stream in streams {
            if !self.hold(&stream).await? {
                continue;
            }
            let batch = self.send_batch(&stream).await;
            let released = self.release(&stream).await;
            let batch = batch?;
            released?;
            pass.sent += batch.sent;
            if let Some(error) = batch.error {
                pass.error.get_or_insert(error);
            }
        }

        Ok(pass)
    }

    // taken when free or lapsed, in one conditional write; the hold lasts twice
    // EVENT_STREAM_PUBLISHER_POLLING_TIMEOUT, so it never lapses while a batch is sent
    async fn hold(&self, stream: &str) -> laravel::Result<bool> {
        let hold = self.timeout * 2;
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
                    .update(values! { relay_id: self.relay_id.as_str(), expires_at: expires_at })
                    .await?;

                Ok(taken == 1)
            }
            Relays::Redis { connection, prefix } => {
                let taken: Option<String> = redis::connection(connection)?
                    .command("SET")
                    .arg(format!("{prefix}:{stream}"))
                    .arg(self.relay_id.as_str())
                    .arg("NX")
                    .arg("PX")
                    .arg(u64::try_from(hold.as_millis()).unwrap_or(u64::MAX))
                    .await?;

                Ok(taken.is_some())
            }
        }
    }

    async fn release(&self, stream: &str) -> laravel::Result<()> {
        match &self.relays {
            Relays::Database => {
                db::table(RELAYS)
                    .filter(col("stream_name").eq(stream) & col("relay_id").eq(self.relay_id.as_str()))
                    .update(values! { relay_id: None::<String>, expires_at: None::<Timestamp> })
                    .await?;
            }
            Relays::Redis { connection, prefix } => {
                let _: i64 = redis::connection(connection)?
                    .eval(RELEASE)
                    .key(format!("{prefix}:{stream}"))
                    .arg(self.relay_id.as_str())
                    .await?;
            }
        }

        Ok(())
    }

    // the stream's oldest waiting events in one exchange with the server; the first failure stops the batch,
    // so no later event of the stream overtakes the failed one
    async fn send_batch(&self, stream: &str) -> laravel::Result<Pass> {
        let waiting: Vec<Waiting> = db::table(OUTBOX)
            .select([
                "id",
                "event_id",
                "event_name",
                "stream_name",
                "envelope",
                "emitted_at",
                "failure_count",
                "last_error",
            ])
            .filter(col("published_at").is_null() & col("stream_name").eq(stream))
            .order_by("id")
            .limit(BATCH)
            .get()
            .await?;

        let mut envelopes = Vec::new();
        let mut unreadable = None;
        for row in &waiting {
            match serde_json::from_str::<Envelope>(&row.envelope) {
                Ok(envelope) => envelopes.push(envelope),
                Err(error) => {
                    unreadable = Some(laravel::Error::from(error));
                    break;
                }
            }
        }

        // EVENT_STREAM_PUBLISHER_POLLING_TIMEOUT: past it, the batch counts as failed
        let published = match tokio::time::timeout(self.timeout, send(&envelopes)).await {
            Ok(published) => published,
            Err(_) => Published::failed(laravel::Error::msg(format!(
                "the stream server didn't answer within {} s",
                self.timeout.as_secs()
            ))),
        };

        let sent = published.positions.len();
        if sent > 0 {
            let now = laravel::now().timestamp();
            // one write marks the whole batch sent, each row with the place the server gave it
            let rows: Vec<_> = waiting
                .iter()
                .zip(&published.positions)
                .map(|(row, position)| {
                    values! {
                        id: row.id,
                        event_id: row.event_id.as_str(),
                        event_name: row.event_name.as_str(),
                        stream_name: row.stream_name.as_str(),
                        envelope: row.envelope.as_str(),
                        emitted_at: row.emitted_at,
                        published_at: now,
                        stream_position: position.clone(),
                        failure_count: row.failure_count,
                        last_error: row.last_error.clone(),
                    }
                })
                .collect();
            db::table(OUTBOX)
                .upsert(rows, ["id"], ["published_at", "stream_position"])
                .await?;
        }

        let error = published.error.or(unreadable);
        if let (Some(error), Some(failed)) = (&error, waiting.get(sent)) {
            db::table(OUTBOX)
                .filter(col("id").eq(failed.id))
                .update(values! {
                    failure_count: col("failure_count") + 1,
                    last_error: format!("{error:#}"),
                })
                .await?;
        }

        Ok(Pass { sent, error })
    }
}

impl Publisher for Polling {
    async fn emit(&self, envelope: Envelope) -> laravel::Result<()> {
        db::table(OUTBOX)
            .insert(values! {
                event_id: envelope.id.as_str(),
                event_name: envelope.name.as_str(),
                stream_name: envelope.stream.as_str(),
                envelope: serde_json::to_string(&envelope)?,
                emitted_at: laravel::now().timestamp(),
                failure_count: 0,
            })
            .await?;

        Ok(())
    }

    async fn waiting(&self) -> laravel::Result<Option<u64>> {
        let waiting = db::table(OUTBOX).filter(col("published_at").is_null()).count().await?;

        Ok(Some(waiting))
    }
}

async fn pause(stopping: &AtomicBool, wait: Duration) {
    let step = Duration::from_millis(50);
    let mut waited = Duration::ZERO;
    while waited < wait && !stopping.load(Ordering::SeqCst) {
        tokio::time::sleep(step).await;
        waited += step;
    }
}
