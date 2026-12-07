use std::sync::Arc;

use laravel::db::{self, col, values};
use laravel::time::Timestamp;
use laravel_microservice::stream::handling::{self, Handler};
use laravel_microservice::stream::{AnyStreamTransport, Consumer, Envelope, Failure, OnHandleFailure, Pulled, Reader};
use laravel_microservice::wait::error_wait;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

// the inbox: one row per event and handler, written on arrival
pub(crate) const INBOX: &str = "event_stream_consumptions";
// another process took the row meanwhile: what this one wrote is rolled back
const LOST: &str = "another process took this inbox row over";

#[derive(db::FromRow)]
struct Waiting {
    id: i64,
    handler_name: String,
    envelope: Option<String>,
    first_failed_at: Option<Timestamp>,
}

#[derive(db::FromRow)]
struct Failed {
    handler_name: String,
    envelope: Option<String>,
    last_error: Option<String>,
    failure_count: i64,
    first_failed_at: Option<Timestamp>,
    last_failed_at: Option<Timestamp>,
}

// writes each event in the service's table on arrival, acknowledges it, then handles it at once; a handler's row
// becomes handled in the handler's own transaction, so what the handler writes is kept once
pub(crate) struct Inbox;

impl Consumer for Inbox {
    async fn consume(&self, reader: &Reader) -> laravel::Result<()> {
        let transport = handling::transport(reader.stream()).await?;
        let mut errors = 0;

        loop {
            let pass: laravel::Result<()> = async {
                // what the service already received comes first: a dead process's rows, a failure sent back, a
                // blocked row; then what the pull brings
                handle_waiting(reader).await?;
                for event in transport.pull(reader).await? {
                    receive(transport.as_ref(), reader, &event).await?;
                }

                Ok(())
            }
            .await;
            match pass {
                Ok(()) => errors = 0,
                Err(_) if reader.stopping() => {}
                Err(error) => {
                    laravel::report(error);
                    errors += 1;
                    reader.pause(error_wait(errors)).await;
                }
            }
            if reader.stopping() {
                break;
            }
        }

        transport.leave(reader).await
    }

    async fn failed(&self, stream: &str) -> laravel::Result<Vec<Failure>> {
        let rows: Vec<Failed> = db::table(INBOX)
            .select([
                "handler_name",
                "envelope",
                "last_error",
                "failure_count",
                "first_failed_at",
                "last_failed_at",
            ])
            .filter(col("status").eq("failed") & col("stream_name").eq(stream))
            .latest("last_failed_at")
            .get()
            .await?;

        rows.into_iter()
            .filter_map(|row| {
                let envelope = row.envelope?;
                Some(serde_json::from_str::<Envelope>(&envelope).map(|envelope| Failure {
                    envelope,
                    handler_name: row.handler_name,
                    last_error: row.last_error.unwrap_or_default(),
                    failure_count: u32::try_from(row.failure_count).unwrap_or(u32::MAX),
                    first_failed_at: row.first_failed_at.unwrap_or_default(),
                    last_failed_at: row.last_failed_at.unwrap_or_default(),
                }))
            })
            .collect::<Result<_, _>>()
            .map_err(Into::into)
    }

    // the row goes back to pending: the next `stream:consume` runs its handler, and only it
    async fn retry(&self, failures: &[Failure]) -> laravel::Result<Vec<bool>> {
        let mut retried = Vec::new();
        for failure in failures {
            let sent_back = failed_row(failure)
                .update(values! { status: "pending", reserved_at: None::<Timestamp> })
                .await?;
            retried.push(sent_back == 1);
        }

        Ok(retried)
    }

    async fn forget(&self, failures: &[Failure]) -> laravel::Result<u64> {
        let mut forgotten = 0;
        for failure in failures {
            forgotten += failed_row(failure).delete().await?;
        }

        Ok(forgotten)
    }
}

fn failed_row(failure: &Failure) -> db::Builder {
    db::table(INBOX).filter(
        col("event_id").eq(failure.envelope.id.as_str())
            & col("handler_name").eq(failure.handler_name.as_str())
            & col("status").eq("failed"),
    )
}

// one row per handler of the service, a second arrival refused, then the event is acknowledged and handled
async fn receive(transport: &dyn AnyStreamTransport, reader: &Reader, event: &Pulled) -> laravel::Result<()> {
    if let Some(envelope) = &event.envelope {
        let json = serde_json::to_string(envelope)?;
        let now = laravel::now().timestamp();
        let rows: Vec<_> = handling::handlers(envelope)
            .iter()
            .map(|handler| {
                values! {
                    event_id: envelope.id.as_str(),
                    handler_name: handler.name(),
                    event_name: envelope.name.as_str(),
                    stream_name: envelope.stream.as_str(),
                    envelope: json.as_str(),
                    status: "pending",
                    failure_count: 0,
                    received_at: now,
                }
            })
            .collect();
        if !rows.is_empty() {
            db::table(INBOX).insert_or_ignore(rows).await?;
        }
    }
    transport.acknowledge(reader, event).await?;

    handle_waiting(reader).await
}

// the pending rows of the reader's stream that no living process holds, oldest first
async fn handle_waiting(reader: &Reader) -> laravel::Result<()> {
    loop {
        let rows: Vec<Waiting> = db::table(INBOX)
            .select(["id", "handler_name", "envelope", "first_failed_at"])
            .filter(col("status").eq("pending") & col("stream_name").eq(reader.stream()) & free(reader)?)
            .order_by("id")
            .limit(u64::from(reader.pull_size()))
            .get()
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        // asked to stop, the process still handles what it received and acknowledged, as `queue:work` finishes
        // its jobs; only the waits between two tries stop at once
        for row in rows {
            handle_row(reader, row).await?;
        }
    }
}

// not held, or held by a process that didn't renew it for EVENT_STREAM_CONSUMER_TAKEOVER_TIME
fn free(reader: &Reader) -> laravel::Result<db::Condition> {
    let lapsed = laravel::now().timestamp().checked_sub(reader.takeover_time())?;

    Ok(col("reserved_at").is_null() | col("reserved_at").le(lapsed))
}

async fn handle_row(reader: &Reader, row: Waiting) -> laravel::Result<()> {
    let mut reserved = laravel::now().timestamp();
    let taken = db::table(INBOX)
        .filter(col("id").eq(row.id) & col("status").eq("pending") & free(reader)?)
        .update(values! { reserved_at: reserved, started_at: reserved })
        .await?;
    if taken != 1 {
        return Ok(());
    }

    let Some(envelope) = row.envelope.as_deref() else {
        return finish(row.id, reserved, values! { status: "skipped", handled_at: laravel::now().timestamp() }).await;
    };
    let envelope: Envelope = serde_json::from_str(envelope)?;
    let Some(handler) = handling::handler(&envelope, &row.handler_name) else {
        let error = laravel::Error::msg(format!("the service has no handler named `{}` any more", row.handler_name));
        return defer(&row, reserved, &error).await;
    };
    let options = handler.options(&envelope);
    let (tries, backoff, rule) = (options.tries(), options.backoff(), options.on_failure());

    let mut failures = 0;
    loop {
        let (result, renewed) = run(reader, handler, &envelope, row.id, reserved).await?;
        reserved = renewed;
        let error = match result {
            Ok(()) => return Ok(()),
            Err(error) if error.to_string() == LOST => return Ok(()),
            Err(error) => error,
        };
        failures += 1;

        match rule {
            // `tries` doesn't count with `block`: the handler is tried until it succeeds
            OnHandleFailure::Block => laravel::report(error),
            _ if failures < tries => {}
            OnHandleFailure::Skip => {
                laravel::report(error);
                return finish(row.id, reserved, values! { status: "skipped", handled_at: laravel::now().timestamp() })
                    .await;
            }
            OnHandleFailure::Defer => {
                laravel::report(laravel::Error::msg(format!("{error:#}")));
                return defer(&row, reserved, &error).await;
            }
        }
        reader.pause(backoff.wait_after(failures)).await;
        if reader.stopping() {
            return Ok(());
        }
        match renew(row.id, reserved).await? {
            Some(renewed) => reserved = renewed,
            None => return Ok(()),
        }
    }
}

// renews the row while its handler runs, every third of the takeover time, from a task outside the handler's
// transaction; stopped, it gives the last value it wrote
struct Heartbeat {
    stop: Arc<Notify>,
    task: JoinHandle<Timestamp>,
}

impl Heartbeat {
    fn start(reader: &Reader, id: i64, reserved: Timestamp) -> Self {
        let stop = Arc::new(Notify::new());
        let every = reader.takeover_time() / 3;
        let stopped = Arc::clone(&stop);
        let task = laravel::task::spawn(async move {
            let mut reserved = reserved;
            loop {
                tokio::select! {
                    () = stopped.notified() => return reserved,
                    () = tokio::time::sleep(every) => {}
                }
                match renew(id, reserved).await {
                    Ok(Some(renewed)) => reserved = renewed,
                    // the handler goes on, as a queued job that lost its reservation; its transaction rolls back
                    Ok(None) => {
                        laravel::report(laravel::Error::msg(LOST));
                        stopped.notified().await;
                        return reserved;
                    }
                    Err(error) => laravel::report(error),
                }
            }
        });

        Self { stop, task }
    }

    // never while a renewal is on its way: what it wrote is the value returned
    async fn stop(self) -> laravel::Result<Timestamp> {
        self.stop.notify_one();

        Ok(self.task.await?)
    }
}

// the handler and its row in one transaction, the row renewed meanwhile: a row another process took rolls the
// handler back; the result, and the row's last reservation
async fn run(
    reader: &Reader,
    handler: Handler,
    envelope: &Envelope,
    id: i64,
    reserved: Timestamp,
) -> laravel::Result<(laravel::Result<()>, Timestamp)> {
    let mut heartbeat = Some(Heartbeat::start(reader, id, reserved));
    let mut last = reserved;
    let result = db::transaction(async |_tx| {
        let handled = handler.run(envelope).await;
        if let Some(heartbeat) = heartbeat.take() {
            last = heartbeat.stop().await?;
        }
        handled?;
        let handled = db::table(INBOX)
            .filter(col("id").eq(id) & col("reserved_at").eq(last))
            .update(values! {
                status: "handled",
                handled_at: laravel::now().timestamp(),
                envelope: None::<String>,
                reserved_at: None::<Timestamp>,
            })
            .await?;
        if handled != 1 {
            return Err(laravel::Error::msg(LOST));
        }

        Ok(())
    })
    .await;
    if let Some(heartbeat) = heartbeat {
        last = heartbeat.stop().await?;
    }

    Ok((result, last))
}

// `None` when another process took the row meanwhile
async fn renew(id: i64, reserved: Timestamp) -> laravel::Result<Option<Timestamp>> {
    let renewed = laravel::now().timestamp();
    let held = db::table(INBOX)
        .filter(col("id").eq(id) & col("reserved_at").eq(reserved))
        .update(values! { reserved_at: renewed })
        .await?;

    Ok((held == 1).then_some(renewed))
}

async fn defer(row: &Waiting, reserved: Timestamp, error: &laravel::Error) -> laravel::Result<()> {
    let now = laravel::now().timestamp();

    finish(
        row.id,
        reserved,
        values! {
            status: "failed",
            failure_count: col("failure_count") + 1,
            last_error: format!("{error:#}"),
            first_failed_at: row.first_failed_at.unwrap_or(now),
            last_failed_at: now,
        },
    )
    .await
}

// written only while this process still holds the row
async fn finish(id: i64, reserved: Timestamp, change: db::Values) -> laravel::Result<()> {
    db::table(INBOX)
        .filter(col("id").eq(id) & col("reserved_at").eq(reserved))
        .update(change.set("reserved_at", None::<Timestamp>))
        .await?;

    Ok(())
}
