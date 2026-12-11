# Running the event stream

This page shows how to resume sending after a stop, clean up kept events, retry a failed handling
function, read events again and archive the stream. A function that handles an event is called a
*handler*, like `send_welcome` in `notifications`.

## The processes to run

Like `queue:work` for jobs, each service runs long commands, under a process manager:

| Command | When | Role |
|---|---|---|
| `stream:publish` | `outbox` sending | resumes publications after their reservation expires |
| `stream:consume` | if the service reads events | hands them to its handlers; `--stream=shadows` for a stream other than `default`, in a separate process |

With `outbox` sending, the publisher of the signup process tries sending after the transaction
commits. If this process stops before sending, the event stays in the database with a reservation that
expires. `stream:publish` resumes the publications whose reservation expired. Without this command,
these publications stay shown as unsent by `stream:monitor`. A stop requested with Ctrl+C lets the
commands finish the current work, as `queue:work` finishes the current job.

## Scheduling

The package registers no cleanup task in the schedule. Add the tasks needed for receiving rows already
handled, kept failures, and old stream events:

```rust
// services/iam/src/console/mod.rs, alongside existing tasks
use laravel::schedule::{self, Schedule};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // When EVENT_STREAM_CONSUMER_DRIVER=inbox.
    schedule.command("stream:prune-consumptions").daily();
    // For handlers using defer.
    schedule.command("stream:flush-failures --hours=168").daily();
    // Run in iam only; analytics and notifications read the default stream.
    // Keep seven days available for stream:replay.
    schedule
        .command("stream:trim --hours=168 --services=analytics,notifications")
        .daily();
}
```

| Command | What it avoids |
|---|---|
| `stream:prune-consumptions` | an endless inbox |
| `stream:flush-failures --hours=168` | failures kept forever |
| `stream:trim` | a stream that fills Redis's memory |

The outbox needs no cleanup command: the publisher deletes the rows whose sending is confirmed.
`stream:prune-consumptions` keeps the rows for `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` (7 days): beyond
that, an event read again would be handled again. With `direct`, the `handle_once` handling kept by the
transport expires on its own after the same duration. `stream:trim` only removes what all the services
reading the stream have confirmed, and nothing after `--until` or `--hours` (the task's date, read on
each run): `--hours=168` keeps 7 days, which `stream:replay` can read again. Redis only knows a service
from its first `stream:consume`: `--services` names the services that read the stream, and
`stream:trim` removes nothing as long as one of them has never read it.

## A failing handler

In the example below, the consumer tries `send_welcome` again up to three times. After the third
failure, the `defer` rule keeps the failure for a retry and lets the following events be handled.
`tries` sets the number of tries, `backoff` the waits between tries, and `on_failure` the course after
the failures. The consumer takes the handler's options, then the stream's for the missing options, then
the application's settings:

```rust
// services/notifications/src/handlers/send_welcome.rs, with failure settings
use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel::{db, mail};
use laravel::time::ToSpan;
use laravel_archipelago::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// The table allows another row for Ada; handle_once filters repeated deliveries.
#[stream_handler(handle_once, tries = 3, backoff = [10.seconds(), 1.minutes()], on_failure = defer)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.user_id).await?;

    // The row, queued mail and event commit together.
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // The queued mail is released only after the transaction commits.
        mail::to(&user.email)
            .queue(Welcome { name: user.name.clone(), locale: user.locale.clone() })
            .await?;

        MailSent {
            notification_id: notification.id,
            user_id: user.id,
            kind: notification.kind,
        }
        .emit()
        .await?;

        Ok(())
    })
    .await
}
```

| Rule | What happens to the handler | The following events |
|---|---|---|
| `block` (default) | tried again until it succeeds, `tries` doesn't count | wait |
| `skip` | given up for this event | go through |
| `defer` | its failure is kept for a retry | go through |

Take `block` when order matters, or when a service not yet redeployed must wait for an event it can't
read yet. If the service runs as several processes, or can restart while an event blocks, add
`EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true`: without it, order isn't guaranteed between the processes.
The event's other handlers, already done, aren't run again: only the failing one is retried.
`stream:monitor` shows how many times the blocking event was handed to the service.

Renewing the reservation depends on the consumer:

```
direct consumer                 Redis transport
  │── renew(Ada's event) ─────────►│ renews the reservation of the received events
  │◄── reservation renewed ────────│

inbox consumer                  notifications database
  │── renew the row ──────────────►│ refreshes the handling's reservation
  │── commit the handling ────────►│ commits the writes and the "handled" state together
```

With `direct`, the consumer asks the transport to renew the reservation during handling and the waits
between tries. `EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` sets the renewal interval, 20 s by default.
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME` sets the delay before another process takes over, 60 s by
default. After renewal failures during the difference between these two durations, the consumer gives
up the current run.

With `inbox`, the consumer renews the row's reservation in the database during handling. Before
committing the transaction, the consumer checks that the reservation still belongs to this run. If
another process took the row over, the writes of this transaction are rolled back.

### With `defer`

After `send_welcome` uses up its tries, the `direct` consumer builds a record holding the
`UserRegistered` event, the name `send_welcome` and the information about the error. The consumer calls
`record_failure`, the transport method in charge of keeping this failure. The Redis transport is the
code that writes this data in the Redis server; the transport doesn't decide whether `send_welcome`
failed.

```
direct consumer       send_welcome       Redis transport       Redis server
 │── run ────────────────►│                    │                    │
 │◄── error ─────────────│                    │                    │
 │ retries as set                              │                    │
 │── record_failure ─────────────────────────►│                    │
 │                                           │── writes failure ─►│
 │                                           │◄── confirmation ──│
 │◄── storage done ───────────────────────────│                    │
 │── acknowledge ────────────────────────────►│                    │
```

The consumer confirms the receipt after the failure is stored. If this storage fails, the consumer
doesn't confirm the event: the work to resume isn't abandoned.

If several handlers of the service read this event, only the one that failed is kept, and only it will
be retried. One failure per event and per handler: delivered again and failing a second time, the same
handler adds a failure to the first instead of creating another. The failure keeps the whole message:
`stream:trim` can remove the event from the stream without the retry losing it. With the `inbox`
consumer, failures are rows of its table.

```shell
# List notifications failures, newest first.
./notifications stream:list-failures
# Retry all failures or filter by event ID, event name and handler.
./notifications stream:retry-failures all
./notifications stream:retry-failures <event id>
./notifications stream:retry-failures all --event=iam.user.registered --handler=send_welcome
```

```
retry command             direct consumer       Redis transport
 │── retry the failure ───────►│                       │
 │                            │── retry_failure ─────►│ prepares the failure for reading
 │                            │                       │ and removes it from the list

stream:consume (direct consumer)   send_welcome handler     Redis transport
 │── pull ───────────────────────────────────────────────►│
 │◄── UserRegistered, for send_welcome only ──────────────────────│
 │── send_welcome ─────────►│
 │── acknowledge ────────────────────────────────────────►│
```

With `direct` and Redis, the transport copies the event into `notifications`'s retry stream, then
removes the failure record. `notifications`'s consumer reads this stream and calls only `send_welcome`
again. The consumers of the other applications don't read this retry stream.

With `inbox`, the command puts the handling row back to waiting in `notifications`'s database. The
consumer takes this row back and runs the matching handler. In both cases, a new failure puts the
handling back in the list with one more failure; a success ends the handling. Two simultaneous retry
commands only put the same failure back once. If the handler was renamed, the command reports the name
it can't find and keeps the failure.

If the failure can't be kept, for example when Redis doesn't answer, the event isn't confirmed: it comes
back, as with `block`, until the failure is kept.

`defer` doesn't keep order. An event retried after newer ones can overwrite a value.

### Unblocking a service

With `block`, a handler that keeps failing holds the stream back. To unblock the service before fixing
it:

```shell
# Skip the oldest failed event for this service.
./notifications stream:skip
# Skip all events up to a date, including unread events.
./notifications stream:skip --until="2026-12-02 12:00"
```

## Reading old events again

```shell
./notifications stream:replay --since="2026-12-02 09:00" --until="2026-12-02 10:00" --where=name=iam.user.registered
```

The command reads a slice of the stream and gives it to the service's handlers. The service's position
doesn't move and new events keep being handled. A `handle_once` handler ignores what it has already
handled; the others run again, and must cope with it.

## Seeing where the service stands

```shell
# Show lag, failures and pending publications.
./notifications stream:monitor
# Forget one failure without retrying, or failures older than two days.
./notifications stream:forget-failure <event id>
./notifications stream:flush-failures --hours=48
```

A removed service keeps its position, and `stream:trim` keeps everything it hasn't read. Remove it from
`--services`, then delete its group in each stream it read, `{stream}` being the stream's name:

```shell
redis-cli -n 5 XGROUP DESTROY stream:{stream} analytics
```

## Archiving

```shell
./iam stream:export archives/events.jsonl --until="2026-12-01 00:00" --acknowledged --trim --services=analytics,notifications
./iam stream:import archives/events.jsonl
```

The export copies the stream's contents, one envelope per line, to the Laravel Rust disk named by
`EVENT_STREAM_ARCHIVE_DISK` (the default disk when it is empty). `--acknowledged` only keeps what all
the services reading the stream have confirmed; with `--until`, the export stops at the older of the
two limits. `--trim` then removes from the stream exactly what the export read: run one after the
other, `stream:export` then `stream:trim` would each compute its own limit, and an event confirmed in
between would be removed without being archived. The import puts an archive back into its streams,
with the same identifiers: every service receives it again. An archive doesn't keep the stream's
positions: on import, `--since` and `--until` take dates. For a single service to read again, use
`stream:replay`.
