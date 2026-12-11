# Configuration

The core's settings are here. Each transport has its own on its page:
[calls over HTTP](/en/reference/rpc-http) and [Redis streams](/en/reference/stream-redis).

## Variables

Each application's `.env` file sets the values below. Without an explicit value, the package uses the
value given in the "Default" column. The consumer is the component that receives events and runs the
handling functions, the handlers. The publisher takes charge of emitted events and organises their
sending to the transport.

Each name says who owns the setting: `RPC_`, `EVENT_STREAM_` or `SHADOW_` (copies), then the part of the
package (`TRANSPORT`, `CONSUMER` for receiving, `PUBLISHER` for sending, `ARCHIVE`), then the driver
when the setting only exists for it. A duration ends with `_TIME` (except `TIMEOUT` and `TTL`), a list
of durations with `_TIMES`, a number with `_COUNT`, and the number of items an operation asks for at a
time with the operation's name followed by `_SIZE` (`PULL_SIZE`, `READ_SIZE`, `PUSH_SIZE`,
`ANNOUNCE_SIZE`).

### Calls and remembered answers

| Variable | Default | Role |
|---|---|---|
| `SERVICE_NAME` | required | the service's name |
| `RPC_DRIVER` | `http` | call driver |
| `RPC_CACHE_DRIVER` | `redis` | answer storage: shared Redis or the application's memory |
| `RPC_CACHE_URL` | empty | with `redis`: address of the shared Redis; without it, the first `.remember` fails |
| `RPC_CACHE_PREFIX` | empty | start of the remembered answers' keys |
| `RPC_TIMEOUT` | 2 s | longest wait for an answer |
| `RPC_BREAKER_FAILURE_COUNT` | 5 | failures in a row before a service is put aside |
| `RPC_BREAKER_OPEN_TIME` | 10 s | how long it is put aside |
| `RPC_RETRY_GUARD_TIME` | 60 s | how long `RetryGuard` remembers identifiers |

`RetryGuard` refuses the calls whose identifier was already accepted. With the HTTP transport, the
remembering duration must cover at least twice `RPC_HTTP_SIGNATURE_TTL`, the signature validity
setting. A shorter duration stops the application from starting.

### Event transport and receiving

| Variable | Default | Role |
|---|---|---|
| `EVENT_STREAM_TRANSPORT_DRIVER` | `redis` | transport used for events |
| `EVENT_STREAM_CONSUMER_WAIT_TIME` | 5 s | wait for a new event, cut short as soon as it arrives |
| `EVENT_STREAM_CONSUMER_PULL_SIZE` | 50 | events a process takes on each `pull`, and keeps until it confirms them |
| `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` | 60 s | delay before another process takes over what a stopped process held |
| `EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` | 20 s | interval for renewing or checking reservations |
| `EVENT_STREAM_CONSUMER_SINGLE_ACTIVE` | `false` | only one process of the service reads at a time |
| `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` | 7 days | how long `handle_once` successes and handled inbox rows are kept |
| `EVENT_STREAM_CONSUMER_ON_FAILURE` | `block` | course when a handler has used up its tries: `block`, `skip` or `defer` |
| `EVENT_STREAM_CONSUMER_BACKOFF_TIMES` | `2,4,8,16,32,60` | seconds to wait before each new try of a handler, and after each stream reading error; the last one repeats |
| `EVENT_STREAM_CONSUMER_DRIVER` | `direct` | direct receiving or receiving with `inbox` storage |

Renewing tells that the process is still working on the received events. While waiting for a
reservation, the transport checks at the same interval whether reading is available.
`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` must be greater than zero and less than
`EVENT_STREAM_CONSUMER_TAKEOVER_TIME`; otherwise the application refuses to start.

### Event sending

| Variable | Default | Role |
|---|---|---|
| `EVENT_STREAM_PUBLISHER_DRIVER` | `outbox` | sending with `outbox` storage or `direct` sending |
| `EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME` | 3 s | resumption pause when no publication is available |
| `EVENT_STREAM_PUBLISHER_OUTBOX_PUSH_SIZE` | 100 | `outbox`: rows of a stream's outbox each send takes |
| `EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES` | `2,4,8,16,32,60` | `outbox`: seconds to wait before sending again an event that didn't leave, and after each outbox reading error; the last one repeats |
| `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER` | `database` | `outbox`: where a service's `stream:publish` processes note which one sends each stream: `database` (the `event_stream_publication_relays` table) or `redis` |
| `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL` | empty | Redis address of the resumption reservations |
| `EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT` | 30 s | longest wait for the transport's answer for a batch |

With the resumption reservations on Redis, `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL` must point to
the Redis shared by the instances of the same application. Without this address, the application
doesn't start. One key reserves each stream for one process: `stream:{stream}:{service}:relay`. The
start of the key follows `EVENT_STREAM_TRANSPORT_REDIS_PREFIX`.

After `EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT` is exceeded, the publisher keeps the unconfirmed events to
try sending again. The reservation of an event or of a stream taken over by `stream:publish` expires at
most after twice this duration without renewal.

### Archives and copies

| Variable | Default | Role |
|---|---|---|
| `EVENT_STREAM_ARCHIVE_DISK` | empty | Laravel Rust disk for exports; empty, the `FILESYSTEM_DISK` one |
| `SHADOW_ANNOUNCE_SIZE` | 100 | rows of the source table read at a time when the owner announces them all: `shadows:announce`, answer to `shadows:want` |

- **`RPC_TIMEOUT`**, **`RPC_BREAKER_FAILURE_COUNT`** and **`RPC_BREAKER_OPEN_TIME`** apply to every
  call driver: [when a call fails](/en/talk/calls#when-it-fails) describes putting aside.
- **`EVENT_STREAM_CONSUMER_ON_FAILURE`** and **`EVENT_STREAM_CONSUMER_BACKOFF_TIMES`** apply to the
  handlers that don't declare these options. A handler replaces them with its options
  (`#[stream_handler(tries = 3, backoff = [10.seconds(), 1.minutes()], on_failure = defer)]`), a stream
  with its declaration (`Stream::driver("redis").tries(3)…`, below); the consumer takes the handler's,
  otherwise the stream's, otherwise these settings. A value other than `block`, `skip` or `defer` stops
  the service from starting. [A failing handler](/en/run/streams#a-failing-handler) details the three.
- **The waits**: with `2,4,8`, the handler is tried again 2 s after the first failure, 4 s after the
  second, then every 8 s. With `block`, the tries don't stop, and `stream:skip` unblocks the service;
  with `skip` and `defer`, they stop after `tries` (1 by default). An unreadable value stops the service
  from starting; likewise for `EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES`.
- **`EVENT_STREAM_CONSUMER_DRIVER=direct`** handles each event as soon as it pulls it, then confirms it:
  the transport keeps it in between, nothing is lost. Its `defer` failures and its `handle_once`
  handlings are kept by the transport. `inbox` first writes the event in the service's table; it comes
  from the `laravel-archipelago-stream-consumer-inbox` library. A consumer chosen but not registered
  stops the service from starting.
- **`EVENT_STREAM_CONSUMER_WAIT_TIME`**, **`EVENT_STREAM_CONSUMER_PULL_SIZE`**,
  **`EVENT_STREAM_CONSUMER_TAKEOVER_TIME`** and **`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME`** apply to all
  drivers; each one applies them with the means of its server: [Redis](/en/reference/stream-redis).
- **`EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true`** keeps `block`'s order even when the service runs as
  several processes, and after a restart. All the service's processes must have the same value. A
  driver that can't hold a single reader makes `stream:consume` fail: see
  [writing a driver](/en/extend/driver).
- **`EVENT_STREAM_TRANSPORT_DRIVER`** is `redis` by default, as `RPC_DRIVER` is `http`: a service that
  forgets to add the `laravel-archipelago-stream-transport-redis` library refuses to start instead of
  losing its events.
- **`EVENT_STREAM_PUBLISHER_DRIVER=outbox`** writes each event in the outbox, in the caller's
  transaction, then sends it right after the commit; `stream:publish` resumes what a dead process left
  behind; `direct` sends it after the commit, without an outbox, and loses it if the process stops
  before. See [what the package guarantees](/en/talk/events#what-the-package-guarantees). `outbox` comes
  from the `laravel-archipelago-stream-publisher-outbox` library, with its
  `EVENT_STREAM_PUBLISHER_OUTBOX_*` settings: a service that forgets it refuses to start instead of
  losing its events. An unreadable value of these settings stops the service from starting, even if it
  sends with `direct`, as soon as the library is registered.
- **`RPC_DRIVER`** must name a registered call driver, as soon as the service has registered one:
  otherwise it refuses to start and lists the ones it has. A service without any call driver, which
  calls no one, starts whatever the value.
- An unreadable value of a closed-choice setting (`EVENT_STREAM_CONSUMER_ON_FAILURE`,
  `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER`) or of a list of waits stops the service from starting.
  Laravel Rust then reports all the unreadable settings at once.
- **`EVENT_STREAM_TRANSPORT_DRIVER=memory`** keeps events in the process: for tests, which set it
  themselves. `discard` throws them away, like the driver of the same name for Laravel Rust's queues,
  cache and broadcasting.
- **Another name** than `memory`, `discard` or `redis` comes from a driver library, such as `nats`: see
  [writing a driver](/en/extend/driver).

## The configuration file

The package's provider reads the variables above and the transport's, including the `default` stream,
into the `Archipelago` section. The `src/config/archipelago.rs` file only adds what they can't say:

```rust
// services/analytics/src/config/archipelago.rs, iam's address
use laravel::config::{Config, Env};
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    // The HTTP driver configures the addresses analytics calls.
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
}
```

```rust
// services/analytics/src/config/mod.rs, alongside existing configuration files
pub mod archipelago;
```

`configure()` passes it to `with_config`, which runs after the package's provider:

```rust
// services/analytics/src/app.rs, configuration
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::ArchipelagoServiceProvider;

use crate::config::archipelago::archipelago;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_config(archipelago)
}
```

| Method | What it declares |
|---|---|
| `keep::<Copy>()` | a [copy](/en/talk/copies) this service keeps: the copy itself, or a `Keeper` of the service that keeps it another way |
| `stream(name, Stream::driver(…))` | a stream in addition to the `default` stream, or `default` with another driver or other options |

A stream is declared with its driver, then, if needed, the failure options of its handlers. At
`analytics`, the following variant separates the stream of `iam`'s copies and chooses `defer` for the
events of `default`. The example's complete configuration keeps the copies on `default`; this variant
shows the declaration of an extra stream:

```rust
// services/analytics/src/config/archipelago.rs, with declared streams
use laravel::config::{Config, Env};
use laravel::time::ToSpan;
use laravel_archipelago::Archipelago;
use laravel_archipelago::stream::{OnHandleFailure, Stream};
use laravel_archipelago_rpc_http::RpcHttp;

pub fn archipelago(config: &mut Config, env: &Env) {
    config
        .section_mut::<RpcHttp>()
        .service("iam", env.require::<String>("IAM_HOST"));
    config
        .section_mut::<Archipelago>()
        .stream(
            "default",
            Stream::driver("redis")
                .tries(3)
                .backoff([10.seconds(), 1.minutes()])
                .on_failure(OnHandleFailure::Defer),
        )
        .stream("shadows", Stream::driver("redis"));
}
```

`default` exists without a declaration, with `EVENT_STREAM_TRANSPORT_DRIVER` and the service's
settings; declaring it replaces its driver and its options. Any other stream is declared, at the
service that sends and at those that read: an `emit()` towards an undeclared stream fails, in the
caller's transaction, and `stream:consume --stream=…` refuses to start. With Redis, a stream reads and
writes the `stream:{stream}` key. Order only holds within a single stream: read
[a source on its own stream](/en/talk/copies#a-source-on-its-own-stream) before adding one.

## The tables

| Table | Created with | Contents |
|---|---|---|
| `event_stream_publications` | `migrate`, with `EVENT_STREAM_PUBLISHER_DRIVER=outbox` (the default) | the outbox: the emitted events, with their sending state |
| `event_stream_publication_relays` | `migrate`, with `outbox` and `EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER=database` (the default) | one row per stream: the `stream:publish` sending it right now |
| `event_stream_consumptions` | `migrate`, with `EVENT_STREAM_CONSUMER_DRIVER=inbox` | the inbox: the received events, one per handler, with their handling state |

A field that names something other than the row starts with that thing's name (`event_name`,
`stream_name`); a date ends with `_at`, a number with `_count`. The envelope's JSON keeps its own names
(`id`, `name`, `stream`…).

With `direct`, the service has no receiving table: its `defer` failures and its `handle_once` handlings
are kept by the transport. At Redis, a failure keeps the fields `handler_name`, `envelope`,
`last_error`, `failure_count`, `first_failed_at`, `last_failed_at`; a second failure of the same handler
on the same event adds one to `failure_count`.

Fields of `event_stream_consumptions`: `id` (key: the arrival order), `event_id`, `handler_name` (the
pair is unique: a second arrival of the same event is refused), `event_name`, `stream_name`, `envelope`
(emptied once handled), `status` (`pending`, `handled`, `failed`, `skipped`), `failure_count`,
`last_error`, `received_at`, `reserved_at` (the process handling the row took or renewed it at this
time; another one takes it over when it is older than `EVENT_STREAM_CONSUMER_TAKEOVER_TIME`),
`started_at`, `handled_at` (the handling time is `handled_at − started_at`), `first_failed_at`,
`last_failed_at`. The row turns to `handled` in the handler's transaction, only if `reserved_at` is
still the process's: if another one took it over in between, what the handler wrote is rolled back.
The library declares its table's migration itself, and `migrate` only creates it with
`EVENT_STREAM_CONSUMER_DRIVER=inbox`.

Fields of `event_stream_publications`, which only keeps the events not yet gone: a sent row leaves it in
the same write. `id` (key, increasing number given by the database: the sending order), `event_id` (the
event's identifier, the envelope's), `event_name`, `stream_name`, `envelope` (the whole envelope,
recipients and headers included), `emitted_at`, `held_by` (the process sending the event: the one that
emitted it, or a `stream:publish` that took it over), `held_until` (the end of its reservation, renewed
at each try; after it expires, `stream:publish` can resume the send). The sending order follows `id`
rather than a date: two instances never have quite the same time, while the database numbers in the
order of writes.

Fields of `event_stream_publication_relays`: `stream_name` (key), `relay_id` (the `stream:publish`
sending the stream, the *relay* of the outbox pattern: an identifier drawn when it starts, for example
`iam:7f3a…`; empty when no one sends it), `expires_at` (the time when another relay can take it if it
wasn't given back, for example because the process died).

The `laravel-archipelago-stream-publisher-outbox` library declares its tables' migrations itself,
according to these settings: `migrate` only creates the ones the service needs. `stream:publish`
refuses to start when one of them is missing, and asks you to run `migrate`.

If these names conflict with yours, change them with `tables(publications, consumptions, failures)` in
the configuration file.
