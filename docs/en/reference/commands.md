# Commands

In development, run them with `laravel <command>`; in production, with the service's binary.

## Events

| Command | Effect |
|---|---|
| `stream:consume` | handles received events |
| `stream:publish` | with `outbox`: resumes the sends left by a stopped process and carries on until the command stops |
| `stream:skip` | sets aside a blocking event |
| `stream:monitor` | the service's lag, failures, sends not yet gone |
| `stream:replay` | reads old events again |
| `stream:trim` | removes from the stream what all the services reading it have confirmed |
| `stream:export <file>` | copies the stream into an archive |
| `stream:import <file>` | puts an archive back into the stream |
| `stream:list-failures` | lists the failures set aside by `defer` |
| `stream:retry-failures <ids…\|all>` | sends these failures back to `stream:consume`, for their handler only |
| `stream:forget-failure <id>` | gives up a failure without retrying it |
| `stream:flush-failures` | erases the failures |
| `stream:list-publications` | with `outbox`: lists the events not yet sent, and the process holding each one |
| `stream:forget-publication <id>` | with `outbox`: gives up sending this event |
| `stream:prune-consumptions [--days]` | with `inbox`: removes the rows handled or given up more than `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` (7 days) ago |

| Option | Commands |
|---|---|
| `--stream` | `consume`, `skip`, `monitor`, `replay`, `trim`, `export`, `import`, and the four failure commands: `default` when missing |
| `--days` | `prune-consumptions` (`EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` by default) |
| `--event` | `retry-failures`: only the failures of the events with this name |
| `--handler` | `retry-failures`, `forget-failure`: only the failures of this handler |
| `--hours` | `flush-failures`: only the failures older than so many hours; `trim`: removes up to so many hours before the run, without `--until` |
| `--since` | `replay`, `export`, `import` |
| `--until` | `replay`, `skip`, `trim`, `export`, `import` |
| `--where` | `replay`, `export`, `import` |
| `--emitter` | `export`, `import` |
| `--acknowledged` | `export`: only what everyone confirmed; with `--until`, the older of the two limits |
| `--trim` | `export`: then removes from the stream what was exported; not with `--since`, `--where`, `--emitter` |
| `--services` | `trim`, `export --trim`: the services that read the stream; nothing is removed as long as one of them has never read it |

`--since` and `--until` take a date in UTC (`"2026-12-02 09:00"`), like Laravel Rust's clock, or a
stream entry identifier (`1733130000000-0`): the identifier targets a precise event.

The commands marked "with `outbox`" come from the `laravel-archipelago-stream-publisher-outbox`
library, those marked "with `inbox`" from `laravel-archipelago-stream-consumer-inbox`.

### Resuming an interrupted send

With `outbox`, the signup action keeps Ada's event in its database before sending. If the sending
process stops, `stream:publish` can resume this publication. The command waits for the previous
process's reservation to expire before resuming the send: two processes must not send the same
publication at the same time. Leave `stream:publish` running to resume later interruptions too.

`stream:list-publications` lets you find the identifier of an event still waiting;
`stream:forget-publication` deletes this publication when you give up sending it. Neither command
triggers a send. A sending process still alive retries on its own after the delays of the
`EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES` setting.

### Retrying a failed handling

A failure's identifier is the event's: the same event may have failed in several handlers, the
functions that handle an event. `stream:retry-failures <id>` puts these handlings back to waiting;
`--handler` lets you choose a single function. The command prepares the retry, then `stream:consume`
runs the functions concerned.

```text
retry command                 failure storage            stream:consume
        |-- puts back to waiting ---->|                        |
        |                             |<-- reads the retries --|
        |                             |                        |-- runs the failed functions
```

Leave `stream:consume` running to run the retries the command prepared. A handling put back to waiting
leaves the failure list. If the function fails again, the handling comes back to this list with an
increased count. Two simultaneous retry commands only put the same failure back once.

The `EVENT_STREAM_CONSUMER_DRIVER` setting chooses the component that runs the handling functions,
called the consumer. This choice also decides where failures are stored:

- With `direct`, the consumer hands the recording of failures to the transport driver. The Redis
  driver keeps the event, the function's name and the error in Redis. On a retry, the Redis driver
  moves this data to a stream reserved for the handlings to run again for this service.
- With `inbox`, the consumer keeps the handlings in the application's database. The retry changes the
  handling's state from "failed" to "waiting"; the consumer finds this row and runs the function
  concerned again.

The failure commands, `stream:monitor` and `stream:replay` concern the service whose binary you run.
The [path of a failed handling](/en/run/streams#with-defer) shows the calls between the command, the
consumer and the transport.

## Calls

`rpc:serve` comes from `laravel-archipelago-rpc-http`. This command is needed to receive internal
calls: set their port with `RPC_HTTP_PORT` and run an `rpc:serve` process. The listening address is set
with `SERVER_HOST` when this process starts; this address can differ from the usual server's address.
Without `RPC_HTTP_PORT`, the command refuses to start; the web server never receives the calls in its
place. See [the internal call server](/en/reference/rpc-http#the-internal-call-server).

## Copies

| Command | Run at | Effect |
|---|---|---|
| `shadows:want --sources=users` | the service that keeps | asks for the rows again |
| `shadows:announce users --keepers=notifications` | the owner | sends the rows again |

`shadows:want` emits the `archipelago.shadow.wanted` event; the owner answers with
`archipelago.shadow.changed` events.
