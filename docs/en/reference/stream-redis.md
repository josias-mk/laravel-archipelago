# Redis event streams

`laravel-archipelago-stream-transport-redis` publishes and reads events with Redis Streams. Its
provider, `RedisStreamServiceProvider`, registers the transport under the name `redis`. The library
needs Redis 7 or later. Another system plugs in through its own driver: see
[writing a driver](/en/extend/driver).

```toml
laravel-archipelago-stream-transport-redis = "0.3"
```

## Settings

| Variable | Default | Role |
|---|---|---|
| `EVENT_STREAM_TRANSPORT_REDIS_URL` | empty | address of the Redis shared by all the services; without it, a service whose `EVENT_STREAM_TRANSPORT_DRIVER` is `redis` doesn't start |
| `EVENT_STREAM_TRANSPORT_REDIS_PREFIX` | `stream` | start of all the driver's keys |
| `EVENT_STREAM_TRANSPORT_REDIS_READ_SIZE` | 500 | entries asked for by each `XRANGE` of `read` (`stream:replay`, `stream:export`) and of `stream:skip` |

## Keys

Each key follows the same rule, from the widest to the most precise: `stream:{stream}`, then the
service, then what it keeps.

| Key | Type | Contents |
|---|---|---|
| `stream:{stream}` | stream | events |
| `stream:{stream}:{service}:reader` | lock | single reader |
| `stream:{stream}:{service}:failures` | index | failures |
| `stream:{stream}:{service}:failures:{event_id}:{handler}` | record | one failure |
| `stream:{stream}:{service}:retries` | stream | retries |
| `stream:{stream}:{service}:consumptions:{event_id}:{handler}` | marker, 7 days | successful handling |

`{stream}` is the stream's name, `{service}` the service's. In the stream, each service reads with its
own read group, named after it; it reads its retries with the same group. When its relays are in Redis,
`outbox` holds the `stream:{stream}:{service}:relay` key. All these keys, the relay's included, start
with the value of `EVENT_STREAM_TRANSPORT_REDIS_PREFIX`: `stream` by default. All the services sharing
a stream must have the same value.

## Reading

Reading is set for every driver, in [the configuration](/en/reference/configuration). The Redis driver
uses it this way:

| Variable | Default | At Redis |
|---|---|---|
| `EVENT_STREAM_CONSUMER_WAIT_TIME` | 5 s | `BLOCK` of `XREADGROUP`, on a separate connection; without an answer after twice that, the connection is considered lost |
| `EVENT_STREAM_CONSUMER_PULL_SIZE` | 50 | `COUNT` of each `XREADGROUP` and `XAUTOCLAIM`, and of the `XPENDING` of the single reader's takeover |
| `EVENT_STREAM_CONSUMER_TAKEOVER_TIME` | 60 s | several readers: `XAUTOCLAIM` delay, and silence after which a process with no event in progress leaves the group; single reader: lifetime of the reader key |
| `EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME` | 7 days | lifetime of the `consumptions:{event_id}:{handler}` key of a `handle_once` handling |

Each `stream:consume` process reads under the name `{service}:{uuid}`, drawn when it starts. Redis
notes under this name each event it gives it, until it is confirmed.

| Transport operation | At Redis |
|---|---|
| `pull` | `XAUTOCLAIM`, then `XREADGROUP` on the stream and the retries |
| `renew` | `XCLAIM` of what this process still holds |
| `acknowledge` | `XACK`; a retry is also erased |
| `release` | nothing: the entry stays with this process, read again first |
| `record_failure` | `HSET` of the record, `ZADD` in the index |
| `retry_failure` | record copied into the retries with `XADD`, then erased, in a single script |
| `was_handled`, `record_handled` | `EXISTS`, `SET … PX` |
| `read` | `XRANGE`, without taking anything; with `acknowledged`, up to the confirmed limit at most |
| `trim` | `XTRIM … MINID`, right after the older of `until` and the confirmed limit |

The transport computes a limit for each read group: the last position read if no event is waiting
for confirmation, or the position before the oldest waiting event. The stream's confirmed limit is the
oldest of these limits. Cleanup thus keeps the events still needed by at least one group.

Waiting for new events blocks the connection that carries it: the driver does it on a separate
connection, as Laravel Rust's Redis documentation asks, so as not to hold back the process's other
commands. If Redis stops answering, the consumer reports the error and tries reading again.
`EVENT_STREAM_CONSUMER_BACKOFF_TIMES` sets the waits between these tries: by default 2, 4, 8, 16, 32,
then 60 seconds. After the last delay of the list, the consumer reuses that delay on each failure.

## One reader or several

**Several readers** (the default): each process of the service reads at the same time, and Redis spreads
the events between them. Order isn't guaranteed between them. A process signals every
`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` that it still holds what it handles: another one doesn't take it
away, even during a long handling or a wait between two tries. If it dies, what it held is taken over
by another after `EVENT_STREAM_CONSUMER_TAKEOVER_TIME`.

**Single reader** (`EVENT_STREAM_CONSUMER_SINGLE_ACTIVE=true`): only one process of the service reads
at a time. It holds the `stream:{stream}:{service}:reader` key and extends it every
`EVENT_STREAM_CONSUMER_HEARTBEAT_TIME` while it lives; the others wait, and check at the same pace
whether the key has been freed. When it takes over, a process takes back everything the service had in
progress, then handles it from the oldest to the newest before the new events:

```
process notifications:7f3a: send_welcome fails on Ada's signup with block, then the process stops
process notifications:c21e: waits for the lock to expire (EVENT_STREAM_CONSUMER_TAKEOVER_TIME), takes over reading
  takes back the signups reserved for 7f3a, then reads the new signups
```

A clean stop gives the key back right away: the other process takes over without waiting.

## Guarantees

- **Each service reads all the events.** Redis keeps for each service, under its name, where it is in
  its reading.
- **A failed event comes back.** An event the service hasn't declared handled stays waiting and comes
  back to it.
- **Order holds with a single reader,** restarts included. With several readers, it isn't guaranteed.

Order only holds within a stream. By default all events go out on a single one.

After a failure, the course is set on the handler, on the stream, or by
`EVENT_STREAM_CONSUMER_ON_FAILURE`, shared by all the drivers: see
[the configuration](/en/reference/configuration).

| Value | Course |
|---|---|
| `block` | the handler is retried before the following events, after the waits |
| `skip` | it is given up for this event |
| `defer` | the failure is kept in `stream:{stream}:{service}:failures`, then retried on demand |

[A failing handler](/en/run/streams#a-failing-handler) details them.

Nothing is removed at write time: a service added later can read everything again, and you
[clean up the stream](/en/run/streams#scheduling) with a scheduled task.
