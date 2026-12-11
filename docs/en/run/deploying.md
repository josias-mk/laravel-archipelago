# Deploying a service

By the end of this page, you know what must run for a service and what the deployment must guarantee,
whatever the tool.

## A service's processes

| Process | Command | When |
|---|---|---|
| HTTP server | `./notifications` | HTTP requests |
| internal call server | `./notifications rpc:serve` | answers to signed calls |
| sending resumption | `./notifications stream:publish` | `outbox` sending |
| event handling | `./notifications stream:consume` | received events |
| queued mail handling | `./notifications queue:work` | queued mails |
| scheduling | `./notifications schedule:run` | every minute |

Migrations run before startup: `./notifications migrate --force`.

## What the services must have in common

- **`RPC_SECRET`**: a service with another secret sees all its calls refused.
- **`GATEWAY_SECRET`**: the gateway signs, the services check.
- **`EVENT_STREAM_TRANSPORT_REDIS_URL`**: the stream travels there.
- **`RPC_CACHE_URL`**: a data owner erases there the answers the others remember.

## What must stay separate

- **Each service's database.** Two services on the same database end up reading each other's tables.
- **The Redis database of the queues.** Queue keys have no application prefix: give each service a
  `REDIS_DB` different from the shared Redis one.

## Network

- Only the gateway is exposed to the public.
- The `/{service}/rpc/…` addresses never go through it.
- Run `rpc:serve` to receive signed calls, on the port set by `RPC_HTTP_PORT`. The web server always
  refuses internal calls; the call server refuses application routes. Restrict access to the call port
  to the internal network ([server configuration](/en/reference/rpc-http#the-internal-call-server)).
- In production, allow the internal host names ([see](/en/talk/calls#in-production)).

## Several instances

- Routing to the instances belongs to your gateway or your network infrastructure. The package provides
  no HTTP request load balancer.
- If a service enables [`RetryGuard`](/en/talk/calls#refusing-a-call-already-received), set
  `CACHE_STORE` to `redis` or `database`. Otherwise each instance keeps the calls already received to
  itself, and a copied call can be replayed on another one.
- If you run `stream:consume` on several instances of a service, what happens depends on the server
  that carries the events (Redis, NATS…). With Redis, events are spread between the instances, and the
  order is no longer guaranteed ([Redis event streams](/en/reference/stream-redis#guarantees)).

## Stopping

On `SIGTERM`, the `stream:consume` command receives a stop request and lets the current handling
finish. Set your process manager's stop delay to cover the duration of this handling before it sends a
forced stop signal. This delay depends on the work done by your application's handlers, the functions
that handle received events.

## Deployment order

| Change | Deploy first |
|---|---|
| new version of a message | the service that answers |
| new version of an event | the services that listen |
| new service that keeps a copy | it, then `shadows:want` |
