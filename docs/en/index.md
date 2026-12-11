# Laravel Archipelago

Laravel Archipelago provides the foundations for distributed services written with Laravel Rust to
communicate: exchanging calls and events, and keeping local copies of other services' data.

The package provides a signed HTTP transport for calls and a Redis Streams transport for events. A
transport is the component that carries requests or events between applications. The package's
interfaces let you write another transport without changing the calls, or the functions that answer
requests or handle events.

- **Calls on shared contracts.** A service asks another one with a shared message that defines the
  data of the request and the type of the expected answer. The provided HTTP transport signs the
  calls and receives requests in a dedicated process, with no route to write.
- **Events between services.** An event announces a fact that happened in a service. Other services
  can start their own work in reaction, without the emitting service knowing the recipients.
- **Events kept until they are sent.** The `outbox` sending component records the event in the same
  database transaction as the data it concerns. If the transaction is rolled back, the event isn't
  sent. Once the transaction commits, `outbox` starts sending and keeps the event in the database
  until the transport confirms it. If the process stops, the resume command `stream:publish` finds
  the events still waiting and resumes sending them.
- **Copies of another service's rows.** A service keeps in its database the columns it needs to
  filter and join, kept up to date by the owner's events.
- **Exchanges with other languages.** The JSON format of requests, answers and events is documented,
  to integrate services written in other languages.

## The example project

This documentation follows a single project, from start to finish: a gateway, an `iam` service that
owns the users, a `notifications` service that writes to them, and an `analytics` service that
computes signup statistics from its copy of the users.
[The example project](/en/understand/example).

## Installing

```toml
# services/iam/Cargo.toml, under [dependencies]
laravel-archipelago = { version = "0.3", features = ["database"] }
laravel-archipelago-rpc-http = "0.3"
laravel-archipelago-stream-transport-redis = "0.3"
laravel-archipelago-stream-publisher-outbox = "0.3"
common = { path = "../../common" }
```

| Library | Contents |
|---|---|
| `laravel-archipelago` | contracts, calls, events, copies |
| `laravel-archipelago-rpc-http` | calls over signed HTTP |
| `laravel-archipelago-stream-transport-redis` | events over Redis Streams |
| `laravel-archipelago-stream-publisher-outbox` | storing events before sending, and resuming sends |

The HTTP and Redis transports and stored sending are separate libraries. Install the libraries your
application uses. For a system other than Redis or HTTP, such as NATS, see
[writing a driver](/en/extend/driver). Next: [connecting a service](/en/understand/service).

## The patterns applied

- **Transactional outbox, optional.** The event is written in the same transaction as the data it
  announces, and can be sent again if it was lost between the commit and the send.
- **Protection against new deliveries.** The consumer, the component that receives events and runs
  the handlers, remembers successful handling. With `direct`, the `handle_once` marker asks for this
  record after the handler succeeds. With `inbox`, the consumer keeps received events in the
  database and commits the handling state with the handler's writes.
- **Copy through events.** The owner announces each change, and those that keep a copy apply it on
  their side.
- **Versioned contracts.** Each message and each event carries a version of its contents, to tell,
  for example, an old `id` field from its replacement `user_id`.
- **Circuit breaker.** A service that stops answering is put aside for a few seconds, instead of
  holding back everyone that calls it.

## What the package leaves to you

Code layout, models, controllers, response format and authentication remain yours. Your action
creates the user and emits `UserRegistered`; the publisher waits for the transaction to commit before
sending. A rolled-back signup is therefore not announced to the other applications. The gateway,
orchestration and deployment stay outside the package.
