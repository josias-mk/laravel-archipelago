# Calls over HTTP

`laravel-archipelago-rpc-http` sends a service's calls and serves an address for each message it
answers. It registers under the name `http`. Another system plugs in through its own driver: see
[writing a driver](/en/extend/driver).

```toml
laravel-archipelago-rpc-http = "0.3"
```

## Settings

| Variable | Default | Role |
|---|---|---|
| `RPC_SECRET` | required | signs each call |
| `RPC_HTTP_PATH` | `{service}/rpc/{version}/{message}` | a message's address |
| `RPC_HTTP_HOST` | the value of `SERVER_HOST` | address `rpc:serve` listens on |
| `RPC_HTTP_PORT` | empty | port required to start receiving with `rpc:serve` |
| `RPC_HTTP_SIGNATURE_TTL` | 30 s | largest accepted gap between the signed timestamp and the time of receipt |

`RPC_SECRET` and `RPC_HTTP_PATH` must be the same in all the services and in the gateway. The secret is
used to compute the signature; the recipient computes it again on the received timestamp, path,
contents and context. `RPC_HTTP_SIGNATURE_TTL` accepts the same gap in both directions, for clocks
slightly apart: with the 30 s default, a date earlier or later by more than 30 s is refused.

Waiting for an answer and putting aside a failing service are set for every driver, in
[the configuration](/en/reference/configuration) (`RPC_TIMEOUT`, `RPC_BREAKER_FAILURE_COUNT`,
`RPC_BREAKER_OPEN_TIME`).

## The internal call server

```
public client ──► usual HTTP server ──► application routes
signed call   ──► rpc:serve process ──► answer function
```

Receiving calls requires a separate process. Set `RPC_HTTP_PORT` to a non-zero port and run
`rpc:serve`. The web server always refuses call routes, even without this setting. An application that
only sends calls doesn't need to run `rpc:serve`.

The `RpcHttpServiceProvider` provider registers the `rpc:serve` command. The command prepares the
internal server itself; the service's entry point keeps `app::configure().run()`.

```shell
# Application HTTP server.
./iam
# Internal RPC server listening on RPC_HTTP_PORT.
./iam rpc:serve
```

The web server listens on `SERVER_HOST` and `SERVER_PORT`, Laravel Rust's settings; the call server
listens on `RPC_HTTP_HOST` and `RPC_HTTP_PORT`. To put calls on an internal network, give
`RPC_HTTP_HOST` the address of that network's interface, for example:

```ini
# services/iam/.env
SERVER_HOST=0.0.0.0
SERVER_PORT=8001
RPC_HTTP_HOST=10.0.0.5
RPC_HTTP_PORT=9001
```

Without `RPC_HTTP_HOST`, the call server listens on the same address as the web server. Access through
a restricted network also depends on how the machine or the container is connected to that network.

`rpc:serve` serves only the internal call route, from the application of the service running the
command, as Laravel Rust's `reverb:start` serves its own routes. The call server takes neither the
application routes nor their `/up` health check. Each signed call runs in this application, with its
answer functions and their dependencies. The HTTP provider adds no route to the application's web
server.

The command refuses to start without `RPC_HTTP_PORT`. Each call stays subject to the signature check.
Ctrl+C or `SIGTERM` stop the call server: it accepts no new connection and waits for the current calls
to end. The settings of Laravel Rust's web server, such as `SERVER_SHUTDOWN_TIMEOUT` or the connection
limit, don't apply to the call server. An internal error during an answer is recorded in the service's
log; the caller only gets its code.

Each received call opens an `rpc` log entry (message, version, path). When Laravel Rust traces (its
`opentelemetry` feature), this entry picks up the `traceparent` sent by the caller's HTTP client: the
call joins the trace of the original request. The package has no feature to enable for that.

Callers set `iam`'s address with the port of `rpc:serve`, not the web server's port. The
`RPC_HTTP_PATH` setting chooses the path of the messages the call server receives.

## A message's address

| Part | Where it comes from | For `Grants` |
|---|---|---|
| `{service}` | the message's `service` | `iam` |
| `{version}` | `version`, 1 by default | `1` |
| `{message}` | the structure's name, or `name` | `grants` |

## On the wire

```
POST {host}/iam/rpc/1/grants
Content-Type: application/json
X-Rpc-Timestamp: 1794050000            seconds since 1970
X-Rpc-Context:   {"call-id":"<a new UUID>","context.locale":"\"fr\""}
                                       the call's headers; context.* with PropagateContext
X-Rpc-Signature: hex(hmac_sha256(secret,
                     timestamp + "\n" + path + "\n" + body + "\n" + context))

{"payload": {"user_id": 42}}
```

`path` starts with `/`. The contents and the context are signed exactly as they are sent. Laravel
Rust's HTTP client also adds the `traceparent` HTTP header to each outgoing request; it isn't part of
`X-Rpc-Context`. Each `context.*` value is a JSON text: a client written in another language encodes it
as JSON to send it and decodes it to read it
([carrying the context](/en/talk/calls#carrying-the-context)).

| Answer | Meaning |
|---|---|
| 200 with `x-rpc-answer` | the value, as JSON |
| 404 with `x-rpc-answer` | nothing to answer |
| 200 or 404 without `x-rpc-answer` | answer from another server (web server, proxy, wrong port): an error that names the called address |
| 400 | unknown message or version |
| 403 | signature missing, expired or wrong; or call already received, with [`RetryGuard`](/en/talk/calls#refusing-a-call-already-received) |
| 422 | message refused by its rules |

The recipient adds the `x-rpc-answer: 1` header to each 200 or 404 answer it produces. A client written
in another language reads a value, or the absence of an answer, only when this header is present: a
call sent by mistake to `iam`'s web server gets a 404 without this header, which must not be read as
"unknown token".
