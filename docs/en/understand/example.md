# The example project

By the end of this page, you know the project the whole documentation builds: its four applications,
what they say to each other, and where their code lives.

The code is in the repository's `examples/` folder. The following pages show the files of each
application and the related tests.

## What travels

The following diagrams show the exchanges between applications. The pages about calls, events and
copies then detail the functions and transports responsible for each exchange.

### Logging in

Ada sends her address and password to the gateway, which passes them to `iam`. `iam` returns a
token. The gateway removes the service name from the address: `/iam/api/v1/login` becomes
`/api/v1/login` at `iam`. Registration (`POST /iam/api/v1/register`) follows the same path, without
a token.

```
          client                   gateway                      iam
             │                         │                         │
             │───────── login ────────►│                         │
             │                         │───────── login ────────►│
             │                         │◄──────── token ─────────│
             │◄──────── token ─────────│                         │
             │                         │                         │
```

### Calling `analytics` with the token

The gateway's authentication plugin asks `iam` which user owns the token. The plugin then signs the
`X-Identity` header passed to `analytics`. The statistics read policy asks `iam` for Ada's
permissions before allowing the answer.

```
       client              gateway               iam              analytics
          │                   │                   │                   │
          │─── GET + token ──►│                   │                   │
          │                   │─ FindUserByToken ►│                   │
          │                   │◄────── 42 ────────│                   │
          │                   │────────── GET + X-Identity ──────────►│
          │                   │                   │◄── Grants(42) ────│
          │                   │                   │─── permissions ──►│
          │                   │◄──────────── 200 or 403 ──────────────│
          │◄── 200 or 403 ────│                   │                   │
          │                   │                   │                   │
```

### A signup

`iam`'s signup action writes the user and emits `UserRegistered` in the same transaction. In
`notifications`, `send_welcome` queues the welcome mail. The `analytics:compute` command computes
signups per hour from the creation dates of the users copy.

```
         iam               stream           notifications         analytics
          │                   │                   │                   │
          │─ UserRegistered ─►│                   │                   │
          │                   │─ UserRegistered ─►│                   │
          │                   │                   │                   │
```

### A changed user

When the `User` model changes at `iam`, the package announces the new values of the shared fields.
The copy handling applies this announcement to the local table of `notifications` and `analytics`.

```
         iam               stream           notifications         analytics
          │                   │                   │                   │
          │───── changed ────►│                   │                   │
          │                   │── copy updated ──►│                   │
          │                   │──────────── copy updated ────────────►│
          │                   │                   │                   │
```

## Who does what

| Application | Own data | Calls sent | Events handled |
|---|---|---|---|
| gateway | none | `FindUserByToken` | none |
| `iam` | users, roles, tokens | none | no business event |
| `notifications` | notifications | none | `UserRegistered` |
| `analytics` | statistics | `Grants` | no business event |

`notifications` and `analytics` also keep the copy of the users. The package handles the
announcements this copy needs in each application.

The gateway is the only entry point. It checks the client's token once, then passes each service an
`X-Identity` header that it signs. The services never read the token, and the call addresses aren't
exposed to the public.

The gateway isn't part of the package. In the example, it's Traefik with a Go module, which speaks
[the same format](/en/talk/other-languages) as the services; another application or another plugin,
in Node for example, would do the same.

## The repository

```
common/                  a single Rust library
└── src/
    ├── foundation/      what every service uses
    ├── iam/             what iam publishes
    └── notifications/   what notifications publishes
services/
├── iam/
├── notifications/
└── analytics/
gateway/
```

Each service is a Laravel Rust application, with its own deployment. What they share is in
[`common`](/en/talk/common).

## Where each part is shown

| What you want to see | Page |
|---|---|
| connecting a service | [Connecting a service](/en/understand/service) |
| `analytics` asks `iam` | [Calls](/en/talk/calls) |
| `iam` announces a signup | [Events](/en/talk/events) |
| `notifications` writes to the new user | [Copies](/en/talk/copies) |
| the gateway calls `iam` | [Other languages](/en/talk/other-languages) |
