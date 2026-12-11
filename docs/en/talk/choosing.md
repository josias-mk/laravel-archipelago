# Call, event or copy?

By the end of this page, you know which of the three ways to use when a service needs another, and
what each one costs you.

The example's applications keep their own databases. To get Ada's permissions, announce her signup or
read her address, the package offers three means:

```
the answer now, to carry on                            ──►  a call
let others know that something happened                ──►  an event
read another service's rows next to your own           ──►  a copy
```

## A call

Use it to read a record or check a value when your code can't carry on without the answer. To allow
reading the statistics, `analytics`'s policy asks `iam` for Ada's permissions.

- Without a remembered answer, the call reads the permissions at `iam`. With a remembered answer, the
  following calls reuse that list until it expires or is erased by a change of roles.
- If `iam` is stopped and no answer is remembered, the permission request fails.
- The call isn't part of your transaction: if your code fails afterwards, what the other service did
  stays done.

[Calling another service](/en/talk/calls).

## An event

Use an event when your action doesn't wait for the result of the work started elsewhere. `iam`'s
signup action announces `UserRegistered`. The `send_welcome` function of `notifications` prepares the
welcome mail.

- The signup action doesn't wait for `send_welcome`. Adding an application that handles
  `UserRegistered` doesn't change this action.
- The handling can take place after the consumer restarts. With Redis Streams, each application
  resumes the events kept in the stream at its own read position.
- A failure of `send_welcome` doesn't cancel the signup already committed at `iam`.

[Publishing and handling events](/en/talk/events).

## A copy

Use a copy to list, filter, sort or join another application's data with your tables. To prepare the
welcome mail, `send_welcome` reads Ada's name and address in `notifications`'s local copy of the
users.

- Reading is a local query, which works even when the owner is stopped.
- The copy lags behind: by the time the announcement takes to be handled.
- Changes to users go through `iam`. The package then applies `iam`'s announcements to
  `notifications`'s local copy.

[Keeping a copy](/en/talk/copies).

## When two seem to fit

| Situation | Choice |
|---|---|
| a value that must be exact right now | call |
| a list with another service's columns | copy |
| work to start elsewhere | event |
| work whose result you need to know | call |
