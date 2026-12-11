# The words used

| Word | Meaning |
|---|---|
| service | an application that owns part of the data |
| gateway | the only public entry point of the system |
| common | the code shared between the services |
| contract | the shared shape of a message, an event or a copy |
| message | the data of a call, such as the identifier sent to ask for permissions |
| client | the shared functions that send calls, such as `IamClient::grants` |
| event | a fact that a service announces |
| stream | the channel events travel on |
| envelope | the JSON that carries an event |
| copy | another service's rows, read-only |
| context | the values attached to a request, such as the visitor's language |
| transport | the component that sends and receives over HTTP, Redis or another system |
| driver | an implementation chosen by its name in the configuration |
| handler | a function that handles an event, such as `send_welcome` |
| publisher | the component that takes charge of sending an emitted event |
| consumer | the component that receives events and runs their handlers |
| outbox | the table where the publisher keeps an event before it is sent |
| inbox | the table where the consumer keeps a received event before it is handled |

The `Grants` contract defines the identifier to send and the list of permissions expected in return.
The `UserRegistered` contract defines the contents of a signup announcement. `UserShadow` defines the
fields of the copy of the users. The applications share these contracts, without sharing `iam`'s
models or controllers.

A driver can provide a transport, a publisher or a consumer. For example, `redis` chooses the event
transport; `outbox` chooses sending with storage before publishing; `inbox` chooses receiving with
storage before handling. These three choices answer different responsibilities.
