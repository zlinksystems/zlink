[한국어](02-messaging.ko.md) | English

[Reference index](README.en.md)

# 02. Messaging

This category covers message ownership, the receive envelope types (`Received`, `TopicMessage`,
`SubscriptionEvent`), and the shared send/request/reply operation-builder family every socket
type's entry point returns. The exact signatures are owned by
[`contracts/messaging/`](../../../../bindings/rust/src/contracts/messaging/).

---

## `Message`

Owns one native zlink frame — the unit every send, request, reply, and receive API moves.

```rust
let empty = Message::new()?;
let sized = Message::with_size(4096)?;
let copy: Message = "payload".try_into()?;
```

**Options.** Constructors and conversions all return `Result<Self, ConfigError>`, copying the
input where applicable.

| Member | Meaning |
| --- | --- |
| `Message::new()` | empty |
| `Message::with_size(size: usize)` / `Message::allocate(size)` | writable, uninitialized storage; `allocate` is an alias for `with_size` |
| `Message::try_from<T: AsRef<[u8]>>(data)` / `TryFrom<&[u8]>` / `TryFrom<Vec<u8>>` / `TryFrom<&str>` | copies the input into message-owned storage |
| `as_bytes()` / `data_mut()` | read-only / writable byte-slice views backed by this instance's storage |
| `size()` | payload length in bytes |
| `is_empty()` | whether `size()` is zero |
| `as_str() -> Result<&str, std::str::Utf8Error>` | payload decoded as UTF-8 |
| `to_vec()` | copy of the payload as `Vec<u8>` |
| `copy_to(&mut [u8]) -> Result<usize, ConfigError>` | copies the payload into a caller-provided slice; errors if the destination is too small — no `try_copy_to` non-erroring variant exists here, unlike other languages |
| `ref_count()` | native reference count, diagnostic only |
| `try_clone() -> Result<Self, ConfigError>` | independent payload copy |

**Completion result.** Every member is synchronous. `Message` implements `Drop`, releasing native
storage automatically; sending a message transfers its native frame to the socket (consuming it in
the builder chain — see the operation-builder shape below), after which reading its payload is no
longer meaningful.

**When to use.** Use `Message::with_size`/`allocate` or a `TryFrom`/`try_from` conversion to build
an outbound payload. Use `try_clone()` when an independent copy is needed rather than moving
ownership. `copy_to` returning `Result` (rather than a `bool`-returning `try_copy_to`) means the
caller must handle the `ConfigError` case explicitly when the destination might be undersized.

---

## `Received`

A received message envelope: its routing metadata and message parts. Owns its parts until dropped
or `close`d; reuse one instance across `recv` calls to avoid a per-receive allocation.

```rust
let mut received = Received::empty();
if dealer.recv(&mut received, RecvFlags::NONE)? {
    if received.reply_token().is_some() {
        received.reply().message(Message::try_from("ok")?).submit()?;
    }
}
```

**Options.** `Received::empty()` is the only public constructor, for caller-provided reusable
storage.

| Member | Meaning |
| --- | --- |
| `is_single_part()` | whether `parts()` has exactly one element |
| `routing_id()` | `Option<&RoutingId>`, present when the receive path provides one |
| `reply_token()` | `Option<ReplyToken>`, an opaque socket-owned one-shot capability present when replyable |
| `parts()` | `&[Message]`, every message part this envelope holds |
| `first_part() -> Result<&Message, RecvError>` | the first part, without transferring ownership |
| `single_part_or_throw()` | consumes `self` and returns `Result<Message, RecvError>`; an `InvalidState` error unless there is exactly one part (including an empty result) |
| `into_parts() -> Vec<Message>` | consumes `self`, transferring ownership of every part |
| `close(self) -> Result<(), CloseError>` | consumes `self`, closes every owned part |
| `reply()` | starts the shared `ReplyOp<Empty>` builder; valid only when an opaque reply token is present |
| `send() -> SendOp<Empty, Targeted>` | starts a send builder addressed to this envelope's source route |

**Completion result.** All members are synchronous. Several methods (`single_part_or_throw`, `into_parts`,
`close`) take `self` by value, consuming the envelope — Rust's ownership system enforces at compile
time that a consumed `Received` cannot be reused, unlike languages where reuse-after-consume is
only a runtime contract.

**When to use.** Reuse one `Received` across a receive loop (via `&mut`) rather than constructing a
new one per message. Use `first_part()` for a non-consuming peek, `single_part_or_throw()`/`into_parts()`
when the envelope itself is no longer needed and its parts should be moved out.

---

## `TopicMessage`

A received publish: its topic, source routing id, and message parts. Owns its parts until dropped
or `close`d.

```rust
let mut published = TopicMessage::empty();
if sub.subscribe(&mut published, RecvFlags::NONE)? {
    let topic = published.topic();
}
```

**Options.** `TopicMessage::empty()` is the only public constructor. Instance members mirror
`Received`'s shape.

| Member | Meaning |
| --- | --- |
| `is_single_part()` | whether `parts()` has exactly one element |
| `topic() -> &str` | the topic this publish was sent on |
| `routing_id()` | `Option<&RoutingId>`, the publisher's routing id, present when the receive path provides one |
| `parts()` | `&[Message]`, every message part this publish holds |
| `first_part()` / `single_part_or_throw()` / `into_parts()` / `close(self)` | same shape as `Received` |

**Completion result.** Synchronous; the same consuming-vs-non-consuming member split as `Received`.

**When to use.** Reuse one instance across a subscribe-receive loop the same way as `Received`.

---

## `SubscriptionEvent`

Reports one subscriber's subscribe or unsubscribe, as observed by an XPUB socket.

```rust
let mut evt = SubscriptionEvent::empty();
if xpub.receive_subscription_event(&mut evt, RecvFlags::NONE)? { /* ... */ }
```

**Options.** `SubscriptionEvent::empty()` is the only public constructor.

| Member | Meaning |
| --- | --- |
| `routing_id()` | `Option<&RoutingId>`, the subscriber's routing id, present when the receive path provides one |
| `topic() -> &str` | the topic that was subscribed or unsubscribed |
| `is_subscribed() -> bool` | `true` for a subscribe, `false` for an unsubscribe |

**Completion result.** Synchronous; no `close()` — this type owns no native resources of its own.

**When to use.** Use on an XPUB socket's subscription-event receive path (Sockets category) to
observe subscriber churn.

---

## `SendResult`

The outcome of a non-blocking send, as a small standalone enum.

**Options.**

| Member | Meaning |
| --- | --- |
| `Sent` | the send completed immediately |
| `Backpressured` | the send would have blocked |
| `NotReady` | the destination is not yet ready to accept a send |
| `is_sent() -> bool` | convenience shorthand for `matches!(self, SendResult::Sent)` |

**Completion result.** N/A — a plain value type, not itself returned by any entry point documented
in this reference tier; it exists as a public type in this category's source, distinct from the
the terminal results returned by the current builder paths below.

**When to use.** Not directly produced by the builder-based send path documented here — see the
Sockets category for whether any lower-level entry point returns this type.

---

## Send / request / reply operation-builder shape

Socket methods `send`, `publish`, `request`, and `reply` return builders for adding and submitting
message parts. The zero-sized types `Empty` and `Ready` represent the builder's stages. The first
`.message()` call moves the builder from `Empty` to `Ready`, where the submit methods are available.

In `SendOp<State, Target>`, `Target` determines how the builder stores its destination. PAIR and
DEALER use the default type `Untargeted` and return `SendOp<Empty>`. ROUTER, STREAM, and
`Received::send()` return `SendOp<Empty, Targeted>`, which stores a `RoutingId`.
Calling `.message()` preserves `Target`. `Untargeted` and `Targeted` are the only
`SendTarget` types: the trait is sealed and the markers have no public constructor.

```rust
dealer.send().message(part1).message(part2).submit()?.admitted.await?;

let reply = dealer.request()
    .message(Message::try_from("payload")?)
    .timeout(Duration::from_secs(5))
    .submit()?.reply.await?;

received.reply().message(Message::try_from("ok")?).submit()?;
```

**Options.**

| Stage | Member | Meaning |
| --- | --- | --- |
| `SendOp<Empty, Target>` | `.message(self, Message) -> SendOp<Ready, Target>` | adds the first part and returns the next-stage builder |
| `SendOp<Ready, Target>` | `.message(...)` / `.submit() -> Result<SendSubmission, SubmitError>` / `.submit_sync() -> Result<(), SubmitError>` | adds more parts or submits asynchronously or synchronously |
| `PublishOp<Empty>` → `PublishOp<Ready>` | `.message(...)` / `.flags(self, SendFlags) -> Self` / `.submit(self) -> Result<(), SubmitError>` | PUB/XPUB only; synchronous because PUB is lossy and never waits at a HWM |
| `RequestOp<Empty>` → `RequestOp<Ready>` | `.message(...)` / `.timeout(...)` / `.submit()` / `.submit_sync()` | awaitable or blocking terminal returning caller-owned reply messages |
| `ReplyOp<Empty>` → `ReplyOp<Ready>` | `.message(...)` / `.submit(self) -> Result<(), SubmitError>` | synchronous flag-free reply terminal |

**Completion result.** `SendOp::submit()` returns a `SendSubmission` containing the initial submit
result and an `admitted` future that resolves to `Result<(), SubmitError>`. `submit_sync()` blocks
the calling thread until Core returns the send admission result.
`RequestOp::submit()` returns a Future and `submit_sync()` blocks, both yielding caller-owned reply
messages or `ZlinkError`. `PublishOp::submit()` and `ReplyOp::submit()` are synchronous. Dropping an
in-flight Future detaches that waiter; it does not cancel an operation already accepted by Core,
and the socket completion owner still drains the late terminal. Every builder consumes its
accumulated `Message` parts on a successful submit only.

**When to use.** Prefer the Future terminal in async code and use `submit_sync()` only when the
calling thread may block. Use `Received::reply()`/`send()` rather than reconstructing the
destination route by hand.

---

See [`contracts/messaging/`](../../../../bindings/rust/src/contracts/messaging/) and the
[Rust binding spec](../../spec/rust/README.en.md) for the full rationale.
