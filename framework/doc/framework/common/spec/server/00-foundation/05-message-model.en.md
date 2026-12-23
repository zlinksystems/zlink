---
title: "Message Model"
---

# Message Model

[Foundation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Previous: 04. Interaction Model](04-interaction-model.en.md) · [Next: 06. Framework API](06-framework-api.en.md)

> Defines the payload codec, `MessageContext`, global object reference JSON, and
> application metadata and ownership/size limits of the typed messages an
> Application sends and receives.

The framework envelope and its internal multipart encoding use the same wire schema
and golden fixtures across every language, and each language's service runtime
processes it on top of the raw transport. This format is never exposed to the
application.

## 1. Typed Messages

The application sends a message keyed by payload type and a registered handler. The
framework encodes the payload using the default typed JSON serializer and decodes it
into the receiving handler's argument type. The caller never registers a codec,
serializer registry, or encoder/decoder per message type.

A package that needs a separate wire format can use a framework-defined codec
extension. An extension is a host-level policy — it isn't passed repeatedly into a
business handler or individual send/request call. An API that handles raw bytes
directly is used only for transport inspection and codec extension implementation.

## 2. Message Kinds and Completion

The public interface that starts each interaction, and how its target is selected,
is owned by the [Interaction Model](04-interaction-model.en.md). This section defines the message *kind*. The one-way completion boundary is defined by
[Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary).

| Kind | Meaning | Completion |
|---|---|---|
| Send | A one-way message delivered once to a target handler | Follows the one-way completion boundary in [Submit and completion §4](../01-execution/01-submit-and-completion.en.md#4-one-way-submit--the-admission-boundary) |
| Request | A message where the target handler returns a reply or an error | Completes exactly once, with a reply, an error, a timeout, or a cancellation |
| [Logical Multicast](02-glossary.en.md#logical-multicast) | A message published to matching Spots at each MeshNode of the target ChannelName | Completes with no return data once source-local capacity is secured and publish begins; doesn't tally per-target counts for monitoring |
| [Classic Fanout](02-glossary.en.md#classic-fanout) publish | A message published to the subscribers of an independent fanout channel | Completes with no return data once the local publisher queue accepts it; doesn't confirm subscriber receipt |
| STREAM send/request | A one-way message or a reply-requiring message sent to a connected session | Follows the session sequence and lifecycle contract |

A request's reply correlation is owned by an operation ID issued by transport, or by
the [session sequence](02-glossary.en.md#session-sequence). Neither the packet name
nor application metadata is used as the reply matching key. A reply completes with
exactly one of a success payload or a framework error, and the same request can
never complete twice.

### Object Creation Requests

An object creation request is a manager-operation input distinct from a regular
send/request.

The framework encodes it with the typed codec into at most a 1 MiB
payload and records its immutable content reference and hash into a durable
creation intent before the placement reservation.

A factory receives the logical
key, ObjectGeneration, and creation attempt together, and must converge to the same
result even under at-least-once execution of the same attempt.

A logical instance
with an address and state that stays reachable at the same ID even when the
executing node changes is called a [Spot](02-glossary.en.md#spot). The state after
that Spot's creation and initialization finish, when it can receive application
messages, is called [Ready](02-glossary.en.md#ready).

A CAS loser never
sends the creation request as a regular message. The content reference is kept
until Ready commit or fenced failure cleanup finishes.

[ObjectGeneration](02-glossary.en.md#objectgeneration),
[AuthorityOwnerGeneration](02-glossary.en.md#authorityownergeneration) (the
value indicating the order in which the authority owner changed
within the same object incarnation), attempt, and the owner lease token are used
only for Store fencing and never included in the application message payload or
handler context.

## 3. MessageContext

A regular send/request and an Actor handler receive a common `MessageContext`. This
context provides the current message's nullable
[MeshName](02-glossary.en.md#meshname) — a name identifying one
[RouteMesh](02-glossary.en.md#routemesh) physical connection group — nullable
[ChannelName](02-glossary.en.md#channelname) — a name identifying the Channel scope
a message is sent to — PacketName, ContentType, immutable Metadata, and a nullable
CorrelationId stored as UTF-8 bytes verbatim. CorrelationId is null on a send and non-null on a request.

`receivedAt` is the UTC wall-clock time when Framework accepts the message submission. For a remote
message, Framework records it immediately after accepting the packet and before submitting it to an
Actor or Spot serial executor. For a local submission, Framework records the time it accepts the
submission. This value is not a monotonic clock and doesn't change while the message waits in a later
executor queue.

MeshName is non-null on RouteMesh and Spot/Actor dispatch, and null on
ClientServer/STREAM.

Connection cancellation isn't owned by a universal context — it's owned by each
language's handler argument or a Session-specific context.

[Node direct](02-glossary.en.md#node-direct) — sending by designating a MeshName and
target RID together — provides `RouteMessageContext`, Logical Multicast provides
`PublishMessageContext`, and STREAM dispatch provides `SessionMessageContext`, each
carrying that path's additional information.

There's no separate marker context per Send/Request/SpotActor. An Actor request's
context carries no reply metadata/compression option, and there's no separate reply
call either.

A handler filter receives a filter-specific context that carries both
the current `MessageContext` info and the public dispatch kind. This value only
distinguishes Node direct send/request, Channel send/request, and classic fanout. It
doesn't expose socket kind, endpoint, framework-internal owner classification, or a
dispatch descriptor. Dispatch kind isn't added to the Spot/Actor/Logical
Multicast/STREAM contexts, where a filter doesn't apply.

The Object lifecycle
Context and the current message's MessageContext are separate contracts.

## 4. Global Object Reference JSON

`ActorRef`'s and `SpotRef`'s typed JSON contract uses the same property names and
JSON types across every language. Every property is required, and property names
are case-sensitive. A duplicate property, `null`, an unknown property, and an
out-of-range generation are all rejected. Deserialization doesn't normalize the ID
or route string.

```json
{
  "actorId": "player-42",
  "objectGeneration": "17",
  "meshName": "game",
  "nodeRid": "game-node-0123456789abcdef0123456789abcdef"
}
```

```json
{
  "spotId": "room-42",
  "objectGeneration": "9",
  "meshName": "game",
  "nodeRid": "game-node-0123456789abcdef0123456789abcdef"
}
```

`actorId` and `spotId` are global logical IDs, and `meshName`/`nodeRid` are the
location snapshot at the time of lookup. `objectGeneration` is a decimal string
with no leading zero, from `"1"` to `"9223372036854775807"`. Numeric tokens, a
sign, a decimal point, and an exponent are not allowed.

## 5. The `framework-json-v1` Typed Payload Profile

The framework's default typed application payload uses the `framework-json-v1`
profile in every language. This profile is the public codec contract that lets an
application payload cross a language boundary and decode to the same value.

- A UTF-8 BOM is not allowed.
- Property names are case-sensitive.
- An enum is represented as a JSON string holding a name declared in the contract (case-sensitive). A JSON
  number, an undeclared name, and a string holding a numeric ordinal are rejected. A value with no declared
  name isn't encoded; encoding fails.
- Property order and insignificant whitespace carry no meaning.
- Duplicate properties and missing required properties are rejected.
- Unknown properties are ignored.
- `null` is allowed only for values the contract declares nullable. An application DTO property is
  required when it has no default. A nullable property is still rejected when missing, while an explicit
  `null` is accepted when the property is nullable. The DTO declares a default to allow omission.
- A signed or unsigned 64-bit integer is range-checked and represented as a decimal
  string with no leading zero.
- An integer of 32 bits or fewer is represented as a JSON number with no fraction.
- A floating-point value must be a finite JSON number.
- A byte sequence is RFC 4648 base64 with padding.
- Date, decimal, UUID, and language-specific custom types are not converted
  implicitly; they use the string or DTO specified by the contract.
- **A Protobuf message is not a value of this profile.** When the value encoded with this profile is a Protobuf message,
  or a field, list, map, or deeper level inside it holds one, encoding fails and the value isn't sent. This keeps Protobuf
  fields from disappearing without an error. It doesn't apply to a top-level Protobuf message that a Protobuf codec
  encodes.
  - A server send or request is recorded as [`encode_error`](../06-observability/03-message-flow-tracing.en.md) and the
    caller receives the failure. A reply returned by a handler ends with an error reply to the requester, as in
    [Handler Failure](04-interaction-model.en.md#10-handler-failure). A Stream Connector ends with `ValidationFailed`,
    its failure of the checks before sending.
  - The error message states that message's type, and that it must be sent as the message itself when it is inside
    another value, or with a Protobuf codec when it is the value itself.
  - Decoding fails as well when the type to decode is itself a Protobuf message type.
  - In C++, code that encodes or decodes with this profile a DTO that declares a field of a Protobuf message type in
    `dto_traits` fails to compile.
  - Node.js decides by instances of a [generated message class](06-framework-api.en.md#12-codec); an ordinary object of
    the same shape is encoded as an ordinary object.

| Language declaration | Required | Omission allowed | Nullable |
|---|---|---|---|
| C++ `dto_traits` | Every declared field. `std::optional<T>` permits null but does not change requiredness | Mark a field whose default-constructed DTO value is its default with `zlink::json::field(..., zlink::json::defaulted)` | A `std::optional<T>` field |
| C# | A constructor parameter without a default | A constructor parameter with a declared default | A reference marked with NRT `?`, or `Nullable<T>` |
| Java record | Every component | A component marked with `@ZLinkJsonOptional` | A reference component with an annotation named `Nullable` (JSpecify type-use, JSR 305 or Jakarta declaration). A primitive is never nullable |
| Kotlin | A primary-constructor property without a default | A property with a declared default | A type marked with `?` |
| TypeScript | A property without `?`; definite-assignment `!` is also required | A property with `?` | `{ type: 'nullable', value }` in the JSON schema registered for the packet. `?` only allows omission |

Requiredness and nullability are independent. A defaulted non-nullable property uses its default when
missing and rejects explicit `null`. A nullable property without a default accepts `null` and rejects
omission.

When an optional Java record component is omitted, a primitive component uses its Java default value
and a reference component receives `null`.

Where a specific framework DTO defines a stricter property set, that DTO contract
takes precedence. For example, the global object reference in
[§4](#4-global-object-reference-json) rejects unknown properties.

Changing property or enum names, unknown/required-property handling, nullability,
or numeric and byte representation is a breaking contract change because it changes
cross-language decoding of an existing payload. This revision also makes requiredness
explicit and is breaking because it changes how earlier payloads decode. The profile does
not apply to opaque state bytes returned by an Actor or Spot relocation adapter.

## 6. Application Metadata

Application metadata is a small key-value snapshot carried separately from the
business payload. Node direct, [ChannelName](02-glossary.en.md#channelname),
[Spot direct](02-glossary.en.md#spot-direct) (the delivery of a send or request to
a Spot by designating one global [Spot ID](02-glossary.en.md#spot-id)), Actor, and
STREAM send/request all use the same contract.

| Item | Contract |
|---|---|
| Key and value | UTF-8, and never contain NUL |
| Total size | At most 1024 bytes, measured by the single calculation in [Wire protocol §4](../02-channel-transport/06-wire-protocol.en.md#decode-validation-and-size-limits) (the sum of each entry's `ChannelHeader` field 13 encoding length) |
| Same key | The value most recently set on the outbound builder applies |
| Receiving | The handler context provides an unmodifiable [snapshot](02-glossary.en.md#snapshot) |
| Lifetime | Valid until the [handler turn](02-glossary.en.md#handler-turn) ends; the application copies a value if it needs to keep it |
| Malformed input | Treated as a protocol error, without calling the handler |
| Reserved key | A key beginning with `__zlink.` or `$zlink.` is reserved for the Framework (the prefix includes the dot; `zlink.x` and `__zlinkx` aren't reserved). It is left out of the receiving snapshot |
| Reply | Request metadata isn't auto-copied, and a regular reply provides no metadata setter |

A STREAM header may carry both Framework control values and application values. The Framework doesn't reject a
STREAM frame or remove a header key only because the key is reserved. Header keys the Framework uses, such as the
authentication ticket `$zlink.admission.ticket`, reach the control procedure that decides on them unchanged
([authentication admission](../04-session/03-authentication-admission.en.md)). The application metadata snapshot a
handler receives leaves out keys under either reserved prefix, and the same snapshot rule applies when application
metadata is relayed to another node. The control procedure owns the transfer of Framework control and handoff
metadata ([Session–Actor binding §5](../04-session/02-session-actor-binding.en.md#5-bind-and-relay)). Leaving a
reserved key out of the snapshot isn't a protocol error and doesn't stop handler invocation or message relay. No
trace, metric, or log records reserved key values or their removal.

Metadata's internal frame layout and encoding aren't part of the public contract.
The framework maintains the boundary between payload and metadata, and never makes
the application assemble or parse a frame, even on a path that needs relaying.

## 7. Delivery Rules

| Path | Metadata delivery |
|---|---|
| [Node direct](02-glossary.en.md#node-direct) and ChannelName | The source snapshot is delivered to the handler context of the selected [MeshNode](02-glossary.en.md#meshnode) |
| [Spot](02-glossary.en.md#spot) | Delivered to the application claim at the global Spot ID's current [Ready](02-glossary.en.md#ready) owner |
| [Logical Multicast](02-glossary.en.md#logical-multicast) | The same publish snapshot is delivered to each matching Spot handler |
| Actor | Delivered to the Actor handler context, without passing through a Spot callback |
| [STREAM session](02-glossary.en.md#stream-session) — the server-side execution unit kept alive from accepting one STREAM connection until it closes | Delivered to the session send/request context |
| Relay from a bound session to an Actor | Only keys allowed by the root metadata policy's session-to-actor allowlist are delivered |
| Relay from an Actor to a bound session | Only keys allowed by the root metadata policy's actor-to-session allowlist are delivered |

When the framework creates a new request, it doesn't auto-copy the original
metadata. It's included in the new outbound snapshot only if the caller explicitly
passed the current handler's metadata. Trace information that needs
auto-propagation is managed as a separate framework field by
[Message Flow Correlation](../06-observability/04-flow-correlation.en.md).

## 8. Ownership and Size Limits

The caller owns the outbound builder and payload until the submit call returns.
Once the framework accepts the submit, it keeps the needed payload/metadata
reference or a copy for the operation's lifetime. The caller is never made to
manage the lifetime of a transport buffer, native message pointer, or multipart
part.

The message context, metadata, and payload view passed to a handler are read-only
during the callback. The application doesn't dispose of them, and it copies
whatever value it needs to keep after the callback ends. The framework cleans up
the lifecycle of received payload storage, reply correlation, and the route
envelope together with callback completion.

The framework deserializes a typed payload at most once for each accepted message.
The message retains the value or failure produced by the first typed access, and
another access with either the same or a different type does not invoke the codec
again. If the retained value cannot be used as the newly requested type, the access
ends with the language's type mismatch result. If the first access failed, that
failure is delivered again. Obtaining a read-only raw view or explicitly asking for
a byte copy does not create this typed outcome.

The same ownership rule applies while an object creation is pending. So that
[Location Store](02-glossary.en.md#location-store) — the storage that holds each
Spot's current owner and lifecycle state so multiple nodes can check it together —
I/O and the [factory](02-glossary.en.md#factory) don't depend on the
caller's payload object or native buffer lifetime, the framework's service runtime
pins the immutable encoded payload in the content store. After Ready or fenced
failure, it releases, once, the payload storage owned by that attempt.

The payload's max size (by encoded size) follows the target transport's
[`MaxMessageSize`](02-glossary.en.md#maxmessagesize), the byte cap on the complete
transport message a listener can receive. This value is defined per transport by
the [Framework API](06-framework-api.en.md). If the whole message exceeds this
limit, no part of it is delivered, and the entire submit or receive fails.
Per-target submission and result aggregation for Logical Multicast are defined by
[Spot Messaging](../03-spot-actor/02-spot-messaging.en.md).

## 9. Verification Requirements

Using only `MessageContext`, `ActorRef`/`SpotRef` JSON, the application metadata
builder/context, and the completion values of submit/receive calls, the following
are verified. Each item maps to one test.

**Message Shape**

- `ActorRef`/`SpotRef` JSON requires `actorId`/`spotId`, `objectGeneration`,
  `meshName`, and `nodeRid` all together, and JSON carrying a duplicate property,
  `null`, an unknown property, or an out-of-range `objectGeneration` is rejected.
- A payload encoded with `framework-json-v1` rejects a UTF-8 BOM, a duplicate
  property, and a missing required property, and decodes while ignoring an unknown
  property.
- A value that holds a Protobuf message in a field, a list, a map, or a field two levels deep fails to encode and isn't
  delivered to the peer. This is the same for send, request, reply, and push, and when a reply fails, the requester
  receives an error reply. A top-level Protobuf message is delivered as it is with a Protobuf codec. C++ is checked by
  the compile failure.
- The same request never completes twice — the reply arrives exactly once, as
  either a success payload or a framework error.

**Metadata Limits**

- If the application metadata's total size, measured by the calculation in
  [Wire protocol §4](../02-channel-transport/06-wire-protocol.en.md#decode-validation-and-size-limits), exceeds 1024 bytes, it's treated as a protocol error
  without calling the handler.
- Setting the same key multiple times means only the value most recently set on
  the outbound builder arrives at the handler context.
- The metadata snapshot the handler receives is unmodifiable, and after the
  handler turn ends the value can't be read again unless it was copied.
- A reply doesn't auto-copy the original request metadata — only a value the
  caller explicitly passed appears in the new outbound snapshot.

**Ownership**

- The caller owns the outbound payload until the submit call returns, and after
  it returns the caller doesn't need to manage the buffer's lifetime.
- The message context, metadata, and payload view passed to the handler can't be
  kept after the callback ends — they must be copied during the callback if
  needed.
- Accessing the same message with typed access multiple times, whether with the
  same type or a different type, returns the same value (or the same failure)
  every time — the codec never runs again after the first access.

**Size Limits**

- If the whole encoded message exceeds the target transport's `MaxMessageSize`,
  the entire submit or receive fails — not just part of it fails to be delivered.

---

[Foundation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Previous: 04. Interaction Model](04-interaction-model.en.md) · [Next: 06. Framework API](06-framework-api.en.md)
