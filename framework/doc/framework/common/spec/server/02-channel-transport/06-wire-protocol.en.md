---
title: "Service Wire Protocol"
---

# Service Wire Protocol

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 05. Transport Liveness](05-transport-liveness.en.md) · [Next: 07. Service Wire Protobuf Schema](07-service-wire-schema.en.md)

> **What this chapter answers** — the byte format and command list exchanged between nodes.
>
> **Contract owner** — `framework/runtime/wire/schema/service-wire-v1.proto` is the sole
> normative authority that fixes command IDs, message layout, field numbers and types, and enum
> values. The record layout other implementations depend on for interoperability (what goes
> where in the record) and the size limits are **contract description** in this chapter — when it
> diverges from the `.proto`, this chapter is corrected to match the `.proto`. The byte
> representation of a field is fixed by standard protobuf, so this chapter does not write it.
> The procedure that reads and builds those messages (which function reuses a message, how many
> times it parses) is **implementation description** — it follows the `.proto` when the `.proto`
> changes. This chapter does not attach a separate decision/discretion label to every
> sentence, because every command and field rule is a contract the `.proto` owns.
>
> **Related contracts** — [Layer Boundaries and Identifiers](../00-foundation/08-layering.en.md) ·
> [Location runtime](../05-location-relocation/01-location-runtime.en.md) ·
> [Transport Liveness](05-transport-liveness.en.md) ·
> [Relocation Handoff State Transitions](../05-location-relocation/04-relocation-flow.en.md)

| Section | Covers |
|---|---|
| [1. Schema And Generation Boundary](#1-schema-and-generation-boundary) | Normative `.proto` authority, what generated code owns, format ownership by layer, `.proto` writing rules, validator, and Location Store authority keys (moved to the storage-format chapter) |
| [2. Record Framing And Decode](#2-record-framing-and-decode) | Record layout (kind, head length, head and payload in one part), post-parse validation, payload size limits |
| [3. Command Space](#3-command-space) | The list of 53 commands and their roles, Message Follow and session-replacement notifications |
| [4. Admission And Connection Fence](#4-admission-and-connection-fence) | The RouteMesh hello/admit/reject procedure, DescriptorRevision ordering, ClientServer direction |
| [5. Service Liveness](#5-service-liveness) | The livenessProbe/Ack cycle, the Classic fanout beacon, subscriber-ready determination |
| [6. Typed Application Message JSON](#6-typed-application-message-json) | The `framework-json-v1` profile rules |
| [7. Durable Authority And Explicit Creation](#7-durable-authority-and-explicit-creation) | Generation separation, the creation record, factory failure handling |
| [8. Instance Spot Cold Activation](#8-instance-spot-cold-activation) | The Missing+Instance intent envelope, command 39 route, User Spot terminal service operations |
| [9. Maintenance Capture And Relocation Envelope](#9-maintenance-capture-and-relocation-envelope) | The Retiring seal, the byte reservation gate, relocation envelope encoding |
| [10. Relocation, Actor Membership, And Ready](#10-relocation-actor-membership-and-ready) | The authority phase state machine, aggregate relocation commit, the moment of Ready |
| [11. Request Terminal Identity](#11-request-terminal-identity) | OperationId/ReplyRouteId, terminal completion tracking, root replacement |
| [12. Verification Requirements](#12-verification-requirements) | The observable results confirmed by the generated-output comparison, the validator, and golden fixtures (byte equality) |

> §7-§11 cover durable authority, command 39 of Instance Spot cold activation, the relocation manifest/CAS,
> membership and Ready, and terminal identity. Because this content directly overlaps the
> 05-location-relocation and 03-spot-actor topics, whether to relocate it is decided again
> when those topics are rewritten. This chapter performs only sentence-level cleanup and
> does not move any section.

## 1. Schema and Generation Boundary

### Normative Generation Authority

`framework/runtime/wire/schema/service-wire-v1.proto` is the sole normative
wire authority for the Framework service wire. It fixes command IDs, message layout, field
numbers and types, enum values, presence, and durable bodies; field bounds and semantic
constraints are owned by the generated validator
([07 §8](07-service-wire-schema.en.md#8-the-generated-validator)). The message classes and
serialization code of C++/.NET/JVM/Node.js are produced from that file by the standard
protobuf generator, and no handwritten encode/decode path exists. New or changed wire messages
MUST go through generation.

Consequently, a wire divergence is possible only through a reviewed `.proto`
change. A runtime must not fork a message, add a local compatibility encoding, or
reinterpret a field in source. The generated-output comparison check and the golden fixtures
are the cross-language conformance mechanism: every codec generated in the four languages produces
the same bytes from the same value ([07 §12](07-service-wire-schema.en.md#12-verification-requirements))
and the same validator result from the same input.

The channel envelope header's normative source is `framework/runtime/wire/schema/channel-header-v1.proto`, not
the service-wire `.proto`. Each runtime's header codec is generated from that `.proto` by the official protobuf
generator, and no handwritten encode/decode path exists. Header value validation and format-change rules are
owned by [ClientServer Channel §5.3](03-client-server-channel.en.md#53-application-record-contract).

### Generated Code Ownership and Module Boundary

All four runtimes follow the same rules for what generated code does and how it connects to the Runtime.

- **Code generated from the `.proto` only serializes and parses messages, defines constants, and runs the validator checks the `.proto` defines.** The Runtime owns Message ownership, relocation state calculation, and completion and cancellation decisions. If generated code held such decisions, wire behavior could change in one more place without a `.proto` change.
- **The Runtime calls generated code, and generated code does not reference Runtime types.** The dependency runs one way, from the Runtime to generated code. The Runtime owns the conversion between its own types and the generated types. If generated code depended on Runtime types, it could not be built on its own.
- **Generated types do not appear in the application public API.** This keeps applications from being tied to wire format changes.
- **Each language places generated code in a unit that is built separately from the Runtime.** The unit holds only files generated from the `.proto` and no handwritten code. This lets the build confirm that generated code does not depend on the Runtime. The shape of the unit and the visibility of the types inside it are left to each implementation. The generated-output comparison check above confirms that no generated file was edited by hand.
- **Handwritten codecs and checked-in codec tables are deleted in the same change in all four languages.** They are not kept as a transitional path. Keeping the old path leaves two places that produce the same bytes, so only one of them may get fixed.

Golden fixtures are the reference files that confirm every language produces the same bytes and results.

- **A golden fixture fixes only bytes and their parse and validator results (normal values and failures).** The bytes the four languages encode from the same value must equal the golden byte for byte, and if even one language differs, that is a defect in that language's implementation and is not relaxed to a decoded-value comparison. Which value the Runtime picks at which moment is confirmed by the spec that owns that behavior and by each runtime's tests.
- **When fixing a wire defect where the bytes or the parse and validator result are wrong, first add an input to the golden fixture that fails on the implementation before the fix.** If the existing inputs passed even before the fix, the tests cannot catch the same defect if it returns. If an existing input already caught the defect, no new input is needed.

### Repository Boundary and Version Pinning

The `zlink-wire` repository owns the canonical wire and its generated output, and each language Runtime references a generated module of that repository.

- **The service wire `.proto`, the golden fixtures, and the per-language generator settings are owned by the `zlink-wire` repository, and the Runtime repository holds no copy.** With the normative files in two places, only one place might change and the four languages could follow different bytes.
- **The per-language generated module, that is, the unit built separately from the Runtime above, is owned by the `zlink-wire` repository, and the Runtime side holds it as a dependency reference.** If the Runtime repository held a copy of a generated module, a hand edit to that copy would escape the comparison check.
- **Each language Runtime references only the generated module pinned to a version tag of `zlink-wire`.** Referencing a branch or a path would let a Runtime build accept a `.proto` change without review. To change the wire, the `.proto` change is reviewed in `zlink-wire`, a new tag is made, and the Runtime raises its reference to that tag. If the pinned tag is moved to point at a different commit, the Runtime build fails.
- **The generated-output comparison check and the `.proto` check run in the checks of `zlink-wire`.** Keeping the generator and its generated files in one repository lets the check find a hand-edited generated file at the point of the change.
- **The per-language codec tests in the Runtime repository read the golden fixtures of the pinned tag and confirm the same bytes and results.** Because these tests confirm each codec's conformance, the cross-language tests confirm behavior such as relocation order and reply arrival, not the format.

### Normative Format by Layer

| Layer | Normative format | Owner and interpretation |
|---|---|---|
| Location Store records | Canonical JSON envelope | [Location runtime §2.4](../05-location-relocation/01-location-runtime.en.md) defines the JSON record's byte layout precisely; the provider treats it as opaque bytes. |
| ClientServer application records | protobuf `ChannelHeader` channel envelope | The one-directional service boundary where a Client starts a send/request and a Server runs the handler and reply, the [ClientServer Channel](../00-foundation/02-glossary.en.md#clientserver-channel) ([details](03-client-server-channel.en.md)), owns this envelope's application-record contract, its value validation, and its semantics. |
| Internal mesh commands and relocation direct-transfer stream | `service-wire-v1.proto` protobuf messages | The standard-generated messages own command records; `relocation-envelope-v2` is the record sequence of [07 §11](07-service-wire-schema.en.md#11-relocation-logical-stream). |
| Durable envelope | The `authority-payload-v1` (`ZLAU`) envelope (magic, format version, CRC-32C) | Bytes that remain in storage. [07 §10](07-service-wire-schema.en.md#10-durable-envelope) owns it. |
| Application payload bytes | Opaque, application-owned bytes | The Framework validates only the payload boundary and does not assign business meaning to the bytes. |

### `.proto` Writing Rules

The generator input is the current `.proto`, not a per-language inferred model.
The package and version, field numbers, integer types, presence, enums, the validator's
ownership scope, the handling of invalid input, the durable envelope, and the relocation logical
stream are owned by [07. Service Wire Protobuf Schema](07-service-wire-schema.en.md). This chapter does
not restate them. Where a message is not yet expressed in the `.proto`, no private syntax or
handwritten codec exception is introduced — the `.proto` is extended and the validator is brought up to it.

### Validator

Generators and fixture builders check the `.proto` and the validator rule list before producing a file.
The command is set by the `zlink-wire` check procedure. The build stops if the `.proto` and golden
fixtures diverge, or if the check finds a duplicate number, a missing field comment, or a mismatch
between an integer type and its value kind (a `fixed` field that is not random or a hash).

`Hello.wire_major` is `2` and the required capability is `framework-service-v15`. The roles of the two values and
where they are checked are set by [07 §2](07-service-wire-schema.en.md#2-package-and-version) and
[4. Admission and Connection Fence](#4-admission-and-connection-fence).

### Location Store Authority Key Format

This format is a storage format of the Location Store, not a service wire format, and
[09. JSON Storage Formats](../05-location-relocation/09-json-storage-formats.en.md#1-location-store-authority-key-format) owns it.

## 2. Record Framing and Decode

### Record Layout

A ROUTER routing identity is the transport envelope the raw binding consumes; the service codec does
not copy it into the application bytes. **One Framework record is one Core message part.** Service
records and ClientServer application records ([ClientServer Channel §5.3](03-client-server-channel.en.md#53-application-record-contract))
use the same layout — this layout is contract description that other implementations depend on verbatim
for interoperability, and the procedure that produces the head bytes is implementation description owned
by the standard protobuf generator and the generated validator.

```text
+--------+-------------------+------------------------+--------------------------------+
| kind   | head length       | head                   | application payload            |
| 1 byte | 4 byte big-endian | protobuf, head length  | remaining bytes, serializer raw|
+--------+-------------------+------------------------+--------------------------------+
```

| kind | head | Used for |
|---|---|---|
| `0x01` | `ServiceRecord` | RouteMesh service-wire records. Not used on a ClientServer connection |
| `0x02` | `ChannelHeader` (`channel-header-v1.proto`, [§1](#1-schema-and-generation-boundary)) | ClientServer application records |

- **A record is one part.** Except for the connection probe described below, a Core message with two or more parts, a message shorter than 5 bytes, a kind
  not in the table above, or a head length that runs past the end of the message is a parse failure and a
  protocol error. A node that sends the layout from before this change (head and payload as separate
  frames) is rejected by this rule from its first record, `hello`.
- **The bytes after the head are the application payload.** The payload is not placed inside the head, so
  that a large typed payload is not copied into the head. For a service record the packet name and content
  type are carried by the command message's `payload_descriptor` field (`PayloadDescriptor`) in the head.
  When that field is present the bytes after the head are the payload and may be 0 bytes; when it is
  absent the bytes after the head must be 0 bytes (validator rule `payload-descriptor-frame`). Whether a
  command allows a payload (`forbidden`, `optional`, `required`) is fixed by the `.proto`, and the
  validator checks it against the presence of the descriptor. The payload of a ClientServer application
  record is all bytes after the head and is always present (it may be 0 bytes).
- **Why one part:** it does the per-record Core admission, pipe write and codec work once. Adding a fixed 96-byte
  header as a second part alone cost binding request -24 pp / send -21 pp in the same run (ws1, 2026-12-18,
  #56 a56lad L0→L1). Measuring the same C++ Framework
  binary alternately with one part and two parts in one run (8 cells, ws1 at 3.0 GHz, cpuset 8-15,24-31), one
  part led in all 4 pairs: against one-part binding, send median +13.90 pp (+7.97 to +14.54) and request
  +8.41 pp (+6.55 to +8.85) (#56 v56wire). User decision 2026-12-18.
- **The head length is a fixed 4 bytes.** A sender that writes the payload first and fills the head and
  length in front of it needs the length field size fixed in advance. This chapter sets no numeric head
  limit (see "Decode Validation and Size Limits" below), so the length field is 4 bytes rather than 3 and does
  not become a limit of its own.

The head is a single `ServiceRecord` message. The command (command ID and command body) and the metadata
are together in the head. Metadata is the `MetadataFrame` field of the command message, and metadata is
present when the field is present. No magic, major, or flags byte follows the kind. The wire version is
checked in exactly one place, `wire_major` in `hello`
([4. Admission and Connection Fence](#4-admission-and-connection-fence)).

The fields and numbers of the command body that follows are fixed by the `.proto` messages
([07 §3](07-service-wire-schema.en.md#3-message-layout)). What the flag byte used to carry is now carried by the following.

- Whether metadata is present: the existence of the command message's `MetadataFrame` field.
- Whether a bound-session tail is present: the existence of the `bound_session_tail` message. There is no
  separate `bool` field carrying the same fact. The tail is made of three fields: the source session RID,
  the binding generation, and the session sequence.
- Whether an extension is present: the existence of the extension field of the command body.

A record for a command the `.proto` does not define, a payload layout it does not allow, or a record
that breaks a validator rule is rejected as a protocol error before application dispatch. A record that
fails to parse is the same.

When a record to be rejected as a protocol error parses successfully, so the command and a correlation can be read,
and the transport provides the original request's reply path, the runtime sends a command 20
`ProtocolError`/`requestProtocolError` terminal without application dispatch. A record that fails to parse
does not recover its correlation by partial decoding. That record, and a record whose reply path or
correlation cannot be obtained, is discarded and the protocol error is observed; the caller may complete at its
own deadline without a reply. One-way records receive no reply. A zero or guessed
correlation is never used.

If a message received before admission is not a request and consists of a single 0-byte part, treat it as the
[probe](../../../../../../../core/doc/spec/core/socket/07-router.en.md) that Core sends when it sets up a connection, and discard it without observing
a protocol error. An empty part that arrives as a request, two or more empty parts, and
an empty part that arrives after admission are records that fail to parse.

### Decode Validation and Size Limits

- The transport enforces the maximum record size before allocation, which bounds allocation during parse. The head size is known from the head length field before parse, so the head and the payload have separate bounds. After parse, the generated validator checks required fields, ranges and bounds, closed enums, UTF-8 byte length and NUL, list order and uniqueness, and item counts ([07 §7](07-service-wire-schema.en.md#7-closed-enums-and-value-validation)).
- Application metadata size is measured one way, whichever command carries it: as in [ClientServer Channel §5.3](03-client-server-channel.en.md#53-application-record-contract), encode each entry as `ChannelHeader` field 13 (including the field tag and length prefix) and sum over all entries; the sum cannot exceed 1,024 bytes. Commands that carry a `MetadataFrame` field (16, 17, 23, 24, 25, 39) apply the same calculation to the parsed entries. Metadata accepted on one command therefore stays within the limit when it moves to another command, for example through Message Follow (39 → 21, 22).
- Whether the metadata is valid is decided only by the calculation above.
- The application payload's absolute `.proto` limit is `applicationPayloadAbsoluteBytes`, 4,294,966,774 bytes.
- On a [RouteMesh](../00-foundation/02-glossary.en.md#routemesh) — the connection group where
  several runtime nodes find each other by name and exchange messages — ServerServer applies
  only the absolute `.proto` and wire representation bounds; it has no Framework-level
  message-size cap.
- On ClientServer, the actual allowed payload size is whichever is smaller: that absolute limit, or the receiving socket's message-size limit minus the real envelope overhead.
- No separate, hidden 16 MiB cap applies to the application payload.

**One Core option of the receiving socket, `ZLINK_OPT_MAXMSGSIZE`,** sets the ClientServer complete-message limit.

- Core announces this value to the peer when connecting, and the sending Core rejects a larger message at submit ([ZMP](../../../../../../../core/doc/spec/core/protocol/01-zmp.en.md)).
  The framework doesn't negotiate a limit of its own or check each message again. A call rejected this way ends with
  [`Rejected`](../00-foundation/07-framework-error-model.en.md).
- When a reply from the Server exceeds the Client's limit, the Server's submit is rejected. The Server then sends an error
  reply with `Rejected` for that request, so the Client doesn't wait until its timeout.
- A limit set on the sending side applies only to messages it receives.
- If the receiving side's limit is 32 MiB, a 17 MiB payload is allowed, since the complete message stays within 32 MiB.
- Servers of the same ChannelName are configured with the same limit. If they differ, a message can be rejected by the limit of the Server that was picked even when another Server has a larger one.
- This limit doesn't apply to RouteMesh SS. HWM and protocol representation bounds remain separate resource and wire guards.

### Typed Payload Envelope

A typed payload preserves the packet name, contract information (the content type), and the
serializer payload. The packet name and content type are carried by fields of the command message in
the head, and the serializer payload is the raw bytes after the head. The receiving side keeps the
payload without parsing it and interprets it only where the payload is consumed. Application code is
never exposed to raw frame assembly, codec tables, or maintenance fields.

### Framework Multipart Application Profile

Service messaging commands that carry several Framework message parts as a
single application payload use a common profile for the application
payload. This payload's packet name is fixed as `ZLinkFrameworkMultipart`
and its content type as `application/x-zlink-multipart`. The actual
application message's bytes are preserved verbatim by part order inside the
payload. Parts are opaque bytes; this profile does not carry a
per-part packet name or content type on the wire.

Operations where the command itself defines a separate
packet name and content type rule, such as Actor creation, are not subject to
this profile — that operation's own contract governs its packet name and
content type.

The byte layout of this profile is owned by this subsection, not by the service wire `.proto`, because it is the inside of the application payload. The layout is as follows.

```text
+-------------+  +---------------+------------------+  +---------------+-----+
| part count  |  | part 0 length | part 0 bytes     |  | part 1 length | ... |
| u32 (>= 1)  |  | u32           | opaque for length|  | u32           |     |
+-------------+  +---------------+------------------+  +---------------+-----+
                  \____________ repeated part count times ______________/
```

The part count must be at least 1. Before building the result list, the
decoder confirms the count is representable by the remaining bytes, and
that each length does not exceed the remaining range. It rejects the
record if any bytes remain after all parts are read. The Framework does
not interpret a part's contents for business meaning — it restores the
original bytes into each Message as-is.

The Framework does not recompute this profile's count, lengths, packet name and content type fields, or Framework metadata as a separate
application byte HWM. Core's byte charge ends when the complete message is
dequeued into the binding/Framework, and the decoded payload follows ordinary
Framework ownership rules. The Framework acquires an application job queue permit
before receive/claim, limiting handler admission by job count.

### Actor Typed Message Profile

The typed messages sent to an Actor, `actorSend` (24) and `actorRequest` (25), use the
[Framework multipart application profile](#framework-multipart-application-profile) for their application
payload and build its parts as follows. There is one header format, the
[STREAM header](../../stream-connector/32-stream-connector.en.md#42-header). Messages that a Session relays to
an Actor use the same header, so an Actor receives one header format whatever the path.

| Message | Parts |
|---|---|
| `actorSend`·`actorRequest` | Part 0 is a STREAM header that carries the packet name. Its kind is `Send` for `actorSend` and `Request` for `actorRequest`. Part 1 is the payload made with the header's codec. |
| Payload of a command 20 or command 56 that carries the result of an `actorRequest` | One part holding a complete [STREAM frame](../../stream-connector/32-stream-connector.en.md#41-frame). The header kind is `Response` or `Error` and the packet name is empty. The payload and codec of an `Error` follow the [error payload](../../stream-connector/32-stream-connector.en.md#53-error-payload). |

For command 25, the source host writes the end of the timeout actually applied to this request into
`ActorRequest.deadline_unix_ms` (optional field 9), in milliseconds since the Unix epoch (UTC).
A relay forwards the original value or preserves its absence. The receiver rejects an explicit zero
under the `nonzero-u64` rule. On receipt it computes the remaining time once and then measures it
with a monotonic clock. An absent value or one at or before the time of receipt means no deadline.
Older senders omit the field. Older receivers skip it under [Service wire schema §9](07-service-wire-schema.en.md#9-invalid-input-and-decode-results).
Command 24 (`ActorSend`) has no such field.

- The receiver decodes part 0 only as a STREAM header. A message whose decode fails is an invalid frame; the
  receiver doesn't reinterpret the header bytes as a packet name or as another header format.
- Dispatch errors such as a missing handler, and application errors, are replied with a STREAM frame that has
  an `Error` header. The reply never sends a payload without a header.
- Command 25's `correlation` owns reply correlation. The STREAM header's `request_seq` doesn't select the reply
  target.

## 3. Command Space

The service wire uses the following IDs. `7..15`, `26`, `32`, `35`, `37`, `41`, `45`, and `58..255` are
reserved and never reused for another meaning. A previous command name in parentheses
is diagnostic compatibility text, not a command that is decoded or sent.

| ID | Command | Layer | Application payload | Metadata | Transfer | Role |
|---:|---|---|---|---|---|---|
| 1 | `hello` | infrastructure | none | — | `send` | Proposes this connection be accepted by offering its own descriptor |
| 2 | `admit` | infrastructure | none | — | `send` | Approves the selected connection |
| 3 | `reject` | infrastructure | none | — | `send` | Rejects admission |
| 4 | `update` | infrastructure | none | — | `send` | Updates the admitted descriptor revision |
| 5 | `livenessProbe` | infrastructure | none | — | `send` | Confirms the current connection's round trip |
| 6 | `livenessAck` | infrastructure | none | — | `send` | Responds to the same probe ID. Store time that the sending host received directly from the Store, and the Store ID ([Transport liveness §3](05-transport-liveness.en.md)) |
| 16 | `nodeSend` | application | required | allowed | `send` | Node one-way |
| 17 | `nodeRequest` | application | required | allowed | `request` | Node request |
| 18 | `channelSend` | application | required | — | `send` | Channel one-way (RouteMesh connections only) |
| 19 | `channelRequest` | application | required | — | `request` | Channel request (RouteMesh connections only) |
| 20 | `reply` | infrastructure | optional | — | `reply` | Request terminal result (RouteMesh connections only) |
| 21 | `spotSend` | application | required | — | `send` | Spot one-way |
| 22 | `spotRequest` | application | required | — | `request` | Spot request |
| 23 | `logicalMulticast` | application | required | allowed | `send` | Logical multicast |
| 24 | `actorSend` | application | required | allowed | `send` | Actor one-way |
| 25 | `actorRequest` | application | required | allowed | `request` | Actor request |
| 26 | reserved (`actorLookup`) | — | — | — | — | Removed in 0.37.0: at most one language used it and it had no semantic contract |
| 27 | `actorDestroy` | infrastructure | none | — | `send` | Actor destroy coordination |
| 28 | `actorJoin` | infrastructure | optional | — | `request` | [Actor membership](../00-foundation/02-glossary.en.md#actor-membership) proposal — which Spot the Actor belongs to |
| 29 | `actorLeft` | infrastructure | none | — | `send` | Actor leave commit |
| 30 | `relocationReady` | infrastructure | none | — | `reply` | Temporary queue, Restore, and relay-reception-ready reply |
| 31 | `relocationData` | infrastructure | optional | — | `send` | Post-capture ingress-hold relay record transfer. When the record has an application payload, it travels as the payload |
| 32 | reserved (`relocationAck`) | — | — | — | — | Removed per-message ACK/numeric-high-water command |
| 33 | `replyRelay` | infrastructure | optional | — | `send` | Terminal completion relay |
| 34 | `relocationCutover` | infrastructure | none | — | `send` | One-way control reporting all pre-boundary relay sent |
| 35 | reserved (`relocationComplete`) | — | — | — | — | Removed target-completion-reply command |
| 36 | `boundSessionSend` | application | required | — | `send` | Bound egress on a [STREAM session](../00-foundation/02-glossary.en.md#stream-session) — the server execution unit kept from accepting one STREAM client connection until it closes. A present `channel` field denotes an unreliable send (latest per channel); an absent field denotes a reliable send. For an unreliable send the receiving node forwards it on that session connection's unreliable path ([stream-connector §5.1](../../stream-connector/32-stream-connector.en.md#51-message-kind)) |
| 37 | reserved (`actorJoined`) | — | — | — | — | Removed in 0.37.0: at most one language used it and it had no semantic contract |
| 38 | `boundSessionBind` | infrastructure | none | — | `request` | Session binding request; Session–Actor binding §6 owns the duplicate-bind content decision, and a rejection message returns in command 20's `streamBind` rejection tail |
| 39 | `instanceSpot` | application | required | allowed | `operationKind` | Logical Instance Spot operation |
| 40 | `relocationPrepare` | infrastructure | none | — | `request` | Request to install temporary queue, declare the final-stage (and optional base-stage) payload manifest, and prepare relay |
| 41 | reserved (`relocationReserved`) | — | — | — | — | Removed relocation-specific capacity-reservation ACK |
| 42 | `sessionRelocationSeal` | infrastructure | none | — | `send` | Session ingress seal request |
| 43 | `sessionRelocationSealed` | infrastructure | none | — | `send` | Session seal response |
| 44 | `sessionRelocationRoute` | infrastructure | none | — | `send` | One-way Session-route update control for target route switch or source abort before relay-ready is accepted |
| 45 | reserved (`sessionRelocationRouted`) | — | — | — | — | Removed Session-route application response command |
| 46 | `replyRelayAck` | infrastructure | none | — | `send` | Relayed terminal result ACK |
| 47 | `userSpotCreate` | infrastructure | required | — | `request` | Asks the target to create a User Spot |
| 48 | `userSpotClose` | infrastructure | none | — | `request` | Closes only the specified generation's remote User Spot |
| 49 | `actorCreate` | infrastructure | required | — | `request` | Asks the target to create an Actor |
| 50 | `messageFollow` | infrastructure | none | — | `send` | The location-cache invalidation notice sent to the source runtime after a successful relay |
| 51 | `boundSessionReplaced` | infrastructure | none | — | `send` | Notifies the previous session after the new binding becomes current |
| 52 | `relocationState` | infrastructure | none | — | `send` | Direct source-memory-to-target payload chunk transfer (base/final stage) |
| 53 | `relocationFailed` | infrastructure | none | — | `reply` | Explicit reply to a matching `relocationPrepare` reporting assembly or preparation failure |
| 54 | `boundSessionClose` | infrastructure | none | — | `request` | Requests the Session owner to close the current binding's physical connection |
| 55 | `instanceSpotFollow` | application | required | allowed | `send` | A Ready Instance Spot one-way forwarded by Message Follow (no operation ID or reply route field). [Location runtime §7.3](../05-location-relocation/01-location-runtime.en.md#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner) |
| 56 | `boundSessionReply` | infrastructure | optional | — | `send` | The result of an `actorRequest` with a bound session tail that an Actor turn finished. It keeps its order with 36 and 54 of the same binding on one connection ([Session–Actor binding §5](../04-session/02-session-actor-binding.en.md#5-bind-and-relay)) |
| 57 | `boundSessionUnbound` | infrastructure | none | — | `send` | Tells the Session owner that a binding ended because the Actor was destroyed. Its binding identity fields are those of 54 ([Session–Actor binding §5](../04-session/02-session-actor-binding.en.md#actor-destroy-unbound)) |

The table's Layer, Application payload, and Metadata columns reproduce
the message comments and the presence of the `metadata` field in the `.proto`. The Transfer column likewise reproduces the `.proto` message comment `transfer`, and the generated `COMMANDS` field of the same name carries it. `request` is sent as a Core request and its terminal returns as command 20 `reply` (exception: `relocationPrepare` receives `relocationReady` or `relocationFailed` as the Core reply, §10). `reply` is sent only as the Core reply of a received request. `send` is a Core send with no Core reply; a control answered by another command (for example `sessionRelocationSeal`→`sessionRelocationSealed`, `replyRelay`→`replyRelayAck`, `livenessProbe`→`livenessAck`) is `send` on both sides. An `actorRequest` answered by `boundSessionReply` is still a Core request, so it ends once with a command 20 that carries only the `boundSessionReplied` tail. A command 20 with this tail has a successful `terminalResult` and no failure code or payload, and is used only for an `actorRequest` with a bound session tail. Any other combination is a protocol error. `boundSessionReply` carries the original request's `OperationId`, the binding generation, the Session sequence, `terminalResult`, the failure code and the payload descriptor. Its result and payload follow the same rules as command 20, and it carries no `ReplyRouteId`. `operationKind` means `instanceSpot` is `request` when its `operation_kind` is `REQUEST` and `send` otherwise. A receiver rejects a record whose Core category (request or send) differs from this value as a protocol error, and reads the classification from the generated `COMMANDS` rather than keeping its own list of command names. `actorSend` and `actorRequest` also carry an optional `bound_session_tail`. **Only application-layer commands enter an
application handler.** Infrastructure commands are exchanged by runtime
components and never enter the application queue. An unknown command, an
infrastructure command going the wrong direction, or a command the current
topology does not allow is likewise never placed on that queue.

Each command's body fields follow the `.proto` messages, and its direction follows this chapter and the relocation state machine ([10](#10-relocation-actor-membership-and-ready)).

### 3.1 Message Follow Notification

#### Body Layout

`messageFollow` is an infrastructure record that does not wait for a
response. It allows neither metadata nor an application payload — it carries a single
`MessageFollow` message. Its fields are the source route, the target route, the hop count, the queue
count/bytes at relay time, the original operation ID, and the original
reply route ID. The two queue values are saturating `uint32` diagnostic
snapshots. `UINT32_MAX` means the actual count or queued byte size is at
least that value; the snapshot never controls payload admission.

#### Route Validation

- The source and target routes must share the same object kind and object identity.
- Each route carries the object generation, the target node RID and generation, the authority owner generation, and the owner lease generation; the receiver first confirms the source route's target node is a currently admitted peer.
- Only a hop count of 1..8 is allowed. One control envelope is at most 16 MiB. This
  envelope bound and the saturating diagnostic fields do not impose a message-count or
  stored-byte bound on the retained payload queue.
- A record that points at a different object, or whose route fence doesn't match, ends as a protocol error before application dispatch.

#### Suppressing Duplicate Notifications

The `messageFollow` cache invalidation and notification suppression rules are defined by
[Routing §2.5](../03-spot-actor/08-routing.en.md#25-a-message-arriving-at-a-previous-owner-route).

### 3.2 Bound Session Replacement Notification

The acceptance condition for this notification is owned by
[Session–Actor binding §6](../04-session/02-session-actor-binding.en.md#6-rebind-and-replacing-the-previous-connection).

`boundSessionReplaced` is a one-way infrastructure record sent to the previous session owner after
the new Actor binding becomes current. It carries an Actor-authority source fence and the previous
session owner's lifecycle and binding identity, and uses no metadata, application payload, or
acknowledgment. The receiver verifies that the sending node matches the Actor-authority target and
uses the previous session-owner identity as the local target fence. Delivery and the previous owner's
callback or connection close neither delay nor roll back the new bind terminal. The previous owner
applies only a record matching the retired identity. When the previous session is closed
(`100 ms` after the callback terminal) is owned by
[Session and Actor binding §14](../04-session/02-session-actor-binding.en.md).

## 4. Admission and Connection Fence

### Admission Procedure

- RouteMesh approves the current physical connection as a service route via `hello → admit|reject`. ClientServer has no such procedure.
  The route and peer state after REJECT is defined by [MeshNode §7.1](../03-spot-actor/03-mesh-node.en.md).
- A `Hello` whose `wire_major` differs from this implementation's value is rejected. No other command checks `wire_major`. Only nodes deployed at the same version form a mesh, and there is no negotiation. A `hello` from a 0.36.x or older node fails to parse or is rejected, so it does not connect.
- A manually configured lifecycle token is a non-zero opaque equality token generated by a [CSPRNG](../00-foundation/02-glossary.en.md#csprng), a generator of cryptographically unpredictable random values.
- New values are not judged by numeric magnitude — a previous token is blocked instead by the current physical connection's handover and liveness.

### DescriptorRevision Ordering

- Only `DescriptorRevision` has strictly increasing ordering within the same lifecycle.
- An identical descriptor value at the same revision is idempotent; a different value at the same revision, or a lower revision, is a protocol error. Whether two values are identical is decided by comparing parsed values.
- The same ordering applies to `hello`, `admit`, and `update`. A revision higher than the one already accepted is accepted whichever command carries it; it is not rejected for arriving in a `hello` or `admit`, because a sender that has raised its revision can send an `admit` before the `update`. Only the values that `update` can change may differ here as well.
- `update` can only change the existing channel weight, runtime state, placement capacity, and maintenance wave.
- RID, topology, security identity, capability, and application version only change by re-admitting the connection.

### Physical Connection Replacement

Admission of a [Descriptor](../00-foundation/02-glossary.en.md#descriptor) supplies the expected RID,
security identity, and lifecycle generation for service admission. [Transport liveness §5](05-transport-liveness.en.md#5-ready-and-failure-determination)
owns descriptor intent and admission; [Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.en.md#101-observing-the-selected-route)
owns physical pipe selection and replacement.

### ClientServer Direction

- A ClientServer connection fixes a single application-attached channel name, the [ChannelName](../00-foundation/02-glossary.en.md#channelname), and a client-to-server direction.
- **Only application records (kind `0x02`) travel on a ClientServer connection.** `hello`, `admit`, `reject`, `update`, `livenessProbe`, and `livenessAck` aren't used, and a record of kind `0x01` is a protocol error. Core carries the connection and the weight ([ClientServer §4](03-client-server-channel.en.md#4-weight-and-target-selection)), and the server that receives a record for another ChannelName filters it out ([ClientServer §3.4](03-client-server-channel.en.md#wrong-channel)).
- Application records on a ClientServer connection do not use service-wire commands. They ride the channel envelope — the one-part record of kind `0x02`, head `ChannelHeader`, then the payload ([§2](#record-layout)) — all four runtimes share for channel messaging. A request rides the Core request envelope and its response/error rides the matching reply leg; a one-way command is a plain send. `channelSend`(18)/`channelRequest`(19) and the command 20 reply travel only on RouteMesh connections. The first part of the application payload carried by RouteMesh `channelSend`(18)/`channelRequest`(19) and `spotSend`(21)/`spotRequest`(22) is the same `ChannelHeader`.
- [ClientServer Channel §5.3](03-client-server-channel.en.md#53-application-record-contract) defines the internal wire representation of ClientServer application metadata.
- RouteMesh `channelSend` (18), `channelRequest` (19), `spotSend` (21), and `spotRequest` (22) carry application metadata only in the metadata field (field 13) of the `ChannelHeader` that is the first part of the application payload; value validation, ordering, and the 1,024-byte calculation follow [ClientServer Channel §5.3](03-client-server-channel.en.md#53-application-record-contract). The `metadata` field does not exist in these four command messages, and there is no separate metadata or choice between header and metadata. The `.proto` expresses this prohibition. This rule does not change the metadata representation of other application commands.
- The application payload of `logicalMulticast` (23) is the [Framework multipart application profile](#framework-multipart-application-profile) with two parts. Part 0 is the `ChannelHeader`, and part 1 is the payload made with that header's codec. Application metadata travels only in this command's `MetadataFrame` field. The receiver decodes part 0 only as a `ChannelHeader`; a message that doesn't have two parts or fails to decode is handled as an invalid frame.
- Reusing a [RouteMesh](../00-foundation/02-glossary.en.md#routemesh) record — where multiple nodes find each other by name — for a ClientServer connection, or the reverse, is a protocol error.

## 5. Service Liveness

### The Probe/Ack Cycle

Probe timing and ACK judgment are defined by [Transport liveness §3](05-transport-liveness.en.md#3-routemesh-and-clientserver).
The probe, ACK, and timer are handled by the infrastructure reserve and are not delivered to the application queue or a handler.
- **Probe and ACK ride the admitted physical connection's current epoch, and that epoch is stable for the connection's lifetime.** A `livenessProbe` and its `livenessAck` are addressed to the peer identity and connection generation that admission established (`scope: admitted-physical-connection-lifetime`). A redundant re-dial or a repeated `hello`/`admit` for a peer that is already admitted on a live physical connection is idempotent: it neither supersedes the admitted connection nor rotates its connection generation. Emitting a probe or ACK stamped with a superseded or not-yet-delivered generation — one the peer's live pipe does not recognize — is a defect; the peer silently discards it without recognizing it as a record of the current admitted connection. [Transport liveness §3](05-transport-liveness.en.md#3-routemesh-and-clientserver) defines its effect on the peer deadline. A new connection generation is minted only when Core's selected route changes to a new route generation ([Transport liveness §5](05-transport-liveness.en.md#5-ready-and-failure-determination)), not on every inbound admission record for an already-admitted, unchanged descriptor.

### Classic Fanout Beacon

A one-way delivery style where the receiving side never responds is called
[Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout). Since this kind
of publisher can't receive an ACK, it sends a separate beacon every 5
seconds. The beacon is sent periodically, independent of application
publish traffic.

```text
Topic:   01 5A 4C 46 31
Payload: 5A 46 01 01
```

### Determining Subscriber Readiness

- A subscriber uses a dedicated SUB socket per publisher.
- It becomes [Ready](../00-foundation/02-glossary.en.md#ready) — the state where transport
  connection, handshake, and identity checks have all finished so the target can accept a
  message — on the first valid application record, or a beacon from that publisher, and
  switches only that publisher to not-ready once 15 seconds pass since the last valid
  receive.
- An incorrect frame count or payload on the reserved topic is an immediate protocol error.
- Public topic reservation is defined by [Channel messaging](02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic).

## 6. Typed Application Message JSON

### `framework-json-v1` Profile Rules

The public encoding and validation rules for the `framework-json-v1` profile used by default
typed application messages are owned exclusively by
[Message Model §5](../00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile). The runtime validates
the payload and converts it to a typed value under that profile. This document defines no second rule
set; parser choice, buffer reuse, and transport delivery of the original UTF-8 bytes remain internal
implementation details.

### Relocation Adapter State Is Outside the Profile

Application state returned by an Actor/Spot relocation adapter is not
subject to this profile. The Framework stores relocation state as opaque
bytes, and does not perform JSON parsing or compare a state contract ID or
an application-specific version.

## 7. Durable Authority and Explicit Creation

### Generation and Authority

- Store-backed authority keeps the provider-issued `StoreVersion`,
  [`ObjectGeneration`](../00-foundation/02-glossary.en.md#objectgeneration) — the number that
  distinguishes different logical incarnations of the same logical ID — and
  [`AuthorityOwnerGeneration`](../00-foundation/02-glossary.en.md#authority-owner-generation) — the
  number that marks the order in which the authority owner changed within the same
  incarnation — separate from the current host's `OwnerId` and
  [`OwnerLeaseGeneration`](../00-foundation/02-glossary.en.md#owner-lease-generation) — the
  provider-issued value that distinguishes the current owner's host process lifecycle.
- The object generation changes only when a new object is created under the same key after a delete.
- The current owner recorded by the store, and its standing, is called [Authority](../00-foundation/02-glossary.en.md#authority); the authority owner generation increases every time that object's owner changes, blocking changes from a stale owner.
- The host owner lease token is shared across the whole process.

### Creation Record

Actor and User Spot manager create, and target-owned Instance activation,
use a generic reservation to create the final object/owner generation and
a `Creating` row.

- A creation record preserves the object kind, global key, stable type, target descriptor, capacity delta, and provider-issued fence. It is the same for all three object kinds. The creation request and the first message of an Instance activation aren't stored.
- <a id="creation-request-envelope"></a>**The request envelope of an Actor or User Spot create:** It is the application payload of commands 47 and 49 and is at most 1 MiB. The packet name is always `ZLinkFrameworkCreationRequest`, and the content type is that of the codec that encoded the request. The target selects the codec by this content type and decodes the request with it. The source doesn't replace the content type with a fixed value: if it differs from the real codec, the target selects the wrong codec or finds none.
- The application code that actually creates the object is called the [Factory](../00-foundation/02-glossary.en.md#factory). Once Factory, initialize, and initial membership finish, the reservation commit and the `Ready` CAS run under the same fence.
- Manager `Find` and ID-only messaging use only `Ready`.
- Entry Spot is published after startup initialization, before the host becomes `Serving`, and is never created by a caller.

### Factory Failure Handling

- A Factory failure seals the local barrier as failed and terminal-processes the waiting request exactly once.
- A one-way operation records a drop event.
- The runtime deletes the row and reconciles an ambiguous result by reading, only if the StoreVersion, object/owner generation, and owner lease it read earlier are all still unchanged.
- The local registry stays failed until `Missing` is confirmed, and only then can a caller start a new `NewObject`.

### Object Role

The `Client` and `Server` object roles require a Location Store. The `None`
object role creates neither authority nor a hidden local runtime.

## 8. Instance Spot Cold Activation

How the first message is processed, and what happens when the process ends, are defined by
[Location runtime §7.1](../05-location-relocation/01-location-runtime.en.md#71-first-creating-an-instance-spot-on-the-node-that-received-the-message) and
[Failure Handling and Failover Scope §4.4](../05-location-relocation/06-failure-failover-policy.en.md#44-distinguishing-instance-spot-cold-activation-from-owner-failure).
This section describes only command 39, which carries that request.

A normal Instance send/request carries only the global SpotRid and is not a
create command. The target of a Missing+
[Instance intent](../00-foundation/02-glossary.en.md#instance-intent) — the caller's
explicit choice allowing a new Instance Spot to be prepared when no target Spot exists —
keeps in memory and processes the complete
[activation envelope](../00-foundation/02-glossary.en.md#activation-envelope), including command 39's
optional metadata presence and `MetadataFrame`. The target doesn't write this envelope to a store.

### Command 39 Route Kind

A command 39 route is a union closed by a `oneof`. The `Kind` below is its case number.

| Kind | Purpose | Contents |
|---|---|---|
| `1` | Delivers to an existing [Ready](../00-foundation/02-glossary.en.md#ready) authority | The object/owner/lease generation and StoreVersion of a state that can accept new work, and whether the call carries [Instance intent](../00-foundation/02-glossary.en.md#instance-intent) (`instanceIntent`) |
| `2` | Cold activation request — the source authority is Missing, or Ready with an invalid owner lease (the target re-reads the current authority and requests the [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas) release) | The target Mesh/node RID/lifecycle, Spot RID, stable type, descriptor version, and deadline — an authority fence is forbidden |

When the same operation arrives again during activation, it runs only once and its content isn't compared
([Location runtime §7.1](../05-location-relocation/01-location-runtime.en.md#71-first-creating-an-instance-spot-on-the-node-that-received-the-message)).
An Instance intent with a different operation identity follows the same-target
activation join in [Spot address messaging §4.2](../03-spot-actor/06-spot-address-messaging.en.md#42-when-several-nodes-receive-the-first-message-at-once).

### Cold Activation Failure Handling

- A failure of [Cold activation](../00-foundation/02-glossary.en.md#cold-activation) — the process of
  creating and initializing a new Instance Spot when authority is Missing and the caller
  specified Instance intent — seals the local barrier, terminal-processes
  the request exactly once, and records a one-way drop event.
- It is then deleted only when the fence value matches, and the deletion result is read back for reconciliation.
- If the process ends before the delete, the record follows the release in [Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas).
- No new activation starts before `Missing` is confirmed.

### 8.1 User Spot Terminal Service Operation

#### Commands 47 And 49 — Remote Create

- A User Spot remote create uses command 47 and an Actor remote create uses command 49. Both follow the same rules.
- The source sends a correlation/operation ID, the source and target node RID/lifecycle generation, the global object ID/stable type, and the deadline to a single specified target. It carries the creation request as the application payload, in one [request envelope](#creation-request-envelope). A command with no payload descriptor, or with a payload larger than 1 MiB, is a protocol error. The payload may be zero bytes long. Metadata isn't allowed.
- The source reserves nothing before it sends this command, and the command carries no reservation fence. The target reserves with itself as owner.
- The target starts a creation only when the command's target node RID and lifecycle generation are its own. What it answers when it couldn't create the object is defined in [Location runtime §7](../05-location-relocation/01-location-runtime.en.md#7-creating-an-actor-or-user-spot).

#### Command 48 — Remote Close

- A User Spot remote close uses command 48.
- Besides the source node lifecycle and operation identity, it sends the Spot ID and object generation (`spot_id`, `spot_object_generation`) that exactly identify the target to close, the target node lifecycle, the AuthorityOwnerGeneration, and the StoreVersion.
- Before deciding whether to accept, the target checks the current authority and [Actor membership](../00-foundation/02-glossary.en.md#actor-membership) and the relocation state.
- It is a RouteMesh infrastructure command and allows neither metadata nor a payload.

#### Reply Envelope

Both operations return their results in the command 20 reply envelope.

- The success tail for Create is a `oneof` that selects `Existing`/`Created`/`Rejected`, plus the Spot ID and object generation that identify the target; the success tail for Close is a single `closed` bool.
- Create's application reply is forbidden on `Existing`, and only optionally allowed on `Created` or `Rejected`.
- The source operation table guarantees terminal-once by source RID/lifecycle and operation ID.
- Neither Location row polling nor a control message built from an application packet substitutes for a reply.

## 9. Maintenance Capture and Relocation Envelope

### Actor Join Request Envelope

`actorJoin`(28) is sent as `[request]`, and its result returns only on the command 20
reply — this request's `[reply]` leg. `actorJoin`(28)'s request body has correlation, the actor route fence, the `entry` bool field,
the target spot route fence, and, when there is an application request, `payload_descriptor`. It has no
other field, and this is the complete cross-language contract for this operation. In particular, per-transfer
bookkeeping identifiers a runtime uses internally to track an in-flight move (for
example, a transfer id) are language-internal only and never appear in this body; a
runtime that needs such an id generates and keeps it locally, not on the wire.
Sending or receiving command 28 as a one-way record instead of a request/reply pair is
outside this operation's contract; the receiver rejects it as a protocol error before
application dispatch, per the rules in
[2. Record Framing and Decode](#2-record-framing-and-decode).
Receiver-side admission semantics — parking behind an existing preparation and the
later-attempt-wins rule described in
[15. Spot and Actor Model §4.2](../03-spot-actor/05-spot-actor-membership.en.md#42-the-order-for-joining-an-actor-to-a-spot-on-a-different-node) —
key on the actor identity carried in this body, not on any language-internal id.

When the join has an application request, the source carries its bytes as the payload of this record and
fills [`payload_descriptor`](#2-record-framing-and-decode). The packet name is always
`ZLinkFrameworkActorJoinRequest`, and the content type is that of the codec that encoded the request. The
target selects the codec by this content type and decodes the request with it. The source doesn't replace
the content type with a fixed value: if it differs from the real codec, the target selects the wrong codec
or finds none.
When there is no application request, no payload is carried.

When the join-accepted reply carries an application reply, the target wraps it in the
[Framework multipart application profile](#framework-multipart-application-profile) on the
reply leg. There is exactly one part, and that part carries the bytes of the application
reply message the handler produced, verbatim. This profile does not carry a per-part
packet name or content type on the wire — the payload's packet name and content type are
the profile's fixed values, and interpreting the part bytes belongs to the application
layer under the per-layer normative-format principle. When there is no application
reply, no multipart payload is carried at all. The source unwraps this profile and
delivers the sole part as the application reply, without interpreting the part bytes as
another envelope. The only reply metadata the source exposes to the caller is the
profile's fixed outer content type, or none — it must not reconstruct another value, such
as the request's content type. Framing other than this profile — nesting the part in an
additional envelope, or exposing the still-wrapped inner bytes directly — is outside this
operation's contract.

#### Receiver Stable-Type Resolution

Because the `actorJoin`(28) body deliberately carries no Actor stable type, the receiver
resolves the factory type from the canonical Location Store, not from any wire field or a
prior local record. The Actor's Authority row is the single per-Actor source of truth (its
canonical key is `authority\0actor\0{ActorId}`; see
[21. Location Runtime §2.4](../05-location-relocation/01-location-runtime.en.md)) and already carries
`allocation.stableType`. On admission the receiver MUST read that row for the `ActorId` in
the body and accept the join only when the row exactly matches the actor route fence:

| Value read from the Authority row | Fence value compared | Condition |
|---|---|---|
| `allocation.state` | — | Must be `active`. |
| `allocation.objectKind` | — | Must be `actor`. |
| `objectGeneration` | `ObjectGeneration` | Equal. |
| owner node RID | target node RID | Equal. |
| descriptor lifecycle generation | node generation | Equal. |
| `authorityOwnerGeneration` | `expected_authority_owner_generation` | Equal. |
| `ownerLeaseGeneration` | `expected_owner_lease_generation` | Equal. |

The join is not accepted if any of the seven rows differs.

The factory is then resolved from the row's `allocation.stableType` against the local
factory registry. This is the same Authority-derived stable-type verification the
relocation path already performs on `relocationState`(52) (which likewise omits the type
from its wire object); the 28 admission path extends it to the first target preparation
step rather than trusting a sender-supplied type. Every failure is a typed terminal on the
command 20 reply, never a silent drop: a missing or unreadable row is `Unavailable`
(Store unavailable) or `NotFound` (never created / already retired); any fence field that
does not match is a stale/mismatch protocol terminal; an unknown `stableType` (no local
factory) is a typed rejection. A generation compared here is a bounded generation and is
compared only for equality, never by numeric ordering (§12).

The lease value the source places in the fence's `expected_owner_lease_generation` is the
Actor's current Location owner lease, not a bound-Session token; an unbound Actor still
carries its owner lease, and a bound Session adds only the seal/route-update legs, so a
receiver MUST NOT require a bound Session to admit a canonical `actorJoin`(28).

### Session Seal and Source Relay

- Before stopping source application dispatch, the relocation coordinator seals a bound
  Session binding with command 42. Command 42 also carries the relocation target node
  (`target_node_rid`, `target_node_generation`); the Session owner requests route preparation to the target
  only from these values ([Session and Actor Binding §8.1](../04-session/02-session-actor-binding.en.md#81-seal-held-messages-and-route-switchover)).
  Command 43 reports the seal result (`seal_result`: `sealed` or `bindingAbsent`).
- The Session owner validates only current Session identity, binding generation,
  ActorId/ObjectGeneration, and relocation identity. It doesn't create a numeric
  high-water or re-read Actor authority.
- The Session owner's seal handling and the scope of held messages follow
  [Session–Actor Binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation). No relocation-specific record-count or byte bound is added.
- Ordinary server messages arriving on the source object route keep being relayed to the
  target temporary queue. This uses ordering and retransmission of the same TCP
  connection, without a per-message ACK or durable journal.

### Relocation Manifest and Direct Chunk Transfer

- Source sends command 40, `relocationPrepare`, as `[request]` to request temporary-queue
  installation and declare the payload manifest for the transfer that follows. Its body
  carries the object identity, source node RID/generation, `payload_total_length`,
  `payload_chunk_count`, and `payload_checksum_crc32c` describing the payload, and
  `deadline_unix_ms`, the absolute deadline of the source operation that started the relocation.
  The target ends its wait for being ready to receive relay with this value
  ([relocation §4.3](../05-location-relocation/04-relocation-flow.en.md#43-restore-the-target-without-running-it)). No
  key for looking up a store is
  carried; Prepare fully describes the direct transfer that follows, sourced from source
  memory. Target sends command 30, `relocationReady`, as `[reply]` only after
  temporary-queue installation is ready to receive. This pair negotiates no
  message/byte allowance or participant reservation beyond the declared manifest.
- Source sends the payload as one or more command 52, `relocationState`, `[send]` records
  on the same ordered connection. Each record carries the relocation/target-attempt/
  coordinator fence, the object identity, `sender_role`, and a zero-based `chunk_ordinal`. The
  chunk bytes are a raw slice, in order, of the logical stream ([07 §11](07-service-wire-schema.en.md#11-relocation-logical-stream)),
  with no envelope. Feeding the chunks follows
  [Relocation flow §4.3](../05-location-relocation/04-relocation-flow.en.md#43-restore-the-target-without-running-it).
- Assembly is the target's in-progress state of feeding each chunk directly, in order, to the
  running CRC-32C and the relocation record parser
  ([07 §11](07-service-wire-schema.en.md#11-relocation-logical-stream)). After feeding a
  chunk the target releases the input message buffer under ordinary Framework ownership, and it
  allocates no buffer for the whole stream, only a per-record buffer. Restoration starts only when,
  at the final chunk, the accumulated length and CRC-32C match the values Prepare declared and
  the last record is complete. If any of them disagrees, or a limit of
  [07 §11](07-service-wire-schema.en.md#11-relocation-logical-stream) is exceeded, it is an explicit failure; the target never
  attempts a partial-assembly restore and never retries transparently. On
  failure the target sends command 53, `relocationFailed`, as a reply to the matching
  Prepare, after cleaning its own partial chunks and prepared resources. Receipt of this explicit failure can restore the captured payload immediately. After relay-ready, neither a cutover-submit result nor an earlier read naming source reopens source dispatch. A confirmed source `Preserve` fence under [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) returns retained work to source dispatch; confirmed target commit does not.
- Command 31, `relocationData`, carries only post-capture ingress-hold application records
  on the same ordered connection. It never carries saved queue work or timers, which
  travel only in command 52 chunks. It contains no saved queue prefix or timers and
  creates no per-record ACK or numeric high-water. The application payload of
  such a record travels like any other command, as the raw bytes after the head, and its packet name and content type are carried by
  the frozen record's `payload_descriptor` (`payload-descriptor-frame`, [07 §8](07-service-wire-schema.en.md#8-the-generated-validator)).
  `object` names the unit being moved, the same as in command 40 and command 34 of that relocation. When a User Spot and
  a member Actor move as one unit, the member Actor's record also names the Spot, and the frozen record's target identifies the Actor. The target
  rejects a record whose `object` isn't that unit as a protocol error.
- Source inserts command 34, `relocationCutover`, as `[send]` after the current
  ingress-hold relay prefix. Its body adds `boundary_record_count` and
  `boundary_checksum_crc32c`, describing the precise relayed-record batch the boundary closes
  over. Target sends no response. Reserved IDs 32, 35, and 41 are neither sent nor
  accepted.
- Core reconnects same-endpoint transport under [Transport liveness §6](05-transport-liveness.en.md#6-connection-loss-and-reconnect). After Core exposes its selected route, Framework repeats service handshake and identity admission. Source batch retransmission and target partial-staging replacement then follow [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
- The source stores application state, queue work not yet executed before relocation,
  and timer information for direct transfer. Native timer handles and callback
  continuations aren't encoded.
- The target registers a temporary queue, then runs factory and chunk assembly. It doesn't
  run application handlers until this work finishes.
- After relaying every message received before cutover, the source sends cutover as a
  `[send]` on the same ordered connection. It is the boundary proving that every earlier
  relay on that connection reached the target. It has no reply.
- Ordinary server-to-server `send` adds no relocation-specific application ACK. A
  `request` keeps its existing operation identity, correlation, deadline, and caller
  retry.

### CRC-32C Convention and Capability

- Every checksum the relocation transfer uses (`payload_checksum_crc32c`,
  `boundary_checksum_crc32c`, and the chunk/manifest checksums used by
  the retained store paths below) uses the same CRC-32C (Castagnoli) convention:
  polynomial `0x1EDC6F41`, initial value `0xFFFFFFFF`, reflected input and output, XOR
  output `0xFFFFFFFF`, and `check("123456789") == 0xE3069283`.
- The input of `boundary_checksum_crc32c` is the frozen record bytes (the serialized `.proto` frozen record) carried by the command 31
  `relocationData` messages of the relay batch that the boundary closes, concatenated in the
  order they were sent. It includes no command header, other field, or wire framing.
  `boundary_record_count` is the number of those records.
- `Hello.wire_major` is `2` and the required capability is `framework-service-v15` — bumped
  from v14 when the service wire moved from its own byte layout to protobuf messages and records were
  merged into one Core message part (kind, head length, head, payload, [§2](#record-layout)) (v14 was bumped
  from v13 when the channel envelope header moved from JSON to the protobuf `ChannelHeader`, and v13
  was bumped from v12 for commands 52/53 and the Prepare/Cutover manifest fields). All
  four runtimes are bumped together.
- The chunk bytes of one command 52 record and `receive_chunk_limit_bytes` are at most `relocationChunkBytes`
  (67,108,864 bytes = 64 MiB). One validator constant owns this bound; a larger value is a protocol error.
- A target's effective inbound chunk-byte limit is negotiated in the admission-accept
  reply's `receive_chunk_limit_bytes` field, or via host preflight where that reply is
  unavailable. This shape and its bounds are pinned by
  the `actor-join-reply-tail` golden fixture
  (`framework/runtime/wire/golden/actor-join-reply-v2.json`), which all four runtimes
  (cpp, dotnet, java, node) decode identically. **All four runtimes** originate a canonical
  `actorJoin`(28) as `[request]` — wiring `receive_chunk_limit_bytes` into the command 20
  reply, this request's `[reply]` leg — once the
  canonical capability of a target on a different node is observed (an authority fence plus a peer admitted at
  that generation); when it is not observed for a target on a different node, each runtime
  keeps its language-internal admission path (a transitional fallback).
  [Spot and Actor membership §4](../03-spot-actor/05-spot-actor-membership.en.md#4-actor-join-and-commit-order)
  defines the path and commit order for same-node Actor Join.
  The receiver resolves the stable type from the Store Actor
  Authority row per §9, never from the wire. (An earlier revision stated C++ and .NET did
  not originate; now that the Store-backed canonical receiver exists in all four runtimes,
  origination is unified across all four.)

### Target CAS and Retained Store Roles

- The fields of the cutover control are defined above. Target completeness verification
  and authority CAS conditions follow [common relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). `RelocationCutoverWaitTimeout` is a Warning threshold only.
- Neither the source nor the Session owner changes the Location Store based on a timeout,
  local mirror, or Session route result.
- The Actor/Spot relocation payload isn't kept in a store. The direct
  chunk transfer above is the single handoff path.
- Target CAS errors and indeterminate responses converge by the same-`RelocationId`
  authority read under [Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received). Target CAS resubmission and staging terminals follow [Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received).
- After successful CAS, the move isn't rolled back to the source.

## 10. Relocation, Actor Membership, and Ready

### `RelocationId`

`RelocationId` is a non-zero 128-bit value made by the runtime. It distinguishes
repeated control messages for the same relocation and isn't exposed to the application.

### Authority and Target-Only CAS

Before CAS, the source is owner. The target has only a prepared instance after Restore
while waiting for complete-relay and cutover verification in [Relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover), and doesn't run application messages. The target
becomes owner when the target-only CAS succeeds. The Actor or Spot's
`ObjectGeneration` stays the same while owner generation increases.

One Actor, a `PerActor` Spot authority, a `SpotWide` aggregate, and an Instance Spot
follow the same rule. When several owners and memberships must change together, the
target changes all or none in one conditional batch. Relocation adds no separate runtime
capacity gate for participant count, relay record count, or bytes. Existing Store
provider and transport frame/page size limits still apply.

### Post-Commit Queue and Ready

After CAS succeeds, the target opens queue and lifecycle in this order.

1. Put saved existing work and timers into the target execution queue.
2. Put work relayed before cutover behind it.
3. Add further work from the temporary queue and switch the dispatch route.
4. Send command 44 route update from the target runtime to the Session owner, without waiting for step 5.
5. Finish required lifecycle callbacks and open application dispatch.

There's no global ordering promise between messages arriving over different TCP
connections. Only order accepted into the target queue is preserved. After the
[Owner](../00-foundation/02-glossary.en.md#owner) — the MeshNode that actually runs the Actor
or Spot and manages its application queue — changes, Message Follow sends messages
arriving at the old address to the target.

After the cutover submission reaches a success or failure terminal, the source
doesn't wait for a target completion response. Only an explicit target failure before relay-ready is
accepted aborts and restores source queue and Session seal. A later submit result alone does not restore source; a winning source `Preserve`
fence follows [Relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). A late or duplicate cutover only records a `late_cutover` Warning and doesn't mutate state
again. [Relocation §4.4](../05-location-relocation/04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover)
owns the relay-completeness condition before target queue opening.

### Session Route

- Session route is validated only against the Session owner's current Session and
  binding.
- Command 42 seals the current binding; command 43 returns only the seal-install
  result. Command 43 carries no Session-message sequence or high-water.
- Command 43's `seal_result` is a closed enum that selects `sealed` or `bindingAbsent`. If the exact
  binding is already cleaned up, the Session owner returns `bindingAbsent` without a seal, and the coordinator
  leaves that Session out of the envelope and command 44
  ([Session and Actor Binding §8.3](../04-session/02-session-actor-binding.en.md#83-sealing-an-already-cleaned-binding)).
- Command 44 is sent by the target runtime for the session-route update and by the source coordinator for an abort
  before relay-ready is accepted. The route update carries relocation identity, current binding generation,
  ActorId/ObjectGeneration, and target route. The Session owner doesn't re-read the
  Location Store or Actor authority mirror.
- The Session owner changes the route and current `ActorRef` snapshot to the target,
  submits messages held during the seal to the target route, and releases the seal.
- Command 44 has no reply, and reserved command 45 is neither sent nor accepted.
- `SessionRelocationSealTimeout` defaults to 3,000 ms. If the matching command 44 doesn't
  arrive in time, the Session owner closes the physical Session and cleans binding,
  held-message, and seal state.
- A late command 44 or an identical duplicate after timeout only records a Warning and doesn't
  change route, seal, or authority again.
- If target explicitly fails before relay-ready is accepted, only the matching seal is
  released and held Session messages are submitted to the source route. Later source-route resumption follows the source `Preserve` fence in
  [Session-Actor Binding §8.1](../04-session/02-session-actor-binding.en.md#81-seal-held-messages-and-route-switchover).

[Session-Actor Binding §8.1](../04-session/02-session-actor-binding.en.md#81-seal-held-messages-and-route-switchover)
governs validation by the transport, target, and Session owner and defines their boundaries.

## 11. Request Terminal Identity

### `OperationId` and `ReplyRouteId`

- `OperationId` is a non-zero identity made of two 64-bit words (`high`, `low`), as a message.
  `ReplyRouteId` is a separate non-zero 64-bit value. Both are unique within the source owner's
  lifecycle; wrapping or reusing either is a terminal runtime error.
- The operation ID is a deduplication identity and does not substitute for the reply route.
  Registries and durable records do not reduce `OperationId` to one word.
- Durable terminal identity is the combination of the unchanging `RelocationId`, the fence of the side that started the request, and the `OperationId`.

### Terminal Completion Tracking

- The target sends `replyRelay` only after it records the terminal result in that request's row of [Location runtime §9.3](../05-location-relocation/01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed) by a CAS (`accepted` → `pending`).
- `replyRelay` uses the original reply route and the source lease fence that identifies that request. Its destination is the row's request source node (the original requester node). For an Actor request with a bound session tail, that is the node of the binding's Session owner. That node uses its own request registry to decide whether the result was received (`terminalReceived`) or had already ended (`alreadyTerminal`) and sends `replyRelayAck` (command 46) to the target that sent the relay. The registry holds only requests still waiting for a result: it removes a request as soon as its result arrives (by direct reply or by relay) and keeps no record of ended requests. A relay for an operation not in the registry is answered with `alreadyTerminal` and its result is dropped (that requester already has a result or is no longer waiting; a resent relay is filtered the same way). The registry therefore never holds more entries than there are requests in flight. The relay is authenticated with the existing peer authority fence (coordinator RID, generation, owner lease) without reading the Store again.
- The source sends an authenticated `replyRelayAck` only after the original requester accepts the terminal result or it confirms the result is already terminal. A submit success on an intermediate node isn't evidence. The target moves the row to a terminal state on this ACK.
- The node generation in a request source fence is the sending node's generation carried by the received request record
  (the ingress source node generation). Only a record without that value (a local request created on this node) uses this
  node's lifecycle generation.
- A closed physical connection is not evidence of terminal delivery.

### The `Completed` Condition

`Completed` is recorded when target dispatch opens and doesn't wait for row states. For a row whose ACK wasn't confirmed,
[Location runtime §9.3](../05-location-relocation/01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed)
defines the outcome and the retention period.

### `SendReady` Record and Binding Completion

The `.proto`'s frozen record kind `SendReady` (a `oneof` case of `FrozenRecordBody`) is service control. Core 0.13's
per-operation `send_completion` and the binding awaitable are a separate contract that reports
HWM-retry completion. Retiring the binding readiness callback does not remove the service-wire
record or its `.proto` value.

## Wire Records and Shared Capacity

A wire command does not grant bypass; ordinary control and malformed records also use shared permits. [Receive and Dispatch Loop](../01-execution/04-application-job-queue-and-backpressure.en.md) owns pre-classification permits; [Payload Ownership](../01-execution/05-payload-ownership-and-codec.en.md) owns ordinary record-storage lifetime.

## 12. Verification Requirements

The generated-output comparison check and the golden-fixture results (parse, validator, encode bytes) of the four languages' codecs confirm the following.

**`.proto` and Codec**
- The generated output matches the `.proto`.
- The bytes the four languages encode from the same value equal the golden byte for byte.
- Every runtime produces the same value and failure from the `framework-json-v1` golden fixture for typed application messages.
- The checks of `zlink-wire` run the `.proto` check and the generated-output comparison check, and a hand edit to a generated file fails that check.
- The codec tests of each language Runtime read the golden fixtures of the pinned `zlink-wire` tag and confirm the same bytes and results.

**Decode and Admission**
- A record that fails to parse, or whose required fields, ranges and bounds, UTF-8, closed enum value, or topology direction break a validator rule, is rejected as a protocol error before application dispatch and never reaches the application.
- A `Hello` with a different `wire_major` is rejected.
- An `update` with a lower `DescriptorRevision` within the same lifecycle, or with a different value at the same revision, is rejected as a protocol error; resending the same revision with the same value leaves state unchanged (idempotent).
- When an `admit` with a higher revision within the same lifecycle arrives before the `update` with that revision, the peer stays admitted, and the later `update` does not change state.
- [Transport liveness §3](05-transport-liveness.en.md#3-routemesh-and-clientserver) owns how the peer deadline is refreshed.

**Relocation Transfer and CAS**
- Connection-bound accepted work never ends up in a relocation envelope.
- A checksum mismatch on an assembled `relocationState` stage, or a limit excess under [07 §11](07-service-wire-schema.en.md#11-relocation-logical-stream), is an explicit failure — never a blind retry and never a partial-assembly restore.
- If the digest of the participant list the store knows about differs from the list recorded for the relocation, it ends as `RelocationDataLost`.
- Actor relocation commit changes the owner and the target Entry Spot membership atomically.
- Ready is never published before the owner commit, the restore/replay and timer restoration, the queue merge, and the dispatch switch have finished.
- Relocation adapter bytes are never interpreted as JSON or as a typed state contract.

**Terminal Completion**
- A pending-request result row (§11 Terminal Completion Tracking) doesn't treat a crash before the `Captured` CAS as durable replay. Rows are created only in the target commit batch, and the result CAS comes before `replyRelay`.
- Pending relay is never completed by a physical disconnect alone, without a `replyRelayAck`.

---

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 05. Transport Liveness](05-transport-liveness.en.md) · [Next: 07. Service Wire Protobuf Schema](07-service-wire-schema.en.md)
