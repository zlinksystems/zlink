---
title: "Service Wire Protobuf Schema"
---

# Service Wire Protobuf Schema

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 06. Service Wire Protocol](06-wire-protocol.en.md)

> **What this chapter answers** — how to write and change
> `framework/runtime/wire/schema/service-wire-v1.proto`: the package and version, field numbers,
> integer types, presence, enums, what the generated validator owns, how invalid input is handled,
> the durable envelope, the relocation logical stream and its limits, and the golden verification rules.
>
> **Contract ownership** — the `.proto` owns the shape of every message and field. This chapter owns
> the rules for writing the `.proto` and the two things the `.proto` cannot express: the byte layout of
> the durable envelope and the record layout and limits of the relocation logical stream. This chapter
> lists no command table, field list, field number, or enum value — open the `.proto` for those. The
> record layout and the meaning of each command belong to
> [06. Service Wire Protocol](06-wire-protocol.en.md). One principle governs all of it: use the standard
> protobuf generator and parser as they are, and do not build byte rules on top of them. The semantic
> rules are owned in one place, the generated validator.
>
> **Related contracts** — [06. Service Wire Protocol](06-wire-protocol.en.md) (record layout, command
> list, size bounds, verification requirements) ·
> [Message model §5](../00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile)
> (typed payload JSON) ·
> [09. JSON Storage Formats](../05-location-relocation/09-json-storage-formats.en.md) (storage formats not moved to protobuf)

| Section | Covers |
|---|---|
| [1. Normative File and Consumers](#1-normative-file-and-consumers) | where the `.proto` lives, the generators, the consumers |
| [2. Package and Version](#2-package-and-version) | package name, `wire_major`, required capability |
| [3. Message Layout](#3-message-layout) | `ServiceRecord`, the command oneof, the metadata and the payload |
| [4. Field Numbers and Enums](#4-field-numbers-and-enums) | numbering, `reserved`, enum numbers |
| [5. Integer Types](#5-integer-types) | how to choose varint or fixed, and the field comment |
| [6. Presence and Wrappers](#6-presence-and-wrappers) | `optional`, message presence, `oneof`, no wrapper messages |
| [7. Closed Enums and Value Validation](#7-closed-enums-and-value-validation) | enums, range, length and UTF-8 checks, bounds |
| [8. The Generated Validator](#8-the-generated-validator) | what it owns, `semanticConstraints` |
| [9. Invalid Input and Decode Results](#9-invalid-input-and-decode-results) | protobuf conventions, parse failure, ownership of decode results |
| [10. Durable Envelope](#10-durable-envelope) | the envelope is kept, protobuf body, format version 2, the formats that stay unchanged |
| [11. Relocation Logical Stream](#11-relocation-logical-stream) | record layout, chunk boundaries, CRC-32C, per-record buffer, limits |
| [12. Verification Requirements](#12-verification-requirements) | golden byte equality and change requirements |

## 1. Normative File and Consumers

`framework/runtime/wire/schema/service-wire-v1.proto` is a proto3 file and the sole normative
source of the service wire. It fixes the command IDs, the message layout, the field numbers and types,
the enum values, presence, the field bounds, and the durable bodies. The `zlink-wire` repository owns the
file ([06 §1 "Repository Boundary and Version Pinning"](06-wire-protocol.en.md#repository-boundary-and-version-pinning)).
The channel envelope header is fixed by the separate file `channel-header-v1.proto` and is outside this
chapter. Both files follow the same package-naming convention.

There are two consumers.

- **The standard protobuf generator.** It produces the message classes and the serialization and parsing
  code for C++, .NET, Java, and Node.js. The Framework puts no separate byte rules, no separate parser,
  and no hand-written encode or decode path on top of it.
- **The validator generator.** It produces the validator for the four runtimes from the `.proto` and the
  rule names written in its comments ([§8](#8-the-generated-validator)).

The comments in the `.proto` file are part of the normative text. A field comment carries the kind of
value and the rule name ([§5](#5-integer-types)), and the validator generator reads these comments. A
comment rule in the `.proto` that this chapter does not describe is a defect of this chapter.

## 2. Package and Version

The package is `zlink.framework.service.v1` and the C# namespace is `Zlink.Framework.Runtime.Protocol.ServiceWireV1`.

- **No record carries a magic, a major, or a version byte.** Every command starts with the same
  `ServiceRecord`, so nothing inside a record needs to identify the format.
- **The wire version is checked in exactly one place, `hello`.** The `wire_major` field of `Hello` carries
  the version, and a `hello` whose value differs from this implementation's value is rejected. No other
  record checks the version again. The premise is that only nodes deployed at the same version share a mesh;
  there is no negotiation.
- **The value of `wire_major` is `2`.** The service wire bytes changed incompatibly with the previous format.
- **The required capability is `framework-service-v15`.** The two have different roles: `wire_major` carries the
  version as a `hello` field, and the capability is the value admission requires. Where each value is checked is
  fixed by [06 §4](06-wire-protocol.en.md#4-admission-and-connection-fence).
- **A 0.36.x or older node does not connect to a 0.37.0 node.** The previous format's `hello` either fails to
  parse as the new `ServiceRecord` or is rejected because `wire_major` differs.
- **No message carries a `version` field.** The version of a durable format is set separately in [§10](#10-durable-envelope).

## 3. Message Layout

`ServiceRecord` is a message with a single `oneof command`, and it is the unit serialized into the head of a record ([06 §2](06-wire-protocol.en.md#record-layout)).
The field number inside the oneof is the command ID, and each command has its own message (`Hello`, `NodeSend`, ...).

- **The command ID equals the oneof field number.** A new command uses a number that has not been used.
- **Unused command IDs are `reserved`.** `ServiceRecord` declares the unused ID ranges as `reserved`, and they are
  never reused for another meaning. Which IDs are reserved and why is owned by the command table of
  [06 §3](06-wire-protocol.en.md#3-command-space); the `.proto` `reserved` declarations must match it (the generation check of [§12](#12-verification-requirements) compares them).
- **The head carries the command and the metadata together.** Metadata is a `MetadataFrame` field of the command
  message, and metadata is present when the field is present. The validator rejects a `MetadataFrame` with no entries; absent
  metadata has one form only, the absent field. There is no flag byte that determines the frame
  structure ([06 §2](06-wire-protocol.en.md#2-record-framing-and-decode)).
- **A command that does not allow metadata has no `metadata` field in the `.proto`.** The schema expresses the
  prohibition, so there is no separate validator rule.
- **The application payload is not carried inside `ServiceRecord`.** The payload is the bytes that follow the head in the
  record, and its content is the raw bytes the serializer produced. The Framework does not copy the payload bytes into
  `ServiceRecord` or into any other envelope. The packet name and the content type of the payload are carried by fields of
  the command message in the head. Whether a command's payload is `forbidden`, `optional`, or `required` is
  fixed by the message comment in the `.proto`, and the validator checks it against the presence of `payload_descriptor`.
- **Presence replaces control bits that carry meaning.** What the old flags byte fixed is expressed by the existence of a
  message or by an individual field. Whether a bound session tail is present is fact by the existence of the
  `bound_session_tail` message, and no `bool` copy of the same fact exists ([§6](#6-presence-and-wrappers)).

## 4. Field Numbers and Enums

- **Numbers start at 1, are dense, and declaration order is number order.** 0.37.0 is the first protobuf version, so the
  numbers of the earlier implementation are not inherited. `reserved` is used only when a field is deleted afterward.
  The exception is the command ID of `ServiceRecord`, which follows [§3](#3-message-layout).
- **When a field is deleted or its meaning changes, its number and name are left as `reserved`.** No other field reuses a
  deleted number.
- **Numbers fix the encode order and the golden bytes.** The official protobuf implementations write fields in number
  order, so the four languages produce the same bytes from the same value ([§12](#12-verification-requirements)). `map`,
  `extensions`, and `Any` are not used.
- **Enum 0 is always `*_UNSPECIFIED`.** An enum entry whose value was `n` in the old format gets number `n+1`. The enum
  entry comment records the old value. `UNSPECIFIED` is rejected when it appears on the wire ([§7](#7-closed-enums-and-value-validation)).
- **A `oneof` case gets `case number = ordinal + 1` in declaration order.** The old `conditional-union` is expressed as a
  `oneof` with one message per case, and a union selected by an external context is checked by one validator rule that the
  actual case matches the context ([§8](#8-the-generated-validator)).
- **The spec text names fields with the same snake_case names as the `.proto`.**

## 5. Integer Types

The type of an integer field is chosen by the distribution of its values. The `.proto` field type owns this rule, and
there is no per-field table.

- **The default is a varint type.** Counts, lengths, sequence numbers, counters, timestamps, and small values are `uint32`
  or `uint64`; signed values are `sint64`.
- **Only a field for which all four languages produce a random value or a hash is `fixed64` or `fixed32`.** Random tokens,
  random identities, random prefixes, and hashes such as CRC-32C, whose high bits can always be set, belong here. A field
  that any one language fills from a counter is a varint.
- **The field comment names the kind of value and one place that produces it.** The form is `// <kind of value> — <file:line>`.
  The file is where the value is first produced and may belong to any one language. When the kind changes, the type is
  decided again.
- **The range is checked by the validator, not by the field type.** Widths and ranges such as the old `u8`, `u16`, `minimum`,
  and `maximum` are not expressed by a protobuf type, so they remain checks in [§7](#7-closed-enums-and-value-validation).

## 6. Presence and Wrappers

- **Protobuf expresses presence.** A scalar that must distinguish absent from empty or zero is `optional`, a message
  field's presence is the existence of the message, and one-of-several is a `oneof`. The old `has*` fields and separate
  discriminator fields do not exist, because putting the same fact in two places creates a new consistency rule.
- **No `bool` copy of the same fact is kept where presence exists.** One side is the fact and the other is deleted.
- **`optional` is used only for a field with a meaningful absent-versus-empty distinction.** A field without that
  distinction has implicit presence; when missing it reads as 0 or empty, and the range check in
  [§7](#7-closed-enums-and-value-validation) decides.
- **Named types are not made into wrapper messages.** The old schema's named scalar types (integer, text, bytes) are placed
  directly as the field's scalar type, because a wrapper adds a tag, a length, and an allocation per field. The validator
  applies the range and format rules of a named type per field, and the name survives in the `.proto` comment and the
  validator rule name. A value made of more than one field (an identity such as `OperationId` or `RelocationId`) is a message.
- **"Absent" has one form only: the field is not there.** 0, an empty string, or an empty message is not another spelling of
  "absent". A field where absence carries meaning is `optional` or a message field; the legacy forms (0, empty value, 0/0 identity)
  are not used.
- **Only `oneof` is used, and `map` is not.** A map hides duplicates and order, so repeated entries are used. Sorting and
  uniqueness are the checks in [§7](#7-closed-enums-and-value-validation).

## 7. Closed Enums and Value Validation

- **An enum is a closed set.** The validator rejects an undeclared value and `UNSPECIFIED` after parsing. Only nodes of the
  same version communicate, so an open enum is not needed.
- **The validator checks the range of an integer.** The old `minimum`, `maximum`, `nonzero`, and the named bounds belong
  here. The name of a bound carries into a validator constant, and the same limit is never written with different numbers
  in two places.
- **The validator checks the byte length and NUL of a `string`.** A `string` must be UTF-8, and its length is a byte count,
  not a code point count.
- **The validator checks the item-count bound, the order, and the uniqueness of a `repeated` field.** The ordering uses the old
  `sorted.comparison` (canonical authority key bytes, UTF-8 bytes, wire value) unchanged. A list that is unsorted or
  contains a duplicate is rejected, not repaired.
- **The validator checks required fields.** A missing required scalar reads as the implicit default (0, empty), so for a
  field whose default is out of range the range check catches the absence, and for a field whose default is valid the field is
  made `optional` to distinguish it.
- **Two parties share the size bounds.** The maximum size of a record is enforced by the transport before allocation and
  bounds the allocation during parse. The head and the payload have separate bounds (the head size is known from the head length before parse). The item bounds inside
  them (for example the metadata total and the negotiated payload size) are checked by the validator after parse. The values
  are listed in [06 §2 "Decode Validation and Size Limits"](06-wire-protocol.en.md#decode-validation-and-size-limits).

## 8. The Generated Validator

The validator applies the semantic rules to a message after parse completes. The four runtimes use a validator generated
from the same `.proto` and rule names.

- **What it owns.** Presence of required fields, ranges and bounds, closed enums, UTF-8 byte length and NUL, order and
  uniqueness of lists, agreement between a `oneof` case and an external context, the per-command payload policy, and
  those of the 32 `semanticConstraints` that are decided by fields alone.
- **A rule has a name, a target field, and a check.** When a rule changes, the `.proto` comment and the validator rule change in
  the same change.
- **Rules decided by fields alone are checked by generated validator code; rules that need runtime state are checked by the
  owning section and the runtime.** For the latter (rules that need the current authority, a binding, or relocation state) the
  rule name and the literal tuple remain as generated constants, and the implementation follows the matching section of
  [06](06-wire-protocol.en.md). The relocation state machine is owned by
  [06 §10](06-wire-protocol.en.md#10-relocation-actor-membership-and-ready) and the runtime, and the validator checks only the field level.
- **The validator does not change the message.** A failure is a single protocol error
  ([06 §2](06-wire-protocol.en.md#2-record-framing-and-decode)). A record that fails validation does not reach the application.
- **Sameness is compared by parsed value.** A rule that decides "the same content", such as a retransmission check or a
  descriptor update, compares parsed values, not bytes. Byte comparison is used only in golden tests.
- **`payload-descriptor-frame`.** For a command that carries a payload, when `payload_descriptor` is present the bytes after the head
  (possibly 0 bytes) are the payload, and when it is absent the bytes after the head must be 0 bytes. Both directions are checked ([06 §2](06-wire-protocol.en.md#2-record-framing-and-decode)).
- **One place owns the validator rules.** The same rule is not rewritten in runtime code. When a rule is needed, add its name to
  the `.proto` comment and regenerate the validator.

## 9. Invalid Input and Decode Results

The service wire is an internal wire between hosts, and the version is confirmed equal at `hello`, so unknown fields and
duplicates are not rejected separately.

- **Unknown fields are skipped.** There is no raw scanner that rejects unknown fields.
- **A duplicate singular scalar field takes the last value.** Message-typed fields are merged. This is the protobuf rule, and no
  check rejects duplicates.
- **A record that fails to parse is discarded and a protocol error is observed.** A failure of the [§8](#8-the-generated-validator)
  validator after a successful parse is also a protocol error. A record that failed to parse does not recover its correlation by
  partial decoding. The caller completes by its own deadline. This one rule applies to every command.
- **A decode result owns copies only of the values that leave the call.** A reference to a temporary message or buffer used by
  the parse does not leave the decode call. This rule is common to all four languages; how a scratch buffer is reused is an
  implementation description.

## 10. Durable Envelope

Bytes that remain in storage outlive the process and need format identification and integrity. So the envelope is kept and only
the body becomes protobuf.

- **The envelope.** A 4-byte magic, a 1-byte formatVersion, 2-byte flags (big-endian), a 4-byte body length (big-endian), the
  protobuf body, and a 4-byte CRC-32C (Castagnoli) (big-endian) covering from the magic through the body. No flag bit is defined, so nonzero flags are rejected.
- **formatVersion is `2`.** A format 1 value is handled by "an unrecognized format fails explicitly"
  ([Redis Location Store §10](../05-location-relocation/02-location-store-redis.en.md#10-verification-requirements)), and there is no conversion path.
- **Three durable formats get a protobuf body, and their names end with `-v2`.** `instance-activation-recovery-v2` (`ZLIA`),
  `relocation-data-chunk-v2` (`ZLTC`), `relocation-manifest-v2` (`ZLTM`). The number in the name equals the formatVersion. Each body is
  the protobuf message of the same name. All three stay in the Relocation Store for at most 24 hours
  ([Redis Relocation Store](../05-location-relocation/03-relocation-store-redis.en.md)), so values written before an upgrade disappear once retention ends.
- **`authority-payload-v1` (`ZLAU`) does not change.** It is the `payload` of a Location Store authority record, so it lives as long as
  the object. It keeps formatVersion `1` and its current body layout; its format is owned by the authority record `payload` in
  [Location runtime §3.4](../05-location-relocation/01-location-runtime.en.md#34-how-different-languages-read-and-write-the-same-redis-record) and the shared golden.
- **An application payload carried by a Store value lives inside the body.** A Store value is not a wire record and has no payload after a head, so the body's
  `payload` bytes field carries the payload, and the same body's `payload_descriptor` carries the packet name and content type.
  `instance-activation-recovery-v2` and `creation-operation-terminal-v2` work this way.
- **`creation-operation-terminal-v2` is the protobuf message bytes as is, with no envelope.** An old v1 value starts with the version byte `1`,
  which protobuf reads as a tag for field number 0, so parsing fails and the old value fails explicitly. The Store does not
  interpret these bytes and only retains them, and the retention is until five minutes after the first deadline
  ([Location runtime §7](../05-location-relocation/01-location-runtime.en.md#7-creating-an-actor-or-user-spot)). So with no migration, deploy after
  the deadline plus five minutes of any in-flight creation. This sentence also belongs in the upgrade section of the 0.37.0 release notes.
- **The decoder checks the magic, the version, the length, and the checksum all before it parses the body.** Any mismatch is a
  failure, and there is no partial restore. The body's parse and validator follow [§8](#8-the-generated-validator) and
  [§9](#9-invalid-input-and-decode-results). The storage provider does not interpret these bytes.
- **Long-lived values keep their format.** `object-creation-intent` is not a standalone Store value but the `pendingCreation` field
  of the authority record, so it follows the authority JSON format and does not change. The format of `relocation-root-pointer` does
  not change either. The format of `aggregate-participant-mutation-bytes` and the participant ID rule do not change either, and
  [09. JSON Storage Formats](../05-location-relocation/09-json-storage-formats.en.md) owns them.

## 11. Relocation Logical Stream

`relocation-envelope-v2` is the logical stream that flows directly from source memory to the target. The stream is not one
protobuf message but a sequence of records, and one record is the following bytes in order.

1. **Header length.** A varint (the same length notation as protobuf length-delimited).
2. **Header.** A `RelocationRecordHeader` message of that length. It carries which record this is (the `record` oneof) and
   `payload_length`. The first record is the root.
3. **Payload.** The raw application payload of the `payload_length` bytes the header declared. It is 0 bytes when absent. The
   exception is join-relocation saved work (`record` case 15), whose payload is the bytes of the `.proto` message `JoinRelocationSavedWorkPayload`.

- **The `.proto` fixes the kinds of record, their order, and the header fields.** Only application-state and saved-work records
  carry a payload. The validator checks the order and uniqueness of each participant vector.
- **A chunk may split the stream at any byte boundary.** A cut inside the header length, the header, or the payload is allowed. The
  chunk size and transfer are fixed by [06 §9](06-wire-protocol.en.md#9-maintenance-capture-and-relocation-envelope) and
  [Relocation flow §4.2](../05-location-relocation/04-relocation-flow.en.md).
- **CRC-32C covers the whole stream bytes.** For every record the header length varint, the header, and the payload are all input. The source accumulates it as it builds the stream, and the target accumulates it as it
  receives and checks once at the end. Chunk boundaries and record boundaries do not affect the value.
- **The receiver parses the header with a standard parser and gathers that record's payload into one buffer.** No buffer for the whole
  stream is allocated. There is one buffer per record, released once the record is consumed. The header length must be at or below
  `relocationRecordHeaderBytes` (16,384 bytes), and the declared `payload_length` must be at or below the limits below. A value over a limit is
  rejected before any buffer is allocated.
- **Success is confirmed only at the last chunk.** The accumulated length and CRC-32C must equal the values the
  [Prepare](06-wire-protocol.en.md#relocation-manifest-and-direct-chunk-transfer) declared, the last record must be complete, and no
  byte may remain after the last record. A record that is incomplete at the last chunk, or a byte left after the last record, is a failure.
- **Validator constants own the fixed values of join-relocation saved work (case 15).** The payload descriptor packet name is
  `__zlink.actor.routed_join.recovery` and its content type is `application/x-zlink-actor-routed-join-recovery-v2`. Metadata is at most
  `joinRelocationMetadataBytes` (262,144 bytes = 256 KiB), measured as serialized protobuf bytes. The relocation content type is one of
  `application/vnd.zlink.actor-relocation.recreate` and `application/vnd.zlink.actor-relocation.snapshot`. Language code uses the generated
  constants instead of restating these values.
- **Join-relocation saved work (case 15) always carries `operation`, and the presence of `completion` alone requests the completion callback.** A routed
  join is a terminal-once operation, so the source issues an operation ID even without a deferred completion ([OperationId](../00-foundation/02-glossary.en.md)).
  When `completion` (an empty `JoinCompletionRequested`) is present the target runs the `onJoinCompleted` callback after recovery; when it is absent the target
  does not (for example an internal Entry re-entry after a Spot leave). The target never infers the callback from whether an operation ID exists (PM decision 2026-12-11, #66).
- **This section alone owns the limits.** The application state of one participant (the capture result) is at most 64 MiB and the relocation
  envelope (the whole stream bytes) is at most 256 MiB. All four languages use the same values. The source rejects at capture and the
  relocation result is `Blocked/StateIncompatible` ([Host relocation flow §13](../05-location-relocation/05-host-relocation-flow.en.md#13-relocate-completion-and-failure)).
  The target rejects with `ProtocolError` as soon as it reads the header or the declared total length, and the source's result is
  `Blocked/RelocationFailed`. The detail that a limit was exceeded goes only to logs and traces
  ([Framework error model §2](../00-foundation/07-framework-error-model.en.md#2-the-shared-errorkind)). Other documents and code do not
  rewrite these numbers; they point to this section.

## 12. Verification Requirements

- **The four languages produce the same encode bytes.** When the four languages encode the same value, the bytes equal the golden
  fixture byte for byte. If even one language differs, that is a defect in that language's implementation and is not relaxed to a
  decoded-value comparison.
- **Golden holds both valid bytes and rejected input.** Rejected input records parse failures and validator failures separately.
  A golden whose format changed has a name ending in `-v2`.
- **The `.proto` and the validator rules change together.** A change that adds a field, an enum value, or a command updates, in the same
  change, the `.proto` comment (kind of value, rule name), the validator rule, and the golden. A field without a comment fails the
  generation check.
- **Integer types must match the comment.** The check fails if a `fixed64` or `fixed32` field's comment kind is not random or hash,
  or if a random or hash field is a varint.
- **The relocation stream gives the same result when chunk boundaries change.** Input split at every byte boundary produces the same
  records and the same CRC-32C, and input over a limit is rejected with the same error.
- **The generated-output comparison and the `.proto` check run in the `zlink-wire` verification procedure.** A change that edits a
  generated file directly fails this check ([06 §12](06-wire-protocol.en.md#12-verification-requirements)).
- **A hot path command is not slower than the previous implementation.** The encode and decode of `actorSend`, `actorRequest`,
  `nodeSend`, and the like are measured on ws1 as an A/B against the previous implementation.

---

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 06. Service Wire Protocol](06-wire-protocol.en.md)
