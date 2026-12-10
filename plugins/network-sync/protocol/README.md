<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync wire

**Wire 2 (0.37.0, #6862, no compatibility)**: snapshots are sent as the binary `NetworkSyncObjectsV2` instead of the JSON `NetworkSyncSnapshotV1`. Input loses `last_snapshot_tick`. Input, Ping, Pong, and actions keep the JSON definitions below. The server and the client are deployed together at the same version.

The values and rules carried by `NetworkSyncObjectsV2` are owned by [Input and snapshot §4](../../../framework/doc/framework/common/spec/network-sync/05-input-and-snapshot.en.md#4-snapshot): `anchor` (the same values as `Anchor` below), `fragment` (`index`, `count`), `records` (object ID `u32`, value length, value bytes — the value is the `Codec` bytes as is, without base64), `removed` (object IDs, reliable packets only), and, on the first fragment only, `last_action_id`, `last_applied_input_tick`, `used_fallback_input`, `input_feedback`, and the value codec. The byte layout (field order, integer widths and byte order, length encoding, absence marking) has its single definition in `wire-v2.json`, which the implementation PR (#6862) adds together with fixtures and `validate.py`. In the JSON definitions below, `Snapshot`, `last_snapshot_tick`, and the delta paragraph record wire 1 (0.36.0).

`wire-v1.json` is the single definition of the packet names and payload fields. Every packet is an existing STREAM typed application one-way message encoded with the default `framework-json-v1` profile. In the fixtures, `packet` is the STREAM packet name and `payload` is the exact JSON payload text. Metadata outside the fixture entry is not part of the wire.

Every defined field is required. `?` allows an explicit `null`; omitting the field is not allowed. Fields listed under `optional` in `wire-v1.json` may be omitted; when present they follow their type (an optional field is not nullable unless its type ends with `?`). When one is omitted the receiver uses the default stated for that field. A reader that does not know an optional field ignores it, so adding one does not change the wire version. Unknown fields are ignored, and duplicate fields are rejected in every object. Strings are case sensitive. The game DTO defines the structure and nullability of each `game` value.

Input can carry `payload_codec` (in wire 1, Snapshot as well). An omitted or null value selects the original JSON representation for `input` and action `payload`. With `application/x-protobuf` or `application/x-msgpack`, those fields are padded base64 strings containing bytes from the selected Framework codec. The Input codec applies to every action in the packet. Binary senders always write the canonical lowercase content type. The receiver requires the packet codec to match its configured game payload codec. Both sides need binary codec support to use this mode.

The STREAM codec for all four packets is JSON. Packet names, Ping and Pong payloads, and timeline and feedback fields retain their existing representation. In binary mode the input byte limit applies to the complete JSON payload, and delta selection compares the base64 sizes of the encoded full and delta game values.

The wire 1 delta (`base_tick`, `delta`) is removed in wire 2 ([Techniques and coverage §5.1](../../../framework/doc/framework/common/spec/network-sync/10-techniques-and-coverage.en.md#51-delta-snapshot)).

| Definition type | Representation and range |
|---|---|
| `u64` | Decimal string without sign or leading zeros, 0..18446744073709551615 |
| `positive_u64` | A `u64` in 1..18446744073709551615 |
| `i64` | Decimal string without leading zeros or a plus sign, -9223372036854775808..9223372036854775807. `-0` is not allowed |
| `u16` | Decimal string without sign or leading zeros, 0..65535 |
| `string`, `bool` | JSON string, JSON boolean |
| `T[]` | JSON array of T |

`match_id` is an opaque match identifier. `epoch`, `tick`, `target_tick`, `last_snapshot_tick`, `last_action_id`, `last_applied_input_tick`, `probe_id` and `action_id` are a generation, a tick or an identifying sequence number. `last_action_id` is the last action accepted for this Actor in the epoch and is null before one is accepted; a reconnecting client continues from the next ID. `t1_us`, `hold_us`, `since_tick_us`, `arrival_margin_us` and `tick_us` are in microseconds. `tick_us` is positive and only `arrival_margin_us` may be negative. `tick` is the latest completed tick. `input_feedback` is the observation for that input, and `used_fallback_input` tells whether the last applied input tick used fallback input.

`u64`, `positive_u64` and `i64` are 64-bit integers within the ranges in the table, written as decimal JSON strings. `disposition` is written as a JSON string holding a name declared under `enums` in `wire-v1.json`, with matching case. Undeclared names, JSON numbers and numeric ordinal strings are rejected. Integer and enum representation follow [framework-json-v1 §5](../../../framework/doc/framework/common/spec/server/00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile).

`fraction_q16` is the floored view interpolation ratio multiplied by 65536, stored as an unsigned 16-bit integer in the range 0..65535; divide it by 65536 to recover the ratio.

The server maps each input acceptance reason to one `InputDisposition` (`ToWire` in `plugins/network-sync/server/Simulation/InputFeedback.cs`): `Accepted` → `Accepted`, `Late` → `Late`, `DuplicateTick` and `DuplicateAction` → `Duplicate`, and `WrongMatch`, `WrongEpoch`, `UnknownActor`, `InvalidSize`, `RateLimited`, `InvalidTick` and `TooFarAhead` → `Rejected`. `action_id` must increase per Actor within an epoch; an equal or lower ID is `Duplicate`. An Actor that leaves and rejoins, or a new epoch, starts a new sequence.

Validation: `python3 plugins/network-sync/protocol/validate.py`. It checks only the definition and the fixtures; it does not replace serializer conformance tests in each language.

`snapshot_us` (optional in `Anchor`, `u64`) is the interval in microseconds at which the server sends snapshots, `ceil(1,000,000 / snapshots per second)`; when it is omitted the client uses 50000 (50 milliseconds). See [Timeline anchor §1](../../../framework/doc/framework/common/spec/network-sync/03-timeline-anchor.en.md#1-anchor). A `Snapshot` carries either `state`, or `base_tick` with `delta` (the delta against the state of the snapshot at `base_tick` that the client acknowledged with `last_snapshot_tick`), never both. A client that cannot apply a delta needs a full-state request, whose packet is not defined yet.
