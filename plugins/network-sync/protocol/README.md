<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync wire v1

`wire-v1.json` is the single definition of the packet names and payload fields. Every packet is an existing STREAM typed application one-way message encoded with the default `framework-json-v1` profile. In the fixtures, `packet` is the STREAM packet name and `payload` is the exact JSON payload text. Metadata outside the fixture entry is not part of the wire.

Every defined field is required. `?` allows an explicit `null`; omitting the field is not allowed. Fields listed under `optional` in `wire-v1.json` may be omitted; when present they follow their type (an optional field is not nullable unless its type ends with `?`). When one is omitted the receiver uses the default stated for that field. A reader that does not know an optional field ignores it, so adding one does not change the wire version. Unknown fields are ignored, and duplicate fields are rejected in every object. Strings are case sensitive. `json` is a JSON payload owned by the game; its structure and nullability are defined by the game DTO. Byte sequences use the padded base64 string of the default profile.

The delta snapshot extension keeps the `NetworkSyncSnapshotV1` packet name and requires the server and client to be upgraded together without compatibility support (decided: PM ruling 2026-12-07). Delta snapshots are defined in `wire-v1.json` with `base_tick` and `delta`, and the server (`server/Server/WireMessages.cs`) and the client (`WirePackets.cs`) implement them.

## Delivery and acceptance

- The client sends maintained input in `NetworkSyncInputV1` on unreliable channel 0. It sends an empty `actions` array and repeats the latest restored snapshot tick in `last_snapshot_tick`. A client that needs a new full snapshot repeats `null` in this field.
- The client sends one-shot actions in `NetworkSyncActionsV1` with a reliable Send. The payload consists of `match_id`, `epoch`, `target_tick`, and a nonempty `actions` array. Each entry has the existing `action_id`, `payload`, and original `view`. A batch can reach the server before or after the maintained input for its target tick. The server applies the existing action-ID and late-action rules independently of held-input receipt. Both packet types have a 4,096-byte ingress limit and independent 120-packet-per-second limits per Actor. The `Input.actions` field remains readable for legacy senders. Deploy clients that send `NetworkSyncActionsV1` with a server that recognizes that packet.
- The server sends periodic full and delta snapshots on unreliable channel 1. The first full snapshot on join, rebind, or epoch change and the full snapshot that restores a lost baseline use reliable Send. The server continues to send periodic snapshots while waiting for acknowledgment. If the UDP layer rejects a periodic snapshot because the encoded header plus payload exceeds 890 bytes, the server sends it reliably and increments `zlink.network_sync.snapshots.oversize_reliable`.
- The server only uses acknowledgment values from newer admissible input ticks and keeps a delta baseline only if the client acknowledges a retained snapshot. The client discards snapshots whose tick is older than or equal to the latest snapshot seen in the current epoch. STREAM connections that downgrade the unreliable modifier use ordinary Send.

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

`snapshot_us` (optional in `Anchor`, `u64`) is the interval in microseconds at which the server sends snapshots, `ceil(1,000,000 / snapshots per second)`; when it is omitted the client uses 50000 (50 milliseconds). See [Timeline anchor §1](../../../framework/doc/framework/common/spec/network-sync/03-timeline-anchor.en.md#1-anchor). A `Snapshot` carries either `state`, or `base_tick` with `delta` (the delta against the state of the snapshot at `base_tick` that the client acknowledged with `last_snapshot_tick`), never both. A client that cannot apply a delta requests full state by putting `null` in `last_snapshot_tick`.
