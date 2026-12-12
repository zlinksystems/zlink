<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync wire

Deploy the server and client with wire 2 together. The input, action values, Ping and Pong use typed STREAM JSON. Snapshots use the STREAM Raw packet `NetworkSyncObjectsV2`.

The snapshot anchor, fragment index, object records, reliable removals and first-fragment feedback follow [Input and snapshot §4](../../../framework/doc/framework/common/spec/network-sync/05-input-and-snapshot.en.md#4-snapshot). Every fragment identifies the codec for its object values. Each value carries the bytes produced by that codec. Envelope flags bit 5 is the value-less `reliable` mark, set only on reliable packets. The byte order, field widths, lengths and presence bits are defined in [wire-v2.json](wire-v2.json). The server encoder and Unity decoder use the same [golden fixtures](fixtures-v2.json).

| Envelope flags bit | Meaning |
|---:|---|
| 0 | `snapshot_us` field present |
| 1 | `last_action_id` field present |
| 2 | `last_applied_input_tick` field present |
| 3 | `used_fallback_input` |
| 4 | `input_feedback` field present |
| 5 | `reliable` packet mark |

[wire-json.json](wire-json.json) defines the typed JSON fields. A type ending in `?` admits explicit null. Fields listed in `optional` can be omitted. Duplicate fields are rejected and unknown fields are ignored. Names and enum values are case-sensitive. The game DTO owns the shape and nullability of its values.

| Type | JSON representation |
|---|---|
| `u64`, `u16` | Unsigned canonical decimal string within the integer width |
| `positive_u64` | Canonical decimal string for an unsigned integer greater than zero |
| `i64` | Signed canonical decimal string without a plus sign or negative zero |
| `string`, `bool`, `T[]` | JSON string, boolean or array of T |

When `payload_codec` is absent or null, the input and action values use JSON. With `application/x-protobuf` or `application/x-msgpack` they carry padded base64 from that codec. The same codec applies to every game value in a packet. The ingress limit applies to the complete JSON payload.

`fraction_q16` stores the floor of the view interpolation ratio multiplied by 65,536, capped at 65,535 and stored as an unsigned 16-bit integer. Divide the value by 65,536 when reading it.

The server maps input acceptance results to `InputDisposition` as follows.

| Server result | Wire value |
|---|---|
| `Accepted` | `Accepted` |
| `Late` | `Late` |
| `DuplicateTick`, `DuplicateAction` | `Duplicate` |
| `WrongMatch`, `WrongEpoch`, `UnknownActor`, `InvalidSize`, `RateLimited`, `InvalidTick`, `TooFarAhead` | `Rejected` |

`action_id` increases for each Actor within an epoch. An ID at or below the last accepted ID is `Duplicate`. An Actor that leaves and rejoins starts a new sequence, as does a new epoch.

`snapshot_us` is the interval between snapshot opportunities. The server announces the ceiling of 1,000,000 divided by the snapshot rate. The client uses 50,000 microseconds when the field is absent. [Timeline anchor](../../../framework/doc/framework/common/spec/network-sync/03-timeline-anchor.en.md#1-anchor)

Run `python3 plugins/network-sync/protocol/validate.py` to check the JSON and binary fixtures.
