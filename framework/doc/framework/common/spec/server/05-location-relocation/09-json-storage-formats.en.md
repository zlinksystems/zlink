---
title: "JSON Storage Formats"
---

# JSON Storage Formats

[Location·Relocation Topic Table of Contents](README.en.md) · [Spec Table of Contents](../README.en.md) · [Previous: 08. Location and Relocation Store (PostgreSQL)](08-location-store-postgresql.en.md)

> **What this chapter answers** — which of the long-lived values in the Location Store and the Relocation Store
> were not moved to protobuf, and which section owns each format: the Location Store authority key format, an index
> of the sections that own the stored JSON formats, and the bytes values whose format did not change.
>
> **Contract ownership** — this chapter owns the authority key format and the formats of two bytes values (the
> `aggregate-participant-mutation-bytes` and the participant ID rule). The rules of the
> other formats are set by the owning section in §2, and this chapter is the index that finds that section. The
> service wire messages and the durable envelope are owned by
> [07. Service Wire Protobuf Schema](../02-channel-transport/07-service-wire-schema.en.md).
>
> **Related contracts** — [01. Location Runtime](01-location-runtime.en.md) ·
> [02. Location Store (Redis)](02-location-store-redis.en.md) ·
> [03. Relocation Store (Redis)](03-relocation-store-redis.en.md) ·
> [06. Service Wire Protocol](../02-channel-transport/06-wire-protocol.en.md)

| Section | Covers |
|---|---|
| [1. Location Store Authority Key Format](#1-location-store-authority-key-format) | The rule for building Actor and Spot authority keys |
| [2. Storage Formats and Owning Sections](#2-storage-formats-and-owning-sections) | The formats that stay JSON, format names and owning sections |
| [3. Values Whose Format Did Not Change](#3-values-whose-format-did-not-change) | JSON records, bytes values, why they stay without migration |
| [4. Machine-Readable Literals](#4-machine-readable-literals) | The one storage-format JSON that remains in `zlink-wire` |

## 1. Location Store Authority Key Format

The store that records which node an object currently lives on is called the
[Location Store](../00-foundation/02-glossary.en.md#location-store). The rule for
building the authority key for an Actor and for a
[Spot](../00-foundation/02-glossary.en.md#spot) — a logical instance with an address and
state that stays reachable by the same global ID even if its running node changes — is
owned by this section, and the storage-format JSON in `zlink-wire` ([§4](#4-machine-readable-literals)) and the golden fixtures fix the same values.

| Object | Key format |
|---|---|
| Actor | `zla1:a:<byte-length>:<encoded-ActorId>` |
| [Spot](../00-foundation/02-glossary.en.md#spot) | `zla1:s:<byte-length>:<encoded-SpotRid>` |

- MeshName is not part of the key — it is stored only as the authority payload's current placement attribute.
- Percent encoding leaves RFC 3986 unreserved bytes as-is and represents everything else as uppercase hex.

## 2. Storage Formats and Owning Sections

The names below are the names under which the storage-format JSON of `zlink-wire` fixes the owning section's
norm as a machine-readable literal ([§4](#4-machine-readable-literals)). To learn what a value means, read the owning
section; when the owning section changes, the literal changes with it. A change that alters only one side is rejected by
the check or by review.

| Name | Owning clause |
|---|---|
| `frameworkJsonV1Profile` | [Message model §5](../00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile) |
| `authorityKeyFormat` | [§1 of this chapter](#1-location-store-authority-key-format) |
| `authorityStoreAccessProfile` | [Location runtime §6.1](01-location-runtime.en.md#61-read-and-cas) |
| `descriptorEnumerationProfile` | [Location runtime §4](01-location-runtime.en.md#4-finding-running-nodes-and-their-capabilities) · [§6.2](01-location-runtime.en.md#62-reading-multiple-pages-as-a-list-from-the-same-point-in-time) |
| `authorityStoreGenerationProfile` | [Location runtime §3.1–§3.3](01-location-runtime.en.md#3-values-distinguishing-re-creation-of-the-same-id-from-an-owner-change) |
| `authorityStoreDurabilityProfile` | [Location runtime §3.3](01-location-runtime.en.md#33-values-stored-in-the-current-location-record) · [§11](01-location-runtime.en.md#11-cleaning-up-store-records-when-a-host-shuts-down) |
| `ownerLeaseAuthorityProfile` | [Location runtime §4.1](01-location-runtime.en.md#41-validating-a-target-descriptors-owner-lease) · [§5](01-location-runtime.en.md#5-execution-rights-and-admission-during-a-store-outage) |
| `relocationRetentionPolicy` | [Redis Relocation Store §4](03-relocation-store-redis.en.md#4-result-per-operation) · [§5](03-relocation-store-redis.en.md#5-cancellation-errors-and-result-reconstruction) · [§6](03-relocation-store-redis.en.md#6-payload-publication-and-cleanup) |
| `relocationStorageProfile` | [Redis Relocation Store §2](03-relocation-store-redis.en.md#2-public-spi-and-responsibility-boundary)–[§6](03-relocation-store-redis.en.md#6-payload-publication-and-cleanup) · [06 §9](../02-channel-transport/06-wire-protocol.en.md#9-maintenance-capture-and-relocation-envelope) |
| `maintenanceAdmissionProfile` | [Host relocation flow §4](05-host-relocation-flow.en.md#4-conditions-checked-before-selecting-a-target) · [§5](05-host-relocation-flow.en.md#5-selecting-a-target-matching-the-mode) |

The service wire norms (the multipart payload, the relocation transfer checksum, the termination result, liveness) are owned
directly by the matching sections of [06](../02-channel-transport/06-wire-protocol.en.md), not by named profiles.

## 3. Values Whose Format Did Not Change

After the service wire moved to protobuf, the following values keep their format. Values left in a Location Store provider (Redis, etcd,
PostgreSQL) outlive a deployment, so a same-version deployment alone cannot change them, and no path converts an older format by reading it
([02. Location Store (Redis) §10](02-location-store-redis.en.md#10-verification-requirements)).

- **Location Store records and Authority records.** Canonical JSON. `recordVersion` is a field inside the JSON, so it is not used to tell formats
  apart ([01. Location Runtime](01-location-runtime.en.md)). The `pendingCreation` of an authority record (`object-creation-intent`) is not a
  standalone Store value but a field of that record, so it follows the same JSON format.
- **The stored relocation phase.** JSON.
- **`framework-json-v1`.** It is the public codec of the application payload, not a storage serialization
  ([Message model §5](../00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile)).
- **`relocation-root-pointer`.** The format does not change.
- **`aggregate-participant-mutation-bytes`.** The body bytes stored by a participant's membership-change record. The length is at least 1 byte and at most 1 MiB. The
  length prefix is not stored in the record, and on the service wire the length of the protobuf `bytes` field takes its place. The size limit and the SHA-256 apply to the
  body bytes ([Location runtime §8.3](01-location-runtime.en.md#83-storage-format-of-aggregate-records-and-the-participant-inventory)).
- **The participant ID rule.** The participant inventory is the participants sorted by the UTF-8 bytes of the canonical authority key in ascending order and
  numbered from 0 (`index`), and the participant ID of saved work is `index + 1`. Saved-work entries are sorted and unique by `(participantId, order)`.
- **Store values that became protobuf are outside this chapter.** The format of a value such as `creation-operation-terminal-v2` is owned by
  [07 §10](../02-channel-transport/07-service-wire-schema.en.md#10-durable-envelope). The `ZLAU` envelope carried by the `payload` field of an authority record (`authority-payload-v1`, unchanged) is owned by [Location runtime §3.4](01-location-runtime.en.md#34-how-different-languages-read-and-write-the-same-redis-record). This chapter treats `payload` as opaque bytes.

## 4. Machine-Readable Literals

There is no service wire schema JSON. `zlink-wire` keeps one JSON file that fixes the storage formats this chapter indexes. The literals in that file keep the
owning clauses of [§2](#2-storage-formats-and-owning-sections) in a form a machine can compare, and an owning clause and its literal change in the same change.

---

[Location·Relocation Topic Table of Contents](README.en.md) · [Spec Table of Contents](../README.en.md) · [Previous: 08. Location and Relocation Store (PostgreSQL)](08-location-store-postgresql.en.md)
