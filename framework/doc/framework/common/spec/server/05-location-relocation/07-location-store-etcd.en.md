---
title: "Official etcd Location Store Provider"
---

# Official etcd Location Store Provider

[Location·Relocation Topic Table of Contents](README.en.md) · [Spec Table of Contents](../README.en.md) · [Previous: 06. Failure Handling And Failover Scope](06-failure-failover-policy.en.md)

> Defines what the official provider that keeps the Location Store in an etcd cluster replicated by
> consensus (Raft) must follow: the deployment, the key and byte format providers in different
> languages must read from each other, how Store time is produced, and the implementation rules
> for each SPI operation.

## 1. etcd Provider Overview

The [Location Store](../00-foundation/02-glossary.en.md#location-store), the store that several nodes
use together to confirm the current owner and state, must not lose successful mutations after a
failover ([Location Store SPI §1](02-location-store.en.md#1-scope-and-audience)). A store
with asynchronous replication can lose writes that already returned success when the primary changes.

A member of an etcd cluster that votes and confirms records is called a voter. etcd returns
success for a write only after a majority of voters confirm the record. As long as a majority of
voters operate normally, successful mutations and generation counters therefore remain even when
the leader changes. This provider implements the SPI on top of that property.

The following documents own what this document doesn't define.

| Content | Owning document |
|---|---|
| Common results and size limits of the three operations (exact read, conditional atomic batch, snapshot scan) | [Location Store SPI §2~§6](02-location-store.en.md#2-responsibilities-of-the-public-spi) |
| Owner lease, execution right and release wait | [Location runtime §5~§6](01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage) |
| Operational limits on Store clock error | The clock operational limits in [Location Store SPI §1](02-location-store.en.md#1-scope-and-audience) |

The Framework passes this provider the same keys and bytes as any other provider, and Framework
behavior doesn't depend on the provider kind. The official extension of each language (C++,
.NET, Java, Node.js) provides this provider, and Kotlin uses the Java provider. So that providers
in different languages can share the same cluster, the format in §3 is a **MUST-level public
contract**; if the code disagrees, the code is fixed.

Responsibilities divide as follows.

| Actor | What it decides or does |
|---|---|
| Application | Creates the provider and registers it with the Framework. Doesn't call SPI operations directly. |
| Framework | Calls the SPI with keys, bytes, conditions, and retention. Owns generation issuance and execution-right decisions. |
| etcd provider | Stores in the §3 format, decides expiry by the Store time in §4, and builds SPI results. |
| Location server (`zlink-location`) | Runs with etcd embedded. Initializes a new namespace, advances the Store time key, and deletes expired records (§4, §8). Doesn't decide owners or execution rights. |
| Operator | Starts the Location servers and follows the deployment and recovery procedures in §2. |

## 2. Deployment Requirements

If the requirements in this section aren't met, the store can roll back even while the provider
behaves correctly. The Framework and the provider don't check these requirements; meeting them is
the operator's responsibility.

- **Run 3 or 5 voters, placed on different physical hosts.** If a majority of voters stops at the
  same time, writes stop and no record is lost. If voters share a physical host, one host failure
  becomes a majority failure.
- **Keep the data directory on persistent storage where fsync works.** Don't use the setting that
  disables fsync (`--unsafe-no-fsync`). A change that a majority confirmed could otherwise be lost
  together in a power failure.
- **Replace members one at a time with etcd runtime reconfiguration.** Remove the member to be
  replaced from the cluster, add it as a new member, start it with an empty data directory, and
  proceed to the next replacement only after catch-up finishes. Don't rejoin a member that lost its
  data under its previous member ID. If a member that lost records counts toward the majority under
  its previous ID, an already confirmed record can drop out of the majority.
- **Use a cluster restored from a backup snapshot as a recovery of the same namespace only when the
  snapshot contains the last successful mutation.** A snapshot taken after all writers stopped, with
  no writes resumed afterward, qualifies. Use any other snapshot only for investigation and data
  extraction. `--bump-revision` raises only etcd's internal revision and doesn't restore counter or
  authority values, so it doesn't replace this condition.
- **When restoring, or when emptying and creating again, use an `--initial-cluster-token` that has
  never been used, and confirm that the new cluster's cluster ID differs from the previous
  cluster's.** etcd derives the cluster ID from the member configuration and the token, so creating
  a cluster with the same inputs can produce the same ID again. The property in §3.4 that versions don't match another cluster's versions depends
  on this procedure. While restoring, block access to the previous cluster and its writers.
- **The provider connects only to the configured cluster endpoints and uses only linearizable
  reads.** A serializable read returns the connected member's local state, so a member separated
  from the majority can return an old value as success.
- **Every voter is a Location server.** Don't connect the provider to an etcd that isn't a Location server.
  Nothing advances Store time there, so leases don't expire (§4.1).
- **Configure and confirm that the local monotonic rate of the hosts that run Location servers is at most
  1.0005 (§4.1).**
- **etcd settings follow the lower bounds in §9.2.**

## 3. Storage Format

The format in this section is a MUST-level contract that providers in different languages must
follow to read each other's records in the same cluster. Keys and value bytes passed by the Framework are stored as-is; the
provider doesn't interpret or change them.

### 3.1 Key Layout

One Framework key is stored as two etcd keys. The small metadata key holds the expiry time and
payload length, and the payload key holds the value bytes. This lets condition decisions read only
the information they need: even if 2,048 Version conditions each point at a 1 MiB value, the
decision step doesn't read those payloads.

| etcd key | Byte composition | Value |
|---|---|---|
| Metadata | `namespace` · `0x00` · `m` · `0x00` · Framework key | 14 bytes per §3.2 |
| Payload | `namespace` · `0x00` · `p` · `0x00` · Framework key | Value bytes passed by the Framework |
| Store time | `namespace` · `0x00` · `c` | 8 bytes per §3.3 |

`namespace` is UTF-8 `1..64` bytes received as a provider creation option and doesn't contain
`0x00`. The Framework key is appended as-is without escaping. Because the leading part has a fixed
length for each namespace, keys can be told apart. The longest etcd key is `64 + 3 + 1024 = 1091`
bytes.

The metadata key and payload key are always created, changed, and deleted together in the same
transaction, so their `mod_revision` is always the same. If only one of them exists, or their
`mod_revision` values differ, the storage format is damaged and the provider returns a Store
failure. It doesn't return this as `Missing`.

### 3.2 Metadata Format

```text
offset 0   u8      formatTag     // 0x01. Any other value is a Store failure
offset 1   u8      flags         // bit 0: has expiry. Other bits are 0
offset 2   u64 BE  expiresAtMs   // Expiry time in milliseconds of Store time. 0 if no expiry
offset 10  u32 BE  payloadLength // Byte length of the payload key (0..1,048,576)
```

`expiresAtMs` is the Store time of the commit that wrote the record plus the retention, rounded up
to milliseconds. If `payloadLength` differs from the actual payload length, it is a Store failure.

**Stored times are at most 9,223,372,036,854 (2262-04-11T23:47:16.854Z).** This is the largest
millisecond time of C++ `std::chrono::system_clock::time_point`, the narrowest public time type of the
four languages, when it is represented as signed 64-bit nanoseconds. If a
`Put`'s `expiresAtMs` would exceed this value, the provider rejects the batch as a caller input error
and writes nothing. If a read `expiresAtMs` or Store time exceeds this value, it is treated as a
damaged storage format and a Store failure is returned.

### 3.3 Store Time Key Format

The value of the Store time key holds the time in milliseconds as an **8-byte big-endian unsigned
integer**. §4 defines what the value means.

### 3.4 `StoreVersion` Format

The version the provider returns is the following ASCII string.

```text
e1:<cluster id>:<mod revision>
// cluster id   : cluster_id from the etcd response header, as 16 lowercase hex digits
// mod revision : the key's metadata mod_revision in decimal without leading zeros
```

Because etcd revisions keep increasing within a cluster, a previous version doesn't reappear even
when the same key is deleted and recreated. If the restore procedure in §2 is followed, it also
doesn't match another cluster's versions. The Framework doesn't interpret this string. Providers in
other languages must produce the same string from the same record to judge each other's
conditions, so the format is fixed as above.

## 4. Store Time

etcd has no provider wall clock (`StoreNow`) as the SPI requires. This provider uses the value of
the Store time key stored in etcd as `StoreNow`. The `StoreNow` of every read, commit, and scan page,
and every expiry decision, is based only on this value. The clock of the host running the provider
instance isn't used in its place.

**Expiry isn't implemented with etcd leases (TTLs whose remaining time the server manages).** An etcd
lease doesn't return the `StoreNow` and the per-record expiry time that the SPI requires as one
observation, and it extends the remaining time when the leader changes.

### 4.1 Properties of Store Time

**The increase of Store time has an upper bound relative to real elapsed time.** If the local
monotonic clock of the host running the Location server advances at no more than `ρ`
times the rate of real time, then over any real time interval `L` Store time increases by at most
`ρ × L + 1 s`. The 1 s is the most a single write can add (§4.2). This document takes `ρ` as 1.0005.
This value is
an operational upper bound. The local monotonic clock is subject to rate correction by the time
synchronization tool, and the default correction limits of the operating system and tool can be
larger (for example, chrony's default maximum slew rate is larger than 0.05%). The operator
configures and confirms that the rate of the Location server hosts, combining the time
correction limit and hardware clock error, is at most 1.0005. A
lease expires by Store time, while an owner that is left alone measures when to close new work with
its own local monotonic clock. So if Store time runs faster than real time, another owner can release
an object that is still running before that owner closes. Conversely, if Store time runs slowly or
stops, the lease only expires late and executions don't overlap.

So Store time doesn't copy the host's wall clock value. The Location server adds only the
elapsed time it measured itself, and no more than 1 second at a time. Even if all Location
servers stop and restart, or one server pauses for a long time after reading and
then writes, Store time doesn't jump forward at once.

**Store time doesn't catch up when it falls behind.** It falls behind real time by the time the servers
were stopped and by the time the writes took, and a server never adds that time to a later write. Falling behind is the
safe direction, and the remaining time of a lease is the difference of two Store times from the same
read, so how far Store time is behind doesn't affect it. Running faster than real time to catch up would
use up the allowance in the formula below.

[Location Store SPI §1](02-location-store.en.md#1-scope-and-audience) requires the sum of
the amount the Store clock jumps forward and the difference in progress of node local monotonic
clocks to stay within the fencing margin. The longest interval involved in deciding one lease is
the time from the old owner's last successful renewal to the release by another host, that is
`owner isolation timeout + margin`. A domain that uses this provider must satisfy the following.

```text
(ρ − 1) × (owner isolation timeout + margin) + 1 s + D ≤ margin
// ρ : upper bound on the local monotonic rate of Location server hosts (1.0005)
// D : difference in local monotonic progress between owner and releaser nodes over that interval
```

With the default settings (owner isolation timeout 60 s, margin 5 s), the first two terms add up to
about 1.03 s, so `D` may be up to 3.9 s. The Framework checks this formula at startup with `D` as 0
([Location runtime §5](01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage)).
The operator confirms the part that comes from a `D` above 0. For example, startup fails with a TTL of
7 days and a margin of 5 s, because the first term alone exceeds 300 s.

**If Store time stops, leases don't expire.** Even when the Location server keeps handling reads and
writes, if only the updates of Store time stop, the lease of a dead owner doesn't expire meanwhile and the
release wait doesn't advance, so re-creation on another node and relocation cleanup that depends on
expiry don't start. Executions don't overlap; only availability drops. Successful reads and writes aren't
evidence that Store time is advancing, so the operator monitors that the Store time key is updated.

### 4.2 Update Procedure of the Location Server

- **Store time isn't updated inside provider instances.** Running the same procedure in provider
  instances would still satisfy the bound in §4.1. But then every host running the application
  would have to meet the `ρ` condition, and the Store time key would be read every
  second as many times as there are hosts. Updates are limited to a few hosts the operator manages,
  and initialization (§4.3) and expiry cleanup (§8) live in the same server.

Each Location server repeats the following.

1. Read the Store time key with a linearizable read. Call the local monotonic time when the response
   arrived `a`, the value read `C`, and its `mod_revision` `v`.
2. When 1 second has passed since `a`, read it again. If the `mod_revision` differs from `v`, another
   server updated it; start again from step 1 with this value.
3. If it is the same, compute the amount to add `e = min(b − a, 1000)` (milliseconds, rounded down),
   where `b` is the local monotonic time just before sending the write.
4. Write `C + e` to the Store time key on the condition that its `mod_revision` is still `v`. On success,
   take the time when the response arrived as the new `a`, `C + e` as the new `C`, and the written
   `mod_revision` as the new `v`, and go to step 2. If the condition is false or no result arrives, start
   again from step 1.

The procedure produces the bound in §4.1 for the following reasons.

- `a` is a time after `C` was written and `b` is a time before the new value is written, so `b − a`
  measured by the local monotonic clock doesn't exceed `ρ` times the real time elapsed between the
  two writes.
- One write adds at most 1 second. Because a write requires seeing the value unchanged for
  1 second of local monotonic time in step 2, two consecutive writes, by whichever server, are at
  least `1/ρ` seconds apart in real time. So an interval `L` contains at most `ρ × L + 1` writes, and
  the increase is at most `ρ × L + 1 s`.
- If `b − a` is longer than 1 second (the server paused after reading), only 1 second is added, so
  Store time only falls behind.

When several Location servers run together, the conditions in steps 2 and 4 make only
one of them write, about once per second.

This procedure only advances Store time and doesn't decide owners, leases, or
generations. The Framework and SPI commits decide execution rights.

### 4.3 Initializing a New Namespace and Loss of the Store Time Key

The Location server creates the Store time key only once, when it first opens a new namespace. It sends
the comparison that the namespace has no keys at all and the creation of the Store time key in one
transaction, and the first value is the host wall clock. Even when several servers start at the same
time, only one succeeds. Reading first and writing separately would let another initialization or write
come in between.

The update procedure (§4.2) doesn't create the Store time key. If the Store time key is missing in a
namespace that has other keys, the Location server writes nothing and reports an error, and the
provider returns a Store failure for every operation. Recreating Store time would start it from a
smaller value than before and could change the meaning of expiry times already recorded, so the
same namespace isn't initialized again.

Errors and logs that the Location server prints don't contain passwords, certificate contents, or etcd response
bodies.

## 5. Exact Read

The provider reads the Store time key, the metadata key, and the payload key together in one
linearizable read-only transaction. The three values are an observation at the same revision. With
the Store time value `c`, the result is as follows.

| Observation | Result |
|---|---|
| No metadata, no payload | `Missing(c)` |
| `expiresAtMs ≤ c` | `Missing(c)` |
| Not expired | `Found(payload bytes, version, expiry, c)` — version per §3.4 |
| No Store time key, only one of the two keys, `mod_revision` mismatch, unknown `formatTag` | Store failure |

## 6. Conditional Atomic Batch

An etcd transaction can apply writes depending on comparison results but can't compute new values
from what it read. So the provider first reads to decide the conditions and compute new values and
expiry times, then sends a transaction that applies only if the metadata of the keys used in the decision
is unchanged and the records that hadn't expired still haven't.

A **decision key** is a key that a condition names or that an `Add`
([SPI §4.1](02-location-store.en.md#41-capacity-counters)) changes. `Add` computes its new value from the
current one, so even without a condition the provider compares that the key is unchanged.

```mermaid
sequenceDiagram
    participant P as etcd provider
    participant E as etcd cluster
    P->>E: Read Store time and the decision keys at once
    E-->>P: Values at the same revision (Store time c)
    Note over P: Decide every condition at c. If any is false, end with Conflict(c)
    P->>E: Transaction that compares unchanged decision keys and non-expiry of records, and carries every write
    alt All comparisons true
        E-->>P: Applied (revision r)
        Note over P: Return Applied(version, c)
    else Any comparison false
        E-->>P: Not applied
        Note over P: Decide again with newly read values
    end
```

1. **Read for the decision.** The provider reads the Store time key and the metadata key of every
   decision key in one linearizable read-only transaction. Call the response's revision `R` and the
   Store time value `c`. The decision needs the payload of these two kinds of keys.
   - A key of a `Value` condition that hasn't expired and whose `payloadLength` equals the expected byte length
   - A key of `SumAtMost` or `Add` that hasn't expired and whose `payloadLength` is 19 or less. `2^63-1` has 19
     digits, so a longer value isn't a counter and needn't be read.

   The provider reads a payload in the same transaction as the metadata, or afterwards at revision `R`. Both
   return values of the same revision, so the result is the same. A payload read together is requested before the
   metadata is known, so one that isn't needed can arrive. The provider reads together only as many payloads as
   keep a response of maximum-size values within the receive limit in §9.2, and uses a payload that isn't needed
   neither for the decision nor for the damage check. If the read at `R` fails because of compaction, step 1 is
   performed again.
2. **Condition decision.** If the `formatTag` in any metadata read in step 1 is unknown, or a payload that step 1
   needs for the decision is missing or its length or `mod_revision` differs from the metadata, end with a Store failure.
   Then decide by the definitions in [SPI §4](02-location-store.en.md#4-conditional-atomic-batch)
   at `c`.
   - `Missing` is true if there is no metadata or `expiresAtMs ≤ c`.
   - `Version` is true if not expired and the version built from the read metadata equals the
     expected value.
   - `Value` is true if not expired and the payload bytes equal the expected bytes. If
     `payloadLength` differs from the expected byte length, it is false.
   - `SumAtMost` and `Add` follow [SPI §4.1](02-location-store.en.md#41-capacity-counters). The value of a key
     without metadata or that has expired is `0`, and a value whose `payloadLength` is over 19 isn't a canonical
     decimal.

   Conditions are decided in the order in which the request lists them, and the first of these results ends the decision.
   If a condition is false, return `Conflict(c)`, and if a value that `SumAtMost` read isn't a valid counter, return
   `Corrupt(c)`. Only when every condition is true is `Add` computed, and if the value read or
   the result is outside the range of SPI §4.1, return `Corrupt(c)`. Neither result writes anything. A commit checks §3.1 damage only for keys
   whose payload the decision needs. Damage on other keys is surfaced as a Store failure by that key's exact
   read.
3. **Apply transaction.** The provider sends one transaction that carries all of the following
   comparisons.
   - The Store time key exists (`create_revision > 0`). If not, the comparison is false, and step 1,
     performed again, ends with a Store failure.
   - If any decision key that hadn't expired in step 1 has an expiry time, the Store time key's value is less
     than the earliest of those expiry times written as 8-byte big-endian. Because it is fixed-length
     big-endian, etcd comparing the value byte by byte gives the same result as comparing the
     numbers. If there is no such key, Store time isn't compared.
   - For each decision key, the metadata state is the same as in step 1. A key that didn't exist
     still doesn't (`create_revision = 0`), and a key that existed has the same `mod_revision`.
     Because the two keys always change together, the payload isn't compared separately.

   As the writes to run when every comparison is true, it carries the metadata and payload key
   writes of each `Put` and the deletion of both keys for each `Delete`. `Add` writes its computed value as a
   `Put` without expiry. A `Put`'s `expiresAtMs` is
   `c` plus the retention rounded up to milliseconds, or no expiry if there is no retention.
4. **Result.** If the transaction is applied, every write has the same revision `r`. Each `Put`'s version is `e1:<cluster id>:r`, and
   `Applied` returns those versions and `StoreNow = c`. If any comparison is false, nothing was
   applied, so step 1 is performed again. The apply transaction can carry the reads of step 1 as the operations to
   run when a comparison is false. That response is a linearizable read at one revision, so it serves as the result of
   step 1, and only the payloads it didn't read are then read at that revision.

**`Conflict` and `Corrupt` come only from the decision in steps 1~2.** A step 3 comparison can be false not only
because a decision key changed but also because a decision key expired in the meantime, so that
alone doesn't show that the caller's condition is false. Steps 1~2, performed again, decide.

**The step 1 decision still holds at the time of application.** So the commit isn't performed again
just because Store time was updated in between, and even a large batch doesn't compete with the
Store time update interval.

- A key for which `Missing` was true is, by the comparison, still absent or the same expired record,
  and an expired record stays expired as Store time increases.
- A key for which `Version` or `Value` was true, and a counter key whose value was read, hasn't expired at the
  time of application, by the Store time comparison.
- The expiry time of a new `Put` is based on `c` at the read, so it is earlier than or equal to one
  based on Store time at the time of application. The `StoreNow = c` that `Applied` returns is the
  same observation as this calculation.

If the operation timeout or cancellation is reached while performing it again, end with a Store
failure. If the result of a sent transaction wasn't received, whether it committed is unknown, and
[SPI §6](02-location-store.en.md#6-cancellation-result-loss-and-errors) applies.

### 6.1 Sending Several Batches in One Transaction

When batches that change the same counter are sent separately, only one applies, and the comparisons of the others are
false, so they are performed again. A provider can therefore process several batches that overlap on one instance with
one read and one apply transaction. **The result of each batch is the same as when the batches run one at a time in the
chosen order.**

- **Batches that can be combined.** A batch isn't combined with an earlier one if it decides on or changes a key that the
  earlier one changes with `Put` or `Delete`. If the earlier batch changes a key with `Add`, the later one is combined
  only if it uses that key only in `SumAtMost` and `Add`. The unique keys and the encoded size of the whole group don't
  exceed the limits of a single batch (§9.1).
- **Decision.** Step 2 is decided for each batch separately, and damage is checked only on the payloads that the decision
  of that batch needs. A counter's value includes the `Add` of the batches accepted
  before it. A `Conflict`, `Corrupt`, storage format damage or input error of one batch doesn't change the result of
  another.
- **`Add` on the same key.** The `Add` of each accepted batch is applied in order and checked against the range of SPI §4.1,
  and the transaction writes only the last value, once per key. etcd rejects a transaction that writes the same key twice.
- **When the result is returned.** A `Conflict` or `Corrupt` decided on a value that includes an earlier batch's `Add` is
  returned after the apply transaction is applied. Every key used for that decision is also part of the step 3
  comparisons. Otherwise another key could change in the meantime, and the `Conflict` returned would not have been correct
  at any moment. If a comparison is false, the earlier batch wasn't applied either, so
  every batch whose result hasn't been returned is decided again.
- **Cancellation and timeout.** When one batch is cancelled or reaches its time limit, only that batch ends. Before the
  apply transaction is sent, the batch leaves the group and the remaining ones are decided again. After it is sent,
  whether that batch committed is unknown, and the transaction isn't cancelled, for the sake of the other batches.
- **Result loss.** If the result of the apply transaction isn't received, every batch whose result depends on that
  transaction ends with an unknown commit (§10).

## 7. Snapshot Scan

On the first page, the provider reads the Store time key in one linearizable read-only transaction
and fixes the response's revision as `R` and the Store time as `c0`. This `(R, c0)` is the
snapshot. Every page, including the first, reads metadata keys and payload keys at revision `R`,
returns `StoreNow = c0`, and also decides expiry by `c0`
([SPI §5](02-location-store.en.md#5-size-bounded-snapshot-scan)).

- Metadata keys are read in order from the prefix range, at most 1,000 at a time. Keys with
  `expiresAtMs ≤ c0` are skipped. The items to put in the page are chosen first by the metadata's
  `payloadLength`, and only those payloads are read. If a read payload is missing or its length or
  `mod_revision` differs from the metadata, it is a Store failure. A key with only a payload and no
  metadata isn't found by scan; that key's exact read surfaces it. The page bound is the SPI's
  1,000 items and encoded 4 MiB.
- The cursor holds the last processed Framework key as the progress position. Skipped expired keys
  count as processed, and an item that didn't fit because of page size is processed again on the
  next page. The cursor also holds the cluster id, namespace, prefix, `R`, and `c0`. A cursor from
  another cluster or another namespace is `Expired`.
- The cursor encoding is **implementation discretion**. A cursor comes back only to the provider
  instance that issued it, so it doesn't need to be readable across languages. Its length respects
  the SPI's 4,096-byte limit, and the §12 tests confirm that it fits within the limit while holding
  the fields above.
- A snapshot is valid for 5 minutes, measured by the local monotonic clock of the provider instance
  that sent the first page's read request, starting when it sent that request. `Expired` is returned
  if the five-minute validity has elapsed, or if revision `R` has been removed by compaction (etcd
  `ErrCompacted`). If
  compaction happens after reading metadata and before reading payloads, that page is also discarded
  and `Expired` is returned. It doesn't return only some items as success or read from the latest
  revision instead.

## 8. Cleaning Up Expired Records

An expired record is already `Missing` by Store time but remains in etcd. The Location server
cleans up in rounds. One round reads the namespace's metadata to the end in pages of at most
1,000, and deletes both the metadata key and the payload key of records with
`expiresAtMs ≤ Store time`. The next round starts 60 seconds after the previous round finishes. The deletion is conditioned on the read metadata's
`mod_revision` being unchanged; if the lease was written again in the meantime, it isn't deleted.
Records without an expiry time (counters and durable records) aren't cleaned up.

Late cleanup doesn't change results. An expired record that hasn't been deleted stays `Missing` for
reads and commits.

## 9. Size Limits and etcd Settings

### 9.1 SPI Limits and etcd Request Size

The provider doesn't lower the limits in [SPI §3~§5](02-location-store.en.md#3-key-value-version-and-clock)
(1 MiB value, batch of 2,048 unique keys and encoded 4 MiB, page of 1,000 items and 4 MiB). In etcd
requests, one Framework key appears in a metadata read and comparison, a metadata write, and a
payload write. For the largest SPI batch, the read transaction for the decision has at most 2,049
metadata reads (1 Store time, 2,048 metadata) and no more than 4,096 reads including payloads read together. The
following payload read has at most 2,048, and the apply
transaction has at most 2,050 comparisons (2 for the Store time key's existence and value, 2,048
metadata) and 4,096 writes, about 11 MiB encoded. These sizes are
calculated and confirmed by the §12 tests.

### 9.2 Lower Bounds for etcd and Client Settings

| Setting | Lower bound | Reason |
|---|---|---|
| `--max-txn-ops` | 4,096 | The longest list among the transactions above (the apply transaction's 4,096 writes). etcd checks the length of a transaction's compare, success, and failure lists separately (the default of 128 isn't enough). |
| `--max-request-bytes` | 16 MiB | The largest batch transaction (the default of 1.5 MiB isn't enough) |
| Provider client send limit | 16 MiB | Same reason |
| Provider client receive limit | 8 MiB | 1 MiB reads and 4 MiB scan pages |
| `--auto-compaction-mode`·`--auto-compaction-retention` | `periodic`, `10m` | Keeps revisions longer than the 5-minute snapshot validity. A periodic value without a unit is read as hours, so the unit is written. |
| `--quota-backend-bytes` | Sized to the operating data | When space runs out (`NOSPACE`), writes return errors (§10). |

`--grpc-keepalive-min-time` isn't set above 10 seconds. The provider sends PINGs at least 10 seconds
apart to find connections that don't respond ([§10.1](#101-etcd-call-rules)), and etcd closes the
connection when PINGs keep arriving more often than this value.

etcd notes that large requests can increase the latency of other requests. The §12 tests confirm
that owner lease renewals still finish within the renew timeout (3 s by default) while the largest
batch is processed.

## 10. Result Loss and Errors

| Situation | Provider result |
|---|---|
| A majority of voters can't be reached, leader election in progress, request timeout | Store failure. If the result of a sent write wasn't received, whether it committed is unknown ([SPI §6](02-location-store.en.md#6-cancellation-result-loss-and-errors)) |
| etcd returns an error for a write, including `NOSPACE` | Store failure. etcd can return an error after applying the write, so it isn't assumed unapplied; whether it committed is treated as unknown. |
| No Store time key, damaged storage format (§3.1, §3.2) | Store failure |
| Compaction during a scan, snapshot validity exceeded, cursor from another cluster | `Expired` |

These errors aren't returned as `Missing`, `Conflict`, or an empty page. etcd error codes and
endpoint information aren't exposed in the application public API. Which of the situations above an
etcd error falls under, and how a request rejected with an auth error is handled, are defined by
[§10.1](#101-etcd-call-rules).

### 10.1 etcd Call Rules

**The official provider calls etcd directly with etcd v3.6.16's official
gRPC definitions (proto).** They don't use per-language etcd client libraries. Existing clients each
have their own policy of resending requests whose result wasn't received, or conversions that drop the
cluster ID and error description from responses, which makes it hard to get the same results across
the four languages. The four languages use the same proto copy kept once in the repository.

- **gRPC-level retry and hedging are turned off.** A request is sent again in only these two cases.
  - In the cases [§6](#6-conditional-atomic-batch) defines (the apply comparison was false, or the
    decision payload read hit compaction), the §6 procedure is performed again from step 1.
  - An RPC rejected with an auth error (table below) is sent once more after re-authentication.
    etcd processes a request only after checking authentication, so this RPC certainly wasn't
    applied.
- **Any other write whose result wasn't received isn't sent again.** That the connection moved to
  another endpoint or that re-authentication succeeded isn't evidence that the earlier write wasn't
  applied. That operation ends with commit status unknown, as in [§10](#10-result-loss-and-errors).
- **The interval for reconnecting a lost connection is at most 1 second per endpoint.** After a
  connection is refused or lost, the provider tries to connect again within 1 second, and the interval
  doesn't grow while attempts keep failing. The ±20% jitter gRPC adds to the interval is allowed. By
  default gRPC lengthens the interval after each failure, with a cap of 120 seconds. Calls sent while
  it waits for the next attempt (`TRANSIENT_FAILURE`) fail immediately. Left as is, owner lease
  renewal could keep failing after the Location server came back, until the next connection attempt.
  A failed RPC isn't sent again just because the connection recovered.
- **A connection that doesn't respond is discarded.** When a call is in progress and nothing has been
  received on its connection for 10 seconds, the provider sends an HTTP/2 PING. If no answer arrives
  within 3 seconds, it closes the connection and connects again. When a server disappears without
  signaling a disconnect, or a device in between drops packets, a client without this check keeps
  sending calls on the old connection, which is still open. Every call fails at its deadline, and the
  client doesn't make another connection until the operating system gives up on the TCP connection.
  - The 10 seconds are measured from the last data received on that connection, and the measurement
    doesn't restart when one call ends and the next begins. If a call starts on a connection whose 10
    seconds have already passed, the PING is sent right away. Each connection has at most one PING
    waiting for an answer. While it waits, calls that start or end don't cause another PING and don't
    change the 3-second limit of the PING already sent. If the measurement restarted with each call, a
    connection that doesn't respond wouldn't be found while short calls follow one another. If the
    keepalive setting of a gRPC library doesn't work this way, the provider enforces it itself.
  - No PING is sent while no call is in progress. etcd closes the connection when PINGs keep arriving on
    a connection without calls, or more often than `--grpc-keepalive-min-time` (5 seconds by default).
  - If the TLS handshake and the HTTP/2 connection setup haven't finished within 13 seconds of the TCP
    connection being made, the provider closes the connection and connects again, even if data arrived
    in the meantime. A PING can't be sent yet at this stage.
  - Calls that end because the connection was closed also follow the rules above. A write whose result
    wasn't received isn't sent again on the new connection.
- **One TCP connection attempt has a limit of 3 seconds.** When the limit passes, the provider ends the
  attempt and tries again at the interval above. If a gRPC library doesn't offer this limit as a
  setting, the provider enforces it itself.
- **Errors are classified by the gRPC status code together with the status description,** because
  etcd uses the same code for different errors. This table owns the error classification, and §6, §7,
  and §10 use its results.

| gRPC status | Text in the description | Classification |
|---|---|---|
| `OUT_OF_RANGE` | `required revision has been compacted` | Compaction (handled in [§6](#6-conditional-atomic-batch), [§7](#7-snapshot-scan)) |
| `RESOURCE_EXHAUSTED` | `database space exceeded` | `NOSPACE` (handled in [§10](#10-result-loss-and-errors)) |
| `UNAUTHENTICATED` | `invalid auth token` | Auth error |
| `INVALID_ARGUMENT` | `revision of auth store is old` | Auth error |
| Any other error | — | Store failure (handled in [§10](#10-result-loss-and-errors)) |

- Every RPC in one operation (including re-authentication) uses the operation's remaining time as its
  deadline. Each RPC doesn't get a fresh time budget.
- Revisions, cluster IDs, and time values are handled as 64-bit integers or their decimal strings and
  aren't converted to floating point.

## 11. Public Options

The public options of the official etcd extension are limited to the following values needed to
create an instance. Each language's interface document sets the per-language names.

```text
endpoints         // List of etcd client endpoint URLs (required, at least one). All http:// or all https://
tls               // Optional. Used only with https endpoints
  trustedCa       //   Optional. Trusted CA certificate (PEM). If absent, the operating system trust store
  clientIdentity  //   Optional. One value holding the client certificate chain and private key (PEM). Both required
credentials       // Optional. User and password for etcd user authentication. Both required
namespace         // Namespace from §3.1, UTF-8 1..64 bytes, no 0x00 (required)
operationTimeout  // Upper bound on the total time of one operation, including retries (optional, default 5 s, greater than 0)
```

The provider checks these conditions when it is created and rejects violations with the language's
argument error before connecting to etcd. This includes a list that mixes http and https endpoints,
`tls` given with http endpoints, and an empty certificate, key, user, or password. The Store time update interval and the snapshot validity
aren't options.

## 12. Verification Requirements

Confirm the following using only the public surface — the return values of the three SPI
operations of the four language etcd providers, the key and value bytes stored in etcd in the §3
format, and running and stopping the Location server.
Each item leads to one test. Items that check connections and resending also observe the number of
connections and requests received by a test proxy placed between the provider and the endpoint, and
when the provider closed a connection. On a connection that is served normally, the proxy and the
endpoint must finish the connection setup and one read within 0.5 seconds in total. Every
provider-common item in
[SPI §9](02-location-store.en.md#9-verification-requirements) must also pass with this
provider.

**Cross-language format**

- A record written by one language's provider is read with the same bytes, version, and expiry by the other three languages' providers (4×4).
- A `Version` condition set by another language with the version read by one language is true, and is false after that record changes.
- If an unknown `formatTag`, only one of the two keys, or a `payloadLength` mismatch is stored, that key's exact read returns a Store failure. For a key that has metadata but no payload, or whose payload length or `mod_revision` differs, snapshot scan also returns a Store failure when that key goes into a page. An unknown `formatTag` also makes a write that uses that key as a condition return a Store failure.

**Store time**

- Even if the provider host's clock is set differently from Store time, `StoreNow` and expiry results of read, commit, and scan are the same.
- When all Location servers stop for 60 seconds and restart, the difference between the last Store time read before the stop and the first Store time read after the restart doesn't exceed `ρ × L + 1 s` for the time `L` during which a server handled reads. The 60 seconds of the stop aren't added.
- Even if a Location server pauses for 20 seconds right after reading Store time and then writes, Store time doesn't increase by more than 1 s at once.
- Even if the wall clock of a Location server host is set backward or far forward, Store time doesn't decrease and doesn't increase by more than `ρ × L + 1 s` over any interval `L`.
- With three Location servers running, the Store time key is written about once per second.
- Even when three Location servers open an empty namespace at the same time, the Store time key is created only once. It isn't created in a namespace that has other keys.
- In a namespace whose Store time key was deleted, provider operations return a Store failure, and the Location server doesn't create the key even when it restarts.

**Commit**

- If the bytes of a `Value` condition differ from the stored value, the result is `Conflict` and the mutation is zero, both when the length is the same and the content differs and when the length differs.
- A `Version` condition on an expired key with the version from the read is `Conflict`.
- If a key that hadn't expired at the read expires before the apply because of a Store time update, a `Version` condition on that key becomes `Conflict`.
- If a condition key changes between the read and the apply, the result is `Applied` or `Conflict` according to the condition decided again, and if `Conflict`, the mutation is zero.
- A batch of 2,048 unique keys and encoded 4 MiB applies as one commit with the §9.2 settings while three Location servers update normally, and meanwhile another provider's owner lease renewal finishes within 3 s.
- When several providers concurrently submit more `SumAtMost`/`Add` batches on the same counter than its limit allows, the stored value equals the sum of the batches that received `Applied` and doesn't exceed the limit. The `Put`s of a batch that received `Conflict` aren't stored. This is checked in a run without result loss or timeout.
- If one of several batches submitted concurrently to the same instance names a counter that isn't a canonical decimal, only that batch is `Corrupt`, and the batches that use other counters are `Applied`.
- In a language whose public SPI can cancel one batch, cancelling one of several batches submitted concurrently to the same
  instance doesn't cancel the others, and each ends with its own result.
- Even if Store time is updated several times between the read and the apply, if the condition keys are unchanged and haven't expired, the commit is `Applied` and the returned `StoreNow` is the Store time at the read.

**Failure**

- Even if the leader is stopped right after a commit, a change that received `Applied` is read with the same version from the new leader.
- If the leader is stopped before the result is received, the operation ends with commit status unknown, and whether it applied can be decided with a direct read and the version.
- If the provider reaches only a member separated from the majority, read and commit return a Store failure and don't return an old value as success.
- A provider instance that uses a single endpoint keeps sending reads while that endpoint refuses connections for 60 seconds. Within 2 seconds of the endpoint accepting connections and being able to serve reads again, a read that the instance keeps sending succeeds.
- A provider instance that uses a single endpoint sends a new read every second without waiting for earlier reads to finish. All data in both directions on the established connection is dropped without closing it, and new connections are served normally. A read succeeds within 16 seconds of the last data received on that connection.
- With the same method, but sending reads one at a time, each after the previous one has finished, the old connection is also closed within 14 seconds of the last data received on it.
- While a new read is sent every second in the same way, one connection is accepted but nothing is sent on it, and connections after it are served normally. A read succeeds within 16 seconds of that first connection being made.
- While a new read is sent every second in the same way, for 60 seconds all data on the established connection is dropped and TCP connection requests get no response. The old connection is never revived. A read succeeds within 6 seconds of the endpoint accepting new connections and being able to serve reads.
- One write reaches etcd, and everything from its response on is dropped. Even after the provider closes that connection, connects again, and reads succeed, the proxy has received that write request once.
- In a cluster whose quota is full, a write ends as a Store failure and isn't returned as `Conflict` or `Applied`.

**Snapshot and cleanup**

- Even after changes, deletions, and expiries after the first page, and a leader change, pages of the same snapshot return the same items and `StoreNow`.
- A prefix with more than 1,000 consecutive expired keys is read to the end with every page within bounds.
- With the longest prefix and key, the cursor doesn't exceed 4,096 bytes.
- A page request after the snapshot revision is compacted is `Expired`.
- An expired record disappears from etcd after cleanup, and a record written again just before cleanup remains.

---

[Location·Relocation Topic Table of Contents](README.en.md) · [Spec Table of Contents](../README.en.md) · [Previous: 06. Failure Handling And Failover Scope](06-failure-failover-policy.en.md)
