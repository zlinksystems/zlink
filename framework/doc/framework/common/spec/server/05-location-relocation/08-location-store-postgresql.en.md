---
title: "Official PostgreSQL Location and Relocation Store provider"
---

# Official PostgreSQL Location and Relocation Store provider

[Location and relocation topic index](README.en.md) · [Spec index](../README.en.md) · [Previous: 07. Location Store (etcd)](07-location-store-etcd.en.md) · [Next: 09. JSON Storage Formats](09-json-storage-formats.en.md)

> Defines the deployment requirements, the table and byte formats that providers in different languages must read
> from each other, the Store time, and the implementation rules for each SPI operation of the official provider that
> keeps the Location Store and the Relocation Store in synchronously replicated PostgreSQL.

## 1. PostgreSQL provider overview

The [Location Store](../00-foundation/02-glossary.en.md#location-store) must not lose a successful change after
failover ([Location Store SPI §1](02-location-store-redis.en.md#1-scope-and-audience)). PostgreSQL can meet this
with synchronous replication (`synchronous_commit = remote_apply`). A commit returns success only after the named
synchronous standby has applied it, so promoting that standby keeps every successful change. This provider is an
official provider for deployments that want to use the PostgreSQL they already run.

This document defines the PostgreSQL implementation of both SPIs. The two Stores are separate classes, and each is
registered exactly once (the same principle as the ban on a combined class in
[Relocation Store SPI §8](03-relocation-store-redis.en.md#8-the-official-redis-provider)). They may share a database,
or live in different databases or clusters.

What this document doesn't define is owned by the following documents.

| Content | Owning document |
|---|---|
| Common results and size limits of the three Location Store operations | [Location Store SPI §2–§6](02-location-store-redis.en.md#2-responsibilities-of-the-public-spi) |
| Common results and size limits of the four Relocation Store operations | [Relocation Store SPI §2–§6](03-relocation-store-redis.en.md#2-public-spi-and-responsibility-boundary) |
| Properties of the Store time, its update procedure and bound | [etcd provider §4.1–§4.2](07-location-store-etcd.en.md#41-properties-of-store-time) — this provider follows the same properties and procedure (§4) |
| Owner lease, execution right, retention and release wait | [Location runtime §5–§6](01-location-runtime.en.md#5-execution-rights-and-admission-during-a-store-outage) |

Framework passes this provider the same keys and bytes as any other provider, and Framework behaves the same
regardless of the provider. The official extension of each language provides this provider. So that providers in
different languages can share one database, the formats in §3 are a **MUST-level public contract**; if code differs,
the code is fixed.

| Party | Decides or performs |
|---|---|
| Application | Creates the provider and registers it with Framework. Doesn't call SPI operations directly. |
| Framework | Decides keys and bytes, conditions and retention, and calls the SPI. Owns generation issuance and execution-right decisions. |
| PostgreSQL provider | Stores in the §3 format, decides expiry by the §4 Store time, and builds SPI results. |
| Store admin process | Creates the tables and initializes a namespace (§4.2), advances the Store time (§4.1), and deletes expired rows (§8). Doesn't decide owners or execution rights. |
| Operator | Keeps the replication and promotion setup and the recovery procedure in §2. |

## 2. Deployment requirements

If these requirements aren't kept, the store can roll back even though the provider works correctly. The provider
only checks that it's connected to a primary (§11); it doesn't check the replication or promotion setup. The
operator is responsible for keeping them.

- **Run with `fsync = on`, `full_page_writes = on`, and `synchronous_commit = remote_apply`.** `off`, `local`,
  `remote_write` and `on` don't guarantee that a successful commit has been applied on a promoted standby.
- **Name a synchronous standby in `synchronous_standby_names`, and accept writes only while it's connected.** With
  no synchronous standby, a commit waits until the operation timeout, which is a Store failure (§11).
- **Promote only a standby confirmed to have applied the last successful commit.** In an `ANY n` setup where it's
  unknown which standby confirmed that commit, compare the candidates' applied LSN and promote only the furthest
  one. Fence the old primary from accepting writes before promotion, and don't let it rejoin as primary afterwards.
- **Use a backup restore as recovery of the same namespace only if the backup holds the last successful change.**
  A backup taken after all writers stopped, with no writes resumed afterwards, qualifies. Use any other backup only
  for investigation.
- **Give this provider its own database.** The provider uses transaction advisory locks (§6). If another
  application in the same database uses advisory locks with overlapping numbers, they wait on each other. Results
  don't change; only latency grows.
- **Run the Store admin process on at least two different hosts, and set and confirm that the local monotonic rate
  of those hosts is at most 1.0005 (§4.1).**

## 3. Storage format

The tables and formats in this section are a MUST-level contract that providers in different languages follow to
read each other's rows in one database. Keys, values and payload bytes from Framework are stored as given; the
provider doesn't interpret or change them.

### 3.1 Tables

All tables live in the schema named by the provider option `schema` (§12). Only the Store admin tool's `init`
creates them (§4.2). The provider doesn't run DDL.

```sql
CREATE TABLE zlink_store_clock (
  namespace      text   PRIMARY KEY,
  now_ms         bigint NOT NULL,   -- Store time, Unix epoch milliseconds
  clock_revision bigint NOT NULL    -- incremented on every update
);

CREATE TABLE zlink_location_record (
  namespace  text   NOT NULL,
  key        bytea  NOT NULL,       -- Framework key bytes as given
  value      bytea  NOT NULL,
  version    bigint NOT NULL,       -- §3.3
  expires_ms bigint NULL,           -- NULL when there is no expiry
  PRIMARY KEY (namespace, key)
);
CREATE INDEX zlink_location_record_expiry
  ON zlink_location_record (namespace, expires_ms) WHERE expires_ms IS NOT NULL;

CREATE TABLE zlink_relocation_blob (
  namespace  text   NOT NULL,
  reference  bytea  NOT NULL,       -- Framework reference bytes as given
  payload    bytea  NOT NULL,
  expires_ms bigint NOT NULL,
  PRIMARY KEY (namespace, reference)
);
CREATE INDEX zlink_relocation_blob_expiry
  ON zlink_relocation_blob (namespace, expires_ms);

CREATE SEQUENCE zlink_location_version AS bigint MINVALUE 1 NO CYCLE;
```

`namespace` is UTF-8 `1..64` bytes, taken as a provider option. If the Location Store and the Relocation Store use
the same namespace, they share its Store time row. `bytea` compares in byte order, so a prefix scan (§7) follows the
byte order of Framework keys.

### 3.2 Time values

`now_ms` and `expires_ms` are Unix epoch milliseconds. A stored time is at most 9,223,372,036,854 (for the reason in
[etcd provider §3.2](07-location-store-etcd.en.md#32-metadata-format)). If the expiry a `Put` or a Relocation Store `Renew` (§9) would write
exceeds this, the provider rejects the request (the whole batch for the Location Store) as a caller input error and writes nothing. If a value it reads exceeds this or is negative, it
treats the storage format as corrupt and returns a Store failure.

### 3.3 `StoreVersion` format

`Put` and `Add` store `nextval` of the sequence `zlink_location_version` as the row's `version`. The version the
provider returns is this ASCII string.

```text
p1:<version>
// version : the version column in decimal with no leading zeros
```

A sequence never hands out the same value twice, so deleting a key and creating it again never brings back an old
version. The value a sequence hands out is written to WAL before the commit that uses it, so with the synchronous
replication and promotion procedure in §2, a promoted server doesn't hand out an already used value again. Framework
doesn't interpret this string.

### 3.4 Lock number

The transaction advisory lock number of a key is the first 8 bytes of
`SHA-256(namespace bytes ‖ 0x00 ‖ key bytes)` read as a big-endian signed 64-bit integer. Providers in different
languages must take the same lock for the same key to wait on each other, so this calculation is MUST-level. If two
different keys have the same number, results don't change; one side only waits.

## 4. Store time

PostgreSQL's `now()` is fixed at the start of a transaction and `clock_timestamp()` follows the host wall clock, so
neither keeps the increase bound in [etcd provider §4.1](07-location-store-etcd.en.md#41-properties-of-store-time).
This provider therefore uses `now_ms` in `zlink_store_clock` as `StoreNow`. The `StoreNow` of every read, commit,
scan page and Relocation operation, and every expiry decision, use only this value. The clock of the host running a
provider instance doesn't stand in for it.

### 4.1 Properties and update procedure

The properties the Store time keeps, the bound, and the Store admin process's update procedure follow
[etcd provider §4.1–§4.2](07-location-store-etcd.en.md#41-properties-of-store-time) as they are. Read the etcd
terms in that procedure as follows.

| etcd provider | This provider |
|---|---|
| Linearizable read of the Store time key | `SELECT now_ms, clock_revision FROM zlink_store_clock WHERE namespace = $1` on the primary |
| `mod_revision` | `clock_revision` |
| Write `C + e` on condition that `mod_revision` is `v` | `UPDATE zlink_store_clock SET now_ms = C + e, clock_revision = v + 1 WHERE namespace = $1 AND clock_revision = v` (0 rows updated means the condition is false) |
| One per voter VM | At least two different hosts, as in §2 |

The provider instance doesn't update the Store time, for the same reason as in etcd provider §4.2.

A commit ends holding a share lock on the Store time row (§6), so an update waits until running commits finish. The
waiting time isn't added to the next update (at most 1,010 milliseconds per update), so the Store time only falls
behind and never exceeds the bound.

### 4.2 Store admin tool

The Store admin tool is one command, `zlink-location-postgresql-admin`. The official implementation ships as a
separate .NET tool package, `zlink-location-postgresql-admin`, next to the .NET PostgreSQL extension; other languages' extensions don't include it. All three
subcommands take the same configuration file with `--config <file>`.

```text
zlink-location-postgresql-admin init    --config <file>  // creates the §3.1 tables if absent, creates the namespace's Store time row, then exits
zlink-location-postgresql-admin run     --config <file>  // performs the §4.1 updates and §8 cleanup until stopped
zlink-location-postgresql-admin cleanup --config <file>  // performs §8 cleanup once, then exits
```

The configuration file is UTF-8 JSON and holds the provider options (§12) `connectionString`, `schema`,
`namespace` and `operationTimeout` (milliseconds) under the same names and conditions. The password is taken as a
file path with `passwordFile`, so no secret is written in the configuration file.

- **`init` creates the Store time row with the host wall clock value only if the namespace has no Store time row and
  no record or blob rows.** It checks and creates in one transaction, and if any row exists it writes nothing and
  fails. If several operators run it at once, only one succeeds.
- **Don't run `init` again on a namespace in use whose Store time row is gone.** It would start from a smaller value
  and change the meaning of expiry times already written. In that state the provider returns a Store failure for
  every operation, and `run` exits without writing.
- While the database is unreachable, `run` reports the error and retries at the next period without exiting. On
  `SIGINT` or `SIGTERM` it starts no new request, waits for responses to requests already sent within the operation
  timeout, and exits.
- Error messages go to standard error and contain no password or database response body.

| Exit code | Meaning |
|---|---|
| 0 | Success. For `run`, stopped by `SIGINT` or `SIGTERM` |
| 1 | Invalid configuration file or arguments. Decided before connecting to the database |
| 2 | `init`: the namespace has rows, so nothing was initialized |
| 3 | `run`, `cleanup`: no Store time row |
| 4 | The database is unreachable, a request ended in timeout or error, or the connected server isn't a primary |

## 5. Location exact read

The provider reads the Store time row and the record row in one statement. One statement sees one snapshot, so both
values are the same observation.

```sql
SELECT c.now_ms, r.value, r.version, r.expires_ms
  FROM zlink_store_clock c
  LEFT JOIN zlink_location_record r ON r.namespace = c.namespace AND r.key = $2
 WHERE c.namespace = $1;
```

With Store time `c`, the result is as follows.

| Observation | Result |
|---|---|
| No record row, or `expires_ms ≤ c` | `Missing(c)` |
| Not expired | `Found(value, p1:<version>, expiry, c)` |
| No Store time row, a time outside the §3.2 range | Store failure |

## 6. Conditional atomic batch

The provider does the following in order in one `READ COMMITTED` transaction. Every writer to a key takes the same
lock in the same order, so no other writer changes that key between the condition check and the commit.

1. **Key locks.** Collect the lock numbers (§3.4) of the keys in conditions and mutations, remove duplicates, and take
   `pg_advisory_xact_lock(number)` **in ascending order of the number**. The order must be by number, not by key: if
   two different keys share a number and locks were taken in key order, two transactions could wait for the same
   locks in opposite orders.
2. **Read for the decision.** One statement reads the Store time `c` and the rows of all condition and `Add` keys. The
   statement starts after the locks are held, so it sees the latest committed state of those keys.
3. **Condition check.** Decide the definitions in [SPI §4](02-location-store-redis.en.md#4-conditional-atomic-batch)
   at `c`. `Missing` is true when there's no row or `expires_ms ≤ c`; `Version` is true when the row isn't expired and
   `p1:<version>` equals the expected value; `Value` is true when the row isn't expired and its bytes equal the
   expected bytes. `SumAtMost` and `Add` follow [SPI §4.1](02-location-store-redis.en.md#41-capacity-counters). If any
   condition is false, roll back and return `Conflict(c)`; if a counter value isn't canonical decimal or is out of
   range, roll back and return `Corrupt(c)`.
4. **Mutations.** Each `Put` and `Add` does `INSERT … ON CONFLICT (namespace, key) DO UPDATE` with a new `version`
   (§3.3) and `expires_ms = c + retention` (milliseconds rounded up; NULL without retention). Each `Delete` deletes
   the row.
5. **Check the time at apply.** Read the Store time `c'` with
   `SELECT now_ms FROM zlink_store_clock WHERE namespace = $1 FOR SHARE`, which fixes it until commit. Commit if every
   `Version` or `Value` condition key that has an expiry has an expiry greater than `c'`. If any is `c'` or less, roll
   back and start again from step 1.
6. **Result.** On commit, return `Applied(version of each Put and Add, StoreNow = c)`.

**`Conflict` comes only from step 3.** A step 5 failure doesn't mean the caller's condition is false; the Store time
passed after the check and a condition record expired, so the repeated check decides the result.

**The step 3 decision still holds at apply time.** The step 1 locks keep the condition keys unchanged until commit. A
key that was `Missing` stays absent or expired as the Store time grows, and a `Version` or `Value` key is unexpired at
commit by step 5. A new `Put` expiry is based on `c ≤ c'`, so it's earlier than or equal to one based on the Store time
at apply. The `StoreNow = c` that `Applied` returns is the same observation as this calculation.

**The share lock on the Store time row is taken in step 5.** Taken in step 2, it would stop Store time updates while
a large batch writes its mutations, and later writers queued behind the update would stop too. The step 5 lock lasts
only for the commit.

The provider doesn't decide without locks under `SERIALIZABLE`. Even if serialization failures were retried inside
the provider, one more rule would be needed to tell them apart from a commit whose outcome is unknown after a timeout.

If the operation timeout or cancellation is reached while repeating, end with a Store failure. If the result of a
sent `COMMIT` isn't received, whether it committed is unknown, and
[SPI §6](02-location-store-redis.en.md#6-cancellation-result-loss-and-errors) applies.

## 7. Snapshot scan

On the first page the provider opens a `REPEATABLE READ READ ONLY` transaction on a dedicated connection and reads the
Store time `c0`. That transaction's snapshot and `c0` are the scan's snapshot. Every page reads in the same
transaction, returns `StoreNow = c0`, and decides expiry at `c0`
([SPI §5](02-location-store-redis.en.md#5-size-bounded-snapshot-scan)).

- Rows are read in `(namespace, key)` order within the prefix range. Rows with `expires_ms ≤ c0` are skipped. The page
  bound is the SPI's 1,000 items and 4 MiB encoded.
- The cursor holds the last processed Framework key and an identifier of the transaction inside the provider instance
  that opened the scan. Cursor encoding is up to each implementation and stays within the SPI's 4,096-byte limit.
- **A snapshot is valid for 5 minutes by the provider instance's local monotonic clock from when the first page's
  request is sent.** A cursor after that, a cursor of another provider instance or namespace, and a cursor whose
  snapshot connection was lost return `Expired`. After 5 minutes the provider closes the transaction.
- **One provider instance keeps at most 4 snapshots open at once.** Any further first-page request is a Store failure.
  An open snapshot holds PostgreSQL's cleanup of old rows (vacuum) at its point, so both count and lifetime are bounded.

## 8. Expired row cleanup

An expired row is already `Missing` by the Store time but stays in the table. The Store admin process runs a round
every 60 seconds.

- **Location records.** Read rows with `expires_ms ≤ Store time` in expiry index order, up to 1,000 at a time. For each
  page, in one transaction, take the locks of those keys by the same rule as §6 step 1, and delete only rows whose
  `version` is unchanged and that are still expired. A row written again in the meantime isn't deleted. Rows without
  an expiry aren't cleaned.
- **Relocation blobs.** Delete rows with `expires_ms ≤ Store time` in pages of the same size with
  `DELETE … WHERE expires_ms ≤ $c`. The condition is in the delete statement, so a row extended in the meantime by
  `Put` or `Renew` isn't deleted.

Late cleanup doesn't change results. An expired row not yet deleted stays `Missing` for every operation.

## 9. Relocation Store operations

Each operation is one transaction and reads the namespace's Store time `c` in that transaction. An expiry is
`c + retention` (milliseconds rounded up). The meaning of results is defined by
[Relocation Store SPI §4](03-relocation-store-redis.en.md#4-result-per-operation).

| Operation | Performs | Result |
|---|---|---|
| `Put` | `INSERT … ON CONFLICT DO NOTHING` the reference row. If inserted, done. Otherwise lock and read the row with `SELECT … FOR UPDATE` (if cleanup removed it in the meantime, start again). If expired (`expires_ms ≤ c`), replace the payload and expiry. If alive with the same bytes, change only the expiry. | Inserted or replaced an expired row: `Stored`. Same bytes: `AlreadyStored`. Different bytes: `Conflict(c)` |
| `Read` | Read the Store time row and the blob row in one statement (the same shape as §5). | `Found(payload, expiry, c)` or `Missing(c)` |
| `Renew` | `UPDATE … SET expires_ms = c + retention WHERE … AND expires_ms > c` | 1 row updated: `Renewed`. 0: `Missing(c)` |
| `Delete` | `DELETE … WHERE namespace = $1 AND reference = $2` | Succeeds even if no row was deleted |

`AlreadyStored` from `Put` and `Renew` change the expiry of a row judged alive. Like §6 step 5, both read the Store
time `c'` with `FOR SHARE` just before commit, commit only if the row's original expiry is greater than `c'`, and
otherwise start again. This keeps a blob that already expired, and was seen as `Missing` by another caller, from
coming back.

The size limit is the encoded blob limit `64 MiB + 23 bytes` of
[Relocation Store SPI §3](03-relocation-store-redis.en.md#3-reference-and-storage-size), within PostgreSQL's `bytea`
limit (1 GiB).

## 10. Size limits

The provider doesn't lower the limits in [SPI §3–§5](02-location-store-redis.en.md#3-key-value-version-and-clock)
(key 1,024 bytes, value 1 MiB, batch 2,048 unique keys and 4 MiB encoded, page 1,000 items and 4 MiB). The largest
batch takes 2,048 locks. PostgreSQL's lock table holds
`max_locks_per_transaction × (max_connections + max_prepared_transactions)` entries, so the operator sets
`max_locks_per_transaction` so that it doesn't overflow even if every concurrent connection of the providers and
Store admin processes runs the largest batch. The tests in §13 check that, while the largest batch runs, another
provider's owner lease renewal finishes within the renew timeout (3 seconds by default).

## 11. Lost results and errors

**On every connection, the provider checks that `pg_is_in_recovery()` is false and `transaction_read_only` is
`off`.** Otherwise it closes the connection and returns a Store failure, so that a standby never returns stale values
as success. The connection string may list several hosts with `Target Session Attributes=read-write` to find the
primary, but that doesn't replace this check.

| Situation | Provider result |
|---|---|
| Database unreachable, connected server isn't a primary, operation timeout while waiting for the synchronous standby | Store failure. If the result of a sent `COMMIT` isn't received, whether it committed is unknown ([SPI §6](02-location-store-redis.en.md#6-cancellation-result-loss-and-errors)) |
| The transaction rolls back on a deadlock (`40P01`) or any other database error | Store failure. An error before `COMMIT` means it was certainly not applied |
| No Store time row, a time outside the §3.2 range, missing tables | Store failure |
| Scan snapshot past its validity, snapshot connection lost, cursor of another instance or namespace | `Expired` |

These errors aren't returned as `Missing`, `Conflict` or an empty page. PostgreSQL error codes and server details
aren't exposed in the application public API.

- **Don't use driver-level automatic retries.** Don't resend a `COMMIT` whose result wasn't received. A connection that
  moved to another host is no evidence that the earlier commit wasn't applied. The only repetition the provider does
  is §6 step 5.
- Every statement in an operation uses the operation's remaining time as its deadline. Statements don't get fresh time.
- `version`, time values and counters are handled as 64-bit integers or their decimal strings, never converted to
  floating point.

## 12. Public options

Both Store classes take the same options. Each language interface document sets the language-specific names and the syntax of `connectionString` (the form that language's PostgreSQL driver accepts).

```text
connectionString  // PostgreSQL connection string (required). May contain the password
schema            // schema holding the §3.1 tables, a non-empty string without NUL (optional, default "zlink")
namespace         // the §3.1 namespace, UTF-8 1..64 bytes (required)
operationTimeout  // upper bound on one whole operation, including getting a connection and repeating (optional, default 5 seconds, greater than 0)
```

The provider checks these conditions at construction and, if any fails, rejects with the language's argument error
before connecting to the database. The Store time update period, snapshot validity and number of concurrent
snapshots aren't options.

## 13. Verification requirements

Check the following using only the public surface — SPI operation results of each language's PostgreSQL provider,
the rows stored in the §3 format, and the Store admin tool commands. Each item maps to one test. Every
provider-common item in [Location Store SPI §10](02-location-store-redis.en.md#10-verification-requirements) and
[Relocation Store SPI §9](03-relocation-store-redis.en.md#9-verification-requirements) must also pass with this
provider. The common items of both SPIs that are observable through one provider's SPI operations live in one common contract
test per language that takes a provider (items that Framework or configuration decides, such as chunk reassembly,
publication order and registering both Stores, belong to Framework tests), and
the Redis, etcd and PostgreSQL providers run the same test.

**Cross-language format** (once providers in other languages exist)

- Records and blobs written by one language's provider are read by another language's provider with the same bytes,
  version and expiry.
- A `Version` condition set by one language with a version read by another is true, and false after that record
  changes.
- `SumAtMost` + `Add` batches set concurrently on the same key by providers in two languages don't exceed the limit
  (§3.4 lock numbers match).

**Store time**

- Every Store time item in [etcd provider §12](07-location-store-etcd.en.md#12-verification-requirements) passes with
  this provider and its Store admin tool.
- While a 2,048-key batch commits, Store time updates are delayed only by that commit's duration, and writers of other
  keys don't stop during the batch's mutations.

**Commit**

- Two batches whose different keys share a lock number, run concurrently with keys in opposite orders, both finish.
  A SHA-256 collision can't be found, so this item alone is checked through an internal provider test path that can
  replace the lock-number calculation, instead of the public surface.
- If the Store time passes the expiry of a `Version` condition record after the check and before apply, the batch
  isn't `Applied` and returns the result of the repeated check (`Conflict`).
- A batch of 2,048 unique keys and 4 MiB encoded applies as one commit, and meanwhile another provider's owner lease
  renewal finishes within 3 seconds.

**Failures**

- After promoting the synchronous standby, a change that returned `Applied` reads back with the same version, and the
  sequence doesn't hand out a version already used.
- If the primary is stopped after `COMMIT` is sent and before its result arrives, the operation ends with an unknown
  commit outcome, and a direct read and the version can decide whether it applied.
- Connected to a standby or a server with `transaction_read_only = on`, every operation is a Store failure.
- On a primary whose synchronous standby is gone, a write ends in a Store failure after the operation timeout and is
  never returned as `Applied`.

**Snapshots and cleanup**

- After the first page, changes, deletes and expiry don't change the items and `StoreNow` that pages of the same
  snapshot return.
- A cursor older than 5 minutes returns `Expired`, and a fifth concurrently opened snapshot returns a Store failure.
- With the longest prefix and key, the cursor doesn't exceed 4,096 bytes.
- Expired records and blobs are gone after cleanup, and a row written again just before cleanup stays.

---

[Location and relocation topic index](README.en.md) · [Spec index](../README.en.md) · [Previous: 07. Location Store (etcd)](07-location-store-etcd.en.md) · [Next: 09. JSON Storage Formats](09-json-storage-formats.en.md)
