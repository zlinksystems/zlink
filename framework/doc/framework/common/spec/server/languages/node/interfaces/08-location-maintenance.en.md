# Node.js Location/Relocation Provider Per-Language Interface

[Node.js public interface table of contents](README.en.md) ·
[Location Runtime](../../../05-location-relocation/01-location-runtime.en.md) ·
[Redis Location Store](../../../05-location-relocation/02-location-store-redis.en.md)

This document fixes the minimal public SPI an external provider
implements and the public declaration of the official Redis extension.
Authority, owner lease, reservation, capacity, aggregate, and the
relocation state machine are encoded by the framework as opaque
records. The provider doesn't know that domain type or processing
stage.

The Store primitives and interfaces are owned by the opt-in package
`@zlink-systems/framework-provider-abstractions`. A provider
implementation can implement the Store depending only on this package,
without depending on the Actor/Spot application API.

## 1. Location Store

```ts
declare const zlinkStoreKeyBrand: unique symbol;
declare const zlinkStoreVersionBrand: unique symbol;
declare const zlinkStoreScanCursorBrand: unique symbol;

export interface ZLinkStoreKey {
 readonly value: string;
 readonly [zlinkStoreKeyBrand]: true;
}

export interface ZLinkStoreVersion {
 readonly value: string;
 readonly [zlinkStoreVersionBrand]: true;
}

export interface ZLinkStoreScanCursor {
 readonly value: string;
 readonly [zlinkStoreScanCursorBrand]: true;
}

export interface ZLinkStoreValue {
 readonly bytes: Uint8Array;
 readonly version: ZLinkStoreVersion;
 readonly expiresAt?: Date;
 readonly storeNow: Date;
}

export type ZLinkStoreReadResult =
 | { readonly kind: 'missing'; readonly storeNow: Date }
 | { readonly kind: 'found'; readonly value: ZLinkStoreValue };

export type ZLinkStoreCondition =
 | { readonly kind: 'missing'; readonly key: ZLinkStoreKey }
 | {
 readonly kind: 'version';
 readonly key: ZLinkStoreKey;
 readonly expected: ZLinkStoreVersion;
 }
 | {
 readonly kind: 'value';
 readonly key: ZLinkStoreKey;
 readonly expected: Uint8Array;
 }
 | {
 readonly kind: 'sumAtMost';
 readonly keys: readonly ZLinkStoreKey[];
 readonly delta: bigint;
 readonly limit: bigint;
 };

export type ZLinkStoreMutation =
 | {
 readonly kind: 'put';
 readonly key: ZLinkStoreKey;
 readonly bytes: Uint8Array;
 readonly retentionMs?: number;
 }
 | { readonly kind: 'delete'; readonly key: ZLinkStoreKey }
 | { readonly kind: 'add'; readonly key: ZLinkStoreKey; readonly delta: bigint };

export interface ZLinkStoreWriteRequest {
 readonly conditions: readonly ZLinkStoreCondition[];
 readonly mutations: readonly ZLinkStoreMutation[];
}

export interface ZLinkStorePutVersion {
 readonly key: ZLinkStoreKey;
 readonly version: ZLinkStoreVersion;
}

export type ZLinkStoreWriteResult =
 | {
 readonly kind: 'applied';
 readonly putVersions: readonly ZLinkStorePutVersion[];
 readonly storeNow: Date;
 }
 | { readonly kind: 'conflict'; readonly storeNow: Date }
 | { readonly kind: 'corrupt'; readonly storeNow: Date; readonly putVersions: readonly [] };

export interface ZLinkStoreScanRequest {
 readonly prefix: string;
 readonly cursor?: ZLinkStoreScanCursor;
 readonly limit: number;
}

export interface ZLinkStoreScanItem {
 readonly key: ZLinkStoreKey;
 readonly value: ZLinkStoreValue;
}

export interface ZLinkStoreScanPage {
 readonly items: readonly ZLinkStoreScanItem[];
 readonly nextCursor?: ZLinkStoreScanCursor;
 readonly storeNow: Date;
}

export type ZLinkStoreScanResult =
 | { readonly kind: 'page'; readonly value: ZLinkStoreScanPage }
 | { readonly kind: 'expired' };

export interface ZLinkLocationStore {
 read(
 key: ZLinkStoreKey,
 signal?: AbortSignal
 ): Promise<ZLinkStoreReadResult>;

 write(
 request: ZLinkStoreWriteRequest,
 signal?: AbortSignal
 ): Promise<ZLinkStoreWriteResult>;

 scan(
 request: ZLinkStoreScanRequest,
 signal?: AbortSignal
 ): Promise<ZLinkStoreScanResult>;

 // If the framework took over the Store's lifetime, it ends the dependent runtime first and then calls this once.
 dispose?(): void | Promise<void>;
}
```

Key is an opaque UTF-8 `1..1024`-byte string the framework issues,
compared with case-sensitive comparison. Version and cursor are
opaque UTF-8 `1..4096`-byte strings the provider issues. Value is at
most 1 MiB. If `retentionMs` is absent, it doesn't expire, and the
provider clock is used to judge expiry. Since `storeNow` is a time
obtained from the same provider observation, the framework doesn't use
the local clock for TTL judgment. The specified `retentionMs` must be a
positive safe integer.

The framework doesn't change the `Uint8Array` it passed, or reuse it as
a different operation's buffer, until the provider's Promise settles.
The provider doesn't change the returned `Uint8Array`, or share it with
a different result, after the Promise settles.

`write(...)` first checks every condition, and only if all are true
does it apply every mutation as one atomic commit. If even one condition
is false, both mutation and version increase are 0, and it returns
`conflict`. The condition kinds, the capacity counter operations (`sumAtMost`,
`add`), and the `corrupt` result follow [Location Store §4](../../../05-location-relocation/02-location-store-redis.en.md#4-conditional-atomic-batch)
and [§4.1](../../../05-location-relocation/02-location-store-redis.en.md#41-capacity-counters). The conflict result doesn't carry domain state or the
current value — the framework does a direct read of the needed key.

One write request allows at most 2,048 unique keys combining conditions
and mutations, and at most 4 MiB of encoded size. A condition or
mutation on the same key can't be duplicated.

`scan(...)` is the required operation recovery and maintenance use to
find a bounded key set. Prefix is UTF-8 `0..1024` bytes, and limit is
`1..1000`. The snapshot the first page created is fixed through the
last page. If the provider can't keep the snapshot any longer, it
returns `expired`, and the framework discards the partial result and
reads from the first page again. A page can return fewer items than
limit once it reaches 4 MiB encoded.

## 2. Relocation Store

```ts
declare const zlinkBlobReferenceBrand: unique symbol;

export interface ZLinkBlobReference {
 readonly value: string;
 readonly [zlinkBlobReferenceBrand]: true;
}

export type ZLinkBlobPutResult =
 | {
 readonly kind: 'stored' | 'alreadyStored';
 readonly expiresAt: Date;
 readonly storeNow: Date;
 }
 | { readonly kind: 'conflict'; readonly storeNow: Date };

export type ZLinkBlobReadResult =
 | { readonly kind: 'missing'; readonly storeNow: Date }
 | {
 readonly kind: 'found';
 readonly bytes: Uint8Array;
 readonly expiresAt: Date;
 readonly storeNow: Date;
 };

export type ZLinkBlobRenewResult =
 | { readonly kind: 'missing'; readonly storeNow: Date }
 | {
 readonly kind: 'renewed';
 readonly expiresAt: Date;
 readonly storeNow: Date;
 };

export interface ZLinkRelocationStore {
 put(
 reference: ZLinkBlobReference,
 payload: Uint8Array,
 retentionMs: number,
 signal?: AbortSignal
 ): Promise<ZLinkBlobPutResult>;

 read(
 reference: ZLinkBlobReference,
 signal?: AbortSignal
 ): Promise<ZLinkBlobReadResult>;

 renew(
 reference: ZLinkBlobReference,
 retentionMs: number,
 signal?: AbortSignal
 ): Promise<ZLinkBlobRenewResult>;

 // an idempotent operation that succeeds even when the reference doesn't exist.
 delete(
 reference: ZLinkBlobReference,
 signal?: AbortSignal
 ): Promise<void>;

 dispose?(): void | Promise<void>;
}
```

[Relocation Store Redis §3–4](../../../05-location-relocation/03-relocation-store-redis.en.md#3-reference-and-storage-size)
defines reference and retry behavior. Node.js maps the two outcomes to
`alreadyStored` and `conflict`. `retentionMs` must be a positive safe integer.

One data chunk is at most 64 MiB of application bytes; the encoded blob limit the provider
receives is owned by [Relocation Store Redis §3](../../../05-location-relocation/03-relocation-store-redis.en.md#3-reference-and-storage-size). The state/queue/timer handoff payload of
Actor and Spot relocation doesn't pass through this Store — the
framework splits the payload in source memory into chunks and sends
them directly over the source–target ordered mesh connection. The
normal-execution responsibilities that remain in the Store are
recording the first message and creation information of Instance Spot
cold activation, and recording the reply payload and terminal result
of pending requests that complete after relocation. Checksum and
record encoding are owned by the framework, and the provider doesn't
interpret the payload.

## 3. Registration And Lifetime

The application registers each of the two capabilities once with the
existing `addLocationStore(...)` and `addRelocationStore(...)`. A
`use*` method of the same meaning, or a Redis-specific registration
helper, isn't provided. Once registration succeeds, the framework takes
over the Store instance's lifetime. The framework ends the dependent
runtime and in-progress operations first, and then calls the Store's
`dispose()`, if present, exactly once. If two Stores share a
connection, whether to close the connection after each Store's dispose
is managed by the provider with a reference count or external
ownership.

If `AbortSignal` is aborted before the call, the provider doesn't start
I/O or commit. If it's aborted or a transport error occurs after the
call has started, whether the commit was applied may be uncertain. The
framework reconciles the result with the Location Store's direct read
and version, or the Relocation Store's framework-issued reference.

Input range violations and duplicate keys are `TypeError` or `RangeError`; an abort before or during the call is
the `AbortSignal` reason (by default `AbortError`). Conflict, Missing, Expired, and AlreadyStored are closed normal
results. The framework classifies any other Store call error as a provider failure (the same boundary as Java
exceptions other than `IllegalArgumentException` and `CancellationException`, and .NET exceptions other than
`ArgumentException` and `OperationCanceledException`).

## 4. Redis Extension

```ts
export interface ZLinkRedisLocationOptions {
 readonly url?: string;
 readonly client?: RedisClientType;
 readonly clientOptions?: RedisClientOptions;
 readonly keyPrefix: string;
 readonly operationTimeoutMs?: number;    // Default 5000
}

export interface ZLinkRedisRelocationOptions {
 readonly url?: string;
 readonly client?: RedisClientType;
 readonly clientOptions?: RedisClientOptions;
 readonly keyPrefix: string;
 readonly operationTimeoutMs?: number;    // Default 5000
}

export class ZLinkRedisLocationStore implements ZLinkLocationStore {
 constructor(options: ZLinkRedisLocationOptions);
 dispose(): Promise<void>;
}

export class ZLinkRedisRelocationStore implements ZLinkRelocationStore {
 constructor(options: ZLinkRedisRelocationOptions);
 dispose(): Promise<void>;
}
```

The provider surface the official Redis package makes public is two
options and two Store implementation classes. Redis key layout, Lua
script, private record encoding, retry, and connection lease are
implementation details. The two Stores can share the same Redis
deployment and client, or be physically separate. Even when using the
same deployment, they use different `keyPrefix`es, and a cross-store
transaction isn't required.

## 5. etcd Extension

```ts
export interface ZLinkEtcdClientIdentity {
 readonly certificatePem: string;
 readonly keyPem: string;
}

export interface ZLinkEtcdTlsOptions {
 readonly trustedCaPem?: string;
 readonly clientIdentity?: ZLinkEtcdClientIdentity;
}

export interface ZLinkEtcdCredentials {
 readonly user: string;
 readonly password: string;
}

export interface ZLinkEtcdLocationOptions {
 readonly endpoints: readonly string[];
 readonly tls?: ZLinkEtcdTlsOptions;
 readonly credentials?: ZLinkEtcdCredentials;
 readonly namespace: string;
 readonly operationTimeoutMs?: number;    // Default 5000
}

export class ZLinkEtcdLocationStore implements ZLinkLocationStore {
 constructor(options: ZLinkEtcdLocationOptions);
 dispose(): Promise<void>;
}
```

These declarations are exported from the `@zlink-systems/framework-locations-etcd` package root. The
public provider surface is the options and one Location Store implementation class; no Relocation
Store is provided. The meaning and conditions of each option are defined by the
[common options](../../../05-location-relocation/07-location-store-etcd.en.md#11-public-options), and the constructor throws `TypeError` or `RangeError` before
connecting to etcd if those conditions are violated. The same package provides the Store maintenance
tool command, whose form is defined by
[common spec §4.4](../../../05-location-relocation/07-location-store-etcd.en.md#44-store-maintenance-tool-commands). The tool's update engine
isn't exported from the package root. The
[official etcd Location Store provider](../../../05-location-relocation/07-location-store-etcd.en.md) owns the rest of the behavior.

## 6. PostgreSQL Extension

```ts
export interface ZLinkPostgresqlLocationOptions {
 readonly connectionString: string;
 readonly schema?: string;                // default "zlink"
 readonly namespace: string;
 readonly operationTimeoutMs?: number;    // default 5000
}

export class ZLinkPostgresqlLocationStore implements ZLinkLocationStore {
 constructor(options: ZLinkPostgresqlLocationOptions);
 dispose(): Promise<void>;
}

export class ZLinkPostgresqlRelocationStore implements ZLinkRelocationStore {
 constructor(options: ZLinkPostgresqlLocationOptions);
 dispose(): Promise<void>;
}
```

The `@zlink-systems/framework-locations-postgresql` package root exports these declarations. The public provider
surface is the two Store classes and the one options type both take, and the two Stores are registered separately.
The meaning and conditions of each option are owned by the [common options](../../../05-location-relocation/08-location-store-postgresql.en.md#12-public-options) (`operationTimeoutMs` is the common
`operationTimeout` in milliseconds), and a constructor throws `TypeError` or `RangeError` before connecting to the
database when they're violated. SQL, advisory lock numbers, the storage format, snapshot cursors, and the connection
pool are implementation details. The Store admin tool isn't in this package ([common spec §4.2](../../../05-location-relocation/08-location-store-postgresql.en.md#42-store-admin-tool)). The rest of the behavior is
owned by the [official PostgreSQL provider](../../../05-location-relocation/08-location-store-postgresql.en.md).

## 7. Types Not Made Public

The following types and operations are Framework-private records or
Redis implementation details.

- Authority/owner-lease/reservation/capacity/fence/aggregate DTOs
- Domain operations such as `reserve`, `commit`, `abort`,
 `prepareAggregate`
- Relocation phase/manifest/participant DTOs and a provider-generated
 relocation reference
- Raw Redis command adapter, script, and key codec
- Spot/Actor-dedicated Store and per-capability Store interfaces

The location operational query the application uses is owned solely by
[Location, Monitoring, And Metrics](03-location-observability.en.md).
