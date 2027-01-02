# Node.js Location Store Provider Per-Language Interface

[Node.js public interface table of contents](README.en.md) ·
[Location Runtime](../../../05-location-relocation/01-location-runtime.en.md) ·
[Location Store SPI](../../../05-location-relocation/02-location-store.en.md)

This document fixes the minimal public SPI an external provider
implements and the public declaration of the official etcd extension.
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
`add`), and the `corrupt` result follow [Location Store §4](../../../05-location-relocation/02-location-store.en.md#4-conditional-atomic-batch)
and [§4.1](../../../05-location-relocation/02-location-store.en.md#41-capacity-counters). The conflict result doesn't carry domain state or the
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

## 2. Registration And Lifetime

The application registers the Store once with
`addLocationStore(...)`. A `use*` method of the same meaning, or a
registration helper for one provider, isn't provided, and the registration options object has no value that
selects the kind of Store. Once registration succeeds, the framework takes
over the Store instance's lifetime. The framework ends the dependent
runtime and in-progress operations first, and then calls the Store's
`dispose()`, if present, exactly once. The provider manages when the
connection the Store uses is closed.

If `AbortSignal` is aborted before the call, the provider doesn't start
I/O or commit. If it's aborted or a transport error occurs after the
call has started, whether the commit was applied may be uncertain. The
framework reconciles the result with the Location Store's direct read
and version.

### 2.1 In-Memory Location Store

```ts
export class ZLinkInMemoryLocationStore implements ZLinkLocationStore {
 constructor();
}
```

An application that runs every role in one process registers it. The `@zlink-systems/framework` package root
exports it. It has no options, and its behavior is defined by
[the official in-memory provider](../../../05-location-relocation/02-location-store.en.md#71-the-official-in-memory-provider).

```ts
options.addLocationStore(new ZLinkInMemoryLocationStore());
```

## 3. etcd Extension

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
public provider surface is the options and one Location Store implementation class. The meaning and conditions of each option are defined by the
[common options](../../../05-location-relocation/07-location-store-etcd.en.md#11-public-options), and the constructor throws `TypeError` or `RangeError` before
connecting to etcd if those conditions are violated. The Location server initializes the store, advances its
time, and cleans up expired records. The
[official etcd Location Store provider](../../../05-location-relocation/07-location-store-etcd.en.md) owns the rest of the behavior.

## 4. Types Not Made Public

The following types and operations are Framework-private records or
implementation details of a provider.

- Authority/owner-lease/reservation/capacity/fence/aggregate DTOs
- Domain operations such as `reserve`, `commit`, `abort`,
 `prepareAggregate`
- Relocation phase/manifest/participant DTOs and a provider-generated
 relocation reference
- Raw command adapter and key codec of the store
- Spot/Actor-dedicated Store and per-capability Store interfaces

The location operational query the application uses is owned solely by
[Location, Monitoring, And Metrics](03-location-observability.en.md).
