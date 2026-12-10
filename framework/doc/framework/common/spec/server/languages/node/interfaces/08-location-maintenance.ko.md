# Node.js Location·Relocation provider 언어별 interface

[Node.js 공개 interface 목차](README.ko.md) ·
[Location Runtime](../../../05-location-relocation/01-location-runtime.ko.md) ·
[Redis Location Store](../../../05-location-relocation/02-location-store-redis.ko.md)

이 문서는 외부 provider가 구현하는 최소 public SPI와 공식 Redis extension의 public declaration을
고정한다. Authority, owner lease, reservation, capacity, aggregate와 relocation state machine은
Framework가 opaque record로 encoding한다. Provider는 해당 domain type이나 처리 단계를 알지 않는다.

Store primitive와 interface는 opt-in package
`@zlink-systems/framework-provider-abstractions`가 소유한다. Provider 구현은 이 package만 의존해 Store를
구현할 수 있으며 Actor·Spot application API에 의존하지 않는다.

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

 // Framework가 Store 수명을 인수한 경우 dependent runtime을 먼저 종료한 뒤 한 번 호출한다.
 dispose?(): void | Promise<void>;
}
```

Key는 Framework가 발급하는 opaque UTF-8 `1..1024` bytes 문자열이며 case-sensitive 비교를
사용한다. Version과 cursor는 provider가 발급하는 opaque UTF-8 `1..4096` bytes 문자열이다.
Value는 최대 1 MiB다. `retentionMs`가 없으면 만료되지 않으며, 만료 판단에는 provider clock을
사용한다. `storeNow`는 같은 provider 관측에서 얻은 시각이므로 Framework는 local clock을 TTL
판정에 사용하지 않는다. 지정한 `retentionMs`는 양의 safe integer여야 한다.

Framework는 provider Promise가 settle될 때까지 전달한 `Uint8Array`를 변경하거나 다른 operation의
buffer로 재사용하지 않는다. Provider는 반환한 `Uint8Array`를 Promise가 settle된 뒤 변경하거나 다른
결과와 공유하지 않는다.

`write(...)`는 모든 condition을 먼저 검사하고 모두 참일 때만 모든 mutation을 하나의 atomic
commit으로 적용한다. 조건 하나라도 거짓이면 mutation과 version 증가는 모두 0이고 `conflict`를
반환한다. Condition 종류와 수용 공간 counter 연산(`sumAtMost`·`add`), `corrupt` 결과의 의미는 [Location Store §4](../../../05-location-relocation/02-location-store-redis.ko.md#4-conditional-atomic-batch)·[§4.1](../../../05-location-relocation/02-location-store-redis.ko.md#41-수용-공간-counter)이 정한다. Conflict 결과에 domain state나
current value를 싣지 않으며 Framework가 필요한 key를 직접 read한다.

한 write request는 condition과 mutation을 합쳐 최대 2,048개의 unique key와 최대 4 MiB의 encoded
크기를 허용한다. 같은 key의 condition 또는 mutation을 중복할 수 없다.

`scan(...)`은 recovery와 maintenance가 bounded key set을 찾기 위한 필수 operation이다. Prefix는
UTF-8 `0..1024` bytes이고 limit은 `1..1000`이다. 첫 page가 만든 snapshot은 마지막 page까지
고정된다. Provider가 snapshot을 더 유지할 수 없으면 `expired`를 반환하고 Framework는 부분 결과를
버린 뒤 첫 page부터 다시 읽는다. 한 page는 encoded 4 MiB에 도달하면 limit보다 적은 item을 반환할
수 있다.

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

 // Reference가 없어도 성공하는 idempotent operation이다.
 delete(
 reference: ZLinkBlobReference,
 signal?: AbortSignal
 ): Promise<void>;

 dispose?(): void | Promise<void>;
}
```

Reference와 put 재시도의 의미는 [Relocation Store Redis §3–4](../../../05-location-relocation/03-relocation-store-redis.ko.md#3-reference와-저장-크기)가 정한다.
Node.js는 두 결과를 `alreadyStored`와 `conflict`로 표현한다. `retentionMs`는 양의 safe integer여야 한다.

Data chunk 하나는 application bytes 기준 최대 64 MiB이고, provider가 받는 encoded blob 상한은
[Relocation Store Redis §3](../../../05-location-relocation/03-relocation-store-redis.ko.md#3-reference와-저장-크기)이 소유한다. Actor·Spot relocation의 state·queue·timer handoff payload는 이 Store를
지나지 않는다 — Framework는 source memory의 payload를 chunk로 나눠 source–target ordered mesh
연결로 직접 전송한다. Store에 남는 정상 실행 책임은 Instance Spot cold activation의 최초
message·생성 정보 기록과, relocation 뒤 완료되는 pending request의 reply payload·terminal 결과
기록이다. Checksum과 record encoding은 Framework가 소유하며 provider는 payload를 해석하지 않는다.

## 3. 등록과 수명

Application은 기존 `addLocationStore(...)`와 `addRelocationStore(...)`로 두 capability를 각각 한 번
등록한다. 같은 의미의 `use*` method나 Redis 전용 등록 helper는 제공하지 않는다. 등록이 성공하면
Store instance의 수명은 Framework가 인수한다. Framework는 dependent runtime과 진행 중인 operation을
먼저 종료한 뒤 Store의 `dispose()`가 있으면 정확히 한 번 호출한다. 두 Store가 connection을 공유하면
각 Store의 dispose 뒤 connection을 닫을지는 provider가 reference count나 외부 ownership으로 관리한다.

호출 전에 `AbortSignal`이 중단되면 provider는 I/O와 commit을 시작하지 않는다. 호출을 시작한 뒤
중단되거나 transport 오류가 발생하면 commit 여부가 불확실할 수 있다. Framework는 Location Store의
직접 read와 version 또는 Relocation Store의 Framework-issued reference로 결과를 재조정한다.

입력 범위 위반과 동일 key 중복은 `TypeError` 또는 `RangeError`이고, 호출 전·중의 중단은 `AbortSignal`의
reason(기본 `AbortError`)이다. Conflict, Missing, Expired와 AlreadyStored는 닫힌 정상 결과다. 그 밖의 Store 호출
오류는 Framework가 provider failure로 분류한다(Java `IllegalArgumentException`·`CancellationException`, .NET
`ArgumentException`·`OperationCanceledException`이 아닌 예외와 같은 경계).

## 4. Redis extension

```ts
export interface ZLinkRedisLocationOptions {
 readonly url?: string;
 readonly client?: RedisClientType;
 readonly clientOptions?: RedisClientOptions;
 readonly keyPrefix: string;
 readonly operationTimeoutMs?: number;    // 기본 5000
}

export interface ZLinkRedisRelocationOptions {
 readonly url?: string;
 readonly client?: RedisClientType;
 readonly clientOptions?: RedisClientOptions;
 readonly keyPrefix: string;
 readonly operationTimeoutMs?: number;    // 기본 5000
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

공식 Redis package가 공개하는 provider 표면은 options 두 개와 Store 구현 class 두 개다. Redis key
layout, Lua script, private record encoding, retry와 connection lease는 implementation detail이다. 두
Store는 같은 Redis deployment와 client를 공유하거나 물리적으로 분리할 수 있다. 같은 deployment를
사용해도 서로 다른 `keyPrefix`를 사용하며 cross-store transaction은 요구하지 않는다.

## 5. etcd extension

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
 readonly operationTimeoutMs?: number;    // 기본 5000
}

export class ZLinkEtcdLocationStore implements ZLinkLocationStore {
 constructor(options: ZLinkEtcdLocationOptions);
 dispose(): Promise<void>;
}
```

이 선언은 `@zlink-systems/framework-locations-etcd` package root가 내보낸다. 공개하는 provider 표면은
options와 Location Store 구현 class 하나이며 Relocation Store는 제공하지 않는다. 각 option의 뜻과 조건은
[공통 option](../../../05-location-relocation/07-location-store-etcd.ko.md#11-공개-option)이 정하고, constructor는 그 조건에 어긋나면 etcd에 접속하기 전에
`TypeError` 또는 `RangeError`를 던진다. 같은 package가 Store 관리 도구 명령을 제공하며 그 형태는
[공통 스펙 §4.4](../../../05-location-relocation/07-location-store-etcd.ko.md#44-store-관리-도구-명령)가 정한다. 관리 도구의 갱신 engine은 package
root에서 내보내지 않는다. 나머지 동작은 [공식 etcd Location Store provider](../../../05-location-relocation/07-location-store-etcd.ko.md)가 소유한다.

## 6. PostgreSQL extension

```ts
export interface ZLinkPostgresqlLocationOptions {
 readonly connectionString: string;
 readonly schema?: string;                // 기본 "zlink"
 readonly namespace: string;
 readonly operationTimeoutMs?: number;    // 기본 5000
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

이 선언은 `@zlink-systems/framework-locations-postgresql` package root가 내보낸다. 공개하는 provider 표면은
두 Store 구현 class와 두 class가 함께 받는 options 하나이며, 두 Store는 따로 등록한다. 각 option의 뜻과
조건은 [공통 option](../../../05-location-relocation/08-location-store-postgresql.ko.md#12-공개-option)이 정하고(`operationTimeoutMs`는 공통 option의 `operationTimeout`을 밀리초로 쓴다),
constructor는 그 조건에 어긋나면 database에 접속하기 전에 `TypeError` 또는 `RangeError`를 던진다. SQL,
advisory lock 번호, 저장 형식, snapshot cursor와 connection pool은 implementation detail이다. Store 관리
도구는 이 package에 없다([공통 스펙 §4.2](../../../05-location-relocation/08-location-store-postgresql.ko.md#42-store-관리-도구)). 나머지 동작은 [공식 PostgreSQL provider](../../../05-location-relocation/08-location-store-postgresql.ko.md)가 소유한다.

## 7. 공개하지 않는 타입

다음 타입과 operation은 Framework private record 또는 Redis implementation detail이다.

- Authority·owner lease·reservation·capacity·fence·aggregate DTO
- `reserve`, `commit`, `abort`, `prepareAggregate` 같은 domain operation
- relocation phase·manifest·participant DTO와 provider-generated relocation reference
- raw Redis command adapter, script와 key codec
- Spot·Actor 전용 Store와 capability별 Store interface

Application이 사용하는 location 운영 query는
[Location, monitoring과 metrics](03-location-observability.ko.md)가 단독으로 소유한다.
