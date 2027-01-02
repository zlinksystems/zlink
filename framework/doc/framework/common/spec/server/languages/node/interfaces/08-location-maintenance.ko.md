# Node.js Location Store provider 언어별 interface

[Node.js 공개 interface 목차](README.ko.md) ·
[Location Runtime](../../../05-location-relocation/01-location-runtime.ko.md) ·
[Location Store SPI](../../../05-location-relocation/02-location-store.ko.md)

이 문서는 외부 provider가 구현하는 최소 public SPI와 공식 etcd extension의 public declaration을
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
반환한다. Condition 종류와 수용 공간 counter 연산(`sumAtMost`·`add`), `corrupt` 결과의 의미는 [Location Store §4](../../../05-location-relocation/02-location-store.ko.md#4-conditional-atomic-batch)·[§4.1](../../../05-location-relocation/02-location-store.ko.md#41-수용-공간-counter)이 정한다. Conflict 결과에 domain state나
current value를 싣지 않으며 Framework가 필요한 key를 직접 read한다.

한 write request는 condition과 mutation을 합쳐 최대 2,048개의 unique key와 최대 4 MiB의 encoded
크기를 허용한다. 같은 key의 condition 또는 mutation을 중복할 수 없다.

`scan(...)`은 recovery와 maintenance가 bounded key set을 찾기 위한 필수 operation이다. Prefix는
UTF-8 `0..1024` bytes이고 limit은 `1..1000`이다. 첫 page가 만든 snapshot은 마지막 page까지
고정된다. Provider가 snapshot을 더 유지할 수 없으면 `expired`를 반환하고 Framework는 부분 결과를
버린 뒤 첫 page부터 다시 읽는다. 한 page는 encoded 4 MiB에 도달하면 limit보다 적은 item을 반환할
수 있다.

## 2. 등록과 수명

Application은 `addLocationStore(...)`로 Store를 한 번
등록한다. 같은 의미의 `use*` method나 특정 provider 전용 등록 helper는 제공하지 않고, 등록 option 객체에도 Store 종류를 고르는 값을 두지 않는다. 등록이 성공하면
Store instance의 수명은 Framework가 인수한다. Framework는 dependent runtime과 진행 중인 operation을
먼저 종료한 뒤 Store의 `dispose()`가 있으면 정확히 한 번 호출한다. Store가 쓰는
connection을 언제 닫는지는 provider가 관리한다.

호출 전에 `AbortSignal`이 중단되면 provider는 I/O와 commit을 시작하지 않는다. 호출을 시작한 뒤
중단되거나 transport 오류가 발생하면 commit 여부가 불확실할 수 있다. Framework는 Location Store의
직접 read와 version으로 결과를 재조정한다.

### 2.1 메모리 Location Store

```ts
export class ZLinkInMemoryLocationStore implements ZLinkLocationStore {
 constructor();
}
```

모든 역할을 한 process에서 돌리는 application이 등록한다. `@zlink-systems/framework` package root가 내보낸다. Option은 없고
동작은 [공식 메모리 provider](../../../05-location-relocation/02-location-store.ko.md#71-공식-메모리-provider)가 정한다.

```ts
options.addLocationStore(new ZLinkInMemoryLocationStore());
```

## 3. etcd extension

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
options와 Location Store 구현 class 하나다. 각 option의 뜻과 조건은
[공통 option](../../../05-location-relocation/07-location-store-etcd.ko.md#11-공개-option)이 정하고, constructor는 그 조건에 어긋나면 etcd에 접속하기 전에
`TypeError` 또는 `RangeError`를 던진다. 저장소의 초기화, 시각 갱신과 만료 record의 정리는 Location 서버가 한다. 나머지 동작은 [공식 etcd Location Store provider](../../../05-location-relocation/07-location-store-etcd.ko.md)가 소유한다.

## 4. 공개하지 않는 타입

다음 타입과 operation은 Framework private record 또는 provider의 implementation detail이다.

- Authority·owner lease·reservation·capacity·fence·aggregate DTO
- `reserve`, `commit`, `abort`, `prepareAggregate` 같은 domain operation
- relocation phase·manifest·participant DTO와 provider-generated relocation reference
- 저장소의 raw command adapter와 key codec
- Spot·Actor 전용 Store와 capability별 Store interface

Application이 사용하는 location 운영 query는
[Location, monitoring과 metrics](03-location-observability.ko.md)가 단독으로 소유한다.
