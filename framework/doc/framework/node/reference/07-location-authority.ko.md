# 07. Location authority

[레퍼런스 목차](README.ko.md)

이 category는 Location Store 등록, `ZLinkLocationOptions` 조정, `ZLinkLocationReadiness`와
`ZLinkLocationRuntimeQuery`(`ZLINK_LOCATION_RUNTIME_QUERY`)가 제공하는 진입점을 다룬다. 정확한
signature는
[Location Store provider exact interface](../../common/spec/server/languages/node/interfaces/08-location-maintenance.ko.md),
[NestJS host adapter exact interface](../../common/spec/server/languages/node/interfaces/07-nestjs-host.ko.md)와
[Location 운영 조회와 observability exact interface](../../common/spec/server/languages/node/interfaces/03-location-observability.ko.md)가
소유한다.

---

## Location Store 등록 (구성 시점)

분산 discovery, Instance Spot cold activation 또는 Actor·Spot relocation을 사용하는 host가 Store
구현을 root에 등록한다.

```ts
zlinkFramework()
  .addLocationStore(new ZLinkEtcdLocationStore({
    endpoints: ["http://127.0.0.1:2379"],
    namespace: "game",
  })); // 작은 opaque location record를 저장하는 provider를 등록한다
```

**옵션.** 이 호출에는 다음 modifier가 붙는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| `.addLocationStore(store: ZLinkLocationStore)` | 없으면 분산 discovery·relocation 불가 | exact read, conditional atomic write(`write`), bounded prefix scan(`scan`)을 제공하는 Store 하나 |
| `ZLinkEtcdLocationOptions.endpoints` | 필수(하나 이상) | etcd client 주소 목록. 모두 `http://`이거나 모두 `https://` |
| `.namespace` | 필수 | 같은 저장소를 여러 서비스가 함께 쓸 때 record를 가르는 이름. UTF-8 1~64 bytes |
| `.tls`, `.credentials` | 없음 | 인증서와 etcd 사용자 인증 |
| `.operationTimeoutMs` | 5000 | operation 하나의 시간 상한 |

**완료 결과.** 반환값 없이 동기로 등록된다. Store는 정확히 하나만 등록한다 — 두 번
등록하거나 필요한데 없으면 startup 검증에서 configuration error로 드러난다. Store에 `dispose()`가
있으면 Framework가 dependent runtime을 먼저 종료한 뒤 정확히 한 번 호출한다.

**선택 기준.** Manual peer만 사용하고 분산 location 기능이 필요 없는 node는 이 항목을 생략하고 시작할
수 있다. 공식 etcd provider 외에 같은 `ZLinkLocationStore`(opt-in package
`@zlink-systems/framework-provider-abstractions`만 의존)를 구현하는 다른 provider도 등록할 수
있다.

---

## `configureLocations()` (구성 시점)

Owner lease, polling, route cache와 message-follow window를 조정한다.

```ts
zlinkFramework().configureLocations()
  .ownerLeaseTtlMs(20_000)
  .messageFollowDurationMs(30_000);
```

**옵션.** 자주 조정하는 값은 다음과 같다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| `.ownerLeaseRenewIntervalMs(value)` / `.ownerLeaseTtlMs(value)` / `.ownerLeaseFencingMarginMs(value)` / `.ownerLeaseRenewTimeoutMs(value)` | 5000 / 15000 / 5000 / 3000 | Owner lease 갱신 주기와 유효기간(ms). `max(renewInterval, renewTimeout) + renewTimeout < ttl - fencingMargin`을 만족해야 한다 |
| `.pollingIntervalMs(value)` | 1000 | Store 상태 확인 주기 |
| `.storeFailureGraceMs(value)` | 30000 | Store 장애를 감내하는 유예 시간 |
| `.routeCacheMaxAgeMs(value)` / `.messageFollowDurationMs(value)` | 15000 / 30000 | `0`이면 기능을 끈다. 둘 다 양수면 cache age가 message follow duration보다 최소 5초 작아야 한다 |

**완료 결과.** 각 modifier는 `ZLinkLocationOptions`를 반환하는 동기 fluent 호출이다. Lease·polling
값이 0 이하이거나 위 부등식을 어기면 startup 검증에서 socket bind 전에 드러난다.

Relocation에는 별도 participant·record·callback 동시성·in-flight byte cap이 없다. Target staging은
receive 전에 host의 공유 Application Job Queue reservation을 잠시 얻고 유한한 durable handoff 뒤
반환하며, runnable turn은 이후 live permit을 점진적으로 얻는다. Core memory accounting, frame size와
Store limit은 그대로 적용한다.
[Relocation Flow §5.3](../../common/spec/server/05-location-relocation/04-relocation-flow.ko.md#53-relocation-전용-capacity-제한을-두지-않는다)을
참고한다.

**선택 기준.** 기본값이 배포 환경(네트워크 지연, Store 응답 시간)에 맞지 않을 때만 조정한다.

---

## `isPeerReady` (ZLinkLocationReadiness)

특정 MeshName·role(선택적으로 특정 node)의 peer가 준비됐는지 확인한다.

```ts
const ready = await locationReadiness.isPeerReady("play", ZLinkLocationRole.Spot);
```

**옵션.** 이 호출에는 다음 modifier가 붙는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| `nodeRid` | 생략(role 전체 기준) | 특정 node로 좁혀서 확인 |
| `signal` | 없음 | 이 `Promise`의 대기만 취소한다 |

**완료 결과.** `Promise<boolean>`을 반환한다. 별도 실패 kind 없이 준비 여부만 알려준다.

**선택 기준.** 특정 역할의 peer가 준비될 때까지 기다리는 startup 순서 제어나 헬스체크에 사용한다.

---

## `getStatus` (ZLinkLocationRuntimeQuery)

Location runtime 자체의 상태(Store 연결, owner lease 갱신)를 확인한다.

```ts
const status = await locationQuery.getStatus();
```

**옵션.** 이 진입점에는 선택적 `signal`만 있다.

**완료 결과.** `ZLinkLocationRuntimeStatus`를 반환한다. Store 연결과 owner lease 갱신 상태를
나타내는 field로 구성된다.

**선택 기준.** Location 인프라 자체의 건강 상태를 진단할 때 사용한다. 특정 peer 준비 여부는
`isPeerReady`를 사용한다.

---

## `listTopology` / `listServiceSummaries` (ZLinkLocationRuntimeQuery)

등록된 node topology나 MeshName별 서비스 요약을 페이지 단위로 조회한다.

```ts
const page = await locationQuery.listTopology(
  { meshName: "play", state: ZLinkLocationTopologyState.Ready },
  { pageSize: 200 },
);
```

**옵션.** 두 호출 모두 다음 modifier를 받는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| filter(`ZLinkLocationTopologyFilter`/`ZLinkLocationServiceSummaryFilter`) | 전체(모든 field 생략) | MeshName·NodeRid·State로 결과를 좁힌다 |
| `page.pageSize` | 100 | 1..1000 범위의 정수 |
| `page.continuationToken` | 생략(첫 페이지) | 이전 응답이 반환한 opaque token. Application이 직접 해석하거나 다른 query에 재사용하지 않는다 |

**완료 결과.** `ZLinkLocationPage<T>`를 반환한다. Continuation token이 없으면 마지막 페이지다.
Store key·version, owner lease generation, descriptor payload 같은 내부 정보는 반환하지 않는다.

**선택 기준.** 운영 도구에서 등록된 node나 서비스 현황을 사람이 볼 수 있는 형태로 조회할 때 사용한다.
단일 MeshName·ChannelName의 실시간 가용성 판단에는 topology-discovery category의 상태 조회
항목을 사용한다.

---

전체 근거는
[Location Store provider exact interface](../../common/spec/server/languages/node/interfaces/08-location-maintenance.ko.md)와
[Location 운영 조회와 observability exact interface](../../common/spec/server/languages/node/interfaces/03-location-observability.ko.md)를
참고한다.
