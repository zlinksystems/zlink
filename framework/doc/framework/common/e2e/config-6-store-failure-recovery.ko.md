<!-- framework-adapter-nav:start -->
[E2E 목차](README.ko.md) | [이전: Resilience](config-5-resilience-lifecycle.ko.md) | [다음: Monitoring](config-7-monitoring.ko.md)
<!-- framework-adapter-nav:end -->

# Config 6 — Location Store 장애

Location Store는 service와 stateful object의 current 위치, 그리고 relocation 뒤에 끝난 request의 완료 결과를
보관한다. Actor·Spot의 state handoff payload와 Instance Spot의 첫 message는 저장하지 않고 node 사이로 직접
보낸다. Store가 잠시 응답하지 않아도 이미 ready인 transport connection을 즉시 끊지는 않는다. 이미 실행 중인 Actor·Spot도
Store가 멈춘 것만으로는 멈추지 않는다. Owner가 실행을 멈추는 것은 실행권을 잃은 것을 확인했거나 혼자 떨어져 나갔을 때다.

이 config는 Store 중단·지연·복구와 provider crash를 실제 process로 만들고 public status, operation result와
application handler evidence를 확인한다. E2E client가 descriptor, owner lease, authority row와 relocation
chunk를 직접 읽거나 해석하지 않는다.

## 1. 확인 범위

- 정상 baseline과 polling 기반 automatic discovery
- Store 장애 중 기존 connection 유지와 신규 topology 변경 보류
- Owner lease 만료 뒤 stale provider 제외와 replacement
- Store 장애 중 실행 중인 Actor·Spot의 계속 실행과 복구
- Store 응답 지연과 무관한 application 처리의 격리
- Store 장애 중 relocation의 결과, 장기 relocation과 owner replacement
- Public operational query pagination과 capacity 결과

## 2. 배포 구성

| 역할 | 수 | 하는 일과 분리 이유 |
|---|---:|---|
| Location Store | 1 | Automatic topology, object location과 owner lease를 제공한다. Location 서버 container 하나이며 harness가 이 container만 중지·지연할 수 있다. |
| Provider | 2 | Channel handler, Actor·User Spot·Instance Spot factory와 relocation adapter를 제공한다. |
| Consumer | 1 | Object Client와 Channel caller다. Public RouteMesh·Host status와 object operation endpoint를 제공한다. |
| E2E client | 1 | 역할 server의 public application endpoint만 호출한다. |

Owner lease renew interval, TTL, owner isolation timeout, polling interval과 Store failure grace는 runner configuration에 명시한다.
시간 경계는 이 값과 tolerance에서 계산하며 임의의 settle sleep을 더하지 않는다. Store process와 provider
process의 stop·restart는 runner가 외부에서 수행한다.

## 3. 공통 실행과 판정 방법

각 scenario는 fresh Store namespace와 object IDs를 사용한다. Store 장애는 public status와 operation result로
확인하고, 복구 뒤에는 status ready와 실제 request 성공을 모두 확인한다. Status observer가 모든 중간
state를 전달한다고 가정하지 않고 마지막 `GetStatus`를 대조한다.

Store를 다시 시작할 때는 멈춘 container를 그대로 켠다. 새 container로 바꾸면 기록이 없는 다른 Store가 되어
실행 중이던 host가 모든 객체를 폐기하기 때문이다([실행권 판정과 재참여](../spec/server/05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)).

Application handler가 Store와 무관한 요청을 처리하는지 확인할 때는 Store proxy의 response gate를
application signal로 제어한다. Latency percentile의 작은 차이를 flaky threshold로 비교하지 않는다.

## 4. Scenario

### Track A — 정상 상태와 polling을 확인

#### SF-A1 Store 정상 상태 baseline

우선순위: `P0`

Store 장애 scenario를 판정하려면 먼저 같은 topology가 정상 상태에서 ready이고 request를 처리하는지
확인해야 한다.

**검증 질문:** 두 provider가 ready target으로 보이고 Channel request가 둘 중 하나에서 처리되는가.

- 시작 조건: Location Store, provider A·B와 consumer가 정상 실행 중이다.
- 절차: Consumer의 public RouteMesh status를 읽고 서로 다른 request 20개를 보낸다.
- 검증: Status는 ready target count 2를 제공하고 20개 request가 reply 하나씩 받는다. Handler count 합계는
  20이다.
- 세부 동작: [정상 처리 순서](../spec/server/05-location-relocation/01-location-runtime.ko.md)와
  [Read와 CAS](../spec/server/05-location-relocation/01-location-runtime.ko.md#61-read와-cas)를 검증한다.

#### SF-A2 Watch 없이 polling으로 provider 변경을 반영한다

우선순위: `P1`

Provider-specific watch가 없는 Location Store도 bounded snapshot polling으로 topology를 갱신할 수 있어야
한다.

**검증 질문:** Provider 추가·제거가 configured polling interval 안에서 public status와 request target에
반영되는가.

- 시작 조건: Polling만 제공하는 Store extension과 provider A가 ready다.
- 절차: Provider B를 시작하여 ready target 증가를 기다린다. B를 정상 종료하고 target 감소를 기다린다.
- 검증: B 추가 뒤 두 provider가 request를 처리할 수 있고 제거 뒤에는 A만 처리한다. 모든 대기는 polling
  interval과 common tolerance에서 계산한다.
- 세부 동작: [Location runtime §3](../spec/server/05-location-relocation/01-location-runtime.ko.md)을
  검증한다.

### Track B — Location Store 장애 중 fail-static 경계를 확인

#### SF-B1 Store 장애 중 기존 connection을 유지한다

우선순위: `P0`

Store polling 실패만으로 이미 ready인 transport가 끊기는 것은 아니다. Peer liveness가 정상인 동안 기존
connection으로 message를 계속 처리할 수 있다.

**검증 질문:** Location Store 중단 중에도 기존 provider request가 성공하는가.

- 시작 조건: SF-A1 baseline이 통과했고 두 peer가 ready다.
- 절차: 지속 request를 보내는 중 runner가 Location Store를 중지한다. Owner lease TTL보다 짧은 검증
  구간에 request 결과와 status를 읽는다.
- 검증: Existing connection의 requests는 계속 reply를 받는다. Status는 정식 degraded reason을 제공할 수
  있지만 ready transport를 Store 오류만으로 즉시 제거하지 않는다.
- 세부 동작: [Location runtime §4](../spec/server/05-location-relocation/01-location-runtime.ko.md)의
  fail-static 경계를 검증한다.

#### SF-B2 Failure grace를 넘겨도 기존 connection과 신규 discovery를 구분한다

우선순위: `P1`

Failure grace를 넘긴 뒤에는 Store에서 검증할 수 없는 신규 provider를 연결 대상으로 추가하지 않는다.
이미 ready인 transport는 자체 liveness가 정상인 동안 유지할 수 있다.

**검증 질문:** 장기 Store 장애 중 기존 request는 성공하고 새 provider는 target에 추가되지 않는가.

- 시작 조건: Provider A만 ready이고 failure grace가 명시되어 있다.
- 절차: Store를 grace보다 길게 중지하고 provider B를 시작한다. A에 request를 계속 보낸다.
- 검증: A requests는 성공하며 public status에 B가 ready target으로 추가되지 않는다. Store 복구 뒤에만 B가
  current target set에 들어간다.
- 세부 동작: [Location runtime §4](../spec/server/05-location-relocation/01-location-runtime.ko.md)를
  검증한다.

#### SF-B3 Store 장애만으로 실행 중인 객체를 멈추지 않는다

우선순위: `P0`

Store가 멈추면 누구도 owner를 바꿀 수 없으므로, 실행 중인 Actor·Spot은 Store가 돌아올 때까지 시간 제한 없이 처리한다. 새로
만들거나, 위치를 처음 찾거나, 새 relocation을 시작하는 것처럼 Store가 필요한 작업만 실패한다.

**검증 질문:** Owner lease TTL과 owner isolation timeout을 모두 넘긴 Store 장애 중에도 실행 중인 Instance Spot의 request와 timer가
계속되고, 새 객체 생성만 `Unavailable`인가.

- 시작 조건: Consumer와 provider connection은 ready이고 provider에 active Instance Spot과 periodic timer가
  있다. `RouteCacheMaxAge`는 기본값이고, consumer는 중지 전에 이 Instance Spot에 request를 보내 성공한 적이 있다.
  Consumer도 같은 Location Store를 쓰는 RouteMesh peer이고, 중지 전에 provider와 Store 시각이 실린 ACK를 주고받을 만큼(기본값에서 10초
  이상) 이어져 있었다. 이 connection은 시험이 끝날 때까지 끊지 않는다. Store를 중지하면 Store 시각도 멈춘다.
- 절차: Store를 중지하고 owner isolation timeout보다 길게 기다린다. 같은 Instance Spot에 request를 보내고 timer application evidence를
  읽는다. 처음 쓰는 ID로 새 Actor 생성을 요청한다. Store를 다시 시작한 뒤 같은 생성을 다시 요청한다.
- 검증: 중지 중에도 request는 같은 instance에서 성공하고 timer callback evidence가 계속 증가한다. 새 Actor 생성은 `Unavailable`로 끝나고
  복구 뒤에는 성공한다. 복구 뒤에도 Instance Spot은 같은 instance다.
- 세부 동작: [Object routing과 생성 recovery](../spec/server/05-location-relocation/06-failure-failover-policy.ko.md#4-object-routing과-생성-recovery)와
  [Store 장애 중 실행권](../spec/server/05-location-relocation/01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)을 검증한다.

### Track C — Stale provider와 lifecycle을 구분

#### SF-C1 Crash한 provider를 lease 만료 뒤 제외한다

우선순위: `P0`

Provider가 descriptor를 지우지 못하고 종료되어도 owner lease가 만료되면 current ready target으로 사용할 수
없다.

**검증 질문:** Provider B crash 뒤 ready target에서 B가 빠지고 follow-up request를 A만 처리하는가.

- 시작 조건: A와 B가 ready이고 각자 baseline request를 처리했다.
- 절차: Runner가 B를 강제 종료하고 configured owner lease가 만료된 뒤 public status가 current target
  set에 수렴할 때까지 기다린다. Follow-up request 20개를 보낸다.
- 검증: Status의 ready peer·target에는 B가 없고 20개를 A가 처리한다. B endpoint로 반복 timeout을 발생시켜
  성공으로 간주하지 않는다.
- 세부 동작: [실행 중인 node와 제공 기능을 찾는다](../spec/server/05-location-relocation/01-location-runtime.ko.md#4-실행-중인-node와-제공-기능을-찾는다)를
  검증한다.

#### SF-C2 정상 Shutdown은 lease expiry를 기다리지 않는다

우선순위: `P1`

정상 Shutdown은 신규 selection을 먼저 막고 owner 정보를 정리하므로 crash처럼 TTL 만료까지 기다릴 필요가
없다.

**검증 질문:** Provider B의 `Stopped/None` 직후 status에서 B가 제외되고 A가 계속 처리하는가.

- 시작 조건: A와 B가 ready다.
- 절차: B에 public Shutdown을 호출하고 Host terminal을 기다린다. 즉시 consumer status를 polling하고
  follow-up requests를 보낸다.
- 검증: B는 신규 target에서 빠지고 이미 accepted work만 bounded하게 끝낸다. Shutdown terminal 뒤 A가 모든
  follow-up request를 처리한다.
- 세부 동작: [Host maintenance §10](../spec/server/05-location-relocation/05-host-relocation-flow.ko.md)을 검증한다.

#### SF-C3 이전 owner lifecycle이 replacement를 바꾸지 못한다

우선순위: `P0`

같은 역할이 빠르게 재시작되어도 이전 process의 늦은 lease 동작이나 message가 새 lifecycle을 current에서
제외해서는 안 된다.

**검증 질문:** Paused old process를 재개해도 replacement가 ready 상태와 request 처리를 유지하는가.

- 시작 조건: Provider A를 process pause하여 lease가 만료되게 하고 replacement A2를 시작해 ready로 만든다.
- 절차: A2가 marker request를 처리한 뒤 old A를 재개한다. 서로 다른 marker의 requests를 계속 보낸다.
- 검증: Public status는 A2를 current ready peer로 유지하고 requests는 A2에서 한 번씩 처리된다. Old A의
  handler evidence는 증가하지 않는다.
- 세부 동작: [Failover policy §3](../spec/server/05-location-relocation/06-failure-failover-policy.ko.md)을 검증한다.

#### SF-C4 여러 service role을 가진 host를 한 lifecycle로 정리한다

우선순위: `P0`

한 process가 여러 MeshNode, ClientServer Server와 fanout publisher를 제공해도 host crash·restart 뒤 각 role은
같은 current lifecycle로 수렴해야 한다.

**검증 질문:** Multi-role host replacement 뒤 모든 역할이 새 process에서 ready가 되고 old 역할은
선택되지 않는가.

- 시작 조건: 한 host가 두 RouteMesh Channel, ClientServer Channel과 fanout publisher를 제공하고 모두
  ready다.
- 절차: Host를 강제 종료하고 replacement를 시작한다. 각 public status가 ready가 된 뒤 role별 marker를
  한 번 보낸다.
- 검증: 모든 marker를 replacement handler가 한 번 처리하고 old process evidence는 증가하지 않는다.
- 세부 동작: [Transport liveness §6](../spec/server/02-channel-transport/05-transport-liveness.ko.md)를
  검증한다.

#### SF-C5 Public operational query를 bounded page로 읽는다

우선순위: `P0`

Object가 많은 namespace를 한 번에 반환하면 응답 크기와 memory 사용이 무제한이 된다. Public operational
query는 page size와 continuation token을 사용해야 한다.

**검증 질문:** 1,001개 object를 page size 1·100·1000으로 읽어 중복·누락 없이 모두 얻는가.

- 시작 조건: Public manager operations로 1,001개 ready objects를 생성한다.
- 절차: 각 page size variant에서 첫 page부터 continuation이 끝날 때까지 public query를 반복한다.
- 검증: 각 page item 수는 요청 상한을 넘지 않고 전체 logical IDs는 1,001개로 정확하다. Continuation은
  client가 해석하거나 수정하지 않는다.
- 세부 동작: [Location runtime — 운영 도구에서 현재 위치를 조회한다](../spec/server/05-location-relocation/01-location-runtime.ko.md#74-운영-도구에서-현재-위치를-조회한다)를 검증한다.

#### SF-C5A ID 조회와 page 결과의 object 상태를 구분한다

우선순위: `P0`

Public object query에서 missing exact lookup은 empty이고 page에는 해당 항목이 없다. 존재하는 object만
`Creating`, `Ready`, `Unavailable` entry를 반환한다. Store 조회 자체가 실패하면 일부 page를 정상 결과처럼
반환하지 않는다.

**검증 질문:** Missing은 empty/absent이고 세 object 상태는 entry로 일치하며 Store failure는 page 전체 error인가.

- 시작 조건: Missing ID, creation gate에서 대기하는 object, Ready object와 owner loss 뒤 Unavailable object를
  준비한다.
- 절차: 각 ID를 개별 조회하고 같은 objects를 포함하는 bounded page를 조회한다. Fresh fixture에서 Store
  request를 실패시킨 뒤 같은 page를 다시 조회한다.
- 검증: Missing exact lookup은 empty이고 page에는 missing ID 항목이 없다. `Creating`, `Ready`,
  `Unavailable` objects는 ID 조회와 page item에서 같은 상태 entry를 반환한다. Store failure variant는
  items나 continuation을 포함하지 않는 page 전체 error다.
- 세부 동작: [Location runtime — 운영 도구에서 현재 위치를 조회한다](../spec/server/05-location-relocation/01-location-runtime.ko.md#74-운영-도구에서-현재-위치를-조회한다)를 검증한다.

### Track D — Store 복구 뒤 current topology 수렴

#### SF-D1 짧은 장애는 기존 connection을 불필요하게 바꾸지 않는다

우선순위: `P0`

Failure grace 안에 Store가 복구되면 마지막 stable target set과 current connections를 유지한 채 fresh
snapshot으로 reconcile할 수 있다.

**검증 질문:** 짧은 Store 장애 전후로 같은 providers가 requests를 계속 처리하는가.

- 시작 조건: A와 B가 ready이고 지속 request workload가 실행 중이다.
- 절차: Store를 owner lease TTL보다 짧게 중지했다가 재시작한다. Status가 ready로 복구될 때까지 workload를
  유지한다.
- 검증: 모든 request가 terminal result를 하나씩 받고 current provider set은 A·B로 유지된다. Application
  evidence에 불필요한 re-registration 호출은 없다.
- 세부 동작: [Store 장애 중 실행권과 새 작업 수용](../spec/server/05-location-relocation/01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)을 검증한다.

#### SF-D2 긴 장애 뒤 살아 있는 provider만 유지한다

우선순위: `P0`

Store가 멈춘 동안에는 Store 시각도 멈추므로 lease가 만료되지 않는다. 복구한 뒤 살아 있는 provider는 같은 lease를 갱신해 그대로 이어 가고,
장애 중 crash한 provider는 lease가 만료되어 target set에서 빠져야 한다.

**검증 질문:** Long outage 복구 뒤 실행 중인 A는 유지되고 crash한 B만 제외되는가.

- 시작 조건: A와 B가 ready다. Consumer도 같은 Location Store를 쓰는 RouteMesh peer이고, 중지 전에 A와 Store 시각이 실린 ACK를
  주고받을 만큼(기본값에서 10초 이상) 이어져 있었다. B가 종료된 뒤에도 A와 consumer의 connection은 끊지 않는다. Store를 중지하면
  Store 시각도 멈춘다.
- 절차: Store를 TTL보다 길게 중지하고 그 사이 B를 강제 종료한다. Store를 재시작하고 consumer status가
  수렴할 때까지 A requests를 보낸다.
- 검증: A로 가는 requests는 중지 중에도 계속 성공하고 복구 뒤 ready target은 A 하나다. B를 replacement로
  자동 생성하거나 이전 route로 보내지 않는다.
- 세부 동작: [실행권 판정과 재참여](../spec/server/05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)와
  [정상 처리 순서](../spec/server/05-location-relocation/01-location-runtime.ko.md)를 검증한다.

#### SF-D3 Public status가 Ready·Degraded·Ready로 수렴한다

우선순위: `P1`

Application은 Store 장애와 복구를 public topology status에서 확인할 수 있어야 한다.

**검증 질문:** 한 장애 cycle의 latest status가 정상, degraded, 정상 상태를 순서대로 반영하는가.

- 시작 조건: Consumer observer가 initial Ready status를 받았다.
- 절차: Store를 중지하여 degraded status를 기다리고 다시 시작하여 Ready status를 기다린다.
- 검증: 같은 source에서 관찰한 sequence는 증가하고 각 단계의 마지막 `GetStatus`가 실제 Store·target
  상태와 일치한다. 모든 중간 event의 존재는 요구하지 않는다.
- 세부 동작: [Runtime monitoring §3](../spec/server/06-observability/01-runtime-monitoring.ko.md)을
  검증한다.

### Track E — 느린 Store 응답을 application dispatch와 격리

#### SF-E1 Store response가 대기 중이어도 무관한 request를 처리한다

우선순위: `P1`

Store I/O가 느리다는 이유로 같은 process의 event loop나 application execution lane 전체가 멈추면 안 된다.

**검증 질문:** Store query가 response gate에서 대기하는 동안 Store와 무관한 Channel request가 완료되는가.

- 시작 조건: Store proxy가 특정 query response를 application signal에서 보류할 수 있고 normal Channel
  handler는 Store를 사용하지 않는다.
- 절차: Public operation으로 Store query를 시작하여 proxy-held를 확인한다. 그 상태에서 Channel request
  100개를 보내 모두 완료한 뒤 Store response를 해제한다.
- 검증: Channel requests는 Store gate 해제 전에 reply를 하나씩 받는다. Store operation도 해제 뒤 정식
  terminal을 반환한다.
- 세부 동작: [Worker offload](../spec/server/01-execution/02-handler-turn-and-execution-gate.ko.md)의 I/O wait 격리를
  검증한다.

### Track F — Relocation과 owner recovery의 public 결과를 확인

SF-F3은 폐기한 번호다. 다른 scenario에 다시 쓰지 않는다.

#### SF-F1 Cross-language object 위치와 state를 해석한다

우선순위: `P0`

한 언어 runtime이 만든 Actor·Instance Spot을 다른 언어 caller와 replacement runtime이 같은 global identity와
state로 사용해야 한다.

**검증 질문:** 방향이 있는 언어 조합에서 create·request·relocation 뒤 같은 application state를 얻는가.

- 시작 조건: Source와 target 언어가 같은 stable type과 public packet contract를 제공한다.
- 절차: Source 언어에서 object를 만들고 state를 변경한다. 다른 언어 caller가 request하고, target 언어로
  relocation한 뒤 다시 request한다.
- 검증: Public ID와 ObjectGeneration은 유지되고 payload·reply와 state 값이 모든 방향에서 같다.
- 세부 동작: [Public contract governance](../spec/server/00-foundation/01-public-contract-governance.ko.md)의 interop을 검증한다.

#### SF-F2 장기 relocation은 operation deadline 안에서 완료하고 실패 뒤 새 call을 허용한다

우선순위: `P0`

Capture·restore가 오래 걸려도 current relocation operation의 absolute deadline 안에서는 완료할 수 있어야
한다. 중간 실패한 operation을 자동으로 재개하지 않고 Application이 시작한 새 call로 다시 시도한다.

**검증 질문:** Long-running relocation은 성공하고 실패 variant 뒤 새 relocation만 성공하는가.

- 시작 조건: Adapter capture를 application signal에서 장시간 보류할 수 있다.
- 절차: 첫 relocation을 operation deadline보다 짧지만 여러 owner lease renew interval을 넘도록 유지한 뒤
  해제한다. Fresh object의 second relocation은 relay 수신 준비 reply 전의 명시적 target 실패로 실패시키고
  새 call을 시작한다.
- 검증: 첫 operation은 state를 보존하여 성공한다. Failed operation은 source location과 state를 유지하고
  새 operation ID의 call만 target에서 완료한다.
- 세부 동작: [Actor와 Spot relocation 전체 흐름](../spec/server/05-location-relocation/04-relocation-flow.ko.md)을 검증한다.

#### SF-F4 ObjectGeneration과 owner replacement를 public ref로 구분한다

우선순위: `P0`

Relocation은 같은 logical incarnation을 유지하고 explicit close 뒤 recreate는 새 incarnation을 만든다.

**검증 질문:** Relocation은 ObjectGeneration을 유지하고 close·recreate는 더 높은 새 값을 반환하는가.

- 시작 조건: Actor와 Instance Spot의 initial public refs를 저장한다.
- 절차: 각 object를 다른 node로 relocate하여 ref를 다시 조회한다. 이후 public close·destroy하고 같은 ID를
  Actor는 `GetOrCreate`, Instance Spot은 새 Instance intent message로 recreate한다.
- 검증: Relocation 뒤 generation은 initial과 같고 location만 target으로 바뀐다. Recreate ref는 다른
  nonzero generation이며 이전 exact ref lifecycle call은 current object를 바꾸지 않는다.
- 세부 동작: [Failover policy §4.1](../spec/server/05-location-relocation/06-failure-failover-policy.ko.md)을
  검증한다.

#### SF-F5 Creating owner crash 뒤 다음 request가 새 activation을 시작한다

우선순위: `P0`

Instance Spot의 첫 message는 target의 memory에만 있다. Cold activation 중 owner가 crash하면 그 생성을 이어 가지
않으며, 남은 reservation을 해제한 뒤 다음 request가 새 생성을 시작한다.

**검증 질문:** Creating owner crash 뒤 pending request가 failure 하나로 끝나고, follow-up request가 새 activation에서
처리되는가.

- 시작 조건: Instance factory initialize를 application gate에서 보류한다.
- 절차: Cold request가 factory-held인 것을 확인하고 owner process를 강제 종료한다. Pending terminal을
  수집하고, 종료된 owner의 reservation이 해제될 수 있게 된 뒤 새 request를 보낸다.
- 검증: Pending request는 정식 failure 하나로 끝나고 그 handler는 실행되지 않는다. Follow-up request는 새
  activation에서 한 번 처리된다. Old owner evidence는 증가하지 않는다.
- 세부 동작: [Message를 받은 node에서 Instance Spot을 처음 만든다](../spec/server/05-location-relocation/01-location-runtime.ko.md#71-message를-받은-node에서-instance-spot을-처음-만든다)와
  [Failure와 failover §4.4](../spec/server/05-location-relocation/06-failure-failover-policy.ko.md#44-instance-spot-cold-activation과-owner-장애를-구분한다)를
  검증한다.

#### SF-F6 Operational query 중 concurrent 변경을 다음 page cycle에 반영한다

우선순위: `P0`

Paged query 중 object가 추가·제거되어도 한 scan에서 duplicate ID를 반환하거나 continuation을 해석 오류로
끝내서는 안 된다.

**검증 질문:** Concurrent create·delete 중 각 completed scan이 bounded pages와 unique IDs를 반환하는가.

- 시작 조건: 1,001개 ready objects와 page size 100 query를 준비한다.
- 절차: 첫 page를 받은 뒤 일부 object를 create·delete하고 continuation을 끝까지 읽는다. 새 scan을 다시
  시작한다.
- 검증: 각 scan 안의 IDs는 중복이 없고 page 상한을 지킨다. 두 번째 scan은 완료된 current mutations를
  반영한다. Client는 continuation token을 수정하지 않는다.
- 세부 동작: [Location runtime — 운영 도구에서 현재 위치를 조회한다](../spec/server/05-location-relocation/01-location-runtime.ko.md#74-운영-도구에서-현재-위치를-조회한다)를 검증한다.

#### SF-F7 Large state relocation은 chunk 경계를 넘어도 복원한다

우선순위: `P0`

Framework는 relocation adapter 전용 크기 상한을 두지 않고, participant state를
`RelocationPayloadChunkLimit` 이하의 chunk로 나눠 source에서 target으로 직접 전송하고 checksum 검증 뒤
복원한다. `RelocationInFlightPayloadBudget`보다 큰 payload도 chunk가 순서대로 흘러가며 시작하고 완료한다.

**검증 질문:** Chunk 경계와 그보다 한 byte 큰 state, in-flight 예산보다 큰 state를 모두 보존하여
복원하는가.

- 시작 조건: Public application API로 설정한 chunk limit와 정확히 같은 deterministic participant state,
  한 byte 초과한 state와 in-flight payload 예산보다 큰 state를 separate fixtures로 만든다.
- 절차: 각 object를 target node로 Relocate하고 public request로 state checksum·length를 조회한다.
- 검증: 모든 state가 target에서 checksum·logical length가 같고 request를 처리한다. 한 byte 큰 state와
  예산보다 큰 state는 크기 상한을 이유로 `Blocked/StateIncompatible`로 끝나지 않는다.
- 세부 동작: [Actor와 Spot relocation 전체 흐름](../spec/server/05-location-relocation/04-relocation-flow.ko.md)의 chunk 분할과
  in-flight 예산 경계를 검증한다.

#### SF-F8 Target owner lease가 만료되면 source를 유지한다

우선순위: `P0`

Target preparation 중 target owner가 current가 아니게 되면 stale completion으로 commit해서는 안 된다.

**검증 질문:** Target process pause로 lease가 만료되면 Relocate가 실패하고 source handler가 계속
동작하는가.

- 시작 조건: Target adapter restore가 application gate에서 대기한다.
- 절차: Restore-held 뒤 target process를 pause하여 owner lease deadline을 넘긴다. Process를 재개하고 gate를
  해제한다.
- 검증: Relocate는 target unavailable result로 끝나고 public current location은 source다. Source follow-up
  request가 성공하며 target handler는 신규 workload를 받지 않는다.
- 세부 동작: [Failover policy §5](../spec/server/05-location-relocation/06-failure-failover-policy.ko.md)을 검증한다.

#### SF-F9 Old lifecycle cleanup이 replacement service roles를 제거하지 않는다

우선순위: `P0`

빠른 restart에서 old process의 늦은 cleanup이 replacement service descriptor를 삭제하면 stateless service가
다시 unavailable해진다. 이 scenario는 Stateful Actor·Spot owner를 자동으로 replacement하지 않는 정책과
분리한다.

**검증 질문:** Old process 재개 뒤에도 replacement Channel이 계속 선택되는가.

- 시작 조건: Old Channel provider를 pause하여 lease를 만료시키고 same-role replacement provider를 ready로
  만든다.
- 절차: Replacement Channel request를 확인한 뒤 old provider를 재개하고 같은 request를 반복한다.
- 검증: Public status는 replacement provider를 current ready target으로 유지하고 모든 follow-up marker를
  replacement가 한 번 처리한다. 이 scenario에서는 Actor·Spot object location을 판정하지 않는다.
- 세부 동작: [Failover policy §3](../spec/server/05-location-relocation/06-failure-failover-policy.ko.md)을 검증한다.

#### SF-F10 많은 accepted requests와 relocation completion을 함께 처리한다

우선순위: `P0`

Accepted request가 많은 object를 이동해도 각 request의 reply와 relocation terminal이 중복되거나 누락되면
안 된다.

**검증 질문:** In-flight requests와 large replies 중 relocation해도 operation마다 terminal 하나를
받는가.

- 시작 조건: Stateful object의 handler가 request별 application signal에서 reply를 보류한다.
- 절차: 서로 다른 IDs의 requests를 많이 수락시킨 뒤 Relocate를 시작하고 signals를 해제한다. 일부 request의 signal은 caller가
  Relocate의 성공 terminal을 받은 뒤에 해제한다. 그 request들도 끝난 뒤 follow-up request를 보낸다.
- 검증: 각 accepted request는 reply, timeout 또는 relocation failure 중 하나로 한 번 끝난다. Relocate가 끝난 뒤에 완료된 request도
  같다. Relocate terminal도 하나이며 follow-up은 current target에서 한 번 처리된다.
- 세부 동작: [Host maintenance §7](../spec/server/05-location-relocation/05-host-relocation-flow.ko.md)을
  검증한다.

#### SF-F11 Waiter 종료와 전송 실패 뒤 payload 값을 보존한다

우선순위: `P0`

직접 전송이 relay 수신 준비 reply 전에 명시적으로 실패하거나 지원 언어의 relocation waiter가 취소되어도
mutable application payload를 다른 operation 값으로 재사용해서는 안 된다. Cancellation variant는 exact
interface가 지원하는 언어에서만 실행한다.

**검증 질문:** 공통 전송 실패와 지원 언어 cancellation 뒤 새 relocation이 자기 payload checksum만
target에 복원하는가.

- 시작 조건: 서로 다른 deterministic payload A와 B를 가진 two fresh objects를 준비한다.
- 절차: 공통 variant에서는 A의 직접 전송을 relay 수신 준비 reply 전에 명시적으로 실패시키고, 지원
  언어에서는 pending waiter cancellation도 실행한다. 이어서 B relocation을 실행한다.
- 검증: A awaitable은 전송 실패 또는 지원 언어의 cancellation 결과를 유지하고 A는 source memory에서
  복원된다. B target state checksum은 B와 정확히 같고 A bytes가 섞이지 않는다. 각 operation은 terminal
  하나를 가진다.
- 세부 동작: [Actor와 Spot relocation 전체 흐름](../spec/server/05-location-relocation/04-relocation-flow.ko.md)의 payload
  identity 결합과 실패 규칙을 검증한다.

#### SF-F12 Store 장애 중에는 새 relocation을 시작하지 않고 source가 계속 처리한다

우선순위: `P1`

State handoff payload는 source에서 target으로 직접 전송되지만, owner를 바꾸려면 Location Store에 기록해야 한다.
Store에 닿지 못하는 동안 Framework는 새 relocation을 시작하지 않으며, 옮기려던 object는 source에서 계속
실행된다. Relocation 뒤에 끝난 request의 reply는 그 결과를 Location Store에 기록한 다음에 보낸다.

**검증 질문:** Store 장애 중 Relocate가 `Blocked/StoreUnavailable`로 끝나고 source가 계속 처리하며, 복구 뒤 새
Relocate가 같은 state를 옮기는가.

- 시작 조건: Stateful object가 source에 ready이고, consumer가 이 object에 request를 보내 성공한 적이 있다. Store만
  중지하고 host 사이의 통신은 유지해, 후속 request가 끝날 때까지 source가 실행권을 잃지 않게 한다. 별도
  variant에서는 relocation 전에 queue에 들어가 target에서 실행되는 request의 handler를 application gate로 보류할 수 있다.
- 절차: Location Store를 중지하고 public Relocate를 호출한다. Terminal 뒤 source request를 보낸다. Store를 다시
  시작하고 새 Relocate를 호출한 뒤 target request를 보낸다. 별도 variant에서는 request를 보류한 채 relocation을
  끝내고, Store를 중지한 다음 gate를 해제한다. 이어서 Store를 다시 시작한다.
- 검증: 장애 중 Relocate는 `Blocked/StoreUnavailable`로 한 번 끝나고 source request는 성공한다. 복구만으로 앞의
  relocation이 재개되지 않으며, 새 Relocate 뒤 target request는 같은 state로 성공한다. 별도 variant의 caller는
  Store가 멈춘 동안 reply를 받지 않고, 전체 실행에서 terminal 하나만 받는다.
- 세부 동작: [Host relocation 흐름](../spec/server/05-location-relocation/05-host-relocation-flow.ko.md),
  [Store 장애 중 실행권](../spec/server/05-location-relocation/01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)과
  [Source가 바뀐 뒤 끝난 request](../spec/server/05-location-relocation/01-location-runtime.ko.md#93-source가-바뀐-뒤-끝난-request를-처리한다)를 검증한다.

### Track G — Capacity 결과를 public create·relocation으로 검증

#### SF-G1 Actor·Spot·stable type limit을 atomic하게 적용한다

우선순위: `P0`

한 creation이 여러 capacity limit을 함께 사용하면 일부 limit만 소비한 채 실패해서는 안 된다.

**검증 질문:** Concurrent creates의 성공 수가 모든 public limit을 지키고 failed create 뒤 capacity가
복구되는가.

- 시작 조건: Actor total, Spot total과 stable type limit을 서로 다른 작은 양수로 설정한다.
- 절차: 여러 caller가 마지막 slot보다 많은 creates를 동시에 시작하고 일부 factory는 application error를
  반환한다. 실패 뒤 새 create를 시도한다.
- 검증: Successful active counts는 어떤 limit도 넘지 않는다. Capacity가 없는 calls는
  `CapacityExceeded`이고 factory-failed calls는 active count에 남지 않는다. Cleanup 뒤 새 create가
  available slot을 사용할 수 있다.
- 세부 동작: [MeshNode §5](../spec/server/03-spot-actor/03-mesh-node.ko.md)를 검증한다.

#### SF-G2 Unlimited population과 activation concurrency를 구분한다

우선순위: `P0`

Population limit 0은 unlimited이며 activation concurrency는 동시에 factory를 실행하는 수만 제한한다.

**검증 질문:** Unlimited population에서 active objects가 유지되고 factory concurrency만 configured limit을
지키는가.

- 시작 조건: Population limits는 0, activation concurrency는 작은 양수다. Factory는 application gate에서
  active count를 기록한다.
- 절차: 많은 creates를 동시에 시작하고 factory gate를 순차 해제한다.
- 검증: Factory active count는 concurrency limit을 넘지 않지만 모든 valid creates는 결국 성공한다.
  Entry Spot은 Spot population에 포함되지 않고 member Actors는 Actor count에 포함된다.
- 세부 동작: [MeshNode §5](../spec/server/03-spot-actor/03-mesh-node.ko.md)를 검증한다.

## 5. 완료 기준

- 모든 판정은 public status, operation terminal, object lookup과 application handler·callback evidence를
  사용한다.
- Descriptor, lease token, authority row, Store version, relocation manifest·chunk와 provider buffer는 E2E
  assertion이 아니다.
- Store 장애·복구는 latest public status와 실제 follow-up request를 함께 확인한다.
- Time boundary는 configured lease·grace·poll interval에서 계산하고 arbitrary settle sleep을 사용하지 않는다.
- Store response delay는 application signal로 제어하며 작은 latency ratio로 pass/fail을 정하지 않는다.
