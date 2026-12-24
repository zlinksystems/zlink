# Framework runtime conformance fixture

이 디렉터리는 언어별 runtime이 함께 지켜야 하는 규칙을 언어 중립 JSON으로 고정한다.
내부 자료구조와 실행 규칙은 white-box test가 읽는 내부 불변식 fixture로 관리한다. 공개
spec의 동작은 application과 runtime port에서 관찰할 수 있는 사건, 결과와 partial order로
표현한 behavioral fixture로 관리한다. 어느 범주에도 구현 언어의 thread, executor, lock,
event-loop, private phase와 함수 이름을 넣지 않는다.

`serial-execution-v1.json`은 owner별 serial execution의 admission, lane arbitration과
same-owner 호출 규칙을 정의한다. 수치나 trace를 바꾸려면 C++/.NET/JVM/Node 소비 test와
common spec 내부 설계 장을 같은 변경 단위에서 갱신해야 한다.

`runtime-observation-v1.json`은 subscriber별 source-latest intermediate, bounded terminal
FIFO, source key 수명과 서로 분리된 loss counter를 정의한다. Source 사이의 공개 sequence
비교를 만들지 않으며, fixture의 terminal 배열은 terminal FIFO 안의 순서만 고정한다.

`location-store-provider-v1.json`은 etcd provider의 공개 검증 항목과 provider 공통 SPI
항목을 case ID, spec 위치, 필요한 인프라와 기대 관찰로 등록한다. Store 시각을 진행하거나
만료를 관찰하는 항목은 `requiresStoreManager`로 Store 관리 process가 필요함을 표시한다.
Redis 전용 항목은 `excludedRequirements`에 적용 제외 근거를 기록한다. Byte 형식은
`../protocol/golden/location-store-etcd-v1.json`이 소유한다.
각 언어 시험은 `{ "language": "cpp|dotnet|jvm|node", "cases": [{ "id": "etcd.…", "status": "passed" }] }`
형식으로 실제 결과를 제출한다. `node scripts/etcd/check-conformance-coverage.mjs cpp.json dotnet.json jvm.json node.json`은
모든 ID의 통과를 요구하며, 누락·skip·실패·중복·알 수 없는 ID를 거부한다. 한 언어의 시험에서는
`--language cpp`처럼 대상 언어를 지정한다. 인프라 사용법은 `scripts/etcd/README.ko.md`에 있다.

`message-follow-suppression-v1.json`은 exact source·target route fence별 single-flight와
route lifetime에 묶인 suppression 상태를 정의한다. Payload, reply completion과 별도 timer는
이 registry의 책임에 넣지 않는다.

`completion-terminal-v1.json`은 128-bit `OperationId`, 별도 `ReplyRouteId`, pending table
상한과 reply·timeout·cancellation·close 사이의 단일 terminal winner를 정의한다.

`payload-ownership-v1.json`은 binding에서 handler까지의 소유권 전이, copy·deserialize
상한과 terminal 경로의 release 횟수를 정의한다.

`codec-selection-v1.json`은 선언된 송신 타입과 wire content-type을 서로 다른 입력으로
사용하는 codec 선택, 등록 우선순위와 bounded send-type cache를 정의한다. Codec 등록
content-type은 startup에서 parameter가 없는 ASCII media type으로 정규화하며, wire는 이미
정규화된 값을 사용해야 한다.

`runtime-state-v1.json`은 public 7-state 값, readiness authority, work admission과
maintenance·discovery bounded context로 보내는 단방향 projection을 정의한다.

`spot-close-v1.json`은 Spot Close의 공개 결과를 정의한다. 없는 incarnation, 다른 generation,
Actor membership, Closing 확정 전 실패, `OnClosing` 실패 기록, 먼저 수락된 Join 뒤의 Close가
대상이다. Context Close는 manager Close와 같은 완료 결과를 반환한다.
네 언어의 unit test가 이 fixture를 읽고 scenario마다 실제 runtime 결과를 대조한다.

`actor-destroy-v1.json`은 #4397의 교차언어 Actor destroy 시험이 대조할 기대값 초안이다.
`given`은 전제 상태, `steps[].act`와 `steps[].expect`는 시험 동작과 기대 관찰이다.
`requiredOrder`의 각 쌍은 앞 사건이 뒤 사건보다 먼저 발생해야 한다는 뜻이다. 같은 단계에서
수집하는 독립 호출의 반환 순서는 자유다. `return`은 정상 반환, `pending`은 해당 관찰 지점에서
미완료, `observation`은 API 반환을 요구하지 않는 관찰이다. `error`는 `errorSource`에 적힌
원인으로 호출이 실패한 결과다.
`InvalidOperation`, `Unavailable`, `NotFound`는 공개 오류 종류다. `null`은 Find가
ref를 반환하지 않았음을 나타낸다. `testNames`는 각 언어에서 사용할 시험 이름이다.

서로 다른 언어로 실행하는 A와 B는 같은 Mesh와 Redis Location Store를 사용한다. A에서
Entry Spot Actor를 만들고 B에서 새 incarnation을 만들 때는 B만 배치 후보가 되도록 제어한다.
`authority`는 exact read 관찰에 필요한 필드만 적는다. `g`와 `gNext` 등은 실행 중 확보한
값에 대응하며 64비트 generation은 10진 문자열로 기록한다. `vReady`, `vClosing`, `vNewReady`는
Provider가 반환한 불투명한 StoreVersion이며 동일 여부만 비교한다. 같은 snapshot 이름이 다시
나오면 그 StoreVersion을 포함해 대조한다. `sameAs`는 `changes`에 적힌 필드만 바꿔 대조한다.
Provider metadata와 디코딩한 authority payload는 각자의 스키마로 읽는다. Command 27의
fence는 송신 직전에 읽은 authority와 대조한다. 전송 관측에서 같은 correlation의 reply는 0건이어야 한다.
`crossLanguageCells`는 `caller:owner` 칸마다 교차언어 stage가 실행할 상태를 정하는 한 곳이다.
`enabled`는 통과해야 하고, `expected-failure-before-4522`는 시나리오 대조가 실패해야 하며
(이유는 `crossLanguageExpectedFailureReason`) 통과하면 XPASS로 실패한다. 준비 실패와 파일·구조
오류는 상태와 관계없이 실패다. `ZLINK_CPP_CROSS_ACTOR_DESTROY_SCENARIO`로 scenario 하나만 고르면
XPASS 검사는 하지 않는다(전체 scenario가 통과해야 XPASS다). 칸을 더하거나 상태를 바꿀 때는
validator의 칸 집합도 함께 바꾼다.
[Authority record §3.4](../../doc/framework/common/spec/server/05-location-relocation/01-location-runtime.ko.md#34-여러-언어가-같은-redis-record를-읽고-쓰는-방법) ·
[service-wire schema](../protocol/service-wire-v1.schema.json)

| 시나리오 | 관측 방법 |
|---|---|
| a. 원격 destroy와 재생성 | A의 최종 owner Delete를 provider 제출 직전에 보류한다. B의 Destroy가 돌아온 뒤 실제 Redis exact read로 Closing을 확인하고 B의 Find와 GetOrCreate를 시작한다. GetOrCreate가 Closing을 읽은 사건과 호출의 미완료 상태를 확인하고 Delete를 재개한다. A의 삭제 commit과 B의 첫 factory 진입 순서를 기록한다. B의 Destroy는 Closing을 관찰하면 `true`로 돌아오므로, Delete를 재개하기 전에 그 결과를 받는다. |
| b. Owner 중복 destroy | A의 첫 destroy는 B의 command 27로 시작한다. 별도 ActorId에서 같은 Delete 보류를 만들고, A의 독립 호출이 이미 수락된 destroy에 합류해 보류 중에 `true`로 돌아오는지 확인한다. 그 뒤 Delete를 재개하고 cleanup·Closing 게시·Delete commit이 각각 한 번인지 확인한다. |
| c. 이전 ActorRef | a에서 확보한 이전 ref를 B와 A에 그대로 전달한다. A는 현재 owner가 B임을 확인하고 A → B route를 admit한 뒤 호출한다. 두 호출의 송신과 Store 쓰기 관측 범위를 각각 열고, B의 새 Actor가 공개 probe를 처리하는지 확인한다. |
| d. Owner lease가 만료된 Closing | 별도 ActorId에서 실제 Closing을 만든다. Delete를 보류한 채 초기 원격 호출이 `true`로 돌아오는지 확인한다. A만 비정상 종료하고 정확한 lease token이 Store 시각 기준으로 자연 만료되는지 확인한다. B의 Find 이후 GetOrCreate가 시작한 조건부 batch로 이전 authority, 해당 membership과 사용 중이던 Actor 수용 공간이 함께 해제되는지 provider commit에서 확인한다. 이 batch는 `releaseBatch.conditions`의 조건을 모두 달아야 하고, 그 밖의 조건은 `otherConditions`에 적힌 것만 허용한다. 조건은 아래 표의 내용까지 맞아야 한다. 다음 Reserve가 이미 시작됐어도 해당 commit으로 Missing 전이를 검증할 수 있다. |
| e. Closing CAS 전후의 Actor request | A에서 Closing CAS를 보류하고 같은 ActorId로 요청한다. Authority가 Ready인 동안 요청은 재시도 가능한 `Unavailable`로 끝난다. CAS를 실패시키면 destroy도 실패하고, 새 요청은 같은 generation에서 처리되며 authority는 Ready를 유지한다. 같은 ref의 다음 destroy는 Closing을 게시하고 돌아온다. 최종 Delete를 보류한 채 새 요청이 `NotFound`로 끝나는지 확인한다. |
| f. 원격 destroy 관찰자의 Closing 해제 | A의 최종 Delete를 보류한다. B의 destroy는 lease가 유효한 같은 generation의 Closing을 읽고 `true`로 돌아오며 해제는 commit되지 않는다. Lease가 끝나도 authority는 그대로인지 확인한 뒤 B가 destroy를 다시 부른다. 이 호출은 command 27을 더 보내지 않고 `true`를 반환하며, 끝나기 전에 release ended reservation을 시작한다. 해제 commit을 기다려 d와 같은 batch 조건으로 대조하고 exact read로 Missing을 확인한다. 해제의 시작은 재호출이 Closing을 읽은 다음 그 authority key에 내는 첫 Store 요청(다시 읽기 또는 삭제 batch)이며, B는 이를 `releaseStarted`로 남긴다. `requiredCallerOrder`는 B host가 사건을 남긴 순서로만 대조하고 시각은 쓰지 않는다. 이 호출의 반환과 해제 commit의 순서는 대조하지 않는다. |

Host는 해제 batch를 제출하기 직전에 읽은 record와 `releaseBatch.conditions`를 대조한다. 아는 key라도
조건의 종류나 값이 다르면 `otherConditions`에 남아 실패한다.

| 조건 | 맞아야 하는 내용 |
|---|---|
| `vClosing` | Authority key에 읽은 Closing의 StoreVersion을 요구하는 `Version` |
| `invalidLeaseForOriginalOwnerToken` | 원래 token의 lease가 유효하지 않고, 그 record가 없으면 `Missing`, 있으면 읽은 StoreVersion의 `Version` |
| `ownerDescriptorState` | 이전 owner의 descriptor가 없으면 `Missing`, 있으면 읽은 StoreVersion의 `Version` |
| `ownerCapacityRecord` | 이전 owner의 active Actor 수에 대한 변경이 음수 `Add` 하나이고 commit 결과에 그 key가 있음. [Location Store §4.1](../../doc/framework/common/spec/server/05-location-relocation/02-location-store-redis.ko.md#41-수용-공간-counter)에 따라 `Add`가 결과를 스스로 검사하므로 이 key에 거는 조건은 허용하지 않는다. |
| `missingIsolationMarker` | 격리 marker key의 `Missing` |

`admissionCheck`는 기존 보조 검사다. A의 Ready authority, 유효 lease와 선택 route를 유지하면서
B가 해당 owner lifecycle의 ADMIT를 처리하기 전에 destroy를 호출한다. B는 deadline과 admission
허용 전에 `Unavailable`로 끝나며 command 27의 transport 제출과 송신은 각각 0건이다.

보류 및 재개 순서는 Store와 API 사건으로 제어한다. Command 27 송신 건수는 송신 측에서
해당 command를 식별할 수 있는 trace 또는 수동 관측으로 확인한다. c와 `admissionCheck`는
대상 호출이 시작되기 전부터 송신 측에서 관측한다. a는 Closing 관찰을 전제로 하며, d와 f는
owner lease 종료를 해제 조건으로 확인한다. 자기 turn에서 시작한 destroy의 남은 단계가 그 turn 뒤에
진행되는 것과 합류한 호출의 실패 전달은 별도 owner 시험에서 대조할 항목이다.
[Actor model §6.8](../../doc/framework/common/spec/server/03-spot-actor/04-actor-model.ko.md#68-종료와-destroy)

### Actor destroy 언어 쌍

각 셀에서 B가 원격 caller이고 A가 최초 owner다. 각 언어가 command 27을 송신하고
처리하도록 모든 셀에서 a–f와 `admissionCheck`를 실행한다. c에서 이전 owner A의
원격 호출은 같은 셀에서 A → B로 진행한다. e의 Actor request는 각 셀의 owner A에서 실행한다.

| B → A | 시나리오 |
|---|---|
| C++ → .NET | a, b, c, d, e, f |
| .NET → Java | a, b, c, d, e, f |
| Java → Node | a, b, c, d, e, f |
| Node → C++ | a, b, c, d, e, f |

기존 runtime conformance 검증기는 등록된 fixture를 파일명으로 읽는다. 이 초안의 검증기 등록과
실제 교차언어 실행 결과는 시험 구현 시 추가한다.

`relocation-behavior-v1.json`은 Actor와 Spot relocation에서 application과 runtime port가
관찰하는 lifecycle, traffic identity, terminal settlement를 정의한다. `actorJoin`,
`actorHostHandoff`, `perActorUserSpot`, `spotWideUserSpot`, `instanceSpot` profile은 공통 사건을
공유하면서 callback과 ownership 경계가 다른 부분만 분리한다. Adapter는 runtime의 private
phase를 trace로 바꾸지 않고 Ready authority, lifecycle callback, handler 실행, source cleanup,
authority completion과 route convergence처럼 실제 관찰한 결과를 제출해야 한다.
같은 ObjectGeneration으로 relocation이 연속해서 일어날 때는 이전 relocation의 늦은
terminal이 successor relocation의 보관 payload를 전달하거나 정리하지 않는지도 확인한다.
이 경계는 relocation ID, binding generation과 Session identity가 모두 일치할 때만 열린다.
Actor Join의 public terminal은 `publicJoinCompleted`, Host relocation terminal은
`relocationTerminalDelivered`, Session route terminal은 `sessionRouteTerminalDelivered`로 서로
구분한다. Bound Session이 있는 profile만 optional route branch를 관찰하며, 이 branch가 없어도
successful relocation의 공통 필수 사건을 생략할 수 없다.

`route-mesh-placement-v1.json`은 한 host에 MeshNode 두 개를 두고 한쪽에만 object를 만들었을 때
RouteMesh status가 MeshNode마다 보고하는 active Actor·Spot 수, `IsAvailable`과 topology state를
정의한다. 개수는 status를 보고하는 MeshNode의 activation 기록에서 정하며 Location Store
projection에서 가져오지 않는다. Scenario는 첫 번째·두 번째 MeshNode의 User Spot, Actor, 두 limit의
소진과 startup 뒤 placement weight `0`을 다룬다.
Actor 생성, User Spot 생성과 Instance Spot cold activation은 진행 중인 동안 activation admission
하나를 차지하고, Actor Join과 Entry Spot은 차지하지 않는다. Relocation target의 Restore는 언어별
focused test가 확인한다. Host 전체 drain 잔여 개수는 이 fixture의 대상이 아니다. 계약은
[runtime monitoring §5](../../doc/framework/common/spec/server/06-observability/01-runtime-monitoring.ko.md)와
[MeshNode §5.1](../../doc/framework/common/spec/server/03-spot-actor/03-mesh-node.ko.md#51-weight와-capacity)가
소유한다.

`bound-session-relocation-v1.json`은 공통 relocation 동작 중 bound Session seal, 보관한 traffic,
Message Follow와 route convergence만 Actor capability로 projection한다. Wire command와 byte
encoding은 이 디렉터리가 아니라
`framework/runtime/wire/golden/session-relocation-barrier-v1.json`이 소유한다.

`relocation-conformance-adapters-v1.json`은 C++, .NET, Java, Kotlin, Node adapter inventory와
focused test evidence를 관리한다. `direct`는 해당 언어 test가 behavioral fixture를 읽고 실제
runtime observation을 대조할 때만 사용한다. 기존 test와 fixture 항목을 연결한 상태는
`mapped`로 기록한다. 동작 일부만 실제로 관찰하면 `partial`, 아직 검증 주체를 정하지 못했으면
`pending`, process 경계가 있어 focused test로 확인할 수 없으면 `e2eRequired`로 기록한다. Evidence의
test identifier는 source에 존재하는 exact literal이어야 하며, focused command도 해당 source나 test를
실제로 선택해야 한다. `direct` adapter는 fixture를 읽는 test source와 그 source 안의 fixture
reference도 별도로 제출해야 한다. Focused command에는 sample이나 E2E runner를 넣지 않는다.

`relocation-e2e-scenarios-v1.json`은 실제 Redis CAS, process 종료와 재시작, physical STREAM,
이전 node를 거치는 Message Follow와 route ACK 유실처럼 process 내부 deterministic test로
확인할 수 없는 항목을 분리한다. Focused conformance runner는 이 inventory의 구조만 검증하며
E2E를 실행하거나 통과한 것으로 처리하지 않는다. 실행 상태는 언어 하나의 통합 상태가 아니라
5개 언어와 각 scenario의 matrix cell마다 `notRun`, `pass`, `fail`, `deferred`로 기록한다.

검증 명령은 다음과 같다.

```bash
node framework/runtime/conformance/validate-runtime-conformance-fixtures.mjs
```

Relocation adapter inventory와 focused test는 repository root에서 다음과 같이 검증한다. 인자가
없으면 다섯 언어의 등록된 focused test를 순서대로 실행한다. 한 언어만 실행하려면 `--language`를,
현재 adapter 상태만 확인하려면 `--list`를 사용한다.

```bash
node scripts/run-framework-relocation-conformance.mjs --list
node scripts/run-framework-relocation-conformance.mjs
node scripts/run-framework-relocation-conformance.mjs --language node
node scripts/run-framework-relocation-conformance.mjs --require-complete
```

인자가 없는 실행과 `--language`는 `mapped` adapter의 기존 focused evidence도 실행할 수 있다. 이 성공은 현재
mapping의 test가 통과했다는 뜻이며 complete conformance를 뜻하지 않는다. 각 focused command는
10분 안에 끝나야 한다. 시간 초과가 발생하면 runner는 process group에 종료를 요청하고 짧은
유예 시간 뒤에도 남은 process tree를 강제 종료한다. `--require-complete`는 먼저 모든
언어가 fixture를 직접 소비하고 모든 profile, policy, failure와 idempotency group을 actual runtime
observation으로 검증하는지 확인한다. 하나라도 빠지면 test를 실행하지 않고 실패한다. 모두
`direct/covered`이면 5개 언어의 focused command를 순서대로 실제 실행한 뒤에만 성공한다. E2E
inventory는 이 조건과 별도로 유지한다.
