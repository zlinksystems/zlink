# 인증 입장 제한과 로그인 대기열

> 대상: STREAM session을 쓰는 서버 Framework와 Stream Connector
> 이슈: #4546
> 공통 fixture: `framework/runtime/conformance/login-admission-v1.json`(1단계), `login-admission-queue-v1.json`·`admission-queue-messages-v1.json`(2단계)

로그인이 한꺼번에 몰리면 인증 handler와 그 뒤의 DB 조회·Actor 생성이 같이 몰린다. 이 문서는 그 순간 폭주에서
인증 handler와 그 뒤의 자원을 지키는 입장 제한을 정한다. 1단계는 node별 동시 인증 한도이고, 2단계는 그 위에
전역 순번을 보여 주는 로그인 대기열이다. 두 단계 모두 기본값은 꺼져 있고 앱이 켠다.

## 1. 1단계: node별 동시 인증 한도

### 1.1 설정

| 설정 | 의미 | 기본값 |
|---|---|---|
| `AuthenticationPacketName` | 인증 request로 다룰 packet 이름 하나 | 없음(지정하지 않으면 이 절 전체를 적용하지 않는다) |
| `MaxConcurrentAuthentications` | 한 node가 동시에 처리하는 인증 request 수의 상한. 양의 정수 | node의 유효 CPU 코어 수 × 8 |
| `AuthenticationRetryDelay` | 거절한 request에 알려 줄 다시 시도까지의 시간(ms) | 500 |

설정은 STREAM session 등록 options에 둔다. 언어별 이름은 각 언어의 session 등록 options 관례를 따르며
언어별 exact interface 문서가 정한다. 0이나 음수 한도, 0 이하 지연은 시작할 때 설정 오류다. 한도와 지연은
`1..2147483647` 범위의 정수이며(지연 단위는 ms), 범위 밖도 시작할 때 설정 오류다. 유효 CPU 코어 수는 그 언어
runtime이 보고하는 사용 가능 processor 수(container CPU quota·affinity 반영)이고, 기본 한도 계산이 `2147483647`을
넘으면 `2147483647`을 쓴다. 한 node에 STREAM 등록이 여럿이어도 처리 중 인증 수와 한도는 node에 한 벌이다 —
등록마다 다른 `AuthenticationPacketName`·`MaxConcurrentAuthentications`·`AuthenticationRetryDelay`를 지정하면
시작할 때 설정 오류다.

### 1.2 판정

판정 대상은 `AuthenticationPacketName`과 이름이 같은 **Request** kind packet이다. Send, Response, 다른 이름의
packet은 이 한도와 무관하다.

1. Framework는 기존 수신 순서(ingress permit 확보 → packet 수신 → header 해석, [Application job queue §3](../01-execution/04-application-job-queue-and-backpressure.ko.md))를 그대로 지키고, header를 해석해 인증 request임을 안 직후 application job으로 게시하기 전에 node의 처리 중 인증 수와 한도를 비교한다.
2. 처리 중 수가 한도보다 작으면 수를 1 늘리고 request를 기존 경로로 넘긴다. 이후 permit·queue·handler 실행은
   [Application job queue와 backpressure](../01-execution/04-application-job-queue-and-backpressure.ko.md)를 그대로 따른다.
3. 처리 중 수가 한도와 같으면 handler를 실행하지 않고 그 request를 §1.3의 거절 결과로 바로 끝낸다. 거절한 request는
   이미 확보한 ingress permit을 한 번 반환하고 application job으로 게시하지 않으며, Actor 생성·조회와 Location Store
   읽기·쓰기를 일으키지 않는다.

처리 중 수는 수락한 인증 request가 다음 terminal 중 하나에 이를 때 한 번만 1 줄어든다.

| terminal | 뜻 |
|---|---|
| `replySuccess` | handler가 성공 reply를 냈다 |
| `replyFailure` | handler가 실패 reply를 냈다 |
| `handlerException` | handler가 예외로 끝났다 |
| `cancellation` | 서버 쪽에서 request 작업이 취소됐다(session 종료, runtime 취소) |
| `enqueueRejected` | application job queue가 수락을 거절했다 |
| `callbackWithoutReply` | handler가 reply 없이 끝났다 |
| `shutdown` | runtime 종료로 끝났다 |

반환은 그 request의 terminal을 판정하는 기존 request·callback 소유자 하나가 한다. `replySuccess`·`replyFailure`는
reply를 STREAM 송신에 제출해 수락된 시점이고, 그 뒤 callback이 더 실행되어도 인증 수에 넣지 않는다.
`callbackWithoutReply`는 reply 없이 callback이 끝난 시점이다. Client의 request timeout은 서버 handler의 종료가
아니므로 반환하지 않는다. 같은 request에 terminal 후보가 겹치면 먼저 확정된 하나만 반환한다. 별도 timer로
반환을 보정하지 않는다.

인증 handler 안에서 기다리는 Actor 생성·DB 조회 시간은 모두 처리 중에 포함된다. 처리 중 수와 한도는 node
메모리의 값 하나이며 Location Store에 쓰지 않는다. 새 Spot·전역 상태·토큰을 두지 않는다.

### 1.3 거절 결과

거절은 기존 Error packet으로 보낸다. Service wire는 바뀌지 않는다.

- Error body는 `{"code":"unavailable","message":"Authentication admission is full."}`이다
  ([Framework error model](../00-foundation/07-framework-error-model.ko.md)의 `Unavailable`).
- Error packet header의 metadata에 `$zlink.admission.retryAfterMs`를 넣는다. 값은 다시 시도할 때까지의 상대
  지연(ms)을 부호와 선행 0 없는 10진수 문자열로 쓴 것이며 `AuthenticationRetryDelay`와 같다. 범위는 0 이상
  2^31 − 1 이하다. 서버와 client의 시계가 어긋나도 재전송 시각이 몰리지 않도록 절대 시각을 쓰지 않는다.
- 이 metadata가 있는 `Unavailable`만 입장 거절이다. Handler가 실행되지 않았음을 Framework가 보장한다. 일반
  `Unavailable` 오류에는 이 metadata를 넣지 않는다. 이 제한된 예외는
  [Framework error model §7](../00-foundation/07-framework-error-model.ko.md#7-재시도-판단)이 정하며, 일반 오류의 retry hint 금지는 그대로다.

### 1.4 관측

Framework는 [runtime metrics §3](../06-observability/02-runtime-metrics.ko.md#3-host-core-hwm과-application-job-queue)의
`zlink.host.authentication_admission.in_flight`와 `zlink.host.authentication_admission.rejections`로 처리 중 인증 수와
거절 수를 남긴다. 처리 중 수는 admission이 가진 값을 관측하며 metric을 별도 권위 상태로 두지 않는다.

## 2. Connector의 입장 대기와 자동 재시도

Stream Connector의 동작은 [Stream Connector §5.8](../../stream-connector/32-stream-connector.ko.md#58-입장-대기와-자동-재시도)이
정한다. 앱은 재시도 루프를 만들지 않는다.

## 3. 2단계: 로그인 대기열

### 3.1 목적과 관계

2단계는 1단계 위에 얹는 선택 모듈이다. 1단계가 인증·DB를 보호하고, 2단계는 client에게 전역 순번과 예상 대기
시간을 보여 준다. 2단계를 켜도 1단계의 node별 한도와 판정은 그대로 남는다. 같은 처리 중 수를 두 곳에서 세지
않는다: 대기열은 순번과 입장 ticket만 소유하고, 인증 request의 수락·거절은 1단계 한 곳이 판정한다.

### 3.2 동작

1. 대기열은 mesh의 Instance Spot 하나가 소유한다. 순번은 그 Spot의 메모리에 있고 대기자마다 Location Store key를
   두지 않는다. Spot이 사라지면 대기 중인 client는 처음부터 다시 줄을 선다.
2. Client는 인증 전에 대기열 입장을 요청한다. 대기열 Spot은 순번을 정하고, 입장할 수 있을 때까지 순번과 예상
   대기 시간을 client에 push한다.
3. 입장할 차례가 되면 Spot은 만료 시각이 있는 서명된 입장 ticket을 준다. Client는 그 ticket을 인증 request에 담아
   보낸다.
4. 인증 handler가 실행되기 전에 Framework가 ticket의 서명과 만료를 검사한다. 맞지 않으면 handler를 실행하지
   않고 거절한다. 맞으면 1단계 판정으로 넘어간다.
5. Connector는 대기 상태·순번 이벤트와 ticket 재사용을 처리해 client 앱에는 callback만 알린다.

대기열이 쓰는 node의 처리 중 수는 ticket 발급 속도를 정하는 비구속 참고값이다. Ticket 발급은 node의 자리를
예약하지 않으며 인증 request의 수락 권위는 1단계에 남는다. Ticket을 가진 client가 1단계에서 거절되면 connector가
[§5.8](../../stream-connector/32-stream-connector.ko.md#58-입장-대기와-자동-재시도)대로 다시 보내고, ticket은 만료까지 유효하다.

### 3.3 정한 값

다음 값은 PM 판정(11-20)으로 정했다. 바꿀 때는 이 절과 공통 fixture를 함께 고친다.

| 항목 | 기본안 |
|---|---|
| ticket 서명 | HMAC-SHA256, 서버 설정의 비밀 키. ticket에 session RoutingId·만료 시각·대기열 epoch를 담는다 |
| ticket 전달 | 인증 request header metadata `$zlink.admission.ticket` |
| 순번 push | 대기열 Spot이 client session에 보내는 Send packet(이름 `$zlink.admission.position`), 값은 순번·예상 대기 ms |
| 입장 허가 속도 | 대기열이 1단계 한도에서 남은 자리만큼 ticket을 낸다. 남은 자리는 각 node가 대기열 Spot에 알리는 처리 중 수로 계산한다 |
| Connector callback | 대기 상태 변화(`OnAdmissionQueued`)와 순번 변화(`OnAdmissionPosition`) |
| ticket 만료 | 발급부터 30초. 대기열 epoch 수명보다 길지 않다 |

Ticket 검증과 비밀 키는 다음을 지킨다.

- 서버는 현재 키와 이전 키 하나로 ticket을 검증한다. 키를 바꾸는 동안 이전 키로 서명한 ticket을 가진 대기자는
  끊기지 않는다. 이전 키로는 서명하지 않는다.
- 서명 비교는 상수 시간으로 한다. 만료 시각이 지났거나 epoch가 현재 대기열과 다르면 서명을 맞게 검증했더라도 거절한다.
- 비밀 키는 설정 값으로만 받는다. Framework는 키를 log, metric, 오류 메시지, trace에 남기지 않는다.

### 3.4 Wire

대기열은 service wire를 바꾸지 않고 STREAM packet과 header metadata만 쓴다. 모든 JSON 정수는 JSON number이고
`ticket`은 RFC 4648 §5 base64url(padding 없음) 문자열이다.

| 방향 | Packet | 내용 |
|---|---|---|
| Server → client, 인증 Request의 Error | `unavailable` + header metadata `$zlink.admission.queueRequired` = `"1"` | 2단계가 켜져 있고 인증 request에 유효한 ticket이 없다. Handler를 실행하지 않고 1단계 처리 중 수에도 넣지 않는다 |
| Client → server | Request `$zlink.admission.enqueue`, payload `{}` | 대기열에 들어간다. Framework가 대기열 Instance Spot으로 보낸다 |
| Server → client, 위 Request의 Response | `{"position": n, "estimatedWaitMs": m}` 또는 `{"ticket": "...", "expiresInMs": t}` | 대기 순번과 예상 대기, 또는 바로 입장할 수 있으면 ticket |
| Server → client | Send `$zlink.admission.position`, `{"position": n, "estimatedWaitMs": m}` | 순번·예상 대기가 바뀔 때와 5초마다 보낸다(§3.5.4) |
| Server → client | Send `$zlink.admission.ticket`, `{"ticket": "...", "expiresInMs": t}` | 차례가 되었을 때 한 번 보낸다 |
| Client → server, 인증 Request | header metadata `$zlink.admission.ticket` = ticket 문자열 | 받은 ticket을 담아 인증 request를 다시 보낸다 |

서버는 위 표의 `$zlink.admission.position`·`$zlink.admission.ticket` Send를 신뢰 STREAM packet으로만 보내고 비신뢰(kind 6)로는
보내지 않는다. Connector는 비신뢰 packet을 이름으로 구분하지 않고 일반 비신뢰 push로 전달한다.

Ticket이 없거나, 서명이 맞지 않거나, 만료됐거나, epoch가 현재 대기열과 다르면 모두 첫 행과 같은 결과로 거절한다.
거절 사유를 client에 구분해 알리지 않는다. 대기열은 session이 끝나거나, 보낸 ticket이 쓰이지 않고 만료되면 그
대기자를 지운다.

Connector는 다음과 같이 처리한다.

- `$zlink.admission.queueRequired`가 있는 거절을 받으면 갖고 있던 ticket을 버리고 `$zlink.admission.enqueue`를 보낸다.
  대기열에 들어갈 때 `OnAdmissionQueued`를, 순번을 받을 때마다 `OnAdmissionPosition`을 부른다.
- Ticket을 받으면 원래 인증 request를 같은 packet 이름·payload·application metadata·correlation과
  `$zlink.admission.ticket`으로 다시 보낸다. 그 request가 1단계에서 거절되면 [Stream Connector §5.8](../../stream-connector/32-stream-connector.ko.md#58-입장-대기와-자동-재시도)대로
  기다렸다가 같은 ticket으로 다시 보낸다.
- 마감은 §5.8과 같다: 원래 request deadline과 `처음 거절을 받은 시각 + MaxAdmissionWait` 중 이른 쪽. 마감이 지나면
  `RequestTimeout`으로 끝내고 더 보내지 않는다.
- `$zlink.admission.queueRequired` 값이 `"1"`이 아니거나 Response payload가 위 형식이 아니면 `FrameDecodeFailed`로
  그 request만 끝내고 연결은 유지한다. 형식이 틀린 Send는 §3.5.5를 따른다.

### 3.5 대기열 세부 계약

다음은 PM 판정(11-25, #4546 2단계)으로 정했다. 바꿀 때는 이 절, [Stream Connector §5.8](../../stream-connector/32-stream-connector.ko.md#58-입장-대기와-자동-재시도)과
공통 fixture를 함께 고친다.

#### 3.5.0 2단계 설정

2단계 설정은 1단계와 같은 STREAM session 등록 options(§1.1)에 둔다. 언어별 이름은 언어별 exact interface 문서가 정한다.
한 node의 STREAM 등록마다 값이 다르면 시작할 때 설정 오류다.

| 설정 | 의미 | 기본값 |
|---|---|---|
| `AdmissionQueueEnabled` | 2단계(로그인 대기열)를 켠다. bool | `false` |
| `AdmissionQueueKey` | ticket 서명 현재 키(§3.5.2). 2단계를 켜면 필수 | 없음 |
| `AdmissionQueuePreviousKey` | ticket 검증 이전 키(§3.5.2). 선택 | 없음 |
| `AdmissionQueueMeshName` | 대기열 Spot을 둘 RouteMesh(§3.5.1). process에 MeshNode가 하나면 생략하고 그 mesh를 쓴다. 여럿이면 필수 | 없음 |
| `AdmissionGlobalLimit` | mesh 전체 동시 인증 상한(§3.5.3). `1..2147483647` 정수, 선택 | 없음(node별 예산만) |

`AdmissionQueueEnabled`가 `true`인데 `AuthenticationPacketName`이나 `AdmissionQueueKey`가 없거나, MeshNode가 없거나, MeshNode가 여럿인데
`AdmissionQueueMeshName`이 없으면(`Mesh selection is required`, Instance Spot 기본 mesh 판정과 같다), 2단계를 켠 STREAM 등록 이름이 UTF-8 1~255 byte가 아니면(ticket MAC의 `len(StreamName)`이 1 byte다) 시작할 때 설정 오류다. 모든 node에 같은 값을 둔다.
`false`이면 나머지 2단계 설정은 읽지 않는다.

#### 3.5.1 대기열 Spot과 epoch

- 대기열 Spot은 §3.5.0의 대기열 RouteMesh(MeshNode가 하나면 그 mesh, 여럿이면 `AdmissionQueueMeshName`)에 하나인 Instance Spot이고 Spot ID는 `$zlink.admission-queue/<RouteMeshName>`이다. Spot ID는 Location Store에서 mesh를 가리지 않는 전역 이름이므로 RouteMesh 이름을 넣어 같은 Store를 쓰는 RouteMesh끼리 겹치지 않게 한다(Spot ID 길이 상한 안에서).
  Framework가 첫 `$zlink.admission.enqueue`나 첫 node 보고(§3.5.3)를 `InstanceSpot(...)` intent로 보내 준비한다.
  배치는 기존 Instance Spot 배치 규칙을 따르며 별도 배치 권위를 두지 않는다.
- Epoch는 대기열 Spot incarnation이 초기화할 때 CSPRNG로 만드는 0이 아닌 64-bit 부호 없는 정수다. Incarnation이
  바뀌면(소멸 뒤 재준비, relocation 뒤 재초기화 포함) 새 epoch를 만들고 이전 대기자는 모두 사라진다.
- 각 node는 현재 epoch를 node 보고의 Response로 받는다. Node는 마지막으로 받은 epoch와 다른 epoch의 ticket을
  거절한다. 아직 보고 Response를 받지 못한 node는 모든 ticket을 거절한다(§3.4 첫 행 결과).

#### 3.5.2 Ticket 형식과 서명

- Ticket 바이트는 `version(1 byte, 0x01) || expiresAtUnixMs(8 byte big-endian) || epoch(8 byte big-endian) || mac(32 byte)`
  49 byte이고, wire에는 이것을 padding 없는 base64url로 보낸다(66자). 길이나 version이 다르면 서명을 검사하지 않고 거절한다.
- `mac = HMAC-SHA256(key, "zlink-admission-ticket-v1" || 0x00 || len(NodeRid)(1 byte) || NodeRid 바이트 || nodeLifecycleGeneration(8 byte big-endian) || len(StreamName)(1 byte) || StreamName UTF-8 || len(SessionRid)(1 byte) || SessionRid 바이트 || expiresAtUnixMs || epoch)`.
  SessionRid는 Core STREAM socket 안에서만 고유하므로(node·listener가 다르면 같은 값이 나올 수 있다) 연결 식별은
  (node RID, node lifecycle generation, STREAM 등록 이름, SessionRid)로 한다. 이 값들은 ticket에 넣지 않는다. 검증 node는
  인증 request를 받은 연결의 자기 값으로 다시 계산하므로, 다른 연결에서 받은 ticket은 서명이 맞지 않는다.
- 만료 시각은 UTC Unix 밀리초 wall clock이다. 발급 Spot은 `발급 시각 + 30초`로 정한다. 검증 node는
  `현재 wall clock ≤ expiresAtUnixMs + 2000ms`일 때만 받는다(2초는 node 간 시계 차 허용값). `expiresInMs`는
  `expiresAtUnixMs − 발급 시각`이다.
- 키는 설정 값 `AdmissionQueueKey`(현재 키, 필수)와 `AdmissionQueuePreviousKey`(선택)로 받는다. 값은 base64url
  문자열이고, 디코딩한 길이가 32~64 byte가 아니면 시작 오류다. 2단계를 켜고 현재 키가 없어도 시작 오류다. 검증은
  현재 키, 다음 이전 키 순으로 하고 어느 쪽이든 상수 시간 비교로 맞으면 서명 검사를 통과한다. 키 교체는 node마다
  설정을 바꾸고 다시 시작하는 방식이며, 모든 node가 새 현재 키로 서명하기 전까지 이전 키를 남겨 둔다.

#### 3.5.3 Node 보고와 ticket 발급

- 2단계가 켜진 node는 1초마다 대기열 Spot에 `NodeReport` Spot request를 보낸다. 내용은 node RID, 1단계 한도, 현재
  처리 중 수, 직전 보고 뒤 사용된 ticket의 연결 식별(STREAM 등록 이름과 SessionRid) 목록, 직전 보고 뒤 끝난 대기 session의 연결 식별 목록, 전역 상한이 있을 때 쥐고 있는 permit ID 목록과 끝난 요청의 연속 최대 순번(아래)이다.
  Spot은 그 Response로 현재 epoch를 돌려준다. 이 보고는 Framework 내부 Spot 메시지이고 client wire가 아니다.
- Spot은 3초 안에 받은 보고만 유효로 본다. 유효 보고가 없는 node의 session에는 ticket을 내지 않는다.
- 대기자는 연결 식별(node RID, node lifecycle generation, STREAM 등록 이름, SessionRid)로 기록하고, node 보고의 사용·종료
  목록도 같은 연결 식별을 쓴다. Ticket은 그 session의 node에서만 쓸 수 있으므로 발급
  예산도 node마다 센다: `예산(N) = max(0, 한도 − 처리 중 수 − 그 보고 뒤 N의 대기자에게 낸 ticket 수)`. Spot은 보고를
  받을 때와 대기자가 들어올 때 각 node의 예산만큼 그 node 대기자에게 enqueue 순서대로 ticket을 낸다. 그래서 순서는
  node 안에서 FIFO이고 mesh 전체로는 근사 FIFO다.
- 전역 상한(아래)이 있으면 발급 예산에도 넣는다: `예산(N) = min(node 예산(N), max(0, AdmissionGlobalLimit − 실행 중 permit 수 − 아직 쓰이지 않은 미만료 발급 ticket 수))`.
  그래서 permit이 빌 만큼만 ticket이 나간다. `AdmitPermit`이 `granted=false`를 받은 연결의 ticket은 그 자리에서 무효가 되고, Spot은 그
  대기자를 그 node FIFO의 맨 앞에 다시 둔다. 그 연결이 다시 enqueue하면 같은 ticket이 아니라 현재 순번을 받는다.
  Spot은 `AdmitPermit`을 받은 연결에 지금 유효한(발급됐고 만료·무효가 아닌) ticket이 있을 때만 `granted`를 검토하고, 없으면 `granted=false`다.
  그래서 무효화 뒤 새 ticket이 나가기 전에 옛 ticket으로 다시 온 인증은 거절되고, 새 ticket이 나간 뒤에는 같은 연결·같은 epoch이므로
  ticket 바이트와 상관없이 같게 다룬다.
- **전역 상한.** 설정 값 `AdmissionGlobalLimit`(양의 정수, 선택)이 있으면 mesh 전체의 동시 인증 실행 수를 이 값으로 막는다.
  Ticket은 입장 자격일 뿐이고, 실행 permit은 대기열 Spot이 따로 준다.
  - Node는 유효한 ticket을 가진 인증을 handler에 넣기 전에 대기열 Spot에 `AdmitPermit` Spot request를 한 번 보낸다. 내용은 node
    RID, node owner lease(`ownerId`, `leaseGeneration`), SessionRid, ticket의 epoch와 `requestSeq`다. `requestSeq`는 node incarnation 안에서
    단조 증가하는 요청 순번이고 Spot은 permit에 그 순번을 기록한다. Spot은 `실행 중 permit 수 < AdmissionGlobalLimit`
    이고 epoch가 현재 값이면 `granted`=true와 permit ID(0이 아닌 64-bit)를 Response로 주고, 아니면 `granted`=false Response를 준다(§3.5.8).
    Node는 거절을 받으면 client에 §3.4 첫 행과 같은 `unavailable`+queueRequired를 보내고, 그 연결은 §3.5.5대로 다시 대기한다.
  - Node는 handler가 끝나면(성공·실패·취소 모두) `ReleasePermit` Spot send로 permit을 반납한다. Spot은 같은 permit의 반납을
    멱등으로 처리한다.
  - Spot은 permit마다 node owner lease를 기록한다. 다음 두 경우에만 permit을 쥔 owner들의 lease를 Location Store에서 확인해,
    끝난 lease의 permit을 모두 회수한다: `AdmitPermit`이 상한에 닿았을 때, 그리고 node `report`를 처리하며 발급 예산을 셀 때
    전역 상한 때문에 ticket을 내지 못한 대기자가 있을 때(permit을 쥔 node가 반납 없이 사라져 `AdmitPermit`이 다시 오지 않는
    경우에도 회수되게 한다). 그 밖에는 Store를 읽지 않는다. Node 보고(§3.5.3)는
    쥐고 있는 permit ID 목록과 '이 순번 이하의 `AdmitPermit`은 모두 끝났다(응답을 받았거나 기본 timeout으로 포기했다)'인 연속 최대
    `requestSeq`를 보낸다. Spot은 `requestSeq`가 그 값 이하인데 목록에 없는 permit만 회수한다. 그래서 응답이 사라진 permit은 그
    요청의 timeout 뒤 회수되고, 응답 순서가 뒤바뀌어도 아직 끝나지 않은 요청의 permit은 회수되지 않는다.
  - `AdmitPermit`은 Framework Spot request의 기본 timeout으로 기다린다(새 설정·timer 없음). 실패하거나 그 안에 응답이 없으면 handler를 실행하지 않고 `unavailable`로 끝낸다.
    전역 상한이 있으면 Spot이 없을 때 넘겨 들여보내지 않는다.
  - Ticket 재사용, 사용 보고 지연, 보고 만료와 epoch 전환은 permit 수에 영향을 주지 않는다. 비용은 2단계와 전역 상한을 켰을 때
    인증마다 Spot 왕복 1회와 반납 send 1회다.
  - 모든 node에 같은 값을 설정한다. Spot은 자기 incarnation이 도는 node의 설정 값을 쓴다. 새 incarnation은 permit 수 0에서
    시작하지만, 이전 incarnation의 permit을 쥔 node는 새 epoch를 받은 보고 Response 뒤 그 permit을 반납한 것으로 보고 새로 셀
    permit에 포함하지 않으므로, incarnation 전환 직후에는 상한을 잠시 넘을 수 있다. 그 폭은 전환 시점에 실행 중이었거나 응답이 오가던 permit 수 이하다(이전 incarnation의 grant가 전환 뒤 늦게 도착한 경우 포함). Owner lease가 끝나 permit을 회수당한 node에서 아직 끝나지 않은 handler도
    같은 종류의 일시적 초과로 본다.
- 예상 대기 `estimatedWaitMs`는 `ceil(position × 1000 / r)`이고, r은 최근 30초 동안 낸 ticket 수 ÷ 30(초당)이다.
  r이 0이면 `position × 1000`이다. 결과는 2^31 − 1에서 자른다. `position`은 mesh 전체 FIFO에서 그 대기자 앞에 있는 **ticket을 받지 않은** 대기자 수 + 1이다(ticket을 받은 대기자는 더 기다리지 않으므로 세지 않는다). `estimatedWaitMs`도 이 `position`으로 계산한다.
- 같은 SessionRid의 `$zlink.admission.enqueue`는 멱등이다. 이미 대기 중이면 현재 순번을, ticket을 받고 아직 쓰지
  않았고 만료되지 않았으면 같은 ticket을 Response로 준다. 새 대기자를 만들지 않는다.
- 대기자를 지우는 경우는 세 가지다: 보고에 사용된 ticket으로 올라온 경우, 보고에 끝난 session으로 올라온 경우,
  낸 ticket이 쓰이지 않고 만료된 경우. Ticket은 같은 session에서 만료까지 여러 번 쓸 수 있고(1단계 거절 뒤 재전송),
  인증 handler가 그 ticket으로 한 번 실행되면 node가 사용된 것으로 보고한다.

#### 3.5.4 순번 push와 재등록

- Spot은 순번이나 예상 대기가 바뀔 때, 그리고 바뀌지 않아도 5초마다 대기자에게 `$zlink.admission.position`을 보낸다.
  같은 값이 반복될 수 있다.
- Connector는 대기열에 들어간 뒤 15초 동안 position·ticket Send를 하나도 받지 못하면 `$zlink.admission.enqueue`를 다시
  보낸다. 대기열 Spot이 그대로면 멱등 처리로 현재 순번을 받고, 새 incarnation이면 맨 뒤로 다시 들어간다.
  재등록은 `OnAdmissionQueued`를 다시 부르지 않는다.

#### 3.5.5 한 연결의 동시 인증 request

- Ticket과 대기 상태는 session(연결) 단위다. 한 연결에서 queueRequired로 거절된 인증 request가 여럿이면 connector는
  enqueue를 한 번만 보내고, 받은 ticket으로 대기 중인 request를 모두 다시 보낸다. 그래서 position·ticket Send는
  operation 식별자 없이 연결 단위로 처리한다.
- Ticket Send가 enqueue Response보다 먼저 와도 받는다. Ticket을 받은 뒤 오는 순번(Response나 Send)은 무시하고
  `OnAdmissionPosition`도 부르지 않는다. 대기 중인 request가 없을 때 온 position·ticket Send는 버린다.
- 대기 중인 request가 있을 때 온 position·ticket Send의 payload가 §3.4 형식이 아니면, Send에는 operation 식별자가 없어
  특정 request에 귀속할 수 없으므로 그 연결에서 대기 중인 인증 request를 모두 `FrameDecodeFailed`로 끝내고 연결을 닫는다.

#### 3.5.6 예약 이름과 metadata 충돌

- `$zlink.` packet 이름과 metadata key는 Framework만 쓴다(Stream Connector §4.6). Connector는 `$zlink.admission.position`·
  `$zlink.admission.ticket` Send를 앱 message callback보다 먼저 소비하고 앱에 넘기지 않는다.
- `$zlink.admission.retryAfterMs`와 `$zlink.admission.queueRequired`가 한 Error에 함께 있으면 `FrameDecodeFailed`로
  그 request만 끝낸다. `unavailable`이 아닌 code의 Error에 붙은 admission metadata는 무시하고, 그 code의 원래
  결과로 끝낸다.

#### 3.5.7 Connector callback 순서

- queueRequired 거절은 `OnAdmissionWaiting`을 부르지 않는다. 그 연결이 대기 상태에 들어갈 때(enqueue를 보낼 때)
  `OnAdmissionQueued`를 한 번 부른다. 바로 ticket을 받는 경우에도 부른다.
- 순번을 받을 때마다(Response의 순번과 각 position Send) `OnAdmissionPosition(position, estimatedWaitMs)`을 부른다.
- Ticket으로 다시 보낸 request가 1단계에서 거절되면 Stream Connector §5.8대로 `OnAdmissionWaiting`을 부른다. 대기
  상태가 끝났다는 별도 callback은 없다. 각 request의 완료가 끝을 알린다.
- 한 연결의 순서는 `OnAdmissionQueued` → `OnAdmissionPosition`* → (`OnAdmissionWaiting`*) → request 완료다.
  정확한 signature는 언어별 exact interface가 구현 PR과 함께 정한다.

#### 3.5.8 대기열 Spot 등록과 node 간 메시지

- 대기열 Spot의 Spot type은 Framework Instance Spot type `$zlink.AdmissionQueue`다. 2단계를 켠 node 중 대기열 RouteMesh(§3.5.0)의
  Object role이 Server인 node만 이 type을 등록한다(배치 후보). Object Client node는 등록하지 않고 메시지만 보낸다(기존 Instance Spot
  intent). 그 mesh에 Location Store가 없거나 Object role이 `None`이면 시작할 때 설정 오류다. 실행 중 그 mesh에 Server node가 없으면
  `enqueue`·`report`가 실패하고 node는 §3.5.1대로 ticket을 모두 거절한다.
- 대기열 Spot과 node 사이 메시지는 아래 네 가지이며 기존 typed JSON 규칙([Message model §5](../00-foundation/05-message-model.ko.md))을
  따른다. 필드 이름은 camelCase, `dec`는 부호 없는 64-bit 정수(0..2^64−1)의 10진 문자열(부호·선행 0 없음), `b64`는 padding 없는 base64url이다. 모든 필드는 필수이고
  `?`가 붙은 것만 선택이다. 알 수 없는 필드는 무시하고, 빠진 필수 필드나 형식 오류는 protocol error다.
- 대기자에게 가는 순번·ticket은 새 전달 경로를 두지 않는다. Spot은 그 node의 다음 `report` Response에 `deliveries`로 싣고, node가
  자기 연결로 §3.4의 `$zlink.admission.position`·`$zlink.admission.ticket` Send를 보낸다. `enqueue` Response의 `delivery`도 같다.

공통 형식

| 이름 | 필드 |
|---|---|
| `Connection` | `nodeRid` b64 · `nodeLifecycleGeneration` dec · `streamName` string · `sessionRid` b64 |
| `Delivery` | `streamName` string · `sessionRid` b64 · `kind` `"position"`\|`"ticket"` · `position?` int32(1부터) · `estimatedWaitMs?` int32 · `ticket?` b64(66자) · `expiresInMs?` int32. `kind`가 `position`이면 `position`·`estimatedWaitMs`, `ticket`이면 `ticket`·`expiresInMs`가 필수다 |

응답은 요청과 같은 application payload envelope로 가며 packet name은 요청 이름 뒤에 `.reply`를 붙인다
(`$zlink.admission-queue.enqueue.reply`·`.report.reply`·`.admit-permit.reply`). `release-permit`은 send라 응답이 없다.

| 메시지 | 종류 | 요청 | 응답 |
|---|---|---|---|
| `$zlink.admission-queue.enqueue` | request | `connection` Connection | `epoch` dec · `delivery` Delivery |
| `$zlink.admission-queue.report` | request(1초마다, §3.5.3) | `nodeRid` b64 · `nodeLifecycleGeneration` dec · `limit` int32 · `inFlight` int32 · `usedTickets` [{`streamName`, `sessionRid`}] · `endedSessions` [{`streamName`, `sessionRid`}] · `heldPermits` [dec] · `resolvedRequestSeq` dec(전역 상한이 없으면 `"0"`) | `epoch` dec · `deliveries` [Delivery](이 node 대기자 중 순번·예상 대기가 바뀐 것, 5초가 지난 것, 새 ticket) |
| `$zlink.admission-queue.admit-permit` | request(§3.5.3 전역 상한) | `nodeRid` b64 · `nodeLifecycleGeneration` dec · `ownerId` string · `leaseGeneration` dec · `streamName` string · `sessionRid` b64 · `epoch` dec · `requestSeq` dec | `granted` bool · `permitId?` dec(`granted`면 필수, 0이 아님). 거절도 Response(`granted`=false)이고, node는 그때 client에 §3.4 첫 행(`unavailable` + queueRequired)을 보낸다 |
| `$zlink.admission-queue.release-permit` | send | `nodeRid` b64 · `nodeLifecycleGeneration` dec · `permitId` dec | — |

## 4. 시험

- 공통 fixture `login-admission-v1.json`의 서버 시나리오 12개와 connector 시나리오 11개를 네 언어가 실행한다.
- 2단계 공통 fixture 두 개를 네 언어가 실행한다. `login-admission-queue-v1.json`: ticket 벡터 12개(§3.5.2), 대기열
  Spot 시나리오 22개, node 시나리오 10개, startup 시나리오 7개(§3.5.0), connector 시나리오 11개.
  `admission-queue-messages-v1.json`: node 간 메시지 유효 8개와 무효 9개(§3.5.8). 각 언어 시험은 항목 수를 정확히
  확인한다.
- 네 언어 서버 × 네 언어 connector 교차언어 contract test: 한도 초과 시 handler 미실행, 거절 결과의 code와
  `$zlink.admission.retryAfterMs`, connector 자동 재시도 뒤 성공, 거절된 request의 Actor·Location Store·permit 미사용.
- Fixture validator 통과는 runtime 통과가 아니다. 각 언어 runtime 시험은 fixture에 없는 다음도 확인한다: 거절된
  request의 Actor 조회·Location Store 읽기 부재, Response kind 제외, 0·음수 설정의 시작 오류, 대기 중 연결 끊김과
  caller 취소, `retryAfterMs` 경계값(0, 선행 0, 부호, 2^31 − 1, 그보다 큰 값).
