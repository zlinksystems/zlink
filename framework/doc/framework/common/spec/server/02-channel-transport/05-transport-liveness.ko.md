---
title: "Transport 연결 상태 확인"
---

# Transport 연결 상태 확인

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 04. Network listener identity](04-network-listener-identity.ko.md) · [다음: 06. Service wire protocol](06-wire-protocol.ko.md)

> 이 문서는 Framework가 remote service connection의 사용 가능 여부를 계속 확인하고, 연결이
> 끊기면 다시 연결하는 방법을 정의한다. Application에서 보이는 계약과, 모든 언어 runtime이
> 따라야 하는 판정 구조를 함께 담는다. Liveness 판정을 넘어서는 주제 — runtime 시작
> 순서·상태 값 공개, 상태 구독자 backpressure, 계측 비용 — 는 이 문서가 다루지 않으며
> [49. Liveness와 상태 공개](05-transport-liveness.ko.md)에 남아 있다.

## 1. Application에서 보이는 결과

Framework가 remote service connection을 사용할 수 있는지 계속 확인하는 동작을 service
liveness 확인이라고 한다.

여러 runtime node가 message를 주고받는 연결 그룹을
[RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)라고 한다. 같은 Channel을 식별하는 등록
이름은 [ChannelName](../00-foundation/02-glossary.ko.md#channelname)이다. Client가 같은 ChannelName의
Server 중 하나를 선택하는 연결은
[ClientServer Channel](../00-foundation/02-glossary.ko.md#clientserver-channel)이다. 별도 PUB/SUB
socket으로 event를 전달하는 기능은
[Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout)이다.

Framework는 세 연결 방식에 같은 시간 기준을 적용한다. 그러나 연결 상태를 확인하는 방법은 다르다.

RouteMesh에서 양쪽 MeshNode가 모두 Object Client이고 어느 쪽에도 RouteMesh Channel Server
membership이 없으면 peer connection을 사용하지 않는다([Channel topology §13](01-channel-topology.ko.md#13-검증-요구)의
판정). Automatic discovery는 descriptor를 확인해 connection intent를 만들지 않는다. Manual
connection은 handshake에서 같은 조건을 확인한 뒤 ready 전에 닫는다.
Connection이 없으므로 이 pair에는 liveness probe와 deadline을 적용하지 않는다.

| 연결 방식 | Framework가 연결 상태를 확인하는 방법 |
|---|---|
| RouteMesh | 상대에게 확인 요청을 보내고 같은 ID가 든 응답을 기다린다. |
| ClientServer | 확인 message를 보내지 않는다. Core가 알리는 연결 끊김과 TCP keepalive를 쓴다([§3.1](#31-clientserver는-core의-연결-관리를-쓴다)). |
| Classic fanout | Publisher가 단방향 확인 record를 보내고 subscriber가 마지막 수신 시각을 확인한다. |

연결 상태 확인용 command, raw transport monitor와 timer는 application public API가
아니며, Application message handler도 이 신호를 받지 않는다.

Store에 기록한 owner 사용 기한, request·reply와 push를 같은 연결에서 교환하는
[STREAM session](../00-foundation/02-glossary.ko.md#stream-session)의 heartbeat, request timeout은
각각 목적이 다르다. Framework는 어느 하나를 다른 하나의 대체 신호로 사용하지 않는다.
Runtime resource를 정리하는 [Shutdown](../00-foundation/02-glossary.ko.md#shutdown)도 service
liveness 실패와 별개의 operation이다.

## 2. 고정된 시간과 public API 경계

Framework는 마지막 정상 확인 뒤 connection을 유지할 수 있는 시간을 계산한다. Operation을
끝내야 하는 마지막 시각을 [deadline](../00-foundation/02-glossary.ko.md#deadline)이라고 한다.

| 설정 | 고정값 | 적용 범위 |
|---|---:|---|
| 연결 확인 주기 | 5초 | Framework service runtime의 모든 RouteMesh와 Classic fanout connection. ClientServer는 TCP keepalive가 같은 주기로 확인한다 |
| Peer deadline | 15초 | Connection 하나가 정상 확인 없이 유지될 수 있는 시간 |

- **Mesh peer liveness 판단은 runtime 전체에서 하나의 구조가 소유한다.** 이 판단을
  subsystem마다 나누고 서로 다른 주기를 사용하면, 같은 peer를 한 subsystem에서는 available로,
  다른 subsystem에서는 unavailable로 판단하는 구간이 생긴다.
- **Framework builder는 이 두 값을 공개하지 않으며, channel·handler·peer마다 다른 값을
  지정할 수도 없다.** 값을 조정 가능하게 만드는 것 자체가 세 연결 방식이 같은 기준을
  사용한다는 계약을 어긴다.
- **Connection의 생존 증거와 단절 판정 범위는 [§3](#3-routemesh와-clientserver)이 정한다.**
- **경과 시간·deadline·retention은 언어 runtime의 monotonic clock 하나로 측정한다.** Wall
  clock은 timestamp 표기에만 사용한다. 연결 확인 주기, peer deadline, operation deadline, terminal
  record retention, readiness 대기 상한처럼 "얼마나 지났는가"를 묻는 모든 판정이 대상이다. 호스트
  wall clock의 조정·점프는 이 판정을 바꾸지 않는다. 내부 확인 조건: runtime 코드에서 wall clock
  값의 차로 경과 시간을 계산하는 곳이 없다(정적 검사).

각 언어의 service runtime은 binding의 public raw socket API와 Framework service
protocol만 사용한다. Private binding member, native symbol 직접 호출과 언어별 숨은
application option을 사용하지 않는다.

## 3. RouteMesh와 ClientServer

Transport 연결, service handshake와 identity 확인을 모두 통과하여 message target으로
사용할 수 있는 상태를 [ready](../00-foundation/02-glossary.ko.md#ready)라고 한다. Service ready의
정의와 그 관찰 항목(§10)은 이 문서가 소유하며, topology·ClientServer·wire·MeshNode 문서는 ready를
정의하지 않고 이 정의를 참조한다. RouteMesh는 ready가 된 시점부터 15초 deadline을
적용한다. ClientServer의 연결 관리와 끊김은 [§3.1](#31-clientserver는-core의-연결-관리를-쓴다)이, ready의 조건은
[§5](#5-ready와-장애-판정)가 정하며, 이 절의 나머지는 RouteMesh에 적용한다.

Manual RouteMesh에서 양쪽 모두 Object Client이고 RouteMesh Channel Server membership도
없는 pair는 handshake admission에서 `NotRequired` terminal로 끝낸다. 이는 liveness
failure나 reconnect 대기 상태가 아니다. Framework는 같은 endpoint와 configuration
generation에서 connect를 반복하지 않는다. Endpoint, expected RID 또는 configuration
generation이 바뀌면 새 intent로 다시 확인할 수 있다. Public monitoring에는 이 peer를
`not_required`로 표시한다. 연결이 필요한데 ready connection이 없는 `not_connected`와
구분하며, `not_required`는 probe·deadline과 liveness·health failure 집계에서 제외한다.

Framework는 admitted된 양쪽 peer에서 application message가 없어도 5초마다 다음 순서로 연결을 확인한다.
연결을 시작한 쪽과 관계없이 각 peer는 admission 직후 상대에게 probe를 보내고 받은 probe에 ACK를 반환한다.

RouteMesh는 ROUTER-ROUTER Application·[Completion connection](../00-foundation/02-glossary.ko.md#completion-connection)을 사용한다.
Liveness probe와 ACK는 application record이며 별도 completion control로 바꾸지 않는다.

1. 아직 응답받지 못한 ID가 없으면 connection 안에서 0이 아닌 새 ID를 만든다.
2. 해당 ID를 `livenessProbe`에 넣어 보낸다.
3. 응답을 기다리는 동안 다음 주기가 오면 새 ID를 만들지 않고 같은 ID를 다시 보낸다.
4. Peer는 받은 ID를 `livenessAck`에 그대로 넣어 반환한다. Peer가 Location Store를 사용하면 ACK에 자기가 Store에서 직접 받은 응답
   가운데 가장 큰 Store 시각과 그 Store ID를 함께 넣는다. 받은 응답이 없으면 두 값을 모두 비운다.
5. 현재 connection이 기다리는 ID와 같은 첫 ACK가 그 ID를 제거한다.

이 절에서 현재 admitted connection은 Core의 현재 선택 route에 admission된
Application·Completion pair를 뜻한다.
Probe 대기 ID와 peer deadline은 이 단위마다 하나씩 유지하며, 아직 응답받지 못한 ID는 최대 하나다.
Probe는 application traffic이 있어도 5초마다 그대로 보낸다.

**Process가 멈췄다 깨어난 host는 대기 ID를 새 ID로 바꾼다.** [Location runtime §5.1](../05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)의 규칙 4가 확인을 요구하면, 기다리던
ID가 있어도 버리고 새 ID의 probe를 바로 보낸다. 멈추기 전에 보낸 probe의 ACK는 깨어난 뒤의 상태를 알려 주지 않기 때문이다. 다음
주기의 probe는 이 새 ID로 이어 간다.

**ACK의 Store 시각은 연결 판정에 쓰지 않는다.** 기다리지 않는 ID의 ACK에 실린 값도 Location runtime에 넘기며, 그 값의 쓰임은
Location runtime §5.1이 정한다. Store 시각을 넣기 위해 Store를 새로 읽지 않는다.

**현재 admitted connection에서 record를 받을 때마다 deadline을 다시 15초로 설정한다.** Record는
probe·ACK, request·reply·error reply와 일반 application message를 모두 포함하고,
pair의 어느 lane에서 받은 record든 해당한다. Framework가 실제로 receive한 시점에 갱신하며,
읽지 않은 record는 갱신하지 않는다.

<a id="receive-wait-deadline"></a>
**이 host가 permit을 얻지 못해 읽지 않는 동안에는 deadline이 멈춘다.** [Job memory나 합한 수가 상한](../01-execution/04-application-job-queue-and-backpressure.ko.md#job-memory)에
닿으면 host가 스스로 읽기를 멈추고, probe와 ACK도 같은 connection에 쌓인다. 그 침묵은 상대의 상태를 말해 주지 않는다.

- 멈추는 것은 대상마다 따로다. RouteMesh는 그 pair의 Application lane을 읽지 못할 때, Classic fanout은 그 publisher의 SUB socket을
  읽지 못할 때만 멈춘다. Completion lane은 permit 없이 늘 읽으므로 멈춤을 정하지 않는다. Permit을 바로 얻었으면 멈춘 적이 없다.
- 멈추려는 때 deadline이 이미 지났으면 멈추지 않고 만료로 처리한다.
- 멈춤은 다시 읽게 된 뒤 **그 대상을 처음 읽는 차례**에 끝난다. RouteMesh는 그 pair의 Application lane, fanout은 그 publisher의
  SUB socket이다. 다른 대상을 읽었거나 수신 회전의 한도에 닿은 것은 그 대상의 차례가 아니다. 그 차례에 record를 받으면 deadline을
  15초로 다시 설정하고, 비어 있으면 남아 있던 시간을 이어서 잰다. 멈춤을 되풀이해도 시간이 새로 늘지 않으므로 응답 없는 상대는 결국
  닫힌다.
- 멈춘 동안 Completion lane에서 record를 받으면 남은 시간을 15초로 되돌린다. 멈춤은 끝나지 않으며, 그 15초는 멈춤이 끝난 뒤부터 잰다.
- 멈춘 동안에도 자기 probe는 5초마다 보낸다. 상대의 deadline은 상대가 자기 수신에 같은 규칙을 적용해 잰다.
- Disconnect event와 선택 route의 변화는 멈춘 동안에도 바로 처리한다.

이 문서에서 RouteMesh peer와 Classic fanout publisher의 수신 deadline 15초는 모두 이 규칙으로 잰다. Core의 TCP 값([§3.1](#31-clientserver는-core의-연결-관리를-쓴다))에는
적용하지 않는다.


| 받은 입력 | 현재 connection에 미치는 영향 |
|---|---|
| 기다리는 ID와 같은 첫 ACK | 해당 ID를 제거하고 deadline을 다시 15초로 설정한다. |
| 같은 ACK의 중복 수신, 이전 probe ID의 ACK | 대기 ID를 바꾸지 않고 deadline을 다시 15초로 설정한다. |
| 다른 admitted pair 또는 이전 connection lifetime의 record | 현재 connection의 증거로 사용하지 않는다. |
| Request·reply·error reply·일반 application message | deadline을 다시 15초로 설정한다. |

현재 admitted connection에서 15초 동안 아무 record도 받지 못하면 해당 connection을 not-ready로
바꾸고 닫는다. 판정 범위는 다음과 같다.

- 한쪽 방향이 끊겨 그 방향의 수신 쪽이 같은 admitted connection의 다른 경로로도 record를 받지
  못하면, 마지막 실제 수신부터 15초 뒤 그 connection을 닫는다. 상대는 Core가 transport 종료를
  실제로 관찰한 뒤 기존 disconnect 처리에 따라 상태를 바꾸며, 이 관찰이 같은 15초 안에 끝난다고
  보장하지 않는다.
- RouteMesh에서는 pair의 어느 lane에서든 record를 받으면 deadline이 갱신되므로, 다른 lane으로
  수신이 이어지는 동안 physical lane 하나의 silent 단절을 15초 안에 감지한다고 보장하지 않는다.
  Core가 lane disconnect를 감지하면 [ZMP §4.1](../../../../../../../core/doc/spec/core/protocol/01-zmp.ko.md#41-request-reply-lane)의 pair 종료 규칙을 따른다.

Probe와 ACK는 Framework가 연결 상태만 확인하는 내부 신호다. 업무 payload나 metadata를
포함하지 않는다. Application queue에 넣거나 handler를 실행하지 않는다.

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B (peer)

    Note over A,B: 5초마다, 대기 중인 ID가 없을 때만 새 ID 생성
    A->>B: livenessProbe(id)
    alt 15초 안에 B에게서 record 수신(ACK·reply·message)
        B-->>A: livenessAck(id) 또는 다른 record
        A->>A: [local] deadline을 15초로 재설정
    else 15초 동안 B에게서 받은 record 없음
        A->>A: [local] not-ready로 전환, connection 닫기
    end
```

### 3.1 ClientServer는 Core의 연결 관리를 쓴다

ClientServer client는 채널마다 `DEALER` 하나로 여러 Server에 연결하며 특정 Server를 지정해 message를 보내지 않는다.
그래서 Server마다 확인 message를 주고받지 않고, **연결을 맺고 끊고 다시 잇는 일을 모두 Core에 맡긴다.**

| 일어난 일 | 알게 되는 방법 | 결과 |
|---|---|---|
| Server process 종료, 연결 reset | Core가 즉시 끊김을 안다. | 선택 후보에서 빠지고, 그 연결의 대기 request만 `Unavailable`로 끝난다. Core가 다시 연결한다. |
| 전원 차단이나 망 단절처럼 끊김이 전달되지 않음 | TCP keepalive와 TCP 재전송 상한 | 15초 안팎에 운영체제가 연결을 끊고, 그 뒤는 위와 같다. |
| Server가 수신을 멈췄거나 큐가 참 | Core의 receive-flow 상태와 HWM | 연결은 유지하고 여유 있는 다른 Server가 받는다. 표 아래의 예외가 있다. |
| Process는 멈췄지만 운영체제는 응답함 | 따로 확인하지 않는다. 표 아래의 예외가 있다. | 이미 간 request는 자기 timeout으로 끝난다. 큐가 차면 Core가 건너뛴다. Automatic discovery에서는 owner lease가 만료되어 descriptor가 사라졌을 때 연결을 끊을지는 [ClientServer channel §7](03-client-server-channel.ko.md#descriptor-removed)이 정한다. |

**상대가 살아 있어도 읽지 않으면 Linux는 끊을 수 있다.** 보낸 것을 상대가 15초 동안 받지 못하면, Linux는 상대의 운영체제가 응답하고
있어도 연결을 끊는다. Process가 멈췄거나, 읽지 않거나, 아주 느리게 읽을 때 그렇다. Windows는 이때 끊지 않는다. Client와 Server 어느 쪽이
읽지 않아도 같으며, 끊긴 뒤는 표의 첫 행과 같다. 먼저 끊기지 않은 연결에 기다리는 reply가
남아 있으면 두 운영체제에서 모두 [60초 규칙](03-client-server-channel.ko.md#reply-wait-stall)이 적용된다.

Framework는 ClientServer의 Client와 Server socket 모두에 다음 [Core option](../../../../../../../core/doc/spec/core/socket/README.ko.md)을
설정한다. 값은 §2의 5초와 15초에 맞춘 것이며 application이 바꿀 수 없다.

| Core option | 값 | 뜻 |
|---|---:|---|
| `ZLINK_OPT_TCP_KEEPALIVE` | `1` | 연결 확인을 켠다. |
| `ZLINK_OPT_TCP_KEEPALIVE_IDLE` | `5` | 5초 동안 오가는 것이 없으면 확인을 시작한다. |
| `ZLINK_OPT_TCP_KEEPALIVE_INTVL` | `5` | 5초마다 다시 확인한다. |
| `ZLINK_OPT_TCP_KEEPALIVE_CNT` | `2` | 두 번 답이 없으면 끊는다. |
| `ZLINK_OPT_TCP_MAXRT` | `15000` | 보낸 것이 15초 동안 확인되지 않으면 끊는다. Linux에서는 상대의 받을 자리가 15초 동안 나지 않아도 끊는다. |

운영체제가 지원하지 않는 항목은 그 운영체제의 기본 동작을 따른다. Windows는 확인 횟수를 바꿀 수 없어(10회) 오가는
것이 없는 연결의 끊김을 아는 데 1분 안팎이 걸린다. 보낸 것이 있으면 Windows에서도 15초다. IPC와 inproc에는 적용되지 않는다.
두 쪽이 모두 보낼 것이 없는 연결은 얼마든지 유지되며, 받은 것이 없다는 이유로 Framework가 연결을 닫지 않는다.

## 4. Classic fanout

Classic fanout의 PUB socket은 송신만 하고 SUB socket은 수신만 한다. Subscriber가 같은
physical connection으로 ACK를 보낼 수 없으므로 `livenessProbe`와 `livenessAck`을 사용하지
않는다. Subscriber는 publisher가 보내는 단방향 확인 record를 수신해 연결 상태를 판단한다.

Subscriber는 publisher connection을 서로 구분할 수 있도록 다음 규칙을 지킨다.

- Automatic discovery에서는 publisher descriptor마다 SUB socket과 receive loop를 하나씩
  만든다.
- Manual mode에서는 endpoint마다 SUB socket과 receive loop를 하나씩 만든다.
- 여러 publisher를 SUB socket 하나에 함께 연결하지 않는다.

이렇게 분리해야 한 publisher의 timeout이 다른 publisher를 not-ready로 바꾸지 않는다.

Publisher는 application event 전송 여부와 관계없이 5초마다 같은 PUB endpoint로 단방향
확인 record를 보낸다. 이 record를
[liveness beacon](../00-foundation/02-glossary.ko.md#liveness와-liveness-beacon)이라고 한다.
Beacon은 같은 ChannelName 안에서, 주소와 상태를 가지고 실행 node가 바뀌어도 같은 global
ID로 접근할 수 있는 논리 instance인 local
[Spot](../00-foundation/02-glossary.ko.md#spot)의 어느 subscription이 message를 받을지
고르는 값인 [Topic](../00-foundation/02-glossary.ko.md#topic)에 다음 예약값을 고정으로
사용한다.

| Frame | 정확한 값 |
|---|---|
| Topic frame | `01 5A 4C 46 31` |
| Payload frame | `5A 46 01 01` |
| Frame 수 | 정확히 2개 |

이 topic으로 시작하는 application topic의 사용 제한과 subscriber의 topic 등록 규칙은
[Channel messaging](02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약)이 정한다.

Subscriber는 publisher별 socket에서 다음 입력 중 하나를 처음 받은 뒤 해당 publisher를
ready로 표시한다.

- 형식이 올바른 application fanout record
- 형식이 정확한 liveness beacon

이후 둘 중 하나를 받을 때마다 마지막 수신 시각을 갱신한다. 15초 동안 아무것도 받지
못하면 해당 publisher만 not-ready로 바꾸고 전용 socket을 닫는다. 현재 연결 설정에 따라
새 socket으로 다시 연결한다. Permit을 얻지 못해 읽지 않는 동안에는 이 15초도 멈춘다([§3](#receive-wait-deadline)). Socket을 새로
만들면 옛 socket에 도착해 있던 record를 잃기 때문이다.

Beacon은 application record와 같은 PUB socket을 사용하므로 그 socket의 Classic fanout 손실
규칙([Channel messaging](02-channel-messaging.ko.md))을 함께 따른다. 기본값에서는 subscriber의
수신 queue가 가득 찬 동안 발행된 beacon은 버려지고 나중에 다시 도착하지 않는다. 읽기를 멈춘
동안 queue에 남아 있던 record를 받으면 그때부터 15초를 다시 재고, 남은 record가 없으면 남아 있던 시간을 이어서 잰다.

Publisher가 `NoDrop`을 켠 socket에서는 beacon topic과 일치하는 pipe 하나라도 준비되지 않은
주기의 beacon은 어느 subscriber에도 전달되지 않는다. 그 beacon을 포함해 15초 동안 beacon과
application record를 모두 받지 못한 subscriber는 해당 publisher를 not-ready로 판정한다.

반면 한 peer가 수신 단계를 독점해서 다른 peer의 확인 신호가 밀리는 것은 오탐이다.

- **Framework는 한 connection에서 연속으로 수신하는 양에 상한을 둔다.** 한 peer의 전송량이
  다른 peer의 ready 판정을 바꾸지 않게 하기 위해서다. 상한에 도달하면 남은 수신을 다음
  기회로 넘기고 다른 connection과 확인 신호 처리를 진행한다. 이 상한은 Classic fanout에만
  적용하는 것이 아니다 — 여러 connection을 한 수신 단계에서 처리하는 모든 경로(RouteMesh,
  ClientServer, service connection, STREAM)에 같은 규칙이 적용된다. 확인 신호는 어느
  topology의 connection으로도 오며, 어느 경로에서든 한 connection이 수신 단계를 독점하면
  같은 오탐이 생긴다.
- **상한은 건수, byte, 경과 시간 셋을 함께 두고 먼저 닿는 것을 적용한다.** 한 축만 두면
  다른 축으로 독점할 수 있기 때문이다. 다음 회전은 이번에 멈춘 connection의 다음부터
  시작한다. 항상 처음부터 순회하면 상한을 두어도 뒤쪽 connection이 계속 밀린다.
- **하나의 socket이 여러 peer를 대표하는 경우에는 socket이 아니라 peer 단위로 회계한다.**
  socket 단위로 세면 그 socket 뒤의 한 peer가 다른 peer의 몫까지 사용한다.

**건수 상한은 회전 하나당 최대 64개로 고정한다.** Byte 상한과 경과 시간 상한은
**언어별 재량**이다 — 값이 달라도 회전 시작점이 항상 멈춘 connection의 다음부터
다시 시작하고 어떤 connection도 수신 단계를 무한정 독점하지 않으므로, 다른 peer가
확인 신호를 처리할 기회를 얻는다는 관찰 가능한 결과는 같다. 확인 기준은 한
connection에 느린 consumer가 있어도 다른 connection의 확인 신호 처리가 멈추지
않는지다.

Beacon은 application event가 아니다. Subscriber는 다음 동작을 하지 않는다.

- Publisher에 응답을 보내지 않는다.
- Application queue나 fanout handler에 전달하지 않는다.
- Application message trace를 만들지 않는다.
- Fanout application 수신 metric을 증가시키지 않는다.

Topic이 예약값인데 payload가 다르거나 frame 수가 2개가 아니면 protocol error다.
Subscriber는 해당 record를 application에 전달하거나 정상 수신으로 인정하지 않는다.
해당 publisher만 즉시 not-ready로 바꾸고 그 publisher의 socket만 닫는다.

## 5. Ready와 장애 판정

Remote endpoint와 identity를 찾도록 Store에 게시하는 정보를
[descriptor](../00-foundation/02-glossary.ko.md#descriptor)라고 한다. Descriptor가 존재하거나 connect
요청이 수락됐다는 사실만으로 connection이 ready가 되지는 않는다.

| 연결 방식 | Ready가 되기 위한 조건 |
|---|---|
| RouteMesh | Transport 연결, service handshake, identity·generation 검증과 handler 준비를 모두 끝낸다. RouteMesh의 service handshake는 현재 Core 선택 route에서 상대의 ADMIT를 받아 그 route와 기대 identity·generation이 일치함을 확인했을 때 끝나며, HELLO 수신·local 등록·ADMIT 송신만으로는 끝나지 않는다. Server membership 없는 RouteMesh Object Client pair는 ready 대상에서 제외한다. |
| ClientServer | Core가 그 endpoint의 연결을 마쳤다. Weight는 ready를 바꾸지 않고 새 호출의 후보인지만 정한다. |
| Classic fanout | Publisher별 SUB socket이 연결되고 descriptor 또는 manual endpoint 관계가 유효하며, 첫 정상 application record나 beacon을 받는다. |

다음 조건을 확인하면 해당 connection을 ready target 목록에서 즉시 제거한다.

- 상대가 orderly close를 보냈다.
- ClientServer·Fanout connection에서 transport 오류 또는 disconnect event를 받았다. RouteMesh의
  disconnect event는 snapshot을 다시 조회하는 계기이며, 판정은 아래 선택 route 조건으로 한다.
- RouteMesh peer deadline을 넘겼다.
- Fanout publisher에게서 15초 동안 아무 record도 받지 못했다.
- Identity, 같은 RID를 사용한 서로 다른 process 실행을 구분하는
  [lifecycle generation](../00-foundation/02-glossary.ko.md#lifecycle-generation) 또는 security 확인에
  실패했다.
- Core의 선택 route가 사라졌거나 새 route generation으로 바뀌었다. 새 route는 handshake
  admission을 다시 거친다.
- Host가 `Draining`, `Stopped` 또는 `Error`가 되어 새 target 선택을 허용하지 않는다.

Connection replacement는 현재 descriptor가 제시한 node RID, security identity와
lifecycle generation을 admission fence로 사용한다. 완전한 descriptor 기대값이 있으면
generation이 0인 endpoint-only manual intent가 이 검사를 완화하지 못한다. Monitor event의 `connection_id`는 진단과 correlation에만 사용하며 physical pair의
fence, send·reply target 또는 reconnect 조건으로 사용하지 않는다. Physical pipe의 선택과
교체는 [Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.ko.md#101-선택-route-관찰)이 소유한다. Framework는 RID별 선택 route를
[Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.ko.md#101-선택-route-관찰)의 snapshot과 `ZLINK_POLLROUTE`로 관찰하고, 그 route의 논리
admission을 descriptor의 RID·security identity·lifecycle generation으로 판정한다. Monitor event의
순서로 선택 route를 재구성하지 않는다.

Orderly close와 transport disconnect는 15초를 기다리지 않는다. 이전 physical
connection에서 늦게 도착한 ACK나 frame은 새 connection의 상태를 바꾸지 못한다. Core가 반환한
Spot·Actor·Channel message는 Framework가 generation으로 다시 판정하지 않는다.

<a id="ended-admitted-generation"></a>
선택 route가 끝나도 Framework는 그 route에서 확인한 admission을 그 RID의 **종료된 admitted
generation**으로 남긴다. Core가 끝난 route에서 이미 받은 application record를 반환하면, 그 record의
route generation이 현재 admitted route이거나 그 RID의 종료된 admitted generation일 때 전달한다.
종료된 admitted generation은 handshake와 새 route admission에 쓰지 않는다 — 새 route는 HELLO·ADMIT를
다시 거치고, 그 전에 받은 application record는 거부한다.

Framework는 이 기록을 다음 때에 지운다.

| 일어난 일 | 기록을 지우는 때 |
|---|---|
| 같은 RID에서 다른 route가 admission을 마침, lifecycle generation 변경, 만료 정리 | 바로 |
| Descriptor 철회, 연결 의도 제거 | 그 뒤에 시작한 수신에서 Core가 반환할 record가 없을 때 |

Peer가 descriptor를 철회하기 전에 보낸 record를 Core가 이미 받아 두었을 수 있다. 그래서 철회와 연결
의도 제거에서는 그 record를 모두 전달한 뒤에 기록을 지운다. Descriptor가 없는 peer의 연결 의도는 이 기록이 지워진 뒤에
제거하며, 전달을 기다리지 않고 바로 제거하는 경우는 [MeshNode §7.1](../03-spot-actor/03-mesh-node.ko.md#71-peer-연결)이
정한다. Framework가 수신을 미뤄 Core에서 읽지
않은 것은 반환할 record가 없는 것으로 보지 않는다. 정상 종료한 peer가 owner lease를 반납한 뒤 이 record의 source를 확인하는 기준은
[Location runtime §4.1](../05-location-relocation/01-location-runtime.ko.md#41-대상-descriptor의-owner-lease-검증)이 정한다.

만료 peer의 물리 disconnect가 실패해도 runtime은 그 peer의 로컬 admission과 pending
operation 정리 및 통지를 완료하고, 같은 tick의 나머지 만료 peer를 처리한다. `NOT_FOUND`는
이미 종료된 결과로 받아들인다. 그 밖의 오류는 독립 정리가 끝난 뒤 원래 원인을 보존하여
기존 runtime 오류 보고 경로로 전달한다.

Peer 하나의 실패는 host 전체를 `Error`로 바꾸지 않는다. 다른 ready peer와, 현재 이
host에서 Actor·Spot을 실제로 실행하며 그 application queue를 관리하는 local
[Owner](../00-foundation/02-glossary.ko.md#owner)는 계속 처리한다. Ready peer가 없을 때 Channel 호출의 결과는
[Framework API의 Channel 선택 결과](../00-foundation/06-framework-api.ko.md#channel-selection-result)를 따른다. Framework는 timeout을 늘려 실패를 숨기지 않는다.

## 6. Connection loss와 reconnect

Request와 reply를 같은 호출로 연결하는 식별 정보를
[reply correlation](../00-foundation/02-glossary.ko.md#reply-correlation)이라고 한다. Framework는 이
값을 사용해 request의 최종 결과를 한 번만 완료한다.

| Connection을 잃은 시점 | Request 처리 |
|---|---|
| Binding operation을 시작하기 전 | [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)의 연결 준비 규칙을 따른다. |
| Transport 수락 여부를 알 수 없음 | [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)의 재제출 경계를 따른다. |
| 이미 수락됨 | Reply, request timeout, cancellation, `Shutdown` 또는 route failure 중 하나로 한 번만 끝낸다. |

Connection loss 뒤 request와 one-way message의 재제출 경계는
[Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

같은 endpoint의 transport reconnect는 [Core socket `zlink_connect`](../../../../../../../core/doc/spec/core/socket/README.ko.md#zlink_connect)가
소유한다. Framework는 기존 configuration 또는 현재 discovery descriptor intent를 유지하고
연결 방식마다 다음과 같이 복구한다.

- RouteMesh는 Core의 선택 route가 준비되면 service handshake와 identity 확인을 다시 수행한다.
- ClientServer는 Core의 재연결이 끝나면 다시 ready다. Framework가 더 하는 일은 없다.
- Server membership 없는 RouteMesh Object Client pair의 `NotRequired` admission은 같은
  manual configuration generation에서는 다시 연결하지 않는다.
- 이전 connection ID, reply route, session binding과 ready 상태를 재사용하지 않는다.
- Classic fanout은 해당 publisher용 SUB socket을 새로 만든다.
- Fanout connection은 첫 정상 record를 받기 전까지 ready가 아니다.
- 같은 RID라도 현재 discovery descriptor와 다른 lifecycle generation이면 새 process
  실행으로 처리한다. Generation 값의 숫자 크기는 비교하지 않는다.

## 7. Location Store와 host 종료

Host가 현재 owner 자격을 유지하는 기간을
[owner lease](../00-foundation/02-glossary.ko.md#owner-lease)라고 한다. Owner lease와 descriptor는
discovery와 object 배치의 근거지만 transport connection이 ready임을 증명하지 않는다.

Store polling에 실패해도 이미 연결된 peer의 transport 상태 확인은 계속한다. 반대로
probe, ACK 또는 beacon을 받아도 만료된 owner lease나 object owner를 다시 유효하게
만들지 않는다.

Owner lease 갱신 주기와 transport 연결 확인 주기는 같은 값이 아니다. 두 값을 같은 public
option으로 합치지 않는다.

Runtime이 stateful workload를 옮기는 `Relocate`나 `Shutdown`이 새 application 작업을
막은 뒤에도, 이미 수락한 reply·relocation·STREAM 처리에 필요한 connection은 deadline까지
유지할 수 있다. 이 connection을 새 target 선택에는 포함하지 않는다.

종료할 때는 connection을 닫기 전에 liveness timer, transport monitor
subscription과 pending callback을 끝낸다.

<a id="mesh-close-linger"></a>
**닫기 전에 보낸 message.** 정상 `Shutdown`이 RouteMesh의 `ROUTER` socket을 닫을 때는 Core가 그 전에 수락한 reply와 통지를
상대가 받을 시간을 준다. Framework는 socket의 linger를 다음 값으로 두어 이 기다림을 Core에 맡긴다. 따로 기다리거나 다시
보내지 않는다.

| 때 | RouteMesh `ROUTER` socket의 linger |
|---|---|
| Socket을 만들 때부터 실행하는 동안 | 0 |
| 정상 `Shutdown`이 socket을 닫기 직전 | 1초와 남은 [deadline](../00-foundation/02-glossary.ko.md#drain-deadline) 중 짧은 쪽 |
| Deadline이 지났거나, 강제로 종료하거나, 시작에 실패함 | 0 |

- 정상 `Shutdown`은 peer마다 연결을 따로 끊지 않는다. Peer의 논리 상태를 정리한 뒤 socket을 닫는다. 연결 등록은 socket과 함께
  없어지므로, 실행 중에 intent를 제거할 때의 disconnect([MeshNode §7.1](../03-spot-actor/03-mesh-node.ko.md#71-peer-연결))를 여기서는 부르지 않는다.
- Socket마다 닫기 직전에 같은 host deadline까지 남은 시간을 다시 계산한다. 1ms 미만은 0으로 내린다.
- 이 시간은 전달을 보장하지 않는다. 상대가 그 안에 받지 않으면 남은 message는 버려질 수 있다.
- 1초로 제한하는 까닭은 응답하지 않는 상대가 host의 종료를 오래 붙잡지 못하게 하기 위해서다.
- ClientServer Server의 socket은 [ClientServer channel §6](03-client-server-channel.ko.md#6-drain)을,
  STREAM socket은 [STREAM session §4.1](../04-session/01-stream-session.ko.md#close-linger)을 따른다.

## 8. Liveness 판정은 authority를 바꾸지 않는다

공개 동작은
[장애 대응과 failover 범위 「4.4 Instance Spot cold activation과 owner 장애를
구분한다」](../05-location-relocation/06-failure-failover-policy.ko.md#44-instance-spot-cold-activation과-owner-장애를-구분한다)가
정의한다. 이 절은 그 결과를 만들기 위한 책임만 나눈다.

- **Liveness subsystem은 peer와 owner lease의 availability evidence만 게시한다.**
  Location resolver가 evidence와 authority를 함께 읽어 닫힌 조회 결과를 만든다.
- **Lifecycle component만 explicit `Close`, `IdleEvicted` cleanup 또는 정식 lifecycle
  operation으로 authority를 해제한다.** Liveness 판정 자체는 authority를 바꾸지 않는다.
- **Activation coordinator는 liveness event를 직접 받지 않고 resolver의 `Missing` 결과만
  받는다.** 연결 장애 감지가 객체 생성, relocation이나 owner takeover 정책으로 곧바로
  누출되지 않게 하기 위해서다.

## 9. 관측 정보

특정 시점의 runtime 상태를 읽기 전용으로 복사한 결과를
[snapshot](../00-foundation/02-glossary.ko.md#snapshot)이라고 한다. Runtime snapshot은 다음 상태를
구분한다.

- Configured intent
- Connecting
- Admitted
- Ready
- Reconnecting
- Last failure

Orderly disconnect와 peer deadline 초과는 서로 다른 reason으로 기록한다. Metric label에는
endpoint, RID와 connection ID를 넣지 않는다. 개별 identity는 항목 수가 제한된 snapshot과
trace에서만 제공한다.

### Application job pressure와 route 상태

Host의 Application Job Queue pressure가 `paused`여도 그 사실만으로 route ready, host
ready 또는 transport liveness를 바꾸지 않는다. 기존 topology별 progress 증거와 deadline이
liveness를 판정한다. Receive-flow는 RouteMesh의 ROUTER-ROUTER two-lane socket과
ClientServer의 DEALER-ROUTER single-lane socket에 적용하며 PUB/SUB와 STREAM은 제외한다. 새 대상 socket에는 현재
pressure 절대 상태를 적용한 뒤 route를 게시하며, `running`과 `paused` 모두 같은 순서를
따른다.

## 10. 검증 요구

공개 표면(`livenessProbe`·`livenessAck`·liveness beacon wire 형식, application message
handler에 도달하는 값, connection·runtime snapshot이 보여주는 상태, Channel 호출이
반환하는 오류)만으로 다음을 확인한다. 각 항목은 contract test 하나로 이어진다. 공개 표면에 드러나지 않는 값은 마지막의
"Runtime 내부에서 확인"에 따로 둔다.

**양방향 확인**

- RouteMesh가 5초마다 probe를 보낸다. Connection마다
  대기 ID는 하나이며 ACK 전에는 같은 ID만 다시 보낸다.
- 현재 connection의 현재 ID와 같은 첫 ACK만 대기 ID를 제거한다. 현재 connection에서 받은
  모든 record가 deadline을 갱신하고, 다른 connection의 record는 갱신하지 않는다. Application
  traffic이 있어도 probe는 5초마다 보낸다.
- 현재 admitted connection의 모든 수신 경로를 차단하면 마지막 수신부터 15초 뒤 not-ready가 되고
  닫힌다. Orderly close와 transport 오류는 즉시 반영한다.
- 현재 connection의 중복·이전 ID ACK는 deadline을 갱신하고 대기 ID는 그대로 둔다. 다른 peer·pair와
  이전 lifetime의 record는 대상 deadline을 갱신하지 않는다.
- Probe와 ACK는 application handler에 전달되지 않는다.
- ACK는 보낸 host가 Store에서 직접 받은 가장 큰 Store 시각과 Store ID를 싣는다. 다른 host에게서 들은 시각은 싣지 않는다. Store 응답을
  받은 적이 없거나 Location Store를 쓰지 않는 host의 ACK에는 두 값이 없다.
- 직전 갱신 시도의 시작부터 `renew interval + renew timeout`(기본 8초)이 넘도록 멈췄다 깨어난 host는 기다리던 ID 대신 새 ID의 probe를 보낸다.
- RouteMesh에서 한쪽 node의 Application connection이 `PAUSED`여도, 그 node가 같은 pair의
  Completion connection으로 reply를 받고 상대가 그 node의 request를 받으며 각 수신 간격이 15초
  미만이면 양쪽 모두 연결을 유지한다.
- Handler를 막아 job memory를 상한에 둔 채 20초를 지낸 뒤 풀면, 그동안 RouteMesh connection이 닫히지 않고 기다리던
  record가 모두 한 번씩 처리된다. 상한에 있는 동안 상대 process를 끝내면 disconnect event로 바로 제외된다. 응답 없이 멈춘 상대는,
  상한에 닿았다 풀리기를 10초마다 되풀이해도 읽을 수 있던 시간의 합이 15초가 되면 닫힌다.

**ClientServer**

- 주고받는 업무 message가 없어도 연결이 유지되며, 그동안 Framework가 만든 message가 오가지 않는다.
- Server 쪽 망을 끊으면 15초 안팎에 그 Server가 후보에서 빠지고, 그 연결의 대기 request만 `Unavailable`로 끝난다.
  Windows에서 오가는 것이 없는 연결은 1분 안팎이다(§3.1).
- Server가 다시 뜨면 Framework의 추가 동작 없이 다시 후보가 된다.
- `PAUSED`인 Server의 연결을 Framework가 닫지 않는다.

**Fanout**

- 합한 수를 상한에 둔 채 20초를 지낸 뒤 풀면, 그동안 SUB socket을 새로 만들지 않고 도착해 있던 record를 모두 받는다.
- Publisher마다 전용 SUB socket을 사용한다. 첫 정상 application record나 beacon 뒤에만
  ready가 된다.
- Beacon은 정확한 topic·payload·2-frame 형식을 사용하고 ACK, application dispatch, trace와
  application metric을 만들지 않는다.
- 예약 topic의 형식 오류는 해당 publisher만 즉시 not-ready로 만들고 application에
  전달하지 않는다.
- 한 peer가 계속 message를 쏟아도 다른 peer의 message와 liveness 진행이 함께 계속되고, 상한에
  도달한 다음 회전이 이번에 멈춘 connection 다음부터 시작한다. 건수 상한 64는 공통 규칙이고 byte·
  경과 시간 상한은 언어별 재량이므로 값 자체는 판정하지 않는다(§4).

**장애 격리와 authority**

- Publisher 하나의 15초 timeout과 peer 하나의 실패가 다른 connection이나 host state를
  `Error`로 바꾸지 않는다.
- Store polling 실패 중에도 transport 확인을 계속한다. Transport ready가 만료된 owner
  lease를 다시 유효하게 만들지 않는다.
- Liveness 판정만으로는 owner lease나 object authority가 release되지 않는다 — release는
  lifecycle component의 explicit cleanup이나 정식 lifecycle operation을 거친 호출에서만
  관찰된다.

**Reconnect와 종료**

- RouteMesh의 reconnect는 service handshake와 identity 확인을 다시 수행하고 이전 connection의
  completion·binding·ready 상태를 재사용하지 않는다.
- Automatic은 양쪽 모두 Object Client이고 RouteMesh Channel Server membership도 없는
  pair를 descriptor 단계에서 제외한다. Manual은 같은 조건의 pair를 ready 전에
  `NotRequired`로 닫고 같은 configuration generation에 재시도하지 않으며 probe·deadline을
  만들지 않는다.
- Reply, timeout, cancellation, disconnect와 shutdown이 경쟁해도 request 결과를 한 번만
  완료한다. 재제출은 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)를 확인한다.
- `Relocate`·`Shutdown` 뒤 liveness timer, subscription과 callback이 남지 않는다.
- 다른 송신이 없는 두 node에서 상대가 연결을 유지하며 계속 읽고 deadline이 1초 이상 남았을 때, 정상 `Shutdown`이 socket을 닫기
  직전에 보낸 작은 message가 상대에 닿는다. Reply를 기다리던 상대의 request는 성공으로 끝나고, 현재 binding의 Session disconnect
  통지는 상대 Actor의 callback을 한 번 실행한다.
- 응답하지 않는 상대에게 보낼 message가 남아 있어도 정상 `Shutdown`은 deadline 안에 `Stopped/None`으로 끝난다.
- C++·.NET·JVM·Node.js가 같은 고정 시간과 관찰 결과를 제공한다.

**Runtime 내부에서 확인**

- RouteMesh `ROUTER` socket의 linger 값이 실행 중, deadline이 1초 넘게 남은 정상 `Shutdown`, 1초보다 적게 남은 정상 `Shutdown`,
  deadline 만료, 강제 종료와 시작 실패에서 [§7](#mesh-close-linger)의 표와 같다.
- 정상 `Shutdown`은 socket을 닫기 전에 peer마다 disconnect를 부르지 않는다.

---

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 04. Network listener identity](04-network-listener-identity.ko.md) · [다음: 06. Service wire protocol](06-wire-protocol.ko.md)
