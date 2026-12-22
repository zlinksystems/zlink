---
title: "Channel 메시징"
---

# Channel 메시징

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 01. RouteMesh topology](01-channel-topology.ko.md) · [다음: 03. ClientServer Channel](03-client-server-channel.ko.md)

> 특정 [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)로 보내는 [Node direct](../00-foundation/02-glossary.ko.md#node-direct)와
> [ChannelName](../00-foundation/02-glossary.ko.md#channelname)으로 Server 하나를 선택하는 Channel 메시징의
> 공통 계약을 정의한다.

## 1. Node direct와 ChannelName select-one 개요, 공통 API 예시

두 방식은 application이 지정하는 target과 Framework가 선택하는 범위가 다르다.

| 방식 | Application이 지정하는 값 | Framework가 실제 target을 정하는 방법 |
|---|---|---|
| [Node direct](../00-foundation/02-glossary.ko.md#node-direct) | 여러 MeshNode가 참여하여 node와 Channel message를 주고받는 범위인 [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh) 물리 연결 그룹을 식별하는 이름인 [MeshName](../00-foundation/02-glossary.ko.md#meshname)과 target node의 RID를 지정한다. | 같은 MeshName의 RouteMesh에서 지정한 RID와 정확히 일치하고 Object Client가 아닌 ready [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)만 사용한다. 다른 RID로 바꾸지 않는다. |
| [ChannelName](../00-foundation/02-glossary.ko.md#channelname) select-one | `ChannelName` 하나를 지정한다. | 현재 process에서 ChannelName에 등록된 송신 경로를 찾는다. [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh) 경로이면 해당 ChannelName의 [ready](../00-foundation/02-glossary.ko.md#ready) Server membership 중 하나를, ClientServer 경로이면 ready server 중 하나를 선택한다. |

ChannelName은 socket이나 endpoint 이름이 아니다. 현재 process에 등록된 RouteMesh 또는
ClientServer 송신 경로 하나를 찾기 위한 논리 주소다.

물리 연결과 [membership](../00-foundation/02-glossary.ko.md#membership)은
[Channel topology](01-channel-topology.ko.md), payload와 metadata는
[메시지 모델](../00-foundation/05-message-model.ko.md), 완료와 실행 순서는
[비동기 실행 정책](../01-execution/01-submit-and-completion.ko.md)이 정의한다.

아래 C# 코드는 공통 계약이 .NET public API에서 어떻게 나타나는지 보여주는 참고 자료다. 다른
언어에 같은 signature를 요구하지 않는다. 정확한 .NET signature는
[.NET Channel 메시징 공개 인터페이스](../languages/dotnet/interfaces/04-channel-messaging.ko.md)가
정의한다.

```csharp
public interface IZLinkRouteClient
{
    // 지정한 MeshName에서 target RID를 바꾸지 않고 message를 보낸다.
    IZLinkSendCall SendToNode<TMessage>(
        string meshName,
        RoutingId targetNodeRid,
        TMessage message);

    IZLinkRequestCall RequestToNode<TRequest>(
        string meshName,
        RoutingId targetNodeRid,
        TRequest request);

    // ChannelName에 등록된 송신 경로에서 ready target 하나를 선택한다.
    IZLinkSendCall SendToChannel<TMessage>(
        string channelName,
        TMessage message);

    IZLinkRequestCall RequestToChannel<TRequest>(
        string channelName,
        TRequest request);
}
```

Node direct와 ChannelName이 서로 다른 handler interface를 사용하는 방법은
[6. Handler를 찾고 실행하는 방법](#6-handler를-찾고-실행하는-방법namespace-context-정보)에서
설명한다.

다음 코드는 같은 client에서 두 target 방식을 사용하는 예시다.

```csharp
await routeClient
    .SendToNode(
        "game-mesh",        // RID가 속한 물리 RouteMesh를 지정한다.
        targetNodeRid,      // Framework가 다른 RID로 바꾸지 않는다.
        nodeCommand)
    .Async(cancellationToken);

MatchReply reply = await routeClient
    .RequestToChannel(
        "match",            // Endpoint가 아니라 논리 ChannelName만 지정한다.
        request)
    .Async<MatchReply>(cancellationToken); // 선택된 Server handler의 reply를 기다린다.
```

## 2. Target을 선택하는 방법 — Node direct

Node direct는 caller가 지정한 `MeshName`과 target RID를 그대로 유지한다. 다음 조건을 모두
만족하는 MeshNode에만 message를 보낸다.

- 같은 [MeshName](../00-foundation/02-glossary.ko.md#meshname)의 RouteMesh에 참여한다.
- 지정한 target RID와 일치한다.
- Object role이 `Client`가 아니다.
- Message를 받을 수 있는 ready 상태다.

Target RID가 member가 아니거나 제한 시간까지 ready가 되지 않으면 target 오류 또는 timeout으로
끝난다. Framework는 같은 MeshName의 다른 RID로 자동 전환하지 않는다.

Object Client는 application Node direct handler를 등록할 수 없으며 Node direct target이
아니다. 이 제한은 같은 MeshNode에 등록한 RouteMesh Channel Server에는 적용하지 않는다.
Object role로 연결이 필요 없다고 판정하는 pair는 양쪽 모두 Object Client이고 RouteMesh Channel Server
membership도 없는 pair뿐이다. Automatic discovery의 intent 생성 조건 전체는
[Channel topology §8](01-channel-topology.ko.md#8-routemesh-peer-연결과-discoveryautomatic-rid-비교-manual-descriptor-기반)이 정한다. Manual endpoint도 handshake에서 같은
조건을 확인하면 ready 전에 connection을 닫고 같은 configuration generation에는 다시
연결하지 않는다. Caller가 Object Client RID를 Node direct target으로 지정하면 다른
target으로 바꾸지 않고 `NotFound`로 끝낸다.

## 3. Target을 선택하는 방법 — ChannelName select-one, 선택 순서(가중 라운드로빈)

[ChannelName select-one](../00-foundation/02-glossary.ko.md#select-one)은 여러 Server 중 현재 호출을 받을
하나를 선택하는 방식이다. Framework는 다음 순서를 하나의 작업으로 처리한다.

종료나 다른 host로의 이전을 준비하는 target은 새로운 호출의 선택 대상에서 먼저 제외하지만,
이미 수락한 작업을 정해진 시간 안에 마칠 수 있다. 이처럼 새 작업을 차단하고 기존 작업을
정리하는 상태를 drain 중이라고 한다.

1. 현재 process에서 ChannelName에 등록된 송신 경로 하나를 찾는다.
2. ClientServer 경로이면 그 채널의 `DEALER` socket에 바로 제출한다. Server를 고르는 일은 Core가 하며
   아래 3~5는 적용하지 않는다([ClientServer §4](03-client-server-channel.ko.md#4-weight와-target-선택)).
3. RouteMesh 경로이면 같은 ChannelName의 Server membership만 후보로 사용한다.
4. Weight가 0인 target과
   [drain 중인 target](../00-foundation/02-glossary.ko.md#drain과-draining)을 제외한다.
5. [Weight](../00-foundation/02-glossary.ko.md#weight) 비율을 반영하여 weight가 0보다 큰 ready target 중
   하나를 고르고 즉시 message를 submit한다.

Framework는 eligibility와 drain 조건을 적용한 뒤 남은 positive weight 합계를 최소 64-bit
정수로 계산한다. 이 합계가 넘치지 않도록 계산한 상대 비율로 target을 선택한다. 예를
들어 다른 조건이 같은 두 후보의 weight가 `100`과 `300`이면 장기 선택 비율은 약 `1:3`이다.

<a id="weighted-round-robin-selection-order"></a>
### 가중 라운드로빈 선택 순서

이 절차는 RouteMesh 경로에 적용한다. RouteMesh는 `ROUTER` 하나로 여러 ChannelName을 함께 나르고 target RID를
지정해 보내므로 Core가 ChannelName 단위로 고를 수 없다. ClientServer는 채널마다 `DEALER`가 따로 있어 Core의
[같은 절차](../../../../../../../core/doc/spec/core/socket/06-dealer.ko.md#3-outbound-peer-선택)를 쓴다.

Framework는 후보마다 누적값 하나를 유지하며 다음 절차로 target을 고른다. 누적값의 초기값은
`0`이다.

1. 모든 후보의 누적값에 자기 weight를 더한다.
2. 누적값이 가장 큰 후보를 고른다. 같으면 **후보 식별자 오름차순**으로 앞선 후보를 고른다.
   식별자는 [NodeRid](../00-foundation/02-glossary.ko.md#meshnode)다. 비교는
   식별자의 byte 열을 부호 없는 값으로 앞에서부터 비교하며, 짧은 쪽이 접두사이면 짧은 쪽이
   앞선다. 연결 경로나 등록 출처처럼 같은 target을 가리키는 다른 값을 식별자로 사용하면
   구현마다 순서가 갈린다.
3. 고른 후보의 누적값에서 후보 전체의 weight 합을 뺀다.

누적값은 해당 ChannelName의 송신 경로가 유지한다. 후보 목록이 바뀌면 새 목록에 있는 후보의
누적값만 유지하고 나머지는 버린다.

이 절차는 장기 비율을 지키면서 **연속 선택이 한 후보에 몰리지 않게** 한다. weight가 `100`과
`300`인 두 후보 A·B에 네 번 연속 호출하면 `B, A, B, B`가 되고(식별자는 A가 앞선다고 가정),
`A, B, B, B`처럼 몰리지 않는다. weight가 같은 후보들은 번갈아 선택된다.

같은 후보 목록과 같은 누적값 상태에서는 항상 같은 순서가 나온다. Application은 이 재현성에
의존할 수 있다.

ClientServer의 local Server도 remote Server와 같은 후보다. 채널의 `DEALER`가 local Server의 endpoint에도
연결하며, Core는 둘을 구분하지 않는다. Framework는 같은 process라는 이유로 local Server를 먼저
선택하거나 후보에서 제외하지 않는다.

Local Server가 선택되어도 handler를 직접 호출하지 않는다. Client `DEALER`에서 Server
`ROUTER`로 실제 ClientServer record를 전송한다. Codec, HWM, timeout, correlation과
reply 처리를 생략하는 local transport 우회 경로는 제공하지 않는다.

이 local 후보 규칙은 ClientServer 경로에만 적용한다. RouteMesh 경로에서는 보내는 MeshNode
자신이 같은 ChannelName의 Server role을 등록했더라도 후보에 들어가지 않는다. RouteMesh
후보는 [Channel topology](01-channel-topology.ko.md) §4가 descriptor에 게시하는 Server
membership이고, 그 set은 remote target이 될 수 있는 membership만 나타내기 때문이다. 선택된
target에는 같은 문서 [§4의 물리 연결 그림](01-channel-topology.ko.md#physical-routemesh-diagram)의
기존 RouteMesh peer 연결로 보내며 Channel 등록은 새 socket을 만들지 않는데, MeshNode는 자기
자신과 peer 연결을 맺지 않는다. 따라서 자기 자신만 그 ChannelName의 Server인 MeshNode에서
RouteMesh select-one을 호출하면 후보가 없으며, 이때는 target 없음으로 실패한다. 같은
process에서 처리하려면 ClientServer 경로를 사용한다.

<a id="clientserver-ready-wait"></a>
두 경로는 후보가 아직 없을 때의 처리도 다르다. RouteMesh는 위와 같이 기다리지 않는다.
ClientServer는 ready target이 없으면 ready target이 생길 때까지 기다린다. 연결된 Server가 모두 weight `0`인
경우도 같다. 기다리는 일은 Core의 [대기 토큰](../../../../../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)과
binding의 재제출이 하고 Framework는 대기 목록을 두지 않는다. Send의 대기 종료는
[Submit과 완료 §7](../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)이, request의 대기 종료는
남은 request timeout([Submit과 완료 §9](../01-execution/01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget))이
정한다. 두 경로의 결과는 [Framework API의 Channel 선택 결과](../00-foundation/06-framework-api.ko.md#channel-selection-result)를 따른다.
Framework startup은 local ClientServer 연결 완료를 기다리지 않는다.

두 경로를 다르게 정하는 이유는 후보가 없다는 사실의 의미가 다르기 때문이다. RouteMesh에서
후보 없음은 그 ChannelName의 Server membership을 게시한 peer가 없다는 뜻이고, 기다린다고
생기지 않는다. ClientServer에서 local Server는 같은 process 설정에 이미 존재하며 연결만
아직 끝나지 않은 상태다. 이 구간에서 즉시 실패하면 application은 startup 직후 호출에서
설정이 옳은데도 no-target을 받는다. Remote Server에도 같게 적용한다.

```mermaid
sequenceDiagram
    participant Caller
    participant Index as Process Channel index
    participant Selector as Target selector
    participant Transport as Send route
    participant Target as Selected server

    Caller->>Index: ChannelName과 message 제출
    Index->>Index: 등록된 송신 경로 확인
    alt RouteMesh 경로
        Index->>Selector: 같은 ChannelName의 ready Server 후보 전달
        Selector->>Selector: weight 0과 drain 중인 target 제외
        Selector->>Transport: 선택한 target으로 message 제출
    else ClientServer 경로
        Index->>Transport: 채널의 DEALER에 message 제출(선택은 Core)
    end
    Transport-->>Index: Source-local queue 수락 완료
    Index-->>Caller: 반환 데이터 없이 정상 완료
    Transport->>Target: message 전달
```

위 다이어그램은 one-way send의 target 선택과 비동기 제출 경로를 보여준다. 완료 경계는
[Submit과 완료 §4](../01-execution/01-submit-and-completion.ko.md#4-one-way-submit--admission-경계)가 정의한다.
Framework는 선택한 RID 또는 server identity를 application 결과로 반환하지 않는다.

### 후보 목록과 선택 순서는 변경 시점에 미리 준비한다

이 절은 RouteMesh 경로의 후보 목록과 선택 순서에 적용한다.

- **후보 목록은 peer 상태가 바뀌는 시점에만 다시 만들고, 호출 경로는 읽기만 한다.** 호출마다
  전체 peer를 훑어 weight와 drain 조건을 확인하면 peer 수에 비례하는 비용이 모든 호출에
  발생하지만, peer 상태는 message 빈도보다 훨씬 드물게 바뀌기 때문이다. Peer 상태가 바뀌면
  새 후보 목록을 만들어 바꿔 끼우고, 그 사이에는 필터링이나 정렬을 다시 하지 않는다.

  **내부 확인 조건**: peer 상태가 바뀌지 않는 동안 호출 경로에서 후보 필터링이 다시 실행되지
  않는다.

- **선택 순서도 후보 목록이 바뀌는 시점에 미리 계산해 두고, 호출은 cursor만 옮긴다.** 위
  절차([가중 라운드로빈 선택 순서](#weighted-round-robin-selection-order))를 매 호출마다 그대로 수행하면
  후보 수 N에 비례하는 비용이 모든 send에 발생하기 때문이다. 절차가 결정적이므로 같은 누적값
  상태가 다시 나타나면 그 사이가 주기다. 후보 목록이 바뀐 시점부터 절차를 미리 돌리며 지나온
  누적값 상태를 기록하고, 이미 본 상태가 다시 나오면 거기까지가 한 바퀴다. 한 번만 지나가는
  도입부와 반복되는 주기를 나눠 저장하면, 이후 호출은 저장한 배열을 읽고 cursor를 증가시키는
  것만으로 끝나며 결과 순서는 절차를 매번 수행한 것과 완전히 같다.

  **내부 확인 조건**:
  - `weight 합 ÷ 최대공약수` 길이는 누적값이 전부 0인 상태에서만 주기라고 가정하면 안 된다 —
    후보가 바뀌면 남은 후보의 누적값이 보존되므로, 그 상태가 0에서 시작한 주기 위의 점이라는
    보장이 없다.
  - 시작 상태로 돌아오기를 기다리면 안 된다 — 도입부를 지나 주기에 들어가면 시작 상태는 다시
    나타나지 않는다.
  - 주기 탐색에는 걸음 수와 시간 두 상한을 둔다. 상한 안에 반복 상태를 찾지 못하면 절차를
    호출마다 수행하는 방식으로 되돌아간다. 탐색은 후보 목록이 바뀌는 경로에서 하며 send
    경로에서 하지 않는다.
  - 누적값 상태와 cursor 증가는 하나의 순서로 정렬한다. 후보 교체와 선택이 동시에 일어나면
    어느 상태를 기준으로 고른 것인지 정해지지 않기 때문이다. 단일 cursor를 여러 스레드가
    증가시키면 그 동기화 비용이 send 경로에 남으므로, channel별로 선택 경로를 하나만 두거나
    shard별 독립 상태를 사용한다. Shard별 독립 상태는 shard마다 결과 순서가 달라져 위 재현성
    계약을 만족하지 못하므로, channel별 단일 경로를 택한다.
  - 후보 배열·정렬·집합 생성은 호출 경로에 두지 않는다. 후보 목록과 선택 순서를 함께
    준비해 두고, 호출은 읽기만 한다.

### Target을 고르는 쪽은 경로마다 하나다

**Core에 있는 기능을 Framework가 다시 만들지 않는다.** 연결은 두 경로 모두 Core가 관리한다.

| 경로 | Target을 고르는 쪽 | 이유 |
|---|---|---|
| RouteMesh | Framework가 논리 node를 골라 NodeRid로 지정한다. | `ROUTER`는 지정한 RID로만 보내며 ChannelName을 알지 못한다. |
| ClientServer | Core의 `DEALER`가 고른다. | 채널마다 socket이 하나이고 어느 Server가 받아도 된다. |

`DEALER`를 쓰는 경로에서는 업무 message든 확인용 message든 특정 Server를 지정해 보내지 않는다.

- **Framework는 socket 하나에 속한 connection 집합을 Core 대신 관리하지 않는다.** Client의 Framework가
  후보 endpoint를 Core에 알리고 각 Server가 자기 weight를 Core에 설정하면, Core가 각 endpoint에 언제 연결할지,
  연결이 끊겼을 때 언제 다시 연결할지, 지금 있는 connection 중 어느 것으로 message를 보낼지를
  결정한다. 이 경계를 framework가 넘어서 대상까지 고르려 하면 연결 수명, 재연결 backoff, HWM과
  operation completion까지 함께 떠안는다. 후보마다 socket을 하나씩 만들어 framework가 고르는
  구조도 쓰지 않는다. Socket·fd·monitor 자원이 후보 수에 비례해 늘어나고, 고른 Server가 막혀도
  여유 있는 다른 Server로 넘어가지 못한다.
- **연결 순서로 Core의 선택을 유도할 수 없다.** 계산한 winner가 앞에 오도록 후보 목록을
  회전해도, 받는 쪽이 그 순서를 자기 집합에 넣는 순간 순서 정보는 사라진다. Core는 연결
  순서를 약속하지 않으므로, 이 방식으로는 선택 결과가 적용되지 않는다.

## 4. 등록되지 않은 ChannelName

같은 process에 여러 MeshName의 MeshNode와 ClientServer client가 있을 수 있다. 하지만 호출한
ChannelName이 등록되어 있지 않으면 다른 MeshNode나 ClientServer client를 검색하여 대신
보내지 않는다.

이 제한은 현재 ChannelName 호출의 자동 fallback에만 적용한다. Application은 등록되어 있는
다른 ChannelName으로 별도 호출을 시작하거나, MeshName과 target RID를 지정하여 새로운 Node
direct 호출을 시작할 수 있다. Framework는 실패한 원래 호출의 target이나 송신 경로를 이 새
호출로 바꾸지 않는다.

같은 ChannelName을 물리 송신 경로 둘 이상에 등록하는 것도 허용하지 않는다. 이 경우 host
startup이 실패한다.

## 5. 선택 뒤 자동 재전송하지 않는 이유

Framework가 target을 선택하고 request를 submit한 뒤 연결 종료나 timeout이 발생할 수 있다.
이 경우 request의 재제출 경계는
[Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

첫 target이 request를 이미 실행했지만 reply만 전달되지 않았을 수 있기 때문이다. 다른
target에 다시 보내면 같은 업무가 두 번 실행될 수 있다.

Application은 실패 결과를 받은 뒤 새 request를 명시적으로 시작할 수 있다. 새 request는
이전 request의 자동 재전송이 아니라 별도 operation이다. Application은 이전 target이 이미
업무를 실행했을 가능성을 고려하여 중복 실행을 처리해야 한다.

- **호출이 target을 직접 지정하면 framework는 다른 대상을 대신 고르지 않는다.** Node
  direct처럼 caller가 `MeshName`과 RID로 target을 직접 지정한 호출은 이름만 지정하는
  ChannelName select-one과 다르다 — select-one은 매번 후보를 만들어 하나를 고르지만
  ([§2](#2-target을-선택하는-방법--node-direct)), 직접 지정한 호출은 지정한 대상이 준비되지
  않아도 framework가 다른 후보로 옮기지 않는다. "대상을 바꾸지 않는다"와 "호출이 성공한다"는
  서로 다른 보장이다 — 대상을 바꾸지 않는 규칙은 지정한 대상이 준비되지 않았을 때의 실패
  확률을 줄이지 않으며, 그런 호출은 target 오류나 timeout으로 끝난다.

One-way send의 수락 시점과 request의 최종 완료 조건은
[비동기 실행 정책](../01-execution/01-submit-and-completion.ko.md)이 정의한다.

## 6. Handler를 찾고 실행하는 방법(namespace, context 정보)

Node direct와 ChannelName handler는 서로 다른
[handler namespace](../00-foundation/02-glossary.ko.md#handler-namespace)에 등록한다.

| Handler 종류 | Handler를 구분하는 값 | 실행하는 queue |
|---|---|---|
| Node direct | MeshName, message kind와 packet name을 함께 사용한다. | Object Client가 아닌 target MeshNode의 Node application queue에서 실행한다. |
| ChannelName | ChannelName, message kind와 packet name을 함께 사용한다. | 선택된 RouteMesh Server 또는 ClientServer server의 Channel application queue에서 실행한다. |

같은 handler 범위에서 [message kind](../00-foundation/02-glossary.ko.md#message-kind)와
[packet name](../00-foundation/02-glossary.ko.md#packet-name)이 모두 같은 handler를 두 번 등록하면
startup이 실패한다. 서로 다른 ChannelName이나 Node direct 범위에서는 같은 packet name을
사용할 수 있다.

다음 .NET interface 발췌는 두 handler 범위가 public API에서도 분리되어 있음을 보여준다.
`IZLinkRouteRequestHandler`는 Node direct request를 처리하고, `IZLinkRequestHandler`는
ChannelName request를 처리한다.

```csharp
public interface IZLinkRouteRequestHandler<in TRequest, TReply>
{
    ValueTask<TReply> HandleAsync(
        TRequest request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken);
}

public interface IZLinkRequestHandler<in TRequest, TResponse>
{
    ValueTask<TResponse> HandleAsync(
        TRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken);
}
```

Handler는 message kind와 packet name으로 찾는다. 아래 예제에서 `AddRouteRequestHandler`는
Node direct handler 범위에 등록하고, `AddRequestHandler`는 `"billing"` ChannelName의 request
handler 범위에 등록한다.

```csharp
var mesh = options.AddRouteMesh("service-mesh");

mesh.AddRouteRequestHandler<NodeBillingHandler, BillingRequest, BillingReply>(
    packetName: "billing.charge"); // 같은 packet name을 Node direct 범위에 등록한다.

mesh.Channel("billing")
    .Server()
    .AddRequestHandler<BillingHandler, BillingRequest, BillingReply>(
        packetName: "billing.charge"); // 같은 이름을 billing Channel 범위에 등록한다.
```

예를 들어 `billing.charge` request를 `"billing"` ChannelName으로 보내면 `BillingHandler`를
실행한다. 같은 packet name을 Node direct로 보내면 별도의 Node direct 범위에서 찾은
`NodeBillingHandler`를 실행한다.

위 코드는 계약을 읽기 쉽게 보여주는 .NET 표현이다. 정확한 전체 signature는
[.NET Channel 메시징 interface](../languages/dotnet/interfaces/04-channel-messaging.ko.md)와
[.NET configuration interface](../languages/dotnet/interfaces/03-configuration-topology.ko.md)가
정의한다.

### Handler context에 제공하는 정보

Channel handler와 filter context에는 다음 정보를 제공한다.

- ChannelName
- Message kind와 packet name
- Metadata
- Request correlation

ChannelName이 이미 송신 경로를 유일하게 결정하므로 Channel handler context에는 MeshName을
요구하지 않는다.

Node direct handler context에는 다음 물리 route 정보도 제공한다.

- MeshName
- Source node RID

RouteMesh 또는 ClientServer 종류, endpoint와 선택 결과처럼 handler가 업무 처리에 필요하지
않은 물리 정보는 monitoring에 남긴다.

### Spot과 Actor payload는 별도 target API를 사용한다

Node direct와, 주소와 상태를 가지며 실행 node가 바뀌어도 같은 global ID로 접근할 수 있는 논리
instance인 [Spot](../00-foundation/02-glossary.ko.md#spot)의 direct 호출, 그리고 Actor direct는
서로 다른 주소 지정 방식이며, handler도 서로 섞이지 않는다.

Node direct로 보낸 message는 지정한 MeshNode의 Node direct handler가 처리한다. Framework는
payload의 type이나 내용을 보고 이 message를 Spot 또는 Actor message로 바꾸지 않는다.
[Spot](../00-foundation/02-glossary.ko.md#spot)이나 Actor에 message를 보내려면 application이 처음부터
Spot을 식별하는 전역 논리 주소인 global [Spot ID](../00-foundation/02-glossary.ko.md#spot-id)
또는 ActorId를 지정하는 전용 API를 사용해야 한다.

Framework는 request의 reply route와 correlation을 보존한다. Application handler가 source
endpoint나 내부 route frame을 직접 만들지 않는다.

## 7. Classic fanout과의 경계(liveness beacon topic 예약)

[Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout)의 전달 대상·완료·연결 전후
보장은 [Interaction model §6](../00-foundation/04-interaction-model.ko.md#6-classic-fanout)이
정한다. Classic fanout은 RouteMesh ChannelName select-one이나 Spot Logical Multicast와 대상
집합을 공유하지 않는다. 이 절은 publisher 설정, HWM admission과 `NoDrop`의 경계, subscriber의
topic 등록, liveness beacon topic 예약만 정의한다.

**Publisher 설정은 channel의 fanout builder 한 곳이 정한다.** Fanout builder는 send timeout과
`NoDrop`을 host startup 전에 확정하며, runtime 중에는 바꾸지 않는다. Root나 MeshNode 설정으로
보충하거나 덮어쓰지 않는다. Publisher role이 없는 channel에 설정하면 startup이 실패한다. 그 밖의 publisher socket 설정은 다음과 같다.

- Send HWM은 Framework가 설정하지 않는다. Core의 값이 그대로 적용된다.
- Linger는 모든 publisher socket에서 0이다. Publish의 완료는 admission까지이므로 종료가 남은 송신을
  기다리지 않는다. 생성할 때 적용하고 종료할 때 다른 값으로 바꾸지 않는다.

자동 discovery로 만든 publisher와 수동으로 연결한 publisher는 같은 설정을 쓴다. Send timeout의 값
규칙과 완료 결과는 [Submit과 완료 §7](../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)이, 정확한 public 타입과 member
이름은 언어별 interface가 정한다.

Classic fanout의 기본 동작은 손실을 허용하는 전달이다. Subscriber의 수신이 늦어 publisher의
송신 queue가 HWM에 도달하면 그 subscriber에게 보내는 message를 버리고 publish는 성공으로
끝난다. 나머지 subscriber에 대한 전달은 영향을 받지 않는다. Publisher는 느린 subscriber 하나
때문에 멈추지 않는다.

`NoDrop`은 이 HWM admission 하나만 바꾼다. Subscriber role이나 개별 publish call에는 적용하지 않는다.
`true`이면, topic과 일치하는 subscriber pipe 가운데 하나라도 한 publish record를 받을 준비가
되지 않았을 때 publisher transport는 그 record를 어느 일치 pipe에도 제출하지 않는다. 모든
일치 pipe가 받을 수 있을 때만 record 전체를 제출한다. 따라서 느린 subscriber 하나가 publish
call의 완료를 늦출 수 있다. 이 설정을 생략하면 `false`다.

Publish의 대기·완료 계약과 연결 전·단절 중 event 처리 규칙은
[Interaction model §6](../00-foundation/04-interaction-model.ko.md#6-classic-fanout)을 따르고,
send timeout이 만료될 때의 오류는
[Framework 오류 모델 §4](../00-foundation/07-framework-error-model.ko.md#4-send-완료와-실패)를
따른다. `NoDrop`은 socket 단위 설정이므로 같은 PUB socket으로 보내는 liveness beacon에도
적용된다. 그 결과는 [Transport liveness](05-transport-liveness.ko.md)가 정한다.

`NoDrop`을 켜도 [Interaction model §6](../00-foundation/04-interaction-model.ko.md#6-classic-fanout)이
정한 전달 보장은 바뀌지 않는다. `NoDrop`은 HWM 때문에 일부 subscriber만 event를 잃는 동작을
막을 뿐이다.

Spot의 [Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast)는 PUB/SUB socket을 사용하지 않고
MeshNode 연결로 각 참여 node에 전달하므로 이 손실 규칙의 대상이 아니다.

### Subscriber가 받는 topic

Subscriber role은 시작 시점에 등록한 topic 집합으로 받을 record를 고른다. Builder의
`Subscribe(topic)`을 호출할 때마다 topic 하나가 이 집합에 더해진다. 같은 값을 두 번
등록해도 한 번 등록한 것과 같다. 수락된 등록이 하나도 없으면 빈 topic 하나를 등록한 것과
같다. 시작 뒤에는 이 집합을 바꿀 수 없다. 거부된 `Subscribe` 호출은 집합을 바꾸지 않는다.
Subscriber role이 없는 channel에 topic을 등록하면 startup이 실패한다. 정확한 public member
이름은 언어별 interface가 정의한다.

Record는 그 topic이 집합의 어느 한 값으로 시작할 때 subscriber에게 전달된다. Public topic은
Unicode scalar value의 sequence다. UTF-16 문자열의 unpaired surrogate와 유효한 UTF-8이 아닌
byte 열은 publish와 `Subscribe`에서 호출 인자 오류다. 비교는 이 sequence의 UTF-8 encoding byte를
normalization 없이 그대로 견준다. 빈 topic은 모든 record와 일치한다. 예를 들어 `order`를 등록한 subscriber는
`order`, `order.created`, `orders`를 받고 `payment`는 받지 않는다.

Subscriber의 집합과 일치하는 record만 그 subscriber pipe의 대상이 되며, `NoDrop`과 HWM
계산에서 일치 pipe를 정할 때도 같은 집합을 사용한다. Subscription은 전달
여부만 정한다. 전달된 event의 handler 선택은 [Interaction model §6](../00-foundation/04-interaction-model.ko.md#6-classic-fanout)이 정한다.

Framework는 application이 등록한 집합에 아래 liveness beacon topic을 항상 더한다. 따라서
application topic을 제한해도 beacon은 계속 도착하며,
[Transport liveness](05-transport-liveness.ko.md)의 연결 상태 판정은 subscription 설정과
무관하게 같다.

### Framework의 연결 상태 확인용 topic은 사용할 수 없다

Framework는 Classic fanout 연결에서 publisher가 보내는 신호를 subscriber가 정해진 시간
안에 계속 받고 있는지 확인한다. 이처럼 연결 상대의 신호가 계속 도착하는지 확인하는 것을
liveness 확인이라 한다.

Publisher는 application event가 없어도 연결 상태를 확인할 수 있도록 내부 신호를 주기적으로
보낸다. 이 신호를 liveness beacon이라 하며, topic으로 다섯 byte `01 5A 4C 46 31`을 사용한다.

Application은 public publish API와 `Subscribe`에서 이 값으로 시작하는
[topic](../00-foundation/02-glossary.ko.md#topic)을 사용할 수 없다. Subscriber가 beacon을 받기 위해
이 값을 등록하므로, 이 값으로 시작하는 application topic은 subscription 설정과 무관하게 모든
subscriber에게 도착하기 때문이다. 이런 값을 지정하면 호출 시점에 호출 인자 오류가 발생하며, transport를 시작하거나 topic 집합을
바꾸지 않는다.

다음처럼 이 값으로 시작하지 않는 topic은 사용할 수 있다.

```text
01 5A 4C 46 31       사용 불가: beacon topic과 같다.
01 5A 4C 46 31 00    사용 불가: beacon topic으로 시작한다.
01 5A 4C 46          사용 가능: 더 짧아서 beacon topic으로 시작하지 않는다.
01 5A 4C 46 32       사용 가능: 마지막 byte가 다르다.
```

Subscriber는 이 topic의 신호를 application event로 처리하지 않는다. Framework가 연결 상태를
확인하는 데만 사용하므로 등록된 fanout handler를 실행하지 않으며, application message의
전달 흐름을 기록하는 message-flow 관측에도 게시하지 않는다. 이
[liveness beacon](../00-foundation/02-glossary.ko.md#liveness와-liveness-beacon)의 byte 형식과 연결이
끊어졌다고 판단하는 시간 기준은 [Transport liveness](05-transport-liveness.ko.md)가 정의한다.

Spot의 Channel 범위 [Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast)와 그 publish
완료 계약은
[Spot 메시징 「4. Channel 범위 Logical Multicast」](../03-spot-actor/02-spot-messaging.ko.md#4-channel-범위-logical-multicast)가
소유한다.

### Classic fanout의 interface와 사용 예

Classic fanout은 ChannelName request처럼 Server 하나를 선택하지 않는다. Publisher에
연결되어 있고 해당 topic을 구독할 준비가 된 subscriber들에게 event를 전달한다. Subscriber마다
등록된 typed fanout handler가 event를 처리한다.

다음 .NET interface 발췌에서 `Publish`는 전용 `IZLinkFanoutPublishCall`을 반환한다. 이
call의 `Async`는 local publisher transport가 event를 받아들일 때까지 기다리며, subscriber
handler의 실행 완료를 기다리지 않는다. 정상 완료에는 public 결과값이 없다.

```csharp
public interface IZLinkFanoutClient
{
    IZLinkFanoutPublishCall Publish<TEvent>(
        string channelName,
        TEvent message);

    IZLinkFanoutPublishCall Publish<TEvent>(
        string channelName,
        string topic,
        TEvent message);
}

public interface IZLinkFanoutPublishCall
{
    ValueTask Async(
        CancellationToken cancellationToken = default);
}

public interface IZLinkFanoutHandler<in TEvent>
{
    ValueTask HandleAsync(
        TEvent message,
        ZLinkPublishMessageContext context,
        CancellationToken cancellationToken);
}
```

다음 예제는 `"system-events"` fanout channel을 만들고, publisher가 보낸 `SystemNotice`를
subscriber의 `SystemNoticeHandler`에서 처리하는 흐름을 보여준다.

```csharp
var fanout = options.AddFanoutChannel("system-events");

fanout.EnablePublisher(); // 이 process에서 event를 발행할 PUB listener를 연다.

fanout
    .EnableSubscriber()
    .Subscribe("system.notice") // 이 값으로 시작하는 topic만 받는다. 생략하면 모든 topic을 받는다.
    .AddHandler<SystemNoticeHandler, SystemNotice>(
        packetName: "system.notice"); // 받은 event를 처리할 typed handler를 등록한다.

await fanoutClient
    .Publish("system-events", new SystemNotice("점검 시작"))
    .Async(cancellationToken); // subscriber 완료가 아니라 local 송신 수락을 기다린다.
```

Topic을 직접 지정해야 하면 `Publish(channelName, topic, message)` overload를 사용한다.
생략하면 Framework가 event의 packet name을 topic으로 사용한다. 위 interface에는 metadata
setter가 없다. 따라서 이 문서의 Node direct·ChannelName application metadata 계약을
Classic fanout publish에 적용하지 않는다.

정확한 전체 signature는
[.NET Channel 메시징 interface](../languages/dotnet/interfaces/04-channel-messaging.ko.md)와
[.NET configuration interface](../languages/dotnet/interfaces/03-configuration-topology.ko.md)가
정의한다.

## 8. 실패와 종료

| 조건 | 결과 |
|---|---|
| Node direct target이 같은 MeshName의 member가 아니다. | Target을 찾을 수 없다는 오류로 끝난다. |
| Node direct target의 Object role이 `Client`다. | Application target이 아니므로 `NotFound`로 끝낸다. Client pair connection을 만들지 않는다. |
| ChannelName이 현재 process에 등록되지 않았다. | `NotFound`로 끝나며 다른 송신 경로로 보내지 않는다. |
| ChannelName의 선택 가능한 target이 없다. | [Framework API의 Channel 선택 결과](../00-foundation/06-framework-api.ko.md#channel-selection-result)를 따른다. |
| 알려진 target의 연결이 제한 시간까지 ready가 되지 않는다. | Route 연결 오류 또는 timeout으로 끝난다. |
| Request handler를 찾지 못하거나 payload를 해석하지 못했다. | [Reply 경로가 남아 있으면](#reply-route-remains) error reply로 완료한다. |
| One-way handler를 찾지 못하거나 payload를 해석하지 못했다. | Message를 handler에 전달하지 않고 runtime 관측 정보에 기록한다. |
| Host가 새로운 submit을 받지 않는다. | 해당 언어의 shutdown 오류로 실패한다. |

<a id="reply-route-remains"></a>수신한 message가 reply token을 가진 request이고, envelope header를
[`ChannelHeader`로 parse할 수 있으며](03-client-server-channel.ko.md#envelope-header-grammar), `correlation_id`가
[Request 연결과 업무 흐름 식별 §3](../06-observability/04-flow-correlation.ko.md#3-형식과-소유권)의 형식에 맞는
문자열이면 reply 경로가 남아 있다. 이때 다른 header field가 잘못되었으면 error reply로 완료한다. 이 조건을
충족하지 못하면 reply를 만들지 않고 runtime 관측 정보에 실패를 한 번 기록한다.

ChannelName 호출은 RouteMesh에서는 Framework가, ClientServer에서는 Core가 Server 하나를 선택한다. 기존 작업을 마치며 새 작업
수락을 중단하는 drain 상태의 member는 이 선택 후보에서 제외하므로 새로운 ChannelName
message를 보내지 않는다.

Node direct는 caller가 target RID를 직접 지정하므로 동작이 다르다. 지정한 node가 drain
상태여도 Framework가 다른 RID로 바꾸지 않는다. 이 호출의 성공 여부는 지정한 node의 연결과
수락 상태에 따라 결정된다.

ClientServer는 별도 client transport를 사용하므로, server가 보낸 message 가운데 reply가 아닌 것은
`ProtocolError`로 기록하고 application handler에 전달하지 않는다.

각 service runtime은 transport 전용 오류를 공통 Framework 결과로 변환한다. Transport
library의 내부 result를 public call에 직접 노출하지 않는다.

전체 종료 순서는 [Graceful drain](../05-location-relocation/05-host-relocation-flow.ko.md)이 정의한다.

## 9. Metadata와 관측

### Application metadata를 message와 함께 전달한다

Application metadata는 업무 payload와 별도로 보내는 작은 key-value 정보다. Node direct와
ChannelName의 send/request call에서 metadata를 설정하면 Framework가 선택한 target의
handler context에 변경할 수 없는
[metadata snapshot](../00-foundation/02-glossary.ko.md#metadata-snapshot)으로 제공한다. RouteMesh와
ClientServer 중 어느 송신 경로를 사용하더라도 이 규칙은 같다.

다음 .NET interface 발췌처럼 send와 request call은 공통 metadata 설정 interface를 사용한다.
한 쌍을 직접 설정하거나 이미 만든 metadata 묶음을 전달할 수 있다.

```csharp
public interface IZLinkMetadataCall<TSelf>
{
    TSelf Metadata(string key, string value);
    TSelf Metadata(ZLinkMessageMetadata metadata);
}

public interface IZLinkSendCall : IZLinkMetadataCall<IZLinkSendCall>
{
    ValueTask Async(
        CancellationToken cancellationToken = default);
}

public interface IZLinkRequestCall : IZLinkMetadataCall<IZLinkRequestCall>
{
    ValueTask<TReply> Async<TReply>(
        CancellationToken cancellationToken = default);
}
```

다음 예제는 Channel request에 tenant와 locale을 함께 보내고, 선택된 Server의 handler가 이를
읽는 방법을 보여준다. Node direct도 같은 `Metadata(...)` 호출을 사용한다.

```csharp
var reply = await routeClient
    .RequestToChannel("billing", new BillingRequest(orderId))
    .Metadata("tenant-id", "tenant-42") // 업무 payload와 별도로 tenant를 전달한다.
    .Metadata("locale", "ko-KR")        // 같은 call에 필요한 metadata를 더한다.
    .Async<BillingReply>(cancellationToken);

public sealed class BillingHandler
    : IZLinkRequestHandler<BillingRequest, BillingReply>
{
    public ValueTask<BillingReply> HandleAsync(
        BillingRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken)
    {
        var tenantId = context.Metadata.Find("tenant-id");
        // 선택된 Server는 변경할 수 없는 metadata snapshot에서 값을 읽는다.
        return HandleBillingAsync(tenantId, request, cancellationToken);
    }
}
```

Metadata의 공개 계약은 다음과 같다.

| 항목 | 계약 |
|---|---|
| Key와 value | UTF-8이며 NUL을 포함하지 않는다. Key는 비어 있지 않다. |
| 전체 크기 | Encoding된 key, value와 구조 overhead를 모두 합쳐 최대 1024 bytes다. Encoding은 [ClientServer §5.3](03-client-server-channel.ko.md#53-application-record-계약)이 정한다. |
| 같은 key를 여러 번 설정 | 마지막 값이 전송된다. |
| Handler에서 읽기 | 변경할 수 없는 snapshot으로 제공하며 handler turn이 끝난 뒤 보관하려면 application이 복사한다. |
| 잘못된 metadata | Handler를 실행하지 않고 protocol 오류로 처리한다. |
| Reply | Request metadata를 자동으로 복사하지 않으며 일반 reply에는 metadata setter가 없다. |

Handler가 다른 node나 Channel로 새 request를 시작해도 현재 request의 metadata를 자동으로
복사하지 않는다. 이어서 전달할 값은 application이 새 call에 명시적으로 설정해야 한다.
Trace 상관관계처럼 Framework가 자동 전파하는 정보는 application metadata와 별도인 Framework
field다.

Metadata는 message와 논리적으로 함께 전달되지만, packet 내부의 frame 배치와 encoding
방식은 공개 계약이 아니다. Application은 metadata frame을 직접 만들거나 해석하지 않는다.
세부 ownership과 전달 규칙은 [메시지 모델](../00-foundation/05-message-model.ko.md)이 정의한다.

정확한 .NET signature는
[.NET common runtime interface](../languages/dotnet/interfaces/01-common-runtime.ko.md)와
[.NET configuration interface](../languages/dotnet/interfaces/03-configuration-topology.ko.md)가
정의한다.

### 관측 정보

관측 정보는 다음 값을 구분해야 한다.

| 항목 | 의미 |
|---|---|
| ChannelName | 어떤 논리 Channel 호출인지 나타낸다. |
| 송신 경로 종류 | RouteMesh와 ClientServer 중 어떤 경로를 사용했는지 나타낸다. |
| MeshName | RouteMesh 경로를 사용한 경우의 물리 mesh를 나타낸다. |
| Source와 target RID 또는 [server identity](../00-foundation/02-glossary.ko.md#server-identity) | 실제 message가 이동한 node를 식별한다. ClientServer에서는 Core가 Server를 고르므로 client의 송신 기록에는 target이 없고, 받은 Server의 기록이 server identity를 남긴다. 두 기록은 `flow_id`와 `correlation_id`로 잇는다. |
| 선택 결과와 송신 경로 수락 여부 | Target 선택과 source-local queue의 admission을 구분해 관측한다. |
| Handler 전달 결과 | Target queue와 handler에 전달한 결과를 나타낸다. |
| Drain state | Target이 새로운 선택에서 제외된 이유를 나타낸다. |

이 물리 식별자를 Channel handler context에 추가하지 않는다. Packet payload나 값의 종류가
지나치게 많은 업무 식별자를 metric label로 사용하지 않는다.

## 10. 검증 요구

공개 표면(`SendToNode`·`RequestToNode`·`SendToChannel`·`RequestToChannel` call, handler
context, 반환되는 성공·실패 결과, public publish API)만으로 다음을 확인한다. 각 항목은
contract test 하나로 이어진다.

**Target 선택**

- Node direct message가 caller가 지정한 RID 이외의 node로 전달되지 않는다.
- ChannelName은 현재 process에 등록된 송신 경로 하나만 선택한다.
- 등록되지 않은 ChannelName을 다른 경로로 자동 전달하지 않는다.
- ChannelName select-one은 weight, ready와 drain 상태를 모두 반영한다.
- RouteMesh의 Node direct와 ChannelName은 같은 MeshNode ROUTER를 사용한다.
- ClientServer Channel은 별도 client transport를 사용하고, 선택은 [ClientServer §9](03-client-server-channel.ko.md#9-검증-요구)로 확인한다.
- 서로 다른 MeshName의 target과 handler 범위가 섞이지 않는다.
- RouteMesh에서 weight가 같은 후보들은 연속 호출에서 번갈아 선택된다.
- Weight가 `100`과 `300`인 두 후보에 네 번 연속 호출하면 `B, A, B, B` 순서로 선택된다(후보
  식별자가 더 작은 쪽이 A일 때).
- 같은 후보 목록과 같은 선택기 상태에서는 항상 같은 순서가 나온다.
- Weight가 `100`과 `300`인 두 후보의 장기 선택 비율이 약 `1:3`에 수렴한다.

**완료와 재전송**

- Request 실패 뒤 다른 Channel member로 자동 재전송하지 않는다.
- Reply는 원래 request를 한 번만 완료하고 새 application packet으로 다시 전달하지 않는다.

**Handler와 payload 경계**

- Node direct payload가 Spot callback이나 Actor handler에 들어가지 않는다.

**Fanout subscription**

- `Subscribe`를 호출하지 않은 subscriber는 모든 topic의 event를 받는다.
- `order`를 등록한 subscriber는 `order.created`를 받고 `payment`를 받지 않는다.
- 서로 다른 topic 여러 개를 등록한 subscriber는 그 합집합을 받고, 같은 topic의 중복 등록은
  수신 결과를 바꾸지 않는다.
- Application topic을 제한한 subscriber도 liveness beacon을 계속 받아 ready 상태를 유지한다.

**Fanout liveness 경계**

- Liveness beacon topic으로 시작하는 topic을 public publish와 `Subscribe`가 거부한다.
- Liveness beacon을 application handler에 전달하지 않는다.
- Classic fanout의 전용 publish call에는 application metadata setter를 제공하지 않는다.

**Metadata**

- Node direct와 ChannelName call에 설정한 metadata를 선택된 target의 handler context에서
  변경할 수 없는 [snapshot](../00-foundation/02-glossary.ko.md#snapshot)으로 읽을 수 있다.
- 같은 metadata key를 여러 번 설정하면 마지막 값이 적용되고, 전체 크기와 잘못된 입력을
  메시지 모델 계약대로 처리한다.
- Request metadata를 reply나 handler가 새로 시작한 request에 자동 복사하지 않는다.

---

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 01. RouteMesh topology](01-channel-topology.ko.md) · [다음: 03. ClientServer Channel](03-client-server-channel.ko.md)
