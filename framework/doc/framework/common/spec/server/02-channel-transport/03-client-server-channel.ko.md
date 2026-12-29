---
title: "ClientServer Channel"
---

# ClientServer Channel

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 02. Channel 메시징](02-channel-messaging.ko.md) · [다음: 04. Network listener identity](04-network-listener-identity.ko.md)

> [ClientServer Channel](../00-foundation/02-glossary.ko.md#clientserver-channel)은 Client가 send나 request를 시작하고 Server가 handler를 실행하여
> request에 reply하는 단방향 service 경계다. 이 문서는 role 등록, endpoint
> 발견, weight 기반 target 선택, drain과 재시작 계약을 정의한다.

## 1. ClientServer Channel 개요

| Role | 시작할 수 있는 업무 호출 | 받은 message 처리 |
|---|---|---|
| `Client` | [Ready](../00-foundation/02-glossary.ko.md#ready)(초기화와 discovery 기록이 끝나 application message를 받을 수 있는 상태)인 server 하나를 선택하여 send 또는 request를 시작한다. | Client request 없이 Server가 먼저 보낸 message는 받지 않는다. Client가 시작한 request와 일치하는 reply만 그 request의 결과로 받는다. |
| `Server` | 연결된 Client를 대상으로 새로운 업무 send나 request를 시작할 수 없다. | Client가 보낸 send와 request의 handler를 실행한다. Request handler는 받은 reply token으로 응답한다. |

즉, ClientServer Channel에서 Server가 Client에게 보낼 수 있는 것은 Client가 먼저
시작한 request의 reply뿐이다. Server가 먼저 알림이나 event를 보내야 한다면
ClientServer connection을 사용하는 것이 아니라 별도로 등록한 RouteMesh를 통해
호출해야 한다.

[ClientServer Channel](../00-foundation/02-glossary.ko.md#clientserver-channel)은
[RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)의 option이 아니다. 다음 기능을 제공하지
않는다.

- 여러 [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)(RouteMesh에 참여해 message를 주고받는 runtime node) 사이의 [Node direct](../00-foundation/02-glossary.ko.md#node-direct)(caller가 MeshName과 target RID를 함께 지정해 특정 MeshNode로 message를 보내는 방식)
- Spot과 Actor 메시징
- [Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast)(ChannelName과 topic으로 같은 Channel의 여러 Spot에 message 하나를 전달하는 방식)
- 다른 RouteMesh를 대신 연결하거나 message를 중계하는 기능

이 제한은 ClientServer transport가 위 기능을 자동으로 대신하지 않는다는 뜻이다.
같은 process의 application은 message를 보낼 Channel 범위를 식별하는 이름인
[ChannelName](../00-foundation/02-glossary.ko.md#channelname)을 서로 다르게 지정하여 ClientServer와 RouteMesh를
각각 등록하고 두 송신 경로에서 별도 호출을 시작할 수 있다. ClientServer handler도
application 판단에 따라 등록된 RouteMesh, 다른 ClientServer Channel, [Spot](../00-foundation/02-glossary.ko.md#spot) 또는
Actor를 대상으로 새로운 호출을 시작할 수 있다. 이 호출은 ClientServer가 message를
자동 중계한 것이 아니라 application이 선택한 별도 operation이다.

Channel caller가 지정하는 논리 주소와 호출 완료 의미는
[Channel 메시징](02-channel-messaging.ko.md)이 정의한다.

이 문서의 C# 코드는 공통 계약이 .NET public API에서 어떻게 나타나는지 보여주는
참고 자료다. 다른 언어에 같은 signature를 요구하지 않는다. 정확한 .NET signature는
[.NET topology 공개 인터페이스](../languages/dotnet/interfaces/03-configuration-topology.ko.md)와
[.NET Channel 메시징 공개 인터페이스](../languages/dotnet/interfaces/04-channel-messaging.ko.md)가
정의한다.

## 2. Client와 Server role 등록

한 process는 동일한 ClientServer `ChannelName`에 `Client`, `Server` 또는 두 역할을
함께 등록할 수 있다. Registration key는 `(ChannelName, Role)`이며 `Client`와
`Server`는 역할별로 최대 한 번만 등록한다.

ClientServer send와 request는 local process에 해당 `ChannelName`의 Client role이
등록되어 있을 때만 시작할 수 있다. ChannelName과 Server role이 존재하더라도 Client
role이 없으면 local handler를 직접 호출하지 않고 `NotConfigured`인 Framework error로
끝난다. Target 선택과 대기의 결과는 [Framework API의 Channel 선택 결과](../00-foundation/06-framework-api.ko.md#channel-selection-result)를 따른다.

```csharp
public interface IZLinkFrameworkOptions
{
    // 한 ChannelName의 Client와 Server role을 구성한다.
    IZLinkClientServerChannelRoleBuilder AddClientServerChannel(
        string channelName);
}

public interface IZLinkClientServerChannelRoleBuilder
{
    // 업무 send와 request를 시작하는 role을 선택한다.
    IZLinkClientServerChannelClientBuilder Client();

    // Client message를 처리하고 request에 reply하는 role을 선택한다.
    IZLinkClientServerChannelServerBuilder Server();
}
```

다음 코드는 같은 process에 동일한 `ChannelName`의 두 역할을 함께 등록하는 경우를
보여준다. 같은 builder에서 역할별 설정을 각각 시작하며, 두 등록은 하나의
ClientServer topology로 합쳐진다.

```csharp
var billing = options.AddClientServerChannel("billing");

var client = billing.Client(); // billing 호출을 시작하는 역할을 한 번 등록한다.

var server = billing
    .Server()                   // 같은 process에 Server 역할도 한 번 등록한다.
    .Listen()
    .SetAdvertiseHost("billing-1")
    .SetWeight(100)
    .AddRequestHandler<ChargeHandler, Charge, ChargeResult>();
```

Client의 endpoint와 Server의 listener·handler 설정은 [§3](#3-server-endpoint를-찾고-ready로-만드는-방법)과
[§4](#4-weight와-target-선택)에서 설명한다.

Server가 받은 request의 reply는 Server가 새 업무 호출을 시작하는 것이 아니다.
Client가 시작한 같은 request를 완료하는 반대 방향 transport message다.

Request와 reply를 잇는 일은 Core가 한다. 기다리는 request가 없는 reply는 Core가 폐기한다.
Server가 reply가 아닌 message를 보내면 Client는 application handler를 실행하지 않고 protocol
오류로 기록한다.

같은 `ChannelName`의 Server는 여러 process에 등록할 수 있다. 같은 process에서
동일한 ClientServer `ChannelName`의 `Client`와 `Server`를 각각 한 번 등록하면
정상이며 하나의 topology로 합친다. 다음 중복은 startup configuration error다.

- 동일한 ClientServer `ChannelName`에 `Client` 역할을 두 번 등록
- 동일한 ClientServer `ChannelName`에 `Server` 역할을 두 번 등록
- 동일한 `ChannelName`을 RouteMesh와 ClientServer에 동시 등록

서로 다른 ClientServer `ChannelName`은 같은 process에 여러 개 등록할 수 있다.
RouteMesh와 fanout 사이에 이미 정의된 `ChannelName` 충돌 규칙은 바뀌지 않는다.

## 3. Server endpoint를 찾고 ready로 만드는 방법

Client는 다음 source 중 하나 이상에서 Server endpoint를 얻는다.

| 발견 방식 | Endpoint source | [Location Store](../00-foundation/02-glossary.ko.md#location-store)(각 Spot·descriptor의 현재 상태를 여러 node가 함께 확인하도록 보관하는 저장소) |
|---|---|---|
| Manual | Application이 `Connect(endpoint)`로 등록한다. | Manual endpoint만 사용하면 필요하지 않다. |
| Automatic | 같은 [ChannelName](../00-foundation/02-glossary.ko.md#channelname)의 ClientServer Server descriptor를 조회한다. | Location Store가 필요하다. |

Manual과 automatic source가 같은 endpoint를 가리키면 Framework는 연결 하나로 합친다.

**Client는 ChannelName마다 `DEALER` socket 하나를 두고, 찾은 모든 Server의 `ROUTER` endpoint에
연결한다.** Server 하나를 고르는 일, 보낼 수 있는 Server를 기다리는 일, 막힌 Server를 건너뛰는
일은 Core의 `DEALER`가 한다. Framework는 Server 후보 목록이나 선택 순서를 따로 두지 않고,
특정 Server를 지정해 message를 보내지 않는다.

Endpoint 발견부터 target 선택까지는 Client, discovery source(manual 설정 또는
automatic descriptor)와 Server 세 주체가 순서대로 관여한다.

```mermaid
sequenceDiagram
    participant Client as Client role
    participant Discovery as Discovery source<br/>(manual 설정 또는 automatic descriptor)
    participant Server as Server role

    Client->>Discovery: endpoint 조회(manual Connect 또는 automatic 조회)
    Discovery-->>Client: endpoint
    Client->>Server: 채널의 DEALER가 endpoint에 연결(Client만 connection 시작)
    Server-->>Client: 연결 완료와 weight 통지(Core)
    Note over Client: Core가 연결되고 weight>0인 Server 가운데 하나를 고름
    Client->>Server: send 또는 request
```

이 흐름에서 discovery는 연결할 endpoint를 줄 뿐이다. Core가 연결을 마쳐야
[ready target](../00-foundation/02-glossary.ko.md#ready-target)이
된다([§3.2](#32-server-descriptor를-찾은-것만으로-ready가-되지는-않는다)).
Ready target 가운데 실제로 호출을 받는 Server 하나를 고르는 weight 규칙은
[§4](#4-weight와-target-선택)가 정의한다.

### 3.1 Client만 Server로 connection을 시작한다

Manual과 automatic discovery 모두 Client가 Server endpoint로 connection을 시작한다.
Server는 Client endpoint를 찾거나 Client를 향한 outbound connection을 시작하지 않는다.

[Automatic discovery](../00-foundation/02-glossary.ko.md#automatic-discovery)에서는 같은 ChannelName의 유효한 Server [descriptor](../00-foundation/02-glossary.ko.md#descriptor)가
가리키는 endpoint마다 채널의 `DEALER`를 한 번 연결한다. 연결은 정규화한 endpoint로만 구분한다.
Manual과 automatic 또는 이전 descriptor와 새 descriptor가 같은 endpoint를 가리켜도 연결은 하나다. Core는 같은
endpoint에 대한 두 번째 연결을 별도 연결로 다루므로, 둘을 따로 맺으면 한 Server가 두 후보로 세어지고 RID가 같은 두
연결 가운데 하나만 그 RID의 연결로 선택된다. 선택되지 않은 연결로 보낸 message는 Server가 처리하지 않는다.

정규화는 앞뒤 공백을 없애고 scheme과 host를 소문자로, IPv6 host를 대괄호 표기로, port를 앞의 0이 없는 십진수로
바꾸고 경로 끝의 `/`를 없애는 것까지다. IPv6 zone ID는 그대로 두고, `ipc`는 scheme과 공백만 바꾼다. 이름을 주소로
풀지 않으므로 `localhost`와 `127.0.0.1`은 서로 다른 endpoint다.

예외는 같은 process에 등록한 Server 하나뿐이다. 그 Server가 wildcard나 loopback 주소에서 받고, manual endpoint의
port가 그 listener의 port와 같으며 host가 loopback 표기(`localhost`, `127.0.0.0/8`, `::1`)이면 그 Server의 endpoint로
본다. 숫자 주소는 listener와 같은 주소 계열(IPv4나 IPv6)일 때만 그렇게 본다. 이렇게 합친 연결에는 manual endpoint에
적은 주소를 쓴다. 게시한 주소는 이 host 안에서 닿지 않을 수 있기 때문이다. 합치지 않으면 위와 같이 한 Server에 연결이 둘 생긴다.

- **Descriptor가 사라지면 그 endpoint의 연결을 끊는다.** 그 연결로 나간 request는 [§7](#7-server-재시작)대로 끝난다.
- **Draining으로 표시된 descriptor의 연결은 끊지 않는다.** 이미 보낸 request의 reply를 받아야 하기 때문이다.
- **같은 RID의 Client가 다시 연결하면 새 연결이 옛 연결을 이어받는다.** Server는 옛 연결을 아직 정리하지 못했어도 새
  연결을 거절하지 않는다. Server의 `ROUTER`는 manual과 automatic discovery 모두 Core의
  [`ZLINK_RID_DUPLICATE_HANDOVER`](../../../../../../../core/doc/spec/core/socket/README.ko.md#rid-중복-정책)를 쓴다.
  옛 연결에서 reply를 기다리던 request는 새 연결로 넘어가지 않고 [§7](#7-server-재시작)대로 끝난다.

따라서 ClientServer Channel은 연결 방향이 정해진 비대칭 topology다. RouteMesh처럼 두
[MeshNode](../00-foundation/02-glossary.ko.md#meshnode)의 RID를 비교하여 어느 쪽이 connection을 시작할지 정하지 않는다.

```csharp
public interface IZLinkClientServerChannelClientBuilder
{
    // Manual endpoint를 추가한다. 생략하면 automatic discovery를 사용할 수 있다.
    IZLinkClientServerChannelClientBuilder Connect(string endpoint);
}

public interface IZLinkClientServerChannelServerBuilder
{
    // Port 0은 automatic discovery에서 실제 bound port를 게시하게 한다.
    IZLinkClientServerChannelServerBuilder Listen(int port = 0);
    IZLinkClientServerChannelServerBuilder SetBindHost(string bindHost);
    IZLinkClientServerChannelServerBuilder SetAdvertiseHost(
        string advertiseHost);

    // 0이면 새로운 Client 호출의 선택 대상에서 제외한다.
    IZLinkClientServerChannelServerBuilder SetWeight(int weight);

    IZLinkClientServerChannelServerBuilder
        AddSendHandler<THandler, TMessage>(
            string? packetName = null)
        where THandler : class, IZLinkSendHandler<TMessage>;

    IZLinkClientServerChannelServerBuilder
        AddRequestHandler<THandler, TRequest, TReply>(
            string? packetName = null)
        where THandler : class, IZLinkRequestHandler<TRequest, TReply>;
}
```

다음 예시는 manual Client와 automatic discovery Server를 서로 다른 process에
구성한다.

```csharp
clientOptions
    .AddClientServerChannel("billing")
    .Client()
    .Connect("tcp://billing-1:7200"); // Manual server endpoint를 직접 등록한다.

serverOptions
    .AddClientServerChannel("billing")
    .Server()
    .Listen()                        // Port 0으로 bind한 뒤 실제 port를 게시한다.
    .SetAdvertiseHost("billing-2")
    .SetWeight(100)                  // 새 billing 호출의 선택 대상이 된다.
    .AddRequestHandler<ChargeHandler, Charge, ChargeResult>(); // request handler 등록
```

### 3.2 Server descriptor를 찾은 것만으로 ready가 되지는 않는다

Automatic discovery Server는 다음 정보를 담은 ClientServer 전용
[ClientServer Server descriptor](../00-foundation/02-glossary.ko.md#clientserver-server-descriptor)와
owner lease를 게시한다. [Owner](../00-foundation/02-glossary.ko.md#owner) lease는 이 Server가 ClientServer Server descriptor를
계속 사용할 권한이 있음을 정해진 시간마다 갱신하여 증명하는 정보다.

- ChannelName
- Server identity와 lifecycle generation
- Endpoint
- Weight와 drain state. Drain state는 안전한 종료나 대상 제외를 준비하면서 새
  호출의 선택을 중단하고 이미 받은 호출만 마무리하는 상태를 나타낸다.
- [Descriptor revision](../00-foundation/02-glossary.ko.md#descriptor-revision)(같은 lifecycle 안에서 weight나
  drain state처럼 바뀔 수 있는 descriptor 정보의 version을 나타내는 증가하는 번호)

Client는 같은 ChannelName의 유효한 ClientServer Server descriptor만 사용한다. 이 정보에서 endpoint를
찾아 연결한다. Ready 판정은 [Transport liveness §5](05-transport-liveness.ko.md#5-ready와-장애-판정)가 정하며, 새 호출이
갈 수 있는지는 weight까지 본다([§4](#4-weight와-target-선택)).

Client와 Server는 연결을 맺은 뒤 확인용 message를 주고받지 않는다. 업무 message는 같은 ChannelName의
Server라면 어느 것이 받아도 되므로, Client가 상대의 identity나 generation을 확인할 이유가 없다.

ClientServer Server descriptor에는 다음 정보를 넣지 않는다.

- MeshName이나 RouteMesh membership
- Spot 또는 Actor location
- MeshNode peer 연결을 받아들일지 판단하는 정보

MeshNode descriptor를 ClientServer discovery에 사용하거나 ClientServer Server
descriptor를 RouteMesh peer 연결에 사용하지 않는다.

### 3.3 Location Store가 필요한 시점

[Manual endpoint](../00-foundation/02-glossary.ko.md#manual-endpoint)만 사용하면 Location Store가 없어도 된다. Automatic discovery를
활성화했는데 Location Store가 없으면 Server listener를 bind하기 전에 startup이
실패한다.

Manual connection은 descriptor를 사용하지 않는다. Server의 weight와 drain은 Core가 연결로 전달하므로
([§4.2](#42-실행-중-target-선택-정보가-바뀌는-경우)) manual과 automatic이 같은 방법으로 안다.

<a id="wrong-channel"></a>
### 3.4 다른 채널의 message가 왔을 때

Endpoint를 잘못 설정하면 다른 ChannelName의 Server에 연결될 수 있다. Core는 주소대로 연결할 뿐
그 연결이 의도한 것인지 알 수 없다. **판정은 받은 Server의 Framework가 한다.** 업무 message마다
[`ChannelHeader`](#53-application-record-계약)에 ChannelName이 있으므로, Server는 자기 ChannelName과
다르면 handler를 실행하지 않고 다음과 같이 처리한다.

- Request는 `ProtocolError`인 error reply로 끝낸다.
- One-way send는 버린다. 보낸 쪽의 호출은 이미 정상으로 끝났을 수 있다.
- **Message마다 오류 로그를 남긴다.** 이 Server의 ChannelName, message에 적힌 ChannelName, 보낸 쪽의
  RID와 주소를 포함한다. 주소는 Core monitoring으로 알게 되므로 아직 모르면 모른다고 적는다. 같은 상대가 계속
  보내도 줄이거나 묶지 않는다. 기록의 field 이름은 모든 언어에서 `server_channel`, `message_channel`, `sender_rid`,
  `sender_address`다.
- 이 이유로 연결을 끊지 않는다. 끊어도 Client의 Core가 다시 연결하기 때문이다.

## 4. Weight와 target 선택

Server weight는 선택 가능한 여러 Server 사이에서 새로운 send와 request를 얼마나
자주 배정할지 정하는 상대 비중이다. 범위는 `0..10000`이고 기본값은 `100`이다.
범위 밖 값은 startup 설정과 runtime 변경에서 configuration error다.

이 [weight](../00-foundation/02-glossary.ko.md#weight)는 처리 가능한 동시 request 수나 Server의
물리적 성능을 뜻하지 않는다. 예를 들어 다른 조건이 같은 Server A의 weight가
`100`이고 Server B가 `50`이면, 반복되는 target 선택에서 A의 배정 비중을 B의 두
배로 반영한다. 개별 request마다 A가 반드시 선택된다는 뜻은 아니다.

**선택은 Core의 `DEALER`가 한다.** Server는 자기 weight를 `ROUTER` socket의 `ZLINK_ROUTER_OPT_WEIGHT`로
설정하고, Core가 이 값을 연결된 Client에 전달한다. 범위와 기본값은 Core option과 같다. 쓰기 여유가 없거나
수신을 멈춘 Server는 그 message에 한해 건너뛰고, 여유가 있는 다른 Server가 받는다. 선택 절차는
[Core DEALER §3](../../../../../../../core/doc/spec/core/socket/06-dealer.ko.md#3-outbound-peer-선택)이 소유한다.

Drain은 Server를 안전하게 종료하거나 service 대상에서 제외하기 위해 새 send와
request의 선택을 먼저 막고, 이미 Server가 받은 작업은 정해진 시간까지 마무리하는
과정이다. Weight `0`과 drain의 차이는 다음과 같다. Weight `0`은 Server를 계속 실행한 채 선택 비중만 0으로 바꾼 설정이고,
drain은 기존 작업을 정리한 뒤 descriptor와 listener를 닫는 종료 절차다.

Weight `0`은 Server role이나 기존 연결을 Client role로 바꾸지 않는다.

연결된 Server가 없거나 모두 weight `0`이면 호출은 weight가 0보다 큰 Server가 생길 때까지 기다린다.
기다림이 끝나는 조건은 [Channel 선택 결과](../00-foundation/06-framework-api.ko.md#channel-selection-result)가 정한다.

### 4.1 같은 process의 Server도 선택 후보이다

동일한 `ChannelName`의 `Client`와 `Server`를 같은 process에 등록했다면 local
Server도 채널의 `DEALER`가 그 endpoint에 연결되어 remote Server와 같은 후보가 된다.

```mermaid
flowchart LR
    C["같은 process의 Client role"]
    S1["같은 process의 Ready Server"]
    S2["다른 process의 Ready Server"]
    Pick["상대 배정 비중과 안전 종료 여부를 반영하여 하나 선택"]

    C -->|호출 시작| Pick
    Pick -->|선택 가능| S1
    Pick -->|선택 가능| S2
```

- **Local Server가 선택되어도 handler를 직접 호출하지 않는다.** Client `DEALER`에서
  Server `ROUTER`로 실제 transport message를 전달하므로 codec, HWM, timeout,
  cancellation, request와 reply를 연결하는 식별 정보, terminal completion 규칙을
  우회하지 않기 위해서다.

Target 선택과 submit은 Core의 한 작업이다. 어느 Server가 받았는지는 Client에 알려지지 않으며,
받은 Server의 관측 정보에서 확인한다.

- **Submit 뒤 연결 종료, timeout이나 cancellation이 발생해도 다른 Server로 같은
  request를 자동 재전송하지 않는다.** 첫 Server가 request를 이미 실행했지만 reply만
  전달되지 않았을 수 있기 때문이다.

### 4.2 실행 중 target 선택 정보가 바뀌는 경우

Server가 실행 중에 weight를 바꾸거나 drain을 시작하면 자기 `ROUTER` socket의 weight를 바꾼다.
Drain이면 `0`이다. Core가 이 값을 연결된 모든 Client에 전달하고, Client의 `DEALER`는 다음 message부터
반영한다. 이미 보낸 request의 연결과 reply는 바뀌지 않는다. Framework는 이 변경을 알리는 message를
따로 보내지 않는다.

Server는 같은 변경을 ClientServer Server descriptor에도 기록하고
[descriptor revision](../00-foundation/02-glossary.ko.md#descriptor-revision)을 증가시킨다. Descriptor의 weight는 운영
상태를 보여 주는 값이며 선택에는 쓰지 않는다. Client는 같은 lifecycle generation에서 더 큰 revision만
적용한다.

Local Server의 weight를 실행 중 변경할 때는 ChannelName으로 대상을 지정한다.
Server RID와 endpoint는 monitoring에서 remote target을 구분하는 값이며 application이
local weight 변경 target으로 지정하지 않는다.

## 5. Send, request와 reply

Send는 ready Server 하나에 one-way message를 제출하며 reply token을 만들지 않는다.

Request와 reply를 잇는 일은 Core의 request·reply 계약이 한다. Framework는 reply가 어느 request의
결과인지 다시 확인하지 않는다. `ChannelHeader`의 `correlation_id`는 로그와 관측에서 request와 reply를
함께 찾기 위한 값이며 결과를 정하는 데 쓰지 않는다.

Request는 Core가 고른 ready Server 하나로 간다. Reply, error, timeout, cancellation 또는 shutdown 가운데
먼저 확정된 결과 하나로 request를 완료한다. 바로 나간 request의 시간 제한은 Core의 request timeout
하나가 잰다. 보낼 수 있는 Server를 기다린 request의 만료는
[Submit과 완료 §10.1](../01-execution/01-submit-and-completion.ko.md#101-pending-entry와-deadline-인덱스)이 정한다.

Client DEALER가 Server ROUTER의 앞선 one-way DATA를 Core에서 receive하지 않거나 receive-flow를
PAUSED로 유지하면 같은 connection 뒤의 reply도 늦어진다. 따라서 ClientServer request timeout이
reply보다 먼저 확정될 수 있으며, timeout 뒤 늦은 reply는 기존 first-terminal 규칙에 따라
폐기된다. Disconnect, allocation failure와 timeout의 terminal 규칙이 먼저 끝날 수 있으므로
reply가 결국 도착한다고 보장하지 않는다.

```mermaid
sequenceDiagram
    participant Caller
    participant Client as Client runtime
    participant Core as Core DEALER
    participant Server as Core가 고른 Server
    participant Handler as Request handler

    Caller->>Client: ChannelName과 request 제출
    Client->>Core: request와 남은 시간 제출
    Core->>Server: weight와 쓰기 여유로 고른 Server에 전송
    Server->>Handler: request와 reply token 전달
    Handler-->>Server: reply payload 반환
    Server-->>Core: reply 전송
    Core-->>Client: 그 request의 완료
    Client-->>Caller: request 결과 한 번 반환
```

### 5.1 Reply token

Server request handler가 받는 [reply token](../00-foundation/02-glossary.ko.md#reply-token)은 현재
request에만 사용할 수 있다. 최종 reply를 한 번 만든 뒤에는 다시 사용할 수 없다.

다음 실패에서 [reply 경로가 남아 있으면](02-channel-messaging.ko.md#reply-route-remains) 구조화된 error reply로 request를
완료한다.

- Handler를 찾을 수 없음
- Payload를 해석할 수 없음
- Handler 예외

One-way send에서 같은 실패가 발생하면 reply를 만들지 않는다. Message를 handler에
전달하지 않고 runtime 관측 정보에 기록한다.

### 5.2 Handler가 다른 target을 호출하는 경우

ClientServer handler는 다른 RouteMesh, ClientServer Channel, Spot 또는 Actor에
request를 보낼 수 있다. 이
[downstream request](../00-foundation/02-glossary.ko.md#downstream-request)는 원래 ClientServer
request와 별도의 요청·응답 연결 정보를 사용한다.

원래 request는 ClientServer handler가 반환한 reply로만 한 번 완료한다. Downstream
reply의 연결 정보를 원래 ClientServer request의 값으로 바꾸지 않는다.

### 5.3 Application record 계약

ClientServer application record는 Core message 한 part이며 kind `0x02`, head length, head, payload 순서다
([wire protocol §2](06-wire-protocol.ko.md#record-구성)). Head는 `framework/runtime/wire/schema/channel-header-v1.proto`의
`ChannelHeader` message를 protobuf로 encoding한 bytes이고, head 뒤 bytes 전부가 업무 payload다. 네 runtime의 header codec은 이 `.proto`에서 공식
protobuf 생성기로 만든다([wire protocol §1](06-wire-protocol.ko.md#1-schema와-생성-경계)). Header의 `metadata`
field는 [application metadata](02-channel-messaging.ko.md#9-metadata와-관측)를 `MetadataEntry`(key, value)
목록으로 담는다. Entry가 없으면 빈 metadata다. 송신은 key의 UTF-8 byte 오름차순으로 쓰고, 수신은 순서와
관계없이 받는다. 문자·크기 상한·오류·reply 규칙은 channel messaging §9를 따르며, 그 절의 전체 크기는
`metadata` entry 하나를 field 13으로 encoding한 길이(field tag와 length prefix 포함)를 모든 entry에 대해 더한 값이다. 업무 payload에는 metadata를 넣지 않는다.

<a id="envelope-header-grammar"></a>
**Header 문법.** Head를 `ChannelHeader`로 parse하지 못하면 protocol error이며, 문자열 field의 UTF-8 위반도 이
parse 실패에 속한다(네 runtime의 protobuf parser가 판정한다). 그 request에 reply를
보낼지는 [channel messaging §8](02-channel-messaging.ko.md#reply-route-remains)이 정한다.

<a id="envelope-header-structure"></a>
값 규칙은 decode 뒤 Framework 검증 한 곳이 판정한다. Protobuf runtime이 parse 단계에서 거절하는 입력도 같은
protocol error로 처리한다.

- 문자열 field는 NUL을 포함하지 않는다.
- `kind`가 `CHANNEL_KIND_UNSPECIFIED`이면 위반이다. 다른 field에 값이 있어야 하는지는 이 문법이 아니라 각 절이 정한다.
- Enum field에 정의되지 않은 값이 오면 위반이다.
- `metadata`에 같은 key가 두 번 나오면 위반이다.
- 정의되지 않은 field 번호는 protobuf 규칙대로 건너뛴다.

`flow_id`와 `flow_origin`의 값을 검사하는지는
[Request 연결과 업무 흐름 식별 §4](../06-observability/04-flow-correlation.ko.md#4-flow를-만드는-시점)가
정하며, 아래 표는 그 절이 검사를 요구할 때 적용한다.

| Field | 번호 | 값 |
|---|---|---|
| `kind` | 1 | `REQUEST`(1), `RESPONSE`(2), `COMMAND`(3), `PUBLISH`(4), `ERROR`(5) |
| `channel_name`, `message_name`, `content_type` | 2, 3, 4 | 문자열 |
| `correlation_id`, `deadline`, `error_code`, `error_message` | 5, 6, 7, 8 | 선택 문자열 |
| `flow_id` | 9 | 선택 문자열 |
| `flow_origin` | 10 | 선택. `INBOUND`(1), `TIMER`(2), `APPLICATION`(3), `LIFECYCLE`(4) |
| `source`, `topic` | 11, 12 | 선택 문자열 |
| `metadata` | 13 | `MetadataEntry` 목록 |

<a id="envelope-header-evolution"></a>
**형식 변경 규칙.** 같은 service protocol version 안에서 허용하는 변경은 새 field 번호로 선택 field를 추가하는
것 하나다. Field 번호 재사용, 타입이나 의미 변경, 필수 field 추가·삭제와 필수 여부 변경, enum 값 추가는
service protocol version을 올린다. ClientServer에는 version을 교환하는 절차가 없으므로, version을 올릴 때는
application record의 kind 값도 새로 정한다([wire protocol §2](06-wire-protocol.ko.md#record-구성)). 모르는 kind를 받은
쪽은 protocol error로 처리한다. 삭제한 field 번호는 `reserved`로 막고 다시 쓰지 않는다.

이 문법은 field가 있어야 하는지와 그 값의 의미를 바꾸지 않는다. 그것은 이 문서와
[channel messaging](02-channel-messaging.ko.md)의 각 절이 정한다.

<a id="reply-wait"></a>
### 5.4 보낼 자리를 기다리는 reply

Client가 앞선 reply를 아직 꺼내지 않았으면 Server의 `ROUTER`에는 그 Client로 보낼 자리가 없을 수 있다. 이 절은 그때
reply가 어디에서 기다리고 언제 끝나는지를 정한다. Handler가 돌려준 reply와 Framework가 만든 error reply에 똑같이
적용하며, 수신을 맡은 스레드가 handler에 넘기지 않고 바로 거절하는 reply도 여기에 든다. RouteMesh의 reply는 한도가 없는
[Completion connection](../00-foundation/02-glossary.ko.md#completion-connection)으로 가므로 기다리지 않으며, 이 절의 대상이 아니다.

**Reply를 내는 호출은 자리를 기다리지 않는다.** Server는 `ROUTER`의 `ZLINK_OPT_SNDTIMEO`를 `0`으로 두고 낸다. 자리가 없으면
reply는 Framework의 대기열로 가고, 부른 스레드는 바로 돌아온다.

- **대기열은 Client 연결마다 하나다.** 새 reply는 encode를 마친 뒤 그 연결의 순서에 든다. 앞에 기다리는 reply가 없으면 그
  자리에서 Core에 제출하고, 있으면 제출하지 않고 뒤에 선다. 다른 연결로 가는 reply는 서로 기다리지 않는다. 연결은 request를 받은 때의
  RID와 [route generation](../../../../../../../core/doc/spec/core/socket/07-router.ko.md#101-선택-route-관찰)으로 구분한다. 그래서 같은 RID의
  Client가 다시 연결했으면 다른 연결이다.
- **한 연결의 reply는 한 번에 하나씩 제출한다.** 앞선 제출의 결과가 정해지고 자리가 없던 reply가 대기열에 들어간 뒤에 다음 reply를
  낸다. 그래서 뒤의 reply가 앞지르지 않고, 같은 reply를 두 곳에서 함께 내지 않는다.
- **순서는 여기까지다.** Reply와 다른 message, 서로 다른 연결의 reply 사이에는 순서를 약속하지 않는다. Handler가 끝나는
  순서는 [Handler turn §2](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)가 정한다.
- **기다리는 reply는 handler의 일이 아니다.** Handler의 turn은 handler가 끝나고 reply를 encode해 넘기면 끝난다. 자리를 기다리는
  동안 execution gate, Actor claim과 permit을 쥐지 않는다. Encode 실패는 그대로 handler turn 안의 실패다.
- **기다리는 reply는 [job memory](../01-execution/04-application-job-queue-and-backpressure.ko.md#job-memory)에 센다.** 그래서 꺼내 가지
  않는 Client가 많으면 host가 새 request를 받지 않게 된다. 대기열에 들어갈 때 더하고 나갈 때 뺀다. 아래의 규칙으로 다른 reply로
  바꾸면 바꾼 reply의 크기로 다시 센다. Job의 수에는 세지 않는다.
- **상한에 닿아도 reply는 대기열에 들어간다.** 이미 실행 중이던 handler의 reply가 상한을 넘겨도 버리거나 막지 않는다. 멈추는 것은
  새로 받는 일뿐이다.

**다시 내는 때.** Server socket의 수신을 맡은 스레드(또는 루프나 lane)가, 기다리는 reply가 하나라도 있는 동안 `ZLINK_POLLOUT`이 서거나
5ms가 지날 때마다 연결마다 맨 앞의 reply부터 낸다. 자리가 없는 연결은 그 자리에서 멈추고 다음 연결로 넘어간다. 한 번 도는
동안에는 돌기 시작한 때 기다리던 reply까지만 내고, 그 사이에 들어온 것은 다음에 낸다. 돌고 나면 수신과 종료를 처리한다. 그래서 한
연결에 reply가 계속 쌓여도 다른 연결과 수신이 밀리지 않는다. 한 번 돌아 아무것도 나가지 않았으면 `ZLINK_POLLOUT`이 서 있어도 5ms 뒤에 다시 돈다. 첫 reply가 대기열에 들어오면 이 스레드를 깨운다.
기다리는 reply가 없으면 이 간격을 위한 timer를 두지 않는다.

매번 보관한 reply 전체를 처음과 같은 RID와 reply token으로 다시 낸다.

**받기를 멈춘 동안에도 다시 낸다.** 수신을 맡은 스레드가 permit이나 job memory를 기다리는 동안에도 `ZLINK_POLLOUT`과 5ms 간격은
그대로 돌고, 기다리던 reply를 낸다. 상한을 채운 것이 기다리는 reply라면 그것을 내보내야 job memory가 내려가므로, 여기서 함께
멈추면 host가 스스로 풀려나지 못한다.

간격이 필요한 이유는 `ZLINK_POLLOUT`이 socket마다 하나이고, 같은 socket의 다른 제출이 그 신호를 지울 수 있기 때문이다
([Core ROUTER §10](../../../../../../../core/doc/spec/core/socket/07-router.ko.md#10-result와-readiness)).

**Reply가 끝나는 때.** 다음 가운데 먼저 일어난 것으로 한 번 끝난다. 첫 제출의 결과에도 똑같이 적용한다. Reply 하나가 자리를 기다린 시간만으로는
끝나지 않는다.

| 일어난 일 | Reply | 기록 |
|---|---|---|
| Core가 받았다 | 보냈다 | 지금의 reply 기록 |
| Request가 온 연결이 끝났다. 제출한 결과가 `NOT_FOUND`나 `NOT_CONNECTED`인 것도 같다 | 버린다 | `zlink.dispatch_error`, `reason=stale_target`, `action=drop` |
| 종료 기한이 지났거나 강제로 종료했다([§6](#6-drain)). 제출한 결과가 `TERMINATED`인 것도 같다 | 버린다 | `zlink.dispatch_error`, `reason=shutdown`, `action=drop` |

**작은 error reply로 바꾸는 때.** 살아 있는 연결의 reply를 그냥 버리면 그 reply token이 Core에 남고, 남은 token이
[socket의 상한](../../../../../../../core/doc/spec/core/socket/README.ko.md#request와-reply)에 닿으면 새 request를 받지 못한다. 그래서 다음
경우에는 대기열의 같은 자리에서 error reply로 바꾸고, 원래 payload를 바로 반납한다. 한 reply는 한 번만 바꾼다. 첫 제출의 결과에도
똑같이 적용한다. 바뀐 reply는 위의 표로 끝난다. 바뀐 reply를 Core가 다시 거절하면 그 자리에 두고
다음 차례에 다시 낸다.

| 일어난 일 | 바꾼 reply | 기록 |
|---|---|---|
| Request의 기한이 지나고 2초가 더 지났다. 맨 앞이 아니어도 바꾼다 | `DeadlineExceeded` | `zlink.dispatch_error`, `reason=backpressure`, `action=reply_error` |
| Client의 최대 message 크기를 넘어 Core가 거절했다([wire protocol §2](06-wire-protocol.ko.md#decode-검증과-크기-상한)) | `Rejected` | `zlink.dispatch_error`, `reason=reply_path_missing`, `action=reply_error` |
| Core가 두 표에 없는 오류로 거절했다. 메모리를 얻지 못한 것이 그 예다 | `InternalFailure` | `zlink.dispatch_error`, `reason=reply_path_missing`, `action=reply_error` |

**기한은 대기열에 들 때와 다시 내기 직전에 확인하고, 한 번 돌 때마다 나머지도 확인한다.** 제출하고 있는 reply는
바꾸지 않는다. 제출의 결과가 언제나 먼저이며, 자리가 없다는 결과일 때만 기한을 본다. 그래서 2초가 이미 지난 reply도 먼저 한 번 내고,
자리가 없으면 바뀐 reply로 대기열에 든다. 앞에 기다리는 reply가 있어 처음부터 내지 못한 것은 들 때 기한을 확인한다. 기한에서 2초가
이미 지났으면 바뀐 reply로 들고, 그 밖에는 원본 그대로 든다.

기한이 지난 reply의 `backpressure`는 자리가 없어 기한 안에 내지 못했다는 뜻이다. Client의 request는 대개 이미 끝났으므로 늦게 온
이 reply는 버려진다.

<a id="reply-wait-stall"></a>
**60초 동안 하나도 나가지 못하면 연결을 끊는다.** 나갔다는 것은 Core가 reply를 받았다는 뜻이다. 빈 대기열에 첫 reply가
든 때부터 monotonic clock으로 재고, 하나가 나간 뒤에도 남은 reply가 있으면 그때부터 다시 잰다. 대기열이 비면 재지 않는다. Reply가
더 들어오거나 작은 reply로 바뀐 것은 시간을 되돌리지 않는다. 60초가 지나면 Server가 그 연결을 끊고 `zlink.runtime.client_server.reply_wait_stalled`를 오류 수준으로 한 번 남긴다. 기다리던 reply는 연결이 끝난 것으로 처리한다. 기한이
없는 request의 reply와 바뀐 작은 reply도 이 규칙으로 끝난다. 그래서 reply를 꺼내지 않는 Client 하나가 job memory나 reply token을
끝없이 붙잡지 못한다. 같은 RID에 새 연결이 이미 섰으면 끊지 않는다. 옛 연결은 Core가 이미 끝내고 있기 때문이다. Core는 RID로
끊으므로, 확인한 바로 다음에 새 연결이 서면 그 연결이 끊길 수 있다. 이때도 Core가 다시 연결한다.

- **Server에서는 바로 끝난다.** 그 연결의 reply token이 끝나고, 기다리던 reply의 job memory가 돌아온다. TCP 연결과 Core가 이미 받아 둔
  reply는 Client가 꺼내거나 운영체제가 연결을 끊을 때까지 남을 수 있으며, 그 양은 연결 하나의 HWM이 제한한다.
- **Client가 끊긴 것을 알면 Core가 다시 연결한다.** 멈췄던 Client는 다시 움직인 뒤에 안다. 그 연결에서 reply를 기다리던 request는 [§7](#7-server-재시작)대로 `Unavailable`로 끝나고,
  다시 연결된 뒤의 request는 평소처럼 처리된다.
- **정상인 Client도 끊길 수 있다.** 답을 아주 느리게 꺼내거나, 망이 느려 reply 하나를 보내는 데 60초가 넘게 걸리는 경우다. Core는 앞서
  받은 것이 어느 정도 빠져나가야 다음 reply를 받으므로, 바이트가 계속 흐르고 있어도 60초 동안 하나도 받지 않을 수 있다.

**Request의 기한.** Client는 request마다 `ChannelHeader.deadline`에 자기 timeout이 끝나는 UTC 시각을 적는다. Server는 이 값을
기다리는 reply를 바꿀 때만 쓴다. 값은 RFC 3339 형식이다. 초 아래의 자리는 있을 수도 없을 수도 있고, 받는 쪽은 `Z`와 숫자 offset을 모두
읽는다.

- Server는 request를 받은 때 남은 시간을 한 번 계산하고, 그 뒤는 monotonic clock으로 잰다.
- 2초는 두 host의 시계가 어긋날 수 있는 만큼의 여유다. 시계가 그보다 더 어긋나면 Client가 아직 기다리는 reply를 바꿀 수도 있다.
- `deadline`이 없거나, 읽을 수 없거나, 받은 때 이미 지난 값이면 기한이 없는 request로 다룬다. 시계가 많이 어긋난 host의 reply를
  모두 바꾸지 않기 위해서다.

## 6. Drain

Server drain은 새 요청을 막고 이미 받은 요청을 끝내는 절차이며 다음 순서로
처리한다.

1. Local ready 상태를 닫고 `ROUTER` socket의 weight를 `0`으로 바꾼다([§4.2](#42-실행-중-target-선택-정보가-바뀌는-경우)).
   Manual Client와 automatic Client 모두 이 변경으로 새 호출을 다른 Server로 보낸다.
2. ClientServer Server descriptor에 draining state와 더 큰 revision을 게시한다.
3. 이미 수락한 handler와 request reply를 [deadline](../00-foundation/02-glossary.ko.md#deadline)까지 진행한다.
4. 모든 최종 결과가 확정되면 ClientServer Server descriptor와
   [owner lease](../00-foundation/02-glossary.ko.md#owner-lease)를 해제하고 listener를 닫는다.
   [보낼 자리를 기다리는 reply](#reply-wait)도 최종 결과가 확정되지 않은 것으로 보고 남은 deadline까지 다시 낸다. 수락한 handler가 모두
   끝나고 기다리는 reply도 없으면 deadline을 기다리지 않고 닫는다. Deadline이 지나거나 강제로 종료하면 먼저 새 제출을 막고, 진행 중인
   제출의 결과를 반영한 뒤 남은 reply를 버린다. 그 뒤에 끝난 handler의 reply도 대기열에 넣지 않고 버린다.
   제출했지만 아직 송신되지 않은 reply는 남은 deadline까지 송신하고, deadline이 지나면 버린다.
   ClientServer Server의 `ROUTER` listener socket의 linger를 닫기 직전에 남은 deadline으로 두어 이를 Core에 맡기며, 남은 deadline이
   없으면 0으로 둔다. 정지 호출에 deadline이 없으면 Shutdown 기본 deadline을 쓴다.

- **Weight `0`이 Client에 닿기 직전에 request가 제출될 수 있다.** Server가 이
  request를 거부하면 무한히 기다리지 않고 유한한 rejected 결과로 완료한다. 제출
  시점과 확인 시점 사이의 경합에서도 caller가 결과를 무한정 기다리지 않게 하기
  위해서다. 이 결과는 drain 중이면 `Rejected`이고, host가 종료에 들어가 새 작업을 받는 큐를 닫은 뒤면 `ShuttingDown`이다.

## 7. Server 재시작

같은 Server identity가 다시 시작하면 이전 값과 다른 lifecycle generation을
발급한다.

- **이 값은 숫자 크기로 순서를 판단하지 않는다.** Endpoint가 같아도 이전 generation의 ClientServer Server
  descriptor를 사용하지 않는다. Generation은 값이 같은지만 비교하는 fence이기 때문이다.

Client는 descriptor의 endpoint를 기준으로 연결을 맞춘다.

- **새 endpoint로 시작했으면** 새 endpoint에 연결하고, 이전 endpoint의 연결은 아래의 descriptor가 사라졌을 때의 규칙을 따른다.
- **같은 endpoint로 시작했으면** 아무것도 하지 않는다. 이전 process가 끝나면 Core가 끊김을 알고 같은
  endpoint에 다시 연결한다.

<a id="descriptor-removed"></a>
**Descriptor가 사라졌을 때 그 endpoint의 연결을 끊을지는 Core가 알려 준 그 Server의 weight로 정한다.** Client는 연결 목록을
맞출 때마다 다시 판정한다. 같은 endpoint를 적은 유효한 descriptor가 하나라도 있으면 사라진 것이 아니며, 이때는 위의 "같은 endpoint로
시작했으면"을 따른다. Store 장애 중과 복구 직후에 사라진 것을 언제 확정하는지는
[Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)이 정한다.

- **Weight가 `0`이면 끊지 않는다.** 새 호출은 이미 그 Server로 가지 않고, 종료하는 Server가 [§6](#6-drain)의 순서로 내보내는
  마지막 reply가 이 연결로 온다. Client가 이 판정을 하기 전에 그 연결에서 weight `0`을 받은 때에 해당한다. 유지하는 시간에 상한을 두지 않는다. 그 연결이 끝난
  뒤 처음 목록을 맞출 때 endpoint의 등록을 지우며, 그 뒤로는 그 endpoint에 다시 연결하지 않는다.
- **Weight가 `0`이 아니거나 Core가 아직 알려 주지 않았으면 바로 끊는다.** Core가 그 Server를 계속 고를 수 있기 때문이다.
  Process가 멈춰 owner lease만 만료된 Server가 그렇다. `0`이던 weight가 다시 양수가 된 때도 같다.
- 이 판정에 descriptor에 적혀 있던 weight를 쓰지 않는다. 남은 request를 세지 않고, 이를 위한 timer나 상태를 두지 않는다.

Application이 연결을 제거하거나 Client의 host가 종료할 때는 weight를 보지 않는다.

Server가 끊기거나 Client가 그 endpoint의 연결을 끊으면, 그 연결로 나가 reply를 기다리던 request만
`Unavailable`로 끝난다. 다른 Server로 나간 request는 영향을 받지 않는다. 끝난 request의 늦은 reply는
Core가 폐기하며 이후에 시작한 다른 request의 결과로 사용하지 않는다.

## 8. Location Store 장애

Location Store를 사용할 수 없게 되면 Client는 마지막으로 성공한 automatic 연결
후보를 유지한다. 장애 중에는 새 ClientServer Server descriptor의 추가와 제거
계산을 멈춘다.

- **이미 ready인 연결과 이미 수락한 request는 Store 장애만으로 취소하지 않는다.**
  Discovery 갱신이 멈춘 것과 이미 확인한 transport 연결의 유효성은 별개이기
  때문이다.

Server는 Store에 닿지 못하는 동안에도 업무 message를 계속 받는다. Host의
[실행권](../05-location-relocation/01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)이 잠시 닫히거나 owner lease를 잃은 것을
확인했을 때만 `ROUTER` socket의 weight를 `0`으로 바꾸고, 다시 열리거나 새 lease의 descriptor 게시를 확인하면 설정한 weight로 되돌린다. 그 사이에 이미 떠난 request가 도착하면 drain과
같이 `Rejected`로 끝내고, one-way send는 버리고 한 번 기록한다. Store가 복구되면
최신 descriptor revision과 lifecycle generation을 기준으로 target 목록을 다시
맞춘다.

## 9. 검증 요구

Role 등록 builder, Client·Server가 관찰하는 send·request 결과와 reply, ClientServer
Server descriptor 조회와 owner lease 상태, monitoring이 제공하는 connection snapshot만으로
다음을 확인한다.

**Role과 등록**

- Server에는 Client를 대상으로 새 업무 호출을 시작하는 public API가 없다.
- Server가 보낸 message 가운데 reply가 아닌 것을 application handler에 전달하지 않는다.
- 같은 process의 동일한 ClientServer `ChannelName`에 `Client`와 `Server` 역할을 각각
  한 번 등록할 수 있다.
- 동일한 ClientServer `ChannelName`과 동일한 역할의 중복 등록, 그리고 RouteMesh와의
  `ChannelName` 충돌은 startup configuration error다.

**Endpoint 발견과 target 선택**

- Manual과 automatic discovery 모두 Client만 Server로 connection을 시작한다.
- Server가 몇 개든 Client는 ChannelName마다 `DEALER` socket 하나를 쓴다.
- Manual과 automatic이 같은 endpoint를 가리켜도 연결은 하나이며 그 Server의 배정 비중이 늘지 않는다.
- Client와 Server 사이에 업무 message와 reply 말고 Framework가 만든 message가 오가지 않는다.
- 한 Server가 수신을 멈췄거나 큐가 찼어도 여유 있는 다른 Server가 있으면 send와 request가 바로 나간다.
- 모든 Server의 weight가 `0`이면 호출이 기다리고, 하나가 양수로 바뀌면 나간다.
- 다른 ChannelName의 message를 받은 Server는 handler를 실행하지 않는다. Request는 `ProtocolError`로 끝나고,
  message마다 오류 로그에 두 ChannelName과 보낸 쪽의 RID가, 알고 있으면 주소도 남는다. 연결은 유지된다.
- ClientServer Channel의 connection 시작 방향을 정할 때 RouteMesh의 RID 비교 규칙을
  사용하지 않는다.
- Automatic discovery는 ClientServer Server descriptor를 사용하며, MeshNode descriptor와
  서로 바꾸어 사용하지 않는다.
- Server weight는 `0`, 기본값 `100`과 상한 `10000`을 허용하고 `-1`과 `10001`은 startup
  설정과 runtime 변경에서 거부한다.
- 여러 Server에 나뉘는 비율이 weight를 따르며, Framework에는 ClientServer용 선택 코드가 없다.
- 선택된 local Server의 handler도 실제 transport를 거쳐 실행한다.
- 크기를 설정하지 않은 Server와 Client 사이에서 payload가 17 MiB인 send, request와 reply가 내용 그대로 도착한다.

**재시작과 장애**

- Drain을 시작한 Server에는 새 호출이 가지 않고, 이미 보낸 request의 reply는 온다. Manual과 automatic이 같다.
- Automatic Client가 종료 중인 Server의 weight `0`을 받은 뒤 descriptor가 사라진 것을 reply보다 먼저 알아도, 그 reply를 받는다
  ([§7](#descriptor-removed)).
- 그 Server의 연결이 끝나고 Client가 목록을 한 번 맞춘 뒤 같은 주소에 listener를 다시 열어도 그 Client의 연결이 들어오지 않는다.
- Ready Server가 둘일 때 weight가 `0`이 아닌 한 Server의 owner lease가 만료되어 descriptor가 사라지면 그 연결을 바로 끊고, 새 호출은
  모두 다른 Server가 받는다.
- 같은 endpoint로 다시 시작한 Server의 새 descriptor가 이전 descriptor를 대신하면, 등록을 지우지 않고 새 Server가 호출을 받는다.
- Server 하나가 끊기면 그 Server로 나간 request만 `Unavailable`로 끝난다.
- Server가 옛 연결을 정리하기 전에 같은 RID의 Client가 다시 연결해도, 새 연결로 보낸 request가 reply를 받는다.
  Manual과 automatic이 같다.
- 이전 generation의 늦은 reply가 새 request를 완료하지 않는다.
- Handler가 다른 송신 경로를 호출해도 원래 request는 한 번만 완료된다.
- Store 장애가 이미 ready인 연결을 즉시 끊지 않는다.
- Store 복구 뒤 최신 revision과 generation으로 target 목록을 다시 맞춘다.

**Request completion과 single FIFO**

- Server가 one-way DATA 뒤에 request reply를 보내고 Client가 DATA receive를 멈추거나 PAUSED를
  유지하면 configured timeout으로 request가 끝날 수 있다. DATA를 drain한 뒤 도착한 late reply는
  두 번째 terminal을 만들지 않는다.
- Reply가 Core physical head에 도달해 completion으로 식별된 뒤에는 Application Job Queue permit을
  얻지 않지만 앞선 DATA와 Core HWM·PAUSED를 건너뛰지는 않는다.

**보낼 자리를 기다리는 reply**

- Client와 Server를 한 process에 두고 큰 reply를 여럿 함께 요청해도 모두 끝나고, 어떤 request도 capacity 부족으로 실패하지 않는다.
- 한 Client가 reply를 꺼내지 않아도 job memory가 상한 아래이면 다른 Client의 request와 reply가 평소처럼 끝난다. Handler를 실행하는
  스레드도 막히지 않는다.
- 꺼내지 않던 Client가 request의 timeout과 60초 규칙에 닿기 전에 다시 꺼내면, 기다리던 reply가 대기열에 든 순서대로 한 번씩 온다.
- 꺼내지 않던 Client가 끊기거나 종료 기한이 지나면 기다리던 reply가 버려지고 job memory가 돌아온다. 버린 reply마다 기록이 하나 남는다.
- Request의 기한에서 2초가 지나면 대기열의 어느 자리에 있든 payload의 job memory가 돌아오고 기록이 하나 남는다. Client가 60초
  규칙에 닿기 전에 다시 꺼내면 바뀐 error reply를 Core가 받고, 그 request의 reply token이 Core에 남지 않는다.
- 읽지 않는 Client의 대기열에 reply가 남은 채 60초 동안 하나도 나가지 않으면 Linux와 Windows에서 모두 끊긴다. 기한이 없는 request의 reply만 기다려도
  같다. 끊긴 뒤 job memory와 reply token이 돌아오고 다른 Client의 새 request가 처리된다. 끊긴 Client는 다시 연결되어 새 request를 끝낸다.
  50초에 하나가 나가고 그 뒤로 나가지 않으면 110초에 끊는다. 대기열이 비었다가 나중에 다시 차면 그때부터 60초를 잰다. 시험은 시계를 바꿔 60초를 실제로 기다리지 않는다.
- Core가 메모리 부족 같은 오류로 reply를 거절해도 작은 error reply로 바뀌어 나가고 reply token이 남지 않는다. 바뀐 reply도 한 번 거절되면
  다시 낸다.
- 한 연결에 reply가 계속 들어와도 다른 연결의 기다리던 reply와 새 request의 수신이 밀리지 않는다.
- 같은 RID의 Client가 다시 연결하면, 옛 연결의 reply가 남아 있어도 새 연결의 reply가 바로 나간다.
- 여러 handler의 reply와 바로 거절하는 reply가 겹쳐도 같은 reply가 두 번 나가지 않는다.
- 네 언어가 서로의 `deadline`을 읽는다. `deadline`이 없는 request와, 받은 때 이미 지난 `deadline`을 가진 request의 reply는 기한 때문에
  바뀌지 않는다. 받은 뒤에 Server의 시계가 바뀌어도 남은 시간은 달라지지 않는다.
- 서로에게 Client이자 Server인 두 host의 job memory가 모두 상한에 닿아도, 두 Client가 계속 꺼내면 기다리던 reply가 빠져나가고 두 host가
  다시 request를 받는다.
- 기다리는 reply만으로 job memory가 상한에 닿은 뒤 Client가 다시 꺼내면, reply가 모두 나가고 host가 새 request를 받는다.
- Job memory가 상한에 닿은 뒤에 끝난 handler의 reply도 버려지지 않고 온다.
- 정상 종료는 기다리는 reply를 종료 기한까지 다시 내고, 받은 일이 모두 끝나고 기다리는 reply가 없으면 기한을 기다리지 않고 닫는다.
- 강제 종료와 reply의 제출이 겹쳐도, 한 reply가 보냈다는 기록과 버렸다는 기록을 함께 남기지 않고 job memory가 모두 돌아온다.
- 기다리는 reply가 없는 동안에는 다시 내기 위한 timer가 돌지 않는다(내부 확인 조건).

---

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 02. Channel 메시징](02-channel-messaging.ko.md) · [다음: 04. Network listener identity](04-network-listener-identity.ko.md)
