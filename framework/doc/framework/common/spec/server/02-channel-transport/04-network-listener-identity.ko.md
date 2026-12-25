---
title: "Network listener identity"
---

# Network listener identity

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 03. ClientServer Channel](03-client-server-channel.ko.md) · [다음: 05. Transport liveness](05-transport-liveness.ko.md)

> Network listener가 목적별로 서로 다른 주소 두 개를 가질 때의 계약과, 시스템 전체에서
> transport RID·Spot ID를 발급하는 정책을 정의한다.

## 1. Listener 주소 개요

[Network listener](../00-foundation/02-glossary.ko.md#network-listener)(현재 process에서
network endpoint를 bind하고 remote 연결을 받는 transport 구성 요소)에는 서로 다른
목적의 주소가 두 개 필요할 수 있다.

| 주소 | 사용하는 주체 | 목적 |
|---|---|---|
| Bind 주소 | 현재 process의 listener | 어느 local network interface와 port에서 연결을 받을지 정한다. |
| Advertised 주소 | Remote process | 이 listener에 실제로 연결할 host와 확정된 port를 제공한다. |

[RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)(여러 MeshNode가 참여해 node와 Channel
message를 주고받는 범위), [ClientServer Channel](../00-foundation/02-glossary.ko.md#clientserver-channel)(Client가
send/request를 시작하고 Server가 handler 실행과 reply를 담당하는 단방향 service 경계),
classic fanout publisher와 STREAM server는 같은
process 기본 network 값을 사용한다. 특정 listener에만 다른 값이 필요하면 listener
override를 지정한다.

HTTP listener는 server hosting package의 URL 계약을 사용하며 이 문서가 설명하는
자동 [Location Store](../00-foundation/02-glossary.ko.md#location-store)(각 Spot의 현재 owner와
상태를 여러 node가 함께 확인하도록 보관하는 저장소) record 대상이 아니다.

아래 C# 코드는 공통 계약이 .NET public API에서 어떻게 나타나는지 보여주는 참고
자료다. 다른 언어에 같은 signature를 요구하지 않는다. 정확한 .NET signature는
[.NET topology 공개 인터페이스](../languages/dotnet/interfaces/03-configuration-topology.ko.md)가
정의한다.

```csharp
public interface IZLinkFrameworkOptions
{
    // 모든 listener가 기본으로 사용할 network identity를 구성한다.
    IZLinkNetworkOptions ConfigureNetwork();

    IZLinkMeshNodeBuilder AddRouteMesh(string meshName);
    IZLinkClientServerChannelRoleBuilder AddClientServerChannel(
        string channelName);
    IZLinkFanoutChannelBuilder AddFanoutChannel(string channelName);
    IZLinkStreamNodeBuilder AddStreamNode(string streamNodeName);
}

public interface IZLinkNetworkOptions
{
    string BindHost { get; set; }
    string? AdvertiseHost { get; set; }
}

public interface IZLinkMeshNodeBuilder
{
    IZLinkMeshNodeBuilder Listen(int port = 0);

    // 이 MeshNode listener에만 process 기본값을 덮어쓴다.
    IZLinkMeshNodeBuilder SetBindHost(string bindHost);
    IZLinkMeshNodeBuilder SetAdvertiseHost(string advertiseHost);
    IZLinkMeshNodeBuilder SetRoutingIdPrefix(string prefix);
}

public interface IZLinkClientServerChannelServerBuilder
{
    IZLinkClientServerChannelServerBuilder Listen(int port = 0);
    IZLinkClientServerChannelServerBuilder SetBindHost(string bindHost);
    IZLinkClientServerChannelServerBuilder SetAdvertiseHost(
        string advertiseHost);
}

public interface IZLinkFanoutChannelBuilder
{
    IZLinkFanoutChannelBuilder EnablePublisher(int port = 0);
    IZLinkFanoutChannelBuilder SetBindHost(string bindHost);
    IZLinkFanoutChannelBuilder SetAdvertiseHost(string advertiseHost);
}

public interface IZLinkStreamNodeBuilder
{
    IZLinkStreamNodeBuilder Bind(int port = 0);
    IZLinkStreamNodeBuilder SetBindHost(string bindHost);
    IZLinkStreamNodeBuilder SetAdvertiseHost(string advertiseHost);
    IZLinkSocketConfig ConfigureSocket();
}
```

Listener를 여는 local 주소와 remote process가 접속할 주소가 다르면
[`BindHost`](../00-foundation/02-glossary.ko.md#bindhost)(listener가 현재 host의 어느 local
network interface에서 연결을 받을지 지정하는 주소)와
[`AdvertiseHost`](../00-foundation/02-glossary.ko.md#advertisehost)(remote process가 이
listener에 실제로 연결할 때 사용하는 host/주소)를 각각 지정한다. 이 구분은 container에 한정되지 않는다. 여러
network interface를 사용하는 host처럼 local bind 주소를 remote 접속 주소로 그대로
제공할 수 없는 환경에도 같은 설정을 사용한다.

```csharp
var network = options.ConfigureNetwork();
network.BindHost = "0.0.0.0"; // 현재 process가 listener를 여는 local interface다.
network.AdvertiseHost = "node-a.example.net";
                               // 다른 process가 실제로 연결할 수 있는 주소다.

options
    .AddRouteMesh("game-mesh")
    .Listen(); // Port 0으로 bind하고 실제 port를 MeshNode descriptor에 게시한다.
```

## 2. Process 기본값과 listener override

Framework root는 process 기본 `BindHost`와 `AdvertiseHost`를 가진다.

| 값 | 쉬운 설명 |
|---|---|
| `BindHost` | Listener가 현재 host의 어느 network interface에서 연결을 받을지 정한다. |
| `AdvertiseHost` | 다른 process가 이 listener에 연결할 때 사용할 host 또는 주소다. |

Listener에 `SetBindHost(...)`나 `SetAdvertiseHost(...)`를 지정하면 그 listener에만
적용한다. 지정하지 않은 값은 process 기본값을 사용한다.

한 [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh) listener의 override가 다른 ClientServer, fanout 또는 STREAM listener의
endpoint를 바꾸지 않는다.

### 2.1 기본값

Process 기본 BindHost는 `127.0.0.1`이다.

AdvertiseHost를 생략하면 wildcard가 아닌 [BindHost](../00-foundation/02-glossary.ko.md#bindhost)를
remote 접속 주소로 사용한다. BindHost가 wildcard이면 같은 address family의 loopback을
사용한다 — `0.0.0.0`은 `127.0.0.1`, `::`은 `::1`이다. Effective BindHost는 listener override,
process 기본값 순으로 정하고, effective AdvertiseHost는 listener override, process
AdvertiseHost, effective BindHost에서 계산한 이 기본값 순으로 정한다. IPv6 advertised host는
endpoint에서 대괄호로 감싼다(예: `tcp://[::1]:7400`). 이 기본값은 한 host에서 실행하는 local
환경을 위한 것이다.
Container나 여러 host에 배포할 때는 remote process가 실제로 연결할 수 있는
[AdvertiseHost](../00-foundation/02-glossary.ko.md#advertisehost)를 지정해야 한다.

### 2.2 Wildcard 주소

`0.0.0.0`과 `::`는 여러 local network interface에서 연결을 받기 위한
[wildcard 주소](../00-foundation/02-glossary.ko.md#wildcard-address)다.

| 사용 위치 | Wildcard 허용 |
|---|---|
| Local BindHost | 허용한다. |
| AdvertiseHost | 허용하지 않는다. Remote process가 어느 주소에 연결해야 하는지 알 수 없기 때문이다. |

Wildcard는 unspecified 주소 `0.0.0.0`과 `::`이며, `0:0:0:0:0:0:0:0`처럼 같은 주소를 뜻하는 동치
표기도 wildcard로 다룬다. 그 밖의 값은 일반 host다. Wildcard
BindHost에서 AdvertiseHost를 생략하면 §2.1의 기본값대로 loopback을 광고하므로, advertised
endpoint와 discovery record에는 wildcard host가 남지 않는다.

## 3. Port를 확정하는 방법

Listener는 고정 port를 사용하거나 Framework에 빈 port 선택을 맡길 수 있다.
Port `0`으로 bind하면 operating system이 빈 port를 선택하고 Framework가 실제
bound port를 읽는다.

다음 그림은 물리 층에서 bind가 확정한 port가 remote peer가 실제로 보는 advertised
endpoint로 이어지는 과정을 보여준다.

```mermaid
flowchart LR
    A["BindHost와 configured port<br/>(local socket이 bind하는 값)"] -->|Listener에 bind| B["실제 bound port 확정"]
    B -->|AdvertiseHost와 결합| C["Remote가 사용할 advertised endpoint<br/>(remote peer가 보는 값)"]
    C -->|Listener 종류에 맞게 기록| D["Descriptor 또는 manual 설정"]
```

Endpoint는 다음과 같이 만든다.

```text
Bind endpoint       = BindHost + configured or allocated port
Advertised endpoint = AdvertiseHost + actual bound port
```

[Automatic discovery](../00-foundation/02-glossary.ko.md#automatic-discovery)(Location Store에
게시된 descriptor를 조회해 remote endpoint와 identity를 찾는 방식) listener는 port를
생략하면 port `0`을 사용한다. Framework가
실제 port를 확정한 뒤 descriptor에 기록하므로 remote process가 연결할 수 있다.

Manual mode에서 endpoint를 알려 줄 별도 discovery source가 없다면 server listen
endpoint와 client remote endpoint를 모두 명시해야 한다.

- **Wildcard host와 port `0`은 local bind 입력에만 사용할 수 있다.** [Location Store](../00-foundation/02-glossary.ko.md#location-store)
  record나 manual peer 설정처럼 remote가 읽는 자리에 남아 있으면 startup 설정
  오류다. Remote는 실제로 접속 가능한 확정된 값만 읽어야 하기 때문이다.

### 3.1 Publisher가 확인하는 listener 상태

Publisher application은 publisher capability가 제공하는 listener 상태 조회로
현재 listener가 remote process에 제공하는 endpoint를 확인할 수 있다. 반환되는 port는 설정에
입력한 port가 아니라 operating system이 실제로 선택한 bound port다.

조회 결과의 endpoint는 `AdvertiseHost`와 실제 bound port를 결합한 advertised
endpoint다. `AdvertiseHost`를 지정하지 않았으면 §2.1에서 확정한 advertised host와 실제 bound
port를 결합한다. 이 결과는 현재 process의 publisher listener를 확인하기 위한 값이며,
remote publisher descriptor의 내부 generation이나 discovery 상태를 공개하지
않는다.

Listener를 다시 시작하면 조회 결과의 endpoint가 달라질 수 있다.

- **Application은 이 값을 subscriber 설정에 복사하지 않는다.** Automatic subscriber가
  current descriptor를 따라가는지 확인하는 관찰 자료로만 사용한다.

공통 조회는 listener 종류와 설정 이름으로 현재 process의 listener를 지정한다.
결과에는 종류, 이름, advertised endpoint와 조회 시각이 포함된다. 조회 결과는 해당
listener의 bound 기록 하나로 정한다. 이 기록은 listener의 bind가 끝날 때 생기고, 조회는 이 기록을 한 번 읽어 기록이 있으면 성공하고, 없으면 configuration error를 반환한다. 알 수
없는 listener와 bind가 끝나지 않은 listener가 여기에 해당한다. 정확한 메서드와 값의 타입은 언어별 interface에서 고정하지만, 모든 구현은
`ROUTE_MESH`, `CLIENT_SERVER`, `FANOUT`, `STREAM` 네 종류를 같은 의미로 제공한다.

## 4. Listener 종류별 record

확정된 [advertised endpoint](../00-foundation/02-glossary.ko.md#advertised-endpoint)는 RouteMesh의
[MeshNode](../00-foundation/02-glossary.ko.md#meshnode)(RouteMesh에 참여해 node 사이 message를
주고받는 runtime node)처럼 listener 종류에 맞는
[descriptor](../00-foundation/02-glossary.ko.md#descriptor)나 설정에만 기록한다.

| Listener | Remote에 제공하는 위치 | 기록하면 안 되는 위치 |
|---|---|---|
| RouteMesh MeshNode | [MeshName](../00-foundation/02-glossary.ko.md#meshname)(하나의 RouteMesh 물리 연결 그룹을 식별하는 이름)과 RID로 식별하는 [MeshNode descriptor](../00-foundation/02-glossary.ko.md#meshnode-descriptor)에 endpoint를 기록한다. | ClientServer Server descriptor에 기록하지 않는다. |
| ClientServer Server | ChannelName과 Server identity로 식별하는 [ClientServer Server descriptor](../00-foundation/02-glossary.ko.md#clientserver-server-descriptor)에 endpoint를 기록한다. | MeshNode descriptor나 [Spot](../00-foundation/02-glossary.ko.md#spot)(주소와 상태를 가진 논리 instance)·Actor location row에 기록하지 않는다. |
| [Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout) publisher | [ChannelName](../00-foundation/02-glossary.ko.md#channelname)과 Publisher RID로 식별하는 [fanout publisher descriptor](../00-foundation/02-glossary.ko.md#fanout-publisher-descriptor)에 endpoint를 기록한다. | MeshNode나 ClientServer Server descriptor에 기록하지 않는다. |
| STREAM server | 명시한 STREAM endpoint 설정이나 STREAM 기능이 별도로 정의한 discovery 계약을 사용한다. | MeshNode나 ClientServer Server descriptor에 기록하지 않는다. |

[Automatic discovery](../00-foundation/02-glossary.ko.md#automatic-discovery)에 참여하는 classic fanout publisher는 fanout publisher
descriptor를 Location Store에 게시한다. Subscriber는 같은 ChannelName의 fanout
publisher descriptor만 조회한다.

Location Store를 사용하지 않는 publisher는 fanout publisher descriptor를 게시하지
않는다. Manual subscriber가 사용할 고정 endpoint를 application 설정으로 제공한다.

STREAM endpoint는 Location Store에 자동으로 게시하지 않는다.

## 5. Listener 재시작과 lifecycle

AdvertiseHost나 실제 bound port가 바뀐 listener가 재시작되면 새 endpoint와 새
lifecycle generation을 같은
[descriptor revision](../00-foundation/02-glossary.ko.md#descriptor-revision)에 기록한다.

- **Endpoint만 바꾸면서 이전 [lifecycle generation](../00-foundation/02-glossary.ko.md#lifecycle-generation)을
  유지하지 않는다.** RouteMesh의 remote runtime은 descriptor에서 읽은 identity와 generation이
  실제 transport 연결의 값과 같은지 확인한 뒤 ready 상태로 사용하기 때문이다.

RouteMesh, ClientServer와 classic fanout listener가 같은 process에 있어도 각
listener는 자신의 descriptor와 lifecycle generation을 따로 가진다.

한 listener의 endpoint 변경을 다른 topology의 generation 변경으로 해석하지 않는다.

## 6. 시스템 전체 transport RID와 Spot ID 정책

이 절은 개별 listener 설정이 아니라 MeshNode RID, Framework [진단 prefix](../00-foundation/02-glossary.ko.md#routing-id-prefix)와 Entry
[Spot ID](../00-foundation/02-glossary.ko.md#spot-id)(Spot을 식별하는 전역 논리 주소) 발급까지
포함하는 시스템 전체 identity 발급 정책을 다룬다.

Core에는 `NID`라는 별도 public type이 없다. [Routing ID](../00-foundation/02-glossary.ko.md#routing-id)는 1..255-byte
binary-safe opaque value이고, `Node RID`는 MeshNode를 식별하는 용도로 사용한 Routing ID라는 역할명이다.
Application과 provider는 RID의 문자열 형식을 routing, placement나 owner 관계를 계산하는 입력으로 사용하지
않는다.

Core raw socket은 caller가 RID를 설정하지 않으면 RFC 4122 UUID v4 bit layout을 가진 16-byte binary RID를
발급한다. Framework도 자동 RID의 random identity로 UUID v4를 사용한다. Diagnostic prefix가 필요한
Framework topology는 UUID를 36자리 lowercase canonical 문자열로 표현하고 prefix 뒤에 붙인 UTF-8 값을
RID로 사용한다. MeshNode처럼 transport identity인 값은 완성된 UTF-8 RID를 Core socket에 명시적으로
설정한다. Entry Spot처럼 logical identity인 값은 Core socket에 설정하지 않고 descriptor와 Location Store
authority에 기록한다.

| 구분 | 발급과 표현 |
|---|---|
| Core raw socket automatic RID | 16-byte binary UUID v4 |
| Framework가 발급하고 diagnostic prefix를 제공하는 RID | `<prefix>-<lowercase-canonical-uuid-v4>` |
| Entry Spot ID | `<prefix>-entry-<lowercase-canonical-uuid-v4>` |
| Caller가 지정하는 fixed transport RID | Core `RoutingId`가 허용하는 1..255-byte binary-safe opaque value |
| Caller가 지정하는 User·Instance Spot ID | UTF-8 encoded 크기 1..255 bytes의 대소문자를 구분해 그대로 비교하는 문자열ring |
| STREAM connection RID | Core STREAM 계약이 발급하는 connection-local 4-byte RID |

Framework의 다른 topology가 automatic RID와 diagnostic prefix를 함께 제공하면 같은 UUID v4 표현과 충돌
처리 규칙을 사용한다. 각 topology의 namespace, descriptor key와 기본 prefix는 해당 topology 문서가
정한다. Caller-provided RID와 STREAM connection RID에는 UUID 형식을 강제하지 않는다.

### 6.1 Diagnostic prefix와 UUID 표현

Automatic discovery에 참여하는 MeshNode의 RID는 lifecycle마다 Framework가 새로 만드는 transport
identity다. Caller는 진단할 때 읽기 쉬운 prefix만 지정할 수 있다.

| 항목 | 제한 |
|---|---|
| Prefix 문자 | ASCII `A-Z`, `a-z`, `0-9`, `.`, `_`, `-`만 허용한다. |
| Prefix 길이 | `1..64`자다. |
| UUID | RFC 4122 UUID v4를 `8-4-4-4-12` 자리의 36자 lowercase canonical 문자열로 표현한다. |
| Full RID | `prefix-<uuid-v4>` 형식이며 UTF-8 255 bytes 이하다. |

Prefix와 UUID는 진단 정보다. Application identity, object placement, shard 또는 재시작 뒤에도 유지되는
stable host 이름으로 해석하지 않는다.

### 6.2 RID 충돌과 lifecycle

MeshNode descriptor를 게시할 때 Location Store는 같은 `(MeshName, RID)`가 이미 사용 중인지 확인한다.

- **UUID 충돌은 정상적인 운영 상황으로 간주하지 않는다.** [Active conflict가 확인되면](../00-foundation/02-glossary.ko.md#routing-id-conflict)
  Framework는 기존 descriptor를 변경하지 않고 새 UUID claim을 시도하지 않으며
  startup configuration error로 즉시 끝낸다. 낡은 claim을 조용히 대체하면 이미
  연결된 peer가 어느 descriptor가 유효한지 알 수 없기 때문이다. 이미 실행 중인 host가 Location Store에 다시 참여하다가
  충돌을 확인하면 startup 오류 대신 host를 `Error`로 바꾸고 게시를 중단한다
  ([Location runtime §5.1](../05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)).

Automatic RID를 쓰는 replacement MeshNode는 endpoint가 같아도 새 lifecycle과 새 UUID RID를 사용한다. UUID는
[lifecycle generation](../00-foundation/02-glossary.ko.md#lifecycle-generation)을 대체하지 않는다. Generation은 stale
descriptor, connection과 owner transition을 차단하는 fence로 계속 사용한다.

Fixed RID의 사용 범위와 재시작 충돌은 [MeshNode §3.3](../03-spot-actor/03-mesh-node.ko.md#33-fixed-rid)이 정한다.

### 6.3 Entry Spot ID

Object Server MeshNode가 시작되면 Framework는 같은 diagnostic prefix를 사용하는 Entry Spot ID를 별도로
발급한다.

```text
MeshNode RID:    <prefix>-<node-uuid-v4>
Entry Spot ID:  <prefix>-entry-<entry-uuid-v4>
```

MeshNode와 Entry Spot은 각각 별도의 UUID v4를 생성한다. 두 UUID가 서로 다르다는 사실을 node와 Entry
Spot의 관계를 판정하는 근거로 사용하지 않는다. Full Entry Spot ID는 UTF-8 255 bytes 이하여야 하며
prefix를 생략하면 MeshNode automatic RID에 사용한 기본 diagnostic prefix를 함께 사용한다. 같은 MeshNode
lifecycle에서는 같은 Entry Spot ID를 유지하고 replacement lifecycle에서는 새 UUID 기반 Spot ID를 발급한다.

- **Entry Spot ID의 유일성은 Location Store에 따로 기록하지 않는다.** Framework만 발급하고 매 lifecycle마다
  새 UUID v4를 쓰며, caller가 User·Instance Spot ID로 아래 예약 형식을 쓰면 Store 전에 거부하므로 다른 Spot과
  겹치지 않는다. Store authority record와 MeshNode descriptor 쓰기는 Entry Spot ID 충돌을 판정하지 않으며,
  모든 provider에서 같다(#4046). MeshNode descriptor는 lifecycle generation과 그 Entry Spot ID의
  mapping을 게시한다. Actor placement, Entry Spot join과 relocation은 이 mapping을
  사용하며 Spot ID 문자열을 분석하지 않는다.

`<prefix>-entry-<lowercase-canonical-uuid-v4>`는 Framework가 발급하는 Entry Spot identity를 위해 예약한다.

- **Caller가 User·Instance Spot ID로 이 형식을 지정하면 Location Store나 factory를
  실행하기 전에 `InvalidOperation`으로 거부한다.** Prefix와 `entry` marker는 진단
  정보이며 stable host identity, shard나 application domain identifier가 아니기
  때문이다.

ClientServer와 classic fanout identity의 namespace와 descriptor key는 각 topology 계약을 따른다.

## 7. Kubernetes 배포

Kubernetes에서는 다음 값을 AdvertiseHost로 사용할 수 있다.

- Pod IP
- Pod별 DNS 이름

- **개별 RID, [Server identity](../00-foundation/02-glossary.ko.md#server-identity), weight, message
  수락과 drain을 구분해야 하는 listener는 여러 Pod를 하나의 일반 Service 가상 주소로
  대신하지 않는다.** Remote runtime이 각 Pod endpoint를 별도로 발견하고 연결할 수
  있어야 하기 때문이다.

## 8. 검증 요구

Network 설정 API, listener 상태 조회, MeshNode·ClientServer·fanout descriptor에 기록된
endpoint, 그리고 RID·Spot ID 발급 결과만으로 다음을 확인한다.

**Bind와 advertise**

- RouteMesh, ClientServer, classic fanout과 STREAM listener가 process 기본값과 listener
  override 우선순위를 같은 방식으로 적용한다.
- Port 0 bind 뒤 advertised endpoint의 port가 실제 bound port와 일치한다.
- Wildcard host와 port 0이 remote endpoint나 Location Store record에 남지 않는다.

**Descriptor 기록과 재시작**

- RouteMesh, ClientServer와 fanout endpoint를 서로 다른 descriptor 종류에 기록한다.
- Listener endpoint를 [Spot](../00-foundation/02-glossary.ko.md#spot)·Actor location row에 복제하지 않는다.
- Advertised endpoint가 바뀐 재시작에서는 새 generation만 [ready](../00-foundation/02-glossary.ko.md#ready) 상태가 된다.

**RID와 Spot ID 발급**

- Core raw socket의 automatic RID가 16-byte binary UUID v4를 사용한다.
- Framework automatic MeshNode RID가 prefix와 lowercase canonical UUID v4 형식을 사용한다.
- Active RID 충돌이 발생하면 기존 descriptor를 유지하고 두 번째 claim 없이 startup
  configuration error로 끝난다. 실행 중인 host가 다시 참여하다가 확인하면 host가 `Error`가 된다.
- Automatic RID를 쓰는 replacement MeshNode는 새 RID를 사용한다.
- Entry Spot ID가 같은 diagnostic prefix와 별도로 생성한 UUID v4를 사용한다.
- Replacement MeshNode lifecycle이 새 Entry Spot ID를 발급하고 descriptor가 그
  mapping을 게시한다.
- 예약 형식의 caller-provided Spot ID를 Store 접근 전에 거부하고, 어느 provider에서도
  MeshNode descriptor 쓰기에서 Entry Spot ID 충돌을 판정하지 않는다.

**Kubernetes 배포**

- 같은 container port를 사용하는 여러 Pod가 서로 다른 AdvertiseHost로 직접 연결된다.

---

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 03. ClientServer Channel](03-client-server-channel.ko.md) · [다음: 05. Transport liveness](05-transport-liveness.ko.md)
