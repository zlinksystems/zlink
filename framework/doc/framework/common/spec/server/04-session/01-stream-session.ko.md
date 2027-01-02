---
title: "STREAM 서버 session"
---

# STREAM 서버 session

[Session 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Session과 Actor binding](02-session-actor-binding.ko.md)

> STREAM 연결 하나를 서버가 수락한 시점부터 닫는 시점까지, packet framing과 request
> correlation을 유지하는 실행 단위 — [STREAM session](../00-foundation/02-glossary.ko.md#stream-session) —
> 의 공개 계약을 정의한다.

## 1. STREAM session 개요

STREAM은 일반 request-response와 성격이 다르다. 연결 수명, peer 식별, packet framing과
session lifecycle이 request 하나하나의 payload보다 먼저 확인해야 하는 축이 된다.

Framework는 STREAM을 header 기반 packet session으로 처리하며, raw byte stream을
application에 그대로 넘기지 않는다. Framework는 stream header를 decode해 packet name과
metadata를 dispatch context에 넣고, 아직 업무 객체로 변환하지 않은 payload와 함께
session callback에 전달한다. Application은 이 session callback만 사용하며 header
framing, packet 경계와 payload 변환 표면은 이 문서와 [§6](#6-payload-변환과-codec-경계)이
정의한다.

Client가 이 STREAM 모델에 접속해 packet을 주고받는 client library인
[Stream Connector](../00-foundation/02-glossary.ko.md#stream-connector)의 client 쪽
계약은 [공통 스펙](../../stream-connector/32-stream-connector.ko.md)이 정의하며, 두
문서는 같은 wire 계약을 공유한다. 언어별 type과 signature는
[언어별 Server interface 목차](../languages/README.ko.md)의 STREAM 문서가 고정한다.

다음은 이 계약의 범위 밖이다.

- **Application이 직접 실행하는 recv loop.** Framework 내부 `recv loop`가 수신 순서·취소·backpressure를
  관리하므로 application은 raw receive loop를 직접 구동하지 않는다([§4](#4-연결-수락부터-session-callback까지)).
- **Raw chunk 직접 처리.** Application은 session callback이 전달하는 packet 단위로만 payload를 본다.
- **사용자 정의 header framing.** Header binary 형식은 Framework와 connector가 공유하는 내부
  protocol이며, application이 이 형식을 바꾸는 설정은 제공하지 않는다.

## 2. 역할과 책임

| 주체 | 책임 |
|---|---|
| Application | Session callback을 구현하고, [packet name](../00-foundation/02-glossary.ko.md#packet-name)으로 처리할 packet을 구분해 Framework 공통 decoder 표면을 사용한다. |
| Framework | managed queue permit을 확보한 뒤 packet 하나를 pull하고, header를 decode해 session callback을 실행하며 등록·codec·오류 경계를 관리한다. |
| Core | STREAM transport의 실제 송수신, PACKET mode의 packet 경계와 receive pipe HWM을 담당한다. |
| Connector(client 쪽) | Client가 관찰하는 연결·재연결과 wire 계약을 구현한다. 이 문서는 server 쪽만 정의한다. |

- **Framework는 모든 언어에서 첫 bind 전에 Core STREAM socket을 `PACKET` mode로 설정하고,
  `zlink_stream_recv_packet()` pull로 application packet을 받는다.** Core STREAM packet
  callback이나 raw receive callback을 등록하지 않으며, 이 규칙은 언어별 binding의 표현이
  달라도 같다. Core callback을 등록하지 않는 pull 경로는 Framework의 public session
  lifecycle·packet·오류 callback을 제거하거나 그 호출 경로를 바꾸지 않는다. 이
  callback들은 managed queue와 serial execution gate 뒤에서 실행된다.

- **Framework는 연결 이벤트를 받을 준비를 마친 뒤에 주소를 연다.** 첫 bind보다 먼저 그 socket의 monitor를 열어,
  주소가 열린 순간에 붙은 연결의 이벤트도 받는다. 순서가 반대이면 그 사이에 붙은 연결은 성립했는데도 session을
  만들지 못한다.
- **그 monitor는 [§9](#9-수치와-제한)의 queue 예산을 지정해서 연다.** Core의 기본값에 맡기지 않는다. 값은 모든 언어가 같고 application
  설정으로 제공하지 않는다. 예산의 뜻은 [Core 모니터링 §5](../../../../../../../core/doc/spec/core/06-monitoring.ko.md#5-monitor-queue의-byte-예산)가
  정한다. RouteMesh와 ClientServer socket의 monitor에는 적용하지 않는다.

- **Framework는 managed queue permit을 확보하기 전에는 packet pull을 시작하지 않는다.**
  Permit 없이 Core packet을 계속 drain하면 Core receive pipe HWM이 backpressure 경계로
  동작하지 못하기 때문이다. 이 규칙은 [§4](#4-연결-수락부터-session-callback까지)의
  packet별 pull 순서가 내부적으로 만족해야 하는 조건이다.

Transport 본체는 header framing까지만 처리하며 payload의 업무 객체 변환은 담당하지 않는다.
Session 연결과 연결 해제 lifecycle callback을 기본 표면으로 제공하고, 오류 callback에는
application 예외가 아니라 해당 session에 귀속되는 transport 오류만 전달한다([§7](#7-오류-경계)).

## 3. 등록과 startup 검증

Stream node는 명시적으로 등록한다. Attribute나 decorator 기반의 암시적 등록은 제공하지 않는다.

다음 .NET 발췌는 bind endpoint, TLS와 session type을 한 Stream node에 등록하는 방법을
보여준다. 이 예시는 공통 동작을 설명하는 예시이며 다른 언어에 같은 signature를 요구하지 않는다.
정확한 .NET 계약은
[.NET configuration interface](../languages/dotnet/interfaces/03-configuration-topology.ko.md)가
정의한다.

```csharp
// AddStreamNode(name)으로 얻는다. name은 runtime 안에서 이 node를 식별하며 중복 등록할 수 없다.
public interface IZLinkStreamNodeBuilder
{
    // 필수. client가 접속하는 주소. endpoint 문자열 또는 port 하나로 지정한다.
    IZLinkStreamNodeBuilder Bind(string endpoint);
    IZLinkStreamNodeBuilder Bind(int port = 0);
    // 선택. socket을 여는 host와 client에 알리는 host를 따로 정한다.
    // 두 값의 의미는 Network listener identity 문서가 정의한다 (../02-channel-transport/04-network-listener-identity.ko.md).
    IZLinkStreamNodeBuilder SetBindHost(string bindHost);
    IZLinkStreamNodeBuilder SetAdvertiseHost(string advertiseHost);
    // 선택. client→server complete message 크기 상한 (기본 64 KiB). 값 규칙은 §9.
    IZLinkStreamNodeBuilder MaxMessageSize(long bytes);
    // 선택. Core STREAM socket option. 항목은 언어별 interface가 정의한다.
    IZLinkStreamSocketConfig ConfigureSocket();
    // 선택. TLS를 켜면 인증서·key 경로를 함께 지정한다. client 인증서 요구는 기본 false (§3.1).
    IZLinkStreamNodeBuilder SetTlsServer(
        string certificatePath,
        string keyPath,
        bool requireClientCertificate = false);
    // 필수. 이 node의 packet을 받는 session 구현. node 하나에 session type 하나만.
    IZLinkStreamNodeBuilder AddSession<TSession>()
        where TSession : class, IZLinkSession;
}
```

```csharp
options
    .AddStreamNode("gateway")
    .Bind(7400)
    .SetBindHost("0.0.0.0")
    .SetAdvertiseHost("node-a.example.net")
    .MaxMessageSize(64 * 1024) // client에서 server로 받는 complete STREAM message 크기 상한이다. 규칙은 §9.
    .SetTlsServer(
        "server.crt",
        "server.key",
        requireClientCertificate: true)
    .AddSession<GatewaySession>(); // 이 node에서 사용할 session type 하나를 등록한다.
```

등록 시점에 이 node가 header 기반 packet 경로라는 사실이 분명히 드러나야 한다.

### 3.1 TLS

Stream node는 TLS를 사용할 수 있다. TLS를 켜면 인증서 경로와 key 경로를 함께 지정해야 하며,
client 인증서를 요구할지는 같은 server TLS 설정에서 선택한다. 기본값은
요구하지 않는 것이며, 요구하도록 설정하면 client certificate 검증에 실패한
연결은 session을 만들기 전에 거부한다. Client 쪽 transport 선택은 endpoint scheme이
결정한다([Stream Connector §3](../../stream-connector/32-stream-connector.ko.md)).

### 3.2 Startup 검증

다음은 host 시작 전에 설정 오류로 실패한다.

| 조건 | 결과 |
|---|---|
| Stream node 이름이 비어 있다. | 설정 오류로 startup에 실패한다. |
| 같은 stream node 이름을 두 번 등록했다. | Node 이름은 runtime 식별자이므로 설정 오류로 startup에 실패한다. |
| Bind endpoint가 없다. | 설정 오류로 startup에 실패한다. |
| 한 node에 session type을 둘 이상 등록했다. | 설정 오류로 startup에 실패한다. |
| 같은 host 안에서 같은 session type을 둘 이상의 node에 등록했다. | Session type 이름이 factory를 찾는 key이므로 설정 오류로 startup에 실패한다. |
| TLS를 켰지만 인증서 경로가 비어 있다. | 설정 오류로 startup에 실패한다. |
| TLS를 켰지만 key 경로가 비어 있다. | 설정 오류로 startup에 실패한다. |
| TLS server를 설정하지 않고 client 인증서를 요구했다. | 설정 오류로 startup에 실패한다. |

## 4. 연결 수락부터 session callback까지

Framework는 내부에서 `recv loop`를 소유하지만 raw receive loop를 application 공개 표면으로
노출하지 않는다. Application은 session callback만 사용하고, 수신 순서·취소·backpressure와
header framing은 Framework가 관리한다. 모든 Framework 언어의 transport ingress는 다음
경계를 따른다.

```text
Core receive pipe (PACKET mode)
    -> Framework가 managed queue permit을 확보
    -> Framework가 packet 한 건을 pull
    -> header decode와 managed queue 진입
    -> session callback
```

- **Framework 내부 `recv loop`는 managed queue permit을 먼저 확보한 뒤에만
  `zlink_stream_recv_packet()`으로 packet 한 건을 pull한다.** Pull한 packet의 header를
  decode해 managed queue에 넣은 뒤 public session callback을 실행한다. 이 queue 경계에서
  Framework의 dispatch, DI와 logging을 일관되게 적용할 수 있기 때문이다.
- **Framework는 permit을 확보하지 못한 동안 `zlink_stream_recv_packet()`을 호출하지 않는다.**
  Queue에 넣을 수 없는 상태에서 다음 packet을 계속 drain하면 Core receive pipe의 HWM이 더
  이상 backpressure 경계로 동작하지 못한다. Pull한 packet을 backpressure 때문에 버리거나 같은 packet을
  callback으로 재전달하지 않는다(현재 binding이 아닌 slot의 packet은
  [Session과 Actor binding §5](02-session-actor-binding.ko.md#5-bind와-relay)가 정한다). Permit은 host 전체가 공유하므로 이 중단은 그 연결 하나가 아니라 지원
  socket 전체에 적용된다. 임계값과 상태 전이는
  [Application job queue와 backpressure §6](../01-execution/04-application-job-queue-and-backpressure.ko.md#6-pressure-상태와-socket-제어)이
  소유한다.

STREAM session dispatch에는 Handler filter를 적용하지
않는다. 다른 dispatch의 filter 적용 범위와 실행 규칙은
[Framework API §8.1](../00-foundation/06-framework-api.ko.md#10-handler-filter)이 정한다.

Session callback은 packet name, metadata, request 정보와 packet의 상대인 bound Actor를 담은
dispatch context와 payload를 받는다. bound Actor는 packet의 Actor slot을 현재 binding으로 해석한
값이며 slot이 없으면 없다. 현재 binding이 아닌 slot의 packet은 session callback에 전달하지 않는다
([Session과 Actor binding §5](02-session-actor-binding.ko.md#5-bind와-relay)). Runtime은 request
header 값을 dispatch context 안에 보존하므로 application이 header 객체를 만들거나 relay 호출에
다시 넘기지 않는다. `recv` 결과에서 얻은 peer 식별 값인
[routing ID](../00-foundation/02-glossary.ko.md#routing-id)는 session dispatch까지 정보 손실 없이 전달된다.

### 4.1 Transport 종료 경계

외부 실행 문맥에서 호출한 `Session.close()`는 실행 중인 packet handler가 끝나기를 기다리지 않고
transport 종료(`zlink_disconnect_rid` 또는 하위 stream close) 제출이 끝나면 반환한다.
자기 Session의 packet handler에서 호출한 `close()`는 교착을 피하기 위해 종료를 예약하고 즉시 반환한다.
Framework는 실제 transport 종료와 callback·자원 정리를 비동기로 완료한다.

Physical stream 종료를 시작하면 Framework는 새 packet admission을 막고 packet pull을
멈춘다. 이미 Core에 수락된 read·write operation의 완료와 native resource 정리는
[Core socket `zlink_close`](../../../../../../../core/doc/spec/core/socket/README.ko.md#zlink_close)가 소유한다.
Framework는 Core의 close 결과를 관찰한 뒤 Session callback과 managed resource를 정리한다.

<a id="close-linger"></a>
**닫기 전에 보낸 message.** 서버가 아직 송신할 수 있는 연결을 닫을 때는 종료 사유와 관계없이, Core가 그 전에 수락한
message를 client가 받을 시간을 준다. [`session-closing`](../../stream-connector/32-stream-connector.ko.md)도 이런 message이며,
client는 이것을 받아야 종료 사유를 안다. Framework는 STREAM socket의 linger를 다음 값으로 두어 이 기다림을 Core에 맡긴다.
따로 기다리거나 다시 보내지 않는다.

| 때 | STREAM socket의 linger |
|---|---|
| Socket을 만들 때부터 실행하는 동안 | 1초 |
| 정상 `Shutdown`이 session과 listener를 닫을 때 | 남은 [deadline](../00-foundation/02-glossary.ko.md#drain-deadline)과 위의 값 중 짧은 쪽 |
| Deadline이 지났거나, 강제로 종료하거나, 시작에 실패함 | 0 |

- 실행 중에 session 하나를 닫으면 그 연결만 [`zlink_disconnect_rid`](../../../../../../../core/doc/spec/core/socket/08-stream.ko.md#9-peer-routing-id와-연결-종료)로
  닫는다. 이 호출은 linger를 따로 받지 않으므로 값을 socket을 만들 때 정해 둔다.
- 정상 `Shutdown`은 socket마다 닫기 직전에 같은 host deadline까지 남은 시간을 다시 계산한다. 열린 session마다
  `session-closing`(`ServerDrain`)을 제출한 뒤 연결을 닫는다. 절차의 순서와 기본 deadline은
  [Host relocation 전체 흐름](../05-location-relocation/05-host-relocation-flow.ko.md)이 정한다.
- 강제로 종료할 때는 session을 닫기 전에 linger를 0으로 바꾼다. 바로 앞에 정상으로 닫은 연결이 상대를 기다리고 있으면
  종료가 최대 1초 더 걸릴 수 있다.
- 이 시간은 전달을 보장하지 않는다. Client가 그 안에 받지 않으면 남은 message는 버려질 수 있고, client는 `TransportError`를
  볼 수 있다. Peer가 이미 닫았거나 transport가 끊긴 연결에는 `session-closing`이 닿지 않는다.
- 1초로 제한하는 까닭은 읽지 않는 client가 host의 종료를 오래 붙잡지 못하게 하기 위해서다.
- 모든 언어의 기본값이 같다. .NET은 [`IZLinkStreamSocketConfig.Linger`](../languages/dotnet/interfaces/03-configuration-topology.ko.md)로
  1초 대신 쓸 값을 정할 수 있다. 셋째 줄의 0은 이 설정과 관계없다.

## 5. Reply 상관관계

Session이 만드는 `Response`와 `Error`는 원본 request의 request sequence를 그대로 반환한다.
Client는 이 sequence만으로 pending request를 찾는다.

- `Response`·`Error` header에 packet name을 담지 않는다. 응답은 handler를 고르지 않으므로 그
  필드가 필요 없고, 언어마다 다른 값을 채워 넣으면 진단만 어긋난다.
- typed reply의 decode 타입은 client가 호출 시 지정한 타입이다. 이름으로 고르지 않는다.
- `Error`도 같은 sequence로 되돌린다.

전체 규칙은 [메시지 모델](../00-foundation/05-message-model.ko.md)의 reply correlation 계약이 정의한다.

STREAM request의 handler는 client의 request 기한을 전달받지 않는다. 다른 객체의 회신을 기다리는 handler는 그 대기의
기한을 스스로 정한다.

## 6. Payload 변환과 codec 경계

Framework 기본 표면은 session, session context, stream과 message까지만 제공한다. 객체
변환은 raw transport message가 아니라 framework message와 별도 codec extension이 맡으며,
raw transport나 framework 기본 runtime에 특정 codec 구현을 직접 섞지 않는다.

Session handler는 codec별 helper를 직접 호출하지 않는다. JSON·Protobuf·MessagePack·custom
codec을 바꿔도 업무 코드는 같은 decode 표면을 사용한다.

Server framework, HTTP client host와 stream connector는 codec 번호, content-type과 typed
payload 선택 계약을 공유하지만 registry instance는 공유하지 않는다. Server는 server root별
registry, HTTP client는 host별 registry([HTTP Client §5](../../http-client/12-http-client.ko.md#5-codec)),
connector는 connector instance별 typed codec option
([Stream Connector §5.4](../../stream-connector/32-stream-connector.ko.md#54-codec))을 소유한다.

## 7. 오류 경계

| 오류 | 어디로 가는가 |
|---|---|
| 해당 session에 귀속되는 transport 오류 | Session 오류 callback으로 전달한다. |
| Handshake 실패 | Session이 만들어지기 전의 실패이므로 session callback을 실행할 대상이 없다. Runtime monitoring에만 기록한다. |
| Socket·node 단위 오류 | 특정 session 하나의 오류로 확정할 수 없으므로 session callback을 실행하지 않고 Runtime monitoring에 기록한다. |
| Application handler 예외 | Transport 오류가 아니므로 session 오류 callback을 실행하지 않고 handler 예외 처리 경로를 사용한다. |
| Session 객체 생성 실패(등록한 session type의 factory·DI가 예외로 끝남) | 아래 "Session 생성 실패" 규칙을 따른다. Session이 없으므로 session 오류 callback을 실행하지 않는다. |

**Session 생성은 연결당 한 번이다.** [STREAM session](../00-foundation/02-glossary.ko.md#stream-session)은 연결 하나에 하나다. Framework는 그 연결의 session admission 경계 한 곳에서 session 객체 생성(등록한 session type의 factory·DI 호출)을 한 번만 결정한다. 연결 수립 처리와 첫 packet 처리가 겹쳐도 factory는 한 번 실행되고, packet은 그 결과(만들어진 session 또는 아래 생성 실패)를 그대로 쓴다. 쓰이지 않을 session 객체를 만들었다 버리지 않는다 — application의 생성자 부작용이 두 번 일어나기 때문이다.

**Session은 연결 수립을 확인한 뒤에만 만든다.** Framework는 그 연결이 준비됐음을 알리는 Core `CONNECTION_READY` event([`CONNECTION_READY_EDGE`](../../../../../../../core/doc/spec/core/06-monitoring.ko.md#32-value와-flags) flag가 있는 것)를 처리할 때 session을 만든다. Packet은 session을 만들게 하지 않는다. 끝난 연결의 늦은 packet이 session을 다시 만들지 않게 하기 위해서다.

- Packet을 event보다 먼저 읽을 수 있다. 그 packet은 handler에 전달하지 않고 permit을 쥔 채 연결마다 하나인 줄에 읽은 순서로 둔다. Session을 만들면 줄의 packet을 그 순서로 먼저 전달하고, 그 뒤에 읽은 packet은 앞지르지 않는다. 줄에 둔 packet의 [인증 입장 판정](03-authentication-admission.ko.md#12-판정)은 header를 해석한 직후가 아니라 이렇게 전달할 때 한다. 이 줄에 따로 상한을 두지 않는다. 기다리는 packet은 다른 대기 job과 같이 [Application job queue §3](../01-execution/04-application-job-queue-and-backpressure.ko.md#3-ordinary-ingress-permit-순서)의 상한에 든다.
- 줄에 첫 packet을 둔 때부터 Stream node의 heartbeat timeout이 지나도록 `CONNECTION_READY`가 없으면 session을 만들지 않고 끝낸다. Permit을 기다리는 동안에도 이 시간을 멈추지 않는다. 기한이 지난 것을 판정할 때는 그 판정 시점까지 도착한 monitor event를 먼저 순서대로 처리하고, 그래도 없을 때만 끝낸다. Event가 계속 도착해 이 처리가 끝나지 않으면, 판정을 시작한 때부터 heartbeat timeout이 한 번 더 지났을 때까지 처리한 event로 정한다. 끝낸 뒤에 온 `CONNECTION_READY`는 연결을 이미 닫는 중이므로 아래의 기억으로 무시한다. Host가 멈춰 있던 시간 때문에 살아 있는 연결을 끊지 않기 위해서다.
- 이 기한, 연결의 끝(`DISCONNECTED`)이나 host 종료로 session 없이 끝나면 줄의 packet을 버리고 permit을 반환한다. 기한으로 끝났으면 transport 연결도 닫는다. Session이 없으므로 session callback을 실행하지 않고, 기한으로 끝난 것은 위 표의 handshake 실패와 같이 Runtime monitoring에만 기록한다.
- 끝난 연결의 routing ID를 기억하는 것은 늦은 packet의 permit을 빨리 반환하고 위의 늦은 event를 무시하기 위한 것이다. 기억하는 수에는 상한이 있어도 된다. 한 연결의 `CONNECTION_READY`는 한 번뿐이므로, 기억에 남아 있지 않아도 session을 두 번 만들지 않는다. 기한으로 끝낸 연결이 기억에서 밀려난 뒤에 `CONNECTION_READY`가 오면 session을 한 번 만들고, 이미 시작한 연결 닫기의 `DISCONNECTED`로 보통의 session처럼 끝난다.

**Session 생성 실패.** Framework가 연결 하나의 session 객체를 만들지 못하면(기다리는 packet이 있든 없든) 그 연결의 session admission 경계 한 곳에서 다음을 정확히 한 번 한다.

- 원래 예외를 기존 runtime logger에 `Error` 수준으로 기록한다. Debug 설정과 무관하게 기록한다.
- 줄에서 기다리는 packet이 있으면 첫 packet을 handler에 전달하지 않고 그 packet의 message-flow를 `outcome=failed`, `reason=session_creation_failed`로 끝낸다([Message-flow tracing §3.1](../06-observability/03-message-flow-tracing.ko.md#31-모든-언어가-공유하는-닫힌-값)). `Request`는 같은 sequence의 `Error` reply(`InternalFailure`)로 끝내며, 이 reply를 먼저 제출한 뒤 아래 `session-closing`을 제출하고 [§4.1](#41-transport-종료-경계)의 transport 종료를 시작한다. 줄의 나머지 packet은 전달하지 않는다. 첫 packet을 포함해 줄의 모든 packet의 permit을 한 번씩 반환한다. 생성 실패로 끝낸 인증 request는 처리 중 인증 수에 넣지 않는다. 기다리는 packet이 없으면 message가 없으므로 message-flow 기록을 만들지 않는다.
- 그 연결을 `session-closing` control packet의 종료 사유 `TransportError`로 닫는다. 진단 문자열에는 session 생성 실패임을 적는다. 새 종료 사유를 만들지 않는다 — `TransportError`의 의미에 이 경우가 포함되고, 종료 사유는 [Stream Connector §6.2](../../stream-connector/32-stream-connector.ko.md#62-종료-사유)의 닫힌 집합이고, client 쪽에서 이 연결은 서버가 session을 열지 못한 transport 실패와 같게 다룬다. `ProtocolError`는 client의 위반을 뜻하므로 쓰지 않는다.
- 연결이 이미 끝났으면 reply와 `session-closing`을 제출하지 않고 예외 기록과 정리만 한다.
- 연결 하나의 생성 실패로 process나 다른 연결을 끝내지 않는다.

Session 오류 callback은 monitor에서 관찰 가능한 transport 오류를 session 단위로 다시
올려주는 축으로만 제한한다. Session이 있는 연결이 Core monitor의 `DISCONNECTED` event로 끝나면 Framework는 네 언어 모두
session 오류 callback을 `TransportError` 종류로 한 번 실행한 뒤 기존 연결 종료 처리를 한다. 이 오류는 Core가
그 event의 `value`로 알린 `zlink_disconnect_reason_t` 값을 선택 필드(언어별 이름은 각 exact interface의
`disconnectReason`·`DisconnectReason`·`disconnect_reason()`)에 담는다. 공개 종료 사유 목록에 있는 값은 그대로 담고, 목록에 없는 값은 네 언어 모두 `UNKNOWN`(0)으로 담는다. 이 필드는 `DISCONNECTED`로 생긴
오류에만 있고, `UNKNOWN`(0)도 값이 있는 것으로 본다([Core monitoring §3.2](../../../../../../../core/doc/spec/core/06-monitoring.ko.md#32-value와-flags)). Framework는 목록에 있는 값을 해석하거나 다른 종료 사유로 바꾸지 않는다.
목록에 없는 값이어도 오류 callback과 연결 종료 처리는 똑같이 실행한다.

서버 STREAM session의 liveness는 [Stream Connector §6](../../stream-connector/32-stream-connector.ko.md#6-연결-생명주기)의 heartbeat 규칙을 따른다. Heartbeat interval과 timeout의 기본값은 그 절의 기본값이며 Stream node 설정으로 바꿀 수 있다. 서버에서 무수신 timeout의 결과는 reconnect가 아니라 `heartbeat_timeout`으로 session을 닫는 것이다.

Session reader가 다음 frame을 읽기 전에 host의 application job permit을 기다리는 동안([인증 입장 제한 §1.2](03-authentication-admission.ko.md#12-판정),
[application job queue §3](../01-execution/04-application-job-queue-and-backpressure.ko.md#3-ordinary-ingress-permit-순서))은 그 session의 무수신 기한과
idle 기한을 판정하지 않는다. 기다리는 원인이 peer가 아니라 host이기 때문이다. Permit을 받으면 두 기한을 그 시각부터
다시 잰다. 기다리는 동안에도 서버의 heartbeat ping 송신은 interval대로 계속한다. (#5583)

무수신 기한과 idle 기한의 만료는 그 session의 frame을 읽는 reader가 확정한다. Timer는 기한이 된 것을 reader에 알리기만 하고 session을 직접 닫지 않는다. Reader는 이미 도착한 완전한 frame을 먼저 읽어 기한에 반영하고, 그래도 기한이 지나 있는 session만 닫는다. Host가 늦어서 아직 읽지 않은 ping이나 packet이 있는 session은, 아래 상한에 닿기 전에는 만료로 닫지 않는다. 일부만 도착한 frame은 기한을 갱신하지 않는다. (#5637)

기한이 지난 session의 만료는 다음 둘 가운데 먼저 온 때에 확정한다.

- **빈 소켓을 확인했을 때:** 기한이 지난 뒤에 시작한 수신 시도가 더 읽을 완전한 frame이 없다고 답한 때다. 기한이 지나기 전에 시작한 수신 시도는 근거로 쓰지 않는다. 수신 회전의 한도에 닿아 읽기를 멈춘 것도 빈 소켓이 아니다. 기한이 되었다는 알림을 받은 reader는 새 입력이 오기를 기다리지 않고 이 수신 시도를 한다.
- **읽은 건수가 상한에 닿았을 때:** 소켓이 비지 않은 채로, 기한이 지난 뒤에 이 Stream node가 읽은 완전한 frame의 수가 기한이 된 때의 연결 수에 64를 곱한 값에 이른 때다. 어느 session의 frame이든 센다. 수신 회전 하나의 한도는 [application job queue §4](../01-execution/04-application-job-queue-and-backpressure.ko.md#4-소켓에서-여러-건-읽기-구현)를 그대로 따른다.

이 상한은 다른 session의 입력이 끊이지 않아도 응답이 없는 session을 끝내기 위한 것이다. 그래서 소켓이 계속 바쁘면 만료 확정이 기한보다 늦어질 수 있다. 상한을 시간으로 두지 않는 것은, reader가 실행되지 못한 시간만으로 session을 닫지 않기 위해서다. Core는 읽을 것이 있는 연결을 돌아가며 꺼내므로, 이미 도착한 frame은 보통 상한에 닿기 훨씬 전에 읽힌다. 만료 확정을 기다리는 session이 많아도 수신 회전마다 그 모두를 다시 검사하지 않는다.
Session마다 ping 시각은 연결이 성립한 시각에 interval의 배수를 더한 시각이다. 첫 ping은 연결 시각 + interval에 보낸다. 실행이 늦어 여러 시각을 지나쳤으면 ping을 한 번만 보내고, 다음 ping은 같은 배수 위의 다음 미래 시각에 보낸다.

애플리케이션 유휴 종료는 Stream node의 idle timeout을 양수로 설정했을 때만 동작한다. 기본값은 0이며 0은 유휴 종료를 하지 않음을 뜻한다. 켜면 마지막 애플리케이션 packet을 받은 뒤 idle timeout이 지난 session을 `idle_timeout`으로 닫는다. Heartbeat control frame은 애플리케이션 활동으로 세지 않는다. 무수신 기한과 idle 기한이 함께 지났으면 `heartbeat_timeout`으로 닫는다.

Heartbeat interval과 timeout은 양수이고 timeout이 interval보다 커야 한다. Idle timeout은 0 이상이다. 이 조건을 어긴 설정은 host 시작 전에 설정 오류로 거부한다.

세션이 닫힐 때의 종료 사유는
[Stream Connector §6.2](../../stream-connector/32-stream-connector.ko.md#62-종료-사유)의
닫힌 집합과 정합하며, 계기는
[runtime-metrics §6](../06-observability/02-runtime-metrics.ko.md)가 소유한다.

## 8. Session에서 Actor로

Session callback은 [Spot](../00-foundation/02-glossary.ko.md#spot) 상태를 직접 변경하지 않는다. Actor
dispatch나 Spot 호출을 제출하는 데까지만 처리한다
([Stage wrapper on Spot §3](../03-spot-actor/07-stage-wrapper-on-spot.ko.md#3-spot-turn-보존)).

Actor가 다른 [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)에 있어도 physical STREAM socket과
session object는 현재 session [owner](../00-foundation/02-glossary.ko.md#owner) node에 남는다. Node 경계를
넘는 것은 다음 그림의 application 경로 record 네 종류와, Actor가 이동하는 동안에만 오가는
relocation control record 세 종류(42·43·44)뿐이다. 이 그림은 무엇이 어느 node에 머물고 무엇이
경계를 넘는지만 보여주는 물리 층 그림이며, bind·relay·교체의 논리 순서는
[Session과 Actor binding](02-session-actor-binding.ko.md)의 그림이 정의한다.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session owner node
    participant A as Actor owner node

    Note over S: physical STREAM socket과 session object는 여기 남는다
    C->>S: STREAM packet
    S->>A: [request] command 38 boundSessionBind · Actor를 이 session에 bind
    A-->>S: [reply] bind terminal
    C->>S: STREAM packet
    S->>A: [send] command 24 actorSend · session sequence를 붙여 relay
    A->>S: [send] command 36 boundSessionSend · Actor→session push
    S-->>C: push 전달
    Note over A: 다른 session의 중복 bind가 §6에서 받아들여지면<br/>이전 session owner node에 command 51 boundSessionReplaced를 보낸다
    C-xS: connection 종료
    S->>A: disconnect 통지 · Actor turn이 callback 뒤 그 binding을 정리
```

Actor가 다른 node로 이동하는 동안에는 relocation coordinator와 target runtime이 Session
owner node에 command 42·43·44를 보낸다. 그 순서와 Session owner의 책임은
[Session과 Actor binding 「8. Actor relocation 중 Session의 책임」](02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
정의한다.

Framework는 이 record들만 MeshNode 사이로 전달하고 target Node RID,
[binding generation](../00-foundation/02-glossary.ko.md#binding-generation)(같은 session owner process
lifecycle 안에서 binding이 교체된 순서), authority fence와 이 command들의 codec을 application에
노출하지 않는다. Session을 닫을 때의 disconnect 통지는 current binding의 identity를 담으므로 이전
bind에서 늦게 도착한 close가 새 binding을 해제하지 못한다.

Session이 받은 packet을 Actor로 넘기는 계약, rebind와 이전 연결 교체, Actor relocation 중
Session의 책임은 [Session과 Actor binding](02-session-actor-binding.ko.md)이 정의한다. 특히
같은 Actor에 새 session이 bind될 때 이전 연결을 정리하는 순서는
[Session과 Actor binding 「6. Rebind와 이전 연결 교체」](02-session-actor-binding.ko.md#6-rebind와-이전-연결-교체)가,
Actor가 다른 node로 이동하는 동안 physical session이 지는 책임은
[Session과 Actor binding 「8. Actor relocation 중 Session의 책임」](02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
정의한다.

## 9. 수치와 제한

| 항목 | 값 | 적용 범위 |
|---|---|---|
| [`MaxMessageSize`](../00-foundation/02-glossary.ko.md#max-message-size) | 기본 `64 KiB` | Complete inbound message(6-byte prefix를 제외한 header byte와 payload byte의 합). Client에서 server로 들어오는 message에만 적용하고, server에서 client로 보내는 message에는 적용하지 않는다. |
| STREAM listener monitor의 queue 예산(`monitor_hwm_bytes`) | `134,217,728` bytes(128 MiB) | Stream node의 listener socket마다 여는 monitor 하나. 유한한 상한이며 미리 할당하는 크기가 아니다. |

`MaxMessageSize`의 `0`은 별도 Framework 상한을 쓰지 않도록 Core에 `-1`을 전달한다. 양수는 유한한 상한이며, 음수는
startup configuration error다.

상한을 넘은 message는 session handler에 일부도 전달하지 않고 server 측에 `EMSGSIZE`를 기록한 뒤
연결을 종료한다. Raw client에는 error code를 보내지 않으므로 client는 연결 종료만 관찰한다.

STREAM packet과 cross-node Session record가 공유하는 host permit 규칙은
[Application job queue와 backpressure 「3. Ordinary ingress permit 순서」](../01-execution/04-application-job-queue-and-backpressure.ko.md#3-ordinary-ingress-permit-순서)가 소유한다.

## 10. 검증 요구

공개 표면(session 등록 builder, session callback과 dispatch context, client가 관찰하는 send
결과·연결 종료, `Response`·`Error` header, node 사이 wire record)만으로 다음을 확인한다. 각
항목은 contract test 하나로 이어진다.

**연결과 dispatch**

- 주소가 열린 순간에 연결해 바로 request를 보낸 client도 session이 만들어지고 답을 한 번 받는다. Monitor를 여는 것을
  늦추면 주소도 그 뒤에 열린다.
- Stream node를 시작할 때 listener의 monitor를 여는 호출이 [§9](#9-수치와-제한)의 queue 예산을 넘긴다. 공개 표면으로 볼 수 없으므로 white-box
  불변 조건으로 확인한다.
- Client가 보낸 packet은 slot이 없거나 현재 binding인 slot이면 packet name, metadata, payload와
  (Actor slot이 있으면) 그 bound Actor를 담은 dispatch context로 session callback에 도달한다.
- STREAM packet pull 경로에서도 session lifecycle·packet·오류 callback의 공개 표면과
  실행은 바뀌지 않으며, slot이 없거나 현재 binding인 slot의 packet은 public session callback에
  도달한다.
- Session callback이 managed queue를 소비하지 못하는 동안 client가 계속 보내면 client 쪽 send가
  Core receive pipe HWM에 걸려 멈춘다. Queue가 풀리면 session callback에 전달되는 packet은 순서대로 한 번씩만 callback에
  도달한다 — backpressure로 폐기되거나 두 번 전달되는 packet이 없다. §2의 PACKET mode 규칙과 §4의 managed queue
  규칙은 이 관찰로 확인한다.
- Dispatch context의 [routing ID](../00-foundation/02-glossary.ko.md#routing-id)는 recv 결과의 peer 식별 값과
  같다.
- Connector가 인증하고 packet을 보내면 session node에서 인증과 packet dispatch가 완료된다.
- Stream을 종료하면 pending request가 실패하고, 새 session에서 인증·bind한 뒤 messaging이
  재개된다.
- 기본 linger를 쓰고 deadline이 1초 이상 남은 정상 `Shutdown`에서, 연결을 유지하며 계속 읽는 client는 닫기 직전에 보낸 application message와
  `session-closing`을 차례로 받고, 공개 종료 사유로 `ServerDrain`을 본다. TCP, TLS, WS, WSS에서 같다.
- 다른 작업이 끝난 host의 `Shutdown`을 충분한 deadline으로 호출해 반환까지 잰다. Client가 없을 때와, 읽지도 닫지도 않는
  client가 100개 연결되어 있을 때 모두 `Stopped`/`None`으로 끝나고, 걸린 시간의 차이는 2초를 넘지 않는다.
- 시계를 조절하는 시험으로 [§7](#7-오류-경계)의 만료 확정을 확인한다. 연결은 2개이므로 상한은 128건이다. 앞의 두 항목에서는
  소켓이 비지 않게 한다.
  - 기한이 지난 뒤 다른 session의 frame 65건을 읽고 66번째로 읽은 것이 heartbeat인 session은 무수신으로 닫히지 않는다.
  - 아무것도 보내지 않는 session은 다른 session의 frame을 127건 읽을 때까지 닫히지 않고, 128번째를 읽으면
    `heartbeat_timeout`으로 닫힌다.
  - 기한 뒤에 시작한 수신 시도가 소켓이 빈 것을 확인하면 상한 전이라도 닫힌다.
  - Idle 기한은 heartbeat를 읽어도 늘어나지 않는다.

**등록**

- 같은 node에 session type을 둘 등록하면 startup이 설정 오류로 실패한다.
  [§3.2](#32-startup-검증)의 나머지 조건도 각각 같은 결과다.
- `MaxMessageSize`를 넘는 message를 보내면 session handler는 그 message의 어느 부분도 받지 않고
  연결이 종료된다. Server 측에 `EMSGSIZE`가 기록되고 client는 종료만 관찰한다.

**응답과 오류**

- Session이 만든 `Response`·`Error` header에는 packet name이 없고, client는 request sequence만으로
  매칭해 정상 완료한다.
- Handshake 실패와 socket 단위 오류는 session 오류 callback을 실행하지 않고 runtime monitoring에만
  기록된다.
- Session factory가 예외를 던지면, 기다리는 packet이 없을 때와 있을 때 각각 원래 예외가 Error로 한 번 기록된다. 연결이 살아 있으면 client는 `TransportError` 종료 사유로 끊김을 관찰하고, 첫 packet이 `Request`이면 그 전에 `Error(InternalFailure)` reply를 받는다. 같은 host의 다른 연결은 계속 동작한다.
- 연결 수립 처리와 첫 packet 처리를 겹치게 한 연결(지연 주입으로 순서를 강제)에서 session factory가 정확히 한 번 실행되고, 첫 packet은 그 session의 handler로 간다.
- `CONNECTION_READY`보다 먼저 읽은 packet은 session이 만들어진 뒤 읽은 순서로 전달되고, 그동안 permit을 쥔다. 다른 연결의
  packet은 permit이 남아 있으면 계속 처리된다.
- 끝난 연결의 늦은 packet은, 그 routing ID를 기억하고 있지 않아도 session factory와 session callback을 실행하지 않고
  permit을 반환한다.
- `CONNECTION_READY` 없이 heartbeat timeout이 지나거나 host가 종료되면 session factory와 session callback이 실행되지 않고
  permit이 모두 반환된다. 기한을 판정할 때 이미 도착해 있던 `CONNECTION_READY`는 session을 한 번 만든다.
- 다른 연결의 monitor event가 끊임없이 도착해도, CONNECTION_READY가 없는 연결의 기다림은 위 시간 안에 끝나고 permit이 반환된다.
- Core `DISCONNECTED` event로 끝난 session의 오류 callback에서 그 event의 `zlink_disconnect_reason_t`
  값을 읽을 수 있다. 공개 종료 사유 목록에 있는 값은 Core가 알린 값과 같고, 목록에 없는 값은 네 언어 모두 `UNKNOWN`(0)이다. 목록에 없는 값일
  때도 오류 callback과 disconnect callback이 한 번씩 실행되고 session이 정리된다.

**Actor로 이어지는 경로**

- 다른 MeshNode의 Actor를 bind하고 relay하면 physical STREAM socket은 session owner node에 남고,
  node 사이에는 command 38·24·36·51 record만 오간다. Actor relocation 중에는 여기에 command
  42·43·44가 더해지고, 그 밖의 record는 오가지 않는다.

---

[Session 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Session과 Actor binding](02-session-actor-binding.ko.md)
