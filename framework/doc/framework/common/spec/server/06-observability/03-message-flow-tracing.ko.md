---
title: "Message flow tracing"
---

# Message flow tracing

[Observability 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 02. Runtime metric](02-runtime-metrics.ko.md) · [다음: 04. Request correlation](04-flow-correlation.ko.md)

> message 한 건의 진행 기록(trace)과 그 attribute·기록 수준을 정의한다. 이 주제의
> 네 문서가 나누는 소유 범위는 [주제 목차 「2. 이 주제의 문서」](README.ko.md#2-이-주제의-문서)를 따른다.

## 1. 무엇을 확인할 수 있는가

이 문서는 message 한 건이 Framework의 어느 처리 단계에 도달했고 어디에서
실패했는지를 trace와 structured log로 확인하는 계약을 정의한다. Node, Channel,
message를 받는 논리 대상인 [Spot](../00-foundation/02-glossary.ko.md#spot), Actor와
STREAM은 같은 단계 이름, 처리 결과와 attribute 이름을 사용한다.
이 기록은 기존 message 전달과 완료 보장을 바꾸지 않는다.

Application은 기록 수준, 정상 흐름을 선택할 비율과 message byte 크기를 기록할지를
설정한다. Framework는 각 처리 경계에서 기록을 만들고, 표준 tracing과 structured
logging 경로에 전달한다. 표준 telemetry provider는 기록을 외부로 내보내지만
message 처리를 지연시키거나 결과를 바꾸어서는 안 된다. Framework public
interface에는 exporter, 저장소, observer와 event DTO를 노출하지 않는다.

Request와 reply를 같은 작업으로 연결하는 식별 정보인
[reply correlation](../00-foundation/02-glossary.ko.md#reply-correlation)과 여러 message가 같은
원인에서 이어졌음을 나타내는 `flow_id`의 생성·전파·수명은
[04. Request correlation](04-flow-correlation.ko.md)이 정의한다. 이 문서는 두 식별자를
기록에 넣는 조건만 정의한다.

## 2. 처리 단계

Framework는 일반 처리 단계를 `zlink.message_flow`로 기록한다. Payload 해석,
handler, reply 전달 경로나 protocol 분배가 실패하면 `zlink.dispatch_error`를
사용한다. 두 `event_id` 문자열은 모든 언어에서 같다.

### 2.1 Message flow 단계

| `phase` | 이 기록이 뜻하는 처리 경계 |
|---|---|
| `received` | Message가 Framework의 수신·분배 경계에 도착했다. |
| `admitted` | Target application queue가 message를 수락했다. |
| `dispatched` | Typed application handler가 실행을 시작했다. |
| `completed` | Reply가 없는 one-way handler가 terminal 상태로 끝났다. |
| `replied` | Request handler가 response 또는 error reply를 만들었다. |
| `sent` | Source의 local transport가 outbound 제출을 수락했다. |
| `reply_received` | Outbound request가 terminal reply를 받았다. |
| `backpressured` | 송신 경로나 queue의 공간이 부족한 [backpressure](../00-foundation/02-glossary.ko.md#backpressured)가 발생했거나 제한 시간까지 공간을 확보하지 못했다. |
| `dropped` | 정책에 따라 message를 전달 대상에서 제외했다. |

```mermaid
sequenceDiagram
    participant Source
    participant Transport
    participant Queue
    participant Handler
    Source->>Transport: 전송을 수락한다(sent)
    Transport->>Queue: 수신하고 queue가 수락한다(received, admitted)
    Queue->>Handler: handler 실행을 시작한다(dispatched)
    Handler-->>Source: reply를 만들고 수신한다(replied, reply_received)
```

`sent`는 remote handler가 message를 받았다는 뜻이 아니다. `admitted`도 handler가
실행을 마쳤다는 뜻이 아니다. Request는 `reply_received`에 도달해야 caller가
terminal reply를 받은 것이다.

논리 Channel 범위를 식별하는 [ChannelName](../00-foundation/02-glossary.ko.md#channelname)과 그 안의
수신 대상을 고르는 [topic](../00-foundation/02-glossary.ko.md#topic)으로 여러 Spot에 message를
전달하는 [Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast)와 별도 PUB/SUB
경로로 event를 전달하는 [Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout)은
subscriber별 결과를 확인하지 않는다. 따라서 두 방식은 message-flow trace를 만들지
않는다.

### 2.2 기록하는 public 동작

Framework는 다음 경계에 §2.1의 단계를 적용한다.

- MeshName과 target RID로 node 하나를 지정하는
  [Node direct](../00-foundation/02-glossary.ko.md#node-direct)와, 여러 MeshNode가 참여해 node와
  Channel message를 주고받는 범위인
  [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)·ClientServer Channel의 제출, 수신,
  handler 분배와 reply
- Global Spot ID로 message를 보내는 [Spot direct](../00-foundation/02-glossary.ko.md#spot-direct)의
  application queue 수락과 handler 완료
- Instance Spot의 source 조회, 생성 message 제출, target의 생성 권한 확보,
  application 처리를 열기 전 대기, application queue 수락과 one-way drop
- Actor queue 수락, handler 완료와 relocation terminal result
- [STREAM session](../00-foundation/02-glossary.ko.md#stream-session)의 수신, Actor handler 분배,
  reply와 현재 session에 연결된 송신
- Request timeout, cancellation, runtime 종료와 handler 분배 오류

Wrapper와 transport는 같은 terminal trace를 중복해서 제출하지 않는다. Request의 terminal
기록은 surface마다 [§6](#6-완료-실패와-수명)의 전달 경계에 정확히 한 번 제출한다. Actor payload는 Spot의 handler
분배 단계로 기록하지 않는다.

## 3. 공통 attribute

모든 기록은 다음 닫힌 값과 포함 조건을 사용한다. 따라서 서로 다른 언어에서 만든
기록도 같은 기준으로 검색하고 비교할 수 있다.

### 3.1 모든 언어가 공유하는 닫힌 값

Message가 send, request, response, error 또는 control 중 어떤 처리 방식을
사용하는지를 [message kind](../00-foundation/02-glossary.ko.md#message-kind)라고 한다. 다음 값은
대소문자를 포함하여 모든 언어에서 같아야 한다.

| Attribute | 허용 값 |
|---|---|
| `surface` | `node`, `channel`, `spot`, `instance_spot`, `actor`, `stream`, `actor_relocation`, `classic_fanout` |
| `message_kind` | `send`, `request`, `response`, `error`, `control` |
| `outcome` | `succeeded`, `failed`, `backpressured`, `dropped`, `cancelled`, `shutdown` |
| `channel_route_kind` | `route_mesh`, `client_server` |
| `activation_state` | `activating`, `ready`, `closing` |

`shutdown`은 runtime이 종료 중이어서 새 operation을 받지 않는
[상태](../00-foundation/02-glossary.ko.md#shutdown)를 뜻한다.

`zlink.message_flow`에서 실패, backpressure 또는 drop의 원인을 기록할 때 `reason`은
다음 값 중 하나다.

`backpressure`, `stale_target`, `target_closed`, `shutdown`, `location_unavailable`,
`activation_rejected`, `activation_timeout`, `session_creation_failed`.

`session_creation_failed`는 STREAM 연결의 session 객체 생성이 실패해 그 packet을 전달하지 못한 경우다([STREAM session §7](../04-session/01-stream-session.ko.md#7-오류-경계)). 그 앞의 세 값은 각각 Instance Spot의 위치를 찾지 못한 경우, 새 Spot 생성을 거부한
경우와 제한 시간 안에 생성을 마치지 못한 경우를 나타낸다. Instance Spot close와
lease fencing은 `target_closed`로 기록한다.

`zlink.dispatch_error`는 항상 `outcome=failed`를 사용한다. `reason`은 다음 값 중
하나다.

`no_handler`, `decode_error`, `handler_exception`, `invalid_frame`,
`reply_path_missing`, `unexpected_reply`, `backpressure`, `stale_target`,
`shutdown`, `session_creation_failed`, `encode_error`.

`encode_error`는 송신 측이 application message를 wire bytes로 인코딩하지 못해 보내지 못한 경우다 —
예를 들어 nullable로 선언하지 않은 필드가 null이거나 값이 wire 형식의 범위를 넘는 경우다
([Message model](../00-foundation/05-message-model.ko.md)). 이 실패는 §2.1의 `sent` 경계에 이르기 전이므로
`zlink.message_flow` 단계 기록은 남기지 않고, 송신하려던 packet과 flow로 `zlink.dispatch_error`를
한 번 기록한다. `phase`는 넣지 않고 `action=fail_caller`다 — send·request 호출자는 같은 실패로 끝난다.
기록에는 message type 이름을 담고, 오류 메시지에는 field 경로를 담는다. Handler 안에서 보낸 경우 그 실패가
handler 실패로 이어지면 handler 쪽 기록(`handler_exception`)은 별도로 남긴다.

기존 admission·Message Follow 규칙이 local dispatch 대상을 확정한 뒤 그 대상의 packet handler 조회만
실패하면 `no_handler`다. 그 규칙이 대상 Actor·Spot·node 또는 유효한 target route가 없다고 확정해 전달을
끝내면 `stale_target`이다. 대상이 있는지는 packet이 지정한 dispatch 대상과 그 경로에 적용되는 identity·fence
규칙으로 판단하며, Follow가 진행 중이면 대상 부재를 terminal 실패로 확정하지 않는다. 이 구분은
`zlink.dispatch_error`와 [runtime metrics의 message drop](02-runtime-metrics.ko.md#5-one-way-message-drop)에
쓴다. `zlink.message_flow`의 reason은 위의 닫힌 목록을 따른다.

| `action` | Framework가 실패를 처리한 결과 |
|---|---|
| `reply_error` | Reply 전달 경로가 있는 request에 error reply를 보냈다. |
| `fail_caller` | Local call을 terminal failure로 끝냈다. |
| `drop` | Reply가 없는 one-way operation을 더 처리하지 않았거나, [보낼 자리를 기다리던 ClientServer reply](../02-channel-transport/03-client-server-channel.ko.md#reply-wait)를 버렸다. |

### 3.2 Attribute 포함 조건

| Attribute | 포함 조건과 의미 |
|---|---|
| `event_id` | 모든 기록에 포함한다. 값은 `zlink.message_flow` 또는 `zlink.dispatch_error`다. |
| `timestamp` | 모든 기록에 포함한다. Framework가 해당 경계를 관찰한 시각이다. |
| `phase` | `zlink.message_flow`에 포함한다. |
| `surface`, `message_kind`, `outcome` | 모든 message-flow 기록에 포함한다. |
| `reason` | 실패, backpressure 또는 drop 원인이 있을 때 포함한다. |
| `action` | `zlink.dispatch_error`에 포함한다. |
| `error_type`, `error_message` | Dispatch 실패에 exception 또는 error 값이 있을 때 두 값을 함께 포함한다. `error_type`은 그 값의 runtime type 이름이고 `error_message`는 진단 message다. `error_message`는 구현이 정한 최대 길이 안에서 제한하며 secret과 stack trace를 넣지 않는다. |
| `channel_name` | 논리 Channel 주소가 있을 때 포함한다. |
| `channel_route_kind` | `surface=channel`에만 포함한다. `classic_fanout`에는 포함하지 않는다. |
| `mesh_name` | Node direct 또는 RouteMesh 범위가 있을 때 포함한다. |
| `server_rid` | ClientServer Server가 message를 받은 뒤의 기록에 자기 RID를 포함한다. Client의 기록에는 없다. Core가 Server를 고르고 그 결과를 알리지 않기 때문이다. |
| `source_rid`, `target_rid` | Routed hop에 해당 identity가 있을 때 포함한다. |
| `packet_name` | Typed handler를 찾는 [packet name](../00-foundation/02-glossary.ko.md#packet-name)이 있을 때 포함한다. |
| `topic`, `spot_id`, `actor_id` | 해당 surface가 논리 target을 사용할 때 포함한다. |
| `stream_session_id` | STREAM session의 수신, 그 수신에서 시작된 분배, 해당 session으로 가는 reply·push 기록에 포함한다. 값은 서버가 이미 가진 해당 session의 routing ID를 소문자 16진수 문자열로 표기하며, 한 session의 로컬·원격 기록에서 같은 값을 사용한다. 서버 기록 사이의 상관에만 사용하며 클라이언트에 전달하지 않는다. |
| `instance_spot_type`, `activation_state` | Instance Spot 처리에 해당 값이 있을 때 포함한다. |
| `correlation_id` | Request와 terminal reply를 연결할 때 포함한다. |
| `flow_id`, `flow_origin` | 같은 원인에서 이어진 message 흐름을 기록할 때 두 값을 함께 포함한다. |
| `message_size_bytes` | `Detailed` level에서 message size 기록을 켰을 때만 포함한다. |
| `duration_seconds` | Operation 또는 handler의 terminal 기록에서 경과 시간을 제공할 때 포함한다. |

`channel_route_kind`, `mesh_name`과 `server_rid`는 handler를 찾거나 target을 선택하는
입력이 아니다. Trace에는 payload, application
[metadata 값](../00-foundation/02-glossary.ko.md#metadata-snapshot), native handle, raw frame와 exception
object를 넣지 않는다.

#### Structured log 대체 표기

Structured log를 대신 제공하는 구현은 `zlink flow:` prefix와 다음 key를 그대로
사용한다.

`event`, `phase`, `surface`, `kind`, `mesh`, `channel`, `channel_route`, `source_rid`,
`target_rid`, `server_rid`, `packet`, `topic`, `spot`, `instance_type`,
`activation_state`, `actor`, `session`, `corr`, `flow`, `origin`, `outcome`, `reason`,
`error_type`, `error_message`, `size`.

Logical Multicast와 Classic fanout의 정상 publish·subscriber delivery는
`zlink.message_flow`를 만들지 않는다. Classic fanout subscriber의 local dispatch에서
handler가 없으면 `surface=classic_fanout`, `message_kind=send`, `outcome=failed`,
`reason=no_handler`, `action=drop`인 `zlink.dispatch_error`를 subscriber process의
logger provider에 기록한다. 이 record에는 `channel_route_kind`를 넣지 않고
publisher별 delivery 결과로 되돌리지 않는다. Logical Multicast의 remote target 하나에
대한 routed 제출이 실패하면 publisher process가 같은 방식으로 `surface=spot`,
`message_kind=send`, `outcome=failed`, `action=drop`인 `zlink.dispatch_error`를
`target_rid`·`topic`과 함께 기록한다 — `reason`은 target route가 없거나 준비되지 않았거나
닫힌 경우 `stale_target`, 그 밖에는 `backpressure` 또는 `shutdown`이다. 이 record도 publish
terminal이나 publisher별 delivery 결과로 되돌리지 않는다.

## 4. 기록 범위 설정 — level과 sampling

Application은 diagnostics level을 다음 네 값 중 하나로 설정한다.

| Level | Framework가 기록하는 범위 |
|---|---|
| `Off` | Message flow와 dispatch error를 기록하지 않는다. |
| `Errors` | Dispatch error, backpressure와 drop만 기록한다. Message-flow tracing은 꺼져 있어 `flow_id`를 만들거나 전파하지 않는다([04 「4」](04-flow-correlation.ko.md#4-flow를-만드는-시점)). |
| `Normal` | Error와 §2.1의 주요 단계를 기록한다. |
| `Detailed` | `Normal` 기록에 message byte 크기와 terminal 경과 시간을 추가할 수 있다. |

기본값은 `Errors`다. Message size 설정은 payload 내용이 아니라 byte 크기만 추가하며 기본값은
꺼짐이다.
Diagnostics level은 metric 기록을 끄지 않는다.

Sampling rate는 정상 흐름 중 기록할 비율이며 `0.0..1.0` 범위다. 범위를 벗어난 값은
startup 또는 public 인자 오류로 처리한다. Framework는 `flow_id`의 hash로 정상
흐름을 선택하므로 같은 흐름의 hop은 모두 기록하거나 모두 제외한다.
`zlink.dispatch_error`, `backpressured`와 `dropped`는 sampling하지 않는다.
`flow_id`가 없으면 RouteMesh에 참여해 message를 보내거나 받는 runtime node인
[MeshNode](../00-foundation/02-glossary.ko.md#meshnode)의 generation과 local sequence로
기록 여부를 결정한다.

다음 C#은 공통 동작을 설명하는 발췌다. 다른 언어에 같은 signature를
요구하지 않으며 정확한 .NET 선언은
[.NET topology monitoring](../languages/dotnet/interfaces/10-topology-monitoring.ko.md)이
정의한다.

```csharp
public interface IZLinkDiagnosticsOptions
{
    IZLinkDiagnosticsOptions SetLevel(ZLinkDiagnosticsLevel level);
    IZLinkDiagnosticsOptions SetSampleRate(double rate);
    IZLinkDiagnosticsOptions IncludeMessageSizes(bool include);
}
```

```csharp
options.ConfigureDispatch().Diagnostics
    .SetLevel(ZLinkDiagnosticsLevel.Normal) // 오류와 주요 처리 경계를 기록한다.
    .SetSampleRate(0.1)                     // 같은 정상 흐름은 함께 선택하고 10%만 기록한다.
    .IncludeMessageSizes(false);            // Payload 내용과 byte 크기를 모두 기록하지 않는다.
```

Public configuration은 level, sampling rate와 message size 포함 여부만 제공한다.
Exporter, logger provider와 저장 backend는 표준 telemetry configuration이 소유한다.

## 5. 실행 중 기록 수준 변경과 비용 규칙

Application은 process를 다시 시작하지 않고 diagnostics level을 바꿀 수 있다. 시작할
때 지정한 level은 초기값이며, 실행 중 변경은 process 안의 모든 Node, Channel,
Spot, Actor와 STREAM 처리에 함께 적용한다. Surface마다 별도 toggle을 제공하지
않는다. 각 언어의 public interface는 process의 현재 level을 읽고 바꾸는
runtime control을 제공해야 한다.

변경은 message 처리를 기다리게 하지 않는 원자적 상태 변경이어야 한다. 각 처리
지점은 trace용 데이터를 만들기 전에 현재 level을 한 번 확인한다. 변경된 level을
확인한 처리 지점부터 새 설정을 적용한다. 변경 전에 이미 telemetry queue에
들어간 기록은 전달하거나 버릴 수 있다. Level을 다시 켜도 이전 처리 단계의 기록을
나중에 만들지 않는다.

**`Off`에서는 message마다 찍는 hot path가 log message를 만드는 비용 자체를 없앤다.**
현재 level을 확인하는 읽기와 분기 외에는 trace 전용 작업을 하지 않는다.

- Event 객체와 attribute collection을 만들지 않는다.
- 문자열을 조합하거나 timestamp와 경과 시간을 수집하지 않는다.
- Payload와 metadata를 복사하거나 크기를 계산하지 않는다.
- Sampling hash와 trace 전용 `flow_id`를 계산하지 않는다.
- Structured log message를 만들거나 형식화하지 않는다.
- Telemetry queue item 또는 내부 전달 message를 만들거나 queue에 넣지 않는다.
- Logger, observer, exporter와 telemetry provider를 호출하지 않는다.

따라서 log provider에서 출력만 막는 구현은 `Off` 계약을 만족하지 않는다. Provider
호출 직전이 아니라 message hot path의 첫 trace 분기에서 종료해야 한다.

**Message마다 찍는 hot path는 `if (enabled(outcome))`로 감싸 event도 lambda도 만들지
않는다.** 실패·abort 등 드문 전이는 lazy 형태(`trace(outcome, build)` /
`traceLazy`)로 gate를 통과한 뒤에만 event를 만든다. Lazy 형태는 호출부에서 `if`를
없애 주지만 lambda 하나를 할당하므로(C++는 인라인되어 할당이 없다), hot path에서는
lazy 형태라도 `if`로 한 번 더 감싸 lambda 생성까지 막는다. 문자열 연결을 gate
앞에서 실행하는 호출부는 만들지 않는다.

**언어별 재량** — gate를 표현하는 방법은 언어마다 다르다. C++는 template lambda,
.NET은 보간 문자열 handler와 `Func<>`, Java는 `Supplier<>`, Node는 thunk를 사용한다.
관찰되는 결과 — diagnostics level이 `Off`일 때 문자열·event·lambda 중 어느 것도 만들지 않아
비용이 0인 것 — 이 같으면 방법은 재량이다. 새 trace를 추가한 뒤 level이 `Off`인
상태에서 그 경로가 문자열·event·lambda 중 어느 것도 만들지 않는지를 호출부 코드로
확인하는 것이 이 재량의 확인 기준이다.

## 6. 완료, 실패와 수명

Trace의 `sent`, `admitted`, handler 완료와 reply 수신은 서로 다른 완료 경계다. Trace
기록 자체가 성공했는지는 message operation의 완료 조건에 포함하지 않는다.
Timeout, cancellation과 shutdown은 원래 message operation의 계약에 따라 결과를
정하며 tracing은 retry나 route 재선택을 추가하지 않는다. Tracing은 routing,
handler 분배와 lifecycle 결정을 바꾸지 않는다.

**Message 처리는 telemetry provider를 기다리지 않는다.** 각 process는 telemetry 전달
경계 하나를 둔다. Trace를 만든 처리 지점은 기록 한 건의 불변 snapshot을 이 경계에
넘기는 데서 끝난다. Logger, span, observer, exporter와 telemetry provider의 호출과
provider failure 처리는 이 경계의 실행 자원에서만 한다. 이 실행 자원은 application
worker, completion 처리, deadline scheduler와 runtime status 전달에 쓰는 자원이 아니다.
Provider 유무의 판정은 telemetry 전달 경계 하나가 소유한다. Provider가 없으면 trace만을 위한
allocation을 하지 않는다.

| 상황 | 규칙 |
|---|---|
| 보관 | 실행 중인 한 건을 빼고 아직 provider에 전달하지 않은 기록을 최대 8192건 보관한다. 실행 자원에 넘겼지만 provider가 아직 받지 않은 기록도 이 한도에 포함한다. 이 한도는 public 설정이 아니다. 전달 대기 중인 기록이 이미 있으면 기록을 넘기는 처리 지점은 실행 자원을 다시 깨우지 않는다. |
| 포화 | 한도가 차면 정상·오류·drop 기록을 구분하지 않고 새 기록을 버리고, 버린 건수를 `zlink.observability.events.overflow`(`source=message_flow`)에 반영한다. 기록을 넘기는 처리 지점은 기다리거나 다시 시도하지 않고 provider를 호출하지 않는다. |
| Provider failure | Message operation failure가 아니다. 경계의 수명 동안 logger, trace와 fallback 역할마다 첫 실패 한 번만 실패한 provider가 아닌 application의 fallback logger 또는 process stderr에 기록하고(기록 하나는 한 줄이다. 실패 메시지의 줄바꿈(CRLF, CR, LF)은 하나마다 `\n` 두 글자로 바꾼다), 그 뒤 실패는 횟수에만 반영한다. 실패한 fallback은 다시 호출하지 않는다. Fallback 기록의 실패도 message operation 결과, dispatch와 lifecycle을 바꾸지 않는다. |
| Host 종료 | Host가 telemetry lease를 놓으면 그 host의 기록 제출을 닫는다. 그 뒤 제출한 기록은 버리고, 놓기 전에 받은 기록은 대기 순서대로 전달한다([Observability §1](README.ko.md#1-무엇을-관찰할-수-있는가), [Host relocation §14](../05-location-relocation/05-host-relocation-flow.ko.md#14-shutdown과-relocate의-경쟁)). 종료로 버린 기록은 overflow에 세지 않는다. 실행 중인 provider 호출의 완료를 기다리거나 강제로 끝내지 않는다. 그 호출은 불변 snapshot과 provider만 참조하고 host runtime을 참조하지 않는다. |

이 문서에서 trace 또는 dispatch error를 "정확히 한 번 기록한다"는 이 문서의 기록 생성 조건을
만족한 기록 한 건을 이 경계에 정확히 한 번 제출한다는 뜻이다. 그 기록도 포화와 host 종료
규칙에 따라 버려질 수 있다.

Node에서 이 경계의 실행 자원은 worker thread이며, 경계는 여러 기록을 한 번에 worker로 넘길 수 있다. Framework는 이 worker를 만들 때 표준
telemetry bootstrap의 preload 설정(`--require`·`--import`) 상속을 유지하며, 그 worker에
설치된 provider에만 기록을 전달한다. 이 경계는 worker가 bootstrap을 마친 뒤 게시한 provider
유무를 사용한다. 그 결과가 게시되기 전에는 trace 기록을 생성하거나 제출하지 않으며, 이때
생성하지 않은 기록은 overflow로 세지 않는다. 기록 제출과 message 처리·host lifecycle은
이 결과를 기다리지 않는다.

C++ application logging의
async 설정(용량과 `block`을 포함한 overflow 정책)은 이 경계에 적용하지 않는다.

Trace attribute에는 진단에 필요한 식별자만 넣으며 message 처리가 끝난 뒤 caller
buffer나 runtime object를 참조하지 않는다. `correlation_id`, `flow_id`와
`flow_origin`의 소유권과 수명은
[04. Request correlation](04-flow-correlation.ko.md)을 따르며, 세 값을 metric label로
사용하지 않는다.

Instance Spot의 one-way 생성 실패는 `surface=instance_spot`, `phase=dropped`로
정확히 한 번 기록하며, 숨은 request나 replay를 만들지 않는다.

Relocation seal 보관소가 수락한 one-way session Actor relay를 전달하지 못하면
([Session과 Actor binding §8.1](../04-session/02-session-actor-binding.ko.md#81-seal-held-message와-route-전환))
`surface=stream`, `phase=dropped`, `outcome=dropped`로 정확히 한 번 기록한다. `reason`은 §3.1의 값만 쓴다:
transport 용량 때문에 제출하지 못하면 `backpressure`, seal timeout으로 Session을 닫았으면 `target_closed`, route 적용 또는 abort 뒤 target route가 current가 아니거나
target이 없으면 `stale_target`, runtime 종료면 `shutdown`이다. Relay request는 이 기록 대상이 아니며 request
terminal trace가 결과를 기록한다.

## 7. 검증 요구

공개 표면(`event_id`, `phase`, `surface`·`message_kind`·`outcome`·`reason`·`action`,
attribute key, diagnostics level·sampling rate 설정 interface)만으로 다음을 확인한다.
각 항목은 contract test 하나로 이어진다.

**닫힌 값과 attribute**

- 모든 언어가 같은 `event_id`, phase, surface, message kind, outcome, reason, action과
  attribute key를 사용한다.
- 설정을 생략하면 diagnostics level은 `Errors`이고 message size 기록은 꺼져 있다. Level만
  `Detailed`로 설정해도 `message_size_bytes`를 포함하지 않는다.
- Payload와 application metadata 값이 trace나 structured log에 나타나지 않는다.
- Logical Multicast와 Classic fanout이 message-flow trace를 만들지 않는다.
- Classic fanout의 subscriber-local handler 누락이 `surface=classic_fanout`,
  `reason=no_handler`, `action=drop`인 dispatch error를 만들고 `channel_route_kind`를
  포함하지 않는다.
- Handler 예외로 만든 dispatch error가 trace와 structured log 양쪽에 `error_type`과
  `error_message`를 함께 남기고, `error_message`가 구현의 최대 길이를 넘지 않으며
  secret과 stack trace를 담지 않는다.
- Logical Multicast의 remote target별 routed 제출 실패가 publisher process에서
  `surface=spot`, `message_kind=send`, `outcome=failed`, `action=drop`, 해당
  `target_rid`·`topic`과 분류된 `reason`을 가진 dispatch error를 만들고 publish
  terminal이나 delivery 결과를 바꾸지 않는다.
- 각 request surface가 terminal trace를 정확히 한 번 기록한다.
- Instance Spot의 one-way 생성 실패를 `surface=instance_spot`, `phase=dropped`로
  정확히 한 번 기록하고, 숨은 request나 replay를 만들지 않는다.
- Seal 보관소가 수락한 one-way session Actor relay의 전달 실패를 `surface=stream`, `phase=dropped`로 정확히 한 번 기록한다.
- 같은 ChannelName을 사용하는 RouteMesh와 ClientServer 경로를 `channel_route_kind`로
  구분하되 application handler가 이 값을 요구하지 않는다.

**Level 변경과 `Off` 비용**

- 실행 중 level을 `Off`와 다른 값 사이에서 바꾸면 변경 뒤의 처리 지점부터 새
  level을 적용한다.
- 실행 중 tracing을 끈 뒤 새 처리 지점이 기존 flow 정보를 context나 outbound
  envelope에 추가하지 않고, 다시 켠 뒤에는 지나간 처리 단계에 되돌려 적용하지
  않는다.
- Level이나 sampling으로 기록하지 않는 경로에서는 trace·log에 payload·metadata가 나타나지
  않는다. `Off` 경로의 allocation·queue·호출부 비용 조건은 §5의 규칙 문단이 내부 확인 조건으로
  소유한다.

**Provider와 public interface**

- Telemetry provider failure가 handler 분배, reply와 lifecycle 결과를 바꾸지 않는다.
- Public interface에 exporter, 저장소, observer callback, runtime error sink와 raw
  event DTO가 나타나지 않는다.

---

[Observability 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 02. Runtime metric](02-runtime-metrics.ko.md) · [다음: 04. Request correlation](04-flow-correlation.ko.md)
