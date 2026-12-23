---
title: "메시지 모델"
---

# 메시지 모델

[Foundation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 04. 상호작용 모델](04-interaction-model.ko.md) · [다음: 06. Framework API](06-framework-api.ko.md)

> Application이 보내고 받는 typed 메시지의 payload codec, `MessageContext`, global object
> reference JSON, application metadata와 ownership·크기 제한을 정의한다.

Framework envelope와 내부 multipart encoding은 모든 언어가 같은 wire schema와 golden
fixture를 사용하며, 각 언어 service runtime이 raw transport 위에서 이를 처리한다.
Application에는 이 형식을 노출하지 않는다.

## 1. Typed 메시지

Application은 payload type과 등록된 handler를 기준으로 메시지를 보낸다. Framework는 기본
typed JSON serializer를 사용해 payload를 encoding하고 수신 handler의 인자 type으로
decoding한다. 호출자는 메시지 type마다 codec, serializer registry, encoder 또는 decoder를
등록하지 않는다.

별도의 wire format이 필요한 package는 Framework가 정의한 codec extension을 사용할 수 있다.
extension은 host 단위 정책이며 업무 handler나 개별 send·request 호출에 반복해서 전달하지
않는다. Raw bytes를 직접 다루는 API는 transport 검사와 codec extension 구현에만 사용한다.

## 2. 메시지 종류와 완료

각 상호작용을 시작하는 public interface와 대상 선택 방식은
[상호작용 모델](04-interaction-model.ko.md)이 소유한다. 이 절은 메시지 *종류*를 정의한다. One-way 완료 경계는
[Submit과 완료 §4](../01-execution/01-submit-and-completion.ko.md#4-one-way-submit--admission-경계)가 정의한다.

| 종류 | 의미 | 완료 |
|---|---|---|
| Send | 대상 handler에 한 번 전달하는 one-way 메시지 | [Submit과 완료 §4](../01-execution/01-submit-and-completion.ko.md#4-one-way-submit--admission-경계)의 one-way 완료 경계를 따른다 |
| Request | 대상 handler가 reply 또는 오류를 반환하는 메시지 | reply, 오류, timeout 또는 cancellation로 한 번 완료된다 |
| [Logical Multicast](02-glossary.ko.md#logical-multicast) | target ChannelName의 각 MeshNode에서 조건에 맞는 Spot에 발행하는 메시지 | Source-local capacity를 확보해 publish를 시작하면 반환 데이터 없이 완료하며 target별 수를 monitoring에 집계하지 않는다 |
| [Classic fanout](02-glossary.ko.md#classic-fanout) publish | 독립 fanout channel의 subscriber에 발행하는 메시지 | Local publisher queue가 수락하면 반환 데이터 없이 완료하며 subscriber 수신은 확인하지 않는다 |
| STREAM send/request | 연결된 session에 보내는 one-way 메시지 또는 reply를 요구하는 메시지 | session sequence와 lifecycle 계약을 따른다 |

Request의 reply 상관관계는 transport가 발급한 operation ID 또는
[session sequence](02-glossary.ko.md#session-sequence)가 소유한다. Packet name이나 application
metadata를 reply matching key로 사용하지 않는다. Reply는 성공 payload와 Framework 오류 중
하나로 완료되며 같은 request를 두 번 완료할 수 없다.

### 객체 생성 요청

Object creation request는 일반 Send·Request와 다른 manager operation 입력이다.

Framework는 typed codec으로 encode한 최대 1 MiB payload의 immutable content reference와 hash를
placement reservation 전에 durable creation intent에 기록한다.

Factory는 logical key, ObjectGeneration과 creation attempt를 함께 받아 같은 attempt의
at-least-once 실행에도 같은 결과로 수렴해야 한다.

주소와 상태를 가진 논리 instance이며 실행 node가 바뀌어도 같은 ID로 접근할 수 있는
[Spot](02-glossary.ko.md#spot)의 생성과 초기화가 끝나 application message를 받을 수 있는
상태를 [Ready](02-glossary.ko.md#ready)라고 한다.

CAS loser는 creation request를 일반 message로 보내지 않는다. Ready commit 또는 fenced failure
cleanup이 끝날 때까지 content reference를 유지한다.

[ObjectGeneration](02-glossary.ko.md#objectgeneration), 같은 object incarnation에서 authority
owner가 바뀐 순서를 나타내는 [AuthorityOwnerGeneration](02-glossary.ko.md#authorityownergeneration),
attempt와
owner lease token은 Store fencing에만 사용하며 application message payload나 handler context에
포함하지 않는다.

## 3. MessageContext

일반 send·request와 Actor handler는 공통 `MessageContext`를 받는다. 이 context는 current
message의, 하나의 [RouteMesh](02-glossary.ko.md#routemesh) 물리 연결 그룹을 식별하는 이름인
nullable [MeshName](02-glossary.ko.md#meshname), message를 보낼 Channel 범위를 식별하는 이름인
nullable [ChannelName](02-glossary.ko.md#channelname), PacketName, ContentType, immutable
Metadata와 UTF-8 bytes 그대로 저장하는 nullable CorrelationId를 제공한다. CorrelationId는 send에서 null이고
request에서 non-null이다.

`receivedAt`은 Framework가 message 제출을 수락한 UTC wall-clock 시각이다. 원격 message에서는
Framework가 packet을 받아들인 직후, Actor·Spot serial executor에 넣기 전에 기록한다. 로컬
제출에서는 Framework가 제출을 수락한 시각을 기록한다. 이 값은 monotonic clock이 아니며,
이후 executor queue에서 기다린 시간에 따라 바뀌지 않는다.

MeshName은 RouteMesh와 Spot·Actor dispatch에서
non-null이며 ClientServer·STREAM에서는 null이다.

Connection cancellation은 universal context가 아니라 언어별 handler 인자나 Session 전용
context가 소유한다.

MeshName과 target RID를 함께 지정해 특정 MeshNode에 message를 보내는 방식인
[Node direct](02-glossary.ko.md#node-direct)는 `RouteMessageContext`, Logical Multicast는
`PublishMessageContext`, STREAM dispatch는 `SessionMessageContext`로 각 경로의 추가 정보를
제공한다.

Send·Request·SpotActor별 marker context는 제공하지 않는다. Actor request의 context에 reply
metadata·compression option을 두지 않으며 별도 reply call도 만들지 않는다.

Handler filter는 current `MessageContext` 정보와 공개 dispatch 종류를 함께 제공하는 filter
전용 context를 받는다. 이 값은 Node direct send/request, Channel send/request와 classic
fanout만 구분한다. Socket 종류, endpoint, Framework 내부 owner 분류와 dispatch descriptor는
노출하지 않는다. Filter가 적용되지 않는 Spot·Actor·Logical Multicast·STREAM context에는
dispatch 종류를 추가하지 않는다.

Object lifecycle Context와 현재 message의 MessageContext는 서로 다른 계약이다.

## 4. Global object reference JSON

`ActorRef`와 `SpotRef`의 typed JSON contract는 모든 언어에서 같은 property 이름과 JSON
type을 사용한다. 모든 property는 required이고 property 이름은 case-sensitive다. 중복
property, `null`, unknown property와 범위를 벗어난 generation은 거부한다. Deserialization은
ID와 route string을 표준 형태로 다듬지 않는다.

```json
{
  "actorId": "player-42",
  "objectGeneration": "17",
  "meshName": "game",
  "nodeRid": "game-node-0123456789abcdef0123456789abcdef"
}
```

```json
{
  "spotId": "room-42",
  "objectGeneration": "9",
  "meshName": "game",
  "nodeRid": "game-node-0123456789abcdef0123456789abcdef"
}
```

`actorId`와 `spotId`는 global logical ID이고 `meshName`과 `nodeRid`는 조회 시점의 location
snapshot이다. `objectGeneration`은 `"1"`..`"9223372036854775807"`의 leading-zero 없는 decimal
string이다. 숫자 token, 부호, 소수점과 exponent는 허용하지 않는다.

## 5. framework-json-v1 typed payload profile

Framework의 기본 typed application payload는 모든 언어에서 `framework-json-v1` profile을
사용한다. 이 profile은 application payload가 언어 경계를 넘어 같은 값으로 decoding되기 위한
public codec 계약이다.

- UTF-8 BOM은 허용하지 않는다.
- Property 이름은 대소문자를 구분한다.
- Enum은 계약에 선언한 이름(대소문자 구분)의 JSON string으로 표현한다. JSON number, 선언되지 않은 이름과
  숫자 ordinal을 담은 문자열은 거부한다. 선언된 이름이 없는 값은 encode하지 않고 실패한다.
- Property 순서와 의미 없는 whitespace는 의미가 없다.
- 중복 property와 누락된 required property는 거부한다.
- 알 수 없는 property는 무시한다.
- `null`은 계약이 nullable로 선언한 값에만 허용한다. Application DTO property는 기본값이 없으면
  required다. Nullable property도 누락되면 거부하지만 명시한 `null`은 허용한다. 누락을 허용하려면
  DTO에 기본값을 선언한다.
- Signed·unsigned 64-bit integer는 범위를 확인한 뒤 leading zero 없는 10진 문자열로 표현한다.
- 32-bit 이하 integer는 fraction이 없는 JSON number로 표현한다.
- Floating-point 값은 finite JSON number만 허용한다.
- Byte sequence는 padding을 포함한 RFC 4648 base64로 표현한다.
- Date, decimal, UUID와 언어별 custom type은 암묵적으로 변환하지 않고 계약이 정한 string
  또는 DTO로 표현한다.
- **Protobuf message는 이 profile의 값이 아니다.** 이 profile로 encode하는 값 자체나 그 안의 필드, 목록, map 또는 더
  깊은 곳에 Protobuf message가 있으면 encode는 실패하고 그 값을 보내지 않는다. Protobuf의 필드가 오류 없이 사라지는
  것을 막기 위해서다. Protobuf codec이 encode하는 최상위 Protobuf message에는 적용하지 않는다.
  - 서버의 send·request는 [`encode_error`](../06-observability/03-message-flow-tracing.ko.md)로 기록하고 호출자가 그
    실패를 받는다. Handler가 돌려준 reply는 [Handler 실패](04-interaction-model.ko.md#10-handler-실패)와 같이 요청자에게
    오류 reply로 끝난다. Stream Connector는 전송 전 검증 실패인 `ValidationFailed`로 끝낸다.
  - 오류 메시지에는 그 message의 type을 적고, 값 안에 있으면 message 자체로, 값 자체이면 Protobuf codec으로 보내야
    한다는 것을 적는다.
  - Decode할 type 자체가 Protobuf message type이면 decode도 실패한다.
  - C++는 Protobuf message type의 field를 `dto_traits`에 선언한 DTO를 이 profile로 encode하거나 decode하는 코드가
    compile에 실패한다.
  - Node.js는 [생성 message class](06-framework-api.ko.md#12-codec)의 instance로 판정하며, 같은 모양의 일반 객체는 일반
    객체로 encode한다.

| 언어 표현 | Required | 누락 허용 | Nullable |
|---|---|---|---|
| C++ `dto_traits` | 선언한 field. `std::optional<T>`도 nullable일 뿐 required 판정은 바꾸지 않는다 | DTO의 기본 생성 값이 기본값인 field를 `zlink::json::field(..., zlink::json::defaulted)`로 표시한다 | `std::optional<T>` field |
| C# | 기본값이 없는 생성자 parameter | 기본값을 선언한 생성자 parameter | NRT `?`를 붙인 reference 또는 `Nullable<T>` |
| Java record | 모든 component | `@ZLinkJsonOptional`로 표시한 component | 이름이 `Nullable`인 annotation(JSpecify type-use, JSR 305·Jakarta declaration)을 붙인 reference component. Primitive는 nullable이 아니다 |
| Kotlin | 기본값이 없는 primary-constructor property | 기본값을 선언한 property | `?`를 붙인 type |
| TypeScript | `?`가 없는 property. definite-assignment `!`도 required다 | `?`가 있는 property | Packet에 등록한 JSON schema의 `{ type: 'nullable', value }`. `?`는 누락 허용만 정한다 |

Required 여부와 nullable 여부는 독립적이다. 기본값이 있는 non-nullable property는 누락될 때
기본값을 사용하고 명시적 `null`은 거부한다. 기본값이 없는 nullable property는 `null`을 허용하고
누락은 거부한다.

Java record의 선택 component가 누락되면 primitive component는 Java 기본값을 사용하고 reference
component는 `null`을 사용한다.

특정 Framework DTO가 더 엄격한 property 집합을 정의하면 그 DTO 계약이 우선한다. 예를 들어
[§4](#4-global-object-reference-json)의 global object reference는 unknown property를 거부한다.

Property·enum 이름, unknown·required property 처리, nullable 조건, 숫자와 byte 표현을 바꾸면
기존 payload의 언어 간 decoding 결과가 달라지므로 breaking contract change다. Required 판정의
기본값을 정하는 이 개정도 이전 payload의 decoding 결과를 바꾸는 breaking change다. Actor·Spot
relocation adapter가 반환하는 opaque state bytes에는 이 profile을 적용하지 않는다.

## 6. Application metadata

Application metadata는 업무 payload와 별도로 전달하는 작은 key-value snapshot이다. Node
direct, [ChannelName](02-glossary.ko.md#channelname), global
[Spot ID](02-glossary.ko.md#spot-id) 하나를 지정해 해당 Spot에 send 또는 request를 전달하는
[Spot direct](02-glossary.ko.md#spot-direct), Actor와 STREAM send/request가 같은 계약을
사용한다.

| 항목 | 계약 |
|---|---|
| key와 value | UTF-8이며 NUL을 포함하지 않는다 |
| 전체 크기 | 최대 1024 bytes다. 크기는 [Wire protocol §4](../02-channel-transport/06-wire-protocol.ko.md#decode-검증과-크기-상한)의 한 가지 계산(entry마다 `ChannelHeader` field 13 encoding 길이의 합)으로 잰다 |
| 같은 key | outbound builder에서 마지막으로 설정한 값이 적용된다 |
| 수신 | handler context가 변경할 수 없는 [snapshot](02-glossary.ko.md#snapshot)을 제공한다 |
| lifetime | [handler turn](02-glossary.ko.md#handler-turn)이 끝날 때까지 유효하며 보관하려면 application이 복사한다 |
| malformed input | handler를 호출하지 않고 protocol 오류로 처리한다 |
| 예약 key | `__zlink.` 또는 `$zlink.`로 시작하는 key는 Framework 예약 key다(점까지가 prefix다. `zlink.x`와 `__zlinkx`는 예약 key가 아니다). 수신 snapshot에 넣지 않는다 |
| reply | request metadata를 자동으로 복사하지 않으며 일반 reply에 metadata setter를 제공하지 않는다 |

STREAM header metadata에는 Framework 제어 값과 application 값이 함께 실릴 수 있다. Framework는 예약 key가
있다는 이유만으로 STREAM frame을 거부하거나 header에서 지우지 않는다. 인증 ticket `$zlink.admission.ticket`처럼
Framework가 쓰는 header key는 그 값을 판정하는 제어 절차까지 그대로 전달한다
([인증 admission](../04-session/03-authentication-admission.ko.md)). Handler가 받는 application metadata
snapshot에는 두 예약 prefix의 key를 넣지 않으며, application metadata를 다른 node로 relay할 때도 같은 snapshot
규칙을 쓴다. Framework 제어·handoff metadata의 전달은 그 제어 절차가 소유한다
([Session–Actor binding §5](../04-session/02-session-actor-binding.ko.md#5-bind와-relay)). 예약 key를 snapshot에서
뺀 것은 protocol 오류가 아니며 handler 호출이나 message relay를 막지 않는다. 예약 key의 값이나 뺀 사실을 따로
기록하는 trace·metric·log는 두지 않는다.

Metadata의 내부 frame 배치와 encoding은 공개 계약이 아니다. Framework는 payload와 metadata의
경계를 유지하고, relay가 필요한 경로에서도 application이 frame을 조립하거나 parsing하게 하지
않는다.

## 7. 전달 규칙

| 경로 | metadata 전달 |
|---|---|
| [Node direct](02-glossary.ko.md#node-direct)와 ChannelName | source snapshot을 선택된 [MeshNode](02-glossary.ko.md#meshnode)의 handler context에 전달한다 |
| [Spot](02-glossary.ko.md#spot) | global Spot ID의 current [Ready](02-glossary.ko.md#ready) owner에 있는 application claim에 전달한다 |
| [Logical Multicast](02-glossary.ko.md#logical-multicast) | 같은 publish snapshot을 각 matching Spot handler에 전달한다 |
| Actor | Actor handler context에 전달하며 Spot callback을 거치지 않는다 |
| [STREAM session](02-glossary.ko.md#stream-session) — STREAM 연결 하나를 수락한 때부터 닫을 때까지 유지하는 서버 실행 단위 | session send/request context에 전달한다 |
| bound session에서 Actor로 relay | root metadata policy의 session-to-actor allowlist가 허용한 key만 전달한다 |
| Actor에서 bound session으로 relay | root metadata policy의 actor-to-session allowlist가 허용한 key만 전달한다 |

Framework가 새 request를 만드는 경우에는 원본 metadata를 자동 복사하지 않는다. 호출자가
현재 handler의 metadata를 명시적으로 넘긴 경우에만 새 outbound snapshot에 포함한다. 자동
전파가 필요한 trace 정보는 [메시지 흐름 상관관계](../06-observability/04-flow-correlation.ko.md)가 별도
Framework field로 관리한다.

## 8. Ownership과 크기 제한

Submit 호출이 반환되기 전까지 outbound builder와 payload는 호출자가 소유한다. Framework가
submit을 수락하면 필요한 payload와 metadata reference 또는 복사본을 operation lifetime 동안
유지한다. 호출자가 transport buffer, native message pointer 또는 multipart part의 lifetime을
관리하게 하지 않는다.

Handler에 전달된 message context, metadata와 payload view는 callback 동안 읽기 전용이다.
Application이 이를 정리하지 않으며 callback이 끝난 뒤 보관하려면 필요한 값을 복사한다.
Framework가 callback completion과 함께 수신 payload storage, reply correlation과 route
envelope의 lifecycle을 정리한다.

Framework가 수락한 message 하나는 typed payload를 최대 한 번만 역직렬화한다. 첫 typed
접근이 만든 값 또는 실패를 message가 보관하며, 같은 type이나 다른 type으로 다시 접근해도
codec을 다시 호출하지 않는다. 저장된 값이 새로 요청한 type과 맞지 않으면 언어별 type
mismatch로 끝나고, 첫 접근이 실패했다면 그 실패를 다시 전달한다. 읽기 전용 raw view를
얻거나 호출자가 명시적으로 byte 복사본을 만드는 동작은 이 typed 결과를 만들지 않는다.

Object creation이 pending인 동안에도 같은 ownership 규칙이 적용된다. 각 Spot의 현재 owner와
lifecycle 상태를 여러 node가 함께 확인하도록 보관하는 저장소인
[Location Store](02-glossary.ko.md#location-store) I/O와
[factory](02-glossary.ko.md#factory)가 caller의 payload object나 native buffer 수명에
의존하지 않도록 Framework service runtime이 immutable encoded payload를 content store에
고정한다. Ready 또는 fenced failure 뒤에는 해당 attempt가 소유한 payload storage를 한 번
해제한다.

Payload 최대 크기(encoded 크기 기준)는 대상 transport의, listener가 받을 수 있는 complete
transport message의 byte 상한인 [`MaxMessageSize`](02-glossary.ko.md#maxmessagesize)를 따른다.
이 값은
[Framework API](06-framework-api.ko.md)가 각 transport별로 정의한다. 전체 message가 이 상한을
넘으면 일부 part를 전달하지 않고 submit 또는 receive 전체가 실패한다. Logical Multicast의 target별 제출과 결과 집계는
[Spot 메시징](../03-spot-actor/02-spot-messaging.ko.md)이 정의한다.

## 9. 검증 요구

`MessageContext`, `ActorRef`·`SpotRef` JSON, application metadata builder·context와 submit·
receive 호출의 완료값만으로 다음을 확인한다. 각 항목은 test 하나로 이어진다.

**Message 모양**

- `ActorRef`·`SpotRef`의 JSON은 `actorId`/`spotId`, `objectGeneration`, `meshName`, `nodeRid`를
  모두 요구하고, 중복 property, `null`, unknown property 또는 범위를 벗어난 `objectGeneration`을
  담은 JSON은 거부된다.
- `framework-json-v1`으로 encode한 payload는 UTF-8 BOM, 중복 property와 누락된 required
  property를 거부하고, 알 수 없는 property는 무시한 채 decoding된다.
- Protobuf message를 필드, 목록, map과 두 단계 깊은 필드에 넣은 값은 encode에서 실패하고 그 값은 상대에게 전달되지
  않는다. Send, request, reply와 push에서 같고, reply에서 실패하면 요청자는 오류 reply를 받는다. 최상위 Protobuf
  message는 Protobuf codec으로 그대로 전달된다. C++는 compile 실패로 확인한다.
- 같은 request는 두 번 완료되지 않는다 — reply는 성공 payload 또는 Framework 오류 중 하나로
  정확히 한 번 도착한다.

**Metadata 제한**

- Application metadata 전체 크기가 [Wire protocol §4](../02-channel-transport/06-wire-protocol.ko.md#decode-검증과-크기-상한)의 계산으로 1024 bytes를
  넘으면 handler를 호출하지 않고 protocol 오류로 처리된다.
- 같은 key를 여러 번 설정하면 outbound builder에서 마지막으로 설정한 값만 handler context에
  도착한다.
- Handler가 받는 metadata snapshot은 변경할 수 없고, handler turn이 끝난 뒤에는 복사해 두지
  않으면 값을 다시 읽을 수 없다.
- Reply는 원본 request metadata를 자동으로 복사하지 않는다 — 호출자가 명시적으로 넘긴 값만
  새 outbound snapshot에 나타난다.

**Ownership**

- Submit 호출이 반환되기 전까지는 호출자가 outbound payload를 소유하며, 반환된 뒤에는 호출자가
  buffer 수명을 관리하지 않아도 된다.
- Handler에 전달된 message context·metadata·payload view는 callback이 끝난 뒤 보관할 수 없다 —
  필요하면 callback 동안 복사해야 한다.
- 같은 message를 같은 type이나 다른 type으로 여러 번 typed 접근해도 매번 같은 값(또는 같은
  실패)이 반환된다 — 첫 접근 뒤에는 codec이 다시 실행되지 않는다.

**크기 제한**

- Encode된 전체 message가 대상 transport의 `MaxMessageSize`를 넘으면 submit 또는 receive
  전체가 실패한다 — 일부만 전달되지 않는다.

---

[Foundation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 04. 상호작용 모델](04-interaction-model.ko.md) · [다음: 06. Framework API](06-framework-api.ko.md)
