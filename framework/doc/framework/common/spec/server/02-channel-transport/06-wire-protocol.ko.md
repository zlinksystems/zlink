---
title: "Service wire protocol"
---

# Service wire protocol

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 05. Transport liveness](05-transport-liveness.ko.md) · [다음: 07. Service wire schema dialect](07-schema-dialect.ko.md)

> **이 장이 답하는 것** — node 사이에 오가는 byte 형식과 command 목록.
>
> **계약 소유** — `framework/runtime/wire/schema/service-wire-v1.schema.json`이 command ID, frame
> 배치, field 관계와 검증 순서를 정하는 유일한 기준이다. 다른 구현이 상호운용을 위해 의존하는
> byte 배치(frame 순서, field 순서, 크기 상한, enum 값)는 이 장에서 **계약 서술**이다 — schema와
> 다르면 schema에 맞춰 이 장을 고친다. 그 byte를 만드는 절차(어느 함수가 buffer를 재사용하고
> codec을 언제 생성하는가)는 **구현 서술**이다 — schema가 바뀌면 절차도 따라간다. 이 장은
> 문장마다 결정·재량 표시를 따로 붙이지 않는다. 모든 command와 field 규칙이 schema가 소유한
> 계약이기 때문이다.
>
> **함께 보는 계약** — [계층 경계와 식별자](../00-foundation/08-layering.ko.md) ·
> [Location runtime](../05-location-relocation/01-location-runtime.ko.md) ·
> [Redis Relocation Store](../05-location-relocation/03-relocation-store-redis.ko.md) ·
> [Transport liveness](05-transport-liveness.ko.md) ·
> [Relocation handoff 상태 전이](../05-location-relocation/04-relocation-flow.ko.md)

| 절 | 다루는 내용 |
|---|---|
| [1. Schema와 생성 경계](#1-schema와-생성-경계) | 규범 generated-codec 기준, 계층별 형식 소유, schema 관례, validator, Location Store authority key 형식 |
| [2. Record framing과 decode](#2-record-framing과-decode) | multipart frame 구성, decode 검증, payload 크기 상한 |
| [3. Command space](#3-command-space) | 53개 command 목록과 역할, Message Follow와 session 교체 notification |
| [4. Admission과 connection fence](#4-admission과-connection-fence) | hello/admit/reject 절차, DescriptorRevision ordering, ClientServer 방향 |
| [5. Service liveness](#5-service-liveness) | livenessProbe/Ack 주기, Classic fanout beacon, subscriber ready 판정 |
| [6. Typed application message JSON](#6-typed-application-message-json) | `framework-json-v1` profile 규칙 |
| [7. Durable authority와 explicit creation](#7-durable-authority와-explicit-creation) | generation 분리, creation record, factory 실패 처리 |
| [8. Instance Spot cold activation recovery](#8-instance-spot-cold-activation-recovery) | Missing+Instance intent envelope, 동일 target의 최초 activation recovery, User Spot terminal service operation |
| [9. Maintenance capture와 relocation envelope](#9-maintenance-capture와-relocation-envelope) | Retiring seal, byte reservation gate, relocation envelope encode |
| [10. Relocation, Actor membership과 Ready](#10-relocation-actor-membership과-ready) | authority phase state machine, aggregate relocation commit, Ready 시점 |
| [11. Request terminal identity](#11-request-terminal-identity) | OperationId·ReplyRouteId, terminal completion 추적, root replacement |
| [12. 검증 요구](#12-검증-요구) | schema self-test·generated codec·golden fixture로 확인하는 관찰 결과 |

> §7~§11은 durable authority, cold activation recovery, relocation manifest·CAS, membership과
> Ready, terminal identity를 다룬다. 내용이 05-location-relocation·03-spot-actor 주제와
> 직접 겹치므로, 재배치 여부는 그 주제를 재작성할 때 다시 판단한다. 이 장에서는 문장 정리만
> 하고 절을 옮기지 않는다.

## 1. Schema와 생성 경계

### 규범 생성 기준

`framework/runtime/wire/schema/service-wire-v1.schema.json`은 Framework service wire의 유일한 규범
기준이다. 이 schema가 command ID, frame·logical stream layout, enum 값, field bound, durable format과
semantic constraint를 고정한다. C++·.NET·JVM·Node.js의 각 codec과 상수 surface는 이 schema에서
생성해야 한다. surface별로 생성된 구현으로 교체를 끝낼 때까지는 기존에 손으로 작성한 codec을
전환 구현으로 유지한다. 새 wire surface 또는 변경한 wire surface는 반드시 생성을 거쳐야 하며 새 손작성
encode/decode 경로를 추가해서는 안 된다.

따라서 wire 차이는 review를 거친 schema 변경으로만 생길 수 있다. Runtime은 source에서 layout을 갈라
정의하거나, local compatibility encoding을 추가하거나, schema field를 다르게 해석해서는 안 된다. Schema
self-test, generated-asset check, decoder-fixture check와 schema의 golden fixture가 언어 간 conformance
수단이다. 생성된 모든 codec과 교체 전의 전환 손작성 codec은 선언한 같은 bytes와 failure를 만들고
받아들여야 한다.

Channel envelope header는 service wire schema가 아니라 `framework/runtime/wire/schema/channel-header-v1.proto`가
규범 기준이다. 네 runtime의 header codec은 이 `.proto`에서 공식 protobuf 생성기로 만들며 손으로 쓴
encode/decode 경로를 두지 않는다. Header의 값 검증과 형식 변경 규칙은
[ClientServer Channel §5.3](03-client-server-channel.ko.md#53-application-record-계약)이 소유한다.

### 생성 코드의 소유 범위와 모듈 경계

생성 코드가 무엇을 하고 Runtime과 어떻게 이어지는지는 네 runtime이 모두 같은 규칙을 따른다.

- **service wire schema에서 만든 생성 코드는 schema가 정한 byte 형식의 encode·decode, 상수, schema가 정한
  검사만 한다.** Message 소유권, relocation 상태 계산, 완료와 취소 결정은 Runtime이 소유한다. 생성 코드가
  이런 결정을 가지면 schema를 바꾸지 않고도 wire 동작이 달라지는 곳이 하나 더 생기기 때문이다.
- **Runtime이 생성 코드를 호출하고, 생성 코드는 Runtime의 형식을 참조하지 않는다.** 의존은 Runtime에서
  생성 코드로 한 방향이다. Runtime 자체 형식과 생성된 형식 사이의 변환은 Runtime이 소유한다.
  생성 코드가 Runtime 형식에 의존하면 생성 코드만 따로 빌드할 수 없기 때문이다.
- **생성된 형식은 애플리케이션 공개 API에 나타나지 않는다.** 애플리케이션이 wire 형식 변경에 묶이지
  않게 하기 위해서다.
- **각 언어는 생성 코드를 Runtime과 따로 빌드하는 단위에 둔다.** 이 단위에는 schema에서 생성한 파일만
  넣고 손으로 쓴 코드를 넣지 않는다. 생성 코드가 Runtime에 의존하지 않는다는 규칙을 빌드가 확인하게
  하기 위해서다. 단위의 모양과 그 안의 형식의 공개 범위는 구현별 재량이다. 생성 파일을 직접 고치지
  않았는지는 위 생성 결과 대조 검사가 확인한다.
- **한 surface의 손으로 쓴 codec은 그 surface를 생성 함수로 바꾸는 변경에서 함께 지운다.** 바꾸려면 그
  언어의 시험이 해당 command의 golden fixture를 읽어 통과해야 한다. 옛 경로를 남기면 같은 bytes를
  만드는 곳이 둘이 되어 한쪽만 고쳐질 수 있기 때문이다.

golden fixture는 언어마다 같은 bytes와 같은 결과를 만드는지 확인하는 정답 파일이다.

- **golden fixture는 bytes와 그 decode 결과(정상 값과 failure)만 고정한다.** Runtime이 어느 시점에 어떤
  값을 고르는지는 그 동작을 소유한 스펙과 각 runtime 시험이 확인한다.
- **bytes나 decode 결과가 틀린 wire 결함을 고칠 때는 수정 전 구현에서 실패하는 입력을 golden fixture에
  먼저 추가한다.** 기존 입력이 수정 전에도 통과했다면 같은 결함이 다시 들어와도 시험이 잡지 못하기
  때문이다. 기존 입력이 이미 그 결함을 잡았다면 새 입력은 필요 없다.

### 저장소 경계와 버전 고정

canonical wire와 그 생성물은 `zlink-wire` 저장소가 소유하고, 각 언어 Runtime은 그 저장소의 생성 모듈을 참조한다.

- **service wire schema, golden fixture, 언어별 생성기 설정은 `zlink-wire` 저장소가 소유하고 Runtime 저장소에 사본을 두지 않는다.** 규범과 정답 파일이 두 곳에 있으면 한쪽만 바뀌어 네 언어가 서로 다른 bytes를 기준으로 삼을 수 있기 때문이다.
- **언어별 생성 모듈, 곧 위에서 Runtime과 따로 빌드하는 단위는 `zlink-wire` 저장소가 소유하고, Runtime 쪽 단위는 그 모듈을 참조하는 의존으로 둔다.** Runtime 저장소가 생성 모듈의 사본을 두면 그 사본을 직접 고친 변경이 대조 검사에 걸리지 않기 때문이다.
- **각 언어 Runtime은 `zlink-wire`의 버전 tag로 고정한 생성 모듈만 참조한다.** branch나 경로로 참조하면 Runtime의 빌드가 schema 변경을 검토 없이 받아들이게 되기 때문이다. wire를 바꾸려면 `zlink-wire`에서 schema 변경을 검토해 새 tag를 만들고, Runtime이 그 tag로 참조를 올린다. 고정한 tag가 다른 커밋을 가리키도록 바뀌면 Runtime 빌드가 실패한다.
- **생성 결과 대조 검사와 schema self-test는 `zlink-wire`의 검사 절차가 실행한다.** 생성기와 생성 파일이 같은 저장소에 있어야 생성 파일을 직접 고친 변경을 그 자리에서 발견할 수 있기 때문이다.
- **Runtime 저장소의 언어별 codec 시험은 고정한 tag의 golden fixture를 읽어 같은 bytes와 같은 결과를 확인한다.** 이 시험이 언어별 codec의 conformance를 확인하므로, 교차언어 시험은 형식이 아니라 relocation 순서와 reply 도착 같은 동작을 확인한다.

### 계층별 규범 형식

| 계층 | 규범 형식 | 소유자와 해석 |
|---|---|---|
| Location Store record | canonical JSON envelope | [Location runtime §2.4](../05-location-relocation/01-location-runtime.ko.md)가 JSON record의 byte 배치를 정확히 정의하며 provider는 opaque bytes로 취급한다. |
| ClientServer application record | protobuf `ChannelHeader` channel envelope | Client가 send/request를 시작하고 Server가 handler 실행과 reply를 담당하는 단방향 service 경계인 [ClientServer Channel](../00-foundation/02-glossary.ko.md#clientserver-channel)([상세](03-client-server-channel.ko.md))의 application-record 계약이 이 envelope의 값 검증과 의미를 소유한다. |
| Internal mesh command와 relocation 직접 전송 stream | `service-wire-v1.schema.json` binary format | 생성된 codec이 command frame을 소유하며 `relocation-envelope-v1`은 그 big-endian logical stream이다. |
| Application payload bytes | opaque, application 소유 bytes | Framework는 선언한 envelope 경계만 검증하며 bytes에 업무 의미를 부여하지 않는다. |

### Machine-readable schema 관례

생성기 입력은 언어별 추론 모델이 아니라 현재 schema다. schema의 최상위 키, `types[].kind`별 byte
배치, `$ref`·`$bound`·`when`·`constraints` 같은 keyword의 평가 규칙은
[07. Service wire schema dialect](07-schema-dialect.ko.md)가 소유한다. 이 장은 그 규칙을 다시 적지
않는다.

Generator는 schema에서 모든 layout kind의 encoder·decoder, layout 안의 conditional·constraint 검사,
generated asset과 fixture를 생성한다. 최상위 semantic constraint 중 runtime 검사로 생성되는 범위는
[07 §8.2](07-schema-dialect.ko.md#82-semanticconstraints)가 정한다. 아직 생성되지 않는 layout이 있어도 private syntax나 손으로 작성한
codec 예외를 도입하지 않는다 — schema를 확장하고 generator를 그에 맞춘다.

### Validator

생성기와 fixture builder는 파일을 만들기 전에 validator를 실행한다.

```bash
node framework/runtime/wire/gen/validate-service-wire-schema.mjs \
  --self-test framework/runtime/wire/schema/service-wire-v1.schema.json
```

Wire major는 `1`이고 required capability는 `framework-service-v14`이다. Schema와 golden fixture가 다르거나
validator가 undefined type, 중복 ID, 잘못된 enum·bound·conditional field를 발견하면 build를 중단한다.

### Location Store authority key 형식

객체가 지금 어느 node에 있는지 기록하는 저장소를
[Location Store](../00-foundation/02-glossary.ko.md#location-store)라고 한다. Actor와, 주소와 상태를 가지고
실행 node가 바뀌어도 같은 global ID로 계속 접근할 수 있는 논리 instance인
[Spot](../00-foundation/02-glossary.ko.md#spot)의 authority key를 만드는 규칙도 같은
schema와 golden fixture가 고정한다.

| 객체 | key 형식 |
|---|---|
| Actor | `zla1:a:<byte-length>:<encoded-ActorId>` |
| [Spot](../00-foundation/02-glossary.ko.md#spot) | `zla1:s:<byte-length>:<encoded-SpotRid>` |

- MeshName은 key에 포함하지 않으며 authority payload의 current placement attribute로만 저장한다.
- Percent encoding은 RFC 3986 unreserved byte만 그대로 두고 나머지는 uppercase hex로 표현한다.

## 2. Record framing과 decode

### Frame 구성

ROUTER routing identity는 raw binding이 소비하는 transport envelope다. Service codec은 이를 application frame에
복사하지 않는다. Service record는 다음 순서의 multipart로 구성한다 — 이 순서와 각 frame의 byte 배치는 다른
구현이 상호운용을 위해 그대로 의존하는 계약 서술이고, 그 bytes를 만드는 절차는 schema에서 생성한 codec이
소유하는 구현 서술이다.

```text
frame 0                     frame 1              그다음 frame
+------------------------+  +----------------+  +------------------------+
| head prefix (5 byte)   |  | metadata       |  | typed payload envelope |
| + command body         |  | flag 0x01일 때 |  | command이 허용할 때    |
+------------------------+  +----------------+  +------------------------+
   항상 있다                  flag가 정한다        command이 정한다
```

Frame 0 맨 앞 5 byte는 모든 record가 같다.

```text
byte    0      1      2         3          4
     +------+------+---------+----------+---------+
     | 0x5A | 0x4D |    1    | command  |  flags  |
     |  'Z' |  'M' |  major  |    ID    | 비트 합 |
     +------+------+---------+----------+---------+
      \___ magic ___/       각 1 byte
```

이어지는 command body의 배치는 schema의 `commands[].body` 선언 순서를 따른다. 2 byte 이상인
정수는 모두 big-endian이다.

Flags는 뒤에 무엇이 더 붙는지를 정한다.

| 비트 | 이름 | 세우면 | 비우면 |
|---|---|---|---|
| `0x01` | `metadata` | frame 1에 metadata frame이 **반드시 있다** | metadata frame이 있으면 거부한다 |
| `0x02` | `boundSession` | command body 뒤에 bound session tail이 붙는다 | 붙지 않는다 |
| `0x04` | `sourceSpotId` | 같은 tail에 source Spot RID가 붙는다 | 붙지 않는다 |
| `0x08` | `extension` | command body에 extension이 붙는다 | 붙지 않는다 |
| `0x10` | `unreliable` | command body 끝에 `channel u8`이 붙고 그 송신은 비신뢰다(채널마다 최신 1건) | 신뢰 송신이다 |

이 flag들은 schema가 허용하거나 요구한 command에서만 사용할 수 있다. 정의하지 않은 flag, frame
수, conditional tail 또는 trailing byte가 있으면 application dispatch 전에 protocol error로
거부한다.

수신 record를 protocol error로 거부할 때 transport가 원래 request의 reply 경로를 제공하고
schema에 따라 command와 유효한 correlation을 확보할 수 있으면, runtime은 application
dispatch 없이 command 20의 `ProtocolError`/`requestProtocolError` terminal을 보낸다.
이를 확보할 수 없으면 record를 폐기하고 protocol error를 관측한다. 호출자는 reply 없이
자신의 deadline으로 완료할 수 있다. One-way record에는 reply를 보내지 않으며, correlation
0이나 추측한 값을 사용하지 않는다.

### Decode 검증과 크기 상한

- Decoder는 allocation 전에 complete record 길이, item count, UTF-8 validity와 모든 bound를 검사한다.
- Application metadata의 크기는 어느 command가 싣든 한 가지 계산으로 잰다. [ClientServer Channel §5.3](03-client-server-channel.ko.md#53-application-record-계약)처럼 entry 하나를 `ChannelHeader` field 13으로 encoding한 길이(field tag와 length prefix 포함)를 모든 entry에 대해 더하고, 그 합이 1,024 byte를 넘을 수 없다. Metadata frame을 쓰는 command(16·17·23·24·25·39)도 frame을 decode한 entry에 같은 계산을 적용한다. 그래서 한 command에서 받아들인 metadata는 Message Follow 등으로 다른 command(예: 39 → 21·22)에 옮겨도 상한 안에 있다.
- Metadata frame 자체의 길이 상한 1,024 byte는 decode 전 allocation 방어용이다. Metadata가 유효한지는 위 계산으로만 판단한다.
- Application payload의 schema 절대 상한은 `applicationPayloadAbsoluteBytes`인 4,294,966,774 byte다.
- 여러 runtime node가 이름으로 서로를 찾아 message를 주고받는 연결 그룹인
  [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)의 ServerServer에서는 schema·wire 표현
  절대 상한만 적용하고 Framework-level message-size 상한은 두지 않는다.
- ClientServer에서 실제로 허용하는 payload 크기는 schema 절대 상한과 `normalizedEffectiveMaxMessageBytes`에서 실제 envelope overhead를 뺀 값 중 작은 값이다.
- Application payload에는 별도의 숨은 16 MiB 고정 상한을 적용하지 않는다.

ClientServer complete-message 상한은 startup admission에서 정한다.

- Sender는 local과 remote의 `normalizedEffectiveMaxMessageBytes` 중 작은 값을 사용하고 receiver는 자신의 admitted 상한을 사용한다.
- 이 값은 admitted connection lifetime 동안 바꿀 수 없으며, allocation 전에 적용한다.
- 양쪽 상한이 32 MiB이면 complete message가 32 MiB 이내인 17 MiB payload를 허용한다.
- RouteMesh admission에는 이 field를 싣지 않으며 SS sender·receiver는 이 값으로 message를 거절하지 않는다. HWM과 protocol 표현 한계는 별도 자원·wire guard로 유지한다.

### Typed payload envelope

Typed payload는 packet name, contract 정보와 serializer payload를 하나의 envelope로 보존한다. Application code에
raw frame 조합, codec table 또는 maintenance field를 노출하지 않는다.

### Framework multipart application profile

여러 Framework message part를 하나의 application payload로 전달하는 service messaging command에서는 outer
application envelope에 공통 profile을 사용한다. 이 envelope의 packet name은 `ZLinkFrameworkMultipart`이고 content type은
`application/x-zlink-multipart`로 고정한다. 실제 application message의 bytes는 envelope의 payload 안에
있는 part 순서로 그대로 보존한다. part는 opaque bytes이며, 이 profile은 part별 packet name이나
content type을 wire에 싣지 않는다.

Actor creation처럼 command 자체가 별도의 application-payload envelope를 정의한 operation은 이 profile의
대상이 아니다. 그 operation의 packet name과 content type은 해당 operation 계약을 따른다.

Payload의 byte 배치는 다음과 같다.

```text
+-------------+  +--------------+------------------+  +--------------+-----+
| part count  |  | part 0 길이  | part 0 bytes     |  | part 1 길이  | ... |
| u32 (>= 1)  |  | u32          | 길이만큼 opaque  |  | u32          |     |
+-------------+  +--------------+------------------+  +--------------+-----+
                 \____________ part count번 반복 ____________________/
```

Part count는 1 이상이어야 한다. Decoder는 결과 list를 만들기 전에 count가 남은 bytes로 표현할 수 있는지
확인하고, 각 length가 남은 범위를 넘지 않는지 확인한다. 모든 part를 읽은 뒤 남은 bytes가 있으면 거부한다.
Framework는 part의 내용을 업무 의미로 해석하지 않고 원래 bytes를 각 Message로 복원한다.

이 profile의 count·length, outer envelope, content-type frame과 Framework metadata를 Framework의 별도
Application byte HWM으로 다시 계산하지 않는다. Core의 byte charge는 complete message가 binding/Framework로
dequeue되는 시점에 끝나며, decode된 payload는 Framework의 일반 소유권 규칙을 따른다. Framework는 receive/claim
전에 application job queue permit을 확보하여 handler admission을 job 개수로 제한한다.

### Actor typed message profile

Actor에게 보내는 typed message인 `actorSend`(24)와 `actorRequest`(25)는 application payload에
[Framework multipart application profile](#framework-multipart-application-profile)을 쓰고, 그 안의 part를
다음과 같이 구성한다. Header 형식은 [STREAM header](../../stream-connector/32-stream-connector.ko.md#42-header)
하나다. Session에서 Actor로 relay되는 message도 같은 header를 쓰므로, Actor가 받는 message의 header 형식은
경로와 관계없이 하나다.

| Message | Part 구성 |
|---|---|
| `actorSend`·`actorRequest` | part 0은 STREAM header이며 packet name을 담는다. kind는 `actorSend`에서 `Send`, `actorRequest`에서 `Request`다. part 1은 header의 codec으로 만든 payload다. |
| `actorRequest`에 대한 command 20 reply의 payload | part는 하나이며 [STREAM frame](../../stream-connector/32-stream-connector.ko.md#41-frame) 전체다. Header kind는 `Response` 또는 `Error`이고 packet name은 비어 있다. `Error`의 payload와 codec은 [error payload](../../stream-connector/32-stream-connector.ko.md#53-error-payload)를 따른다. |

- 받는 쪽은 part 0을 STREAM header로만 decode한다. Decode에 실패한 message는 invalid frame으로 처리하며,
  header bytes를 packet name이나 다른 header 형식으로 다시 해석하지 않는다.
- Handler 부재 같은 dispatch 오류와 application 오류도 `Error` header를 가진 STREAM frame으로 reply한다.
  Header 없이 payload만 보내지 않는다.
- Reply의 상관관계는 command 25의 `correlation`이 소유한다. STREAM header의 `request_seq`로 reply 대상을 정하지 않는다.

## 3. Command space

Wire v1은 다음 ID를 사용한다. `7..15`, `32`, `35`, `41`, `45`와 `56..255`는 reserved이며
다른 의미로 재사용하지 않는다. 괄호 안의 이전 command 이름은 호환 진단용 이름일 뿐 decode하거나
전송하는 command가 아니다.

| ID | Command | 계층 | application payload | 사용할 수 있는 flag | 역할 |
|---:|---|---|---|---|---|
| 1 | `hello` | infrastructure | 없음 | — | 이 연결을 받아 달라고 자기 descriptor를 제안한다 |
| 2 | `admit` | infrastructure | 없음 | — | selected connection 승인 |
| 3 | `reject` | infrastructure | 없음 | — | admission 거부 |
| 4 | `update` | infrastructure | 없음 | — | admitted descriptor revision 갱신 |
| 5 | `livenessProbe` | infrastructure | 없음 | — | 현재 connection의 round-trip 확인 |
| 6 | `livenessAck` | infrastructure | 없음 | — | 같은 probe ID 응답 |
| 16 | `nodeSend` | application | 필수 | `metadata` | node one-way |
| 17 | `nodeRequest` | application | 필수 | `metadata` | node request |
| 18 | `channelSend` | application | 필수 | — | channel one-way (RouteMesh connection 전용) |
| 19 | `channelRequest` | application | 필수 | — | channel request (RouteMesh connection 전용) |
| 20 | `reply` | infrastructure | 선택 | — | request terminal result (RouteMesh connection 전용) |
| 21 | `spotSend` | application | 필수 | — | Spot one-way |
| 22 | `spotRequest` | application | 필수 | — | Spot request |
| 23 | `logicalMulticast` | application | 필수 | `metadata` | logical multicast |
| 24 | `actorSend` | application | 필수 | `metadata`·`boundSession`·`sourceSpotId` | Actor one-way |
| 25 | `actorRequest` | application | 필수 | `metadata`·`boundSession`·`sourceSpotId` | Actor request |
| 26 | `actorLookup` | infrastructure | 없음 | — | Actor route lookup |
| 27 | `actorDestroy` | infrastructure | 없음 | — | Actor destroy coordination |
| 28 | `actorJoin` | infrastructure | 선택 | — | Actor가 어느 Spot에 속하는지 나타내는 [Actor membership](../00-foundation/02-glossary.ko.md#actor-membership) proposal |
| 29 | `actorLeft` | infrastructure | 없음 | — | Actor leave commit |
| 30 | `relocationReady` | infrastructure | 없음 | — | temporary queue·Restore와 relay 수신 준비 reply |
| 31 | `relocationData` | infrastructure | 없음 | — | capture 뒤 ingress-hold relay record 전달 |
| 32 | reserved (`relocationAck`) | — | — | — | 제거된 per-message ACK·numeric high-water command |
| 33 | `replyRelay` | infrastructure | 선택 | — | terminal completion relay |
| 34 | `relocationCutover` | infrastructure | 없음 | — | boundary 전 relay 전송 완료를 알리는 one-way control |
| 35 | reserved (`relocationComplete`) | — | — | — | 제거된 target completion reply command |
| 36 | `boundSessionSend` | application | 필수 | `unreliable` | bound, STREAM client connection 하나를 수락한 때부터 닫을 때까지 유지하는 서버 실행 단위인 [STREAM session](../00-foundation/02-glossary.ko.md#stream-session) egress. `unreliable`(`0x10`)이 서면 비신뢰 송신이며 command body 끝(`expected_binding_generation` 뒤)에 `channel u8`이 붙는다(수신 노드는 그 session 연결의 비신뢰 경로로 보낸다, [stream-connector §5.1](../../stream-connector/32-stream-connector.ko.md#51-message-kind)). 배치는 wire schema가 소유한다 |
| 37 | `actorJoined` | infrastructure | 없음 | — | Actor join commit |
| 38 | `boundSessionBind` | infrastructure | 없음 | — | Session binding 요청 · 중복 bind의 콘텐츠 판정은 Session–Actor binding §6이며, 거부 메시지는 command 20의 `streamBind` rejection tail로 반환한다 |
| 39 | `instanceSpot` | application | 필수 | `metadata` | logical Instance Spot operation |
| 40 | `relocationPrepare` | infrastructure | 없음 | — | temporary queue 설치·final-stage(과 선택적 base-stage) payload manifest 선언·relay 준비 request |
| 41 | reserved (`relocationReserved`) | — | — | — | 제거된 relocation별 capacity reservation ACK |
| 42 | `sessionRelocationSeal` | infrastructure | 없음 | — | session ingress seal 요청 |
| 43 | `sessionRelocationSealed` | infrastructure | 없음 | — | Session seal 응답 |
| 44 | `sessionRelocationRoute` | infrastructure | 없음 | — | target route switch 또는 source의 relay-ready accepted 전 abort를 적용하는 one-way Session route update control |
| 45 | reserved (`sessionRelocationRouted`) | — | — | — | 제거된 Session route 적용 응답 command |
| 46 | `replyRelayAck` | infrastructure | 없음 | — | relayed terminal result ACK |
| 47 | `userSpotCreate` | infrastructure | 없음 | — | 미리 확보한 자리에 remote User Spot을 만든다 |
| 48 | `userSpotClose` | infrastructure | 없음 | — | 지정한 세대의 remote User Spot만 닫는다 |
| 49 | `actorCreate` | infrastructure | 없음 | — | 미리 확보한 자리에 remote Actor를 만든다 |
| 50 | `messageFollow` | infrastructure | 없음 | — | relay 성공 뒤 source runtime에 보내는 위치 cache 무효화 통지 |
| 51 | `boundSessionReplaced` | infrastructure | 없음 | — | 새 binding 확정 뒤 이전 session에 보내는 교체 통지 |
| 52 | `relocationState` | infrastructure | 없음 | — | source memory에서 target으로 직접 전달하는 payload chunk 전송(base·final stage) |
| 53 | `relocationFailed` | infrastructure | 없음 | — | 대응하는 `relocationPrepare`에 대한 assembly·준비 실패 명시 reply |
| 54 | `boundSessionClose` | infrastructure | 없음 | — | current binding의 physical connection close를 Session owner에 요청한다 |
| 55 | `instanceSpotFollow` | application | 필수 | `metadata` | Message Follow로 전달하는 Ready Instance Spot one-way(operation ID 0, reply route 없음). [Location runtime §7.3](../05-location-relocation/01-location-runtime.ko.md#73-이전-owner로-도착한-message를-새-owner에게-전달한다) |

표의 "계층"·"application payload"·"사용할 수 있는 flag" 열은 schema 선언을 그대로 옮긴 것이다.
**application 계층 command만 application handler로 들어간다.** infrastructure command는 runtime이
자기들끼리 주고받으며 application queue에 넣지 않는다. 알 수 없는 command, 반대 direction의
infrastructure command와 topology에서 허용하지 않은 command도 마찬가지로 넣지 않는다.

Command별 body 배치와 direction은 schema의 closed definition을 따른다.

### 3.1 Message Follow notification

#### Body 구성

`messageFollow`는 응답을 기다리지 않는 infrastructure record다. flags와 application payload를 허용하지 않으며,
service record 하나에 version `1`과 길이로 닫힌 body를 담는다. body에는 source route, target route, hop count,
relay 시점의 queue count·byte, 원래 operation ID와 원래 reply route ID가 들어간다. 두 queue 값은
포화 방식으로 기록하는 `u32` 진단 snapshot이다. `UINT32_MAX`는 실제 건수 또는 queue byte가 이 값
이상이라는 뜻이며, 이 snapshot을 payload admission 판단에 사용하지 않는다.

#### Route 검증

- source와 target route는 같은 object kind와 object identity를 가져야 한다.
- 각 route에는 object generation, target node RID와 generation, authority owner generation, owner lease generation이 들어가며, 수신자는 source route의 target node가 현재 admitted peer인지 먼저 확인한다.
- hop count는 1..8만 허용한다. Control envelope 하나는 최대 16 MiB다. 이 envelope 상한과 포화
  진단값은 보관한 payload queue의 message 수 또는 저장 byte 상한으로 사용하지 않는다.
- 다른 object를 가리키거나 route fence가 맞지 않는 record는 application dispatch 전에 protocol error로 끝낸다.

#### 통지 중복 억제

`messageFollow` 통지의 route cache 무효화와 중복 억제 규칙은
[Routing §2.5](../03-spot-actor/08-routing.ko.md#25-이전-owner-route에-도착한-message)가 정한다.

### 3.2 Bound session 교체 notification

`boundSessionReplaced`는 [Session–Actor binding §6](../04-session/02-session-actor-binding.ko.md#6-rebind와-이전-연결-교체)의
중복 bind 결정이 받아들임이고 새 Actor binding을 current로 확정한 뒤 이전 session owner에 보내는 one-way
infrastructure record다. Actor authority source fence와 이전 session owner의 lifecycle·binding identity를
전달하며 flags, application payload와 ACK를 사용하지 않는다. 보내는 node가 Actor authority target과 일치하는지
확인하고, 받는 node에서는 이전 session owner identity를 local target fence로 검사한다. 전송과 이전 owner의
callback·연결 종료는 새 bind terminal을 지연시키거나 되돌리지 않는다. 이전 owner는 retired identity와
일치하는 record만 적용한다. 이전 session의 종료 시점(callback terminal 뒤 `100 ms`)은
[Session·Actor binding §14](../04-session/02-session-actor-binding.ko.md)가 소유한다.

## 4. Admission과 connection fence

### Admission 절차

- RouteMesh와 ClientServer는 `hello → admit|reject`로 current physical connection을 service route로 승인한다.
  REJECT 뒤의 route·peer 상태는 [MeshNode §7.1](../03-spot-actor/03-mesh-node.ko.md)이 정한다.
- Manual 구성의 lifecycle token은 예측하기 어려운 난수를 만드는 [CSPRNG](../00-foundation/02-glossary.ko.md#csprng)로 만든 non-zero opaque equality token이다.
- 숫자 크기로 새 값을 판단하지 않으며 current physical connection의 handover와 liveness로 이전 token을 차단한다.

### DescriptorRevision ordering

- `DescriptorRevision`만 같은 lifecycle에서 strictly increasing ordering을 가진다.
- 같은 revision의 같은 bytes는 멱등하고, 같은 revision의 다른 bytes나 낮은 revision은 protocol error다.
- `update`가 바꿀 수 있는 값은 기존 channel weight, runtime state, placement capacity와 maintenance wave뿐이다.
- RID, topology, security identity, capability, application version과 normalized message 상한은 connection을 다시 admit해야 바뀐다.

### Physical connection replacement

Remote runtime이 endpoint, identity, membership, weight와 상태를 발견할 수 있도록 게시하는 등록
정보인 [Descriptor](../00-foundation/02-glossary.ko.md#descriptor)의 RID, security identity와 lifecycle
generation은 service admission의 expected 값이다. Descriptor intent와 admission은
[Transport liveness §5](05-transport-liveness.ko.md#5-ready와-장애-판정)가 정하고,
physical pipe 선택·교체는 [Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.ko.md#101-선택-route-관찰)이 소유한다.

### ClientServer 방향

- ClientServer connection은 application이 붙인 채널 이름인 [ChannelName](../00-foundation/02-glossary.ko.md#channelname) 하나와 client-to-server 방향을 고정한다.
- ClientServer connection에서 service wire record는 infrastructure command에만 사용한다. client는 `hello`를 Core request로 시작하고 liveness 쌍을 주고받으며, server는 그 hello request의 reply leg로만 `admit`/`reject`를 돌려주고 `update`와 liveness를 push한다.
- ClientServer connection의 application record는 service wire command를 사용하지 않는다. 네 runtime이 channel messaging에 공유하는 channel envelope — `[protobuf ChannelHeader, payload]` 두 frame record — 를 탄다. request는 Core request envelope을 타고 response/error는 그 reply leg로 돌아오며, one-way command는 plain send다. `channelSend`(18)/`channelRequest`(19)와 command 20 reply는 RouteMesh connection에서만 오간다. RouteMesh의 `channelSend`(18)/`channelRequest`(19)와 `spotSend`(21)/`spotRequest`(22)가 싣는 application payload의 첫 part도 같은 `ChannelHeader`다.
- ClientServer application metadata의 내부 wire 표현은 [ClientServer Channel §5.3](03-client-server-channel.ko.md#53-application-record-계약)이 정한다.
- RouteMesh의 `channelSend`(18)·`channelRequest`(19)·`spotSend`(21)·`spotRequest`(22)는 application metadata를 application payload 첫 part인 `ChannelHeader`의 metadata(field 13)에만 싣고, 값 검증·정렬·1,024 byte 계산은 [ClientServer Channel §5.3](03-client-server-channel.ko.md#53-application-record-계약)을 따른다. 이 네 command의 service-wire `metadata` flag(`0x01`)는 0이며, 별도 metadata frame이나 header와 frame 중 하나를 고르는 처리는 없다. flag가 1인 record는 protocol error다. 다른 application command의 metadata 표현은 이 규칙으로 바뀌지 않는다.
- node 여럿이 이름으로 서로를 찾는 [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)의 record를 ClientServer connection에 재사용하거나 반대로 재사용하면 protocol error다.

## 5. Service liveness

### Probe와 Ack 주기

Probe 주기와 ACK 판정은 [Transport liveness §3](05-transport-liveness.ko.md#3-routemesh와-clientserver)이 정한다.
Probe, ACK와 timer는 infrastructure reserve에서 처리하며 application queue나 handler에 전달하지 않는다.
- **probe와 ACK는 admitted 물리 connection의 현재 epoch를 타며, 그 epoch는 connection lifetime 동안 안정적이다.** `livenessProbe`와 그 `livenessAck`은 admission이 확립한 peer identity와 connection generation으로 보낸다(`scope: admitted-physical-connection-lifetime`). 이미 live 물리 connection에서 admitted된 peer에 대한 중복 re-dial이나 반복 `hello`/`admit`은 idempotent다 — admitted connection을 무효화하지도, connection generation을 회전시키지도 않는다. superseded되었거나 아직 전달되지 않은 generation(상대의 live pipe가 인식하지 못하는 값)으로 stamp된 probe·ACK를 보내는 것은 결함이며, 상대는 이를 현재 admitted connection의 record로 인정하지 않고 조용히 버린다. Peer deadline에 미치는 영향은 [Transport liveness §3](05-transport-liveness.ko.md#3-routemesh와-clientserver)이 정한다. 새 connection generation은 Core의 선택 route가 새 route generation으로 바뀔 때만([Transport liveness §5](05-transport-liveness.ko.md#5-ready와-장애-판정)) 발급하며, 변경 없는 descriptor로 이미 admitted된 peer의 매 inbound admission record마다 발급하지 않는다.

### Classic fanout beacon

받는 쪽이 응답하지 않는 단방향 배포 방식을
[Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout)이라고 한다. 이 publisher는 ACK를 받을 수 없으므로
별도 beacon을 5초마다 보낸다. Beacon은 application publish traffic과 관계없이 주기적으로 전송한다.

```text
Topic:   01 5A 4C 46 31
Payload: 5A 46 01 01
```

### Subscriber ready 판정

- Subscriber는 publisher마다 전용 SUB socket을 사용한다.
- 첫 유효한 application record 또는 그 publisher가 보낸 beacon에서, transport 연결·handshake·identity
  확인이 모두 끝나 message target으로 사용할 수 있는 상태인
  [Ready](../00-foundation/02-glossary.ko.md#ready)가 되고, 마지막 valid receive 뒤 15초가 지나면
  해당 publisher만 not-ready로 바꾼다.
- Reserved topic의 frame 수나 payload가 정확하지 않으면 즉시 protocol error다.
- Public topic의 예약 규칙은 [Channel messaging](02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약)이 정한다.

## 6. Typed application message JSON

### `framework-json-v1` profile 규칙

Framework의 기본 typed application message가 사용하는 `framework-json-v1`의 공개 encoding·validation
규칙은 [Message model §5](../00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile)이 단독으로
소유한다. Runtime은 그 profile로 payload를 검증하고 typed value로 변환한다. 이 문서는 별도 규칙 집합을
정의하지 않으며 parser 선택, buffer 재사용과 원본 UTF-8 bytes의 transport 전달 방식만 내부 구현으로 둔다.

### Relocation adapter state는 profile 밖

Actor·Spot relocation adapter가 반환하는 application state는 이 profile의 적용 대상이 아니다. Framework는 relocation
state를 opaque bytes로 저장하며 JSON parsing, state contract ID와 application-specific version 비교를 수행하지
않는다.

## 7. Durable authority와 explicit creation

### Generation과 Authority

- Store-backed authority는 provider가 발급한 `StoreVersion`, 같은 논리 ID의 서로 다른 incarnation을
  구분하는 번호인
  [`ObjectGeneration`](../00-foundation/02-glossary.ko.md#objectgeneration), 같은 incarnation
  안에서 authority owner가 바뀐 순서를 나타내는
  [`AuthorityOwnerGeneration`](../00-foundation/02-glossary.ko.md#authority-owner-generation)과
  current host의 `OwnerId`, host process lifecycle을 구분하는
  [`OwnerLeaseGeneration`](../00-foundation/02-glossary.ko.md#owner-lease-generation)을
  분리해 보존한다.
- Object generation은 delete 뒤 같은 key로 새 object를 만들 때만 바뀐다.
- 저장소가 기록한 현재 owner와 그 자격을 [Authority](../00-foundation/02-glossary.ko.md#authority)라고 하며, authority owner generation은 같은 object의 owner가 바뀔 때마다 올라가 낡은 owner의 변경을 막는다.
- Host owner lease token은 process 전체가 공유한다.

### Creation record

Actor와 User Spot manager create와 target-owned Instance activation은 generic reservation으로 final object·owner generation과
`Creating` row를 만든다.

- Creation record는 object kind, global key, stable type, target descriptor, capacity delta, provider-issued fence와 최대 1 MiB complete request envelope의 content reference·hash를 보존한다.
- Pending current row에 보존된 이 값을 `stored creation intent`, 즉 저장된 생성 의도 기록이라고 한다. 복구할 때는 이 기록을 훑어 fence 값과 receipt가 그대로 일치하는지 확인한 뒤 복원할 수 있다.
- 객체를 실제로 만드는 application 코드를 [Factory](../00-foundation/02-glossary.ko.md#factory)라고 한다. Factory, initialize와 initial membership이 끝나면 같은 fence로 reservation commit과 `Ready` CAS를 수행한다.
- Target-owned Instance cold activation만 commit 전에 [durable activation inbox](../00-foundation/02-glossary.ko.md#durable-activation-inbox) first record도 확정한다.
- Manager `Find`와 ID-only messaging은 `Ready`만 사용한다.
- Entry Spot은 startup initialization 뒤 host가 `Serving`이 되기 전에 publish하며 caller가 생성하지 않는다.

### Factory 실패 처리

- Factory 실패는 local barrier를 failed 상태로 seal하고 waiting request를 한 번만 terminal 처리한다.
- One-way operation은 drop event를 기록한다.
- Runtime은 읽어 둔 Store version, object·owner generation과 owner lease가 모두 그대로일 때만 row를 삭제하고 ambiguous 결과를 read로 reconcile한다.
- Local registry는 `Missing`을 확인할 때까지 failed 상태를 유지하며, 그 다음 caller만 새 `NewObject`를 시작할 수 있다.

### Object role

Object `Client`와 `Server` role은 Location Store를 요구한다. Object `None` role은 authority와 hidden local
runtime을 만들지 않는다.

## 8. Instance Spot cold activation recovery

Recovery 적용 범위와 caller에게 보이는 결과는
[장애 대응과 failover 범위 §4.4](../05-location-relocation/06-failure-failover-policy.ko.md#44-instance-spot-cold-activation과-owner-장애를-구분한다)가
정의한다. 이 절은 그 범위를 wire record, durable root와 scan으로 구현하는 구조만 설명한다.

이 절의 recovery는 일반적인 owner-loss reactivation이 아니다. 최초 cold activation이 Ready를
publish했지만 첫 operation의 terminal completion과 recovery pointer 제거를 끝내지 못한 경우에만,
authority가 가리키는 동일 target node와 lifecycle generation에서 그 operation을 재개한다. Steady
`Ready` owner process 종료나 owner lease 만료에는 이 root를 사용하지 않으며, 다른 node를 선택하거나
factory를 실행하지 않는다.

### Missing+Instance intent envelope

Normal Instance send·request는 global SpotRid만 포함하며 create command가 아니다. Target Spot이 없을 때
새 Instance Spot을 준비해도 된다는 caller의 명시적 선택인
[Instance intent](../00-foundation/02-glossary.ko.md#instance-intent)를 실은 Missing+Instance intent의
target은 command 39의 optional metadata presence·frame까지 보존한 complete
`instance-activation-recovery-v1` envelope를, Instance Spot cold activation에 필요한 activation
envelope와 relocation 뒤 완료되는 reply payload를 보관하는 저장소인
[Relocation Store](../00-foundation/02-glossary.ko.md#relocation-store)에 저장하고 receipt를 Reserve에
연결한다. 이 format과 durable activation inbox는 target-owned
Instance cold activation에만 사용하며 Actor·User Spot generic create에는 사용하지 않는다.

### Command 39 route kind

Command 39 route는 첫 byte와 `u16` body length로 닫힌 union을 이룬다.

| Kind | 용도 | 내용 |
|---|---|---|
| `1` | 기존 [Ready](../00-foundation/02-glossary.ko.md#ready) authority로 전달 | 새 작업을 받을 수 있는 상태인 object·owner·lease generation과 StoreVersion, 그 call의 [Instance intent](../00-foundation/02-glossary.ko.md#instance-intent) 유무(`instanceIntent`) |
| `2` | Cold activation 요청 — 원본 authority가 Missing이거나, owner lease가 무효인 Ready(target이 현재 authority를 다시 읽어 [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas) 해제를 요청한다) | target Mesh·node RID·lifecycle, Spot RID, stable type, descriptor version, deadline — authority fence는 금지 |

Kind `2` route와 operation identity가 같은 ZLIA가 그 target에 이미 저장되어 있으면, 두 값의 target Mesh·stable
type·descriptor version·deadline과 metadata presence·bytes가 다를 때 protocol error로 거부한다. 같은 operation의
재전송만 대조한다. operation identity가 다른 Instance intent는
[Spot 주소 메시징 §4.2](../03-spot-actor/06-spot-address-messaging.ko.md#42-여러-node가-동시에-첫-message를-받는-경우)의
같은 target activation 합류를 따르고, 저장된 ZLIA가 없는 첫 activation에서는 target이 route로 ZLIA를 만든다.
이 대조는
[Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 해제와 reservation보다
먼저 끝내며, 불일치이면 authority·membership·수용 공간을 바꾸지 않는다.

### Target host의 scan과 recovery

- Target host는 startup 첫 scan과 한 번에 도는 양을 제한한 background scan에서 자신이 소유한 Pending 기록 또는 미완료 최초 operation을 가리키는 Ready Instance activation recovery root를 재개한다. Authority의 target node RID와 lifecycle generation이 현재 host와 정확히 같아야 한다.
- Scan과 late control record는 object key, object·owner generation과 owner lease로 key를 정한 local barrier 하나로 수렴한다.
Recovery pointer를 지우기까지의 순서는 다음과 같다.

1. `Ready`를 게시하기 전에 durable inbox의 first record를 확정한다. handler는 barrier로 막는다.
2. Startup은 queue head를 복원하기 전에 Serving을 게시하지 않는다.
3. 첫 handler의 terminal completion을 durable하게 기록하고, replay cursor를 inbox sequence까지
   갱신한다.
4. 그 뒤에만 recovery pointer를 Preserve CAS로 제거한다. **Queue admission만으로는 지우지
   않는다.**

### Cold activation recovery 실패 처리

- authority가 Missing이고 caller가 Instance intent를 지정했을 때 새 Instance Spot을 만들고 초기화하는
  과정인 [Cold activation](../00-foundation/02-glossary.ko.md#cold-activation) recovery 실패는
  local barrier를 seal하고 request를 한 번만 terminal 처리한 뒤 one-way drop event를 기록한다.
- 그 다음 fence 값이 일치할 때만 지우고, 지운 결과를 다시 읽어 맞추는 순서로 진행한다.
- Delete 전 process가 종료되면 target scan은 retry-safe factory를 다시 실행할 수 있다.
- `Missing`이 확인되기 전에는 새 activation을 시작하지 않는다.

### 8.1 User Spot terminal service operation

#### Command 47 — remote create

- User Spot remote create는 command 47을 사용한다.
- Source는 generic Reserve 이후 correlation·operation ID와 source node lifecycle, global Spot RID·stable type, provider가 발급한 reservation fence와 deadline을 지정한 대상 하나로 보낸다.
- Reservation fence가 expected StoreVersion, object·owner generation, target node lifecycle·owner lease와 pending capacity를 함께 보존한다.
- Target은 Pending creation projection의 immutable content를 Location Store에서 읽으므로 command 47에는 application payload나 metadata가 없다.

#### Command 48 — remote close

- User Spot remote close는 command 48을 사용한다.
- Source node lifecycle과 operation identity 외에 닫을 대상을 정확히 가리키는 `SpotRef`, target node lifecycle, AuthorityOwnerGeneration과 StoreVersion을 보낸다.
- Target은 current authority와 [Actor membership](../00-foundation/02-glossary.ko.md#actor-membership)과 relocation state를 수용 판단 전에 검사한다.
- 두 command는 RouteMesh infrastructure command이며 flags와 payload를 허용하지 않는다.

#### Reply envelope

두 operation의 결과는 command 20 reply envelope로 전달한다.

- Create 성공 tail은 `Existing`·`Created`·`Rejected` discriminator와 그 대상을 가리키는 `SpotRef`이고, Close 성공 tail은 `closed` bool 하나다.
- Create의 application reply는 `Existing`에서 금지하고 `Created` 또는 `Rejected`에서만 선택적으로 허용한다.
- Source operation table은 source RID·lifecycle과 operation ID로 terminal-once를 보장한다.
- Location row polling과 application packet으로 만든 control message는 reply를 대신하지 않는다.

## 9. Maintenance capture와 relocation envelope

### Actor join 요청 envelope

`actorJoin`(28)은 `[request]`로 보내며, 그 결과는 command 20 reply — 이 request의 `[reply]`
leg — 로만 돌아온다. `actorJoin`(28)의 요청 body — correlation, actor route fence, `entry` flag와 target spot
route fence — 는 이 operation의 완전한 cross-language 계약이다. 이 body 외에 wire로 전달되는
필드는 없다. 특히 runtime이 진행 중인 이동을 내부에서 추적하기 위해 사용하는 transfer 단위
bookkeeping identifier(예: transfer id)는 language-internal일 뿐 이 body에 나타나지 않는다.
이런 id가 필요한 runtime은 local에서 생성하고 유지하며 wire에 싣지 않는다. Command 28을
request/reply pair가 아니라 one-way record로 보내거나 받는 것은 이 operation의 계약 밖이며,
수신자는 [2. Record framing과 decode](#2-record-framing과-decode)의 규칙대로 application
dispatch 전에 protocol error로 거부한다.
[15. Spot과 Actor 모델 §4.2](../03-spot-actor/05-spot-actor-membership.ko.md#42-다른-node의-spot으로-actor를-join하는-순서)에
설명한 기존 준비 뒤에서 대기하는 동작과 later-attempt-wins 규칙을 포함한 수신 측 admission
semantics는 language-internal id가 아니라 이 body에 실린 actor identity를 key로 삼는다.

Join 수락 reply에 application reply가 있으면 target은 그것을
[Framework multipart application profile](#framework-multipart-application-profile)로 감싸
reply leg에 싣는다. Part는 정확히 하나이며, 그 part는 handler가 만든 application reply
message의 bytes를 그대로 싣는다. 이 profile은 part별 packet name이나 content type을 wire에
싣지 않는다 — envelope의 packet name과 content type은 profile 고정값이며, part bytes의
해석은 계층별 규범 형식 원칙에 따라 application 계층의 소관이다. Application reply가 없으면
multipart envelope 자체를 싣지 않는다. Source는 이 profile을 언랩해 sole part를 application
reply로 전달하며, part bytes를 다시 다른 envelope로 해석하지 않는다. Source가 caller에
노출하는 reply metadata는 profile 고정 outer content type이거나 없음이다 — request의 content
type 등 다른 값으로 재구성하지 않는다. 이 profile 외의 프레이밍 — part를 중첩 envelope로
감싸거나, 언랩하지 않은 inner bytes를 그대로 노출하는 것 — 은 이 operation의 계약 밖이다.

#### 수신자 stable-type 해석

`actorJoin`(28) body는 Actor stable type을 의도적으로 싣지 않으므로, 수신자는 factory type을
wire field나 사전 local record가 아니라 canonical Location Store에서 해석한다. Actor의 Authority
row가 per-Actor 단일 진실 원천이며(canonical key `authority\0actor\0{ActorId}`,
[21. Location Runtime §2.4](../05-location-relocation/01-location-runtime.ko.md) 참조) 이미 `allocation.stableType`을
가진다. admission 시 수신자는 body의 `ActorId`에 해당하는 그 row를 **반드시 읽고**, row가 actor
route fence와 정확히 일치할 때만 join을 수용한다.

| Authority row에서 읽는 값 | 맞춰 보는 fence 값 | 조건 |
|---|---|---|
| `allocation.state` | — | `active`여야 한다 |
| `allocation.objectKind` | — | `actor`여야 한다 |
| `objectGeneration` | `ObjectGeneration` | 일치 |
| owner node RID | target node RID | 일치 |
| descriptor lifecycle generation | node generation | 일치 |
| `authorityOwnerGeneration` | `expectedAuthorityOwnerGeneration` | 일치 |
| `ownerLeaseGeneration` | `expectedOwnerLeaseGeneration` | 일치 |

일곱 줄 중 하나라도 어긋나면 join을 받아들이지 않는다.

그 뒤 row의 `allocation.stableType`으로 local factory registry에서 factory를 해석한다. 이는
relocation 경로가 `relocationState`(52)(마찬가지로 wire object에서 type 생략)에서 이미 수행하는
Authority 유도 stable-type 검증과 동일하며, 28 admission 경로는 sender가 준 type을 신뢰하는 대신
이 검증을 첫 target 준비 단계로 확장한다. 모든 실패는 command 20 reply의 typed terminal이고 조용한
drop이 아니다: 없거나 읽을 수 없는 row는 `Unavailable`(Store unavailable) 또는 `NotFound`(미생성/
이미 retire); 불일치하는 fence field는 stale/mismatch protocol terminal; 미지의 `stableType`(local
factory 부재)은 typed rejection. 여기서 비교하는 generation은 bounded generation이며 정확 equality로만
대조하고 숫자 크기 순서로 판정하지 않는다(§12).

source가 fence의 `expectedOwnerLeaseGeneration`에 넣는 lease 값은 bound-Session token이 아니라
Actor의 현재 Location owner lease다. unbound Actor도 자기 owner lease를 실으며, bound Session은
seal/route-update leg만 추가하므로, 수신자는 canonical `actorJoin`(28) 수용에 bound Session을
요구해서는 안 된다.

### Session seal과 source relay

- Relocation coordinator는 source application dispatch를 멈추기 전에 command 42로 bound Session
  binding을 seal한다. Command 42는 relocation target node(`targetNodeRid`·`targetNodeGeneration`)를 함께 싣는다 —
  Session owner는 이 값으로만 target과의 route 준비를 요청한다([Session과 Actor binding §8.1](../04-session/02-session-actor-binding.ko.md#81-seal-held-message와-route-전환)).
  Command 43은 seal 설치 결과(`sealResult`: `sealed` 또는 `bindingAbsent`)를 알린다.
- Session owner는 current Session identity, binding generation, ActorId·ObjectGeneration과
  relocation identity만 확인한다. Numeric high-water를 만들거나 Actor authority를 다시 조회하지
  않는다.
- Session owner의 seal 처리와 보관하는 message의 범위는 [Session과 Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)을 따른다.
  Relocation 전용 record 수 또는 byte 상한은 두지 않는다.
- Source object route로 들어온 일반 server message는 target temporary queue로 계속 relay한다.
  같은 TCP connection의 순서와 재전송을 사용하며 message별 ACK나 durable journal을 추가하지
  않는다.

### Relocation manifest와 direct chunk transfer

- Source는 command 40 `relocationPrepare`을 `[request]`로 보내 temporary queue 설치와 뒤이을
  전송의 payload manifest 선언을 요청한다. Body에는 object identity, source node RID·generation,
  payload를 설명하는 `payloadTotalLength`, `payloadChunkCount`, `payloadChecksumCrc32c`와 relocation을
  시작한 source operation의 absolute deadline `deadlineUnixMs`가 들어간다. Target은 relay 수신 준비
  대기를 이 값으로 끝낸다([relocation §4.3](../05-location-relocation/04-relocation-flow.ko.md#43-target은-실행하지-않은-상태로-복원한다)). relocation-root pointer나 Relocation Store lookup key는 싣지 않는다 —
  Prepare 하나로 이어질 direct transfer(source memory 원본)를 완전히 설명한다. Target은 temporary
  queue가 수신 준비되었을 때만 command 30 `relocationReady`를 `[reply]`로 보낸다. 이 pair는
  선언한 manifest 외의 message·byte allowance나 participant reservation을 협상하지 않는다.
- Source는 payload를 같은 ordered connection 위에서 하나 이상의 command 52 `relocationState`
  `[send]` record로 보낸다. 각 record는 relocation·targetAttemptGeneration·coordinator fence,
  object identity, `senderRole`과 0-base `chunkOrdinal`을 담는다. chunk bytes는 기존
  `relocation-data-chunk-v1` format을 재사용한다. Target의 chunk 공급과 저장소 수명은
  [Relocation 흐름 §4.3](../05-location-relocation/04-relocation-flow.ko.md#43-target은-실행하지-않은-상태로-복원한다)을 따른다.
- 조립(assembly)은 target이 각 chunk를 순서대로 누적 CRC-32C와 생성 incremental decoder
  ([07 §7.2 `replay`](07-schema-dialect.ko.md#72-relocationlogicalstreamformat))에 직접 공급하는
  진행 상태다. Chunk를 공급한 뒤 입력 message buffer는 일반 Framework 소유권 규칙에 따라
  정리하며, decoder는 complete encoded stream용 buffer를 할당하지 않는다. 마지막 chunk에서 누적
  길이와 CRC-32C가 Prepare가 선언한 값과 일치하고 decode가 완료된 경우에만 복원을 시작한다.
  어느 하나라도 어긋나면 명시적 실패이며, target은 부분 조립 복원을 시도하지 않고 투명하게
  재시도하지 않는다. 실패하면 target은 자신의 부분 chunk와 준비 자원을 정리한 뒤 대응하는
  Prepare에 command 53 `relocationFailed`를 reply로 보낸다. source memory에서 capture한 payload는 명시적 실패 전에는 즉시 복원할 수 있다. Relay-ready 뒤 cutover submit 결과나 source를 가리키는 이전 read만으로 source dispatch를 열지 않는다. [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 source `Preserve` fence가 확인되면 보관 작업을 source에서 재개하고, target commit이 확인되면 source로 되돌리지 않는다.
- Command 31 `relocationData`는 capture 뒤 ingress hold의 application record만 같은 ordered
  connection으로 운반한다. Saved queue 작업이나 timer는 결코 담지 않으며 그것들은 오직 command
  52 chunk로만 이동한다. Saved queue prefix와 timer를 포함하지 않으며 record별 ACK나
  numeric high-water를 만들지 않는다.
- Source는 현재 ingress-hold relay prefix 뒤에 command 34 `relocationCutover`를 `[send]`로
  넣는다. Body에는 그 boundary가 마감하는 정확한 relay batch를 설명하는 `boundaryRecordCount`와
  `boundaryChecksumCrc32c`가 추가된다. Target은 response를 보내지 않는다. Reserved ID 32, 35와
  41은 보내거나 accept하지 않는다.
- Same-endpoint transport 재연결은 [Transport liveness §6](05-transport-liveness.ko.md#6-connection-loss와-reconnect)에 따라 Core가 수행한다. Core가 선택한 route를 노출하면 Framework가 service handshake와 identity admission을 다시 수행한다. 그 뒤 source의 batch 재전송과 target의 부분 staging 교체는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다.
- Source는 application state, relocation 시작 전에 실행하지 않은 queue와 timer 정보를 direct
  transfer용으로 저장한다. Native timer handle과 callback continuation은 encode하지 않는다.
- Target은 temporary queue를 등록한 뒤 factory와 chunk 조립을 실행한다. 이 작업을 마칠 때까지
  application handler를 실행하지 않는다.
- Source는 cutover 전에 받은 message를 모두 relay한 뒤 같은 ordered connection에 cutover를
  `[send]`로 보낸다. 이 message는 그 connection에서 앞선 relay가 모두 target에 도착했다는
  경계다. Reply는 사용하지 않는다.
- 일반 server 간 `send`에는 relocation 전용 application ACK를 추가하지 않는다. `request`는
  기존 operation identity, correlation, deadline과 caller retry를 유지한다.

### CRC-32C 규약과 capability

- `relocationTransferChecksumProfile`이 나열하는 모든 checksum(`payloadChecksumCrc32c`,
  `boundaryChecksumCrc32c`, 그리고 아래 남은 Store 경로가 사용하는
  chunk·manifest checksum)은 같은 CRC-32C(Castagnoli) 규약을 사용한다: polynomial
  `0x1EDC6F41`, initial value `0xFFFFFFFF`, reflected input·output, XOR output
  `0xFFFFFFFF`, `check("123456789") == 0xE3069283`.
- `boundaryChecksumCrc32c`의 입력은 그 boundary가 마감하는 relay batch의 command 31 `relocationData`가 담은
  frozen record bytes를 보낸 순서대로 이어 붙인 것이다. Command header, 다른 field와 wire framing은 넣지
  않는다. `boundaryRecordCount`는 그 record의 수다.
- Wire major는 `1`이고 required capability는 `framework-service-v14`이다 — channel envelope header를
  JSON에서 protobuf `ChannelHeader`로 바꾸며 v13에서 올렸다(v13은 command 52·53과 Prepare·Cutover
  manifest field 때문에 v12에서 올렸다). 네 runtime을 동시에 승급한다.
- Target의 유효 수신 chunk-byte 상한은 admission-accept reply의 `receiveChunkLimitBytes`
  field로 협상하거나, 그 reply가 없으면 host preflight로 협상한다. 이 형태와 상한은
  `actor-join-reply-tail` golden fixture
  (`framework/runtime/wire/golden/actor-join-reply-v1.json`)가 고정하며 네 runtime(cpp,
  dotnet, java, node) 모두 동일하게 decode한다. **네 runtime 모두** 다른 node에 있는 target의 canonical
  capability(observed authority fence + 그 generation에 admitted된 peer)가 확인되면 canonical
  `actorJoin`(28)을 `[request]`로 originate하고, command 20 reply — 이 request의 `[reply]`
  leg — 에 `receiveChunkLimitBytes`를 실어 보낸다.
  다른 node의 target에서 capability가 확인되지 않으면 각 runtime은 언어-내부 admission 경로를 유지한다
  (과도기 폴백). 같은 node의 Actor Join 경로와 commit 순서는
  [Spot과 Actor membership §4](../03-spot-actor/05-spot-actor-membership.ko.md#4-actor-join과-commit-순서)가
  정한다.
  수신측은 stable type을 wire가 아니라 §9대로 Store Actor Authority row에서 해석한다.
  (이전 개정에서 C++·.NET은 originate하지 않는다고 명시했으나, 네 runtime의 Store-backed
  canonical 수신자가 완성되어 네 runtime 모두 originate로 통일한다.)

### Target CAS와 남은 Store 역할

- Cutover control의 field는 위 항목이 정의한다. Target의 완전성 검증과 authority CAS 조건은
  [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다. `RelocationCutoverWaitTimeout`은 Warning 임계값일 뿐이다.
- Source와 Session owner는 timeout, local mirror 또는 Session route 결과로 Location Store를
  변경하지 않는다.
- Relocation Store는 더 이상 Actor·Spot relocation payload를 보관하지 않는다 — 위 direct chunk
  transfer가 유일한 handoff 경로이며 두 Store는 이를 위해 distributed transaction이나 2PC를
  사용한 적이 없다. Relocation Store에 남은 책임은 Instance Spot cold activation envelope(§8)와
  relocation 후 pending request terminal record뿐이며, 이 두 경로는 이 절과 무관하게 Store 자체의
  `relocation-manifest-v1`·`relocation-root-pointer` format과 CAS 규율을 그대로 사용한다.
- Target의 CAS 오류와 불확정 응답은 [Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)의 같은 `RelocationId` authority read로 수렴한다. Target CAS 재제출과 staging terminal은 [Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)을 따른다.
- CAS가 성공하면 source로 되돌리지 않는다.

## 10. Relocation, Actor membership과 Ready

### `RelocationId`

`RelocationId`는 runtime이 만든 non-zero 128-bit 값이다. 같은 relocation의 중복 control
message를 구분하는 데 사용한다. Application에 노출하지 않는다.

### Authority와 target-only CAS

CAS 전에는 source가 owner다. Target은 Restore를 끝내고 [Relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 완전한 relay·cutover 확인을 기다리는
준비된 instance일 뿐 application message를 실행하지 않는다. Target-only CAS가 성공한 시점부터
target이 owner다. 같은 Actor나 Spot의 `ObjectGeneration`은 유지하고 owner generation만 증가시킨다.

Actor 하나, `PerActor` Spot authority, `SpotWide` aggregate와 Instance Spot은 같은
원칙을 따른다. 여러 owner와 membership을 함께 바꿔야 하면 target이 조건부 batch 한 번으로
모두 바꾸거나 아무것도 바꾸지 않는다. Relocation은 participant 수, relay record 수 또는 byte
수에 별도 runtime capacity gate를 추가하지 않는다. Store provider와 transport의 기존 frame·page
크기 제한은 그대로 적용한다.

### Commit 뒤 queue와 Ready

Target은 CAS가 성공하면 다음 순서로 queue와 lifecycle을 연다.

1. 저장된 기존 작업과 timer를 target execution queue에 넣는다.
2. Cutover 앞까지 relay된 작업을 그 뒤에 넣는다.
3. Temporary queue에 추가로 들어온 작업을 넣고 dispatch 경로를 전환한다.
4. 필요한 lifecycle callback을 끝내고 application dispatch를 연다.
5. Target runtime이 Session owner에게 command 44 route update를 `[send]`로 전달한다.

서로 다른 TCP connection에서 온 message 사이의 전역 순서는 보장하지 않는다. Target queue가
수락한 순서만 유지한다. 현재 Actor·Spot을 실제로 실행하며 그 application queue를 관리하는
[Owner](../00-foundation/02-glossary.ko.md#owner) 전환 뒤 이전 주소로 도착한 message는 Message
Follow가 target에 전달한다.

Source는 cutover `[send]` submit이 성공 또는 실패 terminal에 도달한 뒤 target 완료 응답을 기다리지
않는다. Relay-ready reply가 accepted 상태가 되기 전 명시적인 target 실패만 abort하고 source queue와
Session seal을 복원한다. 그 뒤 submit 결과만으로 source를 복원하지 않으며, source `Preserve` fence 성공은 [Relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다. Cutover가 늦거나 중복되면 target은
`late_cutover` Warning만 기록하고 state를 다시 변경하지 않는다. Target queue를 열기 전의 relay 완전성 조건은
[Relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)가 소유한다.

### Session route

- Session route는 Session owner의 current Session과 binding에서만 검증한다.
- Command 42는 current binding을 seal하고 command 43은 seal 설치 결과만 반환한다.
  Command 43은 Session message sequence나 high-water를 전달하지 않는다.
- Command 43의 마지막 body field `sealResult`(u8)는 `sealed`(1) 또는 `bindingAbsent`(2)다. Exact binding이
  이미 정리됐으면 Session owner는 seal 없이 `bindingAbsent`를 반환하고, coordinator는 그 Session을 envelope와
  command 44에서 뺀다([Session·Actor binding §8.3](../04-session/02-session-actor-binding.ko.md#83-이미-정리된-binding에-대한-seal)).
- Command 44는 session-route update이면 target runtime이, relay-ready reply가 accepted 상태가 되기 전 abort이면 source coordinator가 `[send]`로
  전달한다. Route update는 relocation identity, current binding generation,
  ActorId·ObjectGeneration과 target route를 포함한다. Session owner는 Location Store나 Actor
  authority mirror를 다시 읽지 않는다.
- Session owner는 route와 current `ActorRef` snapshot을 target으로 바꾸고, seal 중 보관한
  message를 target route로 제출한 뒤 seal을 해제한다.
- Command 44에는 reply가 없고 reserved command 45를 보내거나 accept하지 않는다.
- `SessionRelocationSealTimeout`의 기본값은 3,000 ms다. 대응하는 command 44가 그 안에 오지 않으면
  Session owner는 physical Session을 닫고 binding, held message와 seal state를 정리한다.
- Timeout 뒤 늦은 command 44나 동일한 duplicate는 Warning만 남기며 route, seal 또는 authority를
  다시 변경하지 않는다.
- Target이 relay-ready reply가 accepted 상태가 되기 전에 명시적으로 실패하면 matching seal만
  해제하고 보관한 Session message를 source route로 제출한다. 그 뒤 source route 재개는 [Session·Actor binding §8.1](../04-session/02-session-actor-binding.ko.md#81-seal-held-message와-route-전환)의 source `Preserve` fence 결과를 따른다.

Transport, target과 Session owner가 수행하는 검증과 그 경계는
[Session·Actor binding §8.1](../04-session/02-session-actor-binding.ko.md#81-seal-held-message와-route-전환)을 따른다.

## 11. Request terminal identity

### `OperationId`와 `ReplyRouteId`

- `OperationId`는 두 `u64` word(`high`, `low`)로 이루어진 non-zero identity다. `ReplyRouteId`는
  별도 non-zero `u64`다. 둘 다 source owner lifecycle 안에서 고유하며 wrap과 reuse는
  terminal runtime error다.
- Operation ID는 deduplication identity이고 reply route를 대신하지 않는다. Registry와
  durable record는 `OperationId`를 한 word로 줄이지 않는다.
- Durable terminal identity는 바뀌지 않는 `RelocationId`, 요청을 시작한 쪽의 fence와 `OperationId` 조합이다.

### Terminal completion 추적

- Target은 terminal result를 [Location runtime §9.3](../05-location-relocation/01-location-runtime.ko.md#93-source가-바뀐-뒤-끝난-request를-처리한다)의 그 request row에 CAS로 기록(`accepted` → `pending`)한 뒤에만 `replyRelay`를 보낸다.
- `replyRelay`는 원래 reply route와 그 요청을 가리키는 source lease fence를 사용한다. 목적지는 row의 request source node(원 requester node)다. 그 node는 자기 request registry로 결과를 받았는지(`terminalReceived`) 이미 끝났는지(`alreadyTerminal`) 판정해 relay를 보낸 target에게 `replyRelayAck`(command 46)을 보낸다. Registry는 아직 결과를 기다리는 request만 둔다: 결과를 받으면(직접 reply든 relay든) 바로 지우고 끝난 request의 기록을 따로 보관하지 않는다. Registry에 없는 operation의 relay는 `alreadyTerminal`로 답하고 결과는 버린다(그 requester는 이미 결과를 받았거나 기다리지 않는다; 같은 relay의 재전송도 이렇게 걸러진다). 따라서 registry 크기는 진행 중 request 수를 넘지 않는다. Relay는 기존 peer authority fence(coordinator RID·generation·owner lease)로 인증하고 Store를 다시 읽지 않는다.
- Source는 원래 requester가 terminal result를 수락하거나 이미 terminal임을 확인한 뒤에만 authenticated `replyRelayAck`을 보낸다. 중간 node의 submit 성공은 근거가 아니다. Target은 이 ACK로 row를 terminal 상태로 바꾼다.
- Request source fence의 node generation은 받은 request 기록이 실어 온 송신 node의 generation(ingress source node generation)이다. 그 값이 없는 기록(이 node에서 만든 local request)만 이 node의 lifecycle generation을 쓴다.
- Physical connection close는 terminal delivery의 증거가 아니다.

### `Completed` 조건

`Completed`는 target dispatch 개방에서 기록하며 row 상태를 기다리지 않는다. ACK를 확인하지 못한 row의 결과와 보관 기간은
[Location runtime §9.3](../05-location-relocation/01-location-runtime.ko.md#93-source가-바뀐-뒤-끝난-request를-처리한다)이 정한다.

### `SendReady` record와 binding completion

Schema의 Framework service-wire `SendReady` record kind `12`는 service control에 사용한다. Core 0.13의
operation별 `send_completion`과 binding awaitable은 HWM 재시도 완료를 전달하는 별도 계약이다. Binding에서
send-ready callback이 폐기되어도 service-wire record와 schema 값은 유지한다.

## Wire record와 shared capacity

Wire command 자체는 우회 권한이 아니며 ordinary control·malformed record도 shared permit을 사용한다. 분류 전 permit은 [수신과 dispatch loop](../01-execution/04-application-job-queue-and-backpressure.ko.md), ordinary record storage 수명은 [Payload 소유권](../01-execution/05-payload-ownership-and-codec.ko.md)이 소유한다.

## 12. 검증 요구

Schema self-test, 생성된 codec의 golden fixture decode 결과와 checked-in codec table만으로 다음을
확인한다.

**Schema와 codec**
- 생성 결과와 checked-in codec table이 schema와 일치한다.
- 모든 runtime은 typed application message의 `framework-json-v1` golden fixture에서 같은 value와 failure를 만든다.
- `zlink-wire`의 검사 절차가 schema self-test와 생성 결과 대조 검사를 실행하며, 생성 파일을 직접 고친 변경은 이 검사가 실패시킨다.
- 각 언어 Runtime의 codec 시험은 고정한 `zlink-wire` tag의 golden fixture를 읽고 같은 bytes와 같은 결과를 확인한다.

**Decode와 admission**
- 완결되지 않은 길이, item count, UTF-8, enum·flag 값 또는 topology 방향을 담은 record는 application
  dispatch 전에 protocol error로 거부되어 application에 도달하지 않는다.
- 같은 lifecycle에서 낮은 `DescriptorRevision`이나 같은 revision에 다른 bytes를 담은 `update`는
  protocol error로 거부되고, 같은 revision·같은 bytes를 다시 보내면 상태가 그대로 유지된다(idempotent).
- Peer deadline의 갱신은 [Transport liveness §3](05-transport-liveness.ko.md#3-routemesh와-clientserver)이 정한다.

**Relocation 전송과 CAS**
- Connection-bound accepted work가 relocation envelope에 들어가지 않는다.
- 조립한 `relocationState` stage의 checksum 불일치는 명시적 실패다 — blind retry나 부분 조립
  복원은 하지 않는다.
- 저장소가 아는 참여 대상 목록과 relocation이 기록한 목록의 digest가 다르면 `RelocationDataLost`로 끝난다.
- Actor relocation commit이 owner와 target Entry Spot membership을 atomic하게 바꾼다.
- Owner commit, restore·replay와 timer 복원, queue 병합과 dispatch 전환을 마치기 전에는 Ready를 publish하지 않는다.
- Relocation adapter bytes를 JSON이나 typed state contract로 해석하지 않는다.

**Terminal completion**
- Pending request 결과 row(§11 Terminal completion 추적)는 `Captured` CAS 전 crash를 durable replay로 처리하지 않는다.
  Row는 target commit batch에서만 생기고, 결과 CAS가 `replyRelay`보다 먼저다.
- `replyRelayAck` 없이 physical disconnect만으로 pending relay를 완료하지 않는다.

---

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 05. Transport liveness](05-transport-liveness.ko.md) · [다음: 07. Service wire schema dialect](07-schema-dialect.ko.md)
