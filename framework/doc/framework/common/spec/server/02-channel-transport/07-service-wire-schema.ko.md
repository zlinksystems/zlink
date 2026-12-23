---
title: "Service wire protobuf schema"
---

# Service wire protobuf schema

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 06. Service wire protocol](06-wire-protocol.ko.md)

> **이 장이 답하는 것** — `framework/runtime/wire/schema/service-wire-v1.proto`를 어떻게 쓰고 바꾸는가.
> package와 버전, 필드 번호, 정수 타입, presence, enum, 생성된 validator의 소유 범위, 잘못된
> 입력의 처리, durable envelope, relocation logical stream과 그 한도, golden 검사 규칙.
>
> **계약 소유** — message와 필드의 모양은 `.proto`가 소유한다. 이 장은 `.proto`를 쓰는 규칙과
> `.proto`로 표현할 수 없는 두 가지(durable envelope의 byte 배치, relocation logical stream의 record
> 배치와 한도)만 소유한다. 이 장은 command 표, 필드 목록, 필드 번호, enum 값을 적지 않는다 — 그 값이
> 필요하면 `.proto`를 연다. record 구성과 command의 의미는
> [06. Service wire protocol](06-wire-protocol.ko.md)이 소유한다. 원칙은 하나다. 표준 protobuf 생성기와
> 파서를 그대로 쓰고, 그 위에 byte 규칙을 다시 쌓지 않는다. 의미 규칙은 생성된 validator 한 곳이 소유한다.
>
> **함께 보는 계약** — [06. Service wire protocol](06-wire-protocol.ko.md)(record 구성, command
> 목록, 크기 상한과 검증 요구) · [Message model §5](../00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile)(typed
> payload JSON) · [09. JSON 저장 형식](../05-location-relocation/09-json-storage-formats.ko.md)(protobuf로 옮기지 않은 저장 형식)

| 절 | 다루는 내용 |
|---|---|
| [1. 규범 파일과 소비자](#1-규범-파일과-소비자) | `.proto` 위치, 생성기, 소비자 |
| [2. package와 버전](#2-package와-버전) | package 이름, `wire_major`, required capability |
| [3. message 구성](#3-message-구성) | `ServiceRecord`, command oneof, metadata와 payload |
| [4. 필드 번호와 enum](#4-필드-번호와-enum) | 번호 부여, `reserved`, enum 번호 |
| [5. 정수 타입](#5-정수-타입) | varint와 fixed의 선택 기준과 필드 주석 |
| [6. Presence와 wrapper](#6-presence와-wrapper) | `optional`·message presence·`oneof`, wrapper 금지 |
| [7. Closed enum과 값의 검증](#7-closed-enum과-값의-검증) | enum, 범위·길이·UTF-8, 상한 |
| [8. 생성된 validator](#8-생성된-validator) | 소유 범위, `semanticConstraints` |
| [9. 잘못된 입력과 decode 결과](#9-잘못된-입력과-decode-결과) | protobuf 관례, parse 실패, decode 결과의 소유 |
| [10. Durable envelope](#10-durable-envelope) | envelope 유지, body protobuf, format version 2, 형식을 유지하는 값 |
| [11. Relocation logical stream](#11-relocation-logical-stream) | record 배치, chunk 경계, CRC-32C, record별 buffer, 한도 |
| [12. 검증 요구](#12-검증-요구) | golden byte 일치와 변경 요구 |

## 1. 규범 파일과 소비자

`framework/runtime/wire/schema/service-wire-v1.proto`는 proto3 파일이며 service wire의 유일한 규범
기준이다. 이 파일이 command ID, message 구성, 필드 번호와 타입, enum 값, presence, 필드 상한과 durable
body를 정한다. 파일은 `zlink-wire` 저장소가 소유한다([06 §1 "저장소 경계와 버전 고정"](06-wire-protocol.ko.md#저장소-경계와-버전-고정)).
Channel envelope header는 별도 파일 `channel-header-v1.proto`가 정하며 이 장의 대상이 아니다. 두 파일의 package 이름은 같은 관례를 따른다.

소비자는 둘이다.

- **표준 protobuf 생성기.** C++·.NET·Java·Node.js의 message 클래스와 직렬화·파싱 코드를 만든다. Framework는
  이 위에 별도 byte 규칙, 별도 파서, 손으로 쓴 encode·decode 경로를 두지 않는다.
- **validator 생성기.** `.proto`와 그 주석에 적은 규칙 이름에서 네 runtime의 validator를 만든다([§8](#8-생성된-validator)).

`.proto` 파일의 주석은 규범의 일부다. 필드 주석에는 값의 종류와 규칙 이름이 들어가며([§5](#5-정수-타입)),
validator 생성기가 이 주석을 읽는다. 이 장이 설명하지 않는 주석 규칙이 `.proto`에 있으면 이 장의 결함이다.

## 2. package와 버전

package는 `zlink.framework.service.v1`이고 C# namespace는 `Zlink.Framework.Runtime.Protocol.ServiceWireV1`이다.

- **record마다 magic, major, version byte를 싣지 않는다.** 모든 command는 같은 `ServiceRecord`로 시작하므로
  record 안에서 형식을 판별할 필요가 없다.
- **wire 버전은 `hello` 한 곳에서만 확인한다.** `Hello`의 `wire_major` 필드가 버전을 싣고, 값이 이 구현의
  값과 다르면 `hello`를 reject한다. 다른 record에서는 버전을 다시 확인하지 않는다. 같은 버전으로 배포한
  node끼리만 한 mesh에 있다는 전제이며 협상은 없다.
- **`wire_major`의 값은 `2`다.** service wire bytes가 이전 형식과 호환되지 않게 바뀌었기 때문이다.
- **required capability는 `framework-service-v15`다.** 역할은 둘로 나뉜다. `wire_major`는 `hello` 필드로 버전을 싣고,
  capability는 admission이 요구하는 값이다. 두 값을 확인하는 위치는
  [06 §4](06-wire-protocol.ko.md#4-admission과-connection-fence)가 정한다.
- **0.36.x 이하 node는 0.37.0 node와 연결되지 않는다.** 이전 형식의 `hello`는 새 `ServiceRecord`로 parse되지 않거나
  `wire_major`가 달라 reject된다.
- **message 안에 `version` 필드를 두지 않는다.** durable 형식의 version은 [§10](#10-durable-envelope)이 따로 정한다.

## 3. message 구성

`ServiceRecord`는 `oneof command` 하나를 가진 message이며, record의 head에 직렬화되는 단위다([06 §2](06-wire-protocol.ko.md#record-구성)). oneof의 필드
번호가 command ID이고, 각 command는 자기 message(`Hello`, `NodeSend`, …)를 가진다.

- **command ID는 oneof 필드 번호와 같다.** command를 추가할 때는 아직 쓰지 않은 번호를 쓴다.
- **사용하지 않는 command ID는 `reserved`다.** `ServiceRecord`는 사용하지 않는 ID 구간을 `reserved`로 선언하며
  다른 의미로 재사용하지 않는다. 어떤 ID가 reserved인지와 그 이유는 [06 §3](06-wire-protocol.ko.md#3-command-space)의 command 표가 소유하고,
  `.proto`의 `reserved` 선언은 그 표와 같아야 한다([§12](#12-검증-요구)의 생성 검사가 대조한다).
- **head는 command와 metadata를 함께 담는다.** metadata는 command message의 `MetadataFrame` 필드이며 필드가 있으면
  metadata가 있는 것이다. entry가 없는 `MetadataFrame`은 validator가 거부한다 — 없는 metadata는 필드를 두지 않는 한 가지로만 쓴다. record 구조를 정하는 flag byte는 없다([06 §2](06-wire-protocol.ko.md#2-record-framing과-decode)).
- **metadata를 허용하지 않는 command는 `.proto`에 `metadata` 필드가 없다.** 금지를 schema가 표현하므로 별도 validator 규칙을 두지 않는다.
- **application payload는 `ServiceRecord`에 담지 않는다.** payload는 record에서 head 뒤에 오는 bytes이며 그 내용은 serializer가 만든
  raw bytes다. Framework는 payload bytes를 `ServiceRecord`나 다른 envelope 안으로 복사하지 않는다. payload의 packet name과
  content type은 head의 command message 필드가 싣는다. command가 payload를 `forbidden`·`optional`·`required`
  중 무엇으로 두는지는 `.proto`의 message 주석이 정하고 validator가 `payload_descriptor` 유무와 대조한다.
- **의미 있는 control bit는 presence가 대신한다.** 예전 flags byte가 정하던 사실은 message의 존재나 개별 필드로 표현한다.
  bound session tail이 있는지는 `bound_session_tail` message의 존재가 사실이며, 같은 사실을 담는 `bool` 사본은 두지 않는다([§6](#6-presence와-wrapper)).

## 4. 필드 번호와 enum

- **번호는 1부터 빈틈없이 매기고, 선언 순서가 번호 순서다.** 0.37.0이 첫 protobuf 판이므로 이전 구현의 번호를 이어받지 않는다.
  `reserved`는 그 뒤 필드를 지울 때만 쓴다. 예외는 `ServiceRecord`의 command ID이며 [§3](#3-message-구성)의 규칙을 따른다.
- **필드를 지우거나 의미를 바꿀 때는 번호와 이름을 `reserved`로 남긴다.** 지운 번호를 다른 필드가 쓰지 않는다.
- **번호는 encode 순서와 golden bytes를 정한다.** 공식 protobuf 구현은 필드를 번호 순서로 쓰므로, 같은 값에서 네 언어가
  같은 bytes를 만든다([§12](#12-검증-요구)). `map`, `extensions`, `Any`는 쓰지 않는다.
- **enum의 0은 항상 `*_UNSPECIFIED`다.** 옛 형식에서 값이 `n`이던 enum 항목은 번호 `n+1`을 받는다. enum 항목 주석에는 옛 값을 적는다.
  `UNSPECIFIED`는 wire에 나오면 거부한다([§7](#7-closed-enum과-값의-검증)).
- **`oneof`의 case는 선언 순서대로 `case 번호 = 순서 + 1`을 받는다.** 옛 `conditional-union`은 `oneof`와 case별 message로 표현하고,
  외부 context가 고르던 union은 실제 case와 context의 일치를 validator 규칙 하나로 검사한다([§8](#8-생성된-validator)).
- **스펙 본문은 필드를 `.proto`와 같은 snake_case 이름으로 부른다.**

## 5. 정수 타입

정수 필드의 타입은 값의 분포로 고른다. 이 규칙은 `.proto` 필드 타입이 소유하며 필드마다 표를 두지 않는다.

- **기본은 varint 타입이다.** 개수·길이·순번·counter·시각·작은 값은 `uint32`·`uint64`, 부호가 있는 값은 `sint64`다.
- **네 언어가 모두 무작위 값이나 hash를 만드는 필드만 `fixed64`·`fixed32`다.** 상위 bit가 늘 켜질 수 있는 random token,
  random identity, random prefix, CRC-32C 같은 hash가 여기에 든다. 한 언어라도 counter로 채우는 필드는 varint다.
- **필드 주석에 값의 종류와 그 값을 만드는 곳 하나를 적는다.** 형식은 `// <값의 종류> — <파일:줄>`이다. 파일은 그 값을 처음
  만드는 곳이며 어느 한 언어의 것이어도 된다. 종류가 바뀌면 타입도 다시 판단한다.
- **범위는 필드 타입이 아니라 validator가 검사한다.** 옛 `u8`·`u16`·`minimum`·`maximum` 같은 폭과 범위는 protobuf 타입이
  표현하지 않으므로 [§7](#7-closed-enum과-값의-검증)의 검사로 남는다.

## 6. Presence와 wrapper

- **presence는 protobuf가 표현한다.** 없음과 빈 값·0을 구분해야 하는 scalar는 `optional`이고, message 필드는 message
  존재 여부가 presence이며, 여러 중 하나는 `oneof`다. 옛 `has*` 필드와 별도 discriminator 필드는 두지 않는다.
  같은 사실을 두 곳에 두면 일치 검사 규칙이 새로 생기기 때문이다.
- **presence가 있는 곳에 같은 사실의 `bool` 사본을 두지 않는다.** 한쪽이 사실이고 다른 쪽은 지운다.
- **`optional`은 의미 있는 "없음 대 빈 값" 구분이 있는 필드에만 쓴다.** 구분이 없는 필드는 implicit presence이며, 없으면
  0이나 빈 값으로 읽고 [§7](#7-closed-enum과-값의-검증)의 범위 검사가 판정한다.
- **named type을 wrapper message로 만들지 않는다.** 옛 schema의 이름 붙은 scalar 타입(정수·text·bytes)은 필드의 scalar 타입으로
  바로 둔다. wrapper는 필드마다 tag·길이·할당을 더하기 때문이다. 이름 붙은 타입의 범위·형식 규칙은 validator가 필드별로
  적용하고, 이름은 `.proto` 주석과 validator 규칙 이름으로 남긴다. 둘 이상의 필드로 이루어진 값(`OperationId`, `RelocationId`
  같은 identity)은 message로 둔다.
- **"없음"은 필드가 없는 것 하나로만 표현한다.** 0·빈 문자열·빈 message를 "없음"의 다른 표기로 쓰지 않는다. "없음"이 뜻을 가지는
  필드는 `optional`이나 message 필드로 두고, 옛 형식의 legacy 0·빈 값·0/0 identity 표기는 쓰지 않는다.
- **`oneof`만 쓰고, `map`을 쓰지 않는다.** map은 중복과 순서를 숨기기 때문에 repeated entry를 쓴다. 정렬과 유일은 [§7](#7-closed-enum과-값의-검증)의 검사다.

## 7. Closed enum과 값의 검증

- **enum은 닫힌 집합이다.** 선언하지 않은 값과 `UNSPECIFIED`는 parse 뒤 validator가 거부한다. 같은 버전의 node끼리만 통신하므로 열린 enum이 필요하지 않다.
- **validator가 정수의 범위를 검사한다.** 옛 `minimum`·`maximum`·`nonzero`와 이름 있는 상한이 여기에 든다. 상한의 이름은 validator 상수로 이어지며, 같은
  한도를 두 곳에서 다른 숫자로 쓰지 않는다.
- **validator가 `string`의 byte 길이와 NUL을 검사한다.** `string`은 UTF-8이어야 하며 길이는 code point 수가 아니라 byte 수다.
- **validator가 `repeated`의 개수 상한, 정렬, 유일을 검사한다.** 정렬 기준은 옛 `sorted.comparison`(canonical authority key bytes, UTF-8
  bytes, wire value)을 그대로 쓴다. 정렬되지 않았거나 중복인 목록은 고쳐 읽지 않고 거부한다.
- **필수 필드는 validator가 확인한다.** 필수인 scalar가 없으면 implicit 기본값(0, 빈 값)으로 읽히므로, 기본값이 범위 밖인 필드는 범위 검사가
  없음을 잡고, 기본값이 유효한 필드는 `optional`로 구분한다.
- **크기 상한은 두 곳이 나눠 가진다.** record의 최대 크기는 transport가 allocation 전에 강제하며 parse 중의 할당을 묶는다.
  head와 payload는 상한을 따로 둔다(head 크기는 head length로 parse 전에 안다). 그 안의 항목 상한(예: metadata 합계, 협상된 payload 크기)은 parse 뒤 validator가 검사한다.
  상한의 값은 [06 §2 "Decode 검증과 크기 상한"](06-wire-protocol.ko.md#decode-검증과-크기-상한)이 적는다.

## 8. 생성된 validator

validator는 parse가 끝난 message에 의미 규칙을 적용한다. 네 runtime은 같은 `.proto`와 규칙 이름에서 만든 validator를 쓴다.

- **소유 범위.** 필수 필드 존재, 범위·상한, 닫힌 enum, UTF-8 byte 길이·NUL, 목록의 정렬·유일, `oneof` case와 외부 context의 일치,
  command별 payload 정책, `semanticConstraints` 32개 가운데 필드만으로 판정되는 규칙.
- **규칙은 이름, 대상 필드, 검사 내용을 가진다.** 규칙을 바꾸면 `.proto` 주석과 validator 규칙을 같은 변경에서 바꾼다.
- **필드만으로 판정되는 규칙은 생성된 validator 코드가 검사하고, runtime 상태가 필요한 규칙은 소유 절과 runtime이 검사한다.** 후자(현재 authority,
  binding, relocation 상태가 필요한 규칙)는 규칙 이름과 literal tuple을 생성 상수로 남기고 구현은 [06](06-wire-protocol.ko.md)의 해당 절에 따른다.
  relocation 상태 기계는 [06 §10](06-wire-protocol.ko.md#10-relocation-actor-membership과-ready)과 runtime이 소유하며 validator는 필드 수준만 검사한다.
- **validator는 message를 바꾸지 않는다.** 실패는 protocol error 하나다([06 §2](06-wire-protocol.ko.md#2-record-framing과-decode)). 검사를 통과하지 못한 record는 application에 닿지 않는다.
- **같은 값인지는 parse한 값으로 비교한다.** 재전송 대조나 descriptor 갱신처럼 "같은 내용"을 판정하는 규칙은 bytes가 아니라 parse한 값을 비교한다.
  bytes 비교는 golden 시험에만 쓴다.
- **`payload-descriptor-frame`.** payload를 싣는 command는 `payload_descriptor`가 있으면 head 뒤 bytes(0 byte 가능)가 payload이고,
  없으면 head 뒤 bytes가 0 byte여야 한다. 두 방향 모두 검사한다([06 §2](06-wire-protocol.ko.md#2-record-framing과-decode)).
- **validator 규칙은 한 곳이 소유한다.** 같은 규칙을 runtime 코드에 다시 쓰지 않는다. 규칙이 필요하면 `.proto` 주석에 이름을 더하고 validator를 다시 생성한다.

## 9. 잘못된 입력과 decode 결과

service wire는 host 사이의 내부 wire이며 버전이 `hello`에서 같음이 확인되므로, unknown 필드와 중복을 별도로 거부하지 않는다.

- **unknown 필드는 건너뛴다.** unknown 필드를 거부하는 raw scanner를 두지 않는다.
- **중복 singular scalar 필드는 마지막 값을 쓴다.** message 타입 필드는 병합한다. 이는 protobuf의 규칙이며 중복을 거부하는 검사를 두지 않는다.
- **parse가 실패하면 그 record는 폐기하고 protocol error를 관측한다.** parse가 성공한 뒤 [§8](#8-생성된-validator)의 validator가 실패해도 protocol error다.
  parse에 실패한 record는 부분 decode로 correlation을 되찾지 않는다. 호출자는 자신의 deadline으로 완료한다. 이 규칙 하나가 모든 command에 적용된다.
- **decode 결과는 호출 밖으로 나가는 값만 소유 사본으로 가진다.** parse가 쓴 임시 message나 buffer를 가리키는 참조는 decode 호출 밖으로 나가지 않는다.
  이 규칙은 네 언어에 공통이며, scratch buffer를 재사용하는 방식은 구현 서술이다.

## 10. Durable envelope

저장소에 남는 bytes는 프로세스보다 오래 살아 형식 판별과 무결성이 필요하다. 그래서 envelope는 유지하고 body만 protobuf로 바꾼다.

- **envelope.** magic 4 byte, formatVersion 1 byte, flags 2 byte(big-endian), body 길이 4 byte(big-endian), protobuf body, 그리고 magic부터
  body까지를 덮는 CRC-32C(Castagnoli) 4 byte(big-endian)다. 정의한 flag bit는 없으므로 flags가 0이 아니면 거부한다.
- **formatVersion은 `2`다.** 옛 format 1 값은 "인식하지 못하는 format은 명시적으로 실패"([Redis Location Store §10](../05-location-relocation/02-location-store-redis.ko.md#10-검증-요구))로 처리되며 변환 경로가 없다.
- **protobuf body로 바뀌는 durable format은 셋이며 이름이 `-v2`로 끝난다.** `instance-activation-recovery-v2`(`ZLIA`),
  `relocation-data-chunk-v2`(`ZLTC`), `relocation-manifest-v2`(`ZLTM`). 이름의 숫자는 formatVersion과 같다. body는 각각 같은 이름의 protobuf message다.
  셋은 Relocation Store에 최대 24시간 남으므로([Redis Relocation Store](../05-location-relocation/03-relocation-store-redis.ko.md)) 업그레이드 전 값이 남아 있어도 보관 기한 뒤 사라진다.
- **`authority-payload-v1`(`ZLAU`)은 바꾸지 않는다.** Location Store authority record의 `payload`라 객체가 사는 동안 남기 때문이다.
  formatVersion `1`과 지금 body 배치를 그대로 쓰며, 형식은 [Location runtime §3.4](../05-location-relocation/01-location-runtime.ko.md#34-여러-언어가-같은-redis-record를-읽고-쓰는-방법)의 authority record `payload`와 공용 golden이 소유한다.
- **Store 값이 싣는 application payload는 body 안에 있다.** Store 값은 wire record가 아니어서 head 뒤 payload가 없으므로 body의 `payload` bytes 필드가 payload를 싣고,
  packet name과 content type은 같은 body의 `payload_descriptor`가 싣는다. `instance-activation-recovery-v2`와 `creation-operation-terminal-v2`가 그렇다.
- **`creation-operation-terminal-v2`는 envelope 없이 protobuf message bytes 그대로다.** 옛 v1 bytes는 첫 byte가 version `1`이라 protobuf에서 필드 번호 0의
  tag로 읽혀 parse가 실패하므로 명시적 실패가 된다. Store는 이 bytes를 해석하지 않고 그대로 보관만 하며 보관
  기한은 최초 deadline에서 5분 뒤까지다([Location runtime §7](../05-location-relocation/01-location-runtime.ko.md#7-actor와-user-spot을-만든다)). 그러므로 이관 없이 진행 중인 생성 작업의 deadline + 5분이
  지난 뒤 배포한다. 이 문장은 0.37.0 릴리스 노트의 업그레이드 절에도 둔다.
- **decoder는 magic·version·길이·checksum을 모두 확인한 뒤에 body를 parse한다.** 하나라도 어긋나면 실패이며 부분 복원은 없다.
  body의 parse와 validator는 [§8](#8-생성된-validator)·[§9](#9-잘못된-입력과-decode-결과)를 따른다. 저장소 provider는 이 bytes를 해석하지 않는다.
- **오래 남는 값은 형식을 바꾸지 않는다.** `object-creation-intent`는 독립한 Store 값이 아니라 authority record의 `pendingCreation` 필드이므로
  authority JSON 형식을 따르며 바뀌지 않는다. `relocation-root-pointer`의 형식도 바뀌지 않는다.
  `aggregate-participant-mutation-bytes`의 형식과 participant ID 규칙도 바뀌지 않으며 [09. JSON 저장 형식](../05-location-relocation/09-json-storage-formats.ko.md)이 소유한다.

## 11. Relocation logical stream

`relocation-envelope-v2`는 source memory에서 target으로 직접 흐르는 logical stream이다. 이 stream은 protobuf message 하나가 아니라 record의 연속이며,
record 하나는 다음 순서의 bytes다.

1. **header 길이.** varint(protobuf의 length-delimited와 같은 길이 표기).
2. **header.** 그 길이만큼의 `RelocationRecordHeader` message. 어떤 record인지(`record` oneof)와 `payload_length`를 담는다. 첫 record는 root다.
3. **payload.** header가 선언한 `payload_length` byte의 raw application payload. 없으면 0 byte다. 예외는 join relocation saved work(`record` case 15)로,
   payload가 `.proto`의 `JoinRelocationSavedWorkPayload` message bytes다.

- **record의 종류와 순서, header 필드는 `.proto`가 정한다.** application state와 saved work의 record만 payload를 가진다. participant별 vector의 정렬·유일은 validator가 검사한다.
- **chunk는 stream을 모든 byte 경계에서 나눌 수 있다.** header 길이, header, payload 안쪽에서 끊겨도 된다. chunk 크기와 전송은 [06 §9](06-wire-protocol.ko.md#9-maintenance-capture와-relocation-envelope)와
  [Relocation 흐름 §4.2](../05-location-relocation/04-relocation-flow.ko.md)가 정한다.
- **CRC-32C는 stream bytes 전체를 덮는다.** record마다 header 길이 varint, header, payload 전부가 입력이다. source가 stream을 만들며 누적하고, target이 받는 대로 누적해 마지막에 한 번 확인한다. chunk 경계와 record 경계는 값에 영향을 주지 않는다.
- **receiver는 표준 parser로 header를 parse하고, 그 record의 payload를 buffer 하나에 모은다.** stream 전체를 담는 buffer는 할당하지 않는다. buffer는 record마다 하나이며
  record를 소비한 뒤 정리한다. header 길이는 `relocationRecordHeaderBytes`(16,384 byte) 이하여야 하고, 선언한 `payload_length`는 아래 한도 이하여야 한다. 넘으면 buffer를 할당하기 전에 거부한다.
- **성공은 마지막 chunk에서만 확정한다.** 누적 길이와 CRC-32C가 [Prepare](06-wire-protocol.ko.md#relocation-manifest와-direct-chunk-transfer)가 선언한 값과 같고, 마지막 record가 완결되어 있고, 마지막 record 뒤에 남는 byte가 없어야 한다.
  마지막 chunk에서 record가 미완성이거나 record 뒤에 byte가 남으면 실패다.
- **join relocation saved work(case 15)의 고정 값은 validator 상수가 소유한다.** payload descriptor의 packet name은 `__zlink.actor.routed_join.recovery`,
  content type은 `application/x-zlink-actor-routed-join-recovery-v2`다. metadata는 serialized protobuf byte 수로 `joinRelocationMetadataBytes`(262,144 byte = 256 KiB)
  이하다. relocation content type은 `application/vnd.zlink.actor-relocation.recreate`와 `application/vnd.zlink.actor-relocation.snapshot` 둘 중 하나다.
  언어 코드는 이 값을 다시 적지 않고 생성 상수를 쓴다.
- **join relocation saved work(case 15)의 `operation`은 늘 있고, 완료 callback 요청은 `completion`의 presence 하나가 나타낸다.** routed join은
  terminal-once operation이므로 source는 deferred completion이 없어도 operation ID를 발급한다([OperationId](../00-foundation/02-glossary.ko.md)).
  `completion`(빈 `JoinCompletionRequested`)이 있으면 target은 recovery 뒤 `onJoinCompleted` callback을 실행하고, 없으면 실행하지 않는다
  (예: Spot leave 뒤 내부 Entry 재입장). target은 callback 여부를 operation ID 유무로 추론하지 않는다(2026-12-11 PM 결정, #66).
- **한도는 이 절 하나가 소유한다.** participant 하나의 application state(capture 결과)는 64 MiB 이하, relocation envelope(stream bytes 전체)는 256 MiB 이하다. 네 언어가 같은 값을 쓴다.
  source는 capture에서 거부하고 relocation 결과는 `Blocked/StateIncompatible`이다([Host relocation 흐름 §13](../05-location-relocation/05-host-relocation-flow.ko.md#13-relocate-완료와-실패)).
  target은 header나 선언된 전체 길이를 읽는 즉시 `ProtocolError`로 거부하며 source의 결과는 `Blocked/RelocationFailed`다.
  한도를 넘었다는 세부는 log와 trace에만 남긴다([Framework 오류 모델 §2](../00-foundation/07-framework-error-model.ko.md#2-공통-errorkind)). 다른 문서와 코드는 이 숫자를 다시 적지 않고 이 절을 가리킨다.

## 12. 검증 요구

- **네 언어의 encode bytes가 같다.** 같은 값을 네 언어가 encode하면 golden fixture와 byte 단위로 같아야 한다. 한 언어라도 어긋나면 그 언어 구현의 결함이며
  decode 값 비교로 낮추지 않는다.
- **golden은 정상 bytes와 거부 입력을 함께 둔다.** 거부 입력은 parse 실패와 validator 실패를 따로 담는다. 형식이 바뀐 golden은 이름이 `-v2`로 끝난다.
- **`.proto`와 validator 규칙이 함께 바뀐다.** 새 필드·enum 값·command를 더하는 변경은 같은 변경에서 `.proto`의 주석(값의 종류, 규칙 이름), validator 규칙, golden을
  갱신한다. 주석이 없는 필드는 생성 검사가 실패시킨다.
- **정수 타입은 주석과 맞아야 한다.** `fixed64`·`fixed32` 필드의 주석 종류가 random·hash가 아니거나, random·hash 필드가 varint이면 검사가 실패한다.
- **relocation stream은 chunk 경계를 바꿔도 같은 결과를 낸다.** 모든 byte 경계에서 나눈 입력이 같은 record와 같은 CRC-32C를 만들고, 한도를 넘는 입력은 같은 오류로 거부된다.
- **생성 결과 대조와 `.proto` 검사는 `zlink-wire`의 검사 절차가 실행한다.** 생성 파일을 직접 고친 변경은 이 검사가 실패시킨다([06 §12](06-wire-protocol.ko.md#12-검증-요구)).
- **hot path command는 이전 구현보다 느려지지 않는다.** `actorSend`·`actorRequest`·`nodeSend` 등의 encode·decode를 ws1에서 이전 구현과 A/B로 잰다.

---

[Channel·Transport 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 06. Service wire protocol](06-wire-protocol.ko.md)
