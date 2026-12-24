---
title: "JSON 저장 형식"
---

# JSON 저장 형식

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 08. Location·Relocation Store (PostgreSQL)](08-location-store-postgresql.ko.md)

> **이 장이 답하는 것** — Location Store와 Relocation Store에 오래 남는 값 가운데 protobuf로 옮기지 않은
> 형식이 무엇이고, 각 형식을 어느 절이 소유하는가. Location Store authority key 형식, 저장 JSON 형식의
> 소유 절 색인, 형식을 바꾸지 않은 bytes 값.
>
> **계약 소유** — 이 장은 authority key 형식과 두 bytes 값(`aggregate-participant-mutation-bytes`,
> participant ID 규칙)의 형식을 소유한다. 나머지 형식의 규칙은 §2의 소유 절이 정하며
> 이 장은 그 소유 절을 찾는 색인이다. service wire의 message와 durable envelope는
> [07. Service wire protobuf schema](../02-channel-transport/07-service-wire-schema.ko.md)가 소유한다.
>
> **함께 보는 계약** — [01. Location runtime](01-location-runtime.ko.md) ·
> [02. Location Store (Redis)](02-location-store-redis.ko.md) ·
> [03. Relocation Store (Redis)](03-relocation-store-redis.ko.md) ·
> [06. Service wire protocol](../02-channel-transport/06-wire-protocol.ko.md)

| 절 | 다루는 내용 |
|---|---|
| [1. Location Store authority key 형식](#1-location-store-authority-key-형식) | Actor·Spot authority key를 만드는 규칙 |
| [2. 저장 형식과 소유 절](#2-저장-형식과-소유-절) | JSON으로 남는 형식, 형식 이름과 소유 절 |
| [3. 형식을 바꾸지 않은 값](#3-형식을-바꾸지-않은-값) | JSON record, bytes 값, 이관 없이 남는 이유 |
| [4. 기계가 읽는 literal](#4-기계가-읽는-literal) | `zlink-wire`에 남는 저장 형식 JSON 하나 |

## 1. Location Store authority key 형식

객체가 지금 어느 node에 있는지 기록하는 저장소를
[Location Store](../00-foundation/02-glossary.ko.md#location-store)라고 한다. Actor와, 주소와 상태를 가지고
실행 node가 바뀌어도 같은 global ID로 계속 접근할 수 있는 논리 instance인
[Spot](../00-foundation/02-glossary.ko.md#spot)의 authority key를 만드는 규칙은 이 절이 정하고,
`zlink-wire`의 저장 형식 JSON([§4](#4-기계가-읽는-literal))과 golden fixture가 같은 값을 고정한다.

| 객체 | key 형식 |
|---|---|
| Actor | `zla1:a:<byte-length>:<encoded-ActorId>` |
| [Spot](../00-foundation/02-glossary.ko.md#spot) | `zla1:s:<byte-length>:<encoded-SpotRid>` |

- MeshName은 key에 포함하지 않으며 authority payload의 current placement attribute로만 저장한다.
- Percent encoding은 RFC 3986 unreserved byte만 그대로 두고 나머지는 uppercase hex로 표현한다.

## 2. 저장 형식과 소유 절

아래 이름은 `zlink-wire`의 저장 형식 JSON이 소유 절의 규범을 기계용 literal로 고정한 이름이다([§4](#4-기계가-읽는-literal)).
값의 뜻을 알려면 소유 절을 읽고, 소유 절을 바꾸면 그 literal도 함께 바꾼다. 한쪽만 바뀐 변경은 검사 또는 리뷰에서 거부된다.

| 이름 | 소유 조항 |
|---|---|
| `frameworkJsonV1Profile` | [Message model §5](../00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile) |
| `authorityKeyFormat` | [이 장 §1](#1-location-store-authority-key-형식) |
| `authorityStoreAccessProfile` | [Location runtime §6.1](01-location-runtime.ko.md#61-read와-cas) |
| `descriptorEnumerationProfile` | [Location runtime §4](01-location-runtime.ko.md#4-실행-중인-node와-제공-기능을-찾는다) · [§6.2](01-location-runtime.ko.md#62-여러-페이지를-같은-시점의-목록으로-읽는다) |
| `authorityStoreGenerationProfile` | [Location runtime §3.1~§3.3](01-location-runtime.ko.md#3-같은-id의-재생성과-owner-변경을-구분하는-값) |
| `authorityStoreDurabilityProfile` | [Location runtime §3.3](01-location-runtime.ko.md#33-현재-위치-record에-저장하는-값) · [§11](01-location-runtime.ko.md#11-host가-종료될-때-store-record를-정리한다) |
| `ownerLeaseAuthorityProfile` | [Location runtime §4.1](01-location-runtime.ko.md#41-대상-descriptor의-owner-lease-검증) · [§5](01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용) |
| `relocationRetentionPolicy` | [Redis Relocation Store §4](03-relocation-store-redis.ko.md#4-operation별-결과) · [§5](03-relocation-store-redis.ko.md#5-취소-오류와-결과-재구성) · [§6](03-relocation-store-redis.ko.md#6-payload-게시와-정리) |
| `relocationStorageProfile` | [Redis Relocation Store §2](03-relocation-store-redis.ko.md#2-공개-spi와-책임-경계)~[§6](03-relocation-store-redis.ko.md#6-payload-게시와-정리) · [06 §9](../02-channel-transport/06-wire-protocol.ko.md#9-maintenance-capture와-relocation-envelope) |
| `maintenanceAdmissionProfile` | [Host relocation flow §4](05-host-relocation-flow.ko.md#4-target을-선택하기-전에-확인하는-조건) · [§5](05-host-relocation-flow.ko.md#5-mode에-맞는-target을-선택한다) |

service wire 쪽 규범(multipart payload, relocation 전송 checksum, termination result, liveness)은 이름 붙은 profile이 아니라
[06](../02-channel-transport/06-wire-protocol.ko.md)의 해당 절이 직접 소유한다.

## 3. 형식을 바꾸지 않은 값

service wire를 protobuf로 바꾼 뒤에도 다음 값은 형식이 그대로다. Location Store provider(Redis·etcd·PostgreSQL)에 남은 값은 배포보다 오래 살아
같은 버전 배포만으로는 바꿀 수 없고, 옛 형식을 읽어 변환하는 경로도 두지 않기 때문이다([02. Location Store (Redis) §10](02-location-store-redis.ko.md#10-검증-요구)).

- **Location Store record와 Authority record.** canonical JSON이다. `recordVersion`은 JSON 안의 필드라 형식을 구분하는 데 쓰지 않는다
  ([01. Location runtime](01-location-runtime.ko.md)). authority record의 `pendingCreation`(`object-creation-intent`)은 독립한 Store 값이 아니라 이
  record의 필드이므로 같은 JSON 형식을 따른다.
- **저장된 relocation phase.** JSON이다.
- **`framework-json-v1`.** 저장 직렬화가 아니라 application payload의 공개 codec이다([Message model §5](../00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile)).
- **`relocation-root-pointer`.** 형식이 바뀌지 않는다.
- **`aggregate-participant-mutation-bytes`.** Participant의 membership 변경 record가 저장하는 본문 bytes다. 길이는 1 byte 이상 1 MiB 이하다. 길이 prefix는 record에 저장하지 않으며
  service wire에서는 protobuf `bytes` 필드의 길이가 대신한다. 크기 제한과 SHA-256은 본문 bytes에 적용한다([Location runtime §8.3](01-location-runtime.ko.md#83-aggregate-기록과-이동-대상-목록의-저장-형식)).
- **participant ID 규칙.** 이동 대상 목록은 participant를 canonical authority key의 UTF-8 bytes 오름차순으로 정렬해 0부터 번호(`index`)를 붙인 것이며,
  saved-work의 participant ID는 `index + 1`이다. saved work 항목은 `(participantId, order)`로 정렬되고 유일하다.
- **protobuf로 바뀐 Store 값은 이 장 밖이다.** `creation-operation-terminal-v2`처럼 protobuf로 바뀐 값의 형식은
  [07 §10](../02-channel-transport/07-service-wire-schema.ko.md#10-durable-envelope)이 소유한다. Authority record의 `payload` 필드가 싣는 `ZLAU` envelope(`authority-payload-v1`, 바뀌지 않음)는 [Location runtime §3.4](01-location-runtime.ko.md#34-여러-언어가-같은-redis-record를-읽고-쓰는-방법)가 소유한다. 이 장은 `payload`를 opaque bytes로 취급한다.

## 4. 기계가 읽는 literal

service wire schema JSON은 없다. `zlink-wire`는 이 장이 색인하는 저장 형식을 고정한 JSON 파일 하나만 갖는다. 그 파일의 literal은
[§2](#2-저장-형식과-소유-절)의 소유 조항을 기계가 대조할 수 있게 보존한 것이며, 소유 조항과 literal은 같은 변경에서 함께 바뀐다.

---

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 08. Location·Relocation Store (PostgreSQL)](08-location-store-postgresql.ko.md)
