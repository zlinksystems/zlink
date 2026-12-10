<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync wire

**wire 2(0.37.0, #6862, 호환 없음)**: 스냅샷은 JSON `NetworkSyncSnapshotV1` 대신 이진 `NetworkSyncObjectsV2`로 보낸다. Input의 `last_snapshot_tick`은 없앤다. Input·Ping·Pong과 행동은 아래 JSON 정의 그대로이다. 서버와 client는 같은 버전으로 함께 배포한다.

`NetworkSyncObjectsV2`가 담는 값과 규칙은 [입력과 스냅샷 §4](../../../framework/doc/framework/common/spec/network-sync/05-input-and-snapshot.ko.md#4-스냅샷)가 정한다: `anchor`(아래 `Anchor`와 같은 값), `fragment`(`index`, `count`), `records`(객체 ID `u32`, 값 길이, 값 바이트 — 값은 옵션 `Codec`의 바이트 그대로이며 base64를 쓰지 않음), `removed`(객체 ID 목록, 신뢰 패킷에만), 그리고 첫 조각에만 `last_action_id`·`last_applied_input_tick`·`used_fallback_input`·`input_feedback`, 값의 코덱. 바이트 배치(필드 순서, 정수 폭과 byte order, 길이 표현, 생략 표시)는 `wire-v2.json`이 단일 정의이며 구현 PR(#6862)에서 fixture·`validate.py`와 함께 더한다. 아래 JSON 정의 가운데 `Snapshot`과 `last_snapshot_tick`, 델타 문단은 wire 1(0.36.0) 기록이다.

`wire-v1.json`은 packet 이름과 payload 필드의 단일 정의입니다. 기존 STREAM의 typed application one-way 메시지이며 기본 `framework-json-v1`을 사용합니다. fixture의 `packet`은 STREAM packet 이름이고 `payload`는 실제 JSON payload 텍스트입니다. fixture 바깥의 메타데이터는 wire에 포함되지 않습니다.

모든 정의된 필드는 필수입니다. `?`는 명시적인 null을 허용하며 필드 생략은 허용하지 않습니다. `wire-v1.json`의 `optional`에 적힌 필드는 생략할 수 있으며, 있으면 그 필드의 타입을 따릅니다(타입이 `?`로 끝나지 않으면 null 불가). 생략하면 받는 쪽은 그 필드에 적힌 기본값을 씁니다. 모르는 선택 필드는 읽는 쪽이 무시하므로 선택 필드를 더해도 wire 버전은 바뀌지 않습니다. 알 수 없는 필드는 무시하고, 모든 객체의 중복 필드는 거부합니다. 문자열은 대소문자를 구분합니다. `game` 값의 구조와 null 허용 여부는 게임 DTO가 정합니다.

Input에는 `payload_codec`을 보낼 수 있습니다(wire 1에서는 Snapshot에도). 이 필드가 없거나 null이면 `input`과 행동의 `payload`는 기존 JSON 표현을 따릅니다. 값이 `application/x-protobuf` 또는 `application/x-msgpack`이면 해당 필드에 Framework 코덱이 만든 바이트를 패딩을 포함한 base64 문자열로 담습니다. Input의 코덱은 패킷에 든 모든 행동에 적용합니다. 이진 코덱을 쓰는 송신자는 콘텐츠 타입을 표준 소문자로 보내며, 수신자는 설정된 코덱과 같은 값만 받습니다. 이진 코덱 모드는 양쪽 모두 지원해야 사용할 수 있습니다.

네 패킷의 STREAM 코덱은 JSON입니다. 패킷 이름, Ping과 Pong의 payload, 시간축·입력 피드백 필드의 표현은 기존과 같습니다. 이진 코덱을 쓸 때도 입력 크기 제한은 JSON payload 전체에 적용하며, 델타를 고를 때는 전체 상태와 델타를 각각 코덱으로 인코딩한 뒤 base64 크기를 비교합니다.

wire 1의 델타(`base_tick`·`delta`)는 wire 2에서 없앴다([기법과 적용 범위 §5.1](../../../framework/doc/framework/common/spec/network-sync/10-techniques-and-coverage.ko.md#51-델타-스냅샷)).

| 정의 타입 | 표현과 범위 |
|---|---|
| `u64` | 부호와 선행 0 없는 10진 문자열, 0..18446744073709551615 |
| `positive_u64` | `u64` 중 1..18446744073709551615 |
| `i64` | 선행 0과 양수 부호가 없는 10진 문자열, -9223372036854775808..9223372036854775807. `-0`은 허용하지 않음 |
| `u16` | 부호와 선행 0 없는 10진 문자열, 0..65535 |
| `string`, `bool` | JSON 문자열, JSON boolean |
| `T[]` | T의 JSON 배열 |

`match_id`는 불투명한 매치 식별자입니다. `epoch`, `tick`, `target_tick`, `last_snapshot_tick`, `last_action_id`, `last_applied_input_tick`, `probe_id`, `action_id`는 각각 세대·틱 또는 식별 순번입니다. `last_action_id`는 해당 epoch에서 이 Actor가 마지막으로 수락된 행동 번호이며, 수락된 행동이 없으면 null입니다. 재접속한 client는 다음 번호부터 이어갑니다. `t1_us`, `hold_us`, `since_tick_us`, `arrival_margin_us`, `tick_us`의 단위는 마이크로초입니다. `tick_us`는 양수이고 `arrival_margin_us`만 음수를 허용합니다. `tick`은 최신 완료 틱입니다. `input_feedback`은 해당 입력의 관측값이고 `used_fallback_input`은 마지막 적용 입력 틱의 대체 입력 사용 여부입니다.

`u64`, `positive_u64`, `i64`는 표의 범위를 따르는 64비트 정수이며 10진 JSON 문자열로 표현합니다. `disposition`은 `wire-v1.json`의 `enums`에 선언한 이름을 대소문자까지 맞춰 JSON 문자열로 표현합니다. 선언하지 않은 이름, JSON 숫자, 숫자 ordinal 문자열은 거부합니다. 정수와 enum 표현은 [framework-json-v1 §5](../../../framework/doc/framework/common/spec/server/00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile)를 따릅니다.

`fraction_q16`은 보간 비율에 65536을 곱해 내림한 값이며, 0..65535의 부호 없는 16비트 정수입니다. 비율을 복원할 때는 이 값을 65536으로 나눕니다.

서버의 입력 판정 사유는 `InputDisposition` 하나로 대응합니다(`plugins/network-sync/server/Simulation/InputFeedback.cs`의 `ToWire`): `Accepted` → `Accepted`, `Late` → `Late`, `DuplicateTick`·`DuplicateAction` → `Duplicate`, `WrongMatch`·`WrongEpoch`·`UnknownActor`·`InvalidSize`·`RateLimited`·`InvalidTick`·`TooFarAhead` → `Rejected`. `action_id`는 Actor마다 같은 epoch 안에서 증가해야 하며, 같거나 작은 ID는 `Duplicate`입니다. Actor가 나갔다가 다시 들어오거나 새 epoch가 시작되면 새 순서로 시작합니다.

검증: `python3 plugins/network-sync/protocol/validate.py`. 이 검증은 정의와 fixture만 검사하며 실제 언어별 serializer의 적합성 시험을 대신하지 않습니다.

`snapshot_us`(`Anchor`의 선택 필드, `u64`)는 서버가 스냅샷을 보내는 간격(마이크로초, `⌈1,000,000 / 초당 스냅샷 수⌉`)이며, 생략하면 client는 50000(50밀리초)을 씁니다. [타임라인 앵커 §1](../../../framework/doc/framework/common/spec/network-sync/03-timeline-anchor.ko.md#1-앵커)을 보십시오. `Snapshot`은 `state`를 담거나, 또는 `base_tick`과 `delta`(client가 `last_snapshot_tick`으로 확인한 `base_tick` 스냅샷 상태에 대한 델타)를 담으며 둘을 함께 담지 않습니다. 델타를 적용하지 못하는 client가 보낼 전체 재요청 패킷은 아직 정의하지 않았습니다.
