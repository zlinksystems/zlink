<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync wire v1

`wire-v1.json`은 packet 이름과 payload 필드의 단일 정의입니다. 기존 STREAM의 typed application one-way 메시지이며 기본 `framework-json-v1`을 사용합니다. fixture의 `packet`은 STREAM packet 이름이고 `payload`는 실제 JSON payload 텍스트입니다. fixture 바깥의 메타데이터는 wire에 포함되지 않습니다.

모든 정의된 필드는 필수입니다. `?`는 명시적인 null을 허용하며 필드 생략은 허용하지 않습니다. `wire-v1.json`의 `optional`에 적힌 필드는 생략할 수 있으며, 있으면 그 필드의 타입을 따릅니다(타입이 `?`로 끝나지 않으면 null 불가). 생략하면 받는 쪽은 그 필드에 적힌 기본값을 씁니다. 모르는 선택 필드는 읽는 쪽이 무시하므로 선택 필드를 더해도 wire 버전은 바뀌지 않습니다. 알 수 없는 필드는 무시하고, 모든 객체의 중복 필드는 거부합니다. 문자열은 대소문자를 구분합니다. `json`은 게임이 정하는 JSON payload이며 그 구조와 null 허용 여부는 게임 DTO가 정합니다. byte sequence는 기본 profile의 padding된 base64 문자열입니다.

델타 스냅샷 확장은 `NetworkSyncSnapshotV1` packet 이름을 유지하고 호환성 없이 서버와 client를 함께 올린다(확정: PM 판정 2026-12-07). 델타 스냅샷은 `base_tick`과 `delta`로 `wire-v1.json`에 정의되어 있고 서버(`server/Server/WireMessages.cs`)와 client(`WirePackets.cs`)가 구현한다.

## 송신과 수락

- client는 유지 입력을 `NetworkSyncInputV1`로 비신뢰 채널 0에 보낸다. `actions`는 빈 배열로 보내고, 복원한 최신 snapshot 틱을 `last_snapshot_tick`으로 반복해서 보낸다. 전체 snapshot이 필요하면 이 필드에 `null`을 반복해서 보낸다.
- client는 일회성 행동을 `NetworkSyncActionsV1`로 신뢰 Send에 제출한다. payload는 `match_id`, `epoch`, `target_tick`과 비어 있지 않은 `actions` 배열이다. 각 행동은 기존 `action_id`, `payload`, 최초 `view`를 담는다. 같은 목표 틱의 유지 입력과 행동은 어느 쪽이 먼저 도착해도 수락할 수 있다. 서버는 기존 행동 ID 및 지각 처리 규칙을 적용한다. 패킷별 ingress 크기 한도는 4,096바이트이며, Actor별 초당 120개 한도를 입력과 행동에 각각 적용한다. 서버는 이전 client의 `Input.actions`도 읽는다. `NetworkSyncActionsV1`을 보내는 client는 해당 패킷을 처리하는 서버와 함께 배포한다.
- 서버는 평상시 전체 및 delta snapshot을 비신뢰 채널 1로 보낸다. 가입·재접속·epoch 변경 후 첫 전체 snapshot과 기준 복구용 전체 snapshot은 신뢰 Send로 보낸다. ACK를 기다리는 동안에도 정기 snapshot을 보낸다. 인코딩한 header와 payload의 합이 890바이트를 넘어 UDP 계층에서 거부된 정기 snapshot은 신뢰 Send로 보내고 `zlink.network_sync.snapshots.oversize_reliable`에 기록한다.
- 서버는 수락 가능한 입력 중 더 최신 목표 틱에 담긴 ACK만 적용한다. client가 확인한 틱을 서버가 보관하고 있으면 delta 기준으로 쓴다. client는 현재 epoch에서 이미 본 최신 틱보다 오래되거나 같은 snapshot을 버린다. 비신뢰 수정자를 낮춰 처리하는 STREAM 연결은 일반 Send를 쓴다.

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

`snapshot_us`(`Anchor`의 선택 필드, `u64`)는 서버가 스냅샷을 보내는 간격(마이크로초, `⌈1,000,000 / 초당 스냅샷 수⌉`)이며, 생략하면 client는 50000(50밀리초)을 씁니다. [타임라인 앵커 §1](../../../framework/doc/framework/common/spec/network-sync/03-timeline-anchor.ko.md#1-앵커)을 보십시오. `Snapshot`은 `state`를 담거나, 또는 `base_tick`과 `delta`(client가 `last_snapshot_tick`으로 확인한 `base_tick` 스냅샷 상태에 대한 델타)를 담으며 둘을 함께 담지 않습니다. 델타를 적용하지 못한 client는 `last_snapshot_tick`에 `null`을 보내 전체 상태를 요청합니다.
