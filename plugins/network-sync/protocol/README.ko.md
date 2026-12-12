<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync wire

서버와 client는 wire 2를 함께 배포한다. 유지 입력, 행동 값, Ping과 Pong은 STREAM typed JSON을 쓴다. 스냅샷은 STREAM Raw 패킷 `NetworkSyncObjectsV2`를 쓴다.

앵커, 조각 번호, 객체 레코드, 신뢰 패킷의 삭제 목록, 첫 조각의 입력 피드백은 [입력과 스냅샷 §4](../../../framework/doc/framework/common/spec/network-sync/05-input-and-snapshot.ko.md#4-스냅샷)를 따른다. 조각마다 객체 값의 코덱을 적고, 값은 인코딩된 바이트 그대로 담는다. 봉투 flags의 bit 5는 값 필드 없이 신뢰 패킷에만 세우는 `reliable` 표시다. 바이트 순서, 필드 폭, 길이 및 생략 표시는 [wire-v2.json](wire-v2.json)이 정한다. 서버 encoder와 Unity decoder는 같은 [golden fixture](fixtures-v2.json)를 쓴다.

| 봉투 flags bit | 의미 |
|---:|---|
| 0 | `snapshot_us` 필드 있음 |
| 1 | `last_action_id` 필드 있음 |
| 2 | `last_applied_input_tick` 필드 있음 |
| 3 | `used_fallback_input` |
| 4 | `input_feedback` 필드 있음 |
| 5 | `reliable` 패킷 표시 |

[wire-json.json](wire-json.json)은 typed JSON 필드를 정한다. `?`로 끝나는 타입은 명시적 null을 허용한다. `optional`에 나열한 필드는 생략할 수 있다. 중복 필드는 거부하며 모르는 필드는 무시한다. 필드 이름과 열거형 값은 대소문자를 구분한다. 게임 값의 구조와 null 허용 여부는 게임 DTO가 정한다.

| 타입 | JSON 표현 |
|---|---|
| `u64`, `u16` | 정수 폭 안의 부호 없는 정규 10진 문자열 |
| `positive_u64` | 0보다 큰 부호 없는 정수의 정규 10진 문자열 |
| `i64` | 양수 부호와 음수 0을 허용하지 않는 정규 10진 문자열 |
| `string`, `bool`, `T[]` | JSON 문자열, boolean 또는 T의 배열 |

`payload_codec`이 없거나 null이면 입력과 행동 값에 JSON을 쓴다. `application/x-protobuf` 또는 `application/x-msgpack`이면 해당 코덱의 바이트를 패딩을 포함한 base64로 보낸다. 한 패킷의 모든 게임 값에는 같은 코덱을 쓴다. 수신 크기 제한은 JSON 본문 전체에 적용한다.

`fraction_q16`은 보기 시점의 보간 비율에 65,536을 곱한 뒤 내림한 값이다. 65,535가 넘으면 65,535를 저장한다. 부호 없는 16비트 정수로 저장한 값을 읽을 때 65,536으로 나눈다.

서버는 입력 수락 결과를 다음과 같이 `InputDisposition`에 대응시킨다.

| 서버 수락 결과 | Wire 값 |
|---|---|
| `Accepted` | `Accepted` |
| `Late` | `Late` |
| `DuplicateTick`, `DuplicateAction` | `Duplicate` |
| `WrongMatch`, `WrongEpoch`, `UnknownActor`, `InvalidSize`, `RateLimited`, `InvalidTick`, `TooFarAhead` | `Rejected` |

`action_id`는 같은 epoch에서 Actor마다 증가한다. 이전에 수락한 ID 이하인 행동은 `Duplicate`다. Actor가 퇴장 후 다시 가입하거나 epoch가 바뀌면 새 순서를 시작한다.

`snapshot_us`는 스냅샷 기회 사이의 간격이다. 서버는 1,000,000을 초당 스냅샷 수로 나눈 값을 올림해 알린다. 필드가 없으면 client는 50,000마이크로초를 쓴다. [타임라인 앵커](../../../framework/doc/framework/common/spec/network-sync/03-timeline-anchor.ko.md#1-앵커)

`python3 plugins/network-sync/protocol/validate.py`로 JSON과 이진 fixture를 검사한다.
