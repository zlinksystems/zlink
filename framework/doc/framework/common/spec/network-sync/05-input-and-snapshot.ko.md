---
title: "입력과 스냅샷"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 04. 틱 루프](04-tick-loop.ko.md) · [다음: 06. 예측과 롤백](06-prediction-and-rollback.ko.md)

# 입력과 스냅샷

> 이 문서는 client가 서버로 보내는 입력과 서버가 client로 보내는 스냅샷의 처리 규칙을 정한다. 필드 이름과 표기는 [wire](../../../../../../plugins/network-sync/protocol/README.md)가 소유하고, 이 문서는 필드의 뜻과 서버·client의 동작만 정한다.

## 1. 입력의 두 종류

client는 입력을 두 패킷으로 나눠 보낸다(UDP 채널 배정은 §6).

- 유지 입력(`NetworkSyncInputV1`의 `input`): 목표 틱(`target_tick`)에 적용할 플레이어의 입력 상태이다. 입력이 없는 틱에는 직전 값을 유지할 수 있다.
- 일회성 행동(`NetworkSyncActionsV1`의 `actions`): 발사처럼 한 번만 실행해야 하는 행동의 목록이다. 직전 값을 유지하지 않는다. 행동마다 `action_id`를 가진다. 행동마다 발생 시점의 view를 보관해 전송하며, 재전송에도 처음의 view를 쓴다([지연 보상 §1](07-lag-compensation.ko.md#1-화면-시점)).

행동 패킷에는 `match_id`, `epoch`, `target_tick`과 비어 있지 않은 행동 배열이 들어 있다. 유지 입력 패킷의 `actions`는 늘 빈 배열이다. 비어 있지 않으면 서버는 그 패킷을 decode 오류로 보고 버린다. 행동이 들어오는 경로는 행동 패킷 하나뿐이다(0.36.0, 호환 없음).

입력 패킷에는 현재 `match_id`와 `epoch`, client가 보낸 시각 `t1_us`도 들어 있다.

## 2. 입력의 수용

서버는 입력 패킷을 받으면 아래 순서로 검사한다. 앞의 검사에서 걸리면 뒤의 검사는 하지 않는다.

1. 패킷의 바이트 길이가 0이거나 4,096바이트를 넘으면 서버는 패킷을 Spot으로 전달하지 않고 버린다. 응답도 하지 않는다.
2. `match_id`가 이 매치와 다르면 `WrongMatch`이다.
3. `epoch`가 서버의 현재 epoch와 다르면 `WrongEpoch`이다.
4. 보낸 Actor의 수신자가 등록돼 있지 않으면 서버는 입력을 버리고 응답하지 않는다.
5. `target_tick`이 0 이하이면 `InvalidTick`이다.
6. 같은 Actor가 최근 1초 안에 보낸 입력이 120개이면 `RateLimited`이다. 정확히 1초 전에 도착한 입력은 세지 않는다. 이 계산에는 아래 검사에서 `Late`나 `TooFarAhead` 등으로 판정된 입력도 들어간다.
7. 입력의 목표 틱이 이미 시작했거나 지금 시각과 같으면(논리 시작 시각까지 남은 시간이 0 이하) `Late`이다. 상세는 [과부하와 늦은 행동](09-overload-and-late-actions.ko.md)이 소유한다.
8. 목표 틱이 서버의 마지막 실행 틱보다 한 초 분량(초당 틱 수만큼의 틱)을 넘게 앞서면 `TooFarAhead`이다.
9. 같은 Actor의 같은 목표 틱에 이미 입력이 있으면 `DuplicateTick`이다.
10. 이미 받아들인 `action_id`의 행동은 그 행동만 건너뛴다. 같은 패킷의 새 `action_id` 행동과 입력은 계속 처리한다. 패킷 안에서 앞 행동보다 번호가 크지 않은 `action_id`가 있으면 `DuplicateAction`이며 입력 전체를 받아들이지 않는다. (확정: 대표님 09:06·PM 09:08)
11. 위를 모두 통과하면 `Accepted`이다. 서버는 입력과 건너뛰지 않은 행동을 그 틱의 대기 목록에 넣는다(확정: 대표님 09:06·PM 09:08).

유지 입력 패킷에는 행동이 없으므로 10번을 건너뛴다. 행동 패킷도 위 순서로 검사한다. 차이는 셋이다. 6번은 행동 패킷을 유지 입력과 따로 센다(각각 최근 1초에 120개). 9번은 적용하지 않으므로 같은 목표 틱의 유지 입력과 행동은 어느 쪽이 먼저 와도 받아들이고 그 틱에서 합친다. 10번에서 건너뛰고 남은 행동이 없으면 `DuplicateAction`이다. 7번(`Late`)의 행동 처리는 늦은 행동 정책을 따른다([과부하와 늦은 행동](09-overload-and-late-actions.ko.md)).

서버는 한 번 받아들인 `action_id` 가운데 가장 큰 값만 기억한다. 한 입력 패킷의 행동은 번호가 커지는 순서여야 한다.

wire에는 아래 네 가지 결과(`disposition`)만 내보낸다.

- `Accepted`: `Accepted`
- `Late`: `Late`
- `DuplicateTick`, `DuplicateAction`: `Duplicate`
- 나머지(`WrongMatch`, `WrongEpoch`, `InvalidTick`, `RateLimited`, `TooFarAhead`): `Rejected`

크기 검사 실패(`InvalidSize`)도 wire에서는 `Rejected`에 대응하지만, 서버 플러그인에서는 1번에서 걸러져 나타나지 않는다.

서버 안에서 입력을 받아들인 결과는 열한 가지(`InputDisposition`)이다: `Accepted`, `WrongMatch`, `WrongEpoch`, `UnknownActor`, `InvalidSize`, `RateLimited`, `InvalidTick`, `TooFarAhead`, `Late`, `DuplicateTick`, `DuplicateAction`. 위 목록에 없는 `UnknownActor`는 틱 코어가 매치에 없는 Actor의 입력을 받았을 때의 결과이고 wire에서는 `Rejected`에 대응한다. 서버 플러그인은 수신자가 없는 Actor의 입력을 4번에서 버리므로 이 결과는 나타나지 않는다.

## 3. 틱에 쓰는 입력 정하기

서버는 틱을 실행할 때 플레이어마다 입력을 하나 정한다.

- 그 틱에 받아들인 입력이 있으면 그 입력과 행동을 쓴다.
- 없으면, 마지막으로 입력을 적용한 틱이 있고 현재 틱과의 차이가 유지 시간 이내이면 그 마지막 입력을 다시 쓴다. 유지 시간은 옵션 `InputHold`이며 기본 150밀리초이다. 틱 수로는 `⌈InputHold / 틱 하나의 길이⌉`이다. 초당 틱 30이면 `⌈150밀리초 / 33.33밀리초⌉ = 5`틱이고, 초당 틱 60이면 9틱이다.
- 그 밖이면 게임의 빠진 입력 callback(`MissingInput`)이 만든 값을 쓴다. 이 callback은 구현하지 않아도 되며, 구현하지 않으면 `default(TInput)`을 쓴다.

받아들인 입력 없이 정한 입력은 대체 입력이다. 서버는 대체 입력을 쓴 틱을 마지막 적용 틱으로 기록하지 않는다. 다음 스냅샷의 `used_fallback_input`이 대체 입력 여부를 알린다.

서버는 `Step`의 입력 뷰에 입력 출처 `Source`를 싣는다.

- `Received`: 그 틱에 받아들인 입력이다.
- `Held`: 직전 입력을 유지한 값이다.
- `Missing`: `MissingInput`이 만든 값(구현하지 않았으면 `default(TInput)`)이다.

wire의 `used_fallback_input`은 바꾸지 않는다. `Held`와 `Missing`이면 참이고 `Received`이면 거짓이다.

늦은 행동 정책이 `NextTick`이면 입력은 `Late`로 버리고 행동만 받아들이는 틱이 생긴다. 이 틱에도 위 규칙으로 정한 입력과 그 행동을 함께 넘긴다. 기본 정책에서는 행동이 항상 입력과 함께 받아들여진다.

## 4. 스냅샷

게임 상태는 객체의 집합이다. 객체는 게임이 정한 ID(`NetworkSyncObjectId`, 부호 없는 32비트)와 값을 가진다. 점수판 같은 전역 상태도 게임이 정한 고정 ID의 객체로 표현한다.

스냅샷 기회(`SnapshotRate`)마다 서버는 `CaptureObjects`를 한 번 불러 그 시점에 존재하는 객체 전부의 (ID, 값)을 받는다. 값은 기회마다 한 번만 인코딩한다. 수신자마다 객체 선택기(§4.1)가 보낼 객체를 골라 조각(§4.2)으로 보낸다. 값은 객체별 절대값이고 델타는 없다([10 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)).

`CaptureObjects`는 그 시점에 존재하는 객체를 **모두** `Put`한다. 앞선 기회에 `Put`된 ID가 이번에 없으면 그 객체는 삭제된 것이다. 삭제를 알리는 API는 따로 없다. 같은 기회에 같은 ID를 두 번 `Put`하면 `ArgumentException`이다. 삭제를 실은 신뢰 패킷(§4.3)의 송신이 그 시점의 모든 수신자에게 끝나기 전에 같은 ID를 다시 `Put`하면 `ArgumentException`이다. 송신이 끝났다는 것은 수신자마다 그 패킷의 송신 호출이 결과와 상관없이 끝난 것이다. 바인딩이 없던 수신자는 다시 바인딩될 때 신뢰 전체 패킷으로 다시 시작하고, 퇴장한 수신자는 기다리지 않는다. 서버가 기억하는 것은 송신 중인 삭제뿐이며, 송신이 끝난 뒤의 재사용은 client의 객체별 tick 규칙(§4.4)이 새 객체로 적용한다.

스냅샷 패킷(`NetworkSyncObjectsV2`)에는 아래가 들어 있다.

- `anchor`: [타임라인 앵커](03-timeline-anchor.ko.md)가 정한 기준점이다. `tick`은 이 패킷이 담은 값의 틱이다.
- `fragment`: 그 수신자에게 그 기회에 가는 조각 중 이 조각의 번호(`index`)이다. 조각은 따로 적용되므로 조각 수는 싣지 않는다(Core는 크기가 맞는 조각을 바로 큐에 넣으므로 첫 조각을 보낼 때 전체 수를 알 수 없다).
- `records`: (객체 ID, 값) 목록이다.
- `removed`: 삭제된 객체 ID 목록이다. 신뢰 패킷(§4.3)에만 싣는다.
- `reliable`: 이 패킷을 신뢰 Send로 보냈다는 표시다. 서버는 신뢰 패킷(§4.3)에만 세우고 비신뢰 조각에는 세우지 않는다. connector 수신은 어느 채널로 왔는지 알려 주지 않으므로 client는 이 표시 하나로 §4.4의 보관 창 규칙을 적용할지 정한다. wire에서는 봉투 flags의 bit 5이며 값 필드는 없다.
- `last_action_id`: 스냅샷을 만든 시점에 서버가 이 수신자의 Actor에게서 받아들인 마지막 `action_id`이다. 적용한 번호가 아니라 받아들인 번호이다. 받아들인 행동이 없으면 없음이다.
- `last_applied_input_tick`: 스냅샷을 만든 시점에 이 수신자의 Actor에게서 받아들인 입력을 마지막으로 적용한 틱이다. 없으면 없음이다.
- `used_fallback_input`: 스냅샷을 만든 시점에 마지막으로 실행한 틱에서 이 수신자의 입력이 대체 입력이었는지이다.
- `input_feedback`: 서버가 이 수신자에게서 마지막으로 처리한 입력의 결과이다. 없으면 없음이다.

`input_feedback`에는 그 입력의 `target_tick`, `t1_us`, `hold_us`, `arrival_margin_us`, `disposition`이 들어 있다. `hold_us`는 서버가 그 입력을 받은 때부터 스냅샷을 보낼 때까지의 시간이다. `arrival_margin_us`는 목표 틱의 논리 시작 시각에서 도착 시각을 뺀 값이며 마이크로초 단위로 0에서 먼 쪽으로 올린다. 도착 시간을 재지 않았거나 재고도 쓰지 않은 입력(`WrongMatch`, `TooFarAhead` 등)은 0이다.

`last_action_id`, `last_applied_input_tick`, `used_fallback_input`, `input_feedback`은 그 수신자에게 그 기회에 가는 첫 조각(`index` 0)에만 싣는다. 조각이 여럿이어도 한 번이다.

정기 조각은 비신뢰 채널로 보내고 보류하지 않는다. 같은 채널의 뒤 조각이 앞 조각을 교체하는 것은 Core의 채널별 최신 규칙이 정한다([STREAM 소켓](../../../../../../core/doc/spec/core/socket/08-stream.ko.md), UDP 연결마다 채널별 최신 하나). 신뢰 패킷(§4.3)은 수신자별로 보낸 순서대로 간다. `input_feedback`은 첫 조각에 싣고, 그 조각이 받아들여지면 비운다. 시간축을 다시 맞출 때도 비운다. 첫 조각을 보내기 전에 입력이 여러 개 처리되면 마지막으로 처리한 입력의 결과만 나간다.

수신자가 없으면 `CaptureObjects`를 부르지 않는다. 앞 기회의 조각 제출이 아직 끝나지 않은 수신자는 그 기회의 선택을 건너뛴다. 점수는 계속 쌓이고, 새로 보이게 된 객체의 최우선은 다음 기회로 이어진다.

### 4.1 객체 선택기

수신자 r과 그 수신자에게 보이는 객체 o마다 누적 점수 s(r,o)를 둔다. 매 기회 보이는 o는 s에 우선순위 × 관심 배율을 더한다. 우선순위는 `Put`이 주며 기본 1이다. 우선순위와 관심 배율은 0보다 큰 유한 값이어야 하고, 아니면 `ArgumentOutOfRangeException`이다(틱 처리 오류). 관심 배율은 관심 영역([13](13-area-of-interest.ko.md))이 주며, 관심 영역을 구현하지 않으면 모든 객체가 보이고 배율은 1이다. 새로 보이게 된 o는 그 기회에 가장 먼저 담는다. 기회당 조각 예산 K(옵션 `SnapshotFragments`, 기본 4) 안에서 s가 큰 순으로 담고, 담긴 o는 담을 때의 점수만큼 s에서 뺀다(송신 중에 쌓인 점수는 남는다).

s(r,o)는 o가 r에게 처음 보일 때 0으로 생기고, o의 삭제, r의 관심 영역 이탈, r의 퇴장·재접속, epoch 변경 때 지운다. 재접속과 epoch 변경 뒤에는 신뢰 전체 패킷(§4.3)으로 다시 시작한다.

점수 항목 수는 (수신자 수 × 그 수신자에게 보이는 객체 수)를 넘지 않는다. 한 기회의 `Put` 수 상한은 내부 상수 `MaxObjects` = 16,384이고, 넘으면 `Put`이 `InvalidOperationException`을 던진다(틱 처리 오류, [공개 인터페이스 §2.1](11-public-interface.ko.md#21-callback-호출-시점과-계약)). 16,384는 측정한 최대 객체 수 1,000의 16배이고, 수신자 100이면 점수 항목이 약 160만 개 이하로 제한된다. 이 값은 옵션으로 열지 않는다.

### 4.2 조각

조각기는 객체 경계로만 자르고, 조각 하나를 Core 비신뢰 한도 안에 맞춘다. 한도 값은 Core가 소유하며 플러그인은 거부 결과로만 안다. 조각기는 수신자마다 받아들여진 조각 가운데 가장 큰 크기를 다음 조각의 출발점으로 쓰고(처음과 재바인딩·재접속·epoch 변경 뒤에는 상한 없이 시작), Core가 크기로 거부할 때만 그 조각의 객체 목록을 반으로 나눠 다시 보낸다. 정기 조각 k(0 ≤ k < K)는 비신뢰 채널 `1 + k`로 간다(§6). 조각은 서로 기다리지 않고 따로 적용된다.

객체 하나가 비신뢰 한도를 넘으면 그 객체는 다음 신뢰 패킷으로 보내고 `zlink.network_sync.objects.too_large`에 1을 더한다.

객체 값 하나의 인코딩이 60 KiB(61,440바이트)를 넘으면 transport와 상관없이 `Put`이 `ArgumentException`을 던지고 틱 처리 오류 규칙(Spot 닫기)을 따른다. connector는 메시지 크기를 제한하지 않고 물리 한도는 UDP 신뢰 메시지 64 KiB 하나뿐이다([STREAM connector](../stream-connector/32-stream-connector.ko.md), TCP·TLS·WebSocket은 한도 없음, 서버 `MaxMessageSize`는 client→서버 방향만). 한 매치의 수신자가 서로 다른 transport를 쓰므로 플러그인은 가장 작은 물리 한도 64 KiB를 기준으로 모든 수신자에게 같은 값 한도를 적용해, 같은 게임 상태가 transport에 따라 다르게 실패하지 않게 한다. 64 KiB 가운데 4 KiB는 STREAM 헤더와 봉투(앵커·피드백·레코드 길이)의 몫이다.

### 4.3 신뢰 패킷

아래는 신뢰 `NetworkSyncObjectsV2`로 보낸다. 조각이 여러 개일 수 있다.

- 수신자 입장·재접속·epoch 변경: 그 수신자에게 보이는 객체 전체(초기 상태)
- 삭제와 관심 영역 이탈: `removed` 목록. 이탈은 그 수신자에게서 사라진 것이므로 client에게는 삭제와 같다. 다시 보이면 입장처럼 절대값을 보낸다.
- 비신뢰 한도를 넘는 객체(§4.2)

신뢰 패킷의 크기 상한은 물리 한도 64 KiB(UDP 신뢰 메시지)이며 비신뢰 조각의 출발점(§4.2)과 따로 둔다. 초기 상태 패킷의 첫 조각이 받아들여지지 않으면 그 수신자는 다음 기회에 초기 상태를 다시 보낸다. 한 수신자의 송신 실패는 그 수신자의 송신만 실패로 기록하고 Spot을 닫지 않는다(틱 처리 오류가 아니다).

### 4.4 client 적용

client는 객체마다 마지막 (tick, 값) 또는 (삭제 tick)을 기록한다. 받은 레코드나 삭제의 tick이 그 객체의 기록 tick 이하이면 그 항목만 버린다. 조각은 서로 기다리지 않고 따로 적용한다. 그래서 늦게 온 비신뢰 값은 삭제된 객체를 되살리지 못하고, 다시 보이게 된 객체는 더 큰 tick의 절대값으로 적용된다.

client는 비신뢰 조각의 레코드 가운데 tick이 보관 경계보다 작은 것을 객체와 상관없이 버린다. 보관 경계는 (받은 최신 앵커 tick − client가 지금 쓰는 보간 지연을 틱으로 올림한 값)이며 줄어들지 않는다 — 보간 지연이 커져도 앞서 정한 경계 아래로 내려가지 않는다. 경계보다 오래된 표본은 그리지 않는다. 값의 소유자는 client의 보간 지연 하나이고, 서버 내부 값 `MaxInterpolationDelay`와 따로 맞추지 않는다. 그래서 삭제 기록은 삭제 tick이 그 경계보다 오래되면 지운다 — 그보다 오래된 비신뢰 값은 먼저 버려지므로 되살릴 수 없다. `reliable` 표시가 있는 패킷(초기 상태·삭제·이탈·한도를 넘는 객체)은 이 규칙에서 빼고, epoch 변경·재접속 때는 기록을 모두 비운다.

## 6. 전송 채널

STREAM UDP 연결에서 패킷은 아래 경로로 간다(UDP 계약은 [STREAM 소켓 §4](../../../../../../core/doc/spec/core/socket/08-stream.ko.md#4-routed-send)와 docs `zlink/draft/framework/server/02-udp-transport.md`가 소유한다).

| 패킷 | 경로 |
|---|---|
| 유지 입력(`NetworkSyncInputV1`) | 비신뢰 채널 0 |
| 정기 스냅샷 조각 k(0 ≤ k < K, §4.2) | 비신뢰 채널 `1 + k` |
| 행동(`NetworkSyncActionsV1`) | 신뢰 Send |
| 가입·재접속·epoch 변경 뒤 보이는 객체 전체, 삭제, 관심 영역 이탈, 비신뢰 한도를 넘는 객체(§4.3) | 신뢰 Send |
| Ping·Pong | 신뢰 Send |

- 유지 입력이 사라지면 서버는 §3의 유지 규칙으로 틱을 채운다. 행동은 신뢰 Send이므로 사라지지 않는다.
- 정기 조각은 비신뢰 채널이므로 client에 순서가 바뀌거나 겹쳐 도착할 수 있다. client는 §4.4의 객체별 tick 규칙으로 오래된 항목만 버린다.
- UDP 계층이 유지 입력을 크기 때문에 거부하면(header와 payload 합이 Core 한도를 넘음) client는 같은 패킷을 신뢰 Send로 보낸다. 판정은 Core가 돌려준 크기 거부 결과 하나로 하고 한도 값을 따로 비교하지 않는다. 스냅샷은 조각기가 객체 경계로 잘라 한도에 맞추고, 한 객체가 한도를 넘을 때만 신뢰 패킷으로 보낸다(§4.2).
- 비신뢰 수정자를 일반 Send로 낮춰 처리하는 연결(TCP·TLS·WebSocket, 원격 relay)에서는 모든 패킷이 일반 Send로 간다.

## 5. 입력과 스냅샷의 한도

- 입력 패킷·행동 패킷 한 개의 크기: 4,096바이트
- 한 Actor의 입력 수와 행동 패킷 수: 각각 최근 1초에 120개
- 목표 틱이 앞설 수 있는 한도: 초당 틱 수만큼의 틱

## 7. 미정

- 입력 중복 전송, 입력 한도를 게임이 바꾸는 방법은 정하지 않았다. 델타는 없다([10 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)). 관심 영역은 [13](13-area-of-interest.ko.md)이 정한다.
- `InputHold`의 상한과 `⌈ ⌉` 올림이 맞는지는 정하지 않았다(0 이상 검사는 [공개 인터페이스 §3](11-public-interface.ko.md#3-서버-매치-옵션)). 기본 150밀리초는 30틱 기준 4.5틱이어서 올림하면 5틱이다. 60틱에서 9틱이 맞는 동작인지는 측정하지 않았다.
- `GetMissingInput`을 `MissingInput`으로 이름을 바꾸고 선택으로 만든 변경(abstract에서 virtual)은 [공개 인터페이스 §12](11-public-interface.ko.md#12-바뀐-점0360)에 적는다. `default(TInput)`이 "아무것도 안 누름"인 게임이 대부분인지는 확인하지 않았다(미확인).
- 입력 크기는 서버 플러그인이 Spot에 넘기기 전 한 곳에서 검사한다. 한도를 게임이 바꾸는 방법은 정하지 않았다.

## 7. 검증 요구

이 절은 wire 패킷과 서버 플러그인·client의 공개 표면만으로 확인한다.

**수용 순서**
- 4,097바이트 입력 패킷은 스냅샷의 `input_feedback`에 나타나지 않는다.
- 다른 `match_id`의 입력은 `Rejected`이다.
- 같은 목표 틱에 입력을 두 번 보내면 두 번째는 `Duplicate`이다.
- 번호가 같거나 작은 `action_id`를 가진 입력은 `Duplicate`이다.
- 목표 틱이 서버의 마지막 실행 틱보다 한 초 분량보다 더 앞서면 `Rejected`이다.
- 1초 안에 121번째 입력은 `Rejected`이다.

**틱 입력**
- 입력이 없는 틱에는 마지막 입력이 `InputHold` 이내(초당 틱 30, 기본값이면 5틱)까지 다시 쓰이고, 그 뒤부터 `MissingInput`의 값이 쓰인다.
- `MissingInput`을 구현하지 않은 게임은 유지 시간이 지난 뒤 `default(TInput)`을 받는다.
- 입력 뷰의 `Source`는 받은 틱에 `Received`, 유지한 틱에 `Held`, 대체한 틱에 `Missing`이다.
- 대체 입력(`Held` 또는 `Missing`)을 쓴 틱 뒤의 스냅샷은 `used_fallback_input`이 참이다.

**스냅샷**
- 앞선 기회에 `Put`한 ID를 이번 `CaptureObjects`에서 빼면 client에서 그 객체가 삭제된다.
- 같은 기회에 같은 ID를 두 번 `Put`하면 `ArgumentException`이다.
- 조각은 서로 기다리지 않고 따로 적용된다(한 조각을 잃어도 다른 조각의 객체는 갱신된다).
- 삭제 뒤 늦게 도착한 비신뢰 값은 삭제된 객체를 되살리지 못한다.
- 신뢰 패킷에만 `reliable` 표시가 있다. 최신 앵커가 보관 창보다 앞선 뒤 늦게 도착한 `reliable` 초기 상태는 적용되고, 같은 tick의 비신뢰 조각 레코드는 버려진다.
- 삭제 기록을 정리한 뒤 보간 지연이 커져도 보관 경계는 내려가지 않고, 그 삭제 tick 이하의 늦은 비신뢰 값은 객체를 되살리지 못한다.
- 비신뢰 한도를 넘는 객체는 신뢰 패킷으로 가고 `zlink.network_sync.objects.too_large`가 1 늘어난다.
- 값 인코딩이 60 KiB를 넘는 객체를 `Put`하면 `ArgumentException`이고 Spot이 닫힌다.
- `last_action_id`·`last_applied_input_tick`·`used_fallback_input`·`input_feedback`은 첫 조각(`index` 0)에만 있다.
- 받아들인 행동이 없는 Actor의 스냅샷은 `last_action_id`가 없음이다.
- 스냅샷을 보내기 전에 입력이 둘 처리되면 나중에 처리한 입력의 결과만 `input_feedback`에 있다.
