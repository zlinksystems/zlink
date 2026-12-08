---
title: "입력과 스냅샷"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 04. 틱 루프](04-tick-loop.ko.md) · [다음: 06. 예측과 롤백](06-prediction-and-rollback.ko.md)

# 입력과 스냅샷

> 이 문서는 client가 서버로 보내는 입력과 서버가 client로 보내는 스냅샷의 처리 규칙을 정한다. 필드 이름과 표기는 [wire v1](../../../../../../plugins/network-sync/protocol/README.md)이 소유하고, 이 문서는 필드의 뜻과 서버·client의 동작만 정한다.

## 1. 입력의 두 종류

client는 입력을 두 패킷으로 나눠 보낸다(UDP 채널 배정은 §6).

- 유지 입력(`NetworkSyncInputV1`의 `input`): 목표 틱(`target_tick`)에 적용할 플레이어의 입력 상태이다. 입력이 없는 틱에는 직전 값을 유지할 수 있다.
- 일회성 행동(`NetworkSyncActionsV1`의 `actions`): 발사처럼 한 번만 실행해야 하는 행동의 목록이다. 직전 값을 유지하지 않는다. 행동마다 `action_id`를 가진다. 행동마다 발생 시점의 view를 보관해 전송하며, 재전송에도 처음의 view를 쓴다([지연 보상 §1](07-lag-compensation.ko.md#1-화면-시점)).

행동 패킷에는 `match_id`, `epoch`, `target_tick`과 비어 있지 않은 행동 배열이 들어 있다. 유지 입력 패킷의 `actions`는 늘 빈 배열이다. 비어 있지 않으면 서버는 그 패킷을 decode 오류로 보고 버린다. 행동이 들어오는 경로는 행동 패킷 하나뿐이다(0.36.0, 호환 없음).

입력 패킷에는 현재 `match_id`와 `epoch`, client가 보낸 시각 `t1_us`, 마지막으로 받은 스냅샷의 틱 번호 `last_snapshot_tick`(없을 수 있음)도 들어 있다. 전체 재요청은 이 필드를 `null`로 보낸다([델타 스냅샷 §5](12-delta-snapshot.ko.md#5-client-적용과-복구)).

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

서버는 스냅샷을 보낼 때가 되면 게임이 만든 상태 전체를 한 번 만들고, 같은 상태를 모든 수신자에게 보낸다. 델타는 보내지 않는다. 이것은 게임이 선택 인터페이스를 구현하지 않았을 때의 동작이다. 게임이 수신자별 상태(`INetworkSyncInterest`, [관심 영역](13-area-of-interest.ko.md))나 델타(`INetworkSyncDeltaEncoder`·`INetworkSyncDeltaDecoder`, [델타 스냅샷](12-delta-snapshot.ko.md))를 구현하면 그 문서가 정한 대로 달라진다. 스냅샷(`NetworkSyncSnapshotV1`)에는 아래가 들어 있다.

- `anchor`: [타임라인 앵커](03-timeline-anchor.ko.md)가 정한 기준점이다. `tick`은 이 스냅샷이 담은 상태의 틱이다.
- `state`: 게임이 만든 상태이다.
- `last_action_id`: 스냅샷을 만든 시점에 서버가 이 수신자의 Actor에게서 받아들인 마지막 `action_id`이다. 적용한 번호가 아니라 받아들인 번호이다. 받아들인 행동이 없으면 없음이다.
- `last_applied_input_tick`: 스냅샷을 만든 시점에 이 수신자의 Actor에게서 받아들인 입력을 마지막으로 적용한 틱이다. 없으면 없음이다.
- `used_fallback_input`: 스냅샷을 만든 시점에 마지막으로 실행한 틱에서 이 수신자의 입력이 대체 입력이었는지이다.
- `input_feedback`: 서버가 이 수신자에게서 마지막으로 처리한 입력의 결과이다. 없으면 없음이다.

`input_feedback`에는 그 입력의 `target_tick`, `t1_us`, `hold_us`, `arrival_margin_us`, `disposition`이 들어 있다. `hold_us`는 서버가 그 입력을 받은 때부터 스냅샷을 보낼 때까지의 시간이다. `arrival_margin_us`는 목표 틱의 논리 시작 시각에서 도착 시각을 뺀 값이며 마이크로초 단위로 0에서 먼 쪽으로 올린다. 도착 시간을 재지 않았거나 재고도 쓰지 않은 입력(`WrongMatch`, `TooFarAhead` 등)은 0이다.

한 수신자에게 한 번에 보낼 스냅샷은 하나이다. 보낼 스냅샷이 대기 중일 때 새 스냅샷이 만들어지면 대기 중인 것을 새 것으로 바꾼다. 이전에 보낸 패킷의 전송 승인이 끝나지 않았으면 새 스냅샷을 보내지 않고 대기시킨다. `input_feedback`은 스냅샷을 보낼 때 한 번 내보내고 비운다. 시간축을 다시 맞출 때도 비운다. 스냅샷을 보내기 전에 입력이 여러 개 처리되면 마지막으로 처리한 입력의 결과만 나간다.

수신자가 없으면 스냅샷을 만들지 않는다.

## 6. 전송 채널

STREAM UDP 연결에서 패킷은 아래 경로로 간다(UDP 계약은 [STREAM 소켓 §4](../../../../../../core/doc/spec/core/socket/08-stream.ko.md#4-routed-send)와 docs `zlink/draft/framework/server/02-udp-transport.md`가 소유한다).

| 패킷 | 경로 |
|---|---|
| 유지 입력(`NetworkSyncInputV1`) | 비신뢰 채널 0 |
| 정기 스냅샷(전체·델타) | 비신뢰 채널 1 |
| 행동(`NetworkSyncActionsV1`) | 신뢰 Send |
| 가입·재접속·epoch 변경 뒤 첫 전체 스냅샷, 기준 복구용 전체 스냅샷([델타 스냅샷 §3](12-delta-snapshot.ko.md#3-델타와-전체-스냅샷의-선택)) | 신뢰 Send |
| Ping·Pong | 신뢰 Send |

- 유지 입력이 사라지면 서버는 §3의 유지 규칙으로 틱을 채운다. 행동은 신뢰 Send이므로 사라지지 않는다.
- 정기 스냅샷의 송신 대기는 §4와 같다. 비신뢰 채널이므로 client에 순서가 바뀌거나 겹쳐 도착할 수 있다. client는 현재 epoch에서 이미 받은 틱보다 오래되거나 같은 스냅샷을 버린다.
- UDP 계층이 비신뢰 패킷을 크기 때문에 거부하면(header와 payload 합이 Core 한도를 넘음, 지금 890바이트) 보내는 쪽은 같은 패킷을 신뢰 Send로 보낸다. 유지 입력(client)과 정기 스냅샷(서버) 모두 같은 규칙이다. 판정은 Core가 돌려준 크기 거부 결과 하나로 하고 한도 값을 따로 비교하지 않는다. 서버는 이때 `zlink.network_sync.snapshots.oversize_reliable`에 1을 더한다.
- 비신뢰 수정자를 일반 Send로 낮춰 처리하는 연결(TCP·TLS·WebSocket, 원격 relay)에서는 모든 패킷이 일반 Send로 간다.

## 5. 입력과 스냅샷의 한도

- 입력 패킷·행동 패킷 한 개의 크기: 4,096바이트
- 한 Actor의 입력 수와 행동 패킷 수: 각각 최근 1초에 120개
- 목표 틱이 앞설 수 있는 한도: 초당 틱 수만큼의 틱

## 7. 미정

- 입력 중복 전송, 입력 한도를 게임이 바꾸는 방법은 정하지 않았다. 델타 스냅샷은 [12](12-delta-snapshot.ko.md), 관심 영역은 [13](13-area-of-interest.ko.md)이 정한다.
- `InputHold`의 상한과 `⌈ ⌉` 올림이 맞는지는 정하지 않았다(0 이상 검사는 [공개 인터페이스 §3](11-public-interface.ko.md#3-서버-매치-옵션)). 기본 150밀리초는 30틱 기준 4.5틱이어서 올림하면 5틱이다. 60틱에서 9틱이 맞는 동작인지는 측정하지 않았다.
- `GetMissingInput`을 `MissingInput`으로 이름을 바꾸고 선택으로 만든 변경(abstract에서 virtual)은 [공개 인터페이스 §12](11-public-interface.ko.md#12-바뀐-점0360)에 적는다. `default(TInput)`이 "아무것도 안 누름"인 게임이 대부분인지는 확인하지 않았다(미확인).
- 입력 크기는 서버 플러그인이 Spot에 넘기기 전 한 곳에서 검사한다. 한도를 게임이 바꾸는 방법은 정하지 않았다.

## 7. 검증 요구

이 절은 wire v1 패킷과 서버 플러그인·client의 공개 표면만으로 확인한다.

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
- 같은 틱의 전체 스냅샷은 모든 수신자에게 같은 `state`를 담는다(관심 영역을 쓰면 예외).
- 대기 중인 스냅샷이 있는 동안 새 스냅샷을 만들면 새 것만 나간다.
- 받아들인 행동이 없는 Actor의 스냅샷은 `last_action_id`가 없음이다.
- 스냅샷을 보내기 전에 입력이 둘 처리되면 나중에 처리한 입력의 결과만 `input_feedback`에 있다.
