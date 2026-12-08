---
title: "델타 스냅샷"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 11. 공개 인터페이스](11-public-interface.ko.md) · [다음: 13. 관심 영역](13-area-of-interest.ko.md)

# 델타 스냅샷

> 이 문서는 서버가 바뀐 상태만 보내는 델타 스냅샷의 설계를 정한다. 0.36.0에서 구현했고([기법과 적용 범위 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)) 동작은 이 문서가 소유한다. 게임은 선택 인터페이스 `INetworkSyncDeltaEncoder<TState, TDelta>`(서버)와 `INetworkSyncDeltaDecoder<TState, TDelta>`(client)([공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스))를 구현해서 델타를 고른다. 구현하지 않는 게임은 전체 상태를 받는다.

## 1. 델타를 고르지 않은 게임의 동작

- 서버는 스냅샷을 보낼 때가 되면 `Capture()`를 한 번 불러 전체 상태를 만들고 모든 수신자에게 같은 값을 보낸다(`plugins/network-sync/server/Server/NetworkSyncSpot.cs:248-257`, [입력과 스냅샷 §4](05-input-and-snapshot.ko.md#4-스냅샷)).
- 스냅샷 패킷(`NetworkSyncSnapshotV1`)에는 `anchor`, `state`, `last_action_id`, `last_applied_input_tick`, `used_fallback_input`, `input_feedback`이 있다(`plugins/network-sync/server/Server/WireMessages.cs:49`). 델타를 고른 게임에는 `state` 대신 `base_tick`과 `delta`를 싣는다(같은 파일 59행, [입력과 스냅샷 §4](05-input-and-snapshot.ko.md#4-스냅샷)).
- 송신량은 `상태 크기 × 수신자 수 × 초당 스냅샷 수`로 늘어난다. 상태가 크거나 수신자가 많으면 게임이 델타를 고를 이유가 된다.

## 2. 기준 스냅샷과 확인

- 델타는 client가 받았다고 확인한 기준 스냅샷의 틱(`base_tick`)을 기준으로 계산한다. ACK는 같은 match·epoch·연결 세대에서 client가 복원해 보관 중인 틱만 인정하며, 확인된 틱은 단조 증가한다(확정: PM 판정 2026-12-07).
- 확인은 입력 패킷의 `last_snapshot_tick`을 쓴다. client가 마지막으로 받은 스냅샷의 틱이며, 서버는 이미 이 값으로 RTT 표본을 만든다(`RewindValidator.ObserveInput`, `RewindValidator.cs:70-74`). 새 확인 패킷을 만들지 않는다. 유지 입력은 비신뢰 전송이라 순서가 바뀔 수 있으므로, 서버는 현재 epoch에서 이미 읽은 것보다 목표 틱이 큰 입력의 확인만 읽는다. 확인을 읽는 입력은 결과가 `Accepted` 또는 `Late`인 것이다. 그 밖의 결과(`RateLimited`, `Duplicate` 등)인 입력의 확인은 읽지 않는다.
- 서버는 수신자마다 확인된 가장 최근 틱을 기준으로 삼고, 그 틱의 상태를 보존한다. 서버가 보존하는 틱 수는 `min(⌈(200밀리초 + 허용 보간 지연) × 초당 틱 수⌉ + 1, 128)`이다. 앞 항은 지연 보상 기록 길이(`RewindValidator.HistoryCapacity`), 128은 client가 보관하는 스냅샷 수이다(확정: PM 판정 2026-12-07).

## 3. 델타와 전체 스냅샷의 선택

서버는 아래에서 전체 스냅샷(`state`)을 보내고 델타를 보내지 않는다.

- 수신자에게 보낸 첫 스냅샷, 재접속 뒤 첫 스냅샷, 앵커의 `epoch`가 바뀐 뒤의 첫 스냅샷
- 확인된 기준이 없거나, 기준의 틱이 보존 범위를 벗어났을 때
- client가 전체 재요청을 보냈을 때(§5)
- 델타 크기가 전체 상태 크기 이상일 때

그 밖에는 `base_tick`과 `delta`를 보낸다. 한 스냅샷은 `state`와 `delta` 중 하나만 가진다.

## 4. wire v1 변경

- 스냅샷에 `base_tick`(ulong, 델타일 때만)과 `delta`(게임이 정한 델타 값)를 선택 필드로 추가한다. `state`는 델타일 때 없다.
- wire 변경은 호환성 정책을 따른다([wire v1](../../../../../../plugins/network-sync/protocol/README.md)). 델타 wire는 호환성 없이 기존 V1 이름을 유지하며 서버와 client를 함께 올린다(확정: PM 판정 2026-12-07).

## 5. client 적용과 복구

- client는 `base_tick`의 상태를 보관하고 있어야 델타를 적용한다. 보관 중인 스냅샷은 최대 128개이며, 틱 번호가 늘어날 때만 보관한다(`plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncClient.cs:82` `SnapshotCapacity`, `:563-567`, [예측과 롤백 §3](06-prediction-and-rollback.ko.md#3-보간)).
- client는 현재 epoch에서 이미 받은 틱보다 오래되거나 같은 스냅샷을 먼저 버린다.
- 기준을 가지고 있지 않으면 델타를 버리고, 전체 스냅샷을 받을 때까지 이후 유지 입력마다 `last_snapshot_tick`을 `null`로 보낸다. 새 패킷은 없다(확정: PM 판정 2026-12-07). 서버는 확인된 기준이 있던 수신자에게서 `null`을 읽으면 기준을 버리고 다음 전체 스냅샷을 신뢰 Send로 보낸다([입력과 스냅샷 §6](05-input-and-snapshot.ko.md#6-전송-채널)). 그 전체 스냅샷을 기다리는 동안에도 정기 스냅샷은 계속 보낸다.
- `Diff`와 `Apply`는 입력 상태를 바꾸지 않고, 반환한 델타와 상태는 보관 기간 동안 불변이다(확정: PM 판정 2026-12-07). 적합성 조건은 `Apply(prev, Diff(prev, cur)) == cur`이며 런타임 체크섬 요구는 없다(확정: PM 판정 2026-12-07).

## 6. 공개 인터페이스

- 델타를 계산하고 적용하는 규칙은 게임의 상태 형식에 달려 있으므로 게임이 구현한다. 인터페이스는 서버용 `INetworkSyncDeltaEncoder<TState, TDelta>`의 `TDelta Diff(TState previous, TState current)`와 client용 `INetworkSyncDeltaDecoder<TState, TDelta>`의 `TState Apply(TState baseline, TDelta delta)` 둘로 나눈다([공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스)). 서버는 `Diff`만, client는 `Apply`만 쓰므로 한쪽 패키지가 다른 쪽 함수를 갖지 않는다. 인터페이스 이름·메서드 이름은 확정이다.
- 게임의 매치 Spot이 `INetworkSyncDeltaEncoder`를 구현하면 서버가 델타를 쓴다. 구현하지 않으면 §3의 전체 스냅샷만 보낸다. 모든 수신자가 기준을 잃어도 전체 스냅샷으로 돌아갈 수 있으므로 델타는 선택이다.
- client는 `INetworkSyncDeltaDecoder`를 구현한 객체를 등록한다. 등록 호출은 `WithDeltaDecoder<TDelta>(decoder)`이다(확정: 08:48 추천안 승인 때 이름은 `UseDeltaDecoder`였고, fluent 이름 `WithDeltaDecoder`는 2026-12-07 17:05 승인. [공개 인터페이스 §6](11-public-interface.ko.md#6-클라이언트)). 서버와 client가 한 클래스로 두 인터페이스를 함께 구현해 공유하는 것은 막지 않는다.
- 상태 정의 코드 생성([기법과 적용 범위 §5.2](10-techniques-and-coverage.ko.md#52-상태-정의-코드-생성))이 생기면 이 구현을 대신 만들어 줄 수 있으나, 이 문서는 구현이 있다고만 가정한다.

## 7. 다른 기능과의 관계

- 지연 보상 기록(`INetworkSyncRewindable<TRewind>.CaptureRewind()`)은 게임이 정한 상태를 틱마다 기록하는 것이므로([공개 인터페이스 §3](11-public-interface.ko.md#3-서버-매치-옵션)) 스냅샷 델타와 관계없다.
- 관심 영역([13. 관심 영역](13-area-of-interest.ko.md))을 쓰면 수신자마다 `state`가 달라 기준과 델타도 수신자별로 정해야 한다.
- 예측과 롤백([06](06-prediction-and-rollback.ko.md))은 델타를 적용해 만든 전체 상태로 비교한다.

## 8. 검증 요구

- `INetworkSyncDeltaEncoder`를 구현하지 않은 게임은 모든 스냅샷이 전체이다.
- 확인된 기준이 있는 수신자에게는 `delta`가 가고 `state`는 가지 않는다.
- 첫 스냅샷, 재접속, epoch 변경 뒤 첫 스냅샷은 전체이다.
- 델타를 적용한 상태가 같은 틱의 전체 상태와 같다.
- `Apply(prev, Diff(prev, cur))`는 `cur`와 같다. `Diff`·`Apply`는 입력을 바꾸지 않고 반환값은 보관 기간 동안 불변이다.
- 기준을 잃은 client가 `last_snapshot_tick`이 `null`인 입력을 보내고 전체 상태를 다시 받는다.
