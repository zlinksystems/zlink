---
title: "델타 스냅샷"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 11. 공개 인터페이스](11-public-interface.ko.md) · [다음: 13. 관심 영역](13-area-of-interest.ko.md)

# 델타 스냅샷

> 이 문서는 서버가 바뀐 상태만 보내는 델타 스냅샷의 설계를 정한다. 지금은 구현이 없다([기법과 적용 범위 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)). 이 문서의 내용은 구현 전에 정한 제안이며, 구현이 생기면 동작은 이 문서가 소유한다. 게임은 선택 인터페이스 `INetworkSyncDeltaEncoder<TState, TDelta>`(서버)와 `INetworkSyncDeltaDecoder<TState, TDelta>`(client)([공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스제안))를 구현해서 델타를 고른다. 구현하지 않는 게임은 지금처럼 전체 상태를 받는다.

## 1. 현재 동작과 한계

- 서버는 스냅샷을 보낼 때가 되면 `CaptureSnapshot()`(재설계안의 이름은 `Capture()`)을 한 번 불러 전체 상태를 만들고 모든 수신자에게 같은 값을 보낸다(`plugins/network-sync/server/Server/NetworkSyncSpot.cs:148-153`, [입력과 스냅샷 §4](05-input-and-snapshot.ko.md#4-스냅샷)).
- 스냅샷 패킷(`NetworkSyncSnapshotV1`)에는 `anchor`, `state`, `last_action_id`, `last_applied_input_tick`, `used_fallback_input`, `input_feedback`만 있고 델타 필드가 없다(`plugins/network-sync/server/Server/WireMessages.cs:48-55`, [입력과 스냅샷 §4](05-input-and-snapshot.ko.md#4-스냅샷)).
- 송신량은 `상태 크기 × 수신자 수 × 초당 스냅샷 수`로 늘어난다. 상태가 크거나 수신자가 많으면 [기법과 적용 범위 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)의 시작 조건(송신량 예산 초과)이 된다.

## 2. 기준 스냅샷과 확인

- 델타는 client가 받았다고 확인한 기준 스냅샷의 틱(`base_tick`)을 기준으로 계산한다.
- 확인은 입력 패킷의 `last_snapshot_tick`을 쓴다. client가 마지막으로 받은 스냅샷의 틱이며, 서버는 이미 이 값으로 RTT 표본을 만든다(`RewindValidator.ObserveInput`, `RewindValidator.cs:71-74`). 새 확인 패킷을 만들지 않는다.
- 서버는 수신자마다 확인된 가장 최근 틱을 기준으로 삼고, 그 틱의 상태를 보존한다. 보존 범위는 `최대 보간 지연 + 최대 되감기`와 같은 기간을 넘지 않는다(제안). 참고로 `RewindValidator.RecordSent`가 보낸 틱 기록을 남기는 기간이 이 값이다(`RewindValidator.cs:49`).

## 3. 델타와 전체 스냅샷의 선택

서버는 아래에서 전체 스냅샷(`state`)을 보내고 델타를 보내지 않는다.

- 수신자에게 보낸 첫 스냅샷, 재접속 뒤 첫 스냅샷, 앵커의 `epoch`가 바뀐 뒤의 첫 스냅샷
- 확인된 기준이 없거나, 기준의 틱이 보존 범위를 벗어났을 때
- client가 전체 재요청을 보냈을 때(§5)
- 델타 크기가 전체 상태 크기 이상일 때

그 밖에는 `base_tick`과 `delta`를 보낸다. 한 스냅샷은 `state`와 `delta` 중 하나만 가진다.

## 4. wire 변경(제안)

- 스냅샷에 `base_tick`(ulong, 델타일 때만)과 `delta`(게임이 정한 델타 값)를 선택 필드로 추가한다. `state`는 델타일 때 없다.
- wire 변경은 호환성 정책을 따른다([wire v1](../../../../../../plugins/network-sync/protocol/README.md)). 이전 client는 `state`가 없는 스냅샷을 해석하지 못하므로 협상이나 버전 올림이 필요하다. 어느 쪽인지는 정하지 않았다.

## 5. client 적용과 복구

- client는 `base_tick`의 상태를 보관하고 있어야 델타를 적용한다. 보관 중인 스냅샷은 최대 128개이며, 틱 번호가 늘어날 때만 보관한다(`plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncClient.cs:44` `SnapshotCapacity`, `:347-352`, [예측과 롤백 §3](06-prediction-and-rollback.ko.md#3-보간)).
- 기준을 가지고 있지 않으면 델타를 버리고 전체 재요청을 보낸다. 재요청 패킷의 모양은 정하지 않았다.
- 적용한 결과는 전체 스냅샷과 같아야 한다. 같은 틱의 전체 상태와 다르면 client는 그 결과를 쓰지 않고 전체를 재요청한다(검증 요구 §8).

## 6. 공개 인터페이스(제안)

- 델타를 계산하고 적용하는 규칙은 게임의 상태 형식에 달려 있으므로 게임이 구현한다. 인터페이스는 서버용 `INetworkSyncDeltaEncoder<TState, TDelta>`의 `TDelta Diff(TState previous, TState current)`와 client용 `INetworkSyncDeltaDecoder<TState, TDelta>`의 `TState Apply(TState baseline, TDelta delta)` 둘로 나눈다([공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스제안)). 서버는 `Diff`만, client는 `Apply`만 쓰므로 한쪽 패키지가 다른 쪽 함수를 갖지 않는다. 인터페이스 이름·메서드 이름은 확정이다.
- 게임의 매치 Spot이 `INetworkSyncDeltaEncoder`를 구현하면 서버가 델타를 쓴다. 구현하지 않으면 §3의 전체 스냅샷만 보낸다. 모든 수신자가 기준을 잃어도 전체 스냅샷으로 돌아갈 수 있으므로 델타는 선택이다.
- client는 `INetworkSyncDeltaDecoder`를 구현한 객체를 등록한다. 등록 호출의 이름과 순서(`Attach` 앞뒤)는 정하지 않았다([공개 인터페이스 §10](11-public-interface.ko.md#10-미정)). 서버와 client가 한 클래스로 두 인터페이스를 함께 구현해 공유하는 것은 막지 않는다.
- 상태 정의 코드 생성([기법과 적용 범위 §5.2](10-techniques-and-coverage.ko.md#52-상태-정의-코드-생성))이 생기면 이 구현을 대신 만들어 줄 수 있으나, 이 문서는 구현이 있다고만 가정한다.

## 7. 다른 기능과의 관계

- 지연 보상 기록(`INetworkSyncRewindable<TRewind>.CaptureRewind()`, 지금은 builder의 `RewindHistory`)은 게임이 정한 상태를 틱마다 기록하는 것이므로([공개 인터페이스 §3](11-public-interface.ko.md#3-서버-매치-옵션)) 스냅샷 델타와 관계없다.
- 관심 영역([13. 관심 영역](13-area-of-interest.ko.md))을 쓰면 수신자마다 `state`가 달라 기준과 델타도 수신자별로 정해야 한다.
- 예측과 롤백([06](06-prediction-and-rollback.ko.md))은 델타를 적용해 만든 전체 상태로 비교한다.

## 8. 미정과 검증 요구

**미정**
- wire 호환(협상 또는 버전 올림), 전체 재요청 패킷, 보존 범위의 정확한 값
- client의 `INetworkSyncDeltaDecoder` 등록 호출의 이름과 순서([공개 인터페이스 §10](11-public-interface.ko.md#10-미정))
- 델타 필드 이름(`base_tick`, `delta`)과 전체 재요청은 wire 제안이다. 앵커의 선택 필드 `snapshot_us`와 같은 wire 호환 규칙이 필요하다([타임라인 앵커 §5](03-timeline-anchor.ko.md#5-미정))

**검증 요구(구현 시)**
- `INetworkSyncDeltaEncoder`를 구현하지 않은 게임은 모든 스냅샷이 전체이다.
- 확인된 기준이 있는 수신자에게는 `delta`가 가고 `state`는 가지 않는다.
- 첫 스냅샷, 재접속, epoch 변경 뒤 첫 스냅샷은 전체이다.
- 델타를 적용한 상태가 같은 틱의 전체 상태와 같다.
- 기준을 잃은 client가 전체를 다시 받는다.
