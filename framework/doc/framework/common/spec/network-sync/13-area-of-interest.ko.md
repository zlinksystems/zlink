---
title: "관심 영역"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 12. 델타 스냅샷](12-delta-snapshot.ko.md)

# 관심 영역

> 이 문서는 수신자마다 가까이 있는 객체만 보내는 관심 영역(AOI)의 설계를 정한다. 지금은 구현이 없다([기법과 적용 범위 §5.5](10-techniques-and-coverage.ko.md#55-관심-영역)). 이 문서의 내용은 구현 전에 정한 제안이다. 게임은 선택 인터페이스 `INetworkSyncInterest<TState>`([공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스제안))를 구현해서 관심 영역을 고른다. 구현하지 않는 게임은 지금처럼 모든 수신자가 같은 전체 상태를 받는다.

## 1. 현재 동작과 한계

- 서버는 스냅샷을 만들 때 `CaptureSnapshot()`(재설계안의 이름은 `Capture()`)을 한 번만 부르고 같은 전체 상태를 모든 수신자의 대기 슬롯에 넣는다(`plugins/network-sync/server/Server/NetworkSyncSpot.cs:148-153`).
- 수신자마다 다른 상태를 보내려면 이 구조를 바꿔야 한다([기법과 적용 범위 §5.5](10-techniques-and-coverage.ko.md#55-관심-영역)).
- 필터 없이 모든 상태를 보내므로 맵이 넓고 객체가 많을수록 송신량이 늘고, client가 볼 수 없는 객체의 정보도 전달된다.

## 2. 무엇을 정하는가

- 어떤 객체가 어떤 수신자의 관심 영역에 드는지는 게임이 정한다. 플러그인은 객체의 위치나 시야를 알지 못한다(`TState`는 제네릭 타입 인자이다).
- 플러그인이 정하는 것은 수신자마다 다른 상태를 만들게 하는 호출, 그 값을 보내는 시점, 들어오고 나가는 객체를 client가 처리하는 규칙이다.

## 3. 호출(제안)

- 게임은 매치 Spot에서 `INetworkSyncInterest<TState>`를 구현하고 수신자별 상태를 만드는 `TState CaptureFor(string recipientActorId)`를 준다. 인자 없는 `INetworkSyncGame.Capture()`와 이름을 달리해 오버로드를 피했다(확정: 07:52 추천 결정). `Capture()`는 이 인터페이스를 구현하지 않은 게임에서 모든 수신자가 같은 상태를 받는 기본 동작으로 남는다. 인터페이스를 구현하면 서버는 `Capture()`를 부르지 않고, 기반 클래스에서 `Capture()`가 `virtual`이므로 게임은 `Capture()`를 구현하지 않아도 된다(확정: 07:08 승인). 인터페이스도 `Capture()` 재정의도 없는 Spot은 구성 단계에서 `InvalidOperationException`("Capture() 또는 INetworkSyncInterest 중 하나가 필요")으로 거부한다(확정: 대표님 추천안 승인 08:48. [공개 인터페이스 §2.1](11-public-interface.ko.md#21-callback-호출-시점과-계약)).
- 서버는 스냅샷 시점마다 수신자마다 `CaptureFor`를 한 번씩 부른다. 호출 수는 수신자 수에 비례한다.
- `CaptureFor`의 반환 값은 캡처한 뒤 바뀌지 않는 값이어야 한다([공개 인터페이스 §2.1](11-public-interface.ko.md#21-callback-호출-시점과-계약)와 같다).

## 4. client가 보는 상태

- 객체가 영역에 들어오면 그 스냅샷부터 상태에 나타나고, 나가면 그 스냅샷부터 사라진다. client는 두 스냅샷 사이 보간에서 한쪽에만 있는 객체를 보간하지 않는다(게임이 정한다).
- 영역 밖에서는 객체의 위치를 알 수 없으므로 예측과 지연 보상은 영역 안의 객체에만 적용된다. 지연 보상 기록(`INetworkSyncRewindable.CaptureRewind()`)은 게임이 정한 상태를 기록하며 수신자별 스냅샷 상태와 별개이다([공개 인터페이스 §3](11-public-interface.ko.md#3-서버-매치-옵션)). 판정은 게임이 하므로 영역을 쓸지는 게임이 정한다(미확인: 영역 밖 객체를 기록에 넣는 규칙은 스펙에 없다).

## 5. 다른 기능과의 관계

- 델타 스냅샷([12](12-delta-snapshot.ko.md))과 함께 쓰면 기준 스냅샷이 수신자마다 다르다. 서버는 수신자별로 기준과 확인된 틱을 보관한다. 서버가 이미 수신자별로 보낸 스냅샷 틱을 기록한다(`RewindValidator.RecordSent`, `plugins/network-sync/server/Server/RewindValidator.cs:46`. 검증기는 수신자마다 하나이며 `SnapshotRecipient.cs:20,45`에서 불린다).
- 수신자별 상태를 만들면 서버의 캡처 비용이 수신자 수만큼 늘어난다. 이 비용이 예산 안인지는 측정으로 정한다(미정).

## 6. 미정과 검증 요구

**미정**
- 영역 판정 보조(격자·거리)를 아래층(플러그인)과 위층(게임 보조 기능) 중 어디에 둘지, 제공할지([기법과 적용 범위 §7](10-techniques-and-coverage.ko.md#7-미정)). 수신자별 상태를 받는 인터페이스 자체는 아래층에 둔다(제안)
- 영역을 드나드는 객체의 보간 규칙

**검증 요구(구현 시)**
- 수신자마다 다른 `state`를 받는다.
- 영역 밖 객체의 상태는 그 수신자의 스냅샷에 없다.
- `INetworkSyncInterest`를 구현하지 않는 게임은 지금과 같은 전체 스냅샷을 받는다.
- `INetworkSyncInterest`도 없고 `Capture()` 재정의도 없는 Spot은 구성 단계에서 `InvalidOperationException`이다.
- 지연 보상 기록(`CaptureRewind()`)의 내용은 영역 설정과 관계없이 같다.
