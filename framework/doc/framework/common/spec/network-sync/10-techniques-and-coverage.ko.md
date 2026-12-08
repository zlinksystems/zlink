---
title: "기법과 적용 범위"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 09. 과부하와 늦은 행동](09-overload-and-late-actions.ko.md)

# 기법과 적용 범위

> 이 문서는 네트워크 동기화가 다루는 기법 각각의 판정(채택·제외·보류)과 이유, 구현 위치와 현재 상태, 보류한 기법의 시작 조건, 아래층과 위층의 구분을 정한다. 각 기법의 동작은 해당 문서가 소유한다.

> '(제안)' 표시는 아직 구현하지 않은 부분이다. 표시가 없는 내용은 0.36.0 구현(서버 #6672, Unity client #6711)과 같다.

## 1. 판정 요약

제품 범위 기능(엔진별 client, 매치메이킹 등)은 이 문서의 대상이 아니다.

판정은 네 가지이다. 채택은 이 package가 정하고 구현한 것이다. 제외는 이 package가 하지 않기로 한 것이다. 필수는 이 package가 갖추기로 했지만 아직 구현하지 않은 것이다. 보류는 필요가 확인될 때 시작하기로 하고 지금은 구현하지 않은 것이다. 판정이 없는 기법은 "정하지 않음"으로 적는다.

| 기법 | 판정 | 현재 상태 | 상세 |
|---|---|---|---|
| 상태 동기화와 보간 | 채택 | 구현·시험 | [§3.1](#31-상태-동기화와-보간) |
| 예측과 롤백 | 채택 | 구현·시험 | [§3.2](#32-예측과-롤백) |
| 지연 보상 | 채택 | 구현·시험 | [§3.3](#33-지연-보상) |
| 히트박스 기록 | 채택(기록 보관만) | 구현·시험 | [§3.4](#34-히트박스-기록) |
| 재접속 | 채택 | 구현·시험(서버는 끊김 훅만) | [§3.5](#35-재접속) |
| 결정론 lockstep | 제외 | 없음 | [§4.1](#41-결정론-lockstep) |
| 물리 엔진 내장 | 제외 | 없음 | [§4.2](#42-물리-엔진-내장) |
| 델타 스냅샷 | 채택(0.36.0) | 구현·시험(선택 인터페이스) | [§5.1](#51-델타-스냅샷) |
| 상태 정의 코드 생성 | 보류 | 없음 | [§5.2](#52-상태-정의-코드-생성) |
| 서버 물리 연동 | 보류 | 없음 | [§5.3](#53-서버-물리-연동) |
| UDP 비신뢰 전송 | 채택 | 구현·시험(실기기 미확인) | [§5.4](#54-udp-비신뢰-전송) |
| 관심 영역 | 채택(0.36.0) | 구현·시험(선택 인터페이스) | [§5.5](#55-관심-영역) |
| desync 체크섬 | 필수 | 없음 | [§5.6](#56-desync-체크섬) |
| 네트워크 조건 시뮬레이터 | 필수 | 없음 | [§5.7](#57-네트워크-조건-시뮬레이터) |
| 공통 타입과 양자화 | 정하지 않음 | 일부(양자화는 `fraction_q16`만) | [§6](#6-판정이-없는-기법) |

현재 상태의 "구현·시험"은 서버 플러그인 또는 Unity connector에 구현이 있고 같은 저장소에 시험이 있다는 뜻이다.

## 2. 아래층과 위층

- 아래층은 게임 상태가 무엇인지 모르고 바이트와 틱 번호만 다룬다. 시간 동기화, 매치 시간축, 틱 루프, 입력 버퍼, 스냅샷 기록, 보간 비율, 롤백 루프, 지연 보상 기록이 아래층이다. 이 package의 01~09절이 정한다.
- 위층은 게임이 선택해 쓰는 편의 기능이다. 상태 정의 코드 생성, 공통 타입과 양자화, 히트박스 도형을 기록하는 패턴이 위층 후보이다. 지연 보상에 쓰는 기록 보관은 아래층이다([§3.4](#34-히트박스-기록)). 위층을 걷어내도 아래층의 동작은 같다. 위층은 아래층의 callback을 대신 만들어 줄 뿐이다.
- 게임은 아래층만으로 모든 기능을 쓸 수 있다.

## 3. 채택한 기법

### 3.1 상태 동기화와 보간

- 정의: 서버가 정한 상태를 스냅샷으로 보내고, client가 스냅샷 사이를 이어 그린다.
- 이유: 다른 플레이어를 부드럽게 보이게 하는 기본 기법이다.
- 구현: 서버는 [`NetworkSyncSpot`](../../../../../../plugins/network-sync/server/Server/NetworkSyncSpot.cs)이 스냅샷을 보낼 때마다 전체 상태 하나를 만들어 모든 수신자의 전송 대기에 넣고(수신자마다 최신 하나만 대기하고 이전 전송이 끝나지 않았으면 건너뛴다), client는 [`NetworkSyncClient`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncClient.cs)가 보간 비율을 계산한다. 시험은 [`TimelineTests`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Tests/Managed~/TimelineTests.cs)에 있다.
- 동작 문서: [입력과 스냅샷](05-input-and-snapshot.ko.md), [예측과 롤백 §3](06-prediction-and-rollback.ko.md#3-보간)

### 3.2 예측과 롤백

- 정의: client가 서버 응답을 기다리지 않고 입력을 즉시 실행하고, 서버 상태가 다르면 되감아 다시 실행한다. 다시 실행할 수 없으면(재실행 한도를 넘거나 기록이 없으면) 서버 상태로 복원하고 기록을 비운다.
- 이유: 내 캐릭터가 입력에 즉시 반응하게 한다.
- 구현: client의 [`NetworkSyncPrediction`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncPrediction.cs)이 맡는다. 시험은 [`PredictionTests`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Tests/Managed~/PredictionTests.cs)와 [`PredictionConvergenceTests`](../../../../../../plugins/network-sync/tests/stream/PredictionConvergenceTests.cs)에 있다.
- 동작 문서: [예측과 롤백 §4](06-prediction-and-rollback.ko.md#4-예측)

### 3.3 지연 보상

- 정의: 서버가 공격한 플레이어가 화면에서 본 시점을 기준으로 명중을 판정한다.
- 이유: 플레이어는 다른 플레이어를 조금 과거 위치로 보고 쏜다. 서버가 현재 위치로만 판정하면 화면에서 맞힌 공격이 빗나간다.
- 구현: 서버 플러그인 내부의 [`RewindValidator`](../../../../../../plugins/network-sync/server/Server/RewindValidator.cs)가 화면 시점을 검증하고 [`NetworkSyncRewindHistory`](../../../../../../plugins/network-sync/server/Server/NetworkSyncRewindHistory.cs)가 기록을 조회한다. 판정 자체는 게임이 한다. 시험은 [`RewindValidationTests`](../../../../../../plugins/network-sync/server/Server.Tests/RewindValidationTests.cs)와 [`LagCompensationTests`](../../../../../../plugins/network-sync/tests/stream/LagCompensationTests.cs)에 있다.
- 동작 문서: [지연 보상](07-lag-compensation.ko.md)

### 3.4 히트박스 기록

- 정의: 지연 보상 판정에 쓰도록 틱마다 판정 대상의 상태를 기록하는 패턴이다.
- 판정: 기록 보관은 서버 플러그인이 맡고, 게임은 틱마다 기록할 값을 만드는 함수(capture)만 등록한다. 어떤 도형을 기록할지는 게임이 정한다. 위층의 편의 기능으로 도형 기록 패턴을 따로 제공할지는 정하지 않았다. 이 함수는 `INetworkSyncRewindable.CaptureRewind()`이다.
- 구현: [`NetworkSyncRewindHistory`](../../../../../../plugins/network-sync/server/Server/NetworkSyncRewindHistory.cs)이고, 게임은 `INetworkSyncRewindable`을 구현해 기록할 값을 준다([공개 인터페이스 §3](11-public-interface.ko.md#3-서버-매치-옵션)). 시험은 [`RewindHistoryTests`](../../../../../../plugins/network-sync/server/Server.Tests/RewindHistoryTests.cs)에 있다.
- 동작 문서: [지연 보상 §3](07-lag-compensation.ko.md#3-과거-상태-기록)

### 3.5 재접속

- 정의: 매치 중 연결이 끊겼다 다시 붙으면 서버의 전체 스냅샷에서 다시 시작한다.
- 이유: 끝난 매치나 교체된 연결의 입력이 섞이지 않게 한다. 재접속 중 보낸 메시지는 connector가 보관하지 않고([Stream Connector](../stream-connector/README.ko.md)가 소유), client 플러그인도 끊기기 전 입력을 모아서 다시 보내지 않는다.
- 구현: 서버 플러그인의 재접속 전용 동작은 끊김을 알리는 훅(`OnDisconnectActorAsync`) 하나이고 나머지는 Framework의 session·Actor 계약을 따른다. client의 `NetworkSyncClient`가 연결 상태가 돌아오면 시간축을 처음부터 다시 만든다. 시험은 [`ReconnectLifecycleTests`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Tests/Managed~/ReconnectLifecycleTests.cs)와 [`ReconnectTests`](../../../../../../plugins/network-sync/tests/stream/ReconnectTests.cs)에 있다.
- 동작 문서: [재접속](08-reconnect.ko.md)

## 4. 제외한 기법

### 4.1 결정론 lockstep

- 정의: 모든 client가 같은 시뮬레이션을 돌리고 입력만 주고받는 방식이다.
- 이유: 고정소수점 물리처럼 게임 코드 전체에 제약이 생긴다. 서버가 결과를 정하는 방식이 Spot과 Actor 구조에 맞는다.
- 현재 상태: 구현 없음. 시험 없음.

### 4.2 물리 엔진 내장

- 정의: 서버 플러그인이 물리 엔진을 포함하는 것이다.
- 이유: 서버 판정용 물리는 게임이 고른다. 연동 방법은 [§5.3](#53-서버-물리-연동)에서 따로 다룬다.
- 현재 상태: 구현 없음.

## 5. 구현하지 않은 기법과 시작 조건

델타 스냅샷(§5.1)과 관심 영역(§5.5)은 0.36.0에서 게임이 구현해서 고르는 선택 인터페이스로 구현했고 판정을 채택으로 바꿨다([공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스)). 구현하지 않는 게임은 전체 상태를 받는다. 나머지 필수와 보류 기법은 구현하지 않았고 시작 조건은 제안이다. 각 기법은 크기가 큰 독립 작업이라 단계 밖에서 우선순위와 시작 시점을 따로 정한다.

### 5.1 델타 스냅샷

- 정의: 바뀐 상태만 보내는 방식이다.
- 판정: 채택(0.36.0). 이 package가 기능을 갖추고, 쓸지는 게임이 선택 인터페이스(서버용 `INetworkSyncDeltaEncoder<TState, TDelta>`, client용 `INetworkSyncDeltaDecoder<TState, TDelta>`)를 구현해서 고른다.
- 이유: 델타는 client가 받았다고 확인한 기준 스냅샷이 있어야 풀 수 있다. 스냅샷 번호, 기준 번호, 수신 확인, 기준 보존, 전체 재요청을 함께 정해야 한다.
- 구현: 서버 [`SnapshotDelta.cs`](../../../../../../plugins/network-sync/server/Server/SnapshotDelta.cs)와 [`NetworkSyncSpot.cs`](../../../../../../plugins/network-sync/server/Server/NetworkSyncSpot.cs), wire의 `base_tick`·`delta`, client `WithDeltaDecoder`. 시험은 [`NetworkSyncSpotTests`](../../../../../../plugins/network-sync/server/Server.Tests/NetworkSyncSpotTests.cs)에 있다. 공개 인터페이스는 [공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스)과 [델타 스냅샷](12-delta-snapshot.ko.md)에 있다.

### 5.2 상태 정의 코드 생성

- 정의: 게임이 상태를 정의하면 저장·복원, 바뀐 필드만 뽑는 비교(델타), 직렬화 코드를 언어별로 만드는 위층 기능이다.
- 이유: 위층은 선택이므로 쓰지 않아도 된다. 이미 있는 callback을 대신 만들어 줄 뿐이다. 델타 비교와 적용은 선택 인터페이스 `INetworkSyncDeltaEncoder`·`INetworkSyncDeltaDecoder`의 구현을 생성 코드가 대신할 수 있다.
- 현재 상태: 구현 없음. 상태 직렬화는 게임이 정한다.
- 시작 조건(제안): 게임이 델타 encoder·decoder를 손으로 쓰는 부담이 확인됐을 때이다.

### 5.3 서버 물리 연동

- 정의: 서버 판정용 물리에 맵 충돌 정보를 연결하는 방법이다.
- 현재 상태: 구현 없음.
- 시작 조건(제안): 상자형 벽 판정으로 부족한 게임 요구가 확인됐을 때이다.

### 5.4 UDP 비신뢰 전송

- 정의: 손실을 허용하는 전송으로 이동 입력과 스냅샷을 보내는 방식이다.
- 이유: STREAM(TCP·TLS·WebSocket)은 패킷 하나가 늦으면 뒤의 패킷도 기다린다. 손실이 있는 망에서는 순간 멈춤이 생긴다.
- 판정: 0.36.0에 채택했다(#6533 범위 5). 유지 입력과 정기 스냅샷은 비신뢰 채널, 행동과 첫·복구용 전체 스냅샷은 신뢰 Send로 보낸다. 채널 배정과 크기 거부 처리는 [입력과 스냅샷 §6](05-input-and-snapshot.ko.md#6-전송-채널)이 정한다.
- 확인 범위: 서버·client 관리형 시험과 loopback UDP 왕복이다. 실제 망과 Unity 실기기, 크기 초과 빈도는 확인하지 않았다.

### 5.5 관심 영역

- 정의: 플레이어 가까이 있는 객체만 보내는 필터이다.
- 판정: 채택(0.36.0). 이 package가 기능을 갖추고, 쓸지는 게임이 선택 인터페이스(`INetworkSyncInterest<TState>`)를 구현해서 고른다.
- 구현: 서버 [`NetworkSyncSpot.cs`](../../../../../../plugins/network-sync/server/Server/NetworkSyncSpot.cs)가 수신자마다 `CaptureFor`를 부른다. 시험은 [`NetworkSyncSpotTests`](../../../../../../plugins/network-sync/server/Server.Tests/NetworkSyncSpotTests.cs)에 있다. 공개 인터페이스는 [공개 인터페이스 §8](11-public-interface.ko.md#8-선택-인터페이스)과 [관심 영역](13-area-of-interest.ko.md)에 있다.
- 수신자별 상태를 받는 인터페이스는 아래층(플러그인)에 둔다. 영역 판정 보조(격자·거리)를 아래층과 위층 중 어디에 둘지는 정하지 않았다([§7](#7-미정)).

### 5.6 desync 체크섬

- 정의: 서버와 client가 같은 틱의 상태에서 계산한 체크섬을 비교해 두 상태가 어긋났는지 알아내는 방식이다.
- 판정: 필수. 근거 이슈: #6612.
- 현재 상태: 구현 없음. wire에 체크섬 필드가 없다. 예측 불일치는 스냅샷 전체 비교로만 찾는다.

### 5.7 네트워크 조건 시뮬레이터

- 정의: 지연·지터·손실·순서 뒤바뀜을 일부러 넣어 망이 나쁜 상황을 시험과 개발에서 재현하는 도구이다.
- 판정: 필수. 근거 이슈: #6613.
- 현재 상태: 구현 없음. 시험은 가상 지연을 시험 코드 안에서 따로 만든다.


## 6. 판정이 없는 기법

- 공통 타입과 양자화(위치·회전 같은 흔한 타입의 보간과, 정밀도를 줄여 크기를 줄이는 양자화): 판정과 시작 조건을 정하지 않았다. 필수·선택·제외 분류는 아직 정하지 않았다. 위층 후보이다. 현재 wire에서 양자화는 화면 시점 비율(`fraction_q16`)에만 쓰인다. 공통 타입은 이 package에 없다.

## 7. 미정

- 공통 타입과 양자화의 채택·제외·필수·보류와 시작 조건
- 관심 영역의 영역 판정 보조를 아래층과 위층 중 어디에 둘지
- 위층의 히트박스 기록 패턴을 따로 제공할지, `INetworkSyncRewindable`이 그 역할을 하는지

## 8. 검증 요구

이 절은 서버 플러그인의 공개 옵션과 wire v1 패킷, client의 공개 표면만으로 확인한다.

**채택한 기법**
- `Advance`가 돌려주는 프레임에 보간 비율이 담기고, 그릴 틱이 보관한 두 스냅샷 사이이면 두 스냅샷의 틱과 비율이 들어 있다.
- 예측을 켜고 서버 상태와 맞지 않는 스냅샷을 받으면 `tick.IsReplay`가 참인 `RunTick(in tick)`이 다시 실행할 틱마다 불린다.
- `view`를 가진 행동에 서버가 검증 결과를 붙이고, 기록 조회가 두 틱의 상태와 비율을 돌려준다.
- 연결이 끊겼다 다시 붙으면 client가 스냅샷을 비우고 준비 전으로 돌아간다.

**보류한 기법**
- 게임이 선택 인터페이스를 구현하지 않았으면 서버가 한 번의 스냅샷 시점에 모든 수신자에게 같은 `state`를 보낸다. 전송이 끝나지 않은 수신자에게는 그 스냅샷을 건너뛰고 다음 시점의 최신 스냅샷을 보낸다.
- 선택 인터페이스를 구현하지 않은 게임에는 스냅샷에 `state`만 간다.
- 이 package의 패킷은 모두 STREAM으로 전송된다.
