---
title: "범위와 구성"
---

[네트워크 동기화 목차](README.ko.md) · [다음: 02. 시간 동기화](02-time-synchronization.ko.md)

# 범위와 구성

> 이 문서는 네트워크 동기화가 무엇을 정하고 무엇을 정하지 않는지, 어떤 부품으로 이루어지는지를 정한다.

## 1. 네트워크 동기화가 정하는 것

네트워크 동기화는 서버가 권위를 갖는 실시간 매치에서 여러 client의 화면을 같은 매치 시간에 맞추는 규칙이다. 이 package spec은 아래를 정한다.

- 매치 Spot과 client 사이의 시간 측정과 지연 추정([시간 동기화](02-time-synchronization.ko.md))
- 서버 틱과 client 시각의 대응([타임라인 앵커](03-timeline-anchor.ko.md))
- 서버의 틱 실행 규칙([틱 루프](04-tick-loop.ko.md))
- 입력과 스냅샷의 wire와 처리([입력과 스냅샷](05-input-and-snapshot.ko.md))
- client의 예측과 되감기([예측과 롤백](06-prediction-and-rollback.ko.md))
- 서버의 지연 보상([지연 보상](07-lag-compensation.ko.md))
- 끊겼다 다시 붙을 때의 동작([재접속](08-reconnect.ko.md))
- 서버가 틱을 따라가지 못할 때와 늦게 온 행동의 기본 동작([과부하와 늦은 행동](09-overload-and-late-actions.ko.md))

## 2. 정하지 않는 것

- 같은 입력으로 모든 쪽이 같은 결과를 내는 결정론 lockstep
- 물리 엔진
- 게임 엔진이 가진 넷코드의 대체
- 치트 방지 전체

게임 규칙, 상태의 내용과 크기, 판정 방식은 게임이 정한다. 이 spec은 게임이 등록하는 callback의 호출 시점과 인자만 정한다.

## 3. 구성

네트워크 동기화는 Framework 본체가 아니라 플러그인이다. 서버 플러그인과 client connector 플러그인이 짝을 이룬다.

- 서버 플러그인은 매치 Spot에 올라가 틱 루프, 입력 버퍼, 스냅샷, 지연 보상 기록을 맡는다. 서버 Framework의 공개 API 위에 있는 별도 package이며 Framework가 꽂아 쓰는 SPI가 아니다.
- client connector 플러그인은 시간 추정, 보간, 예측, 되감기를 맡는다.
- 둘 사이의 wire 정의는 [wire v1](../../../../../../plugins/network-sync/protocol/README.md)이 소유한다.

첫 구현은 .NET 서버와 Unity client이다.

## 4. 사용하는 전송

현재 네트워크 동기화는 [Stream Connector](../stream-connector/README.ko.md)의 STREAM 위에서 동작한다. 비신뢰 전송은 이 spec의 범위가 아니다.

## 5. 문서 목록

[README](README.ko.md)가 문서별 범위를 적는다.

## 6. 검증 요구

이 문서는 규칙을 정하지 않는 범위 문서이므로 별도 검증 항목이 없다. 각 규칙의 검증은 해당 문서의 검증 요구가 소유한다.
