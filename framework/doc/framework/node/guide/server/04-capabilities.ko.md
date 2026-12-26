---
title: "기능별 상한과 보장 범위 · Node/TypeScript"
---

<!-- generated:start -->
<!-- 이 파일은 `common/guide/server/04-capabilities.ko.md`에서 생성한다. 직접 고치지 않는다.
     고칠 곳은 공통 소스이고, `python3 doc/site/scripts/generate_language_guides.py`로 다시 만든다. -->
<!-- generated:end -->

# 기능별 상한과 보장 범위

<!-- framework-adapter-nav:start -->
[가이드 홈](README.ko.md) | [이전: 3. 핵심 개념](03-concepts.ko.md) | [다음: Channel 메시징](20-channel-messaging.ko.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
다른 언어로 보기 — [C++](../../../cpp/guide/server/04-capabilities.ko.md) · [C#/.NET](../../../dotnet/guide/server/04-capabilities.ko.md) · [Java](../../../java/guide/server/04-capabilities.ko.md) · [Kotlin](../../../kotlin/guide/server/04-capabilities.ko.md) · **Node/TypeScript**
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "이 장을 읽고 나면"

    하려는 일을 어느 기능에서 시작할지, 크기 상한과 필요한 저장소가 무엇인지, 무엇을 앱이 직접 해야 하는지 안다.

## 1. 하려는 일별 시작점

| 하려는 일 | 시작할 기능 | Location Store |
| --- | --- | --- |
| PC·모바일·브라우저 앱을 server에 연결한다 | [STREAM](23-stream.ko.md)과 [stream connector](../stream-connector/01-overview.ko.md) | 없어도 된다 |
| server끼리 이름으로 요청하고 답을 받는다 | [ClientServer channel](20-channel-messaging.ko.md) | 주소를 직접 적으면 없어도 된다 |
| 방·문서·주문처럼 여럿이 함께 쓰는 상태를 둔다 | [Spot](21-spot.ko.md) | 필요하다 |
| 사용자나 기기 하나의 상태를 둔다 | [Actor](22-actor.ko.md) | 필요하다 |
| 접속한 사용자와 Actor를 잇는다 | [Session과 Actor 연결](24-actor-session.ko.md) | 필요하다 |
| 여러 server에 같은 소식을 보낸다 | [Channel 동작 원리](30-channel-patterns.ko.md)의 pub/sub | 주소를 직접 적으면 없어도 된다 |

한 계정이 여러 기기로 접속하면 **기기마다 Actor를 하나씩** 둔다. session 하나는 Actor 여럿을 묶을 수 있지만 Actor 하나는
session 하나에만 묶인다([묶을 수 있는 개수](39-session-binding.ko.md)).

## 2. 크기 상한 {#size-limits}

| 보내는 자료 | 상한 | 바꾸는 방법 |
| --- | --- | --- |
| STREAM, client → server | 기본 64 KiB. 넘으면 연결이 끊긴다 | stream node의 `maxMessageSize`([STREAM §3.4](23-stream.ko.md#max-message-size)) |
| STREAM, server → client | `maxMessageSize`를 적용하지 않는다 | — |
| STREAM의 비신뢰 message | 모든 연결에서 header와 payload를 합쳐 890 bytes | 바꿀 수 없다. `maxMessageSize`를 `0`으로 두어도 남는다. 큰 자료는 신뢰 message로 보낸다 |
| UDP 연결의 신뢰 message | 64 KiB | 바꿀 수 없다. 큰 자료는 TCP·TLS·WebSocket으로 보낸다 |
| ClientServer channel | 기본 16 MiB | 넘는 자료는 나눠 보낸다 |
| Spot·Actor·RouteMesh message | Framework가 정한 상한은 없다 | — |
| Spot·Actor를 만들 때 저장하는 생성 결과 | 1 MiB. 넘으면 생성이 실패한다 | 바꿀 수 없다. 큰 자료는 만든 뒤에 따로 요청한다 |

상한이 없는 자리에서도 message 하나는 양쪽 process의 메모리에 통째로 올라간다. 수백 MiB의 파일은 나눠 보내거나 파일 저장소를
함께 쓴다.

## 3. 반드시 있어야 하는 저장소

Spot이나 Actor를 하나라도 쓰면 **server가 한 대뿐이어도 Location Store가 필요하다.** ZLink가 제공하는 Location 서버를 켜고 그
주소를 등록한다([등록 방법](25-location.ko.md#store-setup)). Spot과 Actor가 지금 어느 node에 있는지를 여기에 적는다. **앱의
상태는 저장하지 않는다.**

## 4. Framework가 보장하는 것과 앱이 하는 일

| Framework가 보장하는 것 | 자세한 설명 |
| --- | --- |
| 같은 id의 Spot과 Actor는 한 순간에 한 node만 소유한다 | [Location](25-location.ko.md) |
| 한 Spot의 handler는 기본 설정에서 한 번에 하나씩 실행된다 | [실행 모델](32-execution-model.ko.md) |
| `request`는 답, 시간 초과, 오류 가운데 하나로 한 번 끝난다 | [Backpressure](33-backpressure.ko.md) |
| 보내기로 받아들인 message를 Framework가 임의로 다시 보내지 않는다 | [Backpressure](33-backpressure.ko.md) |

| 앱이 하는 일 | 까닭과 방법 |
| --- | --- |
| 상태를 저장한다 | Spot과 Actor의 상태는 메모리에 있다. process가 죽으면 사라지므로 잃으면 안 되는 값은 DB에 적는다 |
| 전달을 확인한다 | `send`와 `publish`는 받는 쪽이 처리했는지 알려 주지 않는다. 확인이 필요하면 `request`를 쓴다 |
| 실패한 요청을 다시 보낸다 | 시간 초과는 처리되지 않았다는 뜻이 아니다. 요청 ID를 함께 보내고 받는 쪽에서 중복을 거른다 |
| DB 기록과 message 보내기를 맞춘다 | Framework는 둘을 한 묶음으로 처리하지 않는다. DB에 보낼 내용을 함께 적고 나중에 보내는 outbox는 앱이 만든다([ShoppingMall 예제](54-shoppingmall.ko.md)) |
| 끊긴 동안의 message를 채운다 | STREAM 연결이 끊긴 동안 보낸 message는 보관하지 않는다. 다시 연결한 client가 마지막으로 받은 자리 뒤의 기록을 요청하게 한다 |
| 사용자를 인증하고 권한을 정한다 | Framework는 인증 결과를 다룰 자리를 준다. 계정과 권한은 앱의 것이다 |
| 절전 뒤의 상태를 되살린다 | 오래 멈췄다 깨어나면 Spot과 Actor를 버릴 수 있다([절전 뒤 깨어날 때](12-operations.ko.md#resume-after-pause)) |

## 5. 지원하는 플랫폼

server와 client의 플랫폼은 [설치](../../../install.ko.md)에 있다. client를 만드는 엔진과 앱 종류별로 어떤 connector를 쓰는지는
[stream connector 개요](../stream-connector/01-overview.ko.md)의 표를 본다. 그 표에 없는 앱 틀은 따로 시험하지 않는다.
