# 03. Messaging execution — Channel messaging

[레퍼런스 목차](README.ko.md)

이 category는 `route_client_t`와 `publisher_t`가 제공하는 진입점을 다룬다. 정확한 signature는
[Channel messaging exact interface](../../common/spec/server/languages/cpp/interfaces/03-channel-messaging.ko.md)가
소유한다. 이 문서는 그 signature를 반복하지 않고, 각 진입점을 실제로 호출할 때 필요한 정보만
완결된 형태로 모은다.

Framework는 같은 의미의 typed client를 DI로 여러 개 기본 등록한다(`request_client_t`,
`message_bus_t`도 ChannelName 기반 send/request를 제공한다). 이 문서는 `.NET`의
`IZLinkRouteClient`와 가장 가까운 `route_client_t`를 기준으로 서술하며, 다른 client는 같은 완료
kind와 admission 규칙을 공유하는 대체 표면이다.

---

## `send_to_channel<TMessage>`

ChannelName에 등록된 ready target(RouteMesh 또는 ClientServer) 하나에 one-way message를 보낸다.
Reply를 기다리지 않는다.

```cpp
co_await route_client
  .send_to_channel("game.api", player_online_t{"player-1"})
  .submit();
```

**옵션.** 이 호출에는 다음 modifier가 붙는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| `.metadata(key, value)` | 없음 | handler에 전달할 key-value |
| `.submit()` | 필수 terminal | source-local admission 성공까지만 기다린다. 시간 상한과 caller cancellation이 없다 |

**완료 결과.** 정상 완료는 이 프로세스가 message를 큐에 수락했다는 뜻이다. Remote handler 실행이나
subscriber 수신은 기다리지 않는다. 큐 여유가 없으면 시간 상한과 caller cancellation 없이 capacity 회복을
기다린다. ChannelName에 ready target이 없으면 `not_found`, 대기 중 route 단절은 `unavailable`, runtime
종료 중이면 `shutting_down`인 `framework_exception_t`로 완료한다. Classic fanout publish만 publisher
`send_timeout`(기본 1초)을 사용하고 상한을 넘으면 `deadline_exceeded`로 끝난다.

**선택 기준.** Reply가 필요 없는 fire-and-forget에 사용한다. Reply가 필요하면 `request_to_channel`을
사용한다.

---

## `request_to_channel<TRequest>`

ChannelName 하나로 ready target을 선택해 typed request를 보내고 typed reply를 기다린다.

```cpp
player_t reply = co_await route_client
  .request_to_channel("game.api", get_player_t{"player-1"})
  .timeout(std::chrono::seconds{3})
  .submit<player_t>();
```

**옵션.** 이 호출에는 다음 modifier가 붙는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| `.metadata(key, value)` | 없음 | request에만 붙는다. reply는 request metadata를 자동 복사하지 않는다 |
| `.timeout(milliseconds)` | MeshNode의 `set_default_request_timeout(...)` 값 | outbound admission과 reply 대기를 함께 제한하는 상한. socket send timeout과 결합하지 않는다 |
| `.submit<TReply>()` | terminal(택 1) | reply 수신까지 현재 coroutine을 이어서 기다린다 |
| `.yield<TReply>()` | terminal(택 1) | `spot_wide` User Spot·Instance Spot handler 안에서만 유효하다. 대기 동안 shared turn을 반환해 형제 job의 실행을 허용한다. 그 밖의 실행 context에서 호출하면 `invalid_operation`으로 완료한다 |

**완료 결과.** `TReply`(handler 반환값)로 완료하거나, timeout이면 `deadline_exceeded`,
ChannelName에 ready target이 없으면 `not_found`, route 단절은 `unavailable`, runtime 종료 중이면
`shutting_down`인 `framework_exception_t`로 완료한다.

**선택 기준.** Reply 값이 필요할 때 사용한다. One-way면 `send_to_channel`을 사용한다. `yield`는
`spot_wide` handler 안에서 다른 request나 worker가 진행 중일 때, 자신의 대기가 형제 job을 막지
않게 하려고 사용한다.

---

## `send_to_node<TMessage>`

MeshName과 target Node RID를 직접 지정해 one-way message를 보낸다. ChannelName 기반 선택이 아니라
특정 MeshNode 하나를 관리할 때 사용한다.

```cpp
co_await route_client
  .send_to_node("play", zlink::routing_id_t::from("play-node-1"),
                drain_requested_t{})
  .submit();
```

**옵션.** `send_to_channel`과 동일하다 — `.metadata(...)`, terminal `.submit()`.

**완료 결과.** `send_to_channel`과 같은 완료 kind를 사용한다. 대상 RID가 Object Client(handler 등록이
불가능한 RID)이면 다른 target으로 넘기지 않고 `not_found`로 완료한다.

**선택 기준.** 업무 object(actor·spot)의 배치나 메시징에는 사용하지 않는다 — 그 경우에는
ActorId·SpotId·ChannelName을 사용한다. Node direct는 운영 목적으로 특정 node를 지목할 때만 사용한다.

---

## `request_to_node<TRequest>`

MeshName과 target Node RID를 직접 지정해 typed request/reply를 주고받는다.

```cpp
node_status_t status = co_await route_client
  .request_to_node("play", zlink::routing_id_t::from("play-node-1"),
                    get_node_status_t{})
  .submit<node_status_t>();
```

**옵션.** `request_to_channel`과 동일하다 — `.metadata(...)`, `.timeout(...)`, terminal
`.submit<TReply>()` 또는 `.yield<TReply>()`.

**완료 결과와 선택 기준.** `request_to_channel`과 같되, 대상 선택이 ChannelName round-robin이
아니라 지정한 RID 고정이라는 점만 다르다.

---

## `publish<TEvent>` (classic fanout)

독립 fanout channel에 typed event를 발행한다. `route_client_t`의 channel operation과는 다른
family다 — 발행자는 구독자를 알지 못한다.

```cpp
co_await publisher
  .publish("lobby.events", player_joined_t{"player-1"})
  .submit();

// topic을 명시해야 하는 경우
co_await publisher
  .publish("lobby.events", "region.eu", player_joined_t{"player-1"})
  .submit();
```

**옵션.** 이 호출에는 다음 modifier가 붙는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| topic 인자 생략 | event의 `packet_name`을 topic으로 사용 | topic이 Channel messaging §7에서 금지한 값이면 호출 시 `framework_exception_t`로 거부한다 |
| `.submit()` | 필수 terminal | source-local publish admission 완료까지만 기다린다 |

**완료 결과.** 정상 완료는 발행 admission이 끝났다는 뜻이다. Subscriber 수나 수신 완료는 반환하지
않는다 — target이 0개여도 정상 완료한다. 시작한 뒤에는 개별 target 실패를 전체 실패로 바꾸지 않고
재시도하지 않는다.

**선택 기준.** 발행자가 구독자를 알지 못해야 하는 관찰·통지에 사용한다. 특정 대상에 보내는 메시징이면
`send_to_channel`이나 `request_to_channel`을 사용한다.

---

## Codec 등록 (구성 시점)

Protobuf generated message는 별도 등록 없이 내장 Protobuf serializer를 사용한다. 이 구성 API는 MessagePack과
사용자 serializer extension을 등록할 때 사용한다.
`application/x-protobuf`에 serializer를 등록하면 내장 Protobuf codec을 교체한다.
선언한 타입에 맞는 serializer가 없으면 Framework의 JSON codec을 사용한다.
payload 타입 하나의 serializer만 바꾸려면 다른 content type으로 등록한다.

```cpp
app.add_zlink_framework([&](auto &options) {
    options.codecs().use(messagepack_codec_extension); // 선택한 extension package가 제공하는 값
});
```

**옵션.** 이 호출에는 다음 modifier가 붙는다.

| Modifier | 기본값 | 의미 |
| --- | --- | --- |
| `.use(extension)` | 내장 JSON과 Protobuf | MessagePack 또는 사용자 serializer를 등록한다. 여러 번 호출해 여러 content type을 등록할 수 있다 |

**완료 결과.** 반환값 없이 동기로 등록된다. Host 시작 전에만 호출한다.

**선택 기준.** `options.codecs().use(...)`로 serializer extension을 등록한다.
handler와 client의 typed API는 선언된 payload 타입으로 serializer를 선택한다. 기본 구성에서는
Protobuf 생성 타입은 Protobuf를 사용하고 그 밖의 typed message는 JSON을 사용한다.

STREAM 연결의 wire codec은 별도 계약(`stream_compression_options_builder_t`, topology-discovery
category의 "기타 host-wide 옵션" 항목)이다. 이 항목은 business payload serializer만 다룬다.

---

## 공통 실패·취소 규칙 (모든 항목에 적용)

이 category의 모든 진입점에 공통으로 적용되며, 항목마다 반복하지 않는다.

- C++ server call에는 별도 cancellation 인자가 없다. 반환된 `task_t`를 보관하지 않거나 파괴해도
  operation이 취소된다고 보장하지 않는다.
- Admission, timeout, shutdown이 경쟁하면 원자적으로 하나만 terminal이 되고, 그 뒤 late admission을
  만들지 않는다.
- 잘못된 인자·handle·상태와 중복 `submit()`은 `framework_exception_t`로 완료하며, 이 문서가
  나열하는 완료 kind(`not_found`/`unavailable`/`deadline_exceeded`/`shutting_down`)와는 같은 예외
  타입이지만 `kind()`로 구분한다.

전체 근거는
[Channel messaging exact interface](../../common/spec/server/languages/cpp/interfaces/03-channel-messaging.ko.md)와
[Common runtime exact interface](../../common/spec/server/languages/cpp/interfaces/01-common-runtime.ko.md)를 참고한다.
