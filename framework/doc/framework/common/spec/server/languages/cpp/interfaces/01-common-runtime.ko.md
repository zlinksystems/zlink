# C++ common runtime 언어별 interface

[C++ 언어별 interface 목차](README.ko.md)

<!-- framework-adapter-nav:start -->
[스펙 목차](README.ko.md) | [이전: C++ 시스템 구조](../01-system-structure.ko.md) | [다음: C++ HTTP Hosting](../60-http-hosting.ko.md)
<!-- framework-adapter-nav:end -->

[스펙 목차](../../../../../README.ko.md)

> 이 문서는 ZLink Framework의 C++ 정식 public interface 계약이다.
> 이 문서는 `framework/doc/framework/common/spec` 아래 공통 Framework 정책을 상위 기준으로 따르고,
> C++ binding의 public 라이브러리 표면을 기반으로 framework 계층을 설계한다.

## 1. 계약 기준

`C++` framework는 C++ binding을 대체하지 않는다. framework는 C++ binding 위에
올라가며, binding이 제공하는 typed public API를 내부 runtime substrate로 사용한다.

기능과 사용성 개념은 framework 공통 스펙을 기준으로 맞춘다. 즉 app/host, DI scope,
handler registry, channel messaging, `STREAM`, `SPOT`, ActorGateway session relay,
monitoring, graceful shutdown은 같은 모델을 제공하고, C++ public API는 C++20 coroutine,
callback, RAII ownership에 맞게 표현만 바꾼다.

binding 기준은 아래 문서를 따른다.

- [C++ Binding Specification](../../../../../../../../../bindings/doc/spec/cpp/README.ko.md)
- [C++ Codec Extension Specification](../../../../../../../../../bindings/doc/spec/cpp/codec.en.md)

framework public API는 `zlink::framework` namespace 아래에 둔다. 설치되는 public header에는
정식 contract와 명시적인 extension point만 포함한다. Application은 transport 구현을 알지 않고
framework를 구성할 수 있어야 한다.

## 2. Binding public dependency 경계

Framework package는 C++ binding의 public API만 의존한다. 공개 handler와 client에는 ChannelName, topic,
typed payload, timeout과 lifecycle처럼 framework 계약에 정의된 값만 나타난다.

사용자가 binding 값을 직접 넘길 수 있는 곳은 `message_t`처럼 정식 signature가 명시한 payload
경계로 제한한다. 그 밖의 binding 타입은 framework public signature에 나타나지 않는다.

## 3. Header 와 Namespace

권장 public header layout은 아래와 같다. `contracts/*` 아래 header가 `.NET`
`Contracts/*`에 대응하는 실제 public contract owner이고, `zlink/framework.hpp`는
사용자가 전체 framework 표면을 한 번에 include할 수 있는 facade다. Public header
layout에는 `zlink/framework/*.hpp` 아래의 한 줄짜리 wrapper를 포함하지 않는다.

```text
zlink/framework.hpp
zlink/framework/version.hpp
zlink/framework/contracts/actors/*.hpp
zlink/framework/contracts/channels/*.hpp
zlink/framework/contracts/codecs/*.hpp
zlink/framework/contracts/configuration/*.hpp
zlink/framework/contracts/dispatch/*.hpp
zlink/framework/contracts/errors/*.hpp
zlink/framework/contracts/eventing/*.hpp
zlink/framework/contracts/handlers/*.hpp
zlink/framework/contracts/http/*.hpp
zlink/framework/contracts/locations/*.hpp
zlink/framework/contracts/messaging/*.hpp
zlink/framework/contracts/monitoring/*.hpp
zlink/framework/contracts/spots/*.hpp
zlink/framework/contracts/streams/*.hpp
zlink/framework/contracts/timers/*.hpp
zlink/framework/contracts/workers/*.hpp
```

`zlink/framework/runtime.hpp` 같은 public header는 제공하지 않는다. public API에는 `app_t`,
`request_client_t`, `spot_context_t`처럼 사용자가 이해하는 계약 이름만 노출한다.

이 구조는 `.NET`의 public interface를 C++ pure virtual class로 모두 옮긴다는 뜻이
아니다. C++ public API는 concrete facade와 value type을 적극적으로 사용할 수 있다.
다만 facade의 멤버, 생성자, method signature가 runtime 구현 타입을 노출하지 않아야 한다.
사용자 확장점만 abstract interface 또는 concept contract로 둔다.

### 3.1 공개 계약 경계

C++ 공개 header는 사용자가 구성하거나 호출하는 타입과 결과만 정의한다. 공개 facade가 상태를
유지하더라도 사용자는 그 상태의 자료구조나 처리 순서를 알 필요가 없어야 한다.

공개 `route_client_t`와 `route_send_call_t`는 node와 global Spot ID를 대상으로 하는 typed 호출을
제공한다. [User Spot](../../../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)과 Instance Spot은 같은 ID-only 호출 표면을 사용하며, 별도 handle·resolver·논리 주소
타입을 제공하지 않는다. request 계열은 `channel_request_call_t`을 반환한다. 사용자는 target MeshNode,
location owner token이나 generation을 넘기지 않으며 routing envelope, location claim과
serializer 선택은 framework가 처리한다.

일반 request는 `request_to_node(...).timeout(...).async<TReply>()`로 typed reply를 받는다.
`.metadata(key, value)`로 설정한 값은 application metadata 계약에 따라 snapshot되며, transport
세부와 correlation 상태는 공개 API에 드러나지 않는다.

하위 transport와 remote error envelope는 다음 공개 오류 의미로 변환한다.

| 하위 오류 의미 | C++ error kind |
|-------------------|----------------|
| `timed_out`, `timeout` | `deadline_exceeded` |
| `not_connected`, `route_not_connected` | `unavailable` |
| `not_found`, `request_target_not_found`, `handler_not_found` | `not_found` |
| typed 결과가 없는 admission 또는 filter 거부 | `rejected` |
| queue에 자리가 없음 | 오류가 아니다. 자리가 날 때까지 기다린다. Request만 request timeout이 다 되면 `deadline_exceeded` |
| `busy` | `unavailable` |
| `protocol_error`, `request_protocol_error` | `protocol_error` |

이 표는 request completion과 error envelope reply에 같은 의미로 적용한다.

DTO message name은 `static constexpr const char *packet_name`을 우선 사용한다. framework
handler 등록과 Stream Connector의 send, request와 on 기본 이름은 이 값을 읽는다. 이름이 없는
타입은 C++ type name을 사용할 수 있지만, 공개 sample과 정식 DTO는 명시적인 packet name을
가져야 한다.
### 3.2 C++ 공개 header 제약

C++는 설치된 header가 곧 공개 표면이므로 다음 규칙을 지킨다.

- template header에는 type check와 공개 facade forwarding만 둔다.
- public class의 state는 공개 계약 타입만 사용한다.
- MessagePack 같은 선택 dependency 타입은 해당 codec extension의 공개 계약에만 나타날 수 있다. 내장 codec이
 쓰는 protobuf runtime 타입(`google::protobuf::MessageLite`)은 Framework 공개 header에 나타날 수 있으며, 설치 package가
 그 의존을 공개 의존으로 함께 내보낸다.
- contract test는 설치된 public header만 include한다.
- public inline 함수는 공개 validation과 forwarding을 넘어서 transport state를 조작하지 않는다.

모든 framework 타입은 `zlink::framework` namespace 아래에 둔다. 각 타입의
declaration은 [언어별 interface 목차](README.ko.md)에서 지정한 단 하나의 범주 문서가
소유한다.

## 4. Common result, coroutine과 message

완료 배달은 [Submit과 완료 §11](../../../01-execution/01-submit-and-completion.ko.md#11-완료-callback의-execution-turn-구현)을 따른다. `task_t`의 공개 signature, move-only 의미와 `result()`의 결과 참조 의미는 아래 선언을 따른다. Layout·`sizeof`와 eager state allocation은 계약으로 보장하지 않는다.

```cpp
namespace zlink::framework {

template <typename T>
class result_t {
public:
 static result_t success(T value);
 static result_t failure(
 framework_error_kind_t kind,
 std::string message);
 bool has_value() const noexcept;
 explicit operator bool() const noexcept;
 const T &value() const;
 T &value();
 const framework_exception_t *error() const noexcept;
 framework_error_kind_t error_kind() const;
 std::exception_ptr exception() const noexcept;
};

template <>
class result_t<void> {
public:
 static result_t success();
 static result_t failure(
 framework_error_kind_t kind,
 std::string message);
 bool has_value() const noexcept;
 explicit operator bool() const noexcept;
 void value() const;
 const framework_exception_t *error() const noexcept;
 framework_error_kind_t error_kind() const;
 std::exception_ptr exception() const noexcept;
};

template <typename T>
class task_t {
public:
 struct promise_type {
 task_t get_return_object();
 std::suspend_never initial_suspend() noexcept;
 std::suspend_never final_suspend() noexcept;
 void unhandled_exception();
 void return_value(result_t<T> result);

 template <typename U>
 void return_value(U &&value);
 };

 explicit task_t(result_t<T> result);
 task_t(task_t &&) noexcept = default;
 task_t &operator=(task_t &&) noexcept = default;
 task_t(const task_t &) = delete;
 task_t &operator=(const task_t &) = delete;
 ~task_t() = default;
 bool await_ready() const noexcept;
 void await_suspend(std::coroutine_handle<> continuation);
 T await_resume();
 const result_t<T> &result() const;
 std::optional<result_t<T>> result_for(std::chrono::milliseconds timeout) const;
};

template <>
class task_t<void> {
public:
 struct promise_type {
 task_t get_return_object();
 std::suspend_never initial_suspend() noexcept;
 std::suspend_never final_suspend() noexcept;
 void unhandled_exception();
 void return_void() noexcept;
 };

 explicit task_t(result_t<void> result);
 task_t(task_t &&) noexcept = default;
 task_t &operator=(task_t &&) noexcept = default;
 task_t(const task_t &) = delete;
 task_t &operator=(const task_t &) = delete;
 ~task_t() = default;
 bool await_ready() const noexcept;
 void await_suspend(std::coroutine_handle<> continuation);
 void await_resume();
 const result_t<void> &result() const;
 std::optional<result_t<void>> result_for(std::chrono::milliseconds timeout) const;
};

// T는 void이거나 복사 생성 가능해야 한다.
// complete()는 이 호출이 결과를 확정했으면 true, 이미 확정됐으면 false다.
template <typename T>
class task_completion_source_t {
public:
 task_completion_source_t();
 task_completion_source_t(task_completion_source_t &&) noexcept = default;
 task_completion_source_t &operator=(task_completion_source_t &&) noexcept = default;
 task_completion_source_t(const task_completion_source_t &) = delete;
 task_completion_source_t &operator=(const task_completion_source_t &) = delete;
 task_t<T> task() const;
 bool complete(result_t<T> result);
};

class message_t {
public:
 message_t() = default;

 template <typename TValue>
 static message_t from(TValue value);

 template <typename TValue>
 TValue decode() const;

 bool encoded() const noexcept;
 bool empty() const noexcept;
};

} // namespace zlink::framework
```

받은 `message_t`에서 첫 `decode<T>()`가 값 또는 실패를 확정한다. 이후 호출은 serializer를
다시 실행하지 않는다. 같은 `T`가 copy-constructible이면 저장한 값을 반환하고, 다른 `T`이거나
저장한 값을 다시 반환할 수 없는 type이면 `protocol_error`로 끝난다. 첫 호출이 실패했다면 저장한
exception을 다시 전달한다.

받은 `message_t`의 `decode<T>()`와 인자 없는 `to_raw()`는 그 값을 만든 app의 serializer
registry를 참조한다. 그러므로 app이 소멸하기 전에만 호출한다. App 소멸 뒤에도 값이 필요하면
소멸 전에 `decode<T>()`한 값을 보관한다. `zlink_builder_t::route_client`처럼 registry를 참조로
받는 API에 호출자가 소유한 registry를 넘겼다면, 호출자는 그 client와 진행 중인 request가 끝날
때까지 registry를 유지한다. App이 소유한 registry는 이 순서를 `app_t::run`이 보장한다. `run`은
반환하기 전에 hosted service를 정지해 진행 중인 request를 reply 또는 terminal로 끝내고, handler
coroutine executor와 completion dispatcher를 drain·join한다. `app_t`는 `run`이 반환된 뒤에
소멸한다.

### 4.1 Completion owner

```cpp
namespace zlink::framework {

// provider-abstractions가 제공하는 process completion dispatcher의 수명 owner다.
// 생성하면 공유 dispatcher 참조를 얻는다. 동시에 활성인 dispatcher는 하나다.
// app은 이 타입을 내부에서 보유한다.
// Standalone 호출자는 비동기 callback을 등록하기 전에 이 owner를 생성하고,
// 자신이 시작한 등록과 provider의 결과 게시가 끝날 때까지 live owner를 유지한다.
// task_t, task_completion_source_t의 대기 등록과 native continuation은 활성 owner를
// 빌려 쓰며 그 수명을 연장하지 않는다. 첫 callback 등록 또는 native 재개 캡처 때
// live owner가 없으면 invalid_operation으로 실패하고 callback을 수락하지 않는다.
// 이 경로는 dispatcher를 자동으로 생성하지 않는다. Callback을 등록하지 않는
// ready 값의 생성·소비와 result()/result_for()의 blocking 반환에는 owner가 필요 없다.
class completion_owner_t {
public:
 completion_owner_t();
 completion_owner_t(const completion_owner_t &) = delete;
 completion_owner_t &operator=(const completion_owner_t &) = delete;
 completion_owner_t(completion_owner_t &&) = delete;
 completion_owner_t &operator=(completion_owner_t &&) = delete;

 // close와 같다. Live owner를 Framework가 만든 thread에서 소멸하면 아래 실행 문맥 조건을
 // 위반하며 noexcept 소멸자의 예외는 std::terminate로 끝난다.
 ~completion_owner_t() noexcept;

 // 호출 전에 이 owner를 사용하는 외부 producer를 멈추고 외부 provider operation을
 // 완료 또는 취소해야 한다. close와 외부의 새 등록·결과 게시를 동시에 진행하지 않는다.
 // 이미 닫혔으면 아무 일도 하지 않는다. 다른 owner가 남으면 자기 참조만 놓는다.
 // 마지막 owner는 이미 수락해 게시했거나 실행 중인 callback을 drain한 뒤 worker를
 // join하고 반환한다. 이미 수락한 turn의 후속 재개도 이 drain에 포함된다.
 // 활성 dispatcher가 있으면 다른 owner도 이를 공유한다. 새 dispatcher가 필요할
 // 때에는 이전 dispatcher의 join이 끝날 때까지 생성을 기다린다.
 // 생성과 live owner의 close는 Framework가 만든 thread 밖에서 호출한다.
 // Handler, 완료 callback, timer와 offload 작업은 모두 그 thread에서 실행된다.
 // 이 문맥을 위반한 생성 또는 close는 기다리지 않고 invalid_operation으로 실패한다.
 // 실패한 close는 owner를 닫지 않으므로 그 밖에서 다시 닫을 수 있다.
 void close();
};

} // namespace zlink::framework
```

그래서 handler나 callback 안에서 app_t::run을 부르면 host를 시작하지 않고 실패한다. run은 invalid_operation을 기록하고 1을 반환하며, app의 상태는 바꾸지 않는다.

위 수명 규칙은 app의 내부 owner와 standalone owner 모두에 적용한다. 정상적인 소멸자
실행만으로도 같은 drain·join이 끝난다. 호출자는 owner를 닫거나 소멸한 뒤에 process를 종료한다.
Owner가 해제되지 않은 채 process가 끝나는 경우에는 암묵적인 전역 drain이 없으며 남은 callback의
완료를 보장하지 않는다. Callback이 참조하는 application 자원도 owner 종료가 끝날 때까지 유지한다.

## 5. Serialization

Framework는 typed JSON serializer를 기본 경로로 사용한다. Handler와 messaging API는 payload type을
받으며 application이 registry, type-erased pointer, encoder callback이나 raw dispatch table을 다루지 않는다.
Protobuf 생성 type은 내장 Protobuf codec으로 보낸다. 내장 codec으로 표현할 수 없는 payload는 codec extension package를
`options.codecs().use(...)`로 선택한다. Extension
package의 registry 연결과 payload 변환은 runtime 내부 계약이며 application public header에 노출하지 않는다.
Framework, connector와 HTTP client가 codec을 바꿔도 handler와 client의 typed API는 바뀌지 않는다.

Codec extension은 `contentType`에 parameter가 없는 ASCII `type/subtype`을 전달한다. Registry는
startup에 값 앞뒤의 SP와 TAB을 제거하고 ASCII 대문자를 소문자로 바꾼다. 이 결과가 registry에서
사용하는 canonical content-type이다. Parameter, 값 내부의 공백 또는 non-ASCII token이 있으면
`framework_error_kind_t::protocol_error`로 거부한다. 같은 canonical content-type을 여러 번
등록하면 마지막 등록이 앞의 등록을 교체한다.

Framework service wire에서 받은 값은 이미 canonical content-type이어야 한다. 다른 표기의 값은
수신 경로에서 다시 변환하지 않고 `protocol_error`로 완료한다.

```cmake
target_link_libraries(app PRIVATE zlink::cpp)
# JSON과 Protobuf codec은 내장이라 따로 link하지 않는다.
```

### 5.1 기본 typed JSON의 DTO와 enum 선언

기본 typed JSON은 [message model §5](../../../00-foundation/05-message-model.ko.md#5-framework-json-v1-typed-payload-profile)의
`framework-json-v1`을 따른다. C++은 DTO와 enum의 정적 선언에서 property 이름과 member type을 얻으며,
Framework·connector·HTTP client가 같은 선언과 같은 변환을 쓴다. 이 선언은 serializer 등록이 아니며
handler와 messaging API가 받은 payload type으로 자동 선택된다.

```cpp
#include <zlink/json.hpp>

enum class player_status_t { idle, playing };

struct player_state_t
{
    std::string player_id;
    std::int64_t score = 0;                 // wire: decimal string
    std::optional<std::string> nickname;    // nullable
    player_status_t status = player_status_t::idle;
};

template <> struct zlink::json::dto_traits<player_state_t>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("playerId", &player_state_t::player_id),
      zlink::json::field ("score", &player_state_t::score, zlink::json::defaulted),
      zlink::json::field ("nickname", &player_state_t::nickname),
      zlink::json::field ("status", &player_state_t::status)};
};

template <> struct zlink::json::enum_traits<player_status_t>
{
    static constexpr auto values = std::array{
      zlink::json::enum_value (player_status_t::idle, "Idle"),
      zlink::json::enum_value (player_status_t::playing, "Playing")};
};
```

- DTO는 기본 생성할 수 있어야 한다. 선언한 field는 그 DTO에 직접 선언된 public, non-const data member여야 한다.
  Immutable DTO는 지원하지 않으며 base class의 traits를 자동으로 합치지 않는다. `dto_traits<T>::fields`에 선언한
  member만 wire property이며 선언 순서는 의미가 없다. Wire property 이름은 유일해야 한다.
| C++ field declaration | Missing-property handling |
|---|---|
| `field(name, member)` | Required; missing is rejected |
| `field(name, member, zlink::json::defaulted)` | Optional; the default-constructed member value is used |

- Field는 기본적으로 required이며 누락되면 거부한다. 기본 생성한 DTO의 member 값이 기본값인 field는
  `zlink::json::field(..., zlink::json::defaulted)`로 표시하면 누락 시 그 값을 쓴다. `std::optional<U>`는
  nullable을 표시할 뿐 required 판정은 바꾸지 않는다. Nullable field의 명시적 `null`은 빈 값으로 읽고 빈 값은 `null`로 쓴다.
- Field type은 `bool`, 8~64 bit signed·unsigned 정수, `float`·`double`, `std::string`, `std::vector<std::byte>`(base64),
  `std::vector<U>`, `std::map<std::string, U>`, `std::optional<U>`, `dto_traits`를 선언한 DTO와 `enum_traits`를
  선언한 enum이다. 이 밖의 type은 지원하지 않는다. 정수·실수·byte의 wire 표현은 message model §5를 따른다.
- Enum은 `enum_traits<E>::values`의 이름으로만 변환한다. Wire 이름과 underlying 값은 각각 유일해야 하고 wire
  이름은 message model §5의 enum 이름 규칙을 지켜야 한다. 선언되지 않은 값을 encode하면 실패한다.
- Descriptor는 정적으로 평가할 수 있어야 한다. Payload type이나 field type에 위 선언이 없거나, 지원하지 않는
  type·member를 선언했거나, 위 유일성·이름 조건을 어기면 그 type을 기본 typed JSON에 쓸 때 compile time에
  실패한다. 기존 `nlohmann` `to_json`·`from_json` callback은 기본 typed JSON에 쓰지 않으며 자동 대체
  경로도 없다. 기본 JSON으로 표현할 수 없는 payload는 위 codec extension을 쓴다.
- `nlohmann::json` 값 자체를 payload type으로 쓰면 그 값을 그대로 직렬화한다. Schema가 없으므로 64-bit와 enum
  규칙은 application이 지킨다.
- 변환 실패는 서버에서 기존 `framework_error_kind_t::protocol_error`, connector core에서 기존 result 오류로
  전달한다. 예외를 쓰지 않는 connector core 경계는 그대로다.

## 6. C++ 고유 계약

### 6.1 Backpressure

SPOT과 STREAM의 backpressure는 public **call object, timeout, result error kind**로만 관찰한다.

- **application handler가 framework queue를 직접 제어하는 API를 두지 않는다.**
- **queue가 가득 찼다고 실패로 끝내지 않는다.** 자리가 날 때까지 기다린다. One-way send에는 시간 상한이
 없고, request는 request timeout이 다 되면 `deadline_exceeded`다. local이든 remote든 같다
 ([Spot 메시징 §5.3](../../../03-spot-actor/02-spot-messaging.ko.md)).

이 규칙은 일반 SPOT·STREAM 실행 queue에 적용된다. Message Follow relay가 잠시 보관하는
payload에는 별도의 message-count·byte 상한을 두지 않는다. 다만 개별 wire message 크기와
relay 이후의 일반 실행 queue, transport, deadline 제한은 그대로 적용한다.

### 6.2 Handler filter

filter는 `handler_filter_context_t`로 현재 dispatch 종류와 공개 metadata를 읽는다. descriptor와 raw
message storage는 Framework 내부에 유지한다. filter는 result를 반환하지 않으며 request reply를 만들거나
바꿀 수 없다.

`next()`를 호출하지 않으면 send와 Classic Fanout의 현재 handler만 종료한다. request는
`rejected`로 완료한다. `next()`는 한 번만 호출할 수 있으며 두 번째 호출은
`invalid_operation` 오류다.

filter의 등록 순서·`next` 의미·scope는 [framework API §8.1](../../../00-foundation/06-framework-api.ko.md)이
소유한다.

### 6.3 Public surface 경계

Handler public contract는 `contracts/handlers/*`가 소유한다. Application은 handler signature, 공개 metadata와
결과만 사용하며 handler lookup, DI resolve와 serializer 실행 순서를 제어하지 않는다.


### 6.4 Timer 실행

Timer callback, packet과 Actor turn은 같은 owner의 serial execution queue에서 순서를 정한다. Application은
logical timer registration과 callback metadata만 사용한다.

**CPU-bound이거나 blocking 가능성이 있는 handler는 Framework runtime의 offload 실행으로 넘긴다**
(§7.3 worker).

### 6.5 Actor gateway 결정

| 항목 | 결정 |
|------|------|
| **`actor_ref_t` public 형태** | node routing id, actor id와 **generation**을 담는 C++ 값 타입 |
| **session 생성** | session 구현체는 **DI에서 resolve한다.** handler registry callback은 낮은 수준 확장 표면으로만 둔다 |
| **remote ActorGateway** | application에는 `actor_ref_t`와 session actor 표면만 보인다 |
| **actor factory 중복 정책** | 같은 actor id 중복은 **`already_exists`**, actor id/type 불일치는 **`type_mismatch`** 로 보고한다 |

**`actor_ref_t`의 `node_rid`·`actor_id`·`generation`은 bind·relay·push round-trip에서 보존된다.**
**local actor relay와 remote actor relay는 같은 public 표면을 사용한다.**

## 7. Public 타입 카탈로그

**이 절은 위 절들이 다루지 않은 public 타입을 채운다.** 여기 없는 `*_state_t`·`*_snapshot_t`는
**runtime 내부 상태**이며 공개 계약이 아니다.

### 7.1 Dispatch 오류 계약

Dispatch 실패는 public event type으로 표현하지 않는다. Framework는 application이 구성한 표준 provider에
structured log·trace·metric을 기록하며 callback observer, error sink와 raw event DTO를 공개하지 않는다.
Provider 실패는 원래 dispatch 결과를 바꾸지 않는다. 진단 수준의 선언은
[Monitoring §2](08-monitoring.ko.md#2-메시지-흐름-진단)가 소유한다.

### 7.2 Dispatch 실행 정책

`handler_execution_t`는 handler 실행 방식을 구분한다. Dispatch와 message-flow 진단 수준의
declaration은 [Monitoring interface](08-monitoring.ko.md)가 소유한다.

### 7.3 Worker

```cpp
template <typename TResult> class worker_call_t
{
public:
 using executor_t = std::function<task_t<TResult>(
 std::stop_token)>;

 worker_call_t() = default;
 explicit worker_call_t(executor_t executor);
 worker_call_t &timeout (std::chrono::milliseconds value);
 task_t<TResult> async ();
 TResult submit ();   // 동기 blocking; runtime 실행 문맥에서 InvalidOperation (F2-a)
 task_t<TResult> yield ();
};

class worker_options_t {
public:
 std::size_t min_threads() const noexcept;
 worker_options_t &min_threads(std::size_t value);
 std::size_t max_threads() const noexcept;
 worker_options_t &max_threads(std::size_t value);
 std::chrono::milliseconds idle_timeout() const noexcept;
 worker_options_t &idle_timeout(std::chrono::milliseconds value);
};
```

**worker는 spot·session 실행 문맥 밖에서 실행하는 작업이다.** 완료를 원래 실행 문맥에서 재개하는
규칙은 [비동기 실행 정책](../../../01-execution/README.ko.md)이 소유한다. Worker function에는 timeout,
host 종료와 caller cancellation을 합친 `std::stop_token`을 전달한다. One-way `async()`은 결과 없이
완료하고, 결과를 반환하는 `async()`은 현재 turn을 유지하며 결과를 기다린다. `yield()`는 `SpotWide` User Spot
또는 Instance Spot의 shared turn에서만 그 turn을 반환하고 결과를 기다린다. 다른 실행 문맥에서는
worker를 제출하거나 turn을 반환하지 않고 `invalid_operation`으로 완료한다.
`worker_options_t`의 최소·최대 thread 수와 idle timeout은 host 시작 전에만 설정한다.

### 7.4 오류 경계

동기 validation과 명시적인 결과 객체를 반환하는 API는 `result_t<T>`로 실패를 반환한다. 비동기 operation의
실패는 `async()`가 반환한 task의 실패 결과로 전달한다. 그 task의 `co_await`와 실패한 `result_t::value()`는
보관된 예외를 다시 throw한다.

- Framework 실패는 `framework_exception_t`다. Application의 오류 분기는 `kind()`를 사용한다. `code()`는
  timeout이나 transport처럼 platform 원인이 있을 때 진단 정보를 추가하지만 공통 오류 분류를 대신하지 않는다.
- 취소와 shutdown의 완료 의미는 [Framework 오류 모델 §5](../../../00-foundation/07-framework-error-model.ko.md#5-request-완료와-실패)와
  [Cancellation과 shutdown](../../../01-execution/03-cancellation-and-shutdown.ko.md)을 따른다. C++는 공통 계약의
  cancellation을 `std::system_error`(`std::errc::operation_canceled`)로 전달한다.
- Request의 답을 기다리던 실행 문맥을 runtime이 먼저 끝내면(강제 종료, Spot이나 timer의 닫힘, owner lease 상실) 그
  request는 `shutting_down`으로 끝난다. C++ server call에는 cancellation 인자가 없으므로 이 경우를
  `operation_canceled`로 전달하지 않는다. 대상에서 그 request가 실행되지 않았다는 뜻은 아니다. Request
  metric의 `outcome`은 [Runtime metrics](../../../06-observability/02-runtime-metrics.ko.md)의 규칙대로 runtime 종료가 끝냈으면
  `shutdown`이고, 살아 있는 host에서 끝났으면 `failed`다.

`result_t`는 실패의 원래 예외 하나를 보관한다. `exception()`은 실패면 그 예외를, 성공이면 빈 pointer를
반환한다. `error()`는 그 예외가 `framework_exception_t`일 때만 그것을 가리키고, 성공이나 취소에서는
`nullptr`이다. `error_kind()`는 `error()`가 non-null이면 그 예외의 `kind()`를 반환하고, 그 밖에는
`invalid_operation` kind의 `framework_exception_t`를 throw한다.


같은 Spot의 dispatch 직렬화와 `yield()` 허용 범위는
[stage-wrapper §3](../../../03-spot-actor/07-stage-wrapper-on-spot.ko.md)과
[비동기 실행 정책](../../../01-execution/README.ko.md)이 소유한다.

---
<!-- framework-adapter-nav:bottom:start -->
[스펙 목차](README.ko.md) | [이전: C++ 시스템 구조](../01-system-structure.ko.md) | [다음: C++ HTTP Hosting](../60-http-hosting.ko.md)
<!-- framework-adapter-nav:bottom:end -->
