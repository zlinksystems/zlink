# C++ Common Runtime Per-Language Interface

[C++ per-language interface table of contents](README.en.md)

<!-- framework-adapter-nav:start -->
[Spec table of contents](README.en.md) | [Previous: C++ System Structure](../01-system-structure.en.md) | [Next: C++ HTTP Hosting](../60-http-hosting.en.md)
<!-- framework-adapter-nav:end -->

[Spec table of contents](../../../../../README.en.md)

> This document is the C++ formal public interface contract of ZLink
> Framework.
> This document follows the common Framework policy under
> `framework/doc/framework/common/spec` as the higher standard, and
> designs the framework layer on top of the C++ binding's public
> library surface.

## 1. Contract Standard

`C++` framework doesn't replace the C++ binding. The framework sits on
top of the C++ binding, and uses the typed public API the binding
provides as the internal runtime substrate.

Capability and usability concepts are aligned to the framework common
spec as the standard. That is, app/host, DI scope, handler registry,
channel messaging, `STREAM`, `SPOT`, ActorGateway session relay,
monitoring, and graceful shutdown provide the same model, and the C++
public API only changes its expression to fit C++20 coroutine,
callback, and RAII ownership.

The binding standard follows the documents below.

- [C++ Binding Specification](../../../../../../../../../bindings/doc/spec/cpp/README.en.md)
- [C++ Codec Extension Specification](../../../../../../../../../bindings/doc/spec/cpp/codec.en.md)

The framework public API is placed under the `zlink::framework`
namespace. The installed public header includes only the formal
contract and explicit extension points. The application must be able
to compose the framework without knowing the transport implementation.

## 2. Binding Public Dependency Boundary

The Framework package only depends on the C++ binding's public API.
Only values defined by the framework contract, such as ChannelName,
topic, typed payload, timeout, and lifecycle, appear in the public
handler and client.

The place a user can pass a binding value directly is limited to a
payload boundary the formal signature specifies, such as `message_t`.
No other binding type appears in a framework public signature.

## 3. Header And Namespace

The recommended public header layout is below. The header under
`contracts/*` is the actual public contract owner corresponding to
`.NET`'s `Contracts/*`, and `zlink/framework.hpp` is a facade that lets
a user include the whole framework surface at once. The public header
layout doesn't include one-line wrappers under `zlink/framework/*.hpp`.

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

A public header such as `zlink/framework/runtime.hpp` isn't provided.
The public API only exposes contract names a user understands, such as
`app_t`, `request_client_t`, `spot_context_t`.

This structure doesn't mean every `.NET` public interface is moved to
a C++ pure virtual class. The C++ public API can actively use a
concrete facade and value type. But the facade's member, constructor,
and method signature must not expose a runtime implementation type.
Only a user extension point is kept as an abstract interface or
concept contract.

### 3.1 Public Contract Boundary

A C++ public header only defines the type and result a user configures
or calls. Even if a public facade keeps state, the user shouldn't need
to know that state's data structure or processing order.

The public `route_client_t` and `route_send_call_t` provide a typed
call targeting a node and global Spot ID.
[User Spot](../../../00-foundation/02-glossary.en.md#entry-spot-user-spot-and-instance-spot)
and Instance Spot use the same ID-only call surface, and don't provide
a separate handle/resolver/logical address type. The request family
returns `channel_request_call_t`. The user doesn't pass a target
MeshNode, location owner token, or generation, and the framework
handles routing envelope, location claim, and serializer selection.

An ordinary request receives a typed reply through
`request_to_node(...).timeout(...).async<TReply>()`. A value set with
`.metadata(key, value)` is snapshotted per the application metadata
contract, and transport detail and correlation state aren't exposed in
the public API.

The underlying transport and remote error envelope convert to the
following public error meaning.

| Underlying error meaning | C++ error kind |
|-------------------|----------------|
| `timed_out`, `timeout` | `deadline_exceeded` |
| `not_connected`, `route_not_connected` | `unavailable` |
| `not_found`, `request_target_not_found`, `handler_not_found` | `not_found` |
| Admission or filter rejection with no typed result | `rejected` |
| A queue has no room | Not an error. The work waits for room. Only a request ends with `deadline_exceeded` when its request timeout runs out |
| `busy` | `unavailable` |
| `protocol_error`, `request_protocol_error` | `protocol_error` |

This table applies with the same meaning to both request completion
and error envelope reply.

A DTO message name preferentially uses
`static constexpr const char *packet_name`. Framework handler
registration and the Stream Connector's send, request, and on default
name read this value. A type with no name can use the C++ type name,
but a public sample and formal DTO must have an explicit packet name.
### 3.2 C++ Public Header Constraint

Since an installed header is directly the public surface in C++, the
following rules apply.

- A template header only has type check and public facade forwarding.
- A public class's state only uses a public contract type.
- An optional dependency type, such as MessagePack, can appear only in
 that codec extension's public contract. The protobuf runtime type the
 built-in codec uses (`google::protobuf::MessageLite`) may appear in a
 Framework public header, and the installed package exports that
 dependency as a public one.
- A contract test only includes an installed public header.
- A public inline function doesn't manipulate transport state beyond
 public validation and forwarding.

Every framework type is placed under the `zlink::framework` namespace.
Each type's declaration is owned by exactly one category document
specified in the
[per-language interface table of contents](README.en.md).

## 4. Common Result, Coroutine, And Message

Completion delivery follows [Submit and Completion §11](../../../01-execution/01-submit-and-completion.en.md#11-the-execution-turn-of-the-completion-callback-implementation). The declarations below define the public signatures, move-only semantics, and result-reference semantics of `result()`. Layout, `sizeof`, and eager state allocation are not contractual guarantees.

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

// T must be void or copy-constructible.
// complete() returns true when this call settled the result, false when it was already settled.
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

The first `decode<T>()` on a received `message_t` fixes either a value or a
failure. Later calls do not run the serializer again. The retained value is
returned when the same `T` is copy-constructible. Another `T`, or a type whose
retained value cannot be returned again, ends with `protocol_error`. If the
first call failed, its stored exception is delivered again.

`decode<T>()` and the argument-free `to_raw()` on a received `message_t`
refer to the serializer registry of the app that produced the value, so call
them only before that app is destroyed. If the value is needed after the app is
destroyed, keep the result of `decode<T>()` taken before destruction. When a
caller passes a registry it owns by reference to an API such as
`zlink_builder_t::route_client`, the caller keeps the registry alive until that
client and its in-flight requests have finished. For an app-owned registry,
`app_t::run` guarantees this order: before it returns, it stops hosted
services, which ends in-flight requests with a reply or terminal, and drains
and joins the handler coroutine executor and the completion dispatcher. Destroy
`app_t` only after `run` returns.

### 4.1 Completion Owner

```cpp
namespace zlink::framework {

// The lifetime owner of the process completion dispatcher, provided by
// provider-abstractions. Construction acquires a shared dispatcher reference.
// At most one dispatcher is active at a time. Apps internally retain this type.
// A standalone caller constructs an owner before registering asynchronous
// callbacks and keeps a live owner through the registrations and provider
// result publications it starts. task_t, task_completion_source_t wait
// registrations, and native continuations borrow the active owner without
// extending its lifetime. If no owner is live at the first callback
// registration or native resumption capture, it fails with invalid_operation
// before accepting the callback. This path never creates a dispatcher
// implicitly. Creating/consuming ready values without registering callbacks
// and blocking returns from result()/result_for() do not require an owner.
class completion_owner_t {
public:
 completion_owner_t();
 completion_owner_t(const completion_owner_t &) = delete;
 completion_owner_t &operator=(const completion_owner_t &) = delete;
 completion_owner_t(completion_owner_t &&) = delete;
 completion_owner_t &operator=(completion_owner_t &&) = delete;

 // Equivalent to close. Destroying a live owner on a thread created by the
 // Framework violates the execution-context condition below; an exception from
 // this noexcept destructor ends in std::terminate.
 ~completion_owner_t() noexcept;

 // Before calling, stop external producers using this owner and complete or cancel
 // external provider operations. Do not race close with new external registrations or
 // result publication. Does nothing if already closed. If other owners remain,
 // releases only this owner's reference. The last owner drains callbacks
 // already accepted and posted or running, including subsequent resumptions
 // of accepted turns, joins workers, then returns. Another owner shares an
 // active dispatcher. When a new dispatcher is needed, construction waits
 // for the previous dispatcher's join to finish.
 // Construction and close of a live owner must run outside a thread created by
 // the Framework. Handlers, completion callbacks, timer work, and offload work
 // all run on such threads. A construction or close violating this context
 // fails immediately with invalid_operation. A failed close leaves the owner
 // open so that it can be closed again outside such a thread.
 void close();
};

} // namespace zlink::framework
```

So calling app_t::run in a handler or callback fails before the host starts. run records invalid_operation, returns 1, and leaves the app state unchanged.

These lifetime rules apply to both an app's internal owner and standalone owners.
Normal destructor execution alone completes the same drain and join. The caller
closes or destroys owners before terminating the process. If the process ends
without releasing an owner, there is no implicit global drain and completion of
remaining callbacks is not guaranteed. Application resources referenced by
callbacks remain alive until owner shutdown finishes.

## 5. Serialization

The Framework uses a typed JSON serializer as its default path. The
handler and messaging API receive a payload type, and the application
doesn't handle a registry, type-erased pointer, encoder callback, or
raw dispatch table. A protobuf-generated type goes through the built-in
Protobuf codec. A payload that the built-in codecs can't express selects
a codec extension package through `options.codecs().use(...)`. The
extension package's registry wiring and payload conversion are a
runtime-internal contract and aren't exposed in the application public
header. Even when the Framework, connector, and HTTP client change
codec, the handler's and client's typed API doesn't change.

A codec extension passes a parameter-free ASCII `type/subtype` as its `contentType`.
At startup, the registry removes leading and trailing SP and TAB and converts ASCII
uppercase letters to lowercase. The result is the canonical content type used as the
registry key. A parameter, whitespace inside the value, or a non-ASCII token is rejected
with `framework_error_kind_t::protocol_error`. If the same canonical content type is
registered more than once, the last registration replaces the earlier one.

A value received from the framework service wire must already be canonical. The receive
path does not transform another representation and instead completes it with
`protocol_error`.

```cmake
target_link_libraries(app PRIVATE zlink::cpp)
# The JSON and Protobuf codecs are built in and need no separate link.
```

### 5.1 DTO and Enum Declarations for the Default Typed JSON

The default typed JSON follows `framework-json-v1` in
[message model §5](../../../00-foundation/05-message-model.en.md#5-the-framework-json-v1-typed-payload-profile).
C++ gets property names and member types from static declarations on the DTO and the enum, and the
Framework, the connector, and the HTTP client use the same declarations and the same conversion. These
declarations aren't serializer registrations; they're selected automatically from the payload type that the
handler or messaging API receives.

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

- A DTO must be default-constructible. Each declared field must be a public, non-const data member declared
  directly in that DTO. Immutable DTOs aren't supported, and base-class traits aren't combined automatically.
  Only members declared in `dto_traits<T>::fields` are wire properties, and declaration order has no meaning.
  Wire property names must be unique.
| C++ field declaration | Missing-property handling |
|---|---|
| `field(name, member)` | Required; omission is rejected |
| `field(name, member, zlink::json::defaulted)` | Optional; uses the default-constructed member value |

- A field is required by default, and a missing field is rejected. Mark a field whose value in a
  default-constructed DTO is its default with `zlink::json::field(..., zlink::json::defaulted)`; omission
  uses that value. `std::optional<U>` declares nullability only and does not change requiredness. Explicit
  `null` on a nullable field reads as empty, and an empty value is written as `null`.
- Field types are `bool`, 8- to 64-bit signed and unsigned integers, `float` and `double`, `std::string`,
  `std::vector<std::byte>` (base64), `std::vector<U>`, `std::map<std::string, U>`, `std::optional<U>`, a DTO with
  `dto_traits`, and an enum with `enum_traits`. Other types aren't supported. The wire form of integers,
  floating-point values, and bytes follows message model §5.
- An enum converts only through the names in `enum_traits<E>::values`. Wire names and underlying values must
  each be unique, and wire names must follow the enum-name rules of message model §5. Encoding an undeclared
  value fails.
- Descriptors must be statically evaluable. If a payload type or field type lacks the declaration above,
  declares an unsupported type or member, or breaks the uniqueness and name conditions above, using that type
  with the default typed JSON fails compilation. Existing `nlohmann` `to_json`/`from_json` callbacks aren't used by the default
  typed JSON, and there's no automatic fallback. A payload that the default JSON can't express uses the codec
  extension above.
- Using a `nlohmann::json` value itself as the payload type serializes that value as is. With no schema, the
  application keeps the 64-bit and enum rules.
- A conversion failure is delivered as the existing `framework_error_kind_t::protocol_error` on the server and
  as the existing result error in the connector core. The connector core's no-exception boundary stays.

## 6. C++-Specific Contract

### 6.1 Backpressure

SPOT and STREAM backpressure is only observed through the public
**call object, timeout, and result error kind**.

- **An application handler isn't given an API that directly controls
 the framework queue.**
- **A full queue does not end the call with a failure.** The work waits for room. A one-way send
 has no time limit, and a request ends with `deadline_exceeded` when its request timeout runs
 out. Local and remote queues behave the same
 ([Spot Messaging §5.3](../../../03-spot-actor/02-spot-messaging.en.md)).

This rule applies to ordinary SPOT and STREAM execution queues. Payloads
temporarily retained by Message Follow relay do not have a separate
message-count or byte bound. The per-wire-message size limit and the
ordinary execution-queue, transport, and deadline limits after relay still
apply.

### 6.2 Handler Filter

A filter reads the current dispatch kind and public metadata through
`handler_filter_context_t`. The descriptor and raw message storage are
kept Framework-internal. The filter doesn't return a result, and can't
build or change a request reply.

Not calling `next()` only ends the current handler for send and
Classic Fanout. A request completes as `rejected`. `next()` can be
called only once, and a second call is an `invalid_operation` error.

The filter's registration order, `next` meaning, and scope are owned by
[Framework API §8.1](../../../00-foundation/06-framework-api.en.md#10-handler-filter).

### 6.3 Public Surface Boundary

The handler public contract is owned by `contracts/handlers/*`. The
application only uses the handler signature, public metadata, and
result, and doesn't control handler lookup, DI resolve, or serializer
execution order.


### 6.4 Timer Execution

Timer callback, packet, and Actor turn are ordered in the same owner's
serial execution queue. The application only uses logical timer
registration and callback metadata.

**A handler that's CPU-bound or might block is handed off to the
Framework runtime's offload execution** (§7.3 worker).

### 6.5 Actor Gateway Decision

| Item | Decision |
|------|------|
| **`actor_ref_t` public shape** | A C++ value type holding node routing id, actor id, and **generation** |
| **Session creation** | The session implementation is **resolved from DI.** The handler registry callback is kept only as a low-level extension surface |
| **Remote ActorGateway** | The application only sees the `actor_ref_t` and session actor surface |
| **Actor factory duplicate policy** | A duplicate same actor id is reported as **`already_exists`**, and an actor id/type mismatch as **`type_mismatch`** |

**`actor_ref_t`'s `node_rid`/`actor_id`/`generation` is preserved
across the bind/relay/push round trip.**
**Local actor relay and remote actor relay use the same public
surface.**

## 7. Public Type Catalog

**This section fills in the public type not covered by the sections
above.** A `*_state_t`/`*_snapshot_t` not here is **runtime-internal
state** and isn't a public contract.

### 7.1 Dispatch Error Contract

A dispatch failure isn't expressed as a public event type. The Framework
writes structured log/trace/metric records to standard providers the
application configured, and doesn't expose a callback observer, error
sink, or raw event DTO. A provider failure doesn't change the original
dispatch result. The declaration of diagnostic levels is owned by
[Monitoring §2](08-monitoring.en.md#2-message-flow-diagnostics).

### 7.2 Dispatch Execution Policy

`handler_execution_t` distinguishes how a handler executes. The
declaration of dispatch and message-flow diagnostic levels is owned by
the [Monitoring interface](08-monitoring.en.md).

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
 TResult submit ();   // blocking; InvalidOperation in a runtime execution context (F2-a)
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

**A worker is work that runs outside a spot/session execution
context.** The rule for resuming completion in the original execution
context is owned by
[Async Execution Policy](../../../01-execution/README.en.md).
The worker function is passed a `std::stop_token` combining timeout,
host shutdown, and caller cancellation. One-way `async()` completes
without a result, while result-bearing `async()` keeps the current turn
and waits for the result. `yield()` returns that turn and waits for the
result only in a `SpotWide` User Spot's or Instance Spot's shared turn.
In a different execution context, it completes with
`invalid_operation` without submitting the worker or returning the
turn.
`worker_options_t`'s min/max thread count and idle timeout are set
only before host start.

### 7.4 Error Boundary

An API that returns synchronous validation and an explicit result
object returns failure as `result_t<T>`. An asynchronous operation's failure
is delivered through the task returned by `async()`. Awaiting that task or
calling `value()` on its failed result rethrows the stored exception.

- A Framework failure is `framework_exception_t`. The application's error
  branch uses `kind()`. `code()` adds diagnostic information when there's a
  platform cause such as timeout or transport, but doesn't replace the
  common error classification.
- The completion meaning of cancellation and shutdown follows
  [Framework Error Model §5](../../../00-foundation/07-framework-error-model.en.md#5-request-completion-and-failure)
  and [Cancellation and Shutdown](../../../01-execution/03-cancellation-and-shutdown.en.md).
  C++ delivers the common contract's cancellation as `std::system_error`
  (`std::errc::operation_canceled`).
- If the runtime ends the execution context that is waiting for the reply to a
  request first (a forced stop, the Spot or timer closing, or the loss of the
  owner lease), that request ends with `shutting_down`. A C++ server call has
  no cancellation argument, so this case isn't delivered as
  `operation_canceled`. It doesn't mean that the target didn't run the request.
  As [Runtime metrics](../../../06-observability/02-runtime-metrics.en.md)
  defines, the request metric's `outcome` is `shutdown` if runtime shutdown
  ended the request, and `failed` if it ended on a live host.

`result_t` holds the failure's original exception. `exception()` returns
that exception on failure and an empty pointer on success. `error()` points
to it only when it's a `framework_exception_t`, and is `nullptr` on success
or cancellation. `error_kind()` returns the exception's `kind()` when
`error()` is non-null; otherwise, it throws `framework_exception_t` with the
`invalid_operation` kind.


The same Spot's dispatch serialization and `yield()`'s allowed scope
are owned by
[Stage Wrapper §3](../../../03-spot-actor/07-stage-wrapper-on-spot.en.md) and
[Async Execution Policy](../../../01-execution/README.en.md).

---
<!-- framework-adapter-nav:bottom:start -->
[Spec table of contents](README.en.md) | [Previous: C++ System Structure](../01-system-structure.en.md) | [Next: C++ HTTP Hosting](../60-http-hosting.en.md)
<!-- framework-adapter-nav:bottom:end -->
