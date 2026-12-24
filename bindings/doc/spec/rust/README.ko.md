---
title: "Rust 바인딩 구현 청사진"
---

<!-- bindings-nav:start -->
[스펙 목록](../README.ko.md) | [이전: Go](../go/README.ko.md)
<!-- bindings-nav:end -->

# Rust 바인딩 구현 청사진

> **이 장이 정의하는 것** — Rust crate의 공개 형태와 `contracts`/`runtime`
> 소스 배치 규칙.

이 문서는 Rust crate 형태를 정의한다. 모든 공개 아이템을 빠짐없이 나열한
목록은 아니다. 구체적인 공개 계약 소스는 `bindings/rust/src/contracts/`이다.
`bindings/rust/src/lib.rs`는 의도된 공개 API를 re-export하는 crate projection이다.

`contracts` 소스 트리, private runtime 트리, public export projection, rustdoc, 테스트,
샘플, perf runner와 runtime은 `core/include/zlink.h` 기능을 Rust 관용 API로 투영한다.
이 문서는 각 공개 계약과 runtime helper의 소유 위치를 정의한다.

이 바인딩은 공통 바인딩 아키텍처 맵을 Rust 명명 규칙으로 따른다. `contracts`와
private `runtime` 모듈이 소스 소유권을 조직화하고, `lib.rs`가 어떤 모듈 경로를
공개 crate API로 만들지 결정한다.

| 절 | 다루는 내용 |
|---|---|
| [공개 계약 소스](#공개-계약-소스) | contracts/runtime/native 소스 위치와 문서 역할 |
| [저장소 레이아웃](#저장소-레이아웃) | 파일 단위 정책과 정렬된 디렉터리 트리 |
| [API 변경 워크플로](#api-변경-워크플로) | 신규 매핑·리팩터 절차, 제거해야 할 단축 경로 |
| [라이브러리 형태](#라이브러리-형태) | RAII 소유권, `Result`, Builder, `unsafe` 경계 |
| [계약 / 런타임 배치 규칙](#계약--런타임-배치-규칙) | 공개 선언과 private 헬퍼의 경계 |
| [계약 파일 레이아웃](#계약-파일-레이아웃) | `contracts/` 하위 카테고리별 파일 |
| [런타임 파일 레이아웃](#런타임-파일-레이아웃) | `runtime/` 하위 카테고리별 파일 |
| [생성 진입점](#생성-진입점) | crate root 생성자와 계약 메서드 목록 |
| [계약 카테고리 맵](#계약-카테고리-맵) | 카테고리 → 모듈 매핑 |
| [표준 인터페이스 규칙](#표준-인터페이스-규칙) | recv 시그니처, builder 시작 메서드, 이름 제약 |
| [Crate 레이아웃](#crate-레이아웃) | 공개 모듈 분류 |
| [Byte HWM과 Auto-HWM](#byte-hwm과-auto-hwm) | Rust `u64`와 Core byte HWM의 매핑 |
| [Receive flow state](#receive-flow-state) | receive-flow 상태 타입, setter와 monitor 표면 |
| [필수 능력 커버리지](#필수-능력-커버리지) | 정렬 완료 시 보장해야 할 사용자 대상 능력 |
| [Spot Get-Or-Create](#spot-get-or-create) | Framework 공개 계약 링크 |
| [Receive와 Subscribe 형태](#receive와-subscribe-형태) | 저장소 재사용, no-data 구분 |
| [에러 및 검증 정책](#에러-및-검증-정책) | FFI 경계 검증과 타입 기반 에러 |
| [성능 정책](#성능-정책) | hot path 제약 |
| [구현 체크리스트](#구현-체크리스트) | 정렬 선언 전 확인 항목과 필수 검증 명령 |
| [Actor와 Spot Route 결과](#actor와-spot-route-결과) | Framework 공개 계약 링크 |

## 공개 계약 소스

- 공개 계약 소스: `bindings/rust/src/contracts/`.
- Crate projection: `lib.rs`의 공개 re-export와 공개 모듈에 대한 rustdoc.
- 런타임 구현: `bindings/rust/src/runtime/` 아래 private 모듈.
- 네이티브 브릿지: `bindings/rust/src/runtime/native/` 아래 private 모듈, raw 핸들,
  콜백 trampoline, request progress 헬퍼, whole-message 배열 헬퍼.
- 구체적인 crate-private 리소스 저장소는 `bindings/rust/src/internal.rs`에 둔다.
  계약 파일은 이 저장소 타입을 참조할 수 있지만 runtime 리소스 타입을 직접 import하지
  않는다. FFI 선언과 native 호출은 계속 `runtime/` 아래에 둔다.
- 문서의 역할: 이 README는 형태와 의미 커버리지를 정의한다. 공개 crate export가
  정확한 멤버 목록을 소유한다. 각 공개 아이템은 여전히 공통 계약 카테고리 중
  하나에 매핑되어야 한다.

애플리케이션, perf, 샘플은 private 모듈이나 raw FFI 바인딩에 의존하지 않는다.

## 저장소 레이아웃

Rust 바인딩을 변경할 때 이 경로를 일관되게 사용한다.

- 공개 계약: `bindings/rust/src/contracts/`.
- Crate projection: `bindings/rust/src/lib.rs`.
- 런타임 구현: `bindings/rust/src/runtime/` 아래 private 모듈.
- crate-private 구체 저장소: `bindings/rust/src/internal.rs`.
- 네이티브 브릿지/아티팩트: `bindings/rust/src/runtime/native/`,
  `bindings/rust/native/`, `bindings/rust/include/` 아래 private 모듈.
- Codec 배포 범위: [공통 raw payload 정책](../README.ko.md#binding-raw-scope)을 따른다.
- 테스트: `bindings/rust/tests/`.
- 샘플: `bindings/rust/samples/`.
- Perf: `bindings/rust/perf/`.

`lib.rs`의 공개 re-export는 의도된 것이어야 한다. Rust 모듈 경로는 export되는
순간 공개 API의 일부가 된다. `contracts`와 `runtime` 소스 트리는 `lib.rs`가
명시적으로 모듈을 노출하지 않는 한 구현 조직일 뿐이다. `zlink::runtime`이나 raw
네이티브 브릿지 모듈을 노출하지 않는다.

다음 트리는 정렬된 구현 구조이다. 공개 struct, enum, trait, error, free function,
builder 계약은 `contracts/`에 속하며 `lib.rs`에서 의도적으로 re-export된다. FFI
바인딩, 네이티브 struct mirror, 콜백 trampoline, request progress 헬퍼,
marshalling, unsafe whole-message 배열 처리는 `runtime/` 아래 private으로 유지한다. crate-private
저장소 모듈에는 public wrapper가 소유해야 하는 구체 상태만 두며 FFI 표면을 선언하거나
호출하지 않는다.

파일 단위는 `../README.md`의 공통 정책을 따른다. 독립적인 공개 개념 하나 또는
긴밀한 operation/model 그룹당 파일 하나를 유지한다. 매우 작은 marker trait,
콜백 alias, enum 전용 모듈, pass-through 헬퍼 모듈은 공개 형태가 읽기 쉬워지는
경우 인접 계약 파일로 병합한다.

```text
bindings/rust/
+-- src/
|   +-- lib.rs
|   +-- internal.rs
|   +-- contracts/
|   |   +-- core/
|   |   |   +-- context.rs
|   |   |   +-- routing_id.rs
|   |   +-- messaging/
|   |   |   +-- message.rs
|   |   |   +-- received.rs
|   |   |   +-- topic_message.rs
|   |   |   +-- subscription_event.rs
|   |   +-- sockets/
|   |   |   +-- socket.rs
|   |   |   +-- pair_socket.rs
|   |   |   +-- dealer_socket.rs
|   |   |   +-- router_socket.rs
|   |   |   +-- pubsub_sockets.rs
|   |   |   +-- stream_socket.rs
|   |   |   +-- socket_options.rs
|   |   |   +-- socket_operations.rs
|   |   +-- eventing/
|   |   |   +-- monitor.rs
|   |   |   +-- poller.rs
|   |   +-- errors/
|   |   |   +-- errors.rs
|   |   |   +-- results.rs
|   +-- runtime/
|   |   +-- messaging/
|   |   |   +-- message.rs
|   |   |   +-- domain.rs
|   |   |   +-- request_progress.rs
|   |   +-- sockets/
|   |   |   +-- socket_base.rs
|   |   |   +-- pair_socket.rs
|   |   |   +-- dealer_socket.rs
|   |   |   +-- router_socket.rs
|   |   |   +-- pub_socket.rs
|   |   |   +-- sub_socket.rs
|   |   |   +-- xpub_socket.rs
|   |   |   +-- xsub_socket.rs
|   |   |   +-- stream_socket.rs
|   |   +-- eventing/
|   |   |   +-- poller.rs
|   |   |   +-- timer.rs
|   |   +-- errors/
|   |   |   +-- native_errors.rs
|   |   +-- native/
|   |   |   +-- native.rs
+-- tests/
+-- samples/
+-- perf/
+-- native/
+-- include/
```

공개 소비자 projection은 `lib.rs`이다. 테스트, 샘플, perf는 공개 crate projection을
사용한다. 어떤 아이템이 공개적으로 re-export되었다면, 리뷰어는 그것이 속한 공통
계약 카테고리를 지목할 수 있어야 한다. 모듈이 네이티브 호출이나 unsafe 불변량
유지를 위해서만 존재한다면 `runtime/` 아래 private으로 유지한다.

## API 변경 워크플로

새로운 core 능력을 매핑할 때.

1. 공개 동작을 소유할 공통 계약 카테고리를 선택한다.
2. 안전한 소유 모듈에 공개 타입, 메서드, 함수를 추가하고, crate root에 보여야 할
   경우 `lib.rs` re-export projection을 갱신한다.
3. 구체적인 공개 타입이나 메서드를 먼저 추가하고, 실제로 대체 가능한 동작이
   필요한 경우에만 trait를 추가한다.
4. `unsafe`, raw 핸들, 콜백 userdata, whole-message 배열 처리는 private 모듈 안에 유지한다.
5. 실패 가능한 작업은 typed error 정보를 담아 `Result`를 반환한다.
6. 공개 crate projection을 사용하는 테스트를 추가한다.
7. 샘플과 perf는 공개 API만 통해 갱신한다.
8. 사용 가능한 환경에서 포매팅과 clippy 스타일 검사를 실행한다.

기존 코드를 이 형태로 리팩터할 때.

1. 공개 동작 선언을 `src/contracts/<category>/`로 옮긴다.
2. 네이티브 기반 구현을 `src/runtime/<category>/`로 옮긴다.
3. unsafe FFI, 네이티브 로딩, raw 핸들, 콜백 trampoline은 `src/runtime/native/`
   아래에 유지한다.
4. 공개 코드의 직접적인 런타임 생성을 crate root 생성자 또는 계약 메서드로
   대체한다.
5. 런타임 모듈을 공개 API로 노출하는 호환 re-export를 제거한다.
6. deprecated wrapper, 중복된 operation-start 이름, 옛 명명 alias는 shim으로
   유지하지 않고 제거한다.
7. 테스트, 샘플, perf가 공개 crate export만 사용하도록 갱신한다.
8. rustdoc을 재생성/검토하여 private 구현 모듈이 공개 API로 나타나지 않도록
   한다.

리팩터는 아래 Rust 고유의 단축 경로가 제거되어야 비로소 완료된다.

- `contracts` 모듈은 `runtime`이나 `runtime::native`를 re-export하지 않는다.
- 공개 re-export barrel은 리소스 동작의 출처가 되지 않는다. 선언을 명명된 계약
  모듈과 런타임 구현 모듈로 분리한다.
- `lib.rs`는 계약 이름과 생성자를 export하며, 런타임 모듈을 export하지 않는다.
- 공개 rustdoc은 런타임 구현 모듈 경로를 공개 타입으로 노출하지 않는다.

## 라이브러리 형태

이 바인딩은 네이티브 런타임 위의 안전한 Rust crate처럼 느껴져야 한다.

- 공개 리소스 타입은 네이티브 lifetime을 소유하고 `Drop`을 통해 리소스를 해제한다.
- 실패 가능한 작업은 기본적으로 `Result<T, E>`의 `E`에 함수군별 구체 오류를 사용한다. Send 제출은
  `SubmitError`를 사용하며, 제출과 요청 완료 오류를 함께 전달하는 `RequestOp` terminal은 `ZlinkError`를
  사용한다.
- 메시지, routing id, received metadata, topic message, snapshot, option, enum,
  error 같은 구체값은 구체 타입으로 유지한다.
- Trait는 호출자에게 대체 가능한 동작이나 generic bound가 필요할 때만 사용한다.
  모든 구체 핸들마다 기본으로 trait를 정의하지 않는다.
- Raw multipart send, publish, request, reply에는 builder가 필요하며, 이를 통해 native 상태를 숨긴다.
- `unsafe`와 raw FFI는 private 모듈로 한정한다.

### Safe FFI RAII Wrapper 배치

네이티브 기반 Rust 리소스는 Rust에서 일반적인 safe FFI RAII wrapper 패턴을
사용한다. 공개 `struct` 핸들이 네이티브 lifetime을 소유하고, 공개 inherent
`impl` 메서드가 안전한 Rust 작업을 노출하며, `Drop`이 네이티브 리소스를 해제한다.

공개 inherent `impl` 표면은 대응하는 `contracts/` 소유 파일에 둔다. 메서드 본문이
즉시 런타임 헬퍼로 위임하더라도 공개 메서드 목록은 계약 파일에서 읽을 수 있어야
한다. 런타임 모듈은 C API 호출, `unsafe` 블록, raw 핸들, downcast, errno 매핑,
네이티브 struct 변환을 `pub(crate)` 헬퍼 함수 뒤에 숨긴다. 공개 리소스의 공개
메서드를 런타임 모듈에서만 발견할 수 있는 상태로 두지 않는다.

Trait는 호출자에게 대체 가능한 동작이나 generic bound가 필요할 때만 사용한다.
네이티브 기반 핸들을 인터페이스처럼 보이게 하려고 trait를 만들지 않는다. 구현체가
하나인 C 핸들 wrapper는 `contracts/`의 `pub struct`와 공개 inherent 메서드,
`runtime/`의 private 헬퍼 조합을 우선한다.

## 계약 / 런타임 배치 규칙

- 공개 struct, enum, trait, error, builder 계약은 매칭되는 `contracts/`
  카테고리에 속하며, 공개일 경우 `lib.rs`에서 re-export된다.
- 공개 free function, 연관 헬퍼 함수, convenience 메서드, builder 헬퍼 메서드는
  호출자가 직접 사용할 수 있을 때 공개 모듈에 속한다.
- 네이티브 기반 공개 리소스의 공개 inherent `impl` 블록은 계약 소유 파일에 둔다.
  본문은 얇게 `pub(crate)` 런타임 헬퍼로 위임할 수 있다.
- 런타임 핸들 소유자, request pump, 콜백 adapter, whole-message 배열 헬퍼는 private
  또는 `pub(crate)`로 유지한다.
- FFI 바인딩, raw 포인터, 네이티브 struct mirror, marshalling 헬퍼, 플랫폼
  로딩 코드는 private FFI/런타임 소유자 안에 유지한다.
- `lib.rs`와 공개 rustdoc 모듈은 계약 카테고리를 projection하며, 런타임 모듈을
  노출하지 않는다.
- 런타임 구체 타입은 crate root 생성자 또는 계약 메서드 뒤에 있는 생성 대상이다.
  `lib.rs`는 그러한 생성자를 연결하기 위해서만 런타임 모듈을 import할 수 있으며,
  공개 시그니처는 계약 이름을 사용한다.

## 계약 파일 레이아웃

계약 소스는 [.NET 바인딩 청사진](../dotnet/README.ko.md)과 같은 분류를 Rust 명명 규칙으로 가진다.
동일한 개념적 파일 그룹화를 유지하여, 다른 바인딩을 아는 개발자가 Rust에서도 같은
공개 개념을 빠르게 찾을 수 있도록 한다.

- `core/`: `context.rs`, `routing_id.rs`, 그리고 core option/value 파일들.
- `messaging/`: `message.rs`, `received.rs`, `topic_message.rs`,
  `subscription_event.rs`, 공통 operation payload 타입.
- `sockets/`: socket 타입/trait, socket option 타입, send/request/reply builder
  계약, stream packet 값과 socket flag.
- `eventing/`: monitor, monitor event/status, poller, poll event, timer 계약.
- `errors/`: 공개 error 타입, result 도메인, error-code 매핑.

공개 리소스 동작을 위한 단일 통합 `models.rs`나 런타임 export barrel은 피한다.
의미를 부여하는 계약과 함께 묶일 수 있는 작은 DTO 형 struct와 enum은 그룹화할 수
있지만, 네이티브 기반 리소스와 operation builder는 이름이 부여된 계약 파일이
필요하다.

## 런타임 파일 레이아웃

런타임 소스는 동일한 개념적 카테고리를 미러링하지만 구현만 포함한다.

- `core/`: context 구현과 context option 헬퍼.
- `messaging/`: 메시지 materialization, request progress, request 실행,
  네이티브 버퍼 변환 헬퍼.
- `sockets/`: socket base 타입, socket kernel, 모든 socket family의 socket 구현,
  콜백 adapter, operation 구현 타입.
- `eventing/`: poller/timer/monitor 구현과 event materialization 헬퍼.
- `errors/`: 네이티브 에러 변환과 검증 헬퍼.
- `native/`: FFI 바인딩, 네이티브 로딩, raw 핸들, unsafe 경계 코드.

런타임 모듈은 계약 타입을 import할 수 있지만, 계약 모듈은 런타임 모듈을 import하지
않는다. Crate root는 생성자에서 런타임 구현을 인스턴스화할 수 있지만, 런타임
구현 모듈이 아닌 계약 이름을 export한다.

## 생성 진입점

공개 생성은 crate root 생성자와 공개 계약 메서드를 통해 제공된다.

- `Context::new(...)`는 네이티브 기반 context 구현을 생성한다.
- `Context::create_pair_socket()`, `create_dealer_socket()`,
  `create_router_socket()`, `create_pub_socket()`, `create_sub_socket()`,
  `create_xpub_socket()`, `create_xsub_socket()`, `create_stream_socket()`은
  네이티브 기반 socket 구현을 생성한다.
공개 Spot과 Actor 생성 및 service 소유 timer는 [Framework API](../../../../framework/doc/framework/common/spec/server/00-foundation/06-framework-api.ko.md)가 규정한다. 이 binding spec은 Core raw socket, monitor, poller, 일반 timer의 생성을 정의한다.
- `Poller::new(...)`, `Timer::new(...)`는 eventing 리소스를 생성한다.
- `Poller`는 `add_monitor(&self, monitor: &SocketMonitor, events: i16, slot: usize) -> Result<(), ConfigError>`,
  `modify_monitor(&self, monitor: &SocketMonitor, events: i16) -> Result<(), ConfigError>`,
  `remove_monitor(&self, monitor: &SocketMonitor) -> Result<(), ConfigError>`로 socket monitor를 source로
  받는다(공통 spec "`Poller`의 monitor source"). `SocketMonitor`는 socket 전용 sealed `Pollable`을 구현하지
  않는다(`proxy` 인자 계약 보호). monitor mask의 결과는 공통 spec "`Poller`의 monitor source"를 따른다.
  ready 뒤 `recv_with_flags(RecvFlags::DONT_WAIT)`로
  drain하며 `PollEvent`는 `PollSourceKind::Socket`으로 보고한다.
- `AtomicCounter::new()`, `Stopwatch::start()`, `Thread::start(...)`는 호출자가
  소유하는 유틸리티 리소스를 생성한다.
- Version, capability 조회, strerror, proxy, sleep, multipart cleanup 헬퍼는 공개
  crate 함수이다. 이들 함수 뒤의 FFI 호출은 private으로 유지된다.

## 계약 카테고리 맵

이 카테고리들은 `bindings/rust/src/contracts/` 아래 소문자 모듈에 매핑되며,
공개 crate 아이템과 re-export의 리뷰 소유권 맵이다.

- `core/`: context, context option, routing id, version/capability 조회 헬퍼, 유틸리티
  계약.
- `messaging/`: message, received metadata, topic message, subscription event,
  stream packet 데이터, builder payload 헬퍼.
- `sockets/`: socket 동작, socket family, typed option, request/reply,
  publish/subscribe 표면.
- `eventing/`: monitor, monitor status/event, poller, poll event, timer, 공개
  poll 헬퍼.
- `errors/`: typed error/result 도메인.
- Enum, flag, result 타입은 그 의미를 정의하는 카테고리에 둔다. 구문으로 선언을
  묶기 위해 `enums` 모듈을 만들지 않는다.

## 표준 인터페이스 규칙

- 데이터 플레인 `recv`, routed recv, `subscribe`, subscription-event receive는
  호출자가 제공한 `&mut Received`, `&mut TopicMessage`, 또는
  `&mut SubscriptionEvent` 값을 채우고 `Result<bool, RecvError>`를 반환한다.
- Raw send, routed send, publish, request, reply는 typestate builder를 반환한다.
- Builder의 start 메서드는 대상 identity, topic, routing ID 또는
  `ReplyToken`만 받는다. Payload, request timeout과 terminal 선택은 builder의
  상태 또는 단계이다.
- Operation 시작 메서드와 동일한 이름의 단일 payload 단축 메서드를 추가하지
  않는다. `send(message)`, `send(routing_id, message)`,
  `publish(topic, message)`는 공개 계약 멤버가 아니다. 호출자는
  `send(...).message(message).submit()`을 사용한다.
- Multipart payload는 반복된 `message(...)` 호출로 누적된다. `messages(...)`
  편의 메서드는 동일한 builder 계약에 위임하고 공개 crate 표면에 선언될 때만
  허용된다.
- Dealer 소켓은 `request_frame(...)`이나 `reply(request_token, parts)` 같은
  프로토콜 envelope 헬퍼를 노출하지 않는다. Dealer는 `request()`로 요청을 시작할
  수는 있지만, API 수준의 peer routing id가 없으므로 임의의 token에 대해 답신할
  수 없다.
- Message payload 팩토리는 실패 가능한 from-source 계약을 사용한다.
  `Message::try_from(...)`과 `TryFrom` 구현이다. `copy_from` 같은 copy 전용
  이름은 공개 계약의 일부가 아니다.
- Routing id 생성은 표준 `From` 구현을 사용한다. `from_bytes`,
  `from_string`, `from_u32`, `from_uuid_bytes` 같은 public helper는 공개 계약의
  일부가 아니다. hex 디코딩은 `from_hex` / `try_from_hex`를 유지할 수 있다.
- `send_no_wait`, `publish_with_flags`, `request_async` 같은 operation-start
  메서드 패밀리를 추가하지 않는다. 하나의 operation 이름을 유지하고 변형은
  builder가 흡수하게 한다. async 표면도 operation 시작점 이름을 늘리지 않고
  builder의 `submit()` terminator로 표현한다. Rust에서 `async`는 keyword이므로
  terminator 이름으로 사용하지 않는다.

  ```rust
  dealer.send().message(message).submit()?.admitted.await?;
  let reply = dealer.request().message(request).submit()?.reply.await?;
  ```

  HWM-managed **send**(PAIR `send()`, STREAM `send(target)`, `Received::send()`,
  DEALER/ROUTER send)는 비동기 `submit()`과 동기 `submit_sync()`를 제공한다.
  Request도 `submit()`과 `submit_sync()`를 제공하고 reply timeout을 builder에 둔다. **publish**는
  이 분류에 포함되지 않으며 동기 `submit() -> Result<(), SubmitError>`가
  terminal이다(lossy PUB 의미론, `ZLINK_PUB_OPT_NODROP`에서는 즉시
  `Backpressured` 오류).
- Send Future는 Core `DONTWAIT` completion을 socket-local owner가 drain할 때 진행한다.
  `submit_sync()`는 Core `NONE` admission을 사용한다. 제출이 받아들여진 뒤의 Future drop은 waiter만 detach하며 late
  completion은 completion operation state와 native payload를 정리한다.
- PUB/XPUB `publish`와 ROUTER reply는 별도의 동기
  operation 계약을 유지한다. Raw ROUTER/`Received` reply의 terminal은
  `ReplyOp<Ready>::submit() -> Result<(), SubmitError>`인 one-shot이다. Native reply를
  한 번 호출해 terminal reply 또는 error reply를 제출한다. DEALER peer에는 Application
  [HWM](../../../../core/doc/spec/core/glossary.ko.md#hwm)(queue의 byte 보관량을 제한하는 기준)·PAUSED와 `SNDTIMEO`를 적용하여 `BACKPRESSURED`가 될 수 있고, ROUTER peer에는 HWM 없는
  Completion connection을 사용한다. `NOT_CONNECTED`, `TERMINATED`, `INVALID_ARGUMENT`와 그 밖의
  submit 실패는 즉시 `Err(SubmitError)`로 반환한다.

## Crate 레이아웃

Crate는 명확한 공개 모듈 또는 re-export를 노출해야 한다.

- Core: context, option, version/capability 조회 헬퍼, 유틸리티.
- Messaging: message, routing id, received metadata, topic message,
  subscription event, stream packet 데이터.
- Sockets: pair, dealer, router, pub, sub, xpub, xsub, stream, typed option,
  request/reply, publish/subscribe, stream packet API.
- Eventing: monitor, monitor status/event, poller, poll event, timer.
- Error: core 의미를 보존하는 typed error/result 도메인.

공개 crate는 자주 쓰이는 타입을 crate root에서 re-export할 수 있지만, private
FFI 모듈은 private으로 유지한다.

## Byte HWM과 Auto-HWM

HWM의 계산과 queue admission은 Core가 담당한다.
`CommonSocketOptions::set_send_high_water_mark(u64)`와
`set_receive_high_water_mark(u64)`는 byte 값을 손실 없이 Core의 8-byte option으로
전달한다. Getter도 Core의 전체 `uint64_t` 범위를 `u64`로 반환한다. 값 `0`은
무제한이다.

Context option은 byte 단위 Core memory limit·budget과 profile을 Core에 그대로 전달한다.
계산·수동 override·admission은 [Core HWM 계산·admission](../README.ko.md#hwm-계산과-admission)을 따른다.
Context는 `core_hwm_budget_snapshot()`과 `reset_core_hwm_budget_metrics()`를 제공한다.
명시 입력이 Core가 감지한 finite hard limit보다
크면 `EINVAL`에 대응하는 기존 config error를 그대로 전달하고 clamp하지 않는다.

Core 제출 결과는 [공통 결과 투영](../README.ko.md#submit-result-projection)에 따라
Rust `Result`로 전달한다.
`SocketMonitorOpenOptions::monitor_hwm_bytes`는
`SocketMonitor::open_with_options`를 통해 정확한 `u64` byte 값으로 전달된다. `0`은
Core monitor 기본값을 선택하고, 양수는 변환 없이 전달한다. Message-count alias나
변환은 없다. `MonitorStatus`의 planned, applied,
deferred HWM과 in-flight 사용량은 `u64` byte다. Pending message count는 표시용
진단이고 `snd_pending_bytes`와 `rcv_pending_bytes`는 별도 `u64` byte 값이다.
slot·message-unit·size-cap·connection-bucket property는 제공하지 않는다.

Core budget snapshot은 ABI version/size, configured/resolved memory limit,
configured/effective budget, planned/applied/manual-reserved HWM, Core queue/application/current/
peak/provisional accounted byte, completion current/peak/pending과 total messaging byte,
monitor/instance aggregate, application/completion queue count,
`outstanding_application_lease_count`, `retired_queue_count`, `deferred_origin_credit_bytes`,
oversize·blocked·aggregate flag, `budget_generation`과 `measurement_epoch`을 `u64`/boolean으로
제공한다. `application_accounted_bytes`와 위 세 owner-lifecycle 필드는 ABI 예약 필드이며
항상 `0`이다. Reset은 current·pending·queue count를 유지하고 두 peak를 current로
재기준화하며 epoch counter를 0으로 만든 뒤 `measurement_epoch`을 증가시킨다. ABI
version/size 불일치는 unsupported error다.

## Receive flow state

`ReceiveFlowState` enum은 `Running = 0`, `Paused = 1`을 제공한다.
Socket의 공통 option facade에 있는
`CommonSocketOptions::set_receive_flow_state(&self, value: ReceiveFlowState) -> Result<(), ConfigError>`는
성공 시 `Ok(())`, 실패 시 `Err(ConfigError)`를 반환한다. `ConfigResult`는 native errno에서
변환하며 `ENOTSUP`은 `NotSupported`, `EINVAL`은 `InvalidArgument`다.
상태·결과·monitor 투영은 [공통 receive-flow 계약](../README.ko.md#receive-flow-projection)을 따른다.

## 필수 능력 커버리지

공개 crate는 바인딩이 공통 .NET 기준 정책에 정렬되었을 때 다음 안정된 사용자
대상 능력을 커버해야 한다.

- Context lifecycle, option, shutdown, auto-HWM 재계산, version, capability 조회,
  strerror.
- Message ownership, multipart payload, routing id, received metadata, topic
  message, subscription event, pull 수신에 사용하는 `StreamPacket` 값.
- 모든 socket family와 그 typed option. `SubSocket::subscription_at(index)`와
  `XSubSocket::subscription_at(index)`는 해당 인덱스의 subscription filter와
  pattern 여부를 반환한다. 해당 인덱스가 없으면 `Ok(None)`을 반환한다. 조회 규칙은 [공통 Subscription 조회](../README.ko.md#subscription-조회)를 따른다.
- Monitor, poller, timer, readiness 의미.

Rust 이름과 ownership 모델은 C와 다를 수 있지만, 동작은 core 능력의 의미와
일치해야 한다.

### 소켓별 능력

소켓별 공통 계약은 [Socket Capability Matrix](../README.ko.md#socket-capability-matrix)를 따른다.

| 소켓 | 제출 | 수신 |
|---|---|---|
| PAIR | `send` | `recv` |
| DEALER | `send`, `request` | `recv` |
| ROUTER | `send(routing_id)`, `request`, `reply` | `recv` |
| PUB | `publish` | — |
| SUB | — | `subscribe` |
| XPUB | `publish` | `receive_subscription_event` |
| XSUB | — | `subscribe` |
| STREAM | `send(routing_id)` | `recv`, `recv_packet` |

모든 raw 소켓은 `bind`와 `unbind`로 endpoint를 열고 닫으며, `disconnect_rid`로 routing ID에 해당하는 peer
연결을 끊는다. STREAM을 제외한 소켓은 `connect`로 outbound 연결을 등록하고 `disconnect`로 해제한다.

`set_tls_server(&self, cert: &str, key: &str, require_client_cert: bool) -> Result<(), ConfigError>`는 bind
전에 인증서·키와 client 인증 요구를 설정한다.
`set_tls_client(&self, ca_cert: &str, hostname: &str, trust_system: bool) -> Result<(), ConfigError>`는
connect 전에 CA·서버 이름과 시스템 CA 사용 여부를 설정한다. 두 메서드는 모든 raw 소켓에 공통이다.

연결 메서드는 `Result<(), E>`를 반환한다. `bind`는 `BindError`, 나머지는 `ConnectError`를 사용한다.
Endpoint 인자는 `&str`이며 `disconnect_rid`는 `&RoutingId`를 받는다. SUB·XSUB는 `set_subscription`과
`unset_subscription`으로 filter를 설정·해제한다.

`common_options()`는 모든 소켓에 공통이다. `router_options()`, `dealer_options()`, `stream_options()`는
해당 소켓에, `pub_options()`는 PUB·XPUB에, `sub_options()`는 SUB·XSUB에 적용한다.

### 소켓 readiness snapshot

`RouterSocket::routes_snapshot(&self) -> Result<Vec<RouterRoute>, ConfigError>`는 Core가 선택한 route를
routing ID마다 한 행으로 반환한다. `RouterRoute`는 `routing_id`, `route_generation`을 제공한다. Route
generation은 0이 아닌 opaque token이며 동등성만 비교한다. `POLLROUTE`는 선택 route 변경을 알린다.

연결 시도 snapshot은 outbound 연결 등록마다 한 행을 반환한다. 표면은 STREAM을 제외한 raw 소켓의
`connection_attempts_snapshot(&self) -> Result<Vec<ConnectionAttempt>, ConfigError>`과 Poller의
`POLLCONNECT`다. `ConnectionAttempt`는 `endpoint`, `intent_id`, `revision`, `last_failure_id`, `state`,
`last_failure`를 담는다. `ConnectionFailure`의 필드는 `kind`, `stage`, `normalized_errno`,
`disconnect_reason`다. 상태, 실패 원인, 단계는 각각 닫힌 `ConnectionAttemptState`, `ConnectionFailureKind`,
`ConnectionFailureStage` enum으로 Core 값을 보존한다.

`endpoint`는 UTF-8 endpoint를 담은 `String`이며, `last_failure`는 복구 뒤에도 최근
실패를 보존하는 `ConnectionFailure`다. `normalized_errno` (`i32`)와 `disconnect_reason` (`u32`)은
진단값이다.

`intent_id`와 `revision`은 0이 아닌 `u64` opaque token이다. `last_failure_id`는 같은 타입이며
실패 이력이 없을 때 0이다. 토큰은 동등성만 비교한다. 연결 실패는 snapshot 행에 담고 조회 자체의
실패만 `ConfigError`로 전달한다. 바인딩은 monitor 이력이나 timer polling으로 연결 결과를 추정하지 않는다.

성공한 snapshot은 반영한 변경의 readiness를 해제한다. Snapshot 종류마다 소켓당 observer를 하나 둔다.
[공통 snapshot 계약](../README.ko.md#socket-readiness-snapshots)이 두 readiness의 의미를 정한다.

## Spot Get-Or-Create

공개 Spot `GetOrCreate`의 입력·결과와 owner는
[Framework API](../../../../framework/doc/framework/common/spec/server/00-foundation/06-framework-api.ko.md#17-creategetorcreate-결과와-relocation-policy)를 따른다.

## Receive와 Subscribe 형태

- 데이터 플레인 receive와 subscribe API는 재사용 가능한 호출자 소유 결과
  저장소를 사용한다.
- `Received`와 `TopicMessage`는 part와 metadata를 소유하고 재사용, consuming accessor 또는
  `Drop`으로 수명을 관리한다. 일반 typed receive는 ROUTER routing ID와 `ReplyToken`,
  SUB topic/routing ID metadata를 보존한다.
  수신 회계와 결과 수명의 경계는 [공통 수신 ownership 계약](../README.ko.md#receive-ownership)을 따른다.
- non-blocking no-data는 hard receive 실패와 구별된다.
- 반환된 메시지 데이터는 명확한 ownership과 lifetime을 가진다. borrowed 데이터는
  네이티브 owner보다 오래 살아남지 않는다.

[공통 MonitorStatus 계약](../README.ko.md#monitorstatus)에 따라 `MonitorStatus`는 Core ABI v4를 반영한다.
`abi_version`와 `struct_size`는 반환된 layout을 확인하는 진단값이다. `MonitorEvent`의 `event`, `value`,
`routing_id`, `local_addr`, `remote_addr`, `connection_id`, `transport_lane`, `flags`는
[공통 MonitorEvent 계약](../README.ko.md#monitorevent)의 필드 의미와 native layout을 따른다.

## 에러 및 검증 정책

함수군별 오류는 [공통 오류 코드 표](../README.ko.md#error-code-표)의 66개 non-OK 코드를 보존한다.

- 네이티브 고정 크기 id와 문자열은 FFI 경계를 넘기 전에 검증한다.
- routing id, endpoint, channel 이름, topic을 조용히 자르지 않는다.
- 함수군별 오류 타입은 `SubmitError`, `RequestError`, `RecvError`, `HandlerError`, `CloseError`,
  `BindError`, `ConnectError`, `ConfigError`다.
- 공개 에러는 문자열 파싱이 아니라 Rust 타입으로 검사할 수 있어야 한다.

## 성능 정책

- Hot path는 피할 수 있는 dynamic dispatch, 피할 수 있는 할당, 피할 수 있는
  바이트 복사, 숨겨진 sleep, busy wait, 광범위한 lock, thread join을 사용하지
  않는다.
- FFI 브릿지 코드는 Core whole-message 수신 함수가 한 번의 호출로 채운 배열에서 공개 Rust 값을
  materialize해야 한다.
- 핸들 단위로 progress를 공유할 수 있을 때 요청마다 thread나 timer를 하나씩
  두지 않는다.
- Perf, 샘플, 테스트는 공개 crate API만 사용한다.

## 구현 체크리스트

- 공개 export는 의도된 것이며 문서화되어 있다.
- Raw FFI와 unsafe 상태는 공개 API를 통해 누출되지 않는다.
- 리소스 ownership은 Rust 타입과 `Drop`으로 강제된다.
- Trait는 실제 추상화 지점에서만 사용된다.
- 공개 free function과 builder convenience 메서드는 런타임 헬퍼가 아니라 공개
  crate 모듈에 선언된다.
- Receive/subscription 의미는 공통 바인딩 정책과 일치한다.
- Perf 의미는 `bindings/c/perf`와 일치한다.
- `src/contracts`는 `src/runtime`에 대한 import 또는 export 의존성을 갖지
  않는다.
- `lib.rs`는 생성자 연결을 위해서만 런타임 모듈을 import하며, 런타임 모듈이나
  런타임 구현 타입 이름을 export하지 않는다.
- 테스트, 샘플, perf는 private 런타임 import를 사용하지 않는다.
- 네이티브 기반 리소스는 crate root 생성자 또는 계약 메서드를 통해 생성되며,
  공개 계약 타입으로 타이핑된다.
- 호환을 위해서만 유지되는 옛 alias, 중복된 operation-start 이름, deprecated
  wrapper는 남기지 않는다.

Rust 리팩터 이후 필수 검증. `bindings/rust/`에서 다음 명령을 실행한다.

- `cargo fmt --all --check`를 실행한다.
- `cargo test --workspace --all-targets`를 실행한다.
- clippy를 사용할 수 있을 때
  `cargo clippy --workspace --all-targets -- -D warnings`를 실행한다.
- `./tests/run_tests.sh`를 실행한다.
- 공개 예제나 생성 경로가 변경되었을 때 `./samples/run_samples.sh`를 실행한다.
- Hot path, receive, send, request, poller 또는 timer 동작이
  변경되었을 때 smoke gate로 `./perf/run_benchmarks.sh`와
  `./perf/run_benchmarks_multi.sh`를 실행한다.
- rustdoc/공개 re-export를 검사하여, crate export가 런타임 구현 모듈이 아닌
  계약 타입을 노출하는지 확인한다.
- `src/contracts`, `tests`, `samples`, `perf`에서 `crate::runtime`,
  `runtime::native`, raw FFI 모듈, 또는 생성된 private 파일로부터의 import를
  검색한다. `src/lib.rs`는 별도로 확인하여, 런타임 import가 생성자 연결에만
  쓰이고 공개 시그니처에 나타나지 않는지 확인한다.

## Actor와 Spot Route 결과

공개 Spot/Actor 형태는 [Framework API](../../../../framework/doc/framework/common/spec/server/00-foundation/06-framework-api.ko.md).

## Pull completion 공개 계약

Rust package 정보는 [배포 metadata](../../../rust/Cargo.toml)를, Core ABI 버전은 [Core release metadata](../../../../VERSION)를 따른다.

Rust는 blocking `Result`를 반환하는 `submit_sync()`와 결과 객체(`Result<SendSubmission>`/`Result<RequestSubmission>`: `result`와 boxed `admitted` future, request는 `reply` future)를 돌려주는 `submit()`을 제공한다.
완료 대기 객체의 수명 종료는 Future drop 또는 executor task abort로 표현한다. **Rust에서 취소는 Future를 버리는 것이다.** Request는 `admitted`와 `reply`를 모두 버린 것이 취소이며, 하나만 버리면 요청은 계속된다. `admitted`를 버리고 `reply`만 기다리면 재제출은 `reply`가 이어서 하고, `reply`만 버리면 `admitted`가 이어서 한다. 이어받은 Future도 poll해야 진행한다. SEND는 `admitted`를 버린 것이 취소다. 재제출을 기다리는 operation을 취소하면 전송도 거둔다([비동기 실행 모델 §6](../async-execution-model.ko.md#6-caller-wait-cancellation)).

Native completion ID·`user_context`·raw drain은 public API에 노출하지 않는다.
제출 결과는 [공통 결과 투영](../README.ko.md#submit-result-projection)을, 완료 합류·수명과
`POLLCOMPLETION`의 진행 조건은 [비동기 실행 모델](../async-execution-model.ko.md)을 따른다.

`ReplyToken`은 ROUTER wrapper가 만든 `Arc<RouterOwnerTag>`와 opaque value를 함께 보유한다.
`pub(crate) fn from_native(owner, value)`만 token을 만들며 equality·hash와 reply owner 검증은
owner tag identity와 value를 사용한다. `StreamPacket`은 reusable output이지만 `close(self)`는
consuming terminal이다.
Token은 `Default`, raw numeric conversion, ordering, serialization과 close를 제공하지 않는다.
같은 output의 concurrent recv는 invalid-state다. Message reference는 다음 recv 진입이나 output
drop 전까지만 유효하다. `set_recv_mode`는 첫 bind/connect 전에 `Raw`·`Packet`만 받고
`Unspecified`를 거부한다.

### Public interface

```rust
#[derive(Clone)]
pub struct ReplyToken {
    owner: Arc<RouterOwnerTag>,
    value: u64,
}

impl PartialEq for ReplyToken { /* Arc::ptr_eq(owner) + value */ }
impl Eq for ReplyToken {}
impl std::hash::Hash for ReplyToken { /* owner tag address + value */ }

impl std::fmt::Debug for ReplyToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplyToken")
    }
}

// impl Trait 필드는 안정 Rust에서 불가하므로 boxed future로 시작한다.
pub struct SendSubmission {
    pub result: SubmitResult,   // OK | BACKPRESSURED, 제출 시점 스냅샷
    pub admitted: Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send>>,
}

pub struct RequestSubmission {
    pub result: SubmitResult,
    pub admitted: Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send>>,
    pub reply: Pin<Box<dyn Future<Output = Result<Vec<Message>, ZlinkError>> + Send>>,
}

// target marker는 크기 0이고 공개 생성자가 없다. SendTarget은 sealed trait이라 외부에서
// 구현할 수 없다. target 유무는 이 trait 하나로만 판정한다.
pub struct Untargeted { /* private */ }
pub struct Targeted { /* private */ }
pub trait SendTarget: sealed::Sealed {}
impl SendTarget for Untargeted {}
impl SendTarget for Targeted {}

pub struct SendOp<State, Target: SendTarget = Untargeted> { /* private */ }

impl<Target: SendTarget> SendOp<Ready, Target> {
    pub fn submit(self) -> Result<SendSubmission, SubmitError>;
    pub fn submit_sync(self) -> Result<(), SubmitError>;
}

impl RequestOp<Ready> {
    pub fn timeout(self, timeout: Duration) -> Self;
    pub fn submit(self) -> Result<RequestSubmission, ZlinkError>;
    pub fn submit_sync(self) -> Result<Vec<Message>, ZlinkError>;
}

impl Received {
    pub fn reply_token(&self) -> Option<ReplyToken>;
}

impl ReplyOp<Ready> {
    pub fn submit(self) -> Result<(), SubmitError>;
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamRecvMode {
    Unspecified = 0,
    Raw = 1,
    Packet = 2,
}

pub struct StreamPacket {
    routing_id: Option<RoutingId>,
    header: Option<Message>,
    body: Option<Message>,
}

impl Default for StreamPacket {
    fn default() -> Self;
}

impl StreamPacket {
    pub fn empty() -> Self;
    pub fn is_empty(&self) -> bool;
    pub fn routing_id(&self) -> Option<&RoutingId>;
    pub fn header(&self) -> Option<&Message>;
    pub fn body(&self) -> Option<&Message>;
    pub fn close(self) -> Result<(), CloseError>;
}

impl StreamSocket {
    pub fn recv_packet(
        &self, out: &mut StreamPacket, flags: RecvFlags,
    ) -> Result<bool, RecvError>;
}

impl StreamSocketOptions<'_> {
    pub fn recv_mode(&self) -> Result<StreamRecvMode, ConfigError>;
    pub fn set_recv_mode(
        &self, mode: StreamRecvMode,
    ) -> Result<(), ConfigError>;
}
```

Operation 시작 signature는 PAIR `send(&self) -> SendOp<Empty>`, DEALER
`send(&self) -> SendOp<Empty>`·`request(&self) -> RequestOp<Empty>`, ROUTER
`send(&self, &RoutingId) -> SendOp<Empty, Targeted>`·
`request(&self, &RoutingId) -> RequestOp<Empty>`·
`reply(&self, &RoutingId, ReplyToken) -> ReplyOp<Empty>`, STREAM
`send(&self, &RoutingId) -> SendOp<Empty, Targeted>`다. Send factory는 target을 builder에 capture한다.
`Received::send()`는 source target을 capture한 `SendOp<Empty, Targeted>`, `Received::reply()`는 source RID와
token을 capture한 `ReplyOp<Empty>`를 반환한다.

Public Rust surface에는 `RoutedSendOp`, send `.timeout(Duration)`, `RequestCallbackOp`·
`on_reply()`, `ReplyOp::flags()`, STREAM callback, `SocketMonitor::on_event()`·
`ignore_handler()`·`snapshot()`, `Timer::on_fire()`, pair/generation member가 없다.

Monitor는 `recv()`·`recv_with_flags(RecvFlags)`·`status()`·`close(&mut self)`를 제공한다.
Monitor DONTWAIT no-data는 `Ok(None)`이다. Timer는 `start(&self, u64, u64)`·`stop(&self)`·
`recv() -> Result<Option<u64>, RecvError>`를 제공하고 `Drop`이 lifecycle을 정리한다. Native header
mirror의 pending option은 `ZLINK_OPT_PENDING_MAX_MSGS`와 `ZLINK_OPT_PENDING_MAX_BYTES`다.
Monitor event의 `connection_id`는 진단과 correlation에만 사용하며 send·reply target이나
reconnect fence로 사용하지 않는다.
Pending native option은 public high-level option method를 추가하지 않는다.

## 구현 및 contract test 검증 요구

Public Rust interface, `Result`·Future와 poller event만으로 다음을 확인한다. 각 항목은 contract
test 하나로 이어진다.

**Operation과 완료**

- target 없는 send factory(PAIR·DEALER)는 `SendOp<Empty>`를, target을 받는 send factory(ROUTER·STREAM·
  `Received::send()`)는 `SendOp<Empty, Targeted>`를 반환하고 send/request는 §Public interface의
  flag 없는 Future·sync terminal만 제공한다.
- 완료·cancellation·poller의 공통 관측은
  [실행 모델 검증 요구](../async-execution-model.ko.md#7-구현-및-contract-test-검증-요구)를 따른다.
- Raw reply를 DEALER peer로 제출해 HWM·PAUSED 대기가 만료하면
  `BACKPRESSURED` code를 가진 `Err(SubmitError)`가 관찰되고, ROUTER peer로 제출하면 Completion
  connection의 HWM-free 결과가 유지된다.

**ReplyToken과 STREAM**

- Token은 `Clone`이지만 `Copy`·`Default`·raw 숫자 변환을 제공하지 않고 `Debug`가 raw 값을
  노출하지 않는다.
- ROUTER wrapper move 뒤 owner tag identity가 유지되며 close·recreate 뒤 stale token의 reply는
  native 호출 전에 실패한다.
- `recv_packet()`은 성공 뒤 output을 채우고 no-data·오류 때 empty로 유지하며, consuming
  `close(self)`와 `Drop`이 payload를 중복 해제하지 않는다.

**Pull eventing**

- Monitor·timer recv는 `Ok(None)`으로 no-data를 구분하고 callback 없이 event와 fire count를
  관찰한다.
