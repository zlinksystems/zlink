---
title: "C 바인딩 구현 청사진"
---

<!-- bindings-nav:start -->
[스펙 목록](../README.ko.md) | [이전: Async & Coroutine Policy](../async-coroutine-policy.ko.md) | [다음: .NET](../dotnet/README.ko.md)
<!-- bindings-nav:end -->

# C 바인딩 구현 청사진

> **이 장이 정의하는 것** — C 바인딩이 `core/include/zlink.h` ABI 위에서
> 갖춰야 할 형태와 리뷰 규칙.

이 문서는 C 바인딩이 갖춰야 할 형태를 정의한다. 모든 공개 함수 시그니처를
다시 복제하지 않는다. 구체적인 공개 API 계약은 `core/include/zlink.h`이다.

C에서는 네이티브 ABI 자체가 바인딩 계약이다. `bindings/c`는 코어 C API 위에
두 번째 계약/런타임 계층을 추가하지 않는다. 공개 헤더, 네이티브 라이브러리
동작, 테스트, 샘플, 패키징, perf 러너가 이 문서와 `core/include/zlink.h`의
규칙에 일치할 때 C 구현이 정렬된 것으로 간주한다.

공유 바인딩 아키텍처 맵은 리뷰 어휘로 여전히 유효하다. core, messaging,
sockets, eventing, errors는 리뷰어가 C 헤더를 읽을 때 사용하는
개념적 영역이다. C는 이 영역들을 별도의 `contracts/`와 `runtime/` 폴더가
아니라 헤더 섹션, 타입/함수 접두사, 테스트, 샘플, 문서 섹션을 통해 표현한다.

공유 파일 입도 정책은 C 헤더 섹션과 헬퍼 파일에 대한 리뷰 어휘일 뿐이다.
`core/include/zlink.h`가 ABI 기준선으로 남아 있기 때문에 래퍼 형태의
`contracts/`나 `runtime/` 폴더를 요구하지 않는다.

| 절 | 다루는 내용 |
|---|---|
| [공개 계약 소스](#공개-계약-소스) | 공개 ABI·내부 구현·문서 역할 경계 |
| [저장소 구조](#저장소-구조) | C 바인딩 변경 시 사용하는 경로 |
| [API 변경 절차](#api-변경-절차) | 기능 추가·변경 순서 |
| [라이브러리 형태](#라이브러리-형태) | 네이티브 ABI 함수 네이밍·플래그·멀티파트 규칙 |
| [인터페이스 형태 예외](#인터페이스-형태-예외) | 상위 바인딩 래퍼 규칙이 C에 적용되지 않는 부분 |
| [Byte HWM과 Auto-HWM](#byte-hwm과-auto-hwm) | Core ABI의 byte HWM 설정·계산·admission 규칙 |
| [Receive flow state](#receive-flow-state) | receive-flow 상태 enum, 함수, 결과와 monitor 표면 |
| [필수 기능 커버리지](#필수-기능-커버리지) | 리뷰가 점검하는 헤더 기능 그룹 |
| [Spot Get-Or-New](#spot-get-or-new) | Core 경계와 Framework API 참조 |
| [Ownership과 생명주기](#ownership과-생명주기) | 핸들·메시지 소유권 이동 규칙 |
| [Error와 Result 정책](#error와-result-정책) | C result 도메인과 예외 미사용 |
| [성능 정책](#성능-정책) | C가 다른 바인딩의 성능 기준선인 이유 |
| [구현 체크리스트](#구현-체크리스트) | 정렬 선언 전 확인 항목 |
| [Actor와 Spot Route 결과](#actor와-spot-route-결과) | Core 경계 링크 |

## 공개 계약 소스

- 공개 계약: `core/include/zlink.h`.
- 공개 ABI: 해당 헤더가 선언하는 export된 `zlink_*` 함수, 공개 struct, enum,
  상수, 콜백 typedef, 그리고 ownership 규칙.
- 내부 구현: `core/src/` 아래 파일, 비공개 헬퍼 헤더, 생성된 브리지 파일,
  빌드 스크립트, 테스트 헬퍼.
- 문서의 역할: 이 README는 C 형태와 리뷰 규칙을 기술한다. 정확한 바인딩
  시그니처 목록은 헤더가 소유한다.

`zlink.h` 위에 또 다른 C 파사드를 도입하지 않는다. 단순히 다른 `zlink_*`
함수로 전달만 하는 로컬 alias 함수, 대체 옵션 백, 호환성 래퍼는 바인딩
계약의 일부가 아니다.

## 저장소 구조

C 바인딩을 변경할 때 다음 경로를 일관되게 사용한다.

- 공개 계약: `core/include/zlink.h`.
- 런타임 구현: `core/src/`.
- 네이티브 산출물: `core/build`.
- 바인딩 include 투영: `bindings/c/include/` (패키징이 설치된 헤더를 필요로
  할 때).
- 테스트: `bindings/c/tests/`.
- 샘플: `bindings/c/samples/`.
- perf: `bindings/c/perf/`.
- C API 매핑, 샘플/테스트 지원, perf 정책은 `bindings/c/` 아래에 둔다.

임시 빌드 디렉터리와 생성 출력물은 계약 위치가 아니다.

```text
zlink/
+-- bindings/
|   +-- c/
|   |   +-- include/
|   |   +-- tests/
|   |   +-- samples/
|   |   +-- perf/
+-- core/
|   +-- include/
|   |   +-- zlink.h
|   +-- src/
|   +-- build/
```

## API 변경 절차

C 기능을 추가하거나 변경할 때:

1. `core/include/zlink.h`에 공개 선언을 추가하거나 갱신한다.
2. `core/src/` 아래에 동작을 구현한다.
3. 결과 도메인이 바뀌면 errno/result 문서를 갱신한다.
4. 공개 헤더만 include하는 테스트를 추가한다.
5. 사용자 노출 형태가 바뀐 경우에만 샘플을 갱신한다.
6. 측정 동작이 바뀐 경우에만 perf 러너를 갱신한다.
7. C perf 결과를 해석하기 전에 `core/build`를 재빌드한다.

## 라이브러리 형태

C 바인딩은 네이티브 ABI 형태를 유지한다.

- 함수 이름은 `zlink_*`와 `snake_case`를 사용한다.
- 블로킹/논블로킹 동작은 별도의 `try_*` 공개 함수가 아니라 `ZLINK_DONTWAIT`
  같은 플래그로 선택한다.
- send 경로는 `zlink_submit_result_t` 또는 문서화된 request 결과를 반환한다.
- recv 경로는 `zlink_recv_result_t`를 반환하고 헤더 계약에 따라 호출자
  소유의 출력 저장소를 채운다.
- 멀티파트 페이로드는 `zlink_msg_t` 배열과 part 수를 사용해 한 번에 주고받는다.
- 라우팅 API는 명시적인 routing id 매개변수와 명시적인 출력 routing id
  저장소를 사용한다.
- 콜백 API는 공개 헤더가 선언한 경우에만 C 함수 포인터와 userdata를
  노출한다.

`Received.Reply(...)`, `Socket.Send().Message(...).Submit()`,
`PubSocket.Publish(topic)` 같은 상위 수준 객체 편의 표현은 C에 적용되지 않는다.
이런 형태는 상위 수준 바인딩의 것이다.

## 인터페이스 형태 예외

C는 ABI 기준선이며 래퍼 바인딩 인터페이스 규칙을 채택하지 않는다.

- receive와 subscribe는 `zlink.h`가 선언한 출력 매개변수를 사용한다.
- send, publish, request, reply는 명시적 `zlink_*` 함수와 플래그를 사용한다.
- C는 오퍼레이션 빌더, 단계형 인터페이스, 플루언트 헬퍼 객체를 노출하지
  않는다.
- 공개 static 파사드, 빌더 편의 헬퍼, contract/runtime 폴더에 대한 래퍼
  바인딩 규칙은 C에 적용되지 않는다. C 헬퍼가 공개라면 반드시
  `core/include/zlink.h`에 선언한다. 그렇지 않으면 내부 헬퍼다.
- C 샘플과 perf는 공개 헤더를 include하고 공개 C ABI를 직접 호출한다.

## Byte HWM과 Auto-HWM

C에서는 Core ABI가 [HWM](../../../../core/doc/spec/core/glossary.ko.md#hwm)(queue의 byte 보관량을 제한하는 기준) 계약을 직접 제공한다. `ZLINK_OPT_SNDHWM`과
`ZLINK_OPT_RCVHWM`은 `uint64_t` accounted-byte 상한이며
`zlink_set_option()`과 `zlink_get_option()`에 정확히 8-byte 저장 공간을
전달한다. 수동 기본값은 `4,096,000 bytes`이고 `0`은 무제한이다.

Context memory limit·Core budget은 byte 단위 `uint64_t` option으로, profile은 정식
profile option으로 전달한다. 계산·수동 override·admission은
[Core HWM 계산·admission](../README.ko.md#hwm-계산과-admission)을 따른다.

`zlink_monitor_status_t` ABI version 4의 planned, applied, deferred HWM과
in-flight 사용량은 byte 단위다. `snd_pending_msgs`와 `rcv_pending_msgs`는 표시용
count이며 admission 기준이 아니다. Message-unit·slot·size-cap·connection-bucket
진단은 제공하지 않는다.

`zlink_socket_monitor_open_options_t.monitor_hwm_bytes`가 유일한 monitor queue HWM
option이다. `0`은 Core 기본값을 선택하고, 양수는 정확한 byte 상한으로 변환 없이
전달한다. Message-count alias나 변환은 제공하지 않는다.

## Receive flow state

C는 `zlink_receive_flow_state_t`와 다음 Core 함수를 그대로 노출한다.

```c
typedef enum zlink_receive_flow_state_t
{
    ZLINK_RECEIVE_FLOW_RUNNING = 0,
    ZLINK_RECEIVE_FLOW_PAUSED = 1
} zlink_receive_flow_state_t;

ZLINK_EXPORT zlink_config_result_t zlink_socket_set_receive_flow_state (
  void *handle_, zlink_receive_flow_state_t state_);
```

반환값은 `zlink_config_result_t`, 상세 오류는 `zlink_errno()`로 읽는다.
상태·결과·monitor 투영은 [공통 receive-flow 계약](../README.ko.md#receive-flow-projection)을 따른다.
C의 enum·event·flag·status field 선언은
[Core monitoring ABI](../../../../core/doc/spec/core/06-monitoring.ko.md#61-abi-version과-layout)가 소유한다.

## 필수 기능 커버리지

C 리뷰는 `core/include/zlink.h`에서 다음 그룹을 점검한다.

- 런타임, 버전, 기능(capability) 조회, 컨텍스트 생명주기, 컨텍스트 옵션.
- 메시지 생명주기, 메시지 데이터 접근, copy/move/adopt 규칙, 속성 조회.
- 소켓 생명주기, bind/connect, disconnect, 옵션, TLS 헬퍼, routing id,
  send, receive, request, reply, publish, subscribe, stream API.
- 이벤팅 API: monitor, poller, timer, pull receive와 readiness 의미.
- error/result enum과 errno 매핑.

`core/include/zlink.h`에 기능이 있으면 C 바인딩은 그것을 공개 헤더를 통해
직접 노출한다. 해당 헤더에 없는 기능은 공개 C API가 아니다.

## Spot Get-Or-New

C binding은 [Core runtime 경계](../../../../core/doc/spec/core/08-runtime-boundary.ko.md#3-framework가-소유하는-기능)에
따라 service C ABI를 제공하지 않는다. Spot `GetOrCreate`는
[Framework API](../../../../framework/doc/framework/common/spec/server/00-foundation/06-framework-api.ko.md#17-creategetorcreate-결과와-relocation-policy)가 소유한다.

## Ownership과 생명주기

C 호출자는 메모리를 명시적으로 소유한다. 헤더는 모든 경계에서 ownership
이동을 분명하게 드러낸다.

- `zlink_msg_t` 값은 사용 전에 초기화하고 정확히 한 번 close한다.
- 메시지 저장소를 move하거나 adopt하는 API는 호출 후 소스 객체의 상태를
  문서화한다.
- recv API는 호출자가 제공한 저장소를 채운다. 호출자는 자신에게 소유권이
  넘어온 메시지 파트를 close한다.
- 핸들은 대응하는 `zlink_*_close`, `zlink_*_destroy`, `zlink_ctx_term`,
  또는 문서화된 생명주기 함수를 통해 close한다.
- Pull receive와 poller 사용은 호출자가 비공개 worker, socket, inproc endpoint 세부 정보를
  알도록 요구하지 않는다.

## Error와 Result 정책

C 바인딩은 공개 결과를 예외가 아니라 C result 도메인으로 보고한다.

- 일시적 no-data는 문서화된 recv 결과로 보고한다.
- 일시적 backpressure는 문서화된 submit 결과로 보고한다.
- configuration, bind, connect, close, request, handler, recv 실패는
  `zlink.h`의 result와 errno 규칙에 매핑된다.
- 공개 헤더는 호출자가 실패를 분류하기 위해 비공개 구현 상태를 들여다보도록
  요구하지 않는다.

## 성능 정책

C 바인딩은 다른 바인딩의 성능 기준선이다.

- 핫 패스는 호출자가 준비한 whole-message 배열을 그대로 사용하며, 같은 payload를
  담은 중간 collection을 추가로 만들지 않는다.
- send/recv, request, poller, timer, stream 경로에
  숨겨진 sleep, busy wait, thread join, 리플렉션 같은 동적 디스패치, 거친
  글로벌 락, 피할 수 있는 복사를 추가하지 않는다.
- perf 러너와 샘플은 공개 헤더만 include한다.
- `bindings/c/perf`는 perf 정책이 명시적으로 달리 정하지 않는 한
  `core/build`의 런타임을 측정한다.

## 구현 체크리스트

C 바인딩이 정렬되었다고 선언하기 전에:

- `core/include/zlink.h`가 정확한 공개 C ABI를 선언한다.
- 헤더 문서와 errno/result 문서가 일치한다.
- 공개 테스트와 샘플이 비공개 헤더 없이 컴파일된다.
- 상위 수준 바인딩이 비공개 C 헬퍼를 호출하지 않고 자신의 공개 형태를
  구현할 수 있다.
- perf 출력이 런타임 라이브러리 경로를 인쇄하며 오래된 `core/build`
  런타임으로 실행하지 않는다.

## Actor와 Spot Route 결과

Service C ABI 경계는 [Core runtime boundary §3](../../../../core/doc/spec/core/08-runtime-boundary.ko.md#3-framework가-소유하는-기능).

## Pull completion과 STREAM packet

C header와 library의 ABI 버전은 [Core release metadata](../../../../VERSION)를 따른다.

C는 REQUEST·WRITABLE을 `zlink_completion_t` output으로 노출한다. Completion을 읽고 정리하는
함수, readiness와 단일 drain owner는
[Core completion pull과 ownership](../../../../core/doc/spec/core/socket/README.ko.md#completion-pull과-ownership)이 소유한다.
SEND·REQUEST의 result·ID·대기 토큰·입력 보관 및 재제출 조건은
[Core whole-message send](../../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)와
[Core request](../../../../core/doc/spec/core/socket/README.ko.md#request와-reply)를 따른다.
C는 언어 terminal이나 completion registry를 추가하지 않는다.

ROUTER REQUEST receive는 nonzero `zlink_reply_token_t`를 반환한다. Token은 REQUEST가 들어온
transport pair에 속하는 opaque capability이고 그 pair와 함께 끝난다. DATA의 token은 `0`이다. Application은
REQUEST의 모든 part를 받은 뒤 source RID와 token을 그대로 reply에 사용한다.

STREAM은 첫 successful bind/connect 전에 `RAW` 또는 `PACKET` receive mode를 선택한다.
`PACKET` mode의 `zlink_stream_recv_packet()`은 caller가 준비한 empty header/body output으로
owned message를 옮기고 source RID는 다음 data recv 진입 전까지 유효한 borrowed view로 반환한다.

### Public interface

```c
typedef uint64_t zlink_completion_id_t;
typedef uint64_t zlink_reply_token_t;

typedef enum zlink_completion_kind_t {
  ZLINK_COMPLETION_SEND = 1,
  ZLINK_COMPLETION_REQUEST = 2,
  ZLINK_COMPLETION_WRITABLE = 3
} zlink_completion_kind_t;

typedef enum zlink_send_complete_result_t {
  ZLINK_SEND_ADMITTED = 0,
  ZLINK_SEND_NOT_FOUND = 801,
  ZLINK_SEND_NOT_CONNECTED = 802,
  ZLINK_SEND_TIMED_OUT = 803
} zlink_send_complete_result_t;

typedef struct zlink_completion_t {
  uint32_t struct_size;
  zlink_completion_kind_t kind;
  zlink_completion_id_t completion_id;
  void *user_context;
  zlink_routing_id_t peer_rid;
  zlink_send_complete_result_t send_result;
  int send_terminal_errno;
  zlink_request_result_t request_result;
  zlink_msg_t *reply_parts;
  size_t reply_part_count;
} zlink_completion_t;

ZLINK_EXPORT zlink_submit_result_t zlink_send(
  void *s_,
  zlink_msg_t *parts_,
  size_t part_count_,
  zlink_send_flags_t flags_,
  void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_send_rid(
  void *s_,
  const zlink_routing_id_t *target_rid_,
  zlink_msg_t *parts_,
  size_t part_count_,
  zlink_send_flags_t flags_,
  void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_request(
  void *s_,
  const zlink_routing_id_t *target_router_rid_or_null_,
  zlink_msg_t *parts_,
  size_t part_count_,
  zlink_send_flags_t flags_,
  uint32_t timeout_ms_,
  void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_reply(
  void *router_,
  const zlink_routing_id_t *source_rid_,
  zlink_reply_token_t reply_token_,
  zlink_msg_t *parts_,
  size_t part_count_);

ZLINK_EXPORT zlink_recv_result_t zlink_completion_recv(
  void *s_,
  zlink_completion_t *completion_out_,
  zlink_recv_flags_t flags_);

ZLINK_EXPORT void zlink_completion_close(
  zlink_completion_t *completion_);

ZLINK_EXPORT zlink_recv_result_t zlink_router_recv(
  void *router_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_reply_token_t *reply_token_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);

typedef enum zlink_stream_recv_mode_t {
  ZLINK_STREAM_RECV_MODE_UNSPECIFIED = 0,
  ZLINK_STREAM_RECV_MODE_RAW = 1,
  ZLINK_STREAM_RECV_MODE_PACKET = 2
} zlink_stream_recv_mode_t;

typedef enum zlink_stream_option_t {
  ZLINK_STREAM_OPT_NOTIFY = 0x3501,
  ZLINK_STREAM_OPT_RECV_MODE = 0x3502
} zlink_stream_option_t;

ZLINK_EXPORT zlink_recv_result_t zlink_stream_recv_packet(
  void *stream_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *header_out_,
  zlink_msg_t *body_out_,
  zlink_recv_flags_t flags_);
```

`zlink_completion_t` output은 caller가 0으로 초기화하고 `struct_size`를 설정한다. Successful
recv 뒤에는 SEND record도 `zlink_completion_close()`로 닫는다. REQUEST `OK` payload의
`reply_parts`는 Core allocator base이며 caller가 array를 직접 free하지 않는다. Close는 남은
message와 array를 정리하고 `struct_size`를 보존한 empty aggregate로 되돌린다.

Pending option은 다음 이름과 값만 public enum에 둔다.

```c
ZLINK_OPT_PENDING_MAX_MSGS  = 0x303A,
ZLINK_OPT_PENDING_MAX_BYTES = 0x303B
```

Public C ABI에는 `zlink_send_async*`, `zlink_send_complete_handler`와
`zlink_send_complete_handler_fn`, send/request/recv/STREAM/monitor/timer callback type·등록 함수,
dealer/router별 request/reply·exact-pair API와 `_v2` recv가 없다. Pending option에도
`SEND_PENDING` 이름은 없다.

Monitor와 timer는 pull lifecycle을 사용한다. Monitor는
`zlink_socket_monitor_open()`·`zlink_socket_monitor_recv()`·`zlink_monitor_status()`·
`zlink_monitor_close()`를, timer는 `zlink_timer_new()`·`zlink_timer_start()`·
`zlink_timer_stop()`·`zlink_timer_recv()`·`zlink_timer_destroy()`를 제공한다.
Monitor의 `connection_id`는 진단과 correlation에만 사용하며 send·reply target이나 reconnect
fence로 사용하지 않는다.

## 구현 및 contract test 검증 요구

Public C ABI, 반환값·errno와 poller event만으로 다음을 확인한다. 각 항목은 contract test
하나로 이어진다.

**Submit과 completion**

Submit 결과·ID와 REQUEST·WRITABLE 관측은
[Core submit·completion 검증 요구](../../../../core/doc/spec/core/socket/README.ko.md#8-구현-및-contract-test-검증-요구)를 따른다.
- `ZLINK_POLLCOMPLETION`은 wait에서 record를 소비하지 않으며 DONTWAIT drain 뒤 queue가 비면
  `ZLINK_RECV_NO_DATA`와 `EAGAIN`을 반환한다.
- Successful completion recv 뒤 close하면 output이 `struct_size`를 보존한 empty aggregate가 되고
  같은 output을 다시 사용할 수 있다.

**Reply token과 STREAM**

- ROUTER DATA recv는 token `0`, REQUEST의 모든 multipart part는 같은 nonzero token을 반환한다.
- 다른 responder socket이나 source RID의 token으로 reply를 시작하면 native submit이 실패한다.
- STREAM은 mode가 `UNSPECIFIED`인 동안 bind/connect가 실패하고, `RAW`·`PACKET` 설정 뒤 해당 recv
  family만 성공한다.
- PACKET recv 성공은 RID·header·body를 반환하며 `NO_DATA`와 오류는 caller의 empty output을
  변경하지 않는다.

**Pull eventing**

- Monitor와 timer의 recv는 준비된 event·fire count를 pull로 반환하고 DONTWAIT no-data를
  각 recv 결과로 구분한다.
