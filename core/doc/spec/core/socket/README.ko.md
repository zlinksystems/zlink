---
title: "Socket 공통"
---

[English](README.en.md) | 한국어

<!-- zlink-nav:start -->
[Core 스펙 목차](../README.ko.md) | [이전: Runtime 경계](../08-runtime-boundary.ko.md) | [다음: PAIR](01-pair.ko.md)
<!-- zlink-nav:end -->

# Socket 공통

> **이 장이 정의하는 것** — 모든 socket type에 적용되는 공통 기반(옵션·API 형태)의
> 공개 계약. type별 세부사항은 각 socket 명세가 정의한다.

## 1. Socket 공통 개요

zlink의 [socket](../glossary.ko.md#socket)은 message를 주고받는 endpoint이며, 반드시 어떤
[Context](../glossary.ko.md#context)에 속한다. 이 문서는 모든 socket type에 적용되는 공통
기반 — 생성·연결·종료, 공통 옵션, 송수신 API의 형태와 thread 안전성 — 을 다룬다.
type별 명세(type 전용 옵션, data plane API, 동작 세부사항)는 별도 파일에 있다.

| socket type | 명세 |
|-----------|------|
| 01. PAIR | [pair.ko.md](01-pair.ko.md) |
| 02. PUB | [pub.ko.md](02-pub.ko.md) |
| 03. SUB | [sub.ko.md](03-sub.ko.md) |
| 04. XPUB | [xpub.ko.md](04-xpub.ko.md) |
| 05. XSUB | [xsub.ko.md](05-xsub.ko.md) |
| 06. DEALER | [dealer.ko.md](06-dealer.ko.md) |
| 07. ROUTER | [router.ko.md](07-router.ko.md) |
| 08. STREAM | [stream.ko.md](08-stream.ko.md) |

관련 계약의 소유 문서는 다음과 같다.

| 관련 계약 | 정의하는 문서 |
|---|---|
| type별 전용 옵션·data plane·동작 세부 | 위 표의 각 socket 명세 |
| Context 수명과 context 옵션 | [Context](../01-context.ko.md) |
| message lifecycle와 ownership | [Message](../02-message.ko.md) |
| Auto HWM budget 계산·admission | [Auto HWM](../systems/06-auto-hwm.ko.md) |
| 결과 enum 전체와 오류 표 | [Errors](../03-errors.ko.md) |

## 2. 스레드 안전성

공개 socket 핸들 API는 기본적으로 thread-safe하다. 다만 모든 API가 같은
비용 모델을 갖는 것은 아니다.

- `send`는 여러 thread에서 동시 호출을 허용하는 hot path다. PAIR·DEALER·ROUTER에서는
  각 thread가 같은 socket에 독립된 multipart record를 동시에 제출할 수 있다. 한 record는
  `parts` 배열 하나로 **한 번의 호출**에 제출되므로 미완성(부분) record 상태가 존재하지 않고,
  Core는 각 record를 다른 record의 part가 끼어들지 않도록 원자적으로 admission한다. 수신도
  마찬가지로 한 번의 호출이 record 하나(모든 part)를 원자적으로 소비한다.
- `bind/connect/disconnect`, subscribe/unsubscribe, option/query, monitor는
  runtime에 호출 가능한 control path다. correctness는 보장되지만 실행
  순서는 내부 직렬화에 따라 결정될 수 있다.
- `close`는 fail-fast lifecycle gate를 사용한다. 다른 thread가 같은 핸들에서
  admitted API를 실행 중이면 `EBUSY`, close가 accepted된 뒤 새 API
  진입은 `ESHUTDOWN`이다.
- 예외는 소수만 남긴다. init-only 설정과 같은 `zlink_msg_t` instance의 동시
  공유는 기본 허용 범위
  밖이다.

## 3. Pull 수신과 completion 모델

Core가 application에 처리할 항목이 있음을 알리는 경로는 poller readiness와 pull receive다.
Core는 application notification callback을 호출하지 않는다.

| 받을 내용 | readiness | 내용을 꺼내는 함수 |
|---|---|---|
| 일반 DATA | `ZLINK_POLLIN` | socket 종류에 맞는 whole-message 수신 함수 |
| STREAM packet | `ZLINK_POLLIN` | `zlink_stream_recv_packet()` |
| REQUEST 완료와 SEND·REQUEST WRITABLE 대기 토큰 | `ZLINK_POLLCOMPLETION` (읽지 않은 WRITABLE record는 `ZLINK_POLLOUT`도 level로 유지) | `zlink_completion_recv()` |
| socket monitor event | `ZLINK_POLLIN` | `zlink_socket_monitor_recv()` |
| timer fire count | timer readiness | `zlink_timer_recv()` |

일반 DATA 수신 함수는 socket 종류별로 하나이며, 모두 record 하나(모든 part)를 **한 번의 호출로**
caller-제공 `zlink_msg_t` 배열에 받는다.

| 함수 | 사용하는 socket과 record |
|---|---|
| `zlink_recv()` | PAIR·DEALER의 DATA record 전체, RAW mode STREAM byte record(한 part) |
| `zlink_router_recv()` | ROUTER의 DATA 또는 REQUEST record 전체(source RID·reply token 포함) |
| `zlink_subscribe()` | SUB·XSUB의 topic과 payload record 전체 |
| `zlink_xpub_recv()` | XPUB의 subscribe·unsubscribe event(payload 배열 없음) |

whole-message 수신은 record를 **원자적으로 한 번에** 소비한다(part 중간 커서 상태를 남기지 않는다).
`parts_out_`은 caller-제공 `zlink_msg_t` 배열이고 성공 시 앞의 `*part_count_out_`개 슬롯이 caller-소유
part가 된다([Message §4](../02-message.ko.md#4-multipart), [`zlink_multipart_close`](../02-message.ko.md#zlink_multipart_close)로 일괄 close).
슬롯은 호출 전에 초기화돼 있을 필요가 없다(Core가 채운다). `parts_capacity_`가 record의 part 수보다
작으면 record를 소비하지 않고 `*part_count_out_`에 필요한 수를 쓴 뒤 `ZLINK_RECV_BUFFER_TOO_SMALL`
(`errno == ENOBUFS`)을 반환한다. 충분한 배열로 재시도하면 같은 record를 정확히 한 번 받는다(ROUTER에서
선택에서 물러난 pipe의 record는 [ROUTER §10.1](07-router.ko.md#101-선택-route-관찰)의 예외).
수신 소비자 규칙은 이 절이 정의한다. Record 원자성은 [§2](#2-스레드-안전성), borrowed RID 수명은 아래
함수 절을 따른다. 한 socket의 data 수신은 한 번에 호출 하나만 진행한다. 다른 data 수신 호출이 진행 중일 때
들어온 호출은 진입이 허용되지 않으며, 아무 상태도 바꾸지 않고 `ZLINK_RECV_BUSY`(`errno == EBUSY`)를
반환한다. 소비자는 진행 중인 호출이며 특정 thread에 고정되지 않는다. 순차 호출은 어느 thread에서 해도
된다. Buffer 부족으로 보존한 record의 재시도는 아래 함수별 계약을 따른다.

`ZLINK_POLLCOMPLETION`은 payload가 아니다. Poller wait는 completion을 제거하지 않으며
`zlink_poller_event_t`에 operation payload를 추가하지 않는다. 준비된 socket의 caller는
`zlink_completion_recv(..., ZLINK_RECV_FLAGS_DONTWAIT)`를 `ZLINK_RECV_NO_DATA`가 나올
때까지 호출해 queue를 비운다. `zlink_free_fn`은 zero-copy memory를 반납하는 함수이고
`zlink_thread_fn`은 application notification이 아니라 사용자 thread entry를 나타내는 공개 타입이다.

## 4. 타입과 상수

### Socket type

```c
typedef enum zlink_socket_type_t
{
    ZLINK_SOCKET_ANY    = 0,       // 예약된 wildcard 값 — 생성용 아님, 소비 API 없음
    ZLINK_SOCKET_PAIR   = 0x1001,
    ZLINK_SOCKET_PUB    = 0x1002,
    ZLINK_SOCKET_SUB    = 0x1003,
    ZLINK_SOCKET_DEALER = 0x1004,
    ZLINK_SOCKET_ROUTER = 0x1005,
    ZLINK_SOCKET_XPUB   = 0x1006,
    ZLINK_SOCKET_XSUB   = 0x1007,
    ZLINK_SOCKET_STREAM = 0x1008
} zlink_socket_type_t;
```

`ZLINK_SOCKET_ANY`는 예약된 wildcard 값이다. socket 생성에 사용하지 않으며 이를 소비하는
API도 없다. 실제 socket 생성에는 위에 표시된 정규화된 `ZLINK_SOCKET_*` 상수를 사용한다.

### 송신 flag

```c
typedef enum zlink_send_flags_t
{
    ZLINK_SEND_FLAGS_NONE     = 0,       // flag 없음; blocking 송신 동작
    ZLINK_SEND_FLAGS_DONTWAIT = 0x0001u  // non-blocking 모드; blocking 시 ZLINK_SUBMIT_BACKPRESSURED 반환
} zlink_send_flags_t;

#define ZLINK_DONTWAIT ZLINK_SEND_FLAGS_DONTWAIT  // 짧게 쓰는 공개 이름
```

### 수신 flag

```c
typedef enum zlink_recv_flags_t
{
    ZLINK_RECV_FLAGS_NONE     = 0,       // flag 없음; blocking 수신 동작
    ZLINK_RECV_FLAGS_DONTWAIT = 0x0001u  // non-blocking 수신; 수신할 message가 없으면 ZLINK_RECV_NO_DATA를 즉시 반환
} zlink_recv_flags_t;
```

whole-message 수신 `zlink_recv`·`zlink_router_recv`·`zlink_subscribe`·`zlink_xpub_recv`, 그리고 monitor
`zlink_*_monitor_recv` 함수들이 이 flag를 사용한다.

### rid 중복 정책

```c
typedef enum zlink_rid_duplicate_policy_t
{
    ZLINK_RID_DUPLICATE_REJECT = 0,   // 기존 pipe 유지, 새 중복 pipe를 등록하지 않음 (기본값)
    ZLINK_RID_DUPLICATE_HANDOVER = 1  // 같은 방향의 재연결 pipe가 기존 pipe를 인수
} zlink_rid_duplicate_policy_t;
```

`ZLINK_OPT_RID_DUPLICATE_POLICY`는 같은 local socket에 **같은 방향**(둘 다 이쪽이 connect했거나
둘 다 상대가 connect한)의 동일한 peer routing id가 들어왔을 때의 정책을 정한다. 값은 `int`로
설정하며, 기본값은 `ZLINK_RID_DUPLICATE_REJECT`다. 서로 반대 방향의 pipe가 같은 routing id로
충돌하는 경우(양쪽이 서로 connect)는 정책과 무관하게 아래의 방향 선택 규칙 하나를 따른다.

`ZLINK_RID_DUPLICATE_REJECT`는 기존 pipe를 유지하고 새 중복 pipe를 등록하지
않으며, 등록하지 않은 중복 pipe는 즉시 닫는다. 따라서 connector는 그 pipe의 종료를
monitor로 관찰하고 connect intent에 따라 다시 연결하며, 기존 pipe가 종료된 뒤의 시도가
admission된다. wire에 거부 사유는 없으며 connector는 자기 pair의 종료만 관찰한다. 거부된 pipe에
이미 admit된 request의 pair 종료 처리는 [Request와 reply](#request와-reply)를 따른다. 재연결이 잦은 흐름은 `ZLINK_RID_DUPLICATE_HANDOVER`를 권장한다. Connector가 관찰하는 READY event는 transport 연결
성립을 뜻하며 peer ROUTER의 routing id admission을 뜻하지 않는다. `ZLINK_RID_DUPLICATE_HANDOVER`에서는 같은 방향에서 다시 연결한 pipe가
기존 pipe를 인수한다.

서로 반대 방향의 pipe가 충돌하면(정책과 무관하게) 두 peer의 routing id를
비교해 양쪽이 같은 방향 하나를 선택하고, 물러나는 방향의 pipe는 닫지 않고 standby로 둔다
([ROUTER §5](07-router.ko.md)). 그 선택으로 물러나는 방향에서 이미 admit된
request는 선택된 방향으로 이어지지 않는다. Reply는 REQUEST가 들어온 transport pair로만 전달되며
새 방향을 통해 request를 완료하지 않는다. 해당 pair가 선택에서 물러날 때의 request completion은
[Request와 reply](#request와-reply)를 따른다. RID마다 어느 pipe가 선택됐는지는
[ROUTER §10.1](07-router.ko.md#101-선택-route-관찰)의 snapshot으로 관찰한다.

이 옵션은 peer가 광고한 routing id를 관찰할 수 있는 socket에서만 의미가
있다. STREAM은 server가 연결별 4-byte routing id를 직접 만들기 때문에
이 옵션의 영향을 받지 않는다.

### 송신 재시도 모드

```c
typedef enum zlink_submit_retry_mode_t
{
    ZLINK_SUBMIT_RETRY_OFF = 0,           // 자동 재시도를 하지 않음
    ZLINK_SUBMIT_RETRY_LOCAL_FAILURE = 1  // peer queue에 넘기기 전의 local 실패만 재시도 가능
} zlink_submit_retry_mode_t;
```

`ZLINK_SUBMIT_RETRY_OFF`는 자동 재시도를 하지 않는다.
`ZLINK_SUBMIT_RETRY_LOCAL_FAILURE`는 송신을 peer queue에 넘기기 전에 발생한
local 실패만 재시도할 수 있음을 나타낸다. 이 모드는 peer 전달이나 처리
완료를 보장하지 않는다. 재시도 대상과 결과는 [§5 옵션의 송신 재시도](#송신-재시도)가
설명한다.

### 수신 flow state

```c
typedef enum zlink_receive_flow_state_t
{
    ZLINK_RECEIVE_FLOW_RUNNING = 0,  // 계속 보내라는 뜻
    ZLINK_RECEIVE_FLOW_PAUSED = 1    // 이 socket으로 새 message를 보내지 말라는 뜻
} zlink_receive_flow_state_t;
```

DEALER와 ROUTER socket이 자신에게 보내는 peer에게 알리는 receive-flow 상태다. Count `1`인
DEALER-DEALER와 DEALER-ROUTER는 single Application connection의 Core control 경로를 사용하고,
count `2`인 ROUTER-ROUTER는 [completion progress lane](../glossary.ko.md#completion-progress-lane)을 사용한다.
`ZLINK_RECEIVE_FLOW_RUNNING`은
계속 보내라는 뜻이고 `ZLINK_RECEIVE_FLOW_PAUSED`는 이 socket으로 새 message를 보내지
말라는 뜻이다. 이 값은 counter가 아니라 socket 전체에 적용되는 절대 상태이므로, 이미
유지하는 상태를 다시 설정하면 아무것도 바꾸지 않고 성공한다. Receive-flow는 DEALER와
ROUTER에서만 지원하며 결과 동작은 [DEALER](06-dealer.ko.md)와
[ROUTER](07-router.ko.md)가 소유한다.

### 송신 결과

```c
typedef enum zlink_submit_result_t
{
    /* Submit succeeded. */
    ZLINK_SUBMIT_OK = 0,                 // message가 성공적으로 송신됨

    /* Normal control-flow result. */
    ZLINK_SUBMIT_BACKPRESSURED = 1,      // socket queue 또는 reservation capacity 부족
    ZLINK_SUBMIT_NOT_CONNECTED = 2,      // 대상 경로나 peer가 아직 연결되지 않음
    ZLINK_SUBMIT_NOT_FOUND = 3,          // 대상 peer 또는 routed destination을 찾지 못함
    ZLINK_SUBMIT_NOT_ADMITTED = 13,      // target route는 식별했지만 handshake 또는 신규 outbound weight 같은 admission 정책이 submit을 거부함

    /* Runtime / lifecycle failure. */
    ZLINK_SUBMIT_TERMINATED = 4,         // context가 종료됨

    /* Caller contract violation. */
    ZLINK_SUBMIT_INVALID_HANDLE = 5,     // 핸들이 NULL이거나 유효하지 않음
    ZLINK_SUBMIT_INVALID_ARGUMENT = 6,   // API 계약에 맞지 않는 인자
    ZLINK_SUBMIT_NOT_SUPPORTED = 7,      // 지원하지 않는 작업 또는 flags
    ZLINK_SUBMIT_INVALID_STATE = 8,      // 핸들이 잘못된 상태에 있음
    ZLINK_SUBMIT_THREAD_VIOLATION = 9,   // 허용된 thread 모델을 위반함

    /* Internal failure. */
    ZLINK_SUBMIT_OUT_OF_MEMORY = 10,     // submit 준비 중 memory 할당 실패
    ZLINK_SUBMIT_SEQ_EXHAUSTED = 11,     // request sequence 공간이 소진됨
    ZLINK_SUBMIT_INTERNAL_ERROR = 12     // 내부 send/request/reply submit 오류
} zlink_submit_result_t;
```

send, request submit, reply submit API의 공개 결과를 정규화할 때
사용하는 기준 enum이다. exported C API는 이 enum을 직접 반환한다.
내부 구현 경로는 계속 상세 `errno`를 사용하고, exported API 경계에서 그
값을 이 공개 결과 계약으로 정규화한다.

### Completion result와 record

```c
typedef enum zlink_request_result_t
{
    /* Reply completed successfully. */
    ZLINK_REQUEST_OK = 0,                  // reply payload를 정상 수신함

    /* Completion failure visible to the requester. */
    ZLINK_REQUEST_TIMED_OUT       = 101,   // 설정된 시간 안에 reply가 도착하지 않음
    ZLINK_REQUEST_NOT_FOUND       = 102,   // 대상이 없어 error reply로 완료됨
    ZLINK_REQUEST_TERMINATED      = 103,   // terminal reply 전에 Context 또는 socket이 종료됨 (ETERM 또는 ESHUTDOWN)
    ZLINK_REQUEST_PROTOCOL_ERROR  = 104,   // reply metadata 또는 error reply payload가 잘못됨
    ZLINK_REQUEST_INTERNAL_ERROR  = 105,   // 더 세분화된 public bucket 없이 request completion이 실패함
    ZLINK_REQUEST_REJECTED        = 106,   // target이 request를 명시적으로 거부함
    ZLINK_REQUEST_CONFLICT        = 107,   // request가 현재 routing 또는 operation 상태와 충돌함
    ZLINK_REQUEST_BUSY            = 108,   // target이 바빠 지금은 request를 받을 수 없음
    ZLINK_REQUEST_NOT_CONNECTED   = 109,   // target에 대한 활성 연결 없음
    ZLINK_REQUEST_INVALID_ARGUMENT = 110,  // request에 잘못된 인자가 담김
    ZLINK_REQUEST_INVALID_STATE   = 111,   // target이 이 request를 거부하는 상태임
    ZLINK_REQUEST_NOT_SUPPORTED   = 112,   // target이 지원하지 않는 작업
    ZLINK_REQUEST_BACKPRESSURED   = 113    // non-blocking outbound admission이 capacity 부족으로 실패함
} zlink_request_result_t;
```

REQUEST completion 결과를 정규화할 때 사용하는 기준 enum이다.

```c
typedef uint64_t zlink_completion_id_t;
typedef uint64_t zlink_reply_token_t;  // DATA는 0, REQUEST는 nonzero

typedef enum zlink_completion_kind_t {
  ZLINK_COMPLETION_SEND = 1,     // ABI 보존 전용, Core는 이 kind를 발행하지 않음
  ZLINK_COMPLETION_REQUEST = 2,  // request의 reply·timeout·terminal 결과
  ZLINK_COMPLETION_WRITABLE = 3  // DONTWAIT SEND·REQUEST 대기 토큰의 결과
} zlink_completion_kind_t;

typedef enum zlink_send_complete_result_t {
  ZLINK_SEND_ADMITTED = 0,         // WRITABLE: 같은 target에 다시 submit할 수 있음
  ZLINK_SEND_NOT_FOUND = 801,      // WRITABLE: target이 명시적으로 제거됨(ENOENT)
  ZLINK_SEND_NOT_CONNECTED = 802,  // WRITABLE: STREAM 물리 연결이 끝나 RID가 없어짐(ENOTCONN)
  ZLINK_SEND_TIMED_OUT = 803       // ABI 보존 전용, Core는 이 결과를 발행하지 않음
} zlink_send_complete_result_t;

typedef struct zlink_completion_t {
  uint32_t struct_size;                  // sizeof(zlink_completion_t)
  zlink_completion_kind_t kind;          // REQUEST 또는 WRITABLE
  zlink_completion_id_t completion_id;   // socket-local, 항상 nonzero; WRITABLE은 submit이 반환한 대기 토큰
  void *user_context;                    // submit 값을 그대로 돌려줌
  zlink_routing_id_t peer_rid;           // ROUTER·STREAM WRITABLE과 ROUTER REQUEST는 submit RID, 그 외 empty
  zlink_send_complete_result_t send_result; // WRITABLE에서만 사용; ADMITTED는 재submit 가능, 그 밖의 값은 대기 종료와 원인
  int send_terminal_errno;               // send_result가 ADMITTED가 아닐 때 원인 errno, 그 외 0
  zlink_request_result_t request_result; // REQUEST에서만 사용
  zlink_msg_t *reply_parts;               // REQUEST payload, 없으면 NULL
  size_t reply_part_count;                // REQUEST payload part 수
} zlink_completion_t;
```

완료 ID는 REQUEST completion과 SEND·REQUEST 대기 토큰이 공유하는 socket-local correlation 값이다.
`0`은 SEND가 이미 admission됐거나 Core가 operation을 접수하지 않아 후속 completion이 없다는
뜻이다. `ZLINK_SUBMIT_OK`와 함께 반환하는 REQUEST의 nonzero ID는 admission된 request의 ID이며
REQUEST completion 한 건이 뒤따른다. SEND와 REQUEST `DONTWAIT`이
`ZLINK_SUBMIT_BACKPRESSURED`와 함께 반환하는 nonzero ID는 대기 토큰이며, 같은 ID를 가진
`ZLINK_COMPLETION_WRITABLE` record가 정확히 한 번 뒤따른다. Nonzero ID는 socket을
닫기 전까지 재사용하지 않으며 취소 handle이 아니다. 다음 nonzero ID를 만들 수 없으면 submit은
`ZLINK_SUBMIT_SEQ_EXHAUSTED`, `errno == EOVERFLOW`, ID `0`으로 실패한다.

### 보안 메커니즘

```c
#define ZLINK_NULL 0   // 보안 메커니즘 없음 (기본값)
#define ZLINK_PLAIN 1  // PLAIN 사용자명/비밀번호 인증
```

## 5. 옵션

socket 옵션은 type별 전용 enum과 함수를 사용한다. 공통 옵션은
`zlink_set_option()` / `zlink_get_option()`으로, socket 타입별 옵션은
`zlink_set_router_option()`, `zlink_set_dealer_option()`,
`zlink_set_pub_option()`, `zlink_set_sub_option()`,
`zlink_set_stream_option()` 등 전용 함수로 설정한다.
ROUTING_ID는 `zlink_set_routing_id()` / `zlink_get_routing_id()` 전용
함수를 사용한다. TLS server/client role의 표준 설정은 `zlink_set_tls_server()` /
`zlink_set_tls_client()`를 사용하고, `ZLINK_OPT_TLS_*`는 지원하는 raw network socket의 개별 TLS 값을
설정하거나 조회할 때만 사용한다. SUBSCRIBE/UNSUBSCRIBE는 `zlink_set_subscription()` /
`zlink_unset_subscription()` 전용 함수를 사용한다.

### 공통 옵션 (`zlink_option_t`)

```c
typedef enum zlink_option_t {
  ZLINK_OPT_AFFINITY                  = 0x3001,  // I/O thread affinity bitmask (uint64_t; 기본값 0)
  ZLINK_OPT_RATE                      = 0x3003,  // multicast 전송률 (kbps, int; 기본값 100)
  ZLINK_OPT_RECOVERY_IVL              = 0x3004,  // multicast 복구 간격 (ms, int; 기본값 10000)
  ZLINK_OPT_SNDBUF                    = 0x3005,  // kernel 송신 buffer 크기 (int; -1=OS 기본값 유지, 0 이상=OS에 크기 요청)
  ZLINK_OPT_RCVBUF                    = 0x3006,  // kernel 수신 buffer 크기 (int; -1=OS 기본값 유지, 0 이상=OS에 크기 요청)
  ZLINK_OPT_FD                        = 0x3007,  // file descriptor (zlink_fd_t, 읽기 전용)
  ZLINK_OPT_EVENTS                    = 0x3008,  // 이벤트 상태 bitmask (int, 읽기 전용; 반환 bit는 05-polling §3)
  ZLINK_OPT_TYPE                      = 0x3009,  // socket type (`zlink_socket_type_t` 값을 int로, 읽기 전용)
  ZLINK_OPT_LINGER                    = 0x300A,  // 종료 시 대기 (ms, int; -1=무한, 0=즉시; 기본값 -1)
  ZLINK_OPT_RECONNECT_IVL             = 0x300B,  // 초기 재연결 간격 (ms, int; 기본값 100)
  ZLINK_OPT_BACKLOG                   = 0x300C,  // listener backlog (int; 기본값 100)
  ZLINK_OPT_RECONNECT_IVL_MAX         = 0x300D,  // 최대 재연결 간격 (ms, int; 0=IVL만 사용; 기본값 0)
  ZLINK_OPT_MAXMSGSIZE                = 0x300E,  // 최대 인바운드 message 크기 (int64_t; 양수=상한, 0 이하=무제한, 기본값 -1)
  ZLINK_OPT_SNDHWM                    = 0x300F,  // directional send pipe의 accounted byte HWM (uint64_t; 기본값 4,096,000, 0=무제한)
  ZLINK_OPT_RCVHWM                    = 0x3010,  // directional receive pipe의 accounted byte HWM (uint64_t; 기본값 4,096,000, 0=무제한)
  ZLINK_OPT_MULTICAST_HOPS            = 0x3011,  // multicast TTL (int; 기본값 1)
  ZLINK_OPT_RCVTIMEO                  = 0x3012,  // 수신 timeout (ms, int; 기본 1000; 명시적으로 -1 설정 시 무한)
  ZLINK_OPT_SNDTIMEO                  = 0x3013,  // 송신 timeout (ms, int; 기본 1000; 명시적으로 -1 설정 시 무한)
  ZLINK_OPT_LAST_ENDPOINT             = 0x3014,  // binding된 endpoint (string, 읽기 전용)
  ZLINK_OPT_TCP_KEEPALIVE             = 0x3015,  // SO_KEEPALIVE (int; -1=OS, 0=off, 1=on)
  ZLINK_OPT_TCP_KEEPALIVE_CNT         = 0x3016,  // TCP_KEEPCNT (int; -1=OS 기본값)
  ZLINK_OPT_TCP_KEEPALIVE_IDLE        = 0x3017,  // TCP_KEEPIDLE (초, int; -1=OS 기본값)
  ZLINK_OPT_TCP_KEEPALIVE_INTVL       = 0x3018,  // TCP_KEEPINTVL (초, int; -1=OS 기본값)
  ZLINK_OPT_IMMEDIATE                 = 0x3019,  // 완료된 연결에만 message queue 사용 (int; 기본값 0)
  ZLINK_OPT_IPV6                      = 0x301A,  // socket에서 IPv6 활성화 (int; 0 또는 1만 허용, 그 밖의 값은 EINVAL; 기본값 0)
  ZLINK_OPT_CONFLATE                  = 0x301B,  // PUB/SUB에서 topic당 최신 message만 유지 (int; 0 또는 1만 허용; DEALER는 활성화 불가; 기본값 0)
  ZLINK_OPT_TOS                       = 0x301C,  // IP Type-of-Service 값 (int; 기본값 0)
  ZLINK_OPT_HANDSHAKE_IVL             = 0x301D,  // ZMTP handshake timeout (ms, int; 기본값 30000)
  ZLINK_OPT_INVERT_MATCHING           = 0x3020,  // topic 매칭 반전 (int)
  ZLINK_OPT_CONNECT_TIMEOUT           = 0x3024,  // 연결 timeout (ms, int; 기본값 0=OS 기본)
  ZLINK_OPT_TCP_MAXRT                 = 0x3025,  // 최대 TCP 재전송 timeout (ms, int; 기본값 0=OS 기본)
  ZLINK_OPT_MULTICAST_MAXTPDU         = 0x3026,  // 최대 multicast TPDU 크기 (int; 기본값 1500)
  ZLINK_OPT_BINDTODEVICE              = 0x3027,  // network interface binding (string)
  ZLINK_OPT_TLS_CERT                   = 0x3028,  // PEM 인코딩 TLS 인증서 경로 (string)
  ZLINK_OPT_TLS_KEY                    = 0x3029,  // PEM 인코딩 TLS 개인 키 경로 (string)
  ZLINK_OPT_TLS_CA                     = 0x302A,  // PEM 인코딩 CA 인증서 번들 경로 (string)
  ZLINK_OPT_TLS_VERIFY                 = 0x302B,  // TLS peer 검증 활성화 (int; 0 또는 1만 허용, 그 밖의 값은 EINVAL; 기본값 1)
  ZLINK_OPT_TLS_REQUIRE_CLIENT_CERT    = 0x302C,  // client 인증서 요구 (int; 0 또는 1만 허용; 기본값 0)
  ZLINK_OPT_TLS_HOSTNAME               = 0x302D,  // SNI 및 인증서 검증용 hostname (string)
  ZLINK_OPT_TLS_TRUST_SYSTEM           = 0x302E,  // 시스템 CA 인증서 저장소 신뢰 (int; 0 또는 1만 허용; 기본값 1)
  ZLINK_OPT_TLS_PASSWORD               = 0x302F,  // 개인 키 암호 (string)
  ZLINK_OPT_ZMP_METADATA               = 0x3030,  // ZMP metadata 첨부 on/off (int; 0 또는 1만 허용, 그 밖의 값은 EINVAL; 기본값 0)
  ZLINK_OPT_TCP_NODELAY                = 0x3031,  // TCP_NODELAY (int; -1=OS 기본값, 0=off, 1=on; 기본값 1)
  ZLINK_OPT_RID_DUPLICATE_POLICY       = 0x3033,  // peer routing id 중복 정책 (int; 기본 REJECT — §4 rid 중복 정책 참조)
  ZLINK_OPT_SUBMIT_RETRY_MODE          = 0x3037,  // local submit 실패 재시도 모드 (int; ZLINK_SUBMIT_RETRY_OFF 또는 ZLINK_SUBMIT_RETRY_LOCAL_FAILURE, raw socket 기본값 off)
  ZLINK_OPT_SUBMIT_RETRY_TIMEOUT       = 0x3038,  // local submit 실패 재시도 예산 (ms, int; raw socket 기본값 0, 0이면 재시도 없음)
  ZLINK_OPT_SUBMIT_RETRY_ATTEMPTS      = 0x3039,  // 최초 submit 이후 추가 재시도 횟수 (int; raw socket 기본값 0, 현재 상한 16)
  ZLINK_OPT_PENDING_MAX_MSGS           = 0x303A,  // ABI 보존 전용 (uint64_t, 기본 0; 저장·반환만 하고 동작에 영향 없음)
  ZLINK_OPT_PENDING_MAX_BYTES          = 0x303B   // ABI 보존 전용 (uint64_t, 기본 0; 저장·반환만 하고 동작에 영향 없음)
} zlink_option_t;
```

`zlink_set_option()` / `zlink_get_option()`과 함께 사용하며,
raw socket에 적용된다.

`ZLINK_OPT_PENDING_MAX_MSGS`와 `ZLINK_OPT_PENDING_MAX_BYTES`는 ABI 호환을 위해 set한 값을 저장하고
get으로 돌려줄 뿐 Core 동작에 영향을 주지 않는다. Core는 SEND와 REQUEST 어느 쪽의 payload도
admission 전에 보관하지 않으므로 두 option이 제한할 pending record가 없다. 기본값은 `0`이다.

두 option의 get/set은 PAIR·DEALER·ROUTER·STREAM에서만 지원하며, 네 type 모두 option 저장을
ABI로 유지한다. 다른 socket의 get/set은
`ZLINK_CONFIG_NOT_SUPPORTED`, `errno == ENOTSUP`로 실패하고 기존 option 상태를 바꾸지 않는다.

#### Conflation

PUB/SUB의 topic과 payload는 하나의 complete record로 보관한다. 같은 topic의 아직 수신을
시작하지 않은 record만 최신 record로 교체하며, 수신을 시작한 record는 전체를 보존한다. 교체
후에도 해당 record의 수신 순서 위치는 유지된다. 서로 다른 topic의 record는 각각 유지한다.

`ZLINK_OPT_CONFLATE`는 PUB와 SUB에서 계속 활성화할 수 있고 getter가 `1`을 반환한다. DEALER에서
`1`을 설정하면 `ZLINK_CONFIG_NOT_SUPPORTED`와 `ENOTSUP`이고, `0` 설정은 no-op으로 성공하며
getter는 `0`을 반환한다.

DEALER는 같은 Application pipe로 Application record와 내부 protocol control을 전달한다.
Frame 단위 conflation은 두 종류를 함께 보존할 수 없어 최신 Application record 또는 필요한
control 중 하나를 유실할 수 있다. 따라서 DEALER는 부분적인 conflation을 제공하지 않는다.

#### Transport/Buffer

두 [HWM](../glossary.ko.md#hwm) `uint64_t` option(`ZLINK_OPT_SNDHWM`, `ZLINK_OPT_RCVHWM`)은
`zlink_set_option()`과 `zlink_get_option()`에서 정확히
`sizeof(uint64_t)` byte를 사용해야 한다. 4-byte 값은
`ZLINK_CONFIG_INVALID_ARGUMENT`로 거절한다. 위 enum에 없는 option 값은 알 수 없는 option이므로
`ZLINK_CONFIG_INVALID_ARGUMENT`와 `EINVAL`로 실패한다.
pipe admission은 실제로 보관한 byte를 계산한다.

HWM은 각 HWM-controlled application directional pipe에 적용한다. DEALER-ROUTER의 DATA·REQUEST·
REPLY·error reply는 single Application physical pipe에서 같은 HWM과 peer의 PAUSED 상태를
적용한다. ROUTER-ROUTER의 completion progress lane만 terminal reply와 error reply에 auto HWM,
manual `SNDHWM`·`RCVHWM`, LWM과 Core budget reservation을 적용하지 않는다. Accounted byte가
limit에 도달하면 receiver가 충분한 byte credit을
반환할 때까지 이후 write가 대기한다 — 이 제한 동작이
[backpressure](../glossary.ko.md#backpressure)다. 비어 있는 pipe에는
accounted 크기가 HWM보다 큰 message 한 건을 허용할 수 있다. 따라서 유효한 큰
message를 HWM이 작다는 이유만으로 모두 거절하지 않는다. 이 message도
`ZLINK_OPT_MAXMSGSIZE`를 만족해야 하며, 한 건을 허용한 뒤에는 이후 write가 대기한다.
`ZLINK_OPT_MAXMSGSIZE`가 무제한인 방향에서도 admission 시점에 전체 accounted 크기를 아는
complete message 한 건, 즉 single-part 또는 total-known message에만 이 예외를 적용한다.
Multipart record는 한 번의 호출로 제출되므로 caller가 나눠 보내며 쌓이는 public 조립 buffer는
없다. Core는 그 record 전체가 byte HWM 안에 들면 한 번에 pipe에 admission할 수 있고, 아니면 frame 단위로
판정한다([Auto HWM](../systems/06-auto-hwm.ko.md#message-처리-순서)). frame 단위로 판정하는 record에는 앞의
message가 모두 빠져 그 record만 남았을 때 마지막 frame에 이 예외를 적용한다. 가운데 frame까지의 합이
받는 쪽의 HWM을 넘으면 보내는 쪽은 성공을 받아도 받는 쪽은 받지 못한다. 한 part로 보내거나 받는 쪽의 HWM을 키운다. 어느 쪽이든 frame이 제한 없이 누적되지 않는다. 이 예외를 위해 known-total metadata나 transaction 전체 reservation을
추가하지 않는다.

PAIR·DEALER·ROUTER·STREAM에서 message의 accounted 크기만큼 자리가 없으면, 그 자리가 날 때까지
같은 peer로 보내는 뒤의 message도 받아들이지 않는다. 뒤의 message가 남은 자리에 들어갈 만큼
작아도 그렇다. HWM보다 큰 message의 자리는 앞의 message가 모두 pipe에서 빠졌을 때 난다.
그동안 뒤의 `NONE` 제출은 함께 기다리고, `DONTWAIT` 제출은 `ZLINK_SUBMIT_BACKPRESSURED`로
끝난다. 다른 peer로 보내는 message에는 영향이 없다. DEALER는 이렇게 막힌 peer를 건너뛰고 다른
후보를 고른다. 받아들일 후보가 하나도 없을 때만 `NONE`은 기다리고 `DONTWAIT`은
`ZLINK_SUBMIT_BACKPRESSURED`로 끝난다.

기다리던 `NONE` 제출이 시한이나 대상의 제거처럼 성공하지 못하고 끝나면 그 제출 때문에 생긴
막힘도 끝난다. 같은 peer를 막는 다른 message가 없으면 뒤의 message는 자기 크기로 자리를 판정한다.

`DONTWAIT`으로 거절된 message는 다르다. 그 message를 다시 보내지 않아도, 그 크기만큼 자리가 날
때까지 뒤의 message를 받아들이지 않는다. 자리가 나면 풀린다. WRITABLE은 그만한 자리가 나기 전에도
올 수 있다. `ZLINK_OPT_SNDTIMEO`가 0인 `NONE` 제출이 자리가 없어 거절될 때도 같은 막힘이 남지만,
대기 토큰은 만들지 않는다.

자리가 난 뒤 여러 thread의 제출 가운데 어느 것이 먼저 들어가는지는 정하지 않는다. Frame
단위로 판정하는 multipart record는 앞쪽 frame의 자리가 날 때마다 그렇다.

admission은 frame 단위로 charge한다. 일반 frame의 charge는 payload byte 수에
`sizeof(zlink_msg_t)`를 더한 값이므로 빈 frame도 비용이 0이 아니고, 작은 frame을 많이
보관한 pipe는 payload 합계보다 먼저 HWM에 도달한다. delimiter, join과 leave frame은
application payload가 없으므로 `sizeof(zlink_msg_t)` metadata 비용만 charge한다.
frame이 pipe에서 빠질 때 같은 charge를 되돌려 준다.

low water mark는 pipe가 대기 중인 writer에게 read credit을 돌려주는 byte 수준이다.
기본값은 해당 방향에 적용된 HWM의 `ceil(hwm_bytes / 2)`다. pipe는 low water mark
hint를 가질 수도 있다. hint는 그 기본값보다 낮을 때만 사용하며, 기본값 이상인 hint는
기본값을 그대로 둔다. HWM 이상인 hint는 `hwm_bytes - 1`로 clamp하고, clamp한 값이 `1`
미만이면 `1`로 만들므로 결과는 항상 `1 .. hwm_bytes - 1` 범위 안에 있다. hint `0`은
hint가 없다는 뜻이다. 무제한 HWM에는 low water mark가 없다.

Core는 보통 이 low water mark에서 credit을 묶어서 반환한다. sender가 실제 HWM에
도달한 경우에는 이미 읽힌 누적 byte를 직접 확인하고, 그 뒤 receiver가 현재 보이는 입력을
모두 읽으면 LWM 전에도 한 번 credit을 반환하고 대기 중인 writer를 깨울 수 있다. 이
복구는 HWM에 도달한 sender에만 적용하므로 낮은 queue depth의 정상 message마다
cross-thread command를 만들지 않는다. 기다리는 writer가 없는 pipe를 receiver가 비워도
wakeup을 보내지 않는다. 이 pipe 기준은 Framework의 receive 재개 기준과 별개다.

#### Network interface binding

`ZLINK_OPT_BINDTODEVICE`는 TCP 계열 transport(`tcp`, `tls`, `ws`, `wss`)의 OS socket을 지정한
network interface에 묶는다. 기본값은 interface binding이 없는 상태이며, `zlink_set_option()`에
`optval_ == NULL`, `optvallen_ == 0`을 넘기면 그 상태로 되돌린다. IPC와 inproc에는 적용하지 않는다.

- **적용 시점:** listener는 bind 전에, connecter는 connect 전에 적용한다. accept한 socket은
  listener의 binding을 이어받는다.
- **플랫폼 미지원:** 플랫폼이 interface binding을 지원하지 않으면 `zlink_set_option()`이 비어 있지
  않은 값을 `ZLINK_CONFIG_NOT_SUPPORTED`, `errno == ENOTSUP`로 거절하고 기존 값을 바꾸지 않는다.
- **OS 거부:** OS가 적용을 거부하면(없는 interface, 권한 부족 등) listener의 `zlink_bind()`는
  OS errno를 보존해 실패하고, bind result는 [오류 §6](../03-errors.ko.md#6-bind와-connect-result)의
  errno 매핑을 따른다. connecter는 그 연결 시도를 실패로 처리하고, 재연결 간격이 양수이면 그 간격 뒤에
  다시 시도한다.

#### 송신 재시도

submit retry는 `ENOTCONN`, `EHOSTUNREACH` 또는 `ECONNREFUSED`로 분류되는 local
submit 실패만 짧게 다시 시도한다. locally initiated paired endpoint의 blocking
submit은 pair 검증이 끝날 때까지 이 연결 오류를 재시도 대상으로 처리한다. 대기
예산이나 시도 횟수가 끝나면 마지막 시도의 연결 실패 errno를 보존해 공개 result로
정규화한다. `ENOTCONN`과 `EHOSTUNREACH`는 `ZLINK_SUBMIT_NOT_CONNECTED`,
`ECONNREFUSED`는 `ZLINK_SUBMIT_NOT_ADMITTED`로 반환한다.
`ZLINK_DONTWAIT` 호출, backpressure(`EAGAIN`), admission 거절, 인자 오류, request
submit 성공 뒤의 reply timeout은 retry 대상이 아니다.

### 전용 함수 (옵션 enum이 아님)

- **Routing ID**: `zlink_set_routing_id()` / `zlink_get_routing_id()`
- **TLS**: `zlink_set_tls_server()` / `zlink_set_tls_client()`
- **Subscribe/Unsubscribe**: `zlink_set_subscription()` / `zlink_unset_subscription()`

## 6. 함수

### zlink_socket

socket을 생성한다.

```c
ZLINK_EXPORT void *zlink_socket (void *context_, zlink_socket_type_t type_);
```

지정된 context 내에서 새 socket을 생성한다. `type_` 매개변수는 messaging pattern을
선택한다. Raw socket은 [§3](#3-pull-수신과-completion-모델)의 pull 함수를 사용한다.
STREAM은 bind 전용이며 첫 successful bind 전에 RAW나 PACKET receive mode를 명시적으로
선택한다. Socket은 context가 종료되기 전에 `zlink_close()`로 닫아야 한다.

**반환값:** 성공 시 socket 핸들, 실패 시 `NULL` (errno가 설정됨).

**에러:** socket 타입이 유효하지 않으면 `EINVAL`. 최대 socket 수에 도달하면
`EMFILE`. Context가 종료된 경우 `ETERM`.

**스레드 안전성:** Context에 대해 스레드 안전하다.

**참고:** `zlink_close`, `zlink_ctx_new`

---

### zlink_subscribe · zlink_xpub_recv

SUB·XSUB의 topic DATA record와 XPUB의 subscription event는 각각 전용 pull 함수로 받는다.
`zlink_subscribe`는 topic과 payload record 전체를 whole-message로 받고, `zlink_xpub_recv`는
`zlink_msg_t` 배열이 없는 구독 이벤트 리더다.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_subscribe (
  void *sub_,
  const zlink_routing_id_t **source_rid_out_,
  char *topic_id_buf_, size_t topic_id_capacity_, size_t *topic_id_len_out_,
  zlink_msg_t *parts_out_, size_t parts_capacity_, size_t *part_count_out_,
  zlink_recv_flags_t flags_);

ZLINK_EXPORT zlink_recv_result_t zlink_xpub_recv (
  void *xpub_,
  const zlink_routing_id_t **source_rid_out_,
  int *subscribed_out_,
  char *topic_id_buf_, size_t topic_id_capacity_, size_t *topic_id_len_out_,
  zlink_recv_flags_t flags_);
```

| 함수 | 필수 output | 선택 output | 성공 시 값 |
|---|---|---|---|
| `zlink_subscribe` | `topic_id_len_out_`, `parts_out_`, `part_count_out_` | `source_rid_out_` | SUB·XSUB source는 `NULL`, topic byte는 NUL 없이 복사, payload record 전체를 배열에 채움 |
| `zlink_xpub_recv` | `subscribed_out_`, `topic_id_len_out_` | `source_rid_out_` | subscribe `1`/unsubscribe `0`, peer RID와 topic byte |

필수 handle/output이 `NULL`이면 `ZLINK_RECV_INVALID_HANDLE`+`EFAULT`, 알 수 없는 flags bit는
`ZLINK_RECV_INVALID_STATE`+`EINVAL`이다. `NONE`의 timeout·종료와 DONTWAIT, parts 배열 소유권·capacity
초과(`ZLINK_RECV_BUFFER_TOO_SMALL`), 실패 시 output 불변 및 borrowed RID 수명은
[`zlink_recv` · `zlink_router_recv`](#zlink_recv-와-zlink_router_recv)의 공통 규칙을 따른다.

SUB·XSUB와 XPUB에서 `topic_id_capacity_`가 필요한 길이보다 작으면 필요한 길이만
`*topic_id_len_out_`에 쓰고 `ZLINK_RECV_BUFFER_TOO_SMALL`+`ENOBUFS`를 반환한다. Queue record와
다른 output은 그대로이므로 충분한 buffer로 재시도하면 같은 record를 정확히 한 번 받는다.
길이 0 topic은 capacity 0·NULL buffer로 성공하고 record를 소비한다. Positive capacity와 NULL
buffer는 실제 topic 길이와 관계없이 `ZLINK_RECV_INVALID_HANDLE`+`EFAULT`이며 비소비다.

Requester가 보낸 REQUEST의 reply는 어느 data recv 함수에도 나타나지 않고 REQUEST completion으로
queue에 들어간다. DEALER는 inbound typed REQUEST를 받거나 reply하는 socket이 아니다.

---

### zlink_recv 와 zlink_router_recv

한 record의 모든 part를 한 번의 호출로 caller-제공 배열에 받는다.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_recv (
  void *s_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);

ZLINK_EXPORT zlink_recv_result_t zlink_router_recv (
  void *router_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_reply_token_t *reply_token_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);
```

`zlink_recv`는 raw `PAIR`·`DEALER`를 지원하고, `zlink_router_recv`는 `ROUTER`를 지원한다. 다른
socket 타입은 `ZLINK_RECV_NOT_SUPPORTED`(`errno == ENOTSUP`)다. `parts_out_`·`part_count_out_`은
필수이고, `zlink_router_recv`는 `source_rid_out_`·`reply_token_out_`도 필수다. `zlink_recv`의
`source_rid_out_`은 선택이며 PAIR·DEALER는 `NULL`을 채운다.

| 함수 | 성공 시 값 |
|---|---|
| `zlink_recv` | `*part_count_out_` = record의 part 수, 각 슬롯은 caller-소유 part. PAIR·DEALER source RID는 `NULL` |
| `zlink_router_recv` | 위와 같고, DATA는 source logical RID와 token `0`, REQUEST는 같은 source RID와 Core가 만든 nonzero opaque reply token |

한 번의 성공은 record 하나(모든 part)를 **원자적으로** 소비한다. 성공 시 `parts_out_`의 앞
`*part_count_out_`개 슬롯이 각각 caller-소유 `zlink_msg_t`가 되며, caller는
[`zlink_multipart_close`](../02-message.ko.md#zlink_multipart_close)(또는 슬롯별
[`zlink_msg_close`](../02-message.ko.md#zlink_msg_close))로 정확히 한 번 닫는다. 슬롯은 호출 전에
초기화돼 있을 필요가 없다.

`parts_capacity_`가 record의 part 수보다 작으면 record를 **소비하지 않고** `*part_count_out_`에 필요한
part 수를 쓴 뒤 `ZLINK_RECV_BUFFER_TOO_SMALL`(`errno == ENOBUFS`)을 반환한다. `parts_out_` 슬롯과
다른 output은 그대로이므로 충분한 배열로 재시도하면 같은 record를 정확히 한 번 받는다(ROUTER에서 그
사이 source pipe가 선택에서 물러난 경우는 [ROUTER §10.1](07-router.ko.md#101-선택-route-관찰)이 정한 예외다). record 원자성
때문에 부분 record 상태(절반만 채워진 시퀀스)는 존재하지 않는다.

`flags_`는 `NONE` 또는 `DONTWAIT`만 허용하며 알 수 없는 bit는 `ZLINK_RECV_INVALID_STATE`
(`errno == EINVAL`)다. `DONTWAIT`은 받을 record가 없으면 곧바로 `ZLINK_RECV_NO_DATA`
(`errno == EAGAIN`)를 돌려주고, record가 도착하면 전체 record를 받는다(절반 record는 없다).
`NONE`은 호출 진입 시 `ZLINK_OPT_RCVTIMEO`를 스냅샷한다 — 기본 1,000 ms, `0`은 즉시, `-1`은 무한
대기이고, 만료하면 `ZLINK_RECV_NO_DATA`(`errno == EAGAIN`)다. Context가 종료되면
`ZLINK_RECV_TERMINATED`(`errno == ETERM`), socket이 shutdown이면 `ZLINK_RECV_INVALID_STATE`
(`errno == ESHUTDOWN`)다. 모든 실패는 output과 message 내용을 바꾸지 않는다.

수신 소비자 규칙은 [§3](#3-pull-수신과-completion-모델)을 따른다. 돌려준 source RID view는 **같은 socket에서 진입이 허용된
다음 data recv에 진입하거나 socket을 close할 때까지** 유효하다 — 다른 socket의 recv, poller wait, completion recv,
monitor recv는 이 view를 무효화하지 않는다. 더 오래 보관하려면 receive 직후 owned RID로 복사한다.
`reply_token_out_`의 token은 wire sequence가 아니며 application은 해석·생성·변경하지 않는다.

---

### zlink_close

socket을 닫고 자원을 해제한다.

```c
ZLINK_EXPORT zlink_close_result_t zlink_close (void *s_);
```

socket을 닫고 관련된 모든 자원을 해제한다. 송신 대기열에 남아 있는 message는
`ZLINK_OPT_LINGER` 설정에 따라 폐기되거나 송신된다.

보낼 것을 다 보낸 연결은 보내기를 먼저 끝내고, peer가 닫을 때까지 받은 자료를 버린 뒤
닫는다. 기다리는 시간은 남은 `ZLINK_OPT_LINGER`와 1초 가운데 짧은 쪽이고, `-1`이면 1초,
`0`이면 기다리지 않는다. Peer가 그 시간 안에 받지 않은 message는 전달되지 않을 수 있다.
그 연결에 필요한 transport나 protocol handshake가 아직 끝나지
않았으면 바로 닫는다. 여러 연결의 기다림은 함께 흐르며 더해지지 않는다. `zlink_close` 호출은 이 시간을 기다리지 않는다.

`ROUTER`끼리의 연결은 connection 두 개를 쓴다. 상대가 Completion connection의 끝을 먼저 받아도 Application connection에 남은 message는 계속 받는다. 자세한 규칙은 [ZMP §4.1](../protocol/01-zmp.ko.md#41-request-reply-lane)이 정한다.

공개 핸들은 계층적 계약을
따른다: hot-path send 작업은 여러 thread에서 동시 호출이 가능하고, 저빈도
제어 경로는 정확성을 위해 직렬화되며, close/destroy는 엄격한 lifecycle gate를
사용한다. 다른 thread에서 동일 핸들에 대해 API 호출이 진행 중이면 `errno=EBUSY`로
실패한다. close가 accepted된 뒤 새 API 진입은 `errno=ESHUTDOWN`으로 실패한다.
Close는 pending operation과 application이 아직 꺼내지 않은 completion·packet을 내부에서
정리한다. Caller가 결과나 payload를 필요로 하면 close 전에 queue를 비워야 한다.
Socket이 bind한 endpoint는 `zlink_unbind`와 같은 규칙으로 close가 반환하기 전에 해제되어
같은 주소를 즉시 다시 bind할 수 있다.

**반환값:** 성공 시 `ZLINK_CLOSE_OK`, 실패 시 `zlink_close_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**에러:** pointer가 유효하지 않으면 `EFAULT`, opaque value가 stale 상태이면 `ESTALE`.
다른 작업이 진행 중이면 `EBUSY`. 같은 handle에 close가 이미 accepted됐으면(두 번째 close 포함)
`ESHUTDOWN`.

**참고:** `zlink_socket`

---

### zlink_set_option

공통 옵션을 설정한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_option (void *handle_,
                      zlink_option_t option_,
                      const void *optval_,
                      size_t optvallen_);
```

공통 옵션을 설정한다. `handle_`은 지원하는 raw socket이다(discovery 구성은 Core 밖의 계층이 소유한다 — [runtime boundary](../08-runtime-boundary.ko.md)).
`option_` 매개변수는 `zlink_option_t` enum 값이다. `optval_`
pointer는 값을 제공하고 `optvallen_`은 크기를 byte 단위로 지정한다.
`ZLINK_OPT_SNDHWM`과 `ZLINK_OPT_RCVHWM`은 정확한 `uint64_t` 값을 요구한다.

설정 시점은 각 option 계약을 따른다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`, 실패 시 `zlink_config_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**에러:** 옵션을 알 수 없거나 값이 범위를 벗어나거나 byte-count option의 크기가
정확하지 않으면 `EINVAL`. Context가 종료된 경우 `ETERM`.

**참고:** `zlink_get_option`

---

### zlink_get_option

공통 옵션을 조회한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_get_option (void *handle_,
                      zlink_option_t option_,
                      void *optval_,
                      size_t *optvallen_);
```

공통 옵션의 현재 값을 가져온다. `handle_`은 지원하는 raw socket이다. 두 HWM
byte-count option에는 `uint64_t` output buffer가 필요하고, 호출할 때
`*optvallen_`이 정확히 `sizeof(uint64_t)`여야 한다. 더 큰 임시 buffer나 이전
4-byte 크기를 포함해 그 밖의 크기는 값을 잘라 쓰거나 일부만 채우지 않고
`ZLINK_CONFIG_INVALID_ARGUMENT`와 `errno == EINVAL`로 실패한다. 성공하면
`*optvallen_`은 `sizeof(uint64_t)`를 유지한다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`, 실패 시 `zlink_config_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_set_option`

---

### zlink_socket_set_receive_flow_state

이 socket의 receive-flow 상태를 설정하고 peer type별 Core control 경로로 동기화한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_socket_set_receive_flow_state (
  void *handle_, zlink_receive_flow_state_t state_);
```

`state_`를 socket 전체의 receive-flow 상태로 저장하고 모든 ready DEALER·ROUTER peer에게
보낸다. Count `1`인 DEALER-DEALER·DEALER-ROUTER에는 single Application connection의 Core
control 경로를, count `2`인 ROUTER-ROUTER에는 Completion connection을 사용한다. 이 호출은 socket을 소유한
runtime thread가 local 상태를 저장한 시점에 완료되며 peer가 관측할 때까지
기다리지 않는다. 현재 상태를 다시 설정하면 성공하고 새로 보내는 것은 없다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`이며 현재 상태를 다시 설정한 경우도
포함한다. DEALER·ROUTER가 아닌 socket 유형은 `ZLINK_CONFIG_NOT_SUPPORTED`를
반환하고 기존 byte HWM과 transport backpressure를 그대로 유지한다. 전체 결과
표는 [Errors](../03-errors.ko.md)가 소유한다.

**참고:** `zlink_monitor_status`

---

### zlink_set_routing_id

socket의 routing identity를 설정한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_routing_id (void *handle_,
                           const void *data_,
                           size_t size_);
```

raw socket의 routing ID를 설정한다. 길이는 1..255 bytes이며 값은 binary-safe하다. bind 또는 connect 전에
설정한다. 다른 핸들 종류는
`ZLINK_CONFIG_NOT_SUPPORTED`, `errno == ENOTSUP`이다. raw `STREAM`은 예외다 —
Core가 연결별 4-byte routing ID를 발급하므로 이 함수로 설정하면
`ZLINK_CONFIG_INVALID_ARGUMENT`, `errno == EINVAL`로 거절한다.
caller가 routing ID를 설정하지 않으면 Core는 socket 생성 시 RFC 4122 UUID v4 bit layout의 16-byte binary
routing ID를 발급한다. 이 기본값은 UUID 문자열이 아니라 raw 16 bytes다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`, 실패 시 `zlink_config_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_get_routing_id`

---

### zlink_get_routing_id

socket의 routing identity를 조회한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_get_routing_id (void *handle_,
                           zlink_routing_id_t *out_);
```

raw socket에 설정되었거나 Core가 자동 발급한 routing ID를 caller-owned `zlink_routing_id_t`에 복사한다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`, 실패 시 `zlink_config_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_set_routing_id`

---

### zlink_set_tls_server

서버 측 TLS를 구성한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_tls_server (void *handle_,
                           const char *cert_,
                           const char *key_,
                           int require_client_cert_);
```

server socket에 TLS 인증서, 개인 키를 설정하고, client 인증서 요구 여부를
지정한다.

이 함수는 raw socket handle에 적용되며 socket type을 가리지 않는다 — 설정한 값은 그 socket이
`tls://`·`wss://` endpoint를 bind할 때 쓰인다. `cert_`나 `key_`가 NULL이면
`ZLINK_CONFIG_INVALID_HANDLE`, `errno == EFAULT`이고, `require_client_cert_`는 `0` 또는 `1`만
허용한다(그 밖의 값은 `ZLINK_CONFIG_INVALID_ARGUMENT`, `EINVAL`). raw socket이 아닌 핸들은
[§2 스레드 안전성](#2-스레드-안전성)의 handle 오류로 실패한다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`, 실패 시 `zlink_config_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_set_tls_client`, `zlink_bind`

---

### zlink_set_tls_client

클라이언트 측 TLS를 구성한다.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_tls_client (void *handle_,
                           const char *ca_cert_,
                           const char *hostname_,
                           int trust_system_);
```

client socket에 CA 인증서, hostname(SNI 및 인증서 검증용), 시스템 CA
저장소 신뢰 여부를 설정한다.

이 함수는 raw socket handle에 적용되며 socket type을 가리지 않는다 — 설정한 값은 그 socket이
`tls://`·`wss://` endpoint에 connect할 때 쓰인다. `ca_cert_`나 `hostname_`이 NULL이면
`ZLINK_CONFIG_INVALID_HANDLE`, `errno == EFAULT`이고, `trust_system_`은 `0` 또는 `1`만
허용한다(그 밖의 값은 `ZLINK_CONFIG_INVALID_ARGUMENT`, `EINVAL`). raw socket이 아닌 핸들은
[§2 스레드 안전성](#2-스레드-안전성)의 handle 오류로 실패한다.

**반환값:** 성공 시 `ZLINK_CONFIG_OK`, 실패 시 `zlink_config_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_set_tls_server`, `zlink_connect`

---

### zlink_bind

socket을 주소에 binding한다.

```c
ZLINK_EXPORT zlink_bind_result_t zlink_bind (void *s_, const char *addr_);
```

socket을 local endpoint에 binding한다. endpoint 문자열은
`transport://address` 형식을 사용하며, 지원되는 `transport`는 다음과 같다:

- `tcp://interface:port` 또는 `tcp://*:port`
- `inproc://name` (process 내 직접 연결, in-process transport)
- `ipc://pathname` (process 간; `ZLINK_HAVE_IPC` build에서만, Windows 제외)
- `ws://interface:port` (WebSocket)
- `wss://interface:port` (TLS 위의 WebSocket; `ZLINK_HAVE_WSS` build에서만)
- `tls://interface:port` (TLS 암호화 TCP; `ZLINK_HAVE_TLS` build에서만)
- `udp://interface:port` (접속 토큰 UDP; STREAM PACKET mode bind 전용, `ZLINK_HAVE_UDP` build에서만, [STREAM §4.1](08-stream.ko.md#41-udp-endpoint와-비신뢰-송신))

IP 기반 bind 주소의 주소 부분은 숫자 IP 주소로 먼저 해석한다. 해석되면 NIC의 주소 조회나
DNS 조회 없이 그 주소를 사용한다. 숫자 IP 주소가 아니면 NIC 이름으로 조회하고, 해당 NIC가
없으면 허용된 주소 이름 해석을 수행한다. `*`의 전체 interface 지정과 IPv6 주소의 대괄호
표기는 그대로 지원한다.

socket은 여러 endpoint에 binding할 수 있다. TCP의 경우 port 0을 지정하면
시스템이 임시 port를 할당한다. 실제 endpoint를 가져오려면
`ZLINK_OPT_LAST_ENDPOINT`를 사용한다.

**반환값:** 성공 시 `ZLINK_BIND_OK`, 실패 시 `zlink_bind_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**에러:** 주소가 이미 사용 중이면 `EADDRINUSE`. interface가 존재하지 않으면
`EADDRNOTAVAIL`. `transport`가 지원되지 않으면 `EPROTONOSUPPORT`.

**참고:** `zlink_connect`, `zlink_unbind`

---

### zlink_connect

socket을 원격 주소에 연결한다.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_connect (void *s_, const char *addr_);
```

socket을 원격 endpoint에 연결한다. STREAM은 bind 전용이며
[STREAM §2](08-stream.ko.md#2-생성-bind와-option)가 결과를 정한다. endpoint 형식은 `zlink_bind()`와
동일하다. socket은 여러 endpoint에 연결할 수 있으며, peer가 사용 불가능해지면
library가 자동으로 재연결을 처리한다.

**반환값:** 성공 시 `ZLINK_CONNECT_OK`, 실패 시 `zlink_connect_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_bind`, `zlink_disconnect`, `zlink_socket_connection_attempts_snapshot`

---

### zlink_socket_connection_attempts_snapshot

connect로 등록한 연결마다 현재 연결 상태와 최근 실패 결과를 조회한다.

```c
typedef enum zlink_connection_attempt_state_t {
  ZLINK_CONNECTION_CONNECTING     = 0, /* 아직 성공·실패 결과가 없다 */
  ZLINK_CONNECTION_CONNECTED      = 1, /* 이 등록의 Core 연결이 준비되어 있다 */
  ZLINK_CONNECTION_ATTEMPT_FAILED = 2  /* 준비된 연결이 없고 최근 시도가 실패했다 */
} zlink_connection_attempt_state_t;

typedef enum zlink_connection_failure_kind_t {
  ZLINK_CONNECTION_FAILURE_NONE             = 0,
  ZLINK_CONNECTION_FAILURE_REFUSED          = 1, /* 상대가 연결을 거부했다(ECONNREFUSED 등) */
  ZLINK_CONNECTION_FAILURE_ENDPOINT_MISSING = 2, /* IPC 경로가 없다(ENOENT) */
  ZLINK_CONNECTION_FAILURE_TIMED_OUT        = 3, /* Core의 connect·handshake 기한이 지났다 */
  ZLINK_CONNECTION_FAILURE_UNREACHABLE      = 4, /* network·host에 닿지 않는다 */
  ZLINK_CONNECTION_FAILURE_NAME_RESOLUTION  = 5, /* 주소 해석에 실패했다 */
  ZLINK_CONNECTION_FAILURE_AUTH_FAILED      = 6, /* TLS 인증이 실패했다 */
  ZLINK_CONNECTION_FAILURE_PROTOCOL_FAILED  = 7, /* Core protocol·TLS·WS handshake가 실패했다 */
  ZLINK_CONNECTION_FAILURE_CONNECTION_LOST  = 8, /* 준비된 연결이 끝났다 */
  ZLINK_CONNECTION_FAILURE_OTHER            = 9
} zlink_connection_failure_kind_t;

typedef enum zlink_connection_failure_stage_t {
  ZLINK_CONNECTION_STAGE_NONE           = 0,
  ZLINK_CONNECTION_STAGE_RESOLVE        = 1,
  ZLINK_CONNECTION_STAGE_TRANSPORT      = 2,
  ZLINK_CONNECTION_STAGE_TLS            = 3,
  ZLINK_CONNECTION_STAGE_WEBSOCKET      = 4,
  ZLINK_CONNECTION_STAGE_CORE_HANDSHAKE = 5,
  ZLINK_CONNECTION_STAGE_ESTABLISHED    = 6
} zlink_connection_failure_stage_t;

typedef struct zlink_connection_failure_t {
  uint32_t kind;             /* zlink_connection_failure_kind_t */
  uint32_t stage;            /* zlink_connection_failure_stage_t */
  int32_t normalized_errno;  /* 진단용. 0이면 없음 */
  uint32_t disconnect_reason; /* CONNECTION_LOST일 때 Monitoring의 disconnect reason */
} zlink_connection_failure_t;

typedef struct zlink_connection_attempt_t {
  size_t endpoint_offset;    /* endpoint_bytes_out_ 안의 시작 위치 */
  size_t endpoint_length;    /* NUL을 뺀 UTF-8 byte 수 */
  uint64_t intent_id;        /* 0이 아닌 opaque 값. 동등성만 비교한다 */
  uint64_t revision;         /* 0이 아닌 opaque 값. 동등성만 비교한다 */
  uint64_t last_failure_id;  /* 실패가 없으면 0. 동등성만 비교한다 */
  uint32_t state;            /* zlink_connection_attempt_state_t */
  zlink_connection_failure_t last_failure;
} zlink_connection_attempt_t;

ZLINK_EXPORT zlink_config_result_t zlink_socket_connection_attempts_snapshot (
  void *s_,
  zlink_connection_attempt_t *attempts_out_,
  size_t capacity_,
  size_t *attempt_count_out_,
  char *endpoint_bytes_out_,
  size_t endpoint_bytes_capacity_,
  size_t *endpoint_bytes_required_out_);
```

**Core는 성공한 `zlink_connect()` 등록(intent)마다 연결 상태와 최근 실패 결과를 보존하고, 이 함수가
그 사실의 정본이다.** 행 하나는 성공한 `zlink_connect()` 호출 하나(intent)다. 같은 endpoint로 여러 번
connect하면 행도 여럿이며 `intent_id`로 구분한다. 각 intent는 transport와 관계없이 자기 physical 연결을 따로 가진다.
같은 endpoint 문자열로 다시 connect해도 기존 연결을 함께 쓰지 않는다. 연결된 peer의 routing id가 같으면
`ZLINK_OPT_RID_DUPLICATE_POLICY`가 정한 대로 처리한다.
주소 해석 결과나 physical pipe·lane은 행을 나누지 않는다. 같은 intent의 자동 재연결은 같은 행의
수명에 속한다.

- **상태.** 행은 `zlink_connect()`가 성공을 반환하기 전에 `CONNECTING`으로 생긴다. 주소 해석, transport
  연결, TLS·WebSocket, Core protocol handshake와 필요한 lane 준비가 모두 끝나 Core 연결이 준비되면
  `CONNECTED`다. Transport `ZLINK_EVENT_CONNECTED`는 이 준비가 아니다. 시도가 실패하거나 준비된 연결이 끝나
  쓸 수 있는 연결이 없으면 `ATTEMPT_FAILED`이며, 그 원인을 `last_failure`에 남긴다. 같은 시도의 다른 주소
  후보나 필수 lane이 아직 진행 중이면 실패를 게시하지 않는다. 쓸 수 있는 연결이 남아 있는 동안 교체
  시도 하나의 실패로 상태를 `ATTEMPT_FAILED`로 바꾸지 않는다.
- **실패는 새 성공까지 남는다.** `ATTEMPT_FAILED`는 진행 중인 physical 시도의 유무가 아니라 지금 쓸 수
  있는 연결이 없고 마지막 결과가 실패라는 뜻이다. Core는 intent와 설정이 허락하는 자동 재연결을 계속하며,
  재연결을 예약하거나 시작해도 상태를 `CONNECTING`으로 되돌리지 않는다. 다음 연결 준비가 성공하면
  `CONNECTED`가 된다. 실패는 intent 제거·lease 만료·상대 process의 영구 부재를 뜻하지 않는다.
- **식별자.** `intent_id`는 intent의 수명마다 새 값이다. 명시적 `zlink_disconnect()` 뒤 같은 endpoint로
  다시 connect한 intent는 새 `intent_id`를 받는다. `revision`은 행의 관찰 가능한 내용이 바뀔 때마다 새
  값이다. `last_failure_id`는 실패가 확정될 때마다 새 값이며 성공해도 지우지 않는다. 그래서 caller는 두
  snapshot 사이에 실패 뒤 성공이 일어났어도 실패를 놓치지 않는다. 세 값은 같은 socket 수명에서 다시 쓰지
  않으며 caller는 크기나 순서를 해석하지 않는다.
- **원인.** `kind`와 `stage`는 Core가 platform 오류를 정규화한 닫힌 값이다. TLS 인증 실패는
  `AUTH_FAILED`·`TLS`, Core handshake 기한 초과는 `TIMED_OUT`·`CORE_HANDSHAKE`, 준비된 연결의 종료는
  `CONNECTION_LOST`·`ESTABLISHED`다. `normalized_errno`와 `disconnect_reason`은 진단용이며 binding과
  상위 계층은 원인을 다시 분류하지 않는다. IPC의 `ENDPOINT_MISSING`은 intent가 없다는 뜻의
  `ZLINK_CONNECT_NOT_FOUND`와 다르다.
- **제거.** 성공한 [`zlink_disconnect()`](#zlink_disconnect)와 socket close는 행을 제거한다. 행 제거를 실패로 바꾸지 않으며,
  제거된 intent의 늦은 시도 결과는 새 intent의 행을 바꾸지 않는다. `zlink_connect()` 자체가 실패하면 행을
  남기지 않는다.
- **조회.** Snapshot은 행 전체를 한 시점의 일관된 값으로 반환하며 monitor 생성·event 소비·monitor queue
  유실과 무관하다. Endpoint는 `endpoint_bytes_out_`에 NUL로 끝나는 문자열로 이어 쓰고 각 행의
  `endpoint_offset`·`endpoint_length`가 가리킨다. 비동기 시도의 실패는 조회의 실패가 아니므로 조회는
  `ZLINK_CONFIG_OK`이고 행이 실패를 담는다.
- **변경 통지.** 행이 추가·제거되거나 내용이 바뀌면 `ZLINK_POLLCONNECT`가 준비된다
  ([Polling §3](../05-polling.ko.md#3-source-종류와-readiness)). 이 readiness는 level이며, 그 변경까지 반영한
  snapshot이 성공할 때 해제된다. Snapshot과 경합한 후속 변경은 readiness를 남긴다. Socket마다 이 snapshot과
  `ZLINK_POLLCONNECT`의 관찰자는 하나만 둔다.
- `capacity_`나 `endpoint_bytes_capacity_`가 모자라면 필요한 행 수와 byte 수(NUL 포함)를
  `*attempt_count_out_`·`*endpoint_bytes_required_out_`에 쓰고 `ZLINK_CONFIG_BUFFER_TOO_SMALL`을 반환하며
  readiness를 해제하지 않는다. 일부만 쓰는 성공은 없다. 성공하면 행 수와 쓴 byte 수를 쓴다. 행이 없으면
  0으로 성공한다. 두 count output pointer는 필수다. 각 출력 buffer는 대응 용량이 0이면 NULL일 수 있으며,
  NULL·0 크기 조회도 위 용량 부족 규칙을 따른다. 필수 pointer가 NULL이거나 양수 용량의 buffer가 NULL이면
  `ZLINK_CONFIG_INVALID_HANDLE`, connect를 지원하지 않는 socket(bind 전용 STREAM 포함)은
  `ZLINK_CONFIG_NOT_SUPPORTED`다. Close가 먼저 socket을 점유했으면 `ZLINK_CONFIG_INVALID_STATE`(`ESHUTDOWN`),
  이미 유효하지 않은 handle이면 `ZLINK_CONFIG_INVALID_HANDLE`이며, context 종료는 기존 config lifecycle 분류를 따른다.

**참고:** `zlink_connect`, `zlink_disconnect`, [ROUTER §10.1](07-router.ko.md#101-선택-route-관찰)

---

### zlink_unbind

socket의 주소 binding을 해제한다.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_unbind (void *s_, const char *addr_);
```

이전에 설정된 binding을 제거한다. Transport에 관계없이 호출이 반환하기 전에 endpoint 해제가
완료되어, 같은 주소를 즉시 다시 bind할 수 있다. 이전 listener가 남아 있는 상태에서 겉보기
rebind가 성공하는 일은 없다.

**반환값:** 성공 시 `ZLINK_CONNECT_OK`, 실패 시 `zlink_connect_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_bind`

---

### zlink_disconnect

socket의 원격 주소 연결을 해제한다.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_disconnect (void *s_, const char *addr_);
```

이전에 설정된 연결을 제거한다.

성공한 `zlink_disconnect(endpoint)`는 그 endpoint 문자열로 등록된 local 연결 등록과 자동 재연결 intent를 모두 제거하고,
그 intent들의 연결을 모두 닫는다. 그 intent들의 [연결 상태 행](#zlink_socket_connection_attempts_snapshot)도 함께 없어진다. 이후의 새 submit은
제거된 연결을 admission 대상으로 다시 선택하지 않는다. 제거된 연결의 physical 자원 정리(비동기)와 뒤이은
`zlink_connect(endpoint)`가 시작하는 새 연결 시도는 겹칠 수 있으며, 새 시도의 진행은 monitor event 소비나 이전
연결의 terminal edge 관찰을 조건으로 하지 않는다(05-polling §3 command progress). 원격 ROUTER에 남아 있는 같은
RID의 등록은 §4 RID duplicate policy(REJECT/HANDOVER)로 처리한다. 제거된 연결에 admit되어 있던 REQUEST의
명시적 endpoint·logical RID 제거 결과는 §6 completion 표를 따른다. 그 밖의 제출 시점 pair 종료나
선택 해제 처리는 [Request와 reply](#request와-reply)를 따른다.

**반환값:** 성공 시 `ZLINK_CONNECT_OK`, 실패 시 `zlink_connect_result_t` 값. `zlink_errno()`는 진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_connect`

---

### zlink_disconnect_rid

socket에 연결된 peer를 routing id로 찾아 종료한다.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_disconnect_rid (
  void *s_,
  const zlink_routing_id_t *peer_rid_);
```

`peer_rid_`는 비어 있으면 안 된다. 성공하면 해당 peer pipe는 비동기
종료 절차에 들어간다. 성공 반환은 remote peer가 종료 이벤트를 이미
처리했다는 뜻이 아니다.

ROUTER와 STREAM은 routing map을 사용해 대상을 찾는다. STREAM에서는
`peer_rid_`가 반드시 4-byte 연결 routing id여야 한다. 그 외 socket은
현재 연결된 pipe의 source routing id snapshot에서 일치하는 peer를 찾는다.
동일한 routing id가 둘 이상이면 대상을 확정할 수 없으므로 실패한다.

이 함수는 지금 이어진 연결만 끝낸다. `zlink_connect()`로 만든 연결 등록, 자동 재연결 intent와
[연결 상태 행](#zlink_socket_connection_attempts_snapshot)은 남는다. 자동 재연결이 켜져 있으면 Core가 같은 주소로 다시 연결한다. 등록까지 없애려면
`zlink_disconnect(endpoint)`를 호출한다. `zlink_bind()`로 받아들인 연결에는 local 연결 등록이 없으며, 다시
이어질지는 상대의 연결 등록이 정한다.

연결이 실제로 끝나는 때는 transport에 따라 다르다. TCP에서는 이미 받아들인 출력을 transport에 넘긴 뒤에
끝나므로, 상대가 읽지 않으면 그만큼 늦어진다. inproc에서는 대기 중인 record가
소진되기를 기다리지 않고 종료를 시작하며, 상대가 그 종료를 처리할 때까지 queue에 남아 있는 record는 버려진다.

**반환값:** 성공 시 `ZLINK_CONNECT_OK`. 대상 없음은
`ZLINK_CONNECT_NOT_FOUND`, 중복 routing id는 `ZLINK_CONNECT_CONFLICT`,
lifecycle 소유권 충돌은 `ZLINK_CONNECT_BUSY`다. `zlink_errno()`는
진단용 내부 errno를 그대로 유지한다.

**참고:** `zlink_disconnect`, `ZLINK_OPT_RID_DUPLICATE_POLICY`

---

### Whole-message send와 pending admission

PAIR·DEALER처럼 Core가 논리 target을 고르는 socket은 `zlink_send()`를 사용한다.
ROUTER·STREAM처럼 caller가 routing ID를 지정하는 socket은 `zlink_send_rid()`를 사용한다.
물리 connection ID나, 같은 방향 queue를 다시 만들 때 이전 것과 구분하는
[generation](../glossary.ko.md#generation)은 public target이 아니다. PUB·XPUB의
`zlink_publish()`는 completion 대상이 아니다.

```c
ZLINK_EXPORT zlink_submit_result_t zlink_send (
  void *s_, zlink_msg_t *parts_, size_t part_count_,
  zlink_send_flags_t flags_, void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_send_rid (
  void *s_, const zlink_routing_id_t *target_rid_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  void *user_context_, zlink_completion_id_t *completion_id_out_);
```

한 번의 호출이 `parts_` 배열(길이 `part_count_`)을 **record 하나로 원자적으로** 제출한다. 성공·실패와
관계없이 모든 입력 슬롯의 msg를 소비해 빈 initialized 상태로 둔다. 부분 제출 상태는 존재하지 않으며,
실패하면 record 전체가 admission되지 않은 것이므로 재시도는 보관한 record 전체를 다시 제출한다
(whole-record 재시도). `part_count_`는 양수여야 하며 `0`은 `ZLINK_SUBMIT_INVALID_ARGUMENT`,
`errno == EINVAL`이다. 필수 인자가 `NULL`이면 `errno == EFAULT`다. STREAM은 `part_count_ == 1`만
허용하고 그 밖은 `ZLINK_SUBMIT_NOT_SUPPORTED`, `errno == ENOTSUP`이며, 유효한 RID로 보내는 길이 0
part는 그 peer 연결을 끊는다([STREAM 송신 계약](08-stream.ko.md#4-routed-send)). Core는 각 record를
다른 record의 part가 끼어들지 않도록 원자적으로 admission하며, 여러 thread가 같은 socket에 독립된
record를 동시에 제출할 수 있다(미완성 record 상태가 없으므로 thread별 sequence 규칙이 없다).

`flags_`는 `NONE` 또는 `DONTWAIT`만 허용한다. 알 수 없는 bit는 `ZLINK_SUBMIT_INVALID_ARGUMENT`,
`errno == EINVAL`이다. `completion_id_out_`은 선택 output이며 non-NULL이면 다른 validation 전에
`0`으로 초기화한다. `user_context_`는 `DONTWAIT`에서만 non-NULL을 허용한다. `NONE`의 non-NULL
context는 `ZLINK_SUBMIT_INVALID_ARGUMENT`, `errno == EINVAL`이다. Core는 context pointer를 읽거나
해제하지 않으며 caller는 completion을 receive·close하거나 socket을 폐기할 때까지 pointee의
수명을 유지한다. `DONTWAIT` SEND 제출이 실패해도 `user_context_`와 `completion_id_out_`이 모두 NULL이면
Core는 대기 토큰을 등록하지 않는다. 호출은 그대로 `ZLINK_SUBMIT_BACKPRESSURED`, `errno == EAGAIN`을
반환하며 완료 예약과 WRITABLE record는 만들어지지 않는다. REQUEST는 같은 상황에서도 대기 토큰과 WRITABLE record를 유지한다.

| 호출 결과 | submit 반환 | 완료 ID | 후속 completion |
|---|---|---:|---|
| `NONE` local send queue admission | `ZLINK_SUBMIT_OK` | 0 | 없음 |
| `DONTWAIT` 즉시 admission | `ZLINK_SUBMIT_OK` | 0 | 없음 |
| `DONTWAIT` backpressure 또는 target 준비 전 | `ZLINK_SUBMIT_BACKPRESSURED`, `EAGAIN` | nonzero 대기 토큰 | WRITABLE 한 건 |
| STREAM RID에 route 없음 | `ZLINK_SUBMIT_NOT_CONNECTED`, `EHOSTUNREACH` | 0 | 없음 |
| STREAM `NONE`이 기다리는 중에 물리 연결이 끊김 | `ZLINK_SUBMIT_NOT_CONNECTED`, `ENOTCONN` | 0 | 없음 |
| ROUTER directed send에서 route 없음 | [ROUTER option §5](07-router.ko.md#5-router-option) | §5 | §5 |
| completion reservation 상한 초과 | `ZLINK_SUBMIT_BACKPRESSURED`, `EAGAIN` | 0 | 없음 |
| validation·target 실패 | 해당 submit result | 0 | 없음 |

`NONE`은 호출 진입 시 `ZLINK_OPT_SNDTIMEO`를 snapshot하고 local send queue admission까지
기다린다. 기본값은 1,000 ms, `0`은 즉시, `-1`은 무한 대기다. 만료하면
`ZLINK_SUBMIT_BACKPRESSURED`, `errno == EAGAIN`, ID `0`, completion 없음으로 실패한다.
DEALER의 알려진 peer가 모두 weight `0`인 `NONE` 제출은 `ZLINK_SUBMIT_NOT_ADMITTED`,
`errno == ECONNREFUSED`, ID `0`으로 끝난다.
`DONTWAIT`은 기다리지 않고 admission을 한 번만 시도한다. 즉시 admission되면 ID `0`이고
completion이 없다. HWM·byte credit·flow pause에 의한 backpressure이거나 target이 존재하지만 아직
준비되지 않은 경우(transport pair 미준비, peer weight 0, connect 직후 peer가 0개인 DEALER)에는
`ZLINK_SUBMIT_BACKPRESSURED`, `errno == EAGAIN`과 함께 nonzero 대기 토큰을 `completion_id_out_`에
반환한다. Core는 토큰, target과 `user_context_`만 유지하고 payload는 보관하지 않는다. 모든 입력
슬롯은 다른 결과와 같이 소비되므로 caller는 자신이 보관한 record 전체로 다시 제출한다. STREAM의 RID에 연결이 없으면 즉시 `ZLINK_SUBMIT_NOT_CONNECTED`, `errno == EHOSTUNREACH`,
ID `0`이며 토큰을 만들지 않는다. ROUTER directed send의 route 없음 결과는
[ROUTER option §5](07-router.ko.md#5-router-option)를 따른다.

REQUEST completion과 대기 토큰은 socket당 65,536개의 unified completion reservation을 공유한다.
SEND는 `DONTWAIT`이 대기 토큰을 반환할 때만 slot을 예약하고, REQUEST는 admission되어
nonzero REQUEST ID를 반환할 때와 대기 토큰을 반환할 때 예약한다.
`user_context_`와 `completion_id_out_`이 모두 NULL인 `DONTWAIT` SEND는 slot을 예약하지 않는다. Slot은 reservation부터
`zlink_completion_recv()`가 record를 queue에서 제거할 때까지 유지한다. Socket close가 unread
record를 정리하면 함께 해제한다. 상한이 차면 Core는 operation을 접수하지 않고 모든 입력 슬롯을
소비한다. 이때 SEND `DONTWAIT`과 REQUEST는 모두 `ZLINK_SUBMIT_BACKPRESSURED`, `errno == EAGAIN`,
ID `0`이다. 대기 토큰이 없으므로 caller는 completion을 받아 reservation을 반환한 뒤 다시 제출한다.

대기 토큰은 **그 제출을 거절한 자원이 회복될 때** 깨어난다 — SEND와 physical backpressure로 거절된
REQUEST는 target의 write credit, correlation work·count 한도로 거절된 REQUEST는 그 pair의 reservation
반환([Request와 reply](#request와-reply))이다. 다른 자원의 회복이나 socket 수준 readiness는 이 조건을
대신하지 않는다. 그때 Core는 `ZLINK_COMPLETION_WRITABLE` record 한 건을 completion queue에 넣는다. Record의 `completion_id`는 토큰, `user_context`는 submit 값,
`send_result`는 `ZLINK_SEND_ADMITTED`, `send_terminal_errno`는 `0`이며 `peer_rid`는 ROUTER·STREAM에서
submit RID, PAIR·DEALER에서 empty다. 이 record를 아직 꺼내지 않은 동안 socket의 `ZLINK_POLLOUT`과
`ZLINK_POLLCOMPLETION`은 모두 level로 true다. Application은 `zlink_completion_recv()`를 `NO_DATA`까지
반복해 queue를 비운 뒤 같은 record를 `DONTWAIT`로 다시 제출한다. 토큰 하나는 정확히 WRITABLE
record 하나를 만든다. 재submit도 admission을 한 번만 시도하며 다시 backpressure이면 새 토큰을
반환한다. `ZLINK_POLLOUT`은 socket 전체의 재시도 가능성을 나타내는 aggregate hint이고, target별
정확한 신호는 WRITABLE record의 토큰·context·RID다.

Target 단위는 PAIR의 단일 logical route, DEALER의 candidate peer 집합, ROUTER·STREAM의 지정한 RID
하나다. PAIR의 물리 pipe가 바뀌어도 같은 token target이다. DEALER는 candidate 중 하나가 열리면 WRITABLE 한 건을 만들고 재submit 시 열린 peer를 다시
선택하며 이전 호출에서 endpoint를 고정하지 않는다. ROUTER·STREAM은 다른 RID의 credit으로 해당 토큰을
발행하지 않는다. WRITABLE을 발행하는 wake edge는 peer drain으로 LWM 아래 도달·credit refill,
pipe attach(connect 완료), peer weight 0 → 양수, ROUTER route 채택·standby 승격, flow RESUME이다.
Core는 SEND·REQUEST payload를 admission 전에 보관하지 않으며 Core 소유의 재시도 FIFO도 없다.
PAIR·DEALER·ROUTER의 일시적인 transport 종료는 대기 토큰이나 진행 중인 `NONE` wait의 terminal 결과가 아니다.
STREAM은 물리 연결 종료 시 RID가 끝나므로 [STREAM routed send](08-stream.ko.md#4-routed-send)의
`ZLINK_SEND_NOT_CONNECTED`·`ENOTCONN` 결과를 따른다.
`NONE`은 토큰을 만들지 않고 snapshot한 `SNDTIMEO` 안에서 같은 target의 reconnect와 admission을
기다린다. STREAM의 `NONE`은 admission만 기다린다. 연결이 없거나 기다리는 중에 끊기면
[STREAM routed send](08-stream.ko.md#4-routed-send)의 결과로 바로 끝난다.

대기 토큰에는 기한이 없다. `SNDTIMEO`는 `NONE` wait에만 적용하며 대기 토큰을 끝내지 않는다.
대기를 중단한 application은 뒤에 오는 WRITABLE record를 `zlink_completion_recv()`로 꺼내
reservation을 반환한다. 끝나지 않은 대기 토큰의 수는 위의 completion reservation 상한이 제한한다.

PAIR·DEALER·ROUTER의 대기 토큰은 위의 자원 회복 WRITABLE record 외에 다음으로 종료된다. (a) target의 명시적
제거(ROUTER는 `zlink_disconnect_rid`나 해당 RID의 endpoint termination, DEALER는 아래 규칙)로 `send_result == ZLINK_SEND_NOT_FOUND`,
`send_terminal_errno == ENOENT`인 WRITABLE record. (b) socket close·context termination — Core가
token을 내부에서 정리하고
record를 전달하지 않는다. Peer weight가
0으로 떨어져도 대기 토큰은 종료되지 않는다. 아직 반환하지 않은 `NONE` wait는 target 제거 시
`ZLINK_SUBMIT_NOT_FOUND`+`ENOENT`, peer-type 거절 시 `ZLINK_SUBMIT_NOT_ADMITTED`+`EPROTOTYPE`, context termination 시
`ZLINK_SUBMIT_TERMINATED`+`ETERM`, socket shutdown 시
`ZLINK_SUBMIT_TERMINATED`+`ESHUTDOWN`으로 동기 종료한다. Admission 전 allocation failure는
`ZLINK_SUBMIT_OUT_OF_MEMORY`+`ENOMEM`, 다른 runtime failure는
`ZLINK_SUBMIT_INTERNAL_ERROR`+`EIO`다. 모두 ID `0`, completion 없음이며 모든 입력 슬롯을 소비한다.

DEALER의 target은 candidate peer 집합 전체다. 연결된 peer와 `zlink_connect()`로 등록된 주소가 candidate이며, 재연결
중인 주소도 든다. 그래서 연결 등록이 있는 peer를 `zlink_disconnect_rid()`로 끊어도 그 주소는 candidate로 남는다.
명시적 제거 뒤에도 candidate가 하나라도 남으면 대기 토큰과 `NONE` wait는 끝나지 않는다. 명시적 제거로 candidate가
하나도 남지 않으면 대기 토큰과 `NONE` wait는 바로 위의 target 제거 결과로 끝난다.

ID `0`으로 admission된 뒤에는 payload가 기존 transport 전달 계약으로 넘어간다.
Core는 application record의 별도 복사본, delivery ACK나 deduplication sequence를 만들지 않으며,
그 뒤 disconnect가 발생해도 새 connection에 같은 application record를 replay하지 않는다.
WRITABLE record의 `ZLINK_SEND_ADMITTED`는 target에 다시 submit할 수 있다는 뜻이지 payload
admission이나 peer 수신 확인이 아니다.

### Request와 reply

DEALER는 Core가 선택한 ROUTER logical route로 request하고, ROUTER는 지정한 ROUTER RID로
request한다. Responder ROUTER는 receive에서 얻은 source RID와 opaque reply token으로 reply한다.

```c
ZLINK_EXPORT zlink_submit_result_t zlink_request (
  void *s_, const zlink_routing_id_t *target_router_rid_or_null_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  uint32_t timeout_ms_, void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_reply (
  void *router_, const zlink_routing_id_t *source_rid_,
  zlink_reply_token_t reply_token_, zlink_msg_t *parts_, size_t part_count_);
```

DEALER의 target은 반드시 `NULL`, ROUTER의 target은 반드시 non-NULL이다. 다른 socket은
`ZLINK_SUBMIT_NOT_SUPPORTED`, `errno == ENOTSUP`다. ROUTER가 DEALER RID로 typed request를
보내면 `ZLINK_SUBMIT_NOT_ADMITTED`, `errno == EPROTOTYPE`이며 같은 RID의 일반 DATA 송신은
허용한다. RID가 routing map에 없으면 mandatory 값과 관계없이 `NONE`은 `ZLINK_SUBMIT_NOT_FOUND`,
`errno == ENOENT`이고 `DONTWAIT`은 `ZLINK_SUBMIT_NOT_CONNECTED`, `errno == EHOSTUNREACH`이며
토큰을 만들지 않는다. ROUTER mandatory의 route 없는 directed send 결과와는
[ROUTER option](07-router.ko.md#5-router-option)에서 구분한다.

`part_count_`는 양수여야 하며 `0`은 `ZLINK_SUBMIT_INVALID_ARGUMENT`, `errno == EINVAL`이다.
Optional ID output은 다른 validation 전에 `0`이 되며 대기 토큰 없는 submit 실패는 `0`을 유지한다.
Admission된 request(`ZLINK_SUBMIT_OK`)는 output 생략 여부와 관계없이 nonzero REQUEST ID를 만들고
정확히 한 REQUEST completion을 queue에 넣는다. Request의 context는 `NONE`과 `DONTWAIT` 모두에서 허용하며 같은 completion에 그대로 들어간다. Core는 pointer를 읽거나 해제하지 않으며
caller는 completion을 receive·close하거나 socket을 폐기할 때까지 pointee 수명을 유지한다. 대기
토큰을 반환한 submit은 WRITABLE record에 같은 context를 돌려주고, 그 밖의 submit 실패에는 context
echo가 없으므로 caller는 반환 직후 자신의 context state를 정리할 수 있다.

Core는 request를 wire에 공개하기 전에 completion ID와 공유 slot을 확보한다. Slot 포화는 flags와
무관하게 즉시 `ZLINK_SUBMIT_BACKPRESSURED`, `errno == EAGAIN`, ID `0`, completion 없음이다.
`NONE`은 slot과 ID를 임시 예약한 뒤 `SNDTIMEO` 안에서 outbound local admission을 기다린다.
Admission 전 실패는 reservation을 반납하고 [whole-message send](#whole-message-send와-pending-admission)의 동기
result·errno, ID `0`, completion 없음으로 끝난다.

`DONTWAIT` request는 admission을 한 번만 시도한다. 즉시 admission되면 `ZLINK_SUBMIT_OK`와 nonzero
REQUEST ID를 반환한다. HWM·byte
credit·flow pause에 의한 backpressure이거나 target이 존재하지만 아직 준비되지 않은 경우(transport
pair 미준비, peer weight 0, connect 직후 peer가 0개인 DEALER)에는 REQUEST ID 대신
`ZLINK_SUBMIT_BACKPRESSURED`, `errno == EAGAIN`과 함께 nonzero 대기 토큰을 `completion_id_out_`에
반환한다. 이 토큰은 SEND 대기 토큰과 같은 payload-free 토큰이다. Core는 토큰, target과
`user_context_`만 유지하고 request payload는 보관하지 않으며 reply timeout을 시작하지 않는다.
모든 입력 슬롯은 소비되므로 caller는 보관한 record 전체로 같은 request를 다시 제출한다. Target에 write
credit이 생기면 같은 토큰·context와 ROUTER의 submit RID를 담은 `ZLINK_COMPLETION_WRITABLE`
record(`send_result == ZLINK_SEND_ADMITTED`)가 정확히 한 건 뒤따르고, caller는 queue를 `NO_DATA`까지
비운 뒤 같은 request를 `DONTWAIT`로 다시 제출한다. 재제출도 admission을 한 번만 시도하며 다시
거절되면 새 토큰을 받는다. 거절 원인이 pair의 correlation work·count 한도 부족(systems/06-auto-hwm §work budget)이면
아직 종료되지 않은 그 토큰은 **해당 pair의 correlation reservation이 반환될 때(terminal reply·timeout·disconnect)만** 자원 회복에 따른 `ZLINK_SEND_ADMITTED` WRITABLE을 발행하고,
physical write credit만 회복된 상태에서는 발행하지 않는다(거절 원인이 되는 자원의 회복만 wake 조건이다 — 규칙 하나). 토큰의 target 단위, wake edge, `ZLINK_POLLOUT`·`ZLINK_POLLCOMPLETION`
level 유지와 종료 조건은
[whole-message send](#whole-message-send와-pending-admission)의 SEND 대기 토큰과 같다. ROUTER RID에 route가 없는 request의 결과는 이 절의 첫 문단을 따른다.

`timeout_ms_ == 0`은 requester socket의 request timeout을 snapshot하며 기본값은 5,000 ms다.
Reply timeout은 request record가 outbound local send queue에 admission된 시점, 즉
`ZLINK_SUBMIT_OK`를 반환한 시점부터 monotonic하게 흐른다. 대기 토큰이 유지되는 동안은 timeout이
흐르지 않는다. Admission 뒤 disconnect가 발생해도 request payload를 replay하지 않는다.
제출 시점 transport pair의 종료 또는 선택 해제를 처리할 때, 같은 inbound FIFO의 head에서
이미 완결되어 처리할 수 있는 reply를 같은 resolver가 먼저 처리한다. 앞선 DATA·REQUEST나
공개 수신의 delivery hold를 건너뛰지 않는다. 이후 그 pair에 남은 pending request만
`ZLINK_REQUEST_NOT_CONNECTED`(`EHOSTUNREACH`)로 정확히 한 번 종결한다. Reply·timeout·pair 종료 중
pending correlation을 먼저 제거한 하나만 completion을 만들며 늦은 결과는 버린다.

DEALER-ROUTER single connection에서 ROUTER가 먼저 보낸 DATA와 이후 REPLY·error reply는 같은
FIFO를 사용한다. DEALER가 앞선 DATA를 dequeue하지 않거나 local PAUSED가 유지되면 REPLY는
앞지르지 못하며 request timeout이 먼저 terminal completion을 만들 수 있다.

`zlink_reply()`는 flags, timeout, context와 completion ID가 없는 synchronous admission 함수다.
한 번의 호출이 reply record 전체(`parts_` 배열)를 제출하고 모든 입력 슬롯을 소비한다.
Reply는 [REQUEST가 들어온 transport pair](#rid-중복-정책)로만 간다. Source peer가 DEALER이면 그 pair의
Application pipe를, ROUTER이면 Completion pipe를 사용한다. 그 pair가 선택에서 물러났어도 끝나지 않았으면
그대로 사용한다. 호출은 RID·token과 REQUEST가 완결된 상태인지 검증한 뒤 `SNDTIMEO`를 snapshot해 그 pipe의
HWM·PAUSED가 풀리기를 기다린다. 같은 RID의 재연결이나 다른 pair는 기다리지 않는다. 성공한 제출은 token을
소비하며 requester application의 수신이나 수락을 보장하지 않는다. Reply 제출은 completion ID나 completion record를 만들지 않는다.

Reply wait 만료는 `ZLINK_SUBMIT_BACKPRESSURED`+`EAGAIN`, allocation failure는
`ZLINK_SUBMIT_OUT_OF_MEMORY`+`ENOMEM`, 다른 runtime failure는
`ZLINK_SUBMIT_INTERNAL_ERROR`+`EIO`, context termination은
`ZLINK_SUBMIT_TERMINATED`+`ETERM`, socket shutdown은
`ZLINK_SUBMIT_TERMINATED`+`ESHUTDOWN`이다. RID 제거, 없는·소비된·pair와 함께 끝난·RID 불일치 token은
`ZLINK_SUBMIT_NOT_FOUND`+`ENOENT`, REQUEST가 완결되기 전의 reply는
`ZLINK_SUBMIT_INVALID_STATE`+`EBUSY`다. Pair가 끝나는 중에 냈거나 기다리는 동안 pair가 끝난 제출은
`ZLINK_SUBMIT_NOT_CONNECTED`+`ENOTCONN`이고 token을 소비한다. Pair가 끝나서 받은 `NOT_FOUND`와
`NOT_CONNECTED`는 모두 reply가 갈 곳이 없다는 뜻이며 다시 제출해도 성공하지 않는다. 실패한 제출은 입력 슬롯을 소비한다. Token이 아직
끝나지 않았으면 caller가 보관한 전체 reply로 처음부터 다시 제출할 수 있다(whole-record 재시도).

Reply token은 REQUEST가 들어온 transport pair에 속하는 opaque nonzero capability이고 그 pair와 함께 끝난다.
Application은 값을 해석·생성·변경하지 않는다. 같은 requester socket이 스스로 다시 연결해도 새 pair이므로
이전 token은 끝난다. 선택에서 물러난 것은 pair의 종료가 아니며 requester timeout도 token을 끝내지 않는다.
성공한 reply 제출, pair의 종료, logical RID 제거, responder socket close와 context termination이 token을
끝낸다. Public abandon·cancel API는 없다. Responder
application은 받은 REQUEST를 성공한 reply 제출로 닫고, payload가 필요 없으면 길이 0 part 하나를
담은 record를 유효한 reply로 보낸다. reply를 제출하지 않고 token을 버리면 그 token의 slot은
pair의 종료, logical RID 제거 또는 responder socket close까지 남는다. 연결이 끊겼어도 아직 꺼내지 않은 record가
있으면 그 pair는 끝나는 중이고, 그 record를 꺼내거나 버리면 pair와 token이 끝난다.
Responder ROUTER의 live token registry는 socket당 65,536개다. 포화하면 새 REQUEST를 application queue로
꺼내지 않고 해당 source pipe의 read·credit을 멈춘다. 다른 pipe의 DATA와 이미 admission된
record는 진행할 수 있지만 같은 pipe에서 REQUEST 뒤의 DATA는 앞지르지 않는다. Slot이 해제되면
paused pipe를 round-robin으로 다시 진행한다. 포화를 이유로 token을 제거하거나 REQUEST를 버리지 않는다.

### Completion pull과 ownership

REQUEST completion과 SEND·REQUEST WRITABLE record는 socket-local completion queue 하나를 사용한다.

이 public completion queue는 transport의 Completion connection과 다른 개념이다.
DEALER-ROUTER reply는 single Application connection의 physical head에 도달한 뒤 이 queue로
이동하고, ROUTER-ROUTER reply는 별도 Completion connection에서 이 queue로 이동한다.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_completion_recv(
  void *s_, zlink_completion_t *completion_out_, zlink_recv_flags_t flags_);

ZLINK_EXPORT void zlink_completion_close(zlink_completion_t *completion_);
```

Caller는 output을 0으로 초기화하고 `struct_size = sizeof(zlink_completion_t)`를 설정한다.
Empty output은 `struct_size`를 제외한 모든 public member가 field별로 0·empty·NULL인 aggregate다.
Padding byte는 비교하지 않는다. 잘못된 `struct_size`나 non-empty output은
`ZLINK_RECV_INVALID_STATE`, `errno == EINVAL`이며 record를 제거하거나 기존 content를 바꾸지
않는다. NULL socket이나 output은 `ZLINK_RECV_INVALID_HANDLE`, `errno == EFAULT`다. `NO_DATA`와
다른 실패는 호출 시 empty였던 output을 empty로 유지한다.

한 successful receive는 REQUEST나 WRITABLE 한 종류만 반환하고 사용하지 않는 field를
0·empty·NULL로 둔다. `peer_rid`는 reservation 시점의 logical peer snapshot이다. PAIR·DEALER
WRITABLE과 DEALER REQUEST에서는 empty이고, ROUTER·STREAM WRITABLE과 ROUTER REQUEST에서는 submit
RID다. Reconnect 뒤 physical connection identity로 바뀌지 않으며 후속 send target capability가
아니다.

| 원인 | WRITABLE completion (SEND·REQUEST 대기 토큰) | REQUEST completion |
|---|---|---|
| target write credit 회복 또는 유효 reply | `ZLINK_SEND_ADMITTED`, errno 0 | `ZLINK_REQUEST_OK` 또는 wire error-reply mapping |
| Request reply timeout | 해당 없음 | `ZLINK_REQUEST_TIMED_OUT` |
| endpoint 또는 logical RID 명시적 제거 | `ZLINK_SEND_NOT_FOUND`, `ENOENT`. DEALER는 candidate가 하나도 남지 않을 때만 | `ZLINK_REQUEST_NOT_FOUND` |
| 영구적인 peer-type 거절 | 해당 없음; 대기 토큰은 공통 종료 규칙을 따른다 | `ZLINK_REQUEST_REJECTED` |
| malformed protocol | 해당 없음; 대기 토큰은 공통 종료 규칙을 따른다 | `ZLINK_REQUEST_PROTOCOL_ERROR` |
| accepted 뒤 allocation·runtime failure | 해당 없음; Core가 payload를 보관하지 않음 | `ZLINK_REQUEST_INTERNAL_ERROR` |
| submit 시점 transport pair의 종료 또는 선택에서 물러남(transient disconnect, HANDOVER로 물러남, standby 전환, REJECT로 닫힘 등 원인 불문) | PAIR·DEALER·ROUTER는 transport 종료 자체가 terminal이 아님; 같은 target의 재연결이 WRITABLE을 발행. STREAM은 [STREAM routed send](08-stream.ko.md#4-routed-send)의 `ZLINK_SEND_NOT_CONNECTED`, `ENOTCONN` | [Request와 reply](#request와-reply)의 pair 종료 처리 규칙 참조 |
| context termination·socket close | record 없음; 대기 토큰과 읽지 않은 record는 내부 폐기 | 진행 중 request와 unread record를 내부 폐기하고 새 completion 전달을 보장하지 않음 |

REQUEST reply는 Core가 enqueue 전에 확보한 contiguous `zlink_msg_t[]`에 보관한다. Wire error
reply는 errno part를 닫고 application payload만 새 Core allocation의 index 0부터 정규화한다.
Payload가 없으면 pointer는 `NULL`, count는 `0`이다. Allocation이 실패하면 원래 payload를 닫고
payload 없는 `ZLINK_REQUEST_INTERNAL_ERROR` completion을 만든다. Successful receive는 array와
각 message의 소유권을 caller에게 옮기며 receive 자체는 allocation하지 않는다. Caller는 array를
직접 free하지 않고 `zlink_completion_close()`로 남은 message와 allocator base를 정리한다.

`zlink_completion_close()`는 NULL, WRITABLE과 empty record에도 안전하고 idempotent하다. 모든 field를
0으로 되돌리되 `struct_size`는 보존한다. `struct_size`가 `0` 또는 정확한 구조체 크기가 아니면
pointer를 해제하지 않고 no-op이다. Successful receive 뒤에는 WRITABLE을 포함해 모든 record를 close한다.

Native completion readiness, poller 등록과 단일 drain owner는 [Completion polling](../05-polling.ko.md#4-completion-polling)을 따른다. Blocking `zlink_completion_recv(NONE)`와 `DONTWAIT` receive의 진행 경계도 [Completion polling](../05-polling.ko.md#4-completion-polling)을 따른다.
REQUEST와 WRITABLE 결과는 resolver가 socket-local ready queue에 append한 linearization 순서로
반환한다. 이는 submit 순서나 target별 wire 순서가 아니므로 caller는 ID나 context로 구분한다.

`zlink_completion_recv()`는 PAIR·DEALER·ROUTER·STREAM에서만 지원한다. 다른 socket은
`ZLINK_RECV_NOT_SUPPORTED`+`ENOTSUP`다. `flags_`는 `NONE` 또는 `DONTWAIT`만 허용하며 알 수 없는
bit는 `ZLINK_RECV_INVALID_STATE`+`EINVAL`이다. `DONTWAIT` empty queue와 `NONE`의 timeout은
`ZLINK_RECV_NO_DATA`+`EAGAIN`이다. `NONE`은 진입 시 `RCVTIMEO`를 snapshot하며 기본 1,000 ms,
`0` 즉시, `-1` 무한 대기다. Blocking 중 context termination은
`ZLINK_RECV_TERMINATED`+`ETERM`, socket shutdown은
`ZLINK_RECV_INVALID_STATE`+`ESHUTDOWN`이며 output은 empty다.

### zlink_multipart_close

multipart message 배열의 모든 part를 close한다.

```c
ZLINK_EXPORT void zlink_multipart_close (zlink_msg_t *parts, size_t part_count);
```

각 원소에 대해 `zlink_msg_close()`를 호출하는 편의 함수다.

**참고:** `zlink_msg_close`

---

### zlink_socket_monitor_open

recv 모드로 socket monitor 핸들을 열고 반환한다.

```c
ZLINK_EXPORT void *zlink_socket_monitor_open (void *s_,
                                 const zlink_socket_monitor_open_options_t *options_);
```

socket `s_`에 대한 monitor를 생성하고 핸들을 반환한다. `options_->events`
bitmask로 관찰할 이벤트를 선택한다. `options_->monitor_hwm_bytes`가 `0`이면 Core
기본 byte 예산을, 양수면 그 값을 monitor queue의 byte HWM으로 사용한다 — 예산
규칙은 [Monitoring](../06-monitoring.ko.md)이 소유한다. Event는
`zlink_socket_monitor_recv()`로 직접 수신한다. 반환된 핸들은 더 이상 필요하지 않을 때
`zlink_monitor_close()`로 닫아야 한다.

**반환값:** 성공 시 monitor 핸들, 실패 시 `NULL` (errno가 설정됨).

**참고:** `zlink_socket_monitor_recv`, `zlink_monitor_status`, `zlink_monitor_close`

## 7. 내부 구조

> **이 장의 계약 소유 문서** — option별 공개 계약은 이 문서의 계약 부분과
> [socket 옵션 가이드](../../../guide/12-socket-options.ko.md)가 다룬다. 이 절은 내부 기본값과
> 저장 구조를 설명한다.

`options_t`는 공통 raw-socket과 transport 기본값을 저장한다. typed socket 구현은 pattern별 option을
검증한 뒤 적용한다.

### Queue 계획

`sndhwm`과 `rcvhwm`은 accounted byte를 제한하는 64-bit 값이다. 수동 기본값은
`4,096,000` bytes이며 `0`은 무제한이다. message count HWM을 위한 호환 state는
유지하지 않는다. runtime에서 HWM을 줄여도 이미 queue에 있는 message는 제거하지 않는다.
보관 byte가 새 limit 아래로 감소하는 순간 deferred shrink를 적용한다.

automatic HWM은 context의 Core memory budget, profile 역할 경계와, 두 endpoint가 같은
방향을 관찰해도 한 번만 집계하는 [directional queue](../glossary.ko.md#directional-queue)
registry를 사용한다. registry는 같은 inproc ypipe를 endpoint마다
중복 등록하지 않고 stable queue ID와 generation으로 한 번만 센다. manual reservation을
뺀 budget은 역할별 하한에서 시작해 상한에 도달하지 않은 physical queue에 bounded
[water-filling](../glossary.ko.md#water-filling)으로 나눈다. 나눗셈 remainder는
stable queue ID 순서로 1 byte씩 지급한다.

inproc 양 endpoint 값은 더하지 않는다. 한쪽만 finite manual이면 그 cap, 양쪽이 finite
manual이면 더 작은 cap, 한쪽이 unlimited manual이고 다른 쪽이 auto이면 auto plan을
사용한다. 양쪽이 unlimited면 admission은 unlimited로 유지하되 역할별 상한을 계산용으로
한 번 예약한다.

Completion lane과 DEALER-ROUTER reply의 HWM·회계는 [Auto HWM §2 Completion lane과 reply HWM·회계](../systems/06-auto-hwm.ko.md#2-auto-hwm-budget-계산)를 따른다.
Auto HWM을 비활성화하면 live pipe의 마지막 applied HWM을 유지하고
이후 automatic planning에서 제외한다.

Core pipe low watermark는 `ceil(hwm_bytes / 2)`다. 이 값은 byte credit 반환을
제어하며 Framework의 receive 재개 profile로 변경할 수 없다.

### Application에 보이는 상태

`zlink_monitor_status()` ABI version 4는 계획·적용·보류된 64-bit HWM byte,
pending message count와 pending byte, in-flight byte, minimum message charge와
oversize 단일 message 허용 counter를 제공하고, receive-flow 상태 detail flag와
다섯 개의 flow metric field를 추가한다. context budget snapshot은 physical queue
capacity, provisional·committed queue byte와 completion·monitor queue를 각각
구분한다. ABI 호환용 retained-credit field는 항상 0이다. 이 field는 진단 snapshot이다. application은 내부 값을 직접
바꾸지 않고 public option으로 policy 입력을 설정한다.

### Transport 기본값

reconnect, TCP keepalive, kernel buffer, TOS, handshake interval과 TLS field는 해당 transport가
적용한다. 지원하지 않는 조합은 typed configuration result로 실패한다.

## 8. 구현 및 contract test 검증 요구

공개 표면(socket 생성·연결·옵션·송수신·completion 함수와 반환값·errno)만으로 다음을
확인한다. 각 항목은 unit test 하나로 이어진다.

**생성과 수명**
- `zlink_socket`은 성공 시 non-NULL 핸들을 반환하고, 유효하지 않은 타입은 `EINVAL`, 최대 socket 수 도달은 `EMFILE`, 종료된 context는 `ETERM`이다.
- `zlink_close`는 성공 시 `ZLINK_CLOSE_OK`를 반환한다. 유효하지 않은 pointer는 `EFAULT`, stale opaque value는 `ESTALE`이다.
- 다른 thread가 같은 핸들에서 admitted API를 실행 중일 때 `zlink_close`는 `EBUSY`로 실패하고,
  close가 accepted된 뒤 새 API 진입은 `ESHUTDOWN`이다.
- `zlink_socket_monitor_open`은 성공 시 pull monitor 핸들을, 실패 시 `NULL`과 설정된 errno를 반환한다.

**옵션**
- `ZLINK_OPT_SNDHWM`·`ZLINK_OPT_RCVHWM`은 set·get 모두 정확히 `sizeof(uint64_t)` 크기만 받는다. 4-byte를 포함한 그 밖의 크기는 값을 잘라 쓰거나 일부만 채우지 않고 `ZLINK_CONFIG_INVALID_ARGUMENT`와 `EINVAL`로 실패하며, get 성공 시 `*optvallen_`은 `sizeof(uint64_t)`를 유지한다.
- 제거된 socket option 값 `0x3034`는 `ZLINK_CONFIG_INVALID_ARGUMENT`와 `EINVAL`로 실패한다.
- DEALER에서 `ZLINK_OPT_CONFLATE=1`은 `ZLINK_CONFIG_NOT_SUPPORTED`/`ENOTSUP`이고, `0` 설정은
  성공하며 getter는 계속 `0`이다. PUB와 SUB는 `1`을 받아들이고 getter도 `1`을 반환한다.
- 알 수 없는 옵션, 범위 밖 값, 잘못된 byte-count 크기는 `EINVAL`, 종료된 context는 `ETERM`이다.
- `ZLINK_OPT_PENDING_MAX_MSGS/BYTES`는 0x303A/0x303B, 기본 0이며 ABI 호환을 위해 값을 저장·반환할 뿐
  SEND와 REQUEST 어느 동작에도 영향을 주지 않는다. PAIR·DEALER·ROUTER·STREAM은 option 저장을 ABI로
  유지하고 그 외 get/set은 `ZLINK_CONFIG_NOT_SUPPORTED`+`ENOTSUP`다.

**HWM admission** ([Transport/Buffer](#transportbuffer) 참조)
- Queue byte 회계와 oversize 수용 검증은 [Auto HWM의 message 처리 순서](../systems/06-auto-hwm.ko.md#message-처리-순서)를, Completion lane HWM·회계 검증은 [Auto HWM §2 Completion lane HWM·회계](../systems/06-auto-hwm.ko.md#2-auto-hwm-budget-계산)를 참조한다.
- HWM보다 큰 message가 자리를 기다리는 동안 같은 peer로 보내는 뒤의 작은 message는 `DONTWAIT`이면 `ZLINK_SUBMIT_BACKPRESSURED`이고, ROUTER가 다른 peer로 보내는 message는 받아들인다. 앞의 message를 모두 읽은 뒤 다른 제출과 경쟁하지 않으면 기다리던 큰 message를 받아들인다.
- 기다리던 `NONE` 제출이 성공하지 못하고 끝나면, 남은 자리에 들어가는 뒤의 message를 받아들인다.
- `DONTWAIT`으로 거절된 큰 message를 다시 보내지 않아도, 앞의 message를 모두 읽으면 뒤의 message를 받아들인다.

**수신**
- `zlink_recv`는 raw `PAIR`·`DEALER`·`STREAM`에서만 성공하고, raw `PUB`·`XPUB`·`SUB`·`XSUB`·`ROUTER`에서는 `ZLINK_RECV_NOT_SUPPORTED`와 `ENOTSUP`이다.
- `ZLINK_RECV_FLAGS_DONTWAIT`에 수신할 part가 없으면 `ZLINK_RECV_NO_DATA`와 `EAGAIN`이다.
- 성공한 수신은 part 소유권을 호출자에게 이전하고(정확히 한 번 close), 실패한 수신은 이전하지 않는다. `source_rid_out_`은 `STREAM`에서 Core-owned view, `PAIR`·`DEALER`에서 `NULL`이다.
- Borrowed RID view의 수명과 무효화 조건은 [borrowed RID 규칙](#zlink_recv-와-zlink_router_recv)을 따른다.
- `NONE` recv는 호출 진입 시 `RCVTIMEO` 0/positive/-1을 snapshot한다. Timeout은
  `ZLINK_RECV_NO_DATA`+`EAGAIN`, context 종료는 `ZLINK_RECV_TERMINATED`+`ETERM`, socket
  shutdown은 `ZLINK_RECV_INVALID_STATE`+`ESHUTDOWN`이며 output은 변하지 않는다.
- SUB·XPUB의 nonempty topic buffer가 0이거나 너무 작으면 필요한 길이만 바꾸고
  `ZLINK_RECV_BUFFER_TOO_SMALL`+`ENOBUFS`로 record를 보존한다. 충분한 buffer 재호출은 같은
  record를 한 번 성공한 뒤 `NO_DATA`가 된다.
- Empty topic은 capacity 0·NULL buffer로 성공·소비하고, positive capacity와 NULL buffer는 topic
  길이에 관계없이 `ZLINK_RECV_INVALID_HANDLE`+`EFAULT`이며 비소비다.

**routing ID와 연결 종료**
- routing ID를 설정하지 않으면 socket 생성 시 RFC 4122 UUID v4 bit layout의 16-byte binary routing ID가 자동 발급되고 `zlink_get_routing_id`로 조회된다.
- `zlink_set_routing_id`는 1..255 byte binary-safe 값을 받고, raw socket이 아닌 핸들 종류는 `ZLINK_CONFIG_NOT_SUPPORTED`와 `ENOTSUP`이다.
- TLS setter는 TLS를 지원하는 raw socket에서만 성공하고, 지원하지 않는 type과 다른 핸들은 `ZLINK_CONFIG_NOT_SUPPORTED`와 `ENOTSUP`이다.
- `zlink_bind`는 사용 중인 주소에 `EADDRINUSE`, 없는 interface에 `EADDRNOTAVAIL`, 지원하지 않는 transport에 `EPROTONOSUPPORT`이며, TCP port 0으로 bind하면 `ZLINK_OPT_LAST_ENDPOINT`로 실제 endpoint를 조회할 수 있다.
- `zlink_disconnect_rid`는 대상 없음에 `ZLINK_CONNECT_NOT_FOUND`, 중복 routing id에 `ZLINK_CONNECT_CONFLICT`, lifecycle 소유권 충돌에 `ZLINK_CONNECT_BUSY`다.
- `zlink_connect()`로 연결한 DEALER가 `zlink_disconnect_rid()`로 상대를 끊으면 연결 상태 행이 남고, 다시 연결된 뒤 새 보내기가 도착한다.
- 등록한 주소가 하나인 DEALER에서 `zlink_disconnect_rid()`는 대기 토큰과 `NONE` wait에 `NOT_FOUND` 결과를 만들지 않는다. 다시 연결되어 `ZLINK_SEND_ADMITTED`나 `ZLINK_SUBMIT_OK`로 끝나는 것은 정상이다.
- 등록한 주소가 하나이고 상대가 읽지 않아 자리가 없으며 `SNDTIMEO`가 `-1`인 DEALER에서 `zlink_disconnect()`는 대기 토큰에 `ZLINK_SEND_NOT_FOUND`+`ENOENT` WRITABLE record 하나를 만들고 `NONE` wait를 `ZLINK_SUBMIT_NOT_FOUND`+`ENOENT`로 끝낸다. SEND와 REQUEST가 같다.
- 등록한 주소가 둘인 DEALER에서 하나를 `zlink_disconnect()`로 끊으면, 남은 주소가 재연결 중이어도 대기 토큰과 `NONE` wait에 `NOT_FOUND` 결과가 생기지 않는다.

- `zlink_unbind` 또는 bind한 socket의 `zlink_close`가 반환한 직후 같은 주소로 `zlink_bind`하면
  지원하는 각 transport에서 성공하고, 그 뒤 도착한 connect는 새 listener에만 도달한다.

**Whole-message send와 completion**
- SEND 결과·대기 토큰·WRITABLE 재제출·replay 검증은 [whole-message send](#whole-message-send와-pending-admission)를 참조한다.
- 65,536개의 공유 reservation을 채운 뒤 SEND `DONTWAIT`과 REQUEST가 각각 `BACKPRESSURED`·`EAGAIN`, ID `0`,
  completion 없음으로 끝나고, completion 수신으로 reservation을 반환한 뒤 재제출할 수 있음을 검증한다.
- SEND·REQUEST 대기 토큰의 종료 결과(자원 회복, 명시적 제거, STREAM 물리 종료, `SNDTIMEO` 값과 관계없는
  기한 부재, close·termination 뒤 record 부재)와 WRITABLE 한 건·reservation의
  receive 시 해제를 [whole-message send](#whole-message-send와-pending-admission)에 따라 검증한다.
- SEND·REQUEST 각각에서 `SNDTIMEO`를 `0`·양수·`-1`로 두고, 그 값이 지난 뒤에도 대기 토큰이 끝나지 않으며
  WRITABLE을 만들지 않음을 검증한다. Application이 대기를 중단한 뒤 자원 회복이나 대상 제거로 온
  WRITABLE을 수신하면 reservation이 반환되어 다음 대기 토큰 발급에 쓰일 수 있음을 검증한다.
- REQUEST admission·timeout·completion·reply token 검증은 [Request와 reply](#request와-reply)를 참조한다.
- HWM·pending request 수용 검증은 [Auto HWM의 admission](../systems/06-auto-hwm.ko.md#message-처리-순서)과 [pending request 수용](../systems/06-auto-hwm.ko.md#pending-request-수용)을 참조한다.

**Completion receive와 ownership**
- Completion이 있으면 `ZLINK_POLLCOMPLETION`이 level-trigger되고 poller wait만으로 queue가 줄지
  않는다. 읽지 않은 WRITABLE record는 `ZLINK_POLLOUT`도 level로 유지한다. DONTWAIT receive로 마지막
  record를 꺼내면 readiness가 해제된다.
- 잘못된 `struct_size`와 non-empty output은 record를 dequeue·overwrite하지 않는다.
  `zlink_completion_close(NULL)`, WRITABLE·empty close는 안전하고 idempotent하며 `struct_size`를
  보존한다.
- REQUEST success와 유효 error reply payload는 contiguous array의 base index 0부터 caller에게
  이동하고 `zlink_completion_close()`가 남은 message와 array를 정리한다. Malformed errno part는
  payload 없는 `ZLINK_REQUEST_PROTOCOL_ERROR`, 정규화 allocation 실패는 payload 없는
  `ZLINK_REQUEST_INTERNAL_ERROR`다.
- Socket close와 context termination은 live SEND·REQUEST 대기 토큰을 record 없이
  retire하고, 진행 중 request와 unread record를 내부 정리하며 새
  terminal completion 전달을 보장하지 않는다.
- Completion recv `NONE`은 진입 시 `RCVTIMEO` 0/positive/-1을 snapshot한다. Timeout·unknown
  flags·NULL input과 blocking 중 context/socket 종료는 정해진 result·errno로 queue와 empty output을
  보존한다.
- WRITABLE·REQUEST completion을 섞어 enqueue하면 각 nonzero ID와 context가 socket-local append
  linearization 순서로 한 번씩 반환되며 event array 크기 때문에 유실·병합되지 않는다.
- Completion의 `peer_rid`는 PAIR·DEALER WRITABLE과 DEALER REQUEST에서 empty, ROUTER·STREAM WRITABLE과
  ROUTER REQUEST에서 submit RID snapshot이며 reconnect 뒤 physical identity로 바뀌지 않는다.

**Pull-only 표면**
- Socket DATA, STREAM packet, REQUEST·WRITABLE completion과 monitor event는 각각 정해진 pull 함수로
  소비하고 `zlink_poller_event_t`에는 operation payload가 아니라 readiness bit만 들어간다.

**receive-flow 상태**
- 현재 상태를 다시 설정하는 `zlink_socket_set_receive_flow_state`는 성공하고 새로 보내는 것이 없다.
- Receive-flow 상태의 physical lane과 reconnect 전송 검증은 [ZMP request-reply lane](../protocol/01-zmp.ko.md#41-request-reply-lane)을 참조한다.
- DEALER·ROUTER가 아닌 socket 유형은 `ZLINK_CONFIG_NOT_SUPPORTED`를 반환하며 기존 byte HWM과 transport backpressure를 유지한다.

<!-- zlink-nav:start -->
[Core 스펙 목차](../README.ko.md) | [이전: Runtime 경계](../08-runtime-boundary.ko.md) | [다음: PAIR](01-pair.ko.md)
<!-- zlink-nav:end -->
