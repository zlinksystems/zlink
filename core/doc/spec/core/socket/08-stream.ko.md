---
title: "Socket — STREAM"
---

[English](08-stream.en.md) | 한국어

<!-- zlink-nav:start -->
[소켓 목차](README.ko.md) | [이전: ROUTER](07-router.ko.md) | [다음: 프로토콜 개요](../protocol/README.ko.md)
<!-- zlink-nav:end -->

# Socket — STREAM

> **이 장이 정의하는 것** — STREAM socket의 raw TCP 연결 노출과
> [result/errno](../03-errors.ko.md#result와-errno-대응) 공개 계약.

## 1. STREAM 개요

STREAM은 zlink framing 없이 연결하는 외부 peer와 raw byte를 주고받는
[socket](../glossary.ko.md#socket)이다. 연결마다 4 byte routing ID — 연결 하나를 식별하는
byte 열 — 를 부여한다. STREAM은 bind 전용 socket이다. Application은 bind하기 전에 receive mode를 고르고,
routing ID로 peer를 선택해
전송하고, 수신 결과에서 source routing ID를 확인한다.

STREAM은 application payload와 상위 protocol 의미를 해석하지 않는다. TCP/WS 연결의
byte record 또는 고정 framing packet을 routing ID로 송수신하는 C API와 binding
개발자를 대상으로 이 문서는 ZLink Core의 범용 raw STREAM 공개 계약을 정의한다.

관련 계약의 소유 문서는 다음과 같다.

| 관련 계약 | 정의하는 문서 |
|---|---|
| socket 생성·close, 공통 option, 송신 wait token과 completion, thread safety | [소켓 공통](README.ko.md) |
| ZMP framing 없이 흐르는 byte의 wire format | [RAW (STREAM) 프로토콜 상세](../protocol/02-raw.ko.md) |
| result 값과 errno 대응 | [Errors](../03-errors.ko.md#result와-errno-대응) |

## 2. 생성, bind와 option

```c
ZLINK_EXPORT void *zlink_socket (void *context_, zlink_socket_type_t type_);
ZLINK_EXPORT zlink_bind_result_t zlink_bind (void *s_, const char *addr_);
ZLINK_EXPORT zlink_close_result_t zlink_close (void *s_);

typedef enum zlink_stream_option_t
{
    ZLINK_STREAM_OPT_NOTIFY    = 0x3501, // RAW mode 연결·해제 알림 record (int 0|1)
    ZLINK_STREAM_OPT_RECV_MODE = 0x3502, // zlink_stream_recv_mode_t, 첫 bind 전 설정
    ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY  = 0x3506, // 읽기 전용 uint32_t, §4.1
    ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS      = 0x3508  // udp:// 리스너 하나의 동시 연결 상한 (int, 기본 10000), 첫 bind 전 설정
    // 0x3503-0x3505, 0x3507: 0.36.0 udp:// 접속 토큰 option, 0.37.0에서 제거. 값은 다시 쓰지 않는다.
} zlink_stream_option_t;

typedef enum zlink_stream_recv_mode_t {
  ZLINK_STREAM_RECV_MODE_UNSPECIFIED = 0, // bind할 수 없는 초기값
  ZLINK_STREAM_RECV_MODE_RAW = 1,         // zlink_recv() 사용
  ZLINK_STREAM_RECV_MODE_PACKET = 2       // zlink_stream_recv_packet() 사용
} zlink_stream_recv_mode_t;

ZLINK_EXPORT zlink_config_result_t zlink_set_stream_option (
  void *handle_, zlink_stream_option_t option_,
  const void *optval_, size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_stream_option (
  void *handle_, zlink_stream_option_t option_,
  void *optval_, size_t *optvallen_);
```

STREAM socket은 `zlink_socket(context_, ZLINK_SOCKET_STREAM)`으로 생성한다.
Receive mode의 기본값은 `UNSPECIFIED`다. Setter는 정확한 enum size와 `RAW`·`PACKET`만
받는다. `UNSPECIFIED`, 알 수 없는 값과 size mismatch는 `ZLINK_CONFIG_INVALID_ARGUMENT`,
`errno == EINVAL`이다. Getter는 초기 `UNSPECIFIED`를 반환한다.

`ZLINK_STREAM_OPT_NOTIFY`의 값 1은 client
연결과 해제를 길이 0인 data record로 수신하게 하며, 그 record의 source routing ID가
대상 client를 식별한다. 기본값은 0이며 RAW mode에서만 사용한다.

STREAM에 `zlink_connect()`를 호출하면 mode와 관계없이 side effect 없이
`ZLINK_CONNECT_NOT_SUPPORTED`+`ENOTSUP`로 실패한다. Mode를 선택하지 않은 bind는 endpoint side effect
없이 `ZLINK_BIND_INVALID_ARGUMENT`+`EINVAL`로 실패한다. Failed bind는 mode를 고정하지 않는다. 첫
successful bind 뒤에는 mode와 NOTIFY setter가
같은 값을 다시 설정하는 경우까지 `ZLINK_CONFIG_INVALID_STATE`+`EBUSY`로 실패한다.

PACKET과 `NOTIFY=1`은 함께 사용할 수 없다. 두 설정 중 나중 호출이
`ZLINK_CONFIG_NOT_SUPPORTED`+`ENOTSUP`로 실패하고 기존 상태는 변하지 않는다. PACKET에서
`NOTIFY=0` set/get은 허용한다.

공통 [HWM](../glossary.ko.md#hwm), timeout, linger, TLS와 buffer option은
`zlink_set_option()`과 `zlink_get_option()`을 사용한다. 각 option의 계약은
[소켓 공통](README.ko.md)이 소유한다.

## 3. 수신 모드

한 STREAM handle은 bind 전에 다음 mode 가운데 하나를 명시적으로 고른다.

| 언제 쓰는가 | 수신 모드 | 활성화 방법 | 전달 형태 |
|---|---|---|---|
| Application이 framing 없는 raw byte stream을 직접 다룰 때 | RAW | `ZLINK_STREAM_RECV_MODE_RAW` 설정 | `zlink_recv()`로 raw byte record를 받는다 |
| `header + body` framing이 있는 application protocol을 packet 단위로 받을 때 | PACKET | `ZLINK_STREAM_RECV_MODE_PACKET` 설정 | `zlink_stream_recv_packet()`으로 header/body packet을 받는다 |

RAW는 `zlink_recv()`만, PACKET은 `zlink_stream_recv_packet()`만 허용한다. 다른 recv
family는 `ZLINK_RECV_NOT_SUPPORTED`, `errno == ENOTSUP`이다. Receive mode는
`ZLINK_POLLOUT`과 send 계약을 바꾸지 않는다.

## 4. Routed send

```c
ZLINK_EXPORT zlink_submit_result_t zlink_send_rid (
  void *s_, const zlink_routing_id_t *target_rid_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  void *user_context_, zlink_completion_id_t *completion_id_out_);
```

`target_rid_`는 STREAM이 연결에 부여한 유효한 4 byte logical routing ID다.
STREAM 송신은 `part_count_ == 1`만 허용한다. 다른 수는
`ZLINK_SUBMIT_NOT_SUPPORTED`, `errno == ENOTSUP`, completion ID `0`으로 거절하며
모든 입력 슬롯을 소비하고 전송하지 않는다. 모든 호출은 성공과 실패 모두 모든 입력 슬롯을
빈 initialized 상태로 만든다.

송신 호출의 경계는 peer의 수신 경계를 보장하지 않는다. Application의 메시지 경계는
wire framing으로 정하며, PACKET 수신의 header/body는 [§6](#6-packet-receive와-framing)의
한 packet을 구성한다.

STREAM SEND의 대기 토큰은 지정한 RID에 묶인다. 물리 연결이 끊기면 그 RID의 토큰은 `ZLINK_SEND_NOT_CONNECTED`+`ENOTCONN`인 WRITABLE record로 끝나고 재연결은 새 RID를 사용한다. 그 밖의 SEND 결과, WRITABLE 재제출과 replay 금지는 [Socket 공통 whole-message send](README.ko.md#whole-message-send와-pending-admission)를 따른다.

여러 client가 연결된 STREAM에서 `ZLINK_POLLOUT`은 socket 전체의 집계 readiness이며
특정 `target_rid_`의 credit을 예약하거나 그 RID를 event에 싣지 않는다. 다른 client가
writable해서 event가 선 뒤에도 원래 target의 재시도는 다시 `EAGAIN`일 수 있다.
Target별 정확한 신호는 `peer_rid`로 식별되는 `ZLINK_COMPLETION_WRITABLE` record이며, 읽지 않은
WRITABLE record가 있는 동안 `ZLINK_POLLOUT`과 `ZLINK_POLLCOMPLETION`은 level로 유지된다. 이
record는 `zlink_completion_recv()`로 받는다.

유효한 `target_rid_`에 길이 0인 단일 part를 routed 송신하면 byte record를 보내지 않고 해당
peer 연결의 종료를 요청한다. 성공 시 이 입력 슬롯도 소비된다.

연결을 찾을 수 없으면 `ZLINK_SUBMIT_NOT_CONNECTED`를 반환한다. 전체 결과 대응은
[errno map](../03-errors.ko.md#result와-errno-대응)을 따른다.

### 4.1 UDP endpoint와 비신뢰 송신

> **0.37.0부터 QUIC 전송.** 0.36.0의 yojimbo/netcode 실험 구현(지원하지 않음, 2026-12-09)을 대체한다. 0.36.0 client와 0.37.0 서버는 서로 붙지 않는다(wire가 다름, 호환 계층 없음).

STREAM은 `udp://host:port`에도 bind한다. wire는 QUIC v1(RFC 9000)과 DATAGRAM 확장(RFC 9221)이다. QUIC 연결 하나가 STREAM 연결 하나이고 routing ID 하나를 받는다.
UDP는 PACKET 수신 모드에서만 쓴다. RAW mode에서 `udp://`를 bind하면 endpoint side effect 없이
`ZLINK_BIND_NOT_SUPPORTED`+`ENOTSUP`이다. 접속 토큰의 형식·검증·소비는 Framework의 [접속 토큰 검증](../../../../../framework/doc/framework/common/spec/server/04-session/04-connect-token.ko.md)이 정한다. Core는 토큰을 열지 않는다.

- **bind 전 설정:** `udp://` bind는 같은 socket의 `ZLINK_OPT_TLS_CERT`·`ZLINK_OPT_TLS_KEY`([소켓 공통 option](README.ko.md))를 QUIC TLS 1.3에 쓴다.
  인증서·키가 없으면 `udp://` bind는 `ZLINK_BIND_INVALID_ARGUMENT`+`EINVAL`이다. ALPN은 고정 문자열 `zlink-stream/1`이고 설정하지 않는다. 0-RTT와 resumption은 쓰지 않는다.
- **연결 수 상한:** 리스너 하나의 동시 연결은 `ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS`(기본 10000)까지다. 상한에 닿은 뒤 새 접속은 QUIC 핸드셰이크를 마치기 전에 거절되고,
  그 시도에는 연결·routing ID·이벤트가 생기지 않는다. 이미 연결된 연결에는 영향이 없다. 핸드셰이크 완료까지의 시간 상한은 `ZLINK_OPT_HANDSHAKE_IVL`이다([소켓 공통 option](README.ko.md)).
- **신뢰 경로:** client가 여는 양방향 stream 하나에 [§6.1](#61-wire-framing)의 PACKET frame을 바이트 그대로 이어 싣는다. 서버는 client 양방향 stream 1개만 허용하고
  단방향 stream은 허용하지 않는다. stream의 읽기 경계와 frame 경계는 서로 상관없다. 수신·송신·완료·연결 종료와 SNDHWM·RCVHWM·WRITABLE 계약은 TCP 연결과 같다
  (`zlink_send_rid`, `zlink_stream_recv_packet`). 다만 SNDHWM은 Core 큐에 더해 QUIC 계층이 상대 ACK 전까지 들고 있는 송신 바이트도 센다(송신 완료 때 반환).
  그래서 연결 하나가 쓰는 송신 메모리는 SNDHWM 안에 머물고, 같은 크기의 다음 송신이 TCP에서는 들어가도 `udp://`에서는 `EAGAIN`일 수 있다.
- **이벤트:** QUIC 핸드셰이크(TLS 1.3, ALPN, 상대 DATAGRAM 지원 확인)가 끝나면 `ZLINK_EVENT_ACCEPTED`와 `ZLINK_EVENT_CONNECTION_READY`(TLS 연결과 같은 시점),
  끊기면 `ZLINK_EVENT_DISCONNECTED`이다. 상대가 DATAGRAM(`max_datagram_frame_size`)을 광고하지 않으면 핸드셰이크 실패이고
  routing ID 없는 `ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL`(errno `EPROTO`)이다. ALPN이 다른 접속은 QUIC 계층이 연결을 만들기 전에
  거절하므로 서버 Core 이벤트가 없고, 상대는 핸드셰이크 실패를 받는다. client 인증서 검증을 켠 경우의 실패는 TLS와 같이 `ZLINK_EVENT_HANDSHAKE_FAILED_AUTH`(`EACCES`)이다.
  접속 토큰 거절은 Core 이벤트가 아니다. 검증에 실패해도 Framework는 연결을 끊지 않는다(TLS·WSS와 같음).
- **종료:** 연결이 닫혀 route가 회수되면 그 routing ID로의 새 신뢰 송신(`zlink_send_rid`)은 TCP와 같이 `ZLINK_SUBMIT_NOT_CONNECTED`+`EHOSTUNREACH`이다
  ([socket README](README.ko.md)의 "STREAM RID에 route 없음" 행). 새 비신뢰 송신은 아래 표의 `ENOTCONN`이고 대기 중인 비신뢰 건은 버린다. 이미 받은 신뢰 송신은 `ZLINK_OPT_LINGER`를 따른다.
  `zlink_close`는 지금처럼 바로 돌아오고, `zlink_ctx_term`은 모든 `udp://` 연결의 QUIC 종료 완료 뒤 돌아온다. LINGER가 유한하면 그 시간이 지나 남은 연결을 조용히 닫는다.
  LINGER가 무한(-1)이어도 끝이 있다: 상대가 응답하지 않으면 보낸 packet의 ACK를 16초 받지 못한 연결은 끊긴 것으로 끝나고(QUIC disconnect timeout),
  연결을 닫은 쪽은 CONNECTION_CLOSE 뒤 PTO의 3배(closing period, RFC 9000 §10.2)가 지나면 종료를 완료한다. 종료 완료 전에는 그 routing ID를 다시 쓰지 않는다.

```c
ZLINK_EXPORT zlink_submit_result_t zlink_stream_send_unreliable (
  void *stream_, const zlink_routing_id_t *target_rid_, uint8_t channel_,
  uint16_t binding_generation_, uint16_t header_length_,
  const void *body_, size_t body_size_);
```

`body_`는 PACKET frame의 `header | payload`이고 `header_length_`가 그 경계이다. 성공하면 호출 안에서 사본을 만든다.
`udp://` 연결에서는 QUIC DATAGRAM 하나에 big-endian `version:u8=1 | channel:u8 | seq:u32 | binding_generation:u16 | header_len:u16 | header | payload` 한 건을 싣는다
(나누지 않는다). 연결마다 `channel_`별로 보내지 않은 최신 1건만 남기고, 새 호출이 옛 것을 바꾼다.
`tcp`·`tls`·`ws`·`wss`·`ipc`·`inproc` 연결에서는 같은 연결별 큐에 넣되 비신뢰 prefix를 붙이지 않고 `body_`를 그대로 일반 길이 prefix 메시지로
쓴다(core wire 변경 없음). `inproc`은 엔진이 없어도 같은 큐·같은 번갈아 꺼내기·빈 큐로 시작 규칙을 그 연결의 송신 순서에서 지킨다. 채널과 binding 세대는 Framework header(`Unreliable` kind)가 나르므로 core는 `binding_generation_`을 쓰지 않는다.
엔진은 쓰기 직전에 신뢰 큐와 비신뢰 큐에서 1건씩 번갈아 꺼낸다. 비신뢰 큐는 SNDHWM·쓰기 가능 판정에 들어가지 않고, 새 연결은 빈
큐로 시작한다(끊긴 연결의 남은 것은 다시 보내지 않는다).
`udp://` 연결에서 꺼낸 1건은 QUIC 송신에 넘기고, 혼잡 제어·pacing 때문에 바로 보낼 수 없으면 QUIC 계층이 그 건을 버린다(늦게 보내지 않는다, 다시 시도하지 않는다).
`channel_`은 0~255 모두 쓸 수 있고 연결마다 채널 수 상한은 따로 두지 않는다. 대기 메모리는 연결마다 최대 256 × (890 + 10) byte이다.
`seq`는 연결마다 채널별로 0에서 시작해 1씩 늘고 `2^32`에서 0으로 돈다. 받는 쪽 core는 채널의 첫 packet을 그대로 받고, 그 뒤로는 `(seq - 마지막으로 받은 seq) mod 2^32`가 1 이상 `2^31` 미만일 때만 새 packet으로 받는다(serial number arithmetic). 같거나 오래된 packet은 버린다. 받은 packet은 PACKET frame으로 복원해 일반 수신 경로로 넘긴다.
신뢰 채널과 비신뢰 채널 사이에는 순서가 없다.

`ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY`는 `body_size_`의 공개 최대값 890을 돌려준다(`core/src/runtime/sockets/stream/unreliable_channel_queue.hpp`의 `zlink::unreliable::MaxUnreliableBodyBytes`가 소유자다).
`udp://` 연결에서는 그 연결이 실제로 실을 수 있는 크기가 더 작을 수 있다: 연결 한도 = min(890, 상대·경로가 허용하는 DATAGRAM 크기 − 10), 0 아래면 0.
제출 때 연결 한도를 넘으면 아래 표의 `EMSGSIZE`이다. 큐에 들어간 뒤 경로가 줄어 그 1건을 실을 수 없으면 버린다.
제출 때 검사하는 연결 한도는 core가 아는 경로 한도로 계산한다. 상대가 그보다 작은 DATAGRAM 크기를 광고한 경우 그 크기를 넘는 1건은 제출은 되고 송신 때 버린다.
다른 경로(`tcp`·`tls`·`ws`·`wss`·`ipc`)의 한도는 890 그대로이고, 모든 경로를 한 곳에서 검사한다.

| 경우 | 결과 | errno |
|---|---|---|
| 큐에 넣음(같은 채널의 보내지 않은 옛 것을 바꾼 경우 포함) | `ZLINK_SUBMIT_OK` | — |
| `stream_`이 STREAM handle이 아니거나 닫힘 | `ZLINK_SUBMIT_INVALID_HANDLE` | `EFAULT` |
| `body_size_` > 그 연결의 한도(위 문단, `udp://` 밖에서는 890) | `ZLINK_SUBMIT_INVALID_ARGUMENT` | `EMSGSIZE` |
| `body_`가 NULL, `body_size_ == 0`, `header_length_ == 0` 또는 `header_length_ > body_size_` | `ZLINK_SUBMIT_INVALID_ARGUMENT` | `EINVAL` |
| `target_rid_`의 연결이 없거나 종료 중 | `ZLINK_SUBMIT_NOT_CONNECTED` | `ENOTCONN` |
| context 종료 | `ZLINK_SUBMIT_TERMINATED` | `ETERM` |

QUIC 서버 없이 빌드한 core(client용 빌드)에서 `udp://` bind는 다른 미지원 transport와 같이 `ZLINK_BIND_NOT_SUPPORTED`+`EPROTONOSUPPORT`이고([소켓 공통 bind](README.ko.md)), UDP stream option(`UDP_MAX_CONNECTIONS`·`UDP_MAX_UNRELIABLE_BODY`) 설정·조회는 `ZLINK_CONFIG_NOT_SUPPORTED`+`ENOTSUP`이다.

모든 연결의 채널별 최신 큐는 core가 소유하고, 비신뢰 frame 종류(`Unreliable` kind)와 binding 세대 판정은 Framework가 소유한다
([stream-connector §5.1·§5.6](../../../../../framework/doc/framework/common/spec/stream-connector/32-stream-connector.ko.md#51-message-kind)).
큐 대기 시간 상한은 두지 않는다. 채널별 최신 1건만 남고, `udp://`에서는 보낼 수 없으면 QUIC 계층이 버리므로 상한이 따로 버릴 packet이 없다.

## 5. Raw receive

```c
ZLINK_EXPORT zlink_recv_result_t zlink_recv (
  void *s_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);
```

`parts_out_`과 `part_count_out_`은 필수이고 `source_rid_out_`은 선택 사항이다. 성공하면 source client의 routing ID를 가리키는
Core 소유 borrowed view — Core가 소유한 memory를 잠시 빌려 읽는 참조 — 를 받는다.
이 view의 수명과 무효화 조건은 [Socket 공통의 borrowed RID 규칙](README.ko.md#zlink_recv-와-zlink_router_recv)을 따른다.

RAW 수신 record는 단일 part다. 성공하면 `*part_count_out_ == 1`이고 앞 슬롯의 소유권이
호출자에게 이전되며 호출자는 `zlink_multipart_close()`로 해제한다. 실패하면 소유권이 이전되지
않는다. `parts_capacity_ < 1`이면 record를 소비하지 않고 필요한 수 `1`과
`ZLINK_RECV_BUFFER_TOO_SMALL`+`ENOBUFS`를 반환한다. `ZLINK_RECV_FLAGS_DONTWAIT` 호출에 데이터가 없으면
`ZLINK_RECV_NO_DATA`와 `EAGAIN`을 반환한다. `NONE`의 timeout·종료와 output 불변은
[Socket 공통](README.ko.md#zlink_recv-와-zlink_router_recv)의 data recv 계약을 따른다.

## 6. Packet receive와 framing

PACKET mode는 raw STREAM byte pipe 위에 `header + body` framing을 올리는 application
protocol을 위한 것이다. STREAM이 각 peer의 byte stream에서 packet을 완성해 bounded receive
queue에 넣고 application이 pull한다.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_stream_recv_packet(
  void *stream_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *header_out_,
  zlink_msg_t *body_out_,
  zlink_recv_flags_t flags_);
```

### 6.1 Wire framing

packet mode는 각 client byte stream에서 다음 frame을 순서대로 조립한다.

```text
+----------------+----------------+----------------+---------------+
| header_size:u16| body_size:u32  | header bytes   | body bytes    |
+----------------+----------------+----------------+---------------+
| big endian     | big endian     | exact length   | exact length  |
+----------------+----------------+----------------+---------------+
```

- `header_size`는 2-byte big-endian unsigned 16-bit 길이다.
- `body_size`는 4-byte big-endian unsigned 32-bit 길이다.
- 두 payload 길이는 모두 `0`일 수 있다. `header_size == 0 && body_size == 0`인
  packet도 길이 0인 유효한 `zlink_msg_t` 두 개로 반환된다.
- 6-byte prefix를 완전히 읽은 순간 `ZLINK_OPT_MAXMSGSIZE`를 snapshot한다. 양수이면
  `header_size`, `body_size`와 overflow-safe 합이 각각 상한 이하여야 한다. `0`과 음수는
  unlimited다.

### 6.2 Output과 ownership

`source_rid_out_`은 선택 output이고 `header_out_`·`body_out_`은 서로 다른 pointer인 필수
output이다. 두 message는 호출 전에 initialized empty 상태여야 한다. NULL 필수 output은
`ZLINK_RECV_INVALID_HANDLE`+`EFAULT`, alias나 non-empty message는
`ZLINK_RECV_INVALID_STATE`+`EINVAL`이다.

Successful receive는 source RID borrowed view와 header/body ownership을 caller에게 옮긴다.
Caller는 두 message를 각각 정확히 한 번 닫거나 다음 owner로 move한다. 길이 `0 + 0`인 packet도
길이 0인 유효한 message 두 개로 반환한다. `NO_DATA`와 모든 실패는 source pointer와 두 message를
변경하지 않는다. RID view의 수명과 무효화 조건은
[Socket 공통의 borrowed RID 규칙](README.ko.md#zlink_recv-와-zlink_router_recv)을 따른다.

`NONE`은 진입 시 `RCVTIMEO`를 snapshot하고, `DONTWAIT`과 timeout은
`ZLINK_RECV_NO_DATA`+`EAGAIN`이다. Blocking PACKET receive는 각 receive turn 시작에서
context termination을 관측한다. Wait 중이든 준비된 packet backlog를 drain 중이든 종료를
관측하면 `ZLINK_RECV_TERMINATED`+`ETERM`이며, socket shutdown은
`ZLINK_RECV_INVALID_STATE`+`ESHUTDOWN`이다.

### 6.3 Queue와 malformed framing

다음 상황은 malformed로 보고 해당 연결을 닫는다.

- 양수로 설정된 `maxmsgsize`보다 `header_size`, `body_size` 또는
  `header_size + body_size`가 큰 경우.
- length field는 도착했지만 전체 packet이 도착하기 전에 peer가 close/reset되는 경우 —
  즉 mid-length 또는 mid-payload close.

이 경우 STREAM monitor에 해당 `source_rid`의 disconnect event로 노출된다. 불완전한 packet은
application queue에 넣지 않으며 연결과 함께 decoder state도 폐기된다. 다른 peer의 decoder와
queue에는 영향을 주지 않는다.

`ZLINK_POLLIN`은 완성된 packet이 하나 이상 있을 때만 준비된다. 같은 source RID의 packet
순서는 보존하고 서로 다른 source의 packet은 Core receive queue에 들어간 순서로 반환한다.
Queue는 `RCVHWM`을 따르며 가득 차면 pipe read를 멈춰 backpressure를 전파한다. Packet을
조용히 버리거나 별도 무제한 queue를 만들지 않는다.

### 6.4 Packet 수신 정보: 비신뢰 packet의 channel과 binding 세대

```c
typedef struct zlink_stream_udp_message_info_t
{
    uint32_t size;               // caller가 sizeof(zlink_stream_udp_message_info_t)로 채운다
    uint32_t sequence;           // 비신뢰 packet의 채널별 seq(§4.1)
    uint16_t binding_generation; // 송신자가 prefix에 실은 binding 세대
    uint8_t channel;             // 비신뢰 채널 번호
    uint8_t unreliable;          // 0: 신뢰 경로, 1: 비신뢰 경로
} zlink_stream_udp_message_info_t;

ZLINK_EXPORT zlink_config_result_t zlink_stream_get_udp_message_info (
  const zlink_msg_t *header_, zlink_stream_udp_message_info_t *info_);
```

수신은 지금처럼 `zlink_stream_recv_packet`(§6)으로 한다. 시그니처·동작·ownership은 바뀌지 않고, 비신뢰 packet도 같은 함수로 같은 queue에서 받는다.
경로 정보가 필요한 호출자만 받은 `header_out_` message를 `zlink_stream_get_udp_message_info`에 넘겨 읽는다. core는 binding 세대를 해석하지 않는다.
지금 세대와 다른 packet을 버리고 세는 일은 세대를 소유한 Framework가 한다(Framework UDP 전송 스펙 §3.3).

| 경우 | 결과 | `info_` |
|---|---|---|
| 비신뢰 경로 header | `ZLINK_CONFIG_OK` | `unreliable = 1`, `channel`·`sequence`·`binding_generation`은 prefix 값 그대로 |
| 신뢰 경로 header(UDP 신뢰 stream), 그리고 TCP·TLS·WS·WSS·IPC 연결의 모든 header(비신뢰 큐로 보낸 것 포함 — 채널은 Framework header가 나른다) | `ZLINK_CONFIG_OK` | `size`를 뺀 모든 필드 0 |
| QUIC 서버 없이 빌드한 core | `ZLINK_CONFIG_OK` | 늘 신뢰 경로와 같다(모든 필드 0) |
| `header_` 또는 `info_`가 NULL | `ZLINK_CONFIG_INVALID_ARGUMENT` | 바꾸지 않음, `errno == EINVAL` |
| `info_->size` < 이 판의 크기(12 byte) | `ZLINK_CONFIG_INVALID_ARGUMENT` | 바꾸지 않음, `errno == EINVAL` |

- **기존 호출자 호환:** `zlink_stream_recv_packet`만 쓰는 호출자는 바뀌는 것이 없다. 비신뢰 packet을 일반 packet으로 받을 뿐이다.
- **구조 크기:** caller가 호출 전에 `info_->size`를 `sizeof(zlink_stream_udp_message_info_t)`(이 판에서 12 byte)로 채운다. core는 `size` 범위 안에서만 쓴다.
  caller는 호출 전에 구조 전체를 0으로 채우고 `size`를 넣는다. core는 `size` 안에서 자기가 아는 필드만 쓰고 나머지 바이트는 건드리지 않는다.
  필드는 구조 끝에만 더하고 `size`로 판을 구분한다. 그래서 더 큰 `size`를 넘긴 새 caller가 옛 core에서 모르는 필드를 읽으면 0이다.

## 7. Completion과 thread safety

STREAM wait token의 RID별 종료는 [§4 Routed send](#4-routed-send)를,
공통 종료·completion 수명은 [소켓 공통 whole-message send](README.ko.md#whole-message-send와-pending-admission)를 따른다.
Socket close는 토큰을 내부에서 끝내고 record를 전달하지 않으므로 필요한 결과는 close 전에 받는다. `peer_rid`는 submit에 지정한 logical RID snapshot이며 reconnect 뒤의
physical connection identity로 바뀌지 않는다. Completion drain, reservation 상한과 close
계약은 [소켓 공통](README.ko.md#completion-pull과-ownership)이 소유한다.

공개 socket handle의 thread safety와 close 계약은 [소켓 공통](README.ko.md)을
따른다. 같은 `zlink_msg_t`를 여러 thread가 동시에 사용할 수 없다.

## 8. Receive flow state

STREAM은 receive-flow 대상 socket type이 아니다.
`zlink_socket_set_receive_flow_state()`는 STREAM socket에 대해 `errno == ENOTSUP`과 함께
`ZLINK_CONFIG_NOT_SUPPORTED`를 반환하고 아무것도 바꾸지 않는다. 위에서 설명한 byte HWM,
low water mark와 transport backpressure는 그대로 유지된다. STREAM socket의 monitor는
`ZLINK_MONITOR_STATUS_DETAIL_FLOW_STATE`를 설정하지 않고
`ZLINK_EVENT_SEND_FLOW_PAUSED`, `ZLINK_EVENT_SEND_FLOW_RESUMED`,
`ZLINK_EVENT_FLOW_STATE_STALE`를 발생시키지 않는다.

## 9. Peer routing ID와 연결 종료

STREAM의 public routing ID는 Core가 연결별로 부여한 4 byte connection id다. `zlink_bind()`로
받아들인 연결마다 자기 socket이 id를 부여한다.
`zlink_disconnect_rid()`에 이 id를 전달하면 해당 연결에 종료 요청을 넣는다.
종료 요청은 그 연결에 이미 수락된 송신 frame 뒤에 놓인다. Core는 그 frame을 종료보다 먼저 쓰고, 종료 요청 때문에
버리지 않는다. 성공 반환은 peer가 그 frame을 받았다는 뜻이 아니다.
4 byte가 아닌 rid는 잘못된 인자로 실패한다. `zlink_disconnect_rid()` 함수 자체의
계약은 [소켓 공통](README.ko.md)이 소유하며, id를 내부에서 찾는 방법은
[§10 내부 구조](#10-내부-구조)가 설명한다.

## 10. 내부 구조

> **이 절의 계약 소유** — STREAM socket의 공개 계약은 이 문서의 §1–§9가 소유한다.
> 이 절은 그 중 WS/WSS 경로의 내부 최적화 구조, packet 조립 구현과 런타임 기본값을
> 설명한다.

### WS/WSS 경로

STREAM socket은 ZMP(zlink Message Protocol) handshake 없이 연결하는 외부
client(웹 브라우저, 게임 client 등)와 RAW 통신을 지원한다. tcp, tls, ws, wss
transport를 지원하며, 특히 WS/WSS 경로의 성능 최적화에 집중한다.

| Component | 파일 | 역할 |
|---|---|---|
| stream_t | src/runtime/sockets/stream/stream.cpp | STREAM socket 로직 |
| raw_encoder_t | src/runtime/protocol/raw_encoder.cpp | passthrough 인코딩 (framing 없음) |
| raw_decoder_t | src/runtime/protocol/raw_decoder.cpp | passthrough 디코딩 (byte span -> msg_t) |
| asio_raw_engine_t | src/runtime/engine/asio/asio_raw_engine.cpp | RAW I/O 엔진 |
| ws_transport_t | src/runtime/transports/ws/ | WebSocket transport |
| wss_transport_t | src/runtime/transports/tls/ | WebSocket + TLS transport |

```mermaid
sequenceDiagram
    participant App as Application
    participant SS as Stream Socket
    participant Eng as Engine
    participant Tr as Transport

    App->>SS: zlink_send_rid(rid, data)
    SS->>Eng: pipe_t::write()
    Eng->>Tr: raw_encode (passthrough byte, framing 없음)
    Tr->>Tr: ws::write
```

WS/WSS 성능 특성은 다음과 같다.

- **Read path** — 데이터는 Beast read buffer(`message_buffer`)에서 출력 `msg_t`로
  복사된다 (delivery 시 단일 copy).
- **Write path** — `msg_t` payload를 Beast write buffer로 직접 전달한다 (중간 copy
  없음).
- **Beast write buffer** — 기본값은 64KB다. WS write는 전달받은 buffer 하나를 단일
  binary frame(`async_write` 한 번)으로 보낸다. STREAM은 raw protocol이라 gather할
  header가 없으므로 gather write를 쓰지 않는다 — gather 여부는 연결을 만들 때 fast-path
  policy가 protocol 능력과 transport 능력으로 한 번 정한다.
- **Frame 분할** — `auto_fragment(false)`. 논리 message 하나가 하나의 WebSocket
  frame에 대응한다.

설계 트레이드오프는 다음과 같다.

- Speculative write 미지원 (WebSocket frame 기반)
- Gather write: WS/WSS transport는 `supports_gather_write()`로 능력을 알리지만, STREAM의
  raw protocol에는 gather할 header가 없으므로 STREAM 연결은 gather write를 쓰지 않는다.
  gather는 ZMP protocol을 쓰는 socket에서만 transport 능력과 함께 켜진다.
- TLS/WSS는 암호화 오버헤드 존재

### Packet 조립 구현

[§6](#6-packet-receive와-framing)의 packet receive를 구현하는 per-connection
누적기다. 들어오는 byte는 각 연결(pipe)의 packet state(`pipe_t::_stream_packet_state`)를
거친다. receive engine은 `pipe_->stream_packet_state()`로 이 상태에 접근한다.

```text
  wire bytes (arbitrary fragmentation)
         |
         v
  +-------------------------+
  | pipe packet state       |
  |   stage: prefix_stage   |
  |          header_stage   |
  |          body_stage     |
  +-------------------------+
         |
         v
  bounded packet receive queue
```

먼저 length field가 파싱된다. `header_size`와 `body_size`가 모두 확정되면 이후
도착하는 byte가 해당 연결의 packet state의 header/body buffer에 누적된다. packet이
완성되면 그 누적 buffer들이 새로 초기화된 `zlink_msg_t` header/body로 move —
data를 복사하지 않고 소유권만 옮기는 zero-copy 이동 — 되어 receive queue에 들어간다.
`zlink_stream_recv_packet()`은 queue record의 ownership을 caller output으로 옮긴다.

application마다 따로 하는 대신 STREAM 안에서 decode하도록 둔 이유는 두 가지다.

- **복사 한 번 감소.** application이 "조립된" contiguous buffer를 한 번 만졌다가
  다시 쪼갤 필요가 없다. 누적 buffer가 header/body message로 move(zero-copy)된다.
- **순서 보장.** per-`source_rid` 직렬화를 decoder와 receive queue에서 강제하므로, 호출자가 raw
  byte delivery 위에 별도 reorder 로직을 올릴 필요가 없다.

### 현재 STREAM 런타임 기본값

STREAM은 transport 전반에 공통된 기본 성능 프로파일을 쓴다. STREAM 외 공통 socket
기본값은 [Socket 공통의 내부 구조](README.ko.md#7-내부-구조)를 참고한다.

아래 값들은 STREAM의 내부 기본값이다.

- read drain: 활성
- speculative write: STREAM/TCP 경로에서 기본 활성
- RX slab buffering: 활성
- speculative write byte budget: `2097152`
- read drain max loops: `64`
- read drain max bytes: `1048576`

socket/listener 기본값은 다음과 같다.

- backlog: `65536`
- `sndhwm` / `rcvhwm`: Core memory budget을 STREAM 역할 하한·상한으로
  [water-filling](../glossary.ko.md#water-filling)한 physical queue별 applied HWM
- `sndbuf` / `rcvbuf`: 기본값 `-1`. OS 기본 buffer와 TCP 자동 조정에 맡김
- accept 동시성(STREAM 전용): 기본 `4`, 최대 `128`
- 세션 스케줄러(STREAM): 기본 `rr`

### 적응형 read/write target과 speculative read

STREAM 연결은 한 번의 kernel read/write로 옮길 byte 수(target)를 연결마다 따로 들고 있으며,
그 값은 관측한 결과에 따라서만 바뀐다. 이 절의 규칙은 Core의 I/O thread 안에서만 적용되는 내부 휴리스틱이고,
part ownership·queue 상한·순서 같은 공개 계약은 바꾸지 않는다. 배수와 판정 횟수는 계약이
아니라 현재 구현의 기록이며, 공개 동작을 바꾸지 않는 선에서 바뀔 수 있다.

**초기값과 상한.** 초기 target은 batch 크기 또는 4,096 byte에서 시작해
내부 초기 상한으로 제한하고, read는 `ZLINK_OPT_RCVBUF`,
write는 `ZLINK_OPT_SNDBUF`, 양쪽은 `ZLINK_OPT_MAXMSGSIZE`가 더 작으면 그 값으로 다시 제한한다.
최솟값은 1이다. 상한(max)은 초기값에서 시작해 read는 더 큰 양수 `RCVBUF`, write는 더 큰 양수
`SNDBUF`까지 올리고 `MAXMSGSIZE`로 제한한다. 해당 socket buffer option이 초기값보다 크지 않으면
상한도 초기값에 머문다. 따라서 buffer option을 지정하지 않은 연결의 target은 초기값에서 자라지
않는다.

**성장과 축소.** 직전 read가 요청한 byte를 모두 채웠으면 그 즉시 target을 2배로 올리고 상한에서
멈춘다. 한 번의 full read로 판정하며 연속 관측을 요구하지 않는다. 채우지 못한 read는 target을
바꾸지 않고, decoder에는 축소 규칙이 없다. encoder는 준비한 batch가 현재 target을 채우면 같은
방식으로 2배까지 올리고, message 경계를 가진 transport에서 현재 target의 절반도 채우지 못하면
초기값으로 되돌린다. decoder의 크기 변경은 그 read를 처리한 직후 적용하고, encoder의 크기 변경은
다음 output 준비 경계에서 적용해 이미 준비한 buffer를 바꾸지 않는다.

**Speculative read와 bounded drain.** 직전 read가 요청량을 모두 채웠을 때에만 같은 callback
안에서 다음 read를 곧바로 시도한다. 반복은 한 callback turn에서 64회, 그 turn에서 읽은 누계
1 MiB 미만까지이며, short read·`EAGAIN`·오류·종료·이미 걸려 있는 비동기 read 중 하나를 만나면
멈춘다. 멈춘 자리에서 조건이 살아 있으면 비동기 read를 다시 건다. 비동기 read는 연결마다 하나만
걸며, 그 사실을 I/O thread가 소유한 상태로 표시해 두 개가 동시에 걸리지 않게 한다.

### Peer rid disconnect 구현

`zlink_disconnect_rid()`는 4 byte routing ID를 `uint32_t`로 해석해 STREAM 라우팅
맵에서 pipe를 찾고 종료 요청을 넣는다. 공개 동작은 [§9](#9-peer-routing-id와-연결-종료)가
소유한다.

## 11. 구현 및 contract test 검증 요구

공개 표면(STREAM 함수 호출, completion pull, 반환 result·errno, monitor 이벤트)만으로
다음을 확인한다. 각 항목은 test 하나로 이어진다.

**생성, bind와 수신 모드**
- `zlink_connect()`는 mode와 관계없이 `ZLINK_CONNECT_NOT_SUPPORTED`+`ENOTSUP`로 side effect 없이
  실패한다.
- 기본 `UNSPECIFIED` 상태의 bind는 `ZLINK_BIND_INVALID_ARGUMENT`+`EINVAL`로 side effect 없이 실패한다.
- Bind 전에 RAW를 설정하면 성공하고 `zlink_recv()`만 허용되며 PACKET recv는
  `ZLINK_RECV_NOT_SUPPORTED`+`ENOTSUP`이다.
- Bind 전에 PACKET을 설정하면 성공하고 `zlink_stream_recv_packet()`만 허용되며
  raw recv는 `ZLINK_RECV_NOT_SUPPORTED`+`ENOTSUP`이다.
- Failed bind는 mode를 고정하지 않고, 첫 successful bind 뒤 mode와 NOTIFY setter는
  같은 값 설정도 `ZLINK_CONFIG_INVALID_STATE`+`EBUSY`로 실패한다.
- PACKET과 `NOTIFY=1`의 충돌 조합을 만드는 두 번째 setter는 순서와 관계없이
  `ZLINK_CONFIG_NOT_SUPPORTED`+`ENOTSUP`로 실패하고 기존 상태를 보존한다.
- RAW에서 `NOTIFY=1`이면 연결·해제가 길이 0 DATA record와 source RID로 반환되고, PACKET은
  monitor pull로 연결·해제 상태와 RID를 받는다.

**Routed send**
- STREAM의 RID별 송신·물리 종료 예외 검증은 [§4 Routed send](#4-routed-send), 공통 결과·재제출 검증은 [Socket whole-message send](README.ko.md#whole-message-send와-pending-admission)를 참조한다.

**Raw receive**
- 성공하면 `*part_count_out_ == 1`이고 앞 슬롯 소유권이 호출자에게 이전되어
  `zlink_multipart_close()`로 해제한다. 실패하면 소유권이 이전되지 않는다.
- `parts_capacity_ < 1`이면 필요한 수 `1`과 `ZLINK_RECV_BUFFER_TOO_SMALL`+`ENOBUFS`를 반환하고
  record를 소비하지 않는다.
- `DONTWAIT` 또는 `NONE` timeout에 데이터가 없으면 `ZLINK_RECV_NO_DATA`+`EAGAIN`이다.
- `source_rid_out_`의 borrowed view의 수명과 무효화 조건은 [Socket 공통의 borrowed RID 규칙](README.ko.md#zlink_recv-와-zlink_router_recv)을 따른다.

**Packet receive**
- `header_size == 0 && body_size == 0`인 packet도 길이 0인 initialized message 두 개로 성공한다.
- 6-byte prefix가 여러 raw read로 나뉘어도 완전한 packet 뒤 header/body를 정확히 한 번 반환하고,
  완성 전에는 `ZLINK_POLLIN`이 준비되지 않는다.
- NULL 필수 output은 `ZLINK_RECV_INVALID_HANDLE`+`EFAULT`, alias나 non-empty output은
  `ZLINK_RECV_INVALID_STATE`+`EINVAL`이며 queued packet과 output을 보존한다.
- 같은 `source_rid`의 packet은 도착 순서대로 반환되고 서로 다른 source는 Core receive queue
  admission 순서로 반환된다.
- `RCVHWM` 포화 시 pipe read를 멈춰 backpressure를 전파하고 packet을 drop하지 않는다.
- size 검사는 `maxmsgsize`가 양수일 때만 적용되고(기본 `-1`은 무제한),
  완전한 prefix 시점의 snapshot으로 `header_size`, `body_size` 또는 overflow-safe 합이 한계를 넘는 size 광고와
  mid-length·mid-payload close는 malformed로 연결이 닫히며 monitor에 해당
  `source_rid`의 disconnect 이벤트가 노출된다. 불완전한 packet은 application queue에 들어가지
  않는다.

**Completion**
- STREAM token의 RID별 결과는 [§4 Routed send](#4-routed-send), native completion readiness·drain 검증은 [Polling §4](../05-polling.ko.md#4-completion-polling)을 참조한다.

**Receive flow state와 monitor**
- `zlink_socket_set_receive_flow_state()`는 `ZLINK_CONFIG_NOT_SUPPORTED`와
  `errno == ENOTSUP`으로 실패하고 아무것도 바꾸지 않는다.
- STREAM monitor는 `ZLINK_MONITOR_STATUS_DETAIL_FLOW_STATE`를 설정하지 않고
  `ZLINK_EVENT_SEND_FLOW_PAUSED`, `ZLINK_EVENT_SEND_FLOW_RESUMED`,
  `ZLINK_EVENT_FLOW_STATE_STALE`를 발생시키지 않는다.

**연결 종료**
- 4 byte rid로 `zlink_disconnect_rid()`를 호출하면 해당 연결에 종료 요청이 들어가고,
  4 byte가 아닌 rid는 잘못된 인자로 실패한다.

<!-- zlink-nav:start -->
[소켓 목차](README.ko.md) | [이전: ROUTER](07-router.ko.md) | [다음: 프로토콜 개요](../protocol/README.ko.md)
<!-- zlink-nav:end -->
