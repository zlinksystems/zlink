# with_zmq 벤치 정책

`bindings/c/bench/with_zmq/` 는 `libzmq` 와 `zlink` 를 동일 조건으로 비교하기
위한 벤치마크다. 패턴별로 같은 메시징 동작을 비교한다.

## Linux 실행

시스템에 libzmq 4.3.5를 설치한다. Debian 및 Ubuntu에서는 `libzmq5` 또는
`libzmq3-dev` 패키지를 사용한다. CMake는 설치된 라이브러리가 저장소의
4.3.5 헤더와 일치하는지 확인한다.

저장소 루트에서 다음 명령을 실행한다. 각 명령은 필요한 벤치를
`bindings/c/build-bench-zmq/bin`에 빌드한 뒤 실행한다. Windows 빌드 루트는 `bindings/c/build-bench-zmq/windows-x64`다.
C perf는 전용 빌드 경로 `bindings/c/build`를 사용한다.

```bash
bash bindings/c/bench/with_zmq/run_benchmarks.sh
bash bindings/c/bench/with_zmq/run_benchmarks_multi.sh
```

## 기본 원칙

1. 같은 패턴이면 두 라이브러리는 같은 메시지 구조를 사용해야 한다.
2. single 벤치는 `msg_t` 기반 send/recv 를 기준으로 맞춘다.
3. 한쪽만 raw `data[]` send/recv 를 쓰고 다른 쪽만 `msg_t` 를 쓰면 안 된다.
4. `with_zmq` 에서는 callback 기반 recv 경로를 사용하지 않는다.
5. stream callback 기반 변형 모드는 `with_zmq` 비교 대상이 아니다.
6. routing, topic, multipart 의미가 있는 패턴은 그 의미를 양쪽에서 그대로
   유지해야 한다.
7. 같은 패턴인데 session setup, handshake, frame 구조가 다르면 그 벤치는
   유효한 비교가 아니다.

## "동일 조건"의 의미

동일 조건은 함수 이름이 같다는 뜻이 아니다.

다음을 맞춘다는 뜻이다.

- 같은 소켓 패턴
- 같은 routing 또는 topic 의미
- 같은 multipart 구조
- 같은 handshake 절차
- 같은 send/recv 모델
- 같은 benchmark 레이어의 payload 처리 방식

함수 이름이 달라도 같은 메시징 동작을 표현하면 대응 API로 볼 수 있다.

## Single 벤치 규칙

`single/` 아래 벤치는 다음 기준을 따른다.

- `PAIR`, `DEALER_DEALER`, `DEALER_ROUTER`, `ROUTER_ROUTER` 는 양쪽 모두
  `msg_t` payload send/recv 를 사용한다.
- `ROUTER_*` 패턴은 양쪽 모두 routing-id frame + payload `msg_t` 구조를
  유지한다.
- `ROUTER_ROUTER` 는 측정 전에 양쪽 모두 explicit handshake 를 수행한다.
- `PUBSUB` 는 양쪽 모두 topic-aware publish/subscribe 의미를 유지한다.
- `PUBSUB` payload 역시 `msg_t` 로 다룬다.
- single 벤치에서는 callback recv dispatch 를 허용하지 않는다.

single의 기본 SNDHWM과 RCVHWM은 양쪽 모두 0이다. zlink context의
auto-HWM도 끈다. C perf의 역압 해제 정책(`doc/perf/PERF_POLICY.md:185–189`)을 따른다.
`--hwm`, `--send-hwm`, `--recv-hwm`의 단위는 메시지다. 양수는 zlink에서
payload 길이와 두 part의 메타데이터 크기를 합하고 PUBSUB은 topic 프레임도 더해 곱한다.

| 항목 | with_zmq / libzmq·zlink | C perf single |
|---|---|---|
| 애플리케이션 스레드 | 송수신 1개 | 송수신 1개 |
| 송수신 묶음 | 최대 1,024개 또는 payload 4 MiB를 송신한 뒤 같은 수 수신 | 같은 묶음 한도 적용 |
| 기본 HWM | 0 | 0 |

비교 벤치는 양수 HWM을 지정한 경우 방향별 한도도 묶음 상한에 반영한다.
기본 HWM 0에서 같은 스레드가 묶음을 수신할 때까지 다음 묶음을 송신하지 않는다.

## 패턴별 기준

### `PAIR`

- 의미: routing 없는 단일 payload 메시지 교환
- 허용 형태:
  - `msg_t` send
  - `msg_t` recv

### `DEALER_DEALER`

- 의미: 외부에 routing frame 이 드러나지 않는 단일 payload 메시지 교환
- 허용 형태:
  - `msg_t` send
  - `msg_t` recv

### `DEALER_ROUTER`

- 의미: dealer 가 payload 1개를 보내고 router 가 source routing id 와
  payload 1개를 받는 구조
- 허용 형태:
  - dealer 쪽: `msg_t` send
  - router 쪽: routed `msg_t` recv

### `ROUTER_ROUTER`

- 의미: 명시적인 routed multipart 전달
- 허용 형태:
  - routed `msg_t` send
  - routed `msg_t` recv
  - 측정 전 explicit handshake

### `PUBSUB`

- 의미: topic frame + payload 1개
- 허용 형태:
  - topic 의미를 가진 publish
  - topic 의미를 가진 subscribe recv
  - payload 는 `msg_t`

## 공용 helper 규칙

`single/common/` 의 공용 helper 는 라이브러리 차이를 숨기는 용도가 아니라,
비교 계약을 강제하는 용도여야 한다.

helper 는 다음까지만 허용한다.

- `msg_t` payload 생성
- `msg_t` move
- routed multipart send/recv
- pub/sub topic + payload send/recv

helper 는 다음을 하면 안 된다.

- 한 라이브러리에서만 raw buffer send/recv 로 우회하기
- `with_zmq` 안에 callback dispatch 넣기
- 두 라이브러리 사이에서 논리적 메시지 구조를 바꾸기

## 기본 비교 범위

| Suite | 패턴 | Linux transport |
|---|---|---|
| Single | PAIR, DEALER_DEALER, DEALER_ROUTER, ROUTER_ROUTER, PUBSUB | tcp, ws, ipc, inproc |
| Multi | DEALER_DEALER, DEALER_ROUTER_SENDSEND, ROUTER_ROUTER_SENDSEND, PUBSUB | tcp, ws |
| Multi | STREAM | tcp |

모든 패턴은 64, 256, 1,024, 4,096, 16,384, 65,536 B를 기본으로 실행한다.
Single은 1초 warmup 뒤 5초 동안 한 묶음씩 보내고 받으며 처리량과 지연 시간을
집계한다. Multi는 기본 연결 100개와 server·client I/O thread 각 4개를 사용한다.
연결 준비 뒤 5초 동안 처리량을 집계하고, 이어서 전송률을 제한해 5초 동안
지연 시간을 집계한다. 각 크기는 별도의 server·client 프로세스로 실행한다.

Multi의 zlink 메시지 패턴은 C perf client와 server를 사용한다.
libzmq의 데이터 루프는 `zmq_msg_send`와 `zmq_msg_recv`로 프레임을 처리한다.
DEALER_DEALER는 server 수신량을, PUBSUB는 모든 subscriber의 수신량을,
두 SENDSEND 패턴은 client의 왕복 완료량을 센다. 지연 측정은 같은 실행의
처리량을 기준으로 80% 부하를 적용한다. libzmq 빌드가 `zmq_poller` API를
제공하면 다중 소켓을 한 번 등록해 대기한다. 그 외 빌드에서는 `zmq_poll`에
전달하는 소켓 배열을 재사용한다.

STREAM client는 두 라이브러리 모두 C perf의 raw client를 사용한다.
libzmq STREAM server는 routing ID별로 TCP 조각을 재조립한다. 조각 하나가
패킷 하나에 해당하면 수신 메시지를 그대로 보낸다. 패킷이 여러 조각에
걸치면 송신 메시지에 조각을 직접 모은다.

### 조건 차이

zlink ROUTER는 경로별 완료를 알린다. libzmq의 `ZMQ_POLLOUT`은 소켓 전체에 대한
알림이다. libzmq ROUTER와 STREAM server는 응답 하나를 보관하고 해당 목적지가
수락할 때까지 다음 입력을 처리하지 않는다. 다른 경로에 의해 소켓이 쓰기 가능해도
원래 경로의 재시도는 `EAGAIN`을 반환할 수 있다. 배압 시험은 큐가 찬 동안 응답이
보류되고 큐가 비면 같은 순서로 전달되는지 검사한다.

### 제외 범위

| 항목 | 이유 |
|---|---|
| Single·multi DEALER_ROUTER_REQREP, ROUTER_ROUTER_REQREP | C perf는 DEALER·ROUTER에서 미해결 요청을 여러 건 수락하고 reply token과 completion으로 각각 완료한다. libzmq의 REQ·REP 소켓은 교대로 송수신한다. `ZMQ_REQ_RELAXED`와 `ZMQ_REQ_CORRELATE`를 함께 켜면 두 번째 요청을 보낼 수 있지만 최신 요청의 응답만 받을 수 있다. DEALER·ROUTER에서 여러 요청을 각각 완료하려면 애플리케이션 프로토콜이 필요하다. |
| tls, wss | libzmq 4.3.5의 시스템 패키지는 zlink TLS transport와 같은 TLS 경로를 제공하지 않는다. ws2 패키지는 두 scheme에 `Protocol not supported`를 반환했다. |
| STREAM의 ws | C perf STREAM은 raw WebSocket의 binary payload를 에코한다. libzmq의 ws 메시지 경로는 ZeroMQ framing을 사용한다. |
| Multi ipc, inproc | C perf multi의 표준 transport에 ipc가 없다. inproc는 같은 프로세스의 context 안에서만 연결할 수 있다. |

Linux CMake 설정에 `-DSTD_LIBZMQ_LIBRARY=/path/to/libzmq.so.5.2.5`를
지정하면 해당 공유 라이브러리를 링크한다. 실행 파일은 측정 전에 실제 로딩한
경로를 기록하고 설정한 라이브러리와 다르면 종료한다. 묶음으로 옮겨 실행할 때는
기존 `BENCH_LIBZMQ_LIB_DIR`로 묶음의 라이브러리 디렉터리를 지정한다.
WS를 구성한 libzmq를
사용해야 WS를 비교할 수 있다. Windows 기본 transport는 Single의 tcp·inproc와
Multi의 tcp다.

## HWM과 결과 형식

Single은 양쪽 모두 [payload, empty]를 사용한다(`doc/perf/PERF_POLICY.md:337–342`).
시간과 헤더는 `bindings/c/perf/single/common/perf_single_metric_header.hpp:11–43`을 공유한다.

Multi는 각 칸의 본 측정 전에 zlink 서버와 클라이언트를 별도로 실행한다. 두 프로세스가 출력한
`AUTO_HWM_DETAIL`의 방향별 `sndhwm`과 `rcvhwm`이 적용 바이트 수 B다
(`bindings/c/perf/multi/common/perf_multi_runtime.hpp:372–385`).
그 줄은 연결이 소켓에 붙기 전에도 출력된다. 연결이 없으면 Core는 큐에 적용되지 않은 소켓 기본값
4,096,000 B를 돌려준다(`core/src/runtime/sockets/common/socket_base_monitor.cpp:127–132`). 그래서
STREAM이 아닌 패턴의 B는 모든 연결이 준비된 뒤에 읽은 `ZLINK_START_HWM`을 쓴다
(`multi/zlink/bench_zlink_server.cpp`, `bench_zlink_client.cpp`). 측정이 끝나면 `ZLINK_END_HWM`을
읽는다. libzmq도 시작과 끝의 `SNDHWM`·`RCVHWM`을 읽는다. `HWM_RUN` 줄에 두 값을 남기고, 시작과 끝이
다르거나 libzmq의 값이 환산한 값과 다르거나 연결마다 한도가 다르면 그 칸의 두 결과를 실패로 처리한다.
읽는 일은 모두 측정 구간 밖에서 한다.

두 SENDSEND의 zlink 서버는 모든 연결이 준비된 뒤 context auto-HWM을 한 번 다시 계산한다
(`doc/perf/PERF_MULTI_TEST_POLICY.md:377–379`). 이 계산과 읽기가 active 구간보다 먼저 끝난 시간을
`HWM_LEAD_MS` 줄에 남긴다. 먼저 끝나지 않은 칸은 실패다. 두 라이브러리의 SENDSEND 클라이언트는 모든
연결이 준비된 뒤 첫 구간을 열기 전에 똑같이 100 ms를 기다린다(`multi/common/bench_multi_start_delay.hpp`).
libzmq의 방향별 메시지 한도는 `max(1, min(INT_MAX, floor(B / R)))`다.
0은 무제한이므로 최소 1개를 허용한다. 보고서의 HWM 줄에 B, R, 메시지 수를 기록한다.

- R은 한 레코드의 프레임별 데이터 길이와 `sizeof(zlink_msg_t)`의 합이다
  (`core/src/runtime/core/pipe_write.cpp:1145–1153`, `core/src/runtime/core/ctx_options.cpp:206–209`).
  메시지 본문은 크기와 C perf 측정 헤더 길이 중 큰 값이며 빈 두 번째 part도 계산한다.
  PUBSUB은 topic 프레임을 더한다(`bindings/c/perf/multi/src/perf_multi_pubsub_server.cpp:31`).
- STREAM은 길이 접두사와 메시지 이름을 포함한 프레임 하나다
  (`bindings/c/perf/common/streamclient/perf_stream_common.hpp:95–97`).
  공용 raw client에는 소켓 HWM을 설정하지 않는다. libzmq STREAM 수신은 TCP 조각을
  세므로 실제 대기 바이트 수는 레코드 기준 환산값과 다를 수 있다.

보고서 파일은 `perf_c_<single|multi>_<platform>_<timestamp>.txt` 형식이다.
C perf와 같은 RESULT 필드 순서를 사용하며 두 번째 필드에 `libzmq` 또는
`zlink`를 기록한다. 표에는 라이브러리 열을 붙인다. 처리량은 단방향
`msg/s` 또는 왕복 `ops/s`, 대역폭은 `MB/s`, 지연 시간은 `ms`다.

Single과 Multi 모두 `BENCH_FIRST=zlink` 또는 `BENCH_FIRST=libzmq`로
칸마다 어느 라이브러리를 먼저 실행할지 지정한다. 기본 순서는 Single에서
libzmq 먼저, Multi에서 zlink 먼저다. Multi는 본 측정에서 적용한 zlink
큐 한도가 사전 실행과 다르면 같은 칸의 두 결과를 실패로 처리한다.

libzmq 중계 서버는 막힌 경로의 응답을 순서대로 보관하고 다른 경로를 계속 처리한다
(`multi/zmq/bench_zmq_relay.hpp`). 보관 한도는 zlink 소켓의 대기 토큰 수와 같은 65,536건이다.
다시 보낸 횟수는 `LIBZMQ_RELAY_BLOCKED`, 보관한 응답 수와 한꺼번에 보관한 최대 건수는 `LIBZMQ_RELAY_HELD`, STREAM 서버가 막힌
횟수는 `LIBZMQ_STREAM_BLOCKED` 줄에 남긴다.
