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

Multi 메시지 패턴은 C perf의 client·server 소스를 양쪽에서 빌드한다.
libzmq는 비교 벤치의 호환 헤더를 통해 같은 측정 절차를 사용한다.
DEALER_DEALER는 client가 보내고 server가 수신한다. PUBSUB는 server가
발행하고 client가 수신한다. 두 방향성 패턴은 수신 측과 송신 측이 단계 종료
신호를 교환한다. 두 SENDSEND 패턴은 client와 ROUTER server 사이를 왕복한다.

STREAM은 양쪽에서 C perf raw client를 사용한다. 연결 준비 뒤 runner가
server의 준비 응답을 확인하고 client를 시작한다. libzmq STREAM server는
TCP 조각을 routing ID별로 모아 완성된 패킷을 에코한다. zlink STREAM server는
Core 연결 준비를 확인한 뒤 auto-HWM을 다시 계산한다. libzmq는
`ZMQ_STREAM_NOTIFY`의 빈 연결 알림으로 접속 수를 확인한 뒤 준비를 알린다.
송신이 막히면 현재 패킷만 보관하고 `ZMQ_POLLOUT`을 기다린다.
이미 보낸 routing ID는 다시 보내지 않는다.

### 조건 차이

zlink ROUTER는 경로별 완료를 알린다. libzmq의 ZMQ_POLLOUT은 소켓 전체에 대한
알림이다. 다른 경로가 열려 있어도 원래 경로로 재시도하면 EAGAIN이 날 수 있다.
호환 계층은 소켓당 대기 토큰 하나를 보관한다(std_compat/zlink.h:208–226,721–752).
두 번째 응답도 막히면 C perf 서버가 수신을 멈출 수 있다
(bindings/c/perf/multi/common/perf_multi_relay_server.hpp:229,313–319,440).
test_router_backpressure.cpp는 두 경로 중 하나를 막고, 재시도 뒤 순서와
수신 횟수를 검사한다. STREAM도 한 경로가 막히면 다른 경로의 처리가 지연될 수 있다.

### 제외 범위

| 항목 | 이유 |
|---|---|
| Single·multi DEALER_ROUTER_REQREP, ROUTER_ROUTER_REQREP | C perf는 DEALER·ROUTER에서 미해결 요청을 여러 건 수락하고 reply token과 completion으로 각각 완료한다. libzmq의 REQ·REP 소켓은 교대로 송수신한다. `ZMQ_REQ_RELAXED`와 `ZMQ_REQ_CORRELATE`를 함께 켜면 두 번째 요청을 보낼 수 있지만 최신 요청의 응답만 받을 수 있다. DEALER·ROUTER에서 여러 요청을 각각 완료하려면 애플리케이션 프로토콜이 필요하다. |
| tls, wss | libzmq 4.3.5의 시스템 패키지는 zlink TLS transport와 같은 TLS 경로를 제공하지 않는다. ws2 패키지는 두 scheme에 `Protocol not supported`를 반환했다. |
| STREAM의 ws | C perf STREAM은 raw WebSocket의 binary payload를 에코한다. libzmq의 ws 메시지 경로는 ZeroMQ framing을 사용한다. |
| Multi ipc, inproc | C perf multi의 표준 transport에 ipc가 없다. inproc는 같은 프로세스의 context 안에서만 연결할 수 있다. |

ws2에서 사용한 Ubuntu libzmq 4.3.5는 `zmq_has("draft")`가 0이고 ws bind가
성공했다. 다른 패키지에서 ws가 제공되지 않으면 `--transports tcp`로
TCP만 실행할 수 있다. Windows 기본 transport는 single의 tcp·inproc와
multi의 tcp다.

## HWM과 결과 형식

Single은 양쪽 모두 [payload, empty]를 사용한다(`doc/perf/PERF_POLICY.md:337–342`).
시간과 헤더는 `bindings/c/perf/single/common/perf_single_metric_header.hpp:11–43`을 공유한다.

Multi는 각 칸에서 zlink를 먼저 실행한다. 서버와 클라이언트가 출력한
`AUTO_HWM_DETAIL`의 방향별 `sndhwm`과 `rcvhwm`이 적용 바이트 수 B다
(`bindings/c/perf/multi/common/perf_multi_runtime.hpp:372–385`).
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

Set `BENCH_FIRST=zlink` or `BENCH_FIRST=libzmq` before running either suite to
choose which library runs first in each cell. Single defaults to libzmq first.
Multi defaults to zlink first and probes the applied zlink queue limits in a
separate launch before each cell. Multi rejects both results if the zlink limits
change between the probe and a measured run.
