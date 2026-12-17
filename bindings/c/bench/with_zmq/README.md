# with_zmq 벤치 정책

`bindings/c/bench/with_zmq/` 는 `libzmq` 와 `zlink` 를 동일 조건으로 비교하기
위한 벤치 표면이다.

이 디렉터리의 목적은 각 라이브러리의 모든 API 변형을 시험하는 것이 아니라,
패턴별로 같은 메시징 의미를 가진 경로만 비교하는 것이다.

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
실제 payload 크기와 메시지 메타데이터 크기의 합에 곱한다.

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

## Multi 벤치 표면

multi 벤치는 실제 비교에 사용하는 split client/server 경로만 공식 비교
표면으로 본다.

- `run_benchmarks_multi.sh` 와 `multi/run_comparison.py` 가 실행하는 바이너리만
  공식 비교 대상이다.
- `DEALER_DEALER`, `DEALER_ROUTER`, `ROUTER_ROUTER`, `PUBSUB`,
  `STREAM` 의 공식 비교 구현은 `multi/zlink/` 와 `multi/zmq/` 아래 대응 파일이
  직접 소유한다.
- STREAM client를 제외한 패턴별 client/server 파일은 각 라이브러리 폴더에 둔다.
- 대응 파일을 열면 각 패턴의 핵심 send/recv 흐름이 직접 보여야 한다.
- zlink 와 libzmq 의 구현은 파일 배치까지 대칭으로 유지한다.
- 예외: `STREAM client` 는 raw transport benchmark 이므로
  `bindings/c/perf/common/streamclient/` 구현을 직접 사용하는 것을 규칙으로 한다.
- 두 STREAM client 타깃은 `multi/common/bench_multi_stream_client.cpp`를 빌드한다.
  이 진입점은 C perf의 `perf_stream_bench_client.hpp`와
  `perf_stream_client_options.hpp`를 직접 사용한다.
- 두 `STREAM server`는 완성된 패킷을 같은 연결로 에코한다.
  libzmq 서버는 TCP에서 받은 조각을 routing ID별로 모아
  공용 STREAM 프레임 길이에 따라 패킷을 복원한다. 두 서버는 같은 연결
  요청 수를 처리하도록 listen backlog도 맞춘다.
- `bindings/c/perf/multi/src/` 는 perf 전용 표면이고, `with_zmq` 의 공식 비교 구현을
  직접 소유하면 안 된다.
- callback 기반 stream 변형은 제외한다.
- 실제 `with_zmq` multi 비교 경로는 recv 기반 benchmark surface 로 유지한다.
- 공식 비교에 쓰이지 않는 standalone multi 실험 코드는 `with_zmq` 공식 비교
  표면에 두지 않는다.

## Multi 측정 계약

`with_zmq` multi 측정 계약은 `bindings/c/perf` 의 공식 split-process 측정 방식과
같은 단계로 본다.

- 측정은 항상 split server/client 프로세스로 수행한다.
- size sweep 는 size-isolated 실행으로 처리한다.
  각 size 는 독립 프로세스 수명에서 측정하고 다음 size 로 넘어간다.
- warmup 과 active duration 은 `bindings/c/perf` 와 같은 의미를 유지한다.
  warmup 구간은 throughput 집계에서 제외하고 active 구간만 결과로 쓴다.
- runner 는 server `READY,<endpoint>` 이후 client 를 붙이고,
  client `CLIENT_READY,<size>` 이후 `START,<size>` 를 보내는 explicit
  start gate 를 사용한다.
- 즉 연결 준비와 측정 시작은 구분한다.
  connect 완료를 확인하는 보조 절차는 있을 수 있지만, 최종 집계 기준은
  explicit size start gate 다.
- one-way 패턴은 phase-aware payload (`warmup -> active`) 기준으로 집계한다.
- echo 패턴은 active window 동안의 request/reply completion 만 집계한다.
- STREAM은 raw client의 `CLIENT_READY,<size>` 이후 runner가 서버에
  `START,<size>`를 보낸다. runner는 서버의 `SERVER_START_READY,<size>`를
  받은 뒤 client를 시작한다. zlink 서버는 연결 중 monitor를 읽고, 모든 Core 연결의 준비를
  확인한 뒤 비교용 HWM을 적용한다. 처리량 구간 뒤 지연 시간을 전송률 제한 구간에서
  집계한다. 비교 벤치의 기본 연결 수는 10,000개다. C perf multi의 기본 연결 수와
  맞춰 실행하려면 `--clients 100`을 지정한다.
- `with_zmq` multi 는 recv 기반 비교 surface 이다.
  callback 기반 stream/spot 변형은 공식 비교 surface 가 아니다.
- 따라서 `with_zmq` 결과를 `bindings/c/perf` 와 비교할 때는
  split-process, size-isolated, recv-only 계약이 동일하다고 가정한다.

multi는 양쪽에 같은 명목 메시지 수를 설정한다. 기본은 방향별 100개,
STREAM은 10개다. libzmq는 HWM을 메시지 수로 받는다. zlink는 소켓에
`메시지 수 × (프레임 바이트 + sizeof(msg_t))`로 환산한 SNDHWM과 RCVHWM을
적용한다. STREAM zlink는 연결 준비에 auto-HWM을 사용하고, 준비가 끝나면
두 방향에 비교용 HWM을 적용한다. C perf multi의 auto-HWM은 전체
context의 연결 수와 바이트 예산을 반영한다. libzmq에는 그 context
정책에 대응하는 옵션이 없으므로 비교 벤치는 고정 메시지 수를 사용한다.

PUBSUB은 payload와 topic frame 각각의 크기와 메타데이터를 합산한다.
Core는 frame마다 메타데이터 64 B를 계산한다
(`core/src/runtime/core/pipe_write.cpp:1145`, `core/src/runtime/core/msg.hpp:223`).
STREAM 송신 frame에는 6 B 길이 접두사와 11 B `stream.echo` 헤더가 포함된다
(`bindings/c/perf/common/streamclient/perf_stream_common.hpp:95`).
STREAM 수신 대기열은 TCP 조각마다 회계하므로 명목 메시지 수는 완성된 패킷
크기 기준이다. STREAM raw 클라이언트에는 소켓 메시지 HWM이 없으며 양쪽
비교에서 동일한 클라이언트 구현을 사용한다.

## perf 정합성

`bindings/c/perf` 에서 측정 절차가 바뀌면 `bindings/c/bench/with_zmq/` 도 같은 benchmark
계약을 따라야 한다.

- zlink 쪽만 바꾸고 zmq 쪽을 그대로 두면 안 된다.
- zmq 쪽만 바꾸고 zlink 쪽을 그대로 두면 안 된다.
- `with_zmq` 는 두 라이브러리 사이 대칭성과 `bindings/c/perf` 와의 측정 정합성을
  동시에 유지해야 한다.
- 그래서 `with_zmq` 쪽 변경은 "누가 더 빠른가" 이전에
  "같은 절차를 측정하고 있는가"를 먼저 만족해야 한다.

## Multi 구조 원칙

`multi/` 는 `single/` 과 같은 방향으로 유지한다.

- 패턴별 client/server 파일을 열면 메시지 송수신 핵심 흐름이 바로 보여야 한다.
- 공용 helper 는 옵션 파싱, 측정, 공용 metric 처리, resource setup 까지만 맡는다.
- 패턴 고유의 send/recv 의미를 wrapper chain 뒤로 숨기면 안 된다.
- active 비교 패턴에 대해 한쪽 라이브러리만 얇은 wrapper 파일을 두면 안 된다.
- `multi/zlink/` 와 `multi/zmq/` 는 공식 비교 surface 이고, 공통 helper는
  핵심 send/recv 를 숨기면 안 된다.

## 해석 주의

`PUBSUB` 와 `ROUTER_ROUTER` 는 "함수 하나씩 맞추기" 로 끝나는 패턴이 아니다.
핵심은 semantic equivalence 다.

- `PUBSUB` 는 topic-aware delivery 의미가 맞아야 한다.
- `ROUTER_ROUTER` 는 routed multipart delivery 와 session setup 이 맞아야
  한다.

그래서 함수 이름이 달라도 메시징 의미가 같으면 올바른 대응으로 본다.

## 유지보수 규칙

`bindings/c/bench/with_zmq/` 아래 코드를 바꿀 때는 이 문서의 기준을 먼저
지켜야 한다.

새 경로가 이 규칙을 위반하면 다음 둘 중 하나로 처리한다.

- 두 라이브러리가 같은 계약을 따르도록 다시 설계한다.
- 아니면 `with_zmq` 비교 표면 밖에 둔다.
