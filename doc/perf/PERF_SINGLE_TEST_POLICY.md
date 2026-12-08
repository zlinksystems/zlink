# zlink Single Performance Test Policy

> **적용 범위**: zlink 전체 (core + bindings) — single-client 벤치마크
> **Policy Version**: 3.0
> **Date**: 2026-12-08
> **Scope**: `perf/single` 성능 테스트 정책
>
> 본 정책은 `bindings/c/perf`의 single C benchmark와 in-repo single perf 자산이
> 존재하는 바인딩에 동일한 기준으로 적용한다.
> 단, 각 언어의 구현 완성도와 지원 패턴 범위는 다를 수 있으므로 실제 parity
> 수준은 언어별로 점검/정렬 대상이 된다.
>
> 언어별 적용 범위는 [PERF_POLICY.md](PERF_POLICY.md) 상단을 참조한다.
>
> **상위 문서**: [PERF_POLICY.md](PERF_POLICY.md) — 공통 원칙, 디렉터리 구조,
> RESULT 형식, 결과 저장, 출력 형식, 실패 처리, 환경 변수(공통), 리팩토링 원칙
>
> **관련 문서**:
> [PERF_MULTI_TEST_POLICY.md](PERF_MULTI_TEST_POLICY.md)
>
> 본 문서는 single suite **전용** 정책만 기술한다.
> 양 suite에 공통으로 적용되는 규칙은 상위 문서에서 관리한다.
> Spot 성능 시험은 Framework 성능 시험이 소유하며 binding single suite에는 포함하지 않는다.
---

## 1. Single 핵심 정책

| 항목 | 기준 |
|------|------|
| 목적 | 메시지 하나를 보내고 받는 데 **바인딩이 쓰는 비용**을 언어 간 같은 조건으로 잰다 |
| 측정 모델 | ready + warmup + active(duration). active는 **묶음 송수신**을 반복한다 |
| 실행 단위 | **한 프로세스·한 스레드**가 송신 소켓과 수신 소켓을 모두 소유하고 진행한다 |
| 역압 | **끔**: 두 소켓 모두 `SNDHWM 0`·`RCVHWM 0`(무제한, core/doc/spec/core/socket/README.ko.md:364·1395). 쌓이는 양은 묶음 크기 N이 정한다 |
| throughput | one-way는 `active 수신 건수 / active 시간(초)` (msg/s), request-reply는 `active 왕복 완료 수 / active 시간(초)` (ops/s) |
| latency | 참고값. 묶음 안에서 송신 시각부터 수신 시각까지(묶음 대기 시간을 포함하므로 지연 목표에 쓰지 않는다) |
| 대표값 | runs > 1일 때 metric별 median |
| 저장 경로 | `perf/results/single/report/` 단일 |

- 결정: 대표님 2026-12-08 08:56·08:57(#6740). 실사용 처리량과 역압 동작은
  [multi](PERF_MULTI_TEST_POLICY.md)가 잰다. single은 스레드·프로세스 배치와 역압 대기를 빼서,
  언어마다 다른 병렬 실행 방식(Python GIL, Node worker 등)이 결과에 섞이지 않게 한다.
- Single suite는 `PAIR`, `PUBSUB`, `DEALER_DEALER`, `DEALER_ROUTER`, `ROUTER_ROUTER`,
  `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP` 7개 pattern을 측정한다(D-BP6이 D-BP3을 되돌림).
- cpu/mem은 single 기본 perf surface와 RESULT 계약에 포함하지 않는다.
- `single`의 공식 lifecycle은 `ready -> active`다.
- size 변경 시마다 별도 프로세스로 실행하여 케이스 간 메트릭 오염을 방지한다.
- ready bool/count를 복사하기 위한 별도 state struct, heap alloc, mutex/cv 계층은
  만들지 않는다.
- 한 줄 요약: `single = ready + active(한 스레드 묶음 송수신, 역압 끔)`

### 1.1 실행 모델

#### 1.1.1 한 스레드 묶음 송수신

러너는 측정 케이스마다 프로세스 하나를 띄우고, 그 안의 **스레드 하나**가 모든 소켓을
만들고 진행한다. active 구간은 다음 묶음을 반복한다.

```text
while now < active_deadline:
    # 1) 송신: N개를 차례로 제출한다. 역압이 꺼져 있어 제출은 기다리지 않고 수락된다
    repeat N: send(message)            # REQREP: request 제출
    # 2) 수신: 같은 스레드가 N개를 모두 받는다
    repeat N: recv(message)            # REQREP: replier가 request N개를 받아 reply,
                                       #         requester가 reply N개를 완료
    집계(N)
```

- **묶음 크기 N**: 한 묶음에서 보내고 받는 메시지 수. 쌓이는 양(메모리)을 N이 제한한다.
  값과 근거는 [§1.1.3](#113-묶음-크기와-측정-창)이 정한다. 모든 언어가 같은 N을 쓴다.
- 송신은 그 언어 binding의 공개 송신 terminal을 쓴다. 역압이 꺼져 있으므로 blocking terminal도
  대기하지 않는다. 제출 결과가 `BACKPRESSURED`이면 정책 위반(소켓 옵션 설정 누락)으로 실패
  처리한다.
- 수신은 공개 수신 API를 쓴다. 묶음의 첫 메시지는 poller `POLLIN` 대기(timeout `-1`) 또는
  blocking recv로, 나머지는 nonblocking recv drain으로 받는다. drain 중 아직 도착하지 않았으면(`NO_DATA`)
  같은 스레드에서 blocking recv로 기다린다. callback으로 data delivery를
  집계하지 않는다.
- request-reply 패턴: requester가 request N개를 제출하고, 같은 스레드가 replier 소켓에서 request
  N개를 받아 reply를 보내고, requester가 reply completion N개를 완료한다. 순서는 이 세 단계로
  고정한다. binding의 공개 request terminal이 awaitable이면 그 스레드가 직접 completion을
  진행해 완료시킨다(그 언어 런타임의 공유 executor·다른 스레드의 event loop에 맡기지 않는다).
- 묶음 사이에 sleep, yield, 다른 스레드로의 hand-off를 넣지 않는다.

#### 1.1.2 금지

- 송신과 수신을 다른 스레드·프로세스·worker·goroutine에 두는 것(언어 런타임이 스레드를 나누는
  경우 포함). Go는 이 스레드를 `runtime.LockOSThread()`로 고정한다.
- 진행을 그 스레드가 아닌 주체에 넘기는 것: 공유 thread pool, 런타임 소유 executor,
  다른 스레드의 event loop. 한 스레드가 스스로 진행시키는 awaitable(C++ `co_await`·.NET `Task`·
  Node `Promise`·Rust `Future`·Python `asyncio`의 자체 loop)은 허용한다.
- 역압(HWM)을 켜고 재는 것, 제출 거절을 sleep·재시도로 넘기는 것.
- 묶음 안에서 한 건 보내고 한 건 받는 RTT 루프(N=1은 [§1.1.3](#113-묶음-크기와-측정-창)이
  정한 N이 아닐 때 금지).

#### 1.1.3 묶음 크기와 측정 창

| 값 | 규칙 | 근거(#6740 C 시제품 측정, ws2 Core 1.28.0, 666칸×3회) |
|----|------|------|
| 묶음 크기 N | `N = min(1024, max(1, floor(4 MiB / msg_size)))` — 64·256·1024·4096 B는 1024, 16384 B는 256, 65536 B는 64 | 64 B는 N=1024에서 포화(직전 N 대비 +1.8%), 1024 B는 N=1024가 관측 최고의 98%, 16384 B는 N=256이 최고. 측정한 크기에서 N=1 대비 RSS 증가는 최대 12.5 MiB(16384 B, N=256)였다 |
| request-reply N | `N_rr = min(N, Core가 한 연결에서 동시에 받아 주는 request 수)` — 64·256·1024 B는 1024, 4096 B는 466, 16384 B는 7, 65536 B는 1 | Core는 HWM과 별개로 미해결 request를 연결마다 work budget 32 MiB·16,384건으로 제한한다(core/doc/spec/core/systems/06-auto-hwm.ko.md "Pending request 수용"). 수는 그 식에 2 part(payload+빈 tail), 64-bit `msg_t`를 넣은 값이며 Python·Java runner smoke에서 거절 위치가 일치했다(4096 B 467번째, 16384 B 8번째, 65536 B 2번째). Core 한도가 바뀌면 이 표를 함께 고친다 |
| warmup | 1,000 ms. ready(PUBSUB는 settle) 뒤 같은 묶음 루프를 돌리고 집계하지 않는다 | 0·250·500·1,000 ms 비교에서 네 조합 모두 CV 2% 이하인 유일한 값 |
| 측정 창 | `--duration` 기본 5초(변경 없음) | 1·3·5초 모두 전 칸 CV 2%를 만족하지 못했고 창 사이 차이가 잡음 안이었다. 편차는 runs median으로 줄인다 |

- request-reply 패턴의 묶음 크기는 N 대신 N_rr이다. 65536 B의 N_rr=1은 §1.1.3이 정한 값이므로 §1.1.2의 RTT 루프 금지에 해당하지 않는다.
- 모든 언어가 같은 N·warmup·창을 쓴다. C와 바인딩을 같은 값으로 재므로 lang÷C 비율이 비교 대상이다.
- 65536 B에서 N=64의 C 처리량은 N=1보다 낮다(관측 최고의 58%). 같은 N을 쓰는 비교에는 영향이 없고,
  규칙 하나로 모든 크기를 정하기 위해 받아들인다.

#### 1.1.4 공통

- 유효 집계: throughput과 latency는 active 구간 안에서 받은(REQREP는 완료된) 유효 header 메시지만
  계산한다(§2.1). deadline에 걸친 묶음은 끝까지 받되 deadline 이후 받은 메시지는 집계하지 않는다.
- active deadline 뒤에는 새 묶음을 시작하지 않는다. 진행 중인 묶음의 나머지를 받은 뒤 종료한다.
  한 스레드가 송·수신을 모두 쥐므로 wire stop token은 쓰지 않는다.
- latency sample 계산, percentile sample 축적은 수신 단계에서 처리한다.

### 1.2 실행 계약 불변식

- `single`의 최소 측정 단위는 `pattern/transport/size/run` 이다.
- runner는 size마다 perf 바이너리를 **다시 실행**해야 한다.
- 하나의 perf 바이너리 프로세스가 여러 size를 내부 루프로 순회하면 정책 위반이다.
- perf 바이너리는 해당 size 케이스를 측정하고 `RESULT` line만 출력한다.
- size 반복 실행, runs 집계, markdown table 출력, 결과 파일 저장은 runner 책임이다.
- single 리팩토링은 위 책임 분리를 유지해야 하며, 변경 시 자동 검증(test)도
  함께 갱신해야 한다.

### 1.3 금지 단계/개념

`single`에서 아래 단계/개념은 새로 만들지 않는다.

- `preflight`
- `prime`
- `settle`
- `stable`
- `quiet`
- `expected_ready_count > 1`

위 항목이 이미 존재하지만 실제로는 ready 이벤트 하나 대기하거나 phase 종료를
우회적으로 표현한 것뿐이면 삭제한다.

> 공통 금지 단계(`quiescent` 등)는 [PERF_POLICY.md § 1.1](PERF_POLICY.md) 참조.

### 1.4 Poller wait timeout과 종료

| 항목 | 규칙 |
|------|------|
| 묶음 첫 메시지 대기 | active 안에서는 poller wait timeout **`-1`** 또는 blocking recv. deadline이 지난 뒤의 모든 수신(묶음 첫 수신 포함)은 `RCVTIMEO` 상한을 받는다 |
| active deadline 이후 | 새 묶음을 시작하지 않는다. 진행 중 묶음의 남은 메시지를 받고 종료한다 |
| 종료 신호 | 없음. 한 스레드가 송·수신을 모두 쥐므로 wire stop token·`sender_done` 플래그·별도 fd를 쓰지 않는다 |

---

## 2. Phase 규칙

```text
[single phase]:
raw pattern      = [ready] -> [warmup] -> [active(duration)] -> [batch finish] -> [done]
PUBSUB            = [ready] -> [post_ready_settle] -> [warmup] -> [active(duration)] -> [batch finish] -> [done]
```

| Phase | 방식 | 기본값 | 환경 변수 |
|-------|------|--------|-----------|
| ready | event-based | raw socket `CONNECTION_READY` | `PERF_CONNECT_READY_TIMEOUT_MS` 계열 timeout |
| post-ready settle | bounded stabilization | PUBSUB만 수행 | `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` |
| warmup | time-based, 같은 묶음 루프, 집계 안 함 | 1,000 ms(§1.1.3) | 없음(고정) |
| active | time-based, 묶음 반복 | 5초(§1.1.3) | `PERF_SINGLE_DURATION_SECONDS` |
| batch finish | 진행 중 묶음의 남은 메시지 수신(REQREP는 완료). 상한은 수신마다 새로 주지 않고 `deadline + RCVTIMEO`를 묶음 마무리의 끝으로 하는 누적 예산이다 | 모든 패턴 | `PERF_SINGLE_RCVTIMEO_MS` 계열 timeout bound |

### 2.0.1 Single 패턴별 handshake 고정

아래 표는 `bindings/c/perf` single runner와 benchmark binary가 사용하는
패턴별 handshake 계약이다. 다른 바인딩 single perf는 같은 ready source,
active 시작 조건, 종료 신호를 사용해야 한다.

| 패턴 | 실행 구조 | ready gate | active 시작 | 종료 |
|------|-----------|------------|-------------|------|
| `PAIR` | 한 스레드가 두 소켓을 소유 | raw socket `CONNECTION_READY` | ready gate 통과 직후 `phase=active` | 진행 중 묶음 수신 후 종료 |
| `DEALER_DEALER` | 한 스레드가 두 소켓을 소유 | raw socket `CONNECTION_READY` | ready gate 통과 직후 `phase=active` | 진행 중 묶음 수신 후 종료 |
| `DEALER_ROUTER` | 한 스레드가 두 소켓을 소유 | raw socket `CONNECTION_READY`, routing self-check는 단발성 1회만 허용 | ready gate와 self-check 통과 직후 `phase=active` | 진행 중 묶음 수신 후 종료 |
| `ROUTER_ROUTER` | 한 스레드가 두 소켓을 소유 | raw socket `CONNECTION_READY`, routing self-check는 단발성 1회만 허용 | ready gate와 self-check 통과 직후 `phase=active` | 진행 중 묶음 수신 후 종료 |
| `DEALER_ROUTER_REQREP` | 한 스레드가 requester·replier 소켓을 소유 | raw socket `CONNECTION_READY`, routing self-check는 단발성 1회만 허용 | ready gate와 self-check 통과 직후 `phase=active` | 진행 중 묶음의 reply 완료 후 종료 |
| `ROUTER_ROUTER_REQREP` | 한 스레드가 requester·replier 소켓을 소유 | raw socket `CONNECTION_READY`, routing self-check는 단발성 1회만 허용 | ready gate와 self-check 통과 직후 `phase=active` | 진행 중 묶음의 reply 완료 후 종료 |
| `PUBSUB` | 한 스레드가 publisher·subscriber 소켓을 소유 | raw socket `CONNECTION_READY` 후 bounded post-ready settle | post-ready settle 완료 직후 `phase=active` | 진행 중 묶음 수신 후 종료 |

- single suite에는 runner stdin/stdout `READY` / `CLIENT_READY` / `START`
  orchestration을 만들지 않는다. single handshake는 한 스레드 안의 ready gate로 닫힌다.
- `PUBSUB`의 post-ready settle은 C 기준에 있는 bounded 절차다. 이를 다른 패턴으로
  확장하거나 sleep 기반 별도 ready gate로 재해석하면 안 된다.
- `setup_connected_pair()`는 내부적으로 low-cost monitoring ready gate를
  캡슐화한 helper인 경우에만 허용된다. 별도/독자적인 start gate 규칙으로
  취급하지 않는다.
- C binding처럼 `PAIR`, `DEALER_DEALER`, `PUBSUB`의 active recv/send 골격이
  거의 같은 경우에는 `single/common`으로 skeleton을 올릴 수 있다. 이때도
  패턴 파일에는 각 패턴이 실제로 사용하는 zlink API 호출과 ready 규칙이
  그대로 보여야 한다.
- pattern별 low-cost ready event는 single 측정의 공식 start gate다. benchmark
  시작 전 준비 판정은 monitoring event로 해결하고, perf 파일 안의 커스텀
  handshake loop, sleep, monitor snapshot polling으로 대체하지 않는다.
- 예외: `PUBSUB`은 ready gate 통과 후 bounded post-ready settle을 수행한다.
- 패턴 파일에서는 공통 helper를 통해 `wait_*ready*()` 형태로 감싸도 된다.
  이 경우에도 ready source는 반드시 위 표의 pattern contract 와 일치해야 한다.
- active에서만 throughput/latency를 계산한다.
- `single`은 별도 settle/prime phase를 두지 않는다.
- 단, 아래 절차는 본 문서에 정의된 의미로 반드시 수행한다.
  - post-ready settle: `PUBSUB`에서 수행한다.
  - batch finish: 모든 패턴에서 진행 중 묶음을 끝까지 받는다(§1.4).
- latency sample은 내부적으로 nanosecond 단위로 누적하고, RESULT line과
  사람이 읽는 report/table에는 millisecond 단위로 표시한다.
- 다음 size는 별도 프로세스로 다시 시작한다.
- monitor-ready 이후 필요한 protocol self-check는 단발성 검증 1회만
  허용하며, `PUBSUB` 예외를 제외한 sleep 기반 보정은 금지한다.
- C 기준 코드가 같은 위치에서 `perf_socket_poll(NULL, 0, N)`을 쓰는 idle wait는
  sleep 기반 보정이 아니다. binding perf는 public empty-poll API나 public
  timer/poller 기반 idle helper로 그 의미를 표현할 수 있으며, C 기준에 없는
  progress fallback으로 확장하면 안 된다.

### 2.1 Header 기반 집계 (필수)

active 구간 집계는 payload에 기록된 metric header를 기준으로만 수행한다.

- 공식 single 측정의 non-STREAM application wire shape는
  **2-part `[payload, empty]`** 다. ROUTER routing identity는 application part가
  아니므로 ROUTER 계열에도 세 번째 application part는 없다.
- `--part-count 1`은 direct-send 비교를 위한 명시적 진단 실행이며, 공식 2-part
  baseline과 섞어 비교하지 않는다.

- decode 실패 메시지: 집계 제외
- `magic`, `phase`, `msg_size` 검증 실패 메시지: 집계 제외
- `run_id` 불일치 메시지는 집계 제외한다.
- 수신 프레임의 실제 byte 길이가 기대 payload 크기와 다른 메시지는 집계에서
  제외한다. 이 불일치는 실패가 아니라 집계 제외 사유이며 러너를 중단시키지 않는다.
- 유효 header 메시지만 throughput 카운트와 latency 샘플에 포함
- single one-way active 유효 메시지 규칙은 "`phase == active` 이고, **수신 시각이
  active deadline 이전인** 유효 header 메시지"로 고정한다. 판정에 쓰는 시각은
  수신 단계가 그 메시지를 처리한 monotonic 시각이며 payload의 `sent_ts_ns`가
  아니다. active deadline 이후에 받은 메시지(deadline에 걸친 묶음의 나머지)는
  집계에서 제외하고 종료 정리로만 소비한다. 이 규칙은 모든 one-way 패턴과 모든
  binding에 같은 의미로 적용한다.
- single request-reply active 유효 완료 규칙은 "`phase == active` 인 request가
  active window 안에서 제출되고, **reply completion도 active deadline 전에 끝난**
  왕복"으로 고정한다. 판정에 쓰는 시각은 completion을 처리한 monotonic 시각이며,
  같은 시각으로 왕복 latency를 산출한다. deadline에 걸친 묶음의 나머지 완료는
  정리만 하며 throughput과 latency를 늘리지 않는다.

즉, throughput과 latency는 동일한 유효 메시지(또는 유효 완료) 집합을 사용한다.

---

## 3. 유효성 판정 (single 전용)

> 상태 분류(success / unsupported / skip / fail), retry 금지, UNSUPPORTED 오용 금지
> 등 공통 실패 처리 정책은 [PERF_POLICY.md § 7](PERF_POLICY.md) 참조.

### 3.1 완료 판정

```text
expected_result_lines = (요청된 전체 조합 수 - unsupported 수 - skip 수) * 5
actual_result_lines   = 성공적으로 출력된 RESULT 라인 수
status                = (expected_result_lines == actual_result_lines) ? "complete" : "partial"
```

| status | 조건 |
|--------|------|
| complete | `expected_result_lines == actual_result_lines` |
| partial | `expected_result_lines != actual_result_lines` |

- C single perf에서 전체 기본 full matrix가 `complete`로 끝난 경우에는 같은
  결과 파일을 `bindings/c/perf/baseline/`에도 저장하여 다음 회귀 비교 기준으로
  사용한다. partial, smoke, 특정 패턴/transport/size만 실행한 결과는 baseline
  갱신 대상이 아니다. 단, 사용자가 transport/size를 명시했더라도 그 값이 suite
  기본 full matrix와 정확히 같으면 full matrix로 본다.
- partial이어도 결과 파일은 저장한다.

### 3.2 UNSUPPORTED 판정 (single 엔진 특성)

- single 실행 엔진은 stdout `UNSUPPORTED` 토큰만 인식한다.
- stderr `protocol not supported` 기반 자동 분류는 지원하지 않는다
  (multi 엔진에서만 지원).

---

## 4. 결과 저장 (single 전용)

> 파일명 형식(`perf_<lang>_<suite>_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt`),
> 저장 경로(`<suite>/report/`), 보존 정책(최대 100파일) 등 공통 규칙은
> [PERF_POLICY.md § 2.1–2.3, § 4.3](PERF_POLICY.md) 참조.

결과 파일에는 아래가 순서대로 기록된다.

1. `## Effective Options (start)` — 불릿 목록 형식 (lang, suite, runs, patterns, transports, msg_sizes, pin_cpu)
2. 패턴/트랜스포트별 실행 로그 및 테이블
3. `## Socket Options` — 모든 single 패턴에서 benchmark process 가 실제로 적용한
   socket SNDHWM·RCVHWM(둘 다 0이어야 한다)과 묶음 크기 N. benchmark는 소켓마다 stderr에
   `SOCKET_OPTIONS,<sender|receiver>,<sndhwm>,<rcvhwm>,<N>` 한 줄을 내고, runner는 그 앞에
   `pattern,transport,size,run`(run은 조합마다 1부터 센다)을 붙여 공유 렌더러(`bindings/python/perf/perf_report.py`)에 넘긴다.
4. `## Effective Options (result)` — 불릿 목록 형식
5. `## Result Data` — 성공한 조합이 있을 때만 기록한다. 성공한 조합의
   `RESULT,current,...` 라인만 넣고, `UNSUPPORTED`, `SKIP`, `FAIL` 토큰은
   이 섹션에 넣지 않는다.
6. Completion (`status`, `expected_result_lines`, `actual_result_lines`)
7. `Saved result file: ... (status=...)`

실패가 있으면 C single 기준과 같이 `## Failures` 섹션을 `## Socket Options`
앞에 기록한다. 실패 섹션은 아래 형식을 사용한다.

```text
## Failures
- PAIR current tcp 64B: timeout
```

- `Effective Options`에는 `lang`과 `suite` 항목이 반드시 포함되어야 한다.
- single 엔진은 최대 파일 수를 100으로 하드코딩한다 (`PERF_RESULTS_MAX_FILES` 미참조).
- single runner는 auto-HWM을 쓰지 않는다. 모든 소켓에 `SNDHWM 0`·`RCVHWM 0`을 설정한다(§1).

---

## 5. 실행 방법

> 정책 준수 실행기 목록과 통합 실행 옵션은
> [PERF_POLICY.md § 3](PERF_POLICY.md) 참조.
>
> 수정 후 검증은 single smoke를 포함해야 하며, smoke 정의와 실행 규칙은
> [PERF_POLICY.md § 3.2](PERF_POLICY.md)를 따른다.

### 5.1 CLI 옵션

| 옵션 | 설명 | 기본값 |
|------|------|--------|
| `--pattern NAME` | 패턴 목록 (쉼표 구분) | `ALL` |
| `--runs N` | 조합별 반복 횟수 | 1 |
| `--duration N` | active 구간 시간(초) | 5 |
| `--build-dir PATH` | 빌드 디렉터리 | 자동 탐색 |
| `--results-dir PATH` | 결과 루트 디렉터리 | `bindings/c/perf/results` |
| `--results-tag NAME` | 결과 파일명 태그 | 없음 |
| `--output PATH` | 콘솔 출력 tee 파일 | 없음 |
| `--pin-cpu` | CPU pinning | off |
| `--io-threads N` | context I/O threads | 환경/기본값 |
| `--msg-sizes LIST` | 메시지 크기 목록 | 정책 기본값 |
| `--transports LIST` | transport 목록 | 패턴 기본값 |
| `--batch N` | 묶음 크기 N(§1.1.3). 공식 측정은 기본값만 쓴다 | §1.1.3 |
| `--hwm N` | debug 전용 송수신 HWM 공통 fallback. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 필요. 공식 측정은 0 | 0 |
| `--send-hwm N` | debug 전용 송신 HWM 우선값. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 필요 | `--hwm` |
| `--recv-hwm N` | debug 전용 수신 HWM 우선값. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 필요 | `--hwm` |
| `--buf SIZE` | debug 전용 송수신 OS buffer 공통 override. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 필요 | `-1` |
| `--sndbuf SIZE` | debug 전용 송신 OS buffer override. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 필요 | `--buf` |
| `--rcvbuf SIZE` | debug 전용 수신 OS buffer override. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 필요 | `--buf` |

### 5.2 바이너리 직접 실행

```bash
<binary> <lib_name> <transport> <size>
# 예시
./core/build/linux-x64/bin/perf_pair current tcp 1024
```

---

## 6. Pattern & Transport Matrix

### 6.1 지원 패턴

공식 `--pattern ALL`은 아래 7개 패턴을 정확히 선택한다.

- PAIR
- PUBSUB
- DEALER_DEALER
- DEALER_ROUTER
- ROUTER_ROUTER
- DEALER_ROUTER_REQREP
- ROUTER_ROUTER_REQREP

> STREAM 계열(STREAM)은 single suite에서 테스트하지 않는다.

#### recv mode 지원 범위

| 패턴 | 허용 mode |
|------|-----------|
| PAIR | `recv` |
| PUBSUB | `recv` |
| DEALER_DEALER | `recv` |
| DEALER_ROUTER | `recv` |
| ROUTER_ROUTER | `recv` |
| DEALER_ROUTER_REQREP | `request-reply` |
| ROUTER_ROUTER_REQREP | `request-reply` |

정책:

- one-way 패턴의 테스트 mode는 recv, `*_REQREP` 패턴은 request-reply다.
- 기존 `DEALER_ROUTER`, `ROUTER_ROUTER`의 mode를 바꾸거나 옵션으로 request-reply를
  섞으면 안 된다. request-reply는 별도 `*_REQREP` 패턴으로만 측정한다.

#### ready gate 기준

single의 send/recv 시작 가능 여부는 공식 raw socket monitor event로 판정한다.
perf는 추가 precondition(`FILTER_APPLIED`, quorum 완화)을 두지 않는다. 아래 contract
이후 메시징이 불가능하면 perf 우회가 아니라 core 버그로 보고 수정한다.

| 패턴 | 송신 시작 기준 | 수신 시작 기준 |
|------|----------------|----------------|
| PAIR | `CONNECTION_READY` | `CONNECTION_READY` |
| PUBSUB | `CONNECTION_READY` | `CONNECTION_READY` |
| DEALER_DEALER | `CONNECTION_READY` | `CONNECTION_READY` |
| DEALER_ROUTER | `CONNECTION_READY` | `CONNECTION_READY` |
| ROUTER_ROUTER | `CONNECTION_READY` | `CONNECTION_READY` |
| DEALER_ROUTER_REQREP | `CONNECTION_READY` | `CONNECTION_READY` |
| ROUTER_ROUTER_REQREP | `CONNECTION_READY` | `CONNECTION_READY` |

- single policy 는 `event.value` 와 `snapshot.ready_count` gate 를 금지한다.
- single policy 는 delivery-ready event gate 도 사용하지 않는다.
- `PUBSUB` 은 `CONNECTION_READY` 뒤에 subscription 전파 안정화를 위한 bounded
  post-ready settle 1회를 반드시 수행한다.

#### 패턴 방향 분류

| 방향 | 패턴 | throughput 단위 |
|------|------|----------------|
| one-way (단방향) | PAIR, PUBSUB, DEALER_DEALER, DEALER_ROUTER, ROUTER_ROUTER | `msg/s` |
| request-reply (왕복) | DEALER_ROUTER_REQREP, ROUTER_ROUTER_REQREP | `ops/s` |

> **구현 참고**: single runner는 **Kmsg/s** 단위로 출력하고, bandwidth는
> `throughput × size / 1,000,000`으로 계산한다. `*_REQREP`는 왕복 완료 수를 같은 형식으로 출력한다.

### 6.2 표준 메시지 크기

`[64, 256, 1024, 4096, 16384, 65536]`

64 KiB 이상은 서버 간 통신에서 드물고 큰 payload에서는 복사·할당 비용이 binding의 메시지당 비용을 가리므로, 크기 평균이 binding 성능을 더 잘 반영하도록 측정 크기를 조정한다. 모든 언어는 새 크기로 다시 측정한다. Multi suite 크기는 별도 정책으로 유지한다.

### 6.3 transport

| 패턴군 | transport |
|--------|-----------|
| PAIR / PUBSUB / DEALER / ROUTER | tcp, tls, ws, wss, inproc, ipc (Windows: ipc 제외) |

---

## 7. Environment Variables (single 전용)

> 공통 환경 변수(`PERF_DEBUG`, `PERF_IO_THREADS`, `PERF_MSG_SIZES`,
> `PERF_TRANSPORTS`, `PERF_TASKSET`, `PERF_FAIL_FAST`,
> `PERF_DISABLE_RESOURCE_METRICS`, `PERF_MAX_SOCKETS`)는
> [PERF_POLICY.md § 8](PERF_POLICY.md) 참조.

single perf의 기본 `PERF_IO_THREADS`는 모든 언어와 모든 패턴에서 `1`이다.
`--io-threads` 또는 `PERF_IO_THREADS`를 명시한 실행은 기준 비교가 아니라 의도적인
진단 실행으로 기록해야 한다.

### 7.1 phase/timeout

| 변수 | 설명 | 기본값 |
|------|------|--------|
| `PERF_SINGLE_DURATION_SECONDS` | active 구간 시간(초) | 5 |
| `PERF_SINGLE_TIMEOUT_SECONDS` | 프로세스 timeout(초) | `max(30, duration*6+15)` |
| `PERF_TRANSPORT_TRANSITION_MS` | transport 전환 후 다음 케이스를 시작하기 전 runner 레벨 대기(ms). 이전 transport의 소켓 정리가 다음 측정에 섞이지 않게 하기 위한 대기이며, benchmark phase가 아니다. `ws`·`wss` 다음 `inproc` case 전에는 최소 30,000 ms를 기다린다(websocket 정리가 가장 민감한 `inproc`에 섞이지 않게, C 기준 상수 `SINGLE_WS_TO_INPROC_COOLDOWN_MS`) | 3000 (`ws`·`wss` → `inproc`: 최소 30000) |

### 7.2 hwm/timeout

| 변수 | 설명 | 기본값 |
|------|------|--------|
| `PERF_SINGLE_BATCH` | 묶음 크기 N. 공식 측정은 기본값만 쓴다 | §1.1.3 |
| `PERF_SINGLE_HWM` | debug 전용 소켓 HWM 공통 fallback. `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` 일 때만 사용. 공식 측정은 0 | 0 |
| `PERF_SINGLE_SNDHWM` | debug 전용 송신 HWM 우선값 | `PERF_SINGLE_HWM` |
| `PERF_SINGLE_RCVHWM` | debug 전용 수신 HWM 우선값 | `PERF_SINGLE_HWM` |
| `PERF_SINGLE_SNDBUF` | debug 전용 `SNDBUF` override | 비활성 |
| `PERF_SINGLE_RCVBUF` | debug 전용 `RCVBUF` override | 비활성 |
| `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES` | single runner 의 수동 HWM/SNDBUF/RCVBUF override 허용 플래그 | 0 |
| `PERF_SINGLE_SNDTIMEO_MS` | 송신 타임아웃(ms). 1 이상(0은 사용 오류) | 200 |
| `PERF_SINGLE_RCVTIMEO_MS` | 수신 타임아웃(ms). 1 이상(0은 사용 오류) | 200 |
| `PERF_SINGLE_PUBSUB_RCVTIMEO_MS` | PUBSUB 수신 타임아웃(ms). 1 이상(0은 사용 오류) | `PERF_SINGLE_RCVTIMEO_MS` |
| `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` | PUBSUB post-ready settle(ms) | 1000 |
| `PERF_SINGLE_LATENCY_SAMPLE_CAP` | C perf 엔진 외 구현이 percentile 계산에 보관할 최대 sample 수 | 1,000,000 |
| `PERF_SINGLE_PUBSUB_XPUB_NODROP` | PUBSUB의 `ZLINK_XPUB_NODROP` 기본값 | (바이너리별) |

- percentile 산식과 Python의 표본 입력별 동작은
  [PERF_POLICY.md § 1.1](PERF_POLICY.md#11-공통-원칙)을 참조한다.
- backpressure 검증은 `core/tests/integration`로 분리한다. one-way 통합 범위는
  `DEALER_DEALER`, `DEALER_ROUTER`, `ROUTER_ROUTER`, `PUBSUB` 이며, `STREAM`, echo,
  `PAIR` 은 제외한다.

---

## 8. 변경 이력

- **v3.0 (2026-12-08)** — 결정: 대표님 2026-12-08 08:56·08:57(#6740)
  - single 목적을 "바인딩이 메시지 하나를 보내고 받는 비용"으로 좁혔다. 한 프로세스·한 스레드가
    송·수신 소켓을 모두 쥐고 묶음(N개 보내고 N개 받기)을 반복한다. 역압을 끈다(`SNDHWM 0`·`RCVHWM 0`).
  - 두 스레드·역압 대기·wire stop token·idle drain·auto-HWM을 single에서 뺐다. 실사용 처리량과
    역압 동작은 multi가 잰다. 언어마다 다른 병렬 실행 방식(Python GIL, Node worker)이 결과에
    섞이던 문제(#5748: PAIR 64B Python 두 스레드 2,164 / 송신 별도 프로세스 1,239 / Node 1,308 ns)를
    없앤다.
  - 규칙 수: 역할 배치 규칙(언어별) 7 → 1, 종료 신호 2(stop token·idle drain) → 0.
  - 묶음 크기 N(메시지 크기로 정하는 규칙 하나)과 warmup 1,000 ms를 C 시제품 측정으로 정했다(§1.1.3).

- **v2.3 (2026-09-07)**
  - request/reply 모델을 single suite에서 제외했던 개정(D-BP3)을 **철회**하고
    `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`를 공식 패턴으로 되돌렸다 (D-BP6).
    §1.1을 실행 모델 중심으로 다시 써서 동기 실행 모델이 in-flight 1을 뜻하지
    않는다는 점과 admission·reply가 별개 사건이라는 점을 명시했다.
  - one-way active 유효 메시지 규칙의 기준 시각을 "수신 monotonic 시각 < active
    deadline"으로 확정하고, wire 프레임 길이 불일치를 집계 제외 사유로 명문화했다.
  - one-way 송신의 transient 재시도를 "1 ms 대기 + `sent_ts_ns` 재stamp"로 고정했다.
  - 개정 조항은 개정 이후의 측정에 적용하며, 이전에 완결된 paired 판정을 소급
    무효화하지 않는다 (D-BP4).
- **v2.2 (2026-08-28)**
  - Spot 성능 시험을 Framework suite 소유로 이전하고 binding single 공식 목록을 7개로 고정했다.
- **v2.1 (2026-07-18)**
  - latency sample 기본 상한을 명시했다.
- **v2.0 (2026-04-07)**
  - 공통 정책을 [PERF_POLICY.md](PERF_POLICY.md)로 통합, 중복 제거
  - single 전용 내용만 유지
- **v1.9 (2026-03-21)**
  - 공통 원칙 및 바인딩 parity 기준 정렬
- **v1.6 (2026-03-03)**
  - baseline/mode/trend/gate 정책 제거
  - 결과 저장 구조를 `report/` 단일 경로로 정리
  - active 동시 측정 모델(throughput + latency) 명시
  - header decode/검증 성공 메시지만 집계하는 규칙 명문화
  - 드레인/재시도 미사용 정책 명시
