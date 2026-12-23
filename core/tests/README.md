# zlink Test Suite

`core/tests` is the single test root for zlink.

## Directory Layout

| Path | Purpose |
| --- | --- |
| `core/tests/unittest/` | small internal tests labeled `unittest` |
| `core/tests/integration/` | focused functional tests labeled `integration` |
| `core/tests/e2e/` | executable-level smoke tests labeled `e2e` |
| `core/tests/testutil*` | shared test helpers |
| `core/tests/run_test_lanes.sh` | sequential lane runner |

## Lane Policy

## Interface Boundary

- Integration, contract, and end-to-end tests use only the public C API headers under `core/include` and link the shared `libzlink`, with the same exported-symbol boundary as application code.
- Assertions about private Core structures, injected failures, and implementation-owned state belong under `core/tests/unittest`; unit executables link the single non-LTO `test-core` archive.
- Shared test helpers (`testutil*`) stay public-API-only; platform feature selection is generated locally for tests, and private Core configuration is owned by the unit-test build.
- Test executables and test support archives do not enable IPO; production libraries and the hotpath benchmark keep their configured LTO policy.


Tests are classified along two axes:

- category: `unittest`, `integration`, `e2e`, `regression`
- execution mode: `parallel-safe`, `serial`

Current policy is intentionally conservative:

- `unittest` => `parallel-safe`
- `integration` => `serial`
- `e2e` => `serial`
- `regression` => `serial`

Important:

- there is no separate `integration-fast` or `integration-heavy` lane today
- the repository keeps a single `integration` lane
- fast/heavy distinction is enforced by registration policy, not by extra lane
- heavy scale, matrix, long-sequence, and historical flake coverage should
  move to `regression`, not stay in the default `integration` lane

`RESOURCE_LOCK` only coordinates tests inside one `ctest` process. Do not run
multiple `ctest` commands concurrently for serial lanes.

## Commands

Quick start:

```bash
./core/build.sh
```

Manual configure/build:

```bash
cmake -S core -B core/build -DZLINK_BUILD_TESTS=ON
cmake --build core/build -j"$(nproc)"
```

Lane execution:

```bash
ctest --test-dir core/build --output-on-failure -L unittest -j"$(nproc)"
ctest --test-dir core/build --output-on-failure -L integration -j1
ctest --test-dir core/build --output-on-failure -L e2e -j1
ctest --test-dir core/build --output-on-failure -L regression -j1
```

Sequential lane runner:

```bash
./core/tests/run_test_lanes.sh
./core/tests/run_test_lanes.sh --include-e2e
./core/tests/run_test_lanes.sh --include-e2e --include-regression
```

Thread-safe contract stress runner:

```bash
./core/tests/run_thread_safe_contract_stress.sh
./core/tests/run_thread_safe_contract_stress.sh --count 10
./core/tools/run_execution_gate_loop.sh --count 10
```

- `10`은 thread-safe stress의 기본/최소 반복 횟수다.
- 더 높은 신뢰도나 flake 재현이 필요하면 `--count`를 더 크게 줄 수 있다.

Thread-safe contract perf runner:

```bash
./core/tests/run_thread_safe_contract_perf.sh
./core/tests/run_thread_safe_contract_perf.sh --min-ratio 0.85
```

Thread-safe contract TSan runner:

```bash
./core/tests/run_thread_safe_contract_tsan.sh
./core/tests/run_thread_safe_contract_tsan.sh --build-dir core/build-tsan-clang
```

Default runner behavior:

- `unittest` in parallel
- `integration` serially
- `e2e` only when `--include-e2e` is specified
- `regression` only when `--include-regression` is specified

Default time budget:

- `unittest` lane total: target `<= 10s`
- `integration` lane total: target `<= 120s`
- `e2e` lane total: target `<= 180s`

Recommended per-test budget:

- `unittest`: target `<= 1s`, hard review above `3s`
- `integration`: target `<= 5s`, hard review above `10s`
- `e2e` binary: target `<= 30s`, hard review above `60s`
- `regression`: no default budget, but explicit purpose is required

## Writing Tests

- Add new internal logic tests under `core/tests/unittest/`.
- Add new focused behavior tests under `core/tests/integration/`.
- Add new representative executable-level smoke tests under `core/tests/e2e/`.
- Add long-running or historical flake coverage under the `regression` lane
  unless it must remain in the default integration path.
- Every pattern must retain its minimum coverage set:
  `basic`, `invalid`, `teardown`, and `status-or-topology`.
- Start new tests in the safest lane first. Only promote to `parallel-safe`
  after confirming the test does not depend on live socket timing, discovery
  state, global env mutation, or teardown ordering.
- Do not add retry logic or sleep-based retry loops. Use deterministic events
  and hard timeouts.

## Notes

- Some scenario-style e2e tests still live outside `core/tests/` because they
  are tied to benchmark/source-stack fixtures under `bindings/c/bench/`.
- `test_thread_safe_scaling_contract` is a split-case wrapper executable only.
  Its top-level CTest entry is intentionally not registered; use the
  `test_thread_safe_scaling_raw` cases instead.
- heavy process benchmark coverage should not stay in the default lane unless
  it is the single representative smoke for that pattern.
- `run_thread_safe_contract_stress.sh` repeats the selected thread-safe
  contract cases at the CTest layer. It does not add retry logic inside the
  tests themselves.
- `run_execution_gate_loop.sh` is a repo-local wrapper for long-running stress
  gates. It keeps one shell process alive across gate completion, writes
  timestamped logs under `core/tools/logs/`, and automatically runs
  a single-test repro when the stress gate fails.
- The stress lane currently covers raw monitor contract regressions that are
  registered in CTest.
- `run_thread_safe_contract_perf.sh` executes the raw 1/4/16/64 handle
  scaling contract cases with a configurable acceptance ratio.
- `run_thread_safe_contract_tsan.sh` configures a dedicated TSan build and
  runs the same raw monitor thread-safe regression lane against that build
  tree.
- CURVE/libsodium and GSSAPI are not supported in zlink.

## QUIC STREAM 수명·backpressure 하니스

`stream_quic_bench`는 Linux와 Windows에서 QUIC Core STREAM 수명과 신뢰 PACKET의 backpressure를 확인한다.
QUIC 서버는 Core의 `udp://` bind를 사용하고, 클라이언트는 통합 시험과 같은 공개 MsQuic API를
사용한다. Linux의 TLS 비교에서는 서버를 `tls://`로 바꾸고 OpenSSL 클라이언트로 같은 PACKET을 보낸다.
이 타깃은 명시적으로 빌드한다. 실행은 두 프로세스가 별도의 TCP 제어 포트로 단계를 맞춘다.

```bash
cmake -S core -B build-quic -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DZLINK_BUILD_TESTS=ON -DZLINK_WITH_QUIC_SERVER=ON -DWITH_TLS=ON \
  -DENABLE_LTO=OFF -DZLINK_QUIC_OPENSSL_ROOT="$quic_openssl"
cmake --build build-quic -j4 --target stream_quic_bench
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=localhost \
  -addext 'subjectAltName=DNS:localhost' -keyout key.pem -out cert.pem
```

서버 기계에서 `server`를 시작한 뒤 클라이언트 기계에서 같은 시나리오와 연결 수로 `client`를 시작한다.
`SERVER_IP`에는 측정망의 서버 IPv4 주소를 넣는다. 기본 데이터 포트는 13576이며 기본 제어 포트는
13577/TCP다. 두 포트는 `--port`, `--control-port`로 지정할 수 있다. 측정망에서만 사용한다.
클라이언트에는 공개 테스트 인증서만 복사한다. QUIC 클라이언트는 통합 시험과 같이 인증서 검증을
끄며 TLS 클라이언트는 `--cert`를 신뢰하고 `--tls-name`으로 서버 이름을 확인한다.
래퍼는 FD 한도 65536, `server` CPU 16–23과 `client` CPU 8–31, 프로세스별 `pidstat`를 사용한다.
`server`와 `local-server`는 같은 저장소 perf lock을 얻은 뒤 서버를 실행한다.
로컬 클라이언트는 `local-client`로 실행한다. CPU 집합은 `ZLINK_BENCH_CPUS`로 지정할 수 있다.

```bash
# 서버 기계
scripts/perf/run-stream-quic.sh server build-quic/bin/stream_quic_bench logs/lifetime.server churn \
  --host "$SERVER_IP" --connections 10000 --seed 85 --cert cert.pem --key key.pem
# 클라이언트 기계
scripts/perf/run-stream-quic.sh client build-quic/bin/stream_quic_bench logs/lifetime.client churn \
  --host "$SERVER_IP" --connections 10000 --seed 85
```

| 시나리오 | 동작과 판정에 쓰는 관측값 |
| --- | --- |
| `churn` | 양방향 수신을 확인한 뒤 seed로 섞은 목록의 앞 10%(최소 1개)를 양쪽이 닫는다. 양쪽은 나머지 연결을 나누어 송신과 종료를 진행한다. 각 연결의 DISCONNECTED를 한 번 확인하고, 겹쳐 닫은 RID는 다시 조회할 수 없어야 한다. |
| `handshake` | 연결 N−1개를 READY까지 진행한다. UDP 릴레이는 마지막 연결의 분할 Initial을 전달하고 서버 응답을 보류한다. 서버 활성 연결 N개와 READY N−1개를 확인한 뒤 서버를 닫아 `ListenerStop`을 실행한다. |
| `term` | 모든 연결이 READY인 상태에서 별도 스레드가 `zlink_ctx_term`을 시작한다. STREAM 수신에서 `ETERM`을 확인한 뒤 소켓을 닫고 컨텍스트 종료를 기다린다. 종료가 모니터를 닫으므로 이 시나리오는 종료 전 ACCEPTED·READY와 종료 후 공개 QUIC 카운터를 사용한다. |
| `limit` | `--connections`를 서버 상한으로 사용한다. 전체 READY 이후 추가 접속을 한 번 시도한다. 추가 READY가 없고 서버 `CONN_APP_REJECT`가 1 증가했는지 확인한다. |
| `cycles --cycles K` | 같은 리스너에서 N개 연결을 열고 닫는 작업을 K회 반복한다. 다음 주기에 N개가 모두 READY가 되는지 확인해 슬롯 재사용을 관측한다. 각 주기의 `closed` RSS, 활성 연결·stream 카운터와 FD를 비교한다. |
| `pause-client` | 클라이언트의 읽기를 멈추고 서버에서 송신한다. |
| `pause-server` | 서버 앱의 읽기를 멈추고 클라이언트에서 송신한다. |
| `pause-both` | 양쪽 앱의 읽기를 멈추고 모든 연결에 두 방향으로 송신한다. |

수명 시나리오의 ASan 및 TSan 실행에는 각각 별도 빌드 디렉터리에서 같은 타깃을 빌드하고
`-DENABLE_ASAN=ON -DQUIC_ENABLE_ASAN=ON` 또는
`-DENABLE_TSAN=ON -DQUIC_ENABLE_TSAN=ON`을 추가한다. TSan 구성에는 Clang을 사용한다.
모니터의 연결 ID로 ACCEPTED와 READY를 맞추고 READY의 RID를 DISCONNECTED와 대조한다.
모니터 HWM은 64 MiB다. 공개 이벤트 폐기 카운터가 없어 실제 건수를 기대 건수와 대조한다.
`monitor_counts`와 활성 연결 카운터로 이벤트 증거가 부족한 경우를 확인한다. 종료 시 활성
핸들 수, sanitizer 진단, 종료 소요 시간과 FD를 확인한다.

| 클라이언트 수명 항목 | 범위 |
| --- | --- |
| 송신 중 닫기 | MsQuic 시험 클라이언트 경로 — 제품 클라이언트 미시험 |
| 다른 스레드에서 핸들 해제 | MsQuic 시험 클라이언트 경로 — 제품 클라이언트 미시험 |
| 백그라운드 전환 흉내 | MsQuic 시험 클라이언트 경로 — 제품 클라이언트 미시험. 종료 이후 제출을 멈추고 해제를 다른 스레드로 넘기는 동작을 확인한다. |

backpressure 비교는 두 호스트에서 `--transport quic` 또는 `--transport tls`를 동일하게 지정한다.
TLS 클라이언트에도 `--cert cert.pem`을 준다. 두 전송에서 같은 `--frame`(기본 16384),
`--sndhwm`, `--rcvhwm`(기본 각각 65536)을 사용한다. TLS 양쪽의 커널 버퍼 설정을
고정하려면 두 역할 모두에 `--tls-socket-buffer BYTES`를 지정한다. `tls_buffers`는
연결별 `getsockopt` 결과를 기록하며 커널의 배수 적용과 상한이 반영된다.
`--batch`는 연결 시작과 churn 종료의 묶음 크기이며 기본값은 128이다. 일반 단계의 시한은
`--timeout-ms`(기본 120000 + 연결 수 × 15 ms, 10000개면 270000)다. 스케일 비교는 1000, 5000, 10000개 연결로 각각 실행한다.

두 역할은 송신하는 모든 경로에서 막힘을 관측한 뒤 읽기를 재개한다. 서버는 EAGAIN의
RID별 WRITABLE 대기 토큰을 센다. QUIC 클라이언트는 미완료 송신이 있고 공개 stream 통계의
흐름 제어 대기 시간이 증가한 경로를 센다. TLS 클라이언트는 OpenSSL WANT_READ·WANT_WRITE
이후 소켓 준비를 기다리는 경로를 센다. `fill`에 관측 경로 수와 기대 경로 수를 기록한다.
90초 시한에 기대 수에 못 미치면 실패로 끝나며 관측 수가 0인 경우도 기록한다.
서버 앱 읽기 정지 중에는 `server_receive_queue`에 Core의 전체 수신 큐 바이트와 적용
RCVHWM을 기록한다. 공개 STREAM 모니터에서 RID별 수신 큐 점유량을 조회할 수 없어 해당
경로 수는 `per_route_unavailable`로 남긴다. 송신 측 수락 바이트는 읽기 재개 전후의
상대 수신 바이트 합과 대조한다.

- `sample`은 단계·주기별 READY 경로 수와 공개 QUIC 카운터를 기록한다.
  Linux 프로세스 계측 열은 `FDs`, `RSS_KiB`, `VmHWM_KiB`이며,
  Windows에서는 `Handles`, `WorkingSet_KiB`, `PeakWorkingSet_KiB`다.
  QUIC backpressure 시나리오에서 `N × (64 KiB + 64 KiB + 21 KiB)`를 비교 기준으로 둔다.
  서버 설정 예산은 `N × (QUIC 수신 창 + QUIC 수신 창 / 2 + RCVHWM + SNDHWM + 21 KiB)`다.
  수신 창의 절반(128 KiB 창에서 64 KiB)은 MsQuic이 버퍼를 확장할 때 외부 참조가 남아 보류하는 이전 chunk의 예산이다.
  제품 서버의 MsQuic 설정 핸들은 공개되지 않으므로 `quic_receive_window`에 [제품의 128 KiB 상수](../src/runtime/transports/udp/quic_listener.cpp#L28)를 복사했다는 표시를 남긴다.
- `traffic`은 행에 표시된 프로세스의 송신 수락 바이트와 반대 방향의 수신 바이트를 기록한다. Core의 `eagain`과 `writable`은 제출 거절과 RID별 완료 건수다. `resume`은 재개 이후까지 집계한 송신 준비 건수다. QUIC 클라이언트의 `client_cap_stalls`와 `flow_blocked_us`는 각각 하니스 송신 제한과 공개 MsQuic 흐름 제어 대기 시간이다.
- `lifetime`은 READY 성공 건수, 실패한 점검 수, 이벤트별 건수와 짝 불일치, 종료 시간(ms)을 기록한다. 조기 오류는 래퍼의 종료 코드와 stderr에서 확인한다.
- 래퍼의 `.meta`에는 실행 시 HEAD와 `git status --porcelain`, 실행물에 삽입한 빌드 SHA와 빌드 시 변경 여부, 실행물 해시, CPU 집합과 실행 인자가 있다. `.csv` 첫 줄은 빌드 SHA다. `.stderr`와 `.pidstat`은 프로세스별로 기록한다.

장시간 RSS는 `cycles`의 같은 위상끼리 비교한다. `closed`에서 활성 핸들이 0으로
돌아온 주기들의 RSS가 계속 증가하면 같은 조건의 별도 Massif 실행으로 할당 위치를 대조한다.
Massif에는 `--tool=massif --threshold=0.0 --depth=20 --time-unit=B`를 사용하고
`mem_heap_B`와 RSS를 각각 비교한다. 평탄화 판정에는 주기별 변화와 공개 카운터를 함께 사용한다.
