# zlink Single Performance Test Policy

> **Applicability**: All of zlink (core + bindings) — single-client benchmarks
> **Policy Version**: 3.0
> **Date**: 2026-12-08
> **Scope**: `perf/single` performance test policy
>
> This policy applies the same criteria to the single C benchmark in `bindings/c/perf`
> and to bindings with in-repo single perf assets.
> Implementation maturity and pattern support can vary by language. Review and align
> actual parity by language.
>
> See the top of [PERF_POLICY.md](PERF_POLICY.md) for language-specific scope.
>
> **Parent document**: [PERF_POLICY.md](PERF_POLICY.md) — common principles, directory
> structure, RESULT format, result storage, output format, failure handling, common
> environment variables, and refactoring principles
>
> **Related document**:
> [PERF_MULTI_TEST_POLICY.md](PERF_MULTI_TEST_POLICY.md)
>
> This document covers policies **specific to the single suite**.
> The parent document defines the rules that apply to both suites.
> The Framework performance suite owns Spot performance tests. The binding single
> suite excludes them.
---

## 1. Core Single Policy

| Item | Rule |
|------|------|
| Purpose | Measure the **cost to the binding** of sending and receiving one message under the same conditions across languages |
| Measurement model | ready + warmup + active(duration). The active window repeats **batch sends and receives** |
| Execution unit | **One process and one thread** own both the send and receive sockets and drive their progress |
| Backpressure | **Off**. Both sockets use `SNDHWM 0` and `RCVHWM 0` (unlimited, core/doc/spec/core/socket/README.ko.md:364·1395). Batch size N bounds the backlog |
| throughput | One-way uses `active receive count / active duration (seconds)` (msg/s). Request-reply uses `active round-trip completion count / active duration (seconds)` (ops/s) |
| latency | For reference. Measure from send time to receive time within the batch. This includes time spent waiting within the batch and is excluded from latency targets |
| Representative value | Median per metric when runs > 1 |
| Storage path | A single path, `perf/results/single/report/` |

- Decision by the CEO, 2026-12-08 08:56·08:57 (#6740). The
  [multi](PERF_MULTI_TEST_POLICY.md) suite measures real-world throughput and backpressure
  behavior. Single excludes thread and process placement and backpressure waits so that
  language-specific parallel execution models (Python GIL, Node workers, and others)
  do not affect the results.
- The single suite measures seven patterns: `PAIR`, `PUBSUB`, `DEALER_DEALER`, `DEALER_ROUTER`,
  `ROUTER_ROUTER`, `DEALER_ROUTER_REQREP`, and `ROUTER_ROUTER_REQREP` (D-BP6 reverts D-BP3).
- CPU and memory metrics are outside the default single perf surface and RESULT contract.
- The official `single` lifecycle is `ready -> active`.
- Run each size in a separate process to prevent metric contamination across cases.
- Do not add a separate state struct, heap allocation, or mutex/CV layer to copy ready
  bools or counts.
- Summary: `single = ready + active(one-thread batch sends and receives, backpressure off)`

### 1.1 Execution Model

#### 1.1.1 One-Thread Batch Sends and Receives

The runner starts one process for each measurement case. **One thread** in that
process creates and drives all sockets. The active window repeats the following batch.

```text
while now < active_deadline:
    # 1) send: submit N messages in turn; backpressure is off, so each is admitted without waiting
    repeat N: send(message)            # REQREP: submit a request
    # 2) receive: the same thread receives all N messages
    repeat N: recv(message)            # REQREP: the replier receives N requests and replies,
                                       #         then the requester completes N replies
    count(N)
```

- **Batch size N** is the number of messages sent and received in a batch. N limits
  the backlog and its memory use. [§1.1.3](#113-batch-size-and-measurement-window)
  defines the value and rationale. All languages use the same N.
- Use the binding's public send terminal. With backpressure off, blocking terminals
  return without waiting. A submission result of `BACKPRESSURED` fails the case as a
  policy violation caused by missing socket option settings.
- Use the public receive API. Wait for the first message in each batch with poller
  `POLLIN` (timeout `-1`) or blocking recv. Drain the rest with nonblocking recv. If a message has not arrived yet during the drain (`NO_DATA`),
  wait for it with blocking recv on the same thread.
  Do not count data delivery through callbacks.
- For request-reply, the requester submits N requests. The same thread then receives N
  requests on the replier socket and sends replies. The requester then processes N
  reply completions. Keep these three steps in order. If the binding's public request
  terminal returns an awaitable, the same thread drives it to completion. Do not
  delegate it to the runtime's shared executor or an event loop on another thread.
- Do not sleep, yield, or hand off to another thread between batches.

#### 1.1.2 Prohibitions

- Do not put send and receive on different threads, processes, workers, or goroutines.
  This includes cases where the language runtime separates them across threads.
  In Go, pin the thread with `runtime.LockOSThread()`.
- Do not delegate progress to a shared thread pool, a runtime-owned executor, or an
  event loop on another thread. Awaitables driven by the same thread are allowed
  (C++ `co_await`, .NET `Task`, Node `Promise`, Rust `Future`, and Python `asyncio`
  with its own loop).
- Do not measure with backpressure (HWM) on or handle rejected submissions by sleeping
  or retrying.
- Do not use a one-send, one-receive RTT loop within a batch unless
  [§1.1.3](#113-batch-size-and-measurement-window) sets N to 1.

#### 1.1.3 Batch Size and Measurement Window

| Value | Rule | Basis (#6740 C prototype, ws2, Core 1.28.0, 666 cells × 3 runs) |
|-------|------|------|
| Batch size N | `N = min(1024, max(1, floor(4 MiB / msg_size)))` — 1024 for 64, 256, 1024 and 4096 B; 256 for 16384 B; 64 for 65536 B | 64 B saturates at N=1024 (+1.8% over the previous N); at 1024 B, N=1024 reaches 98% of the observed peak; at 16384 B, N=256 is the peak. Across the measured sizes the RSS increase over N=1 was at most 12.5 MiB (16384 B, N=256) |
| Request-reply N | `N_rr = min(N, the number of requests Core admits at once on one connection)` — 1024 for 64, 256 and 1024 B; 466 for 4096 B; 7 for 16384 B; 1 for 65536 B | Independently of HWM, Core limits unresolved requests per connection to a 32 MiB work budget and 16,384 requests (core/doc/spec/core/systems/06-auto-hwm.ko.md, "Pending request 수용"). The numbers apply that formula to 2 parts (payload and empty tail) with a 64-bit `msg_t`; the Python and Java runner smoke runs were refused at the same points (request 467 at 4096 B, 8 at 16384 B, 2 at 65536 B). Update this table when the Core limit changes |
| Warmup | 1,000 ms. After ready (and settle for PUBSUB), run the same batch loop without counting it | Among 0, 250, 500 and 1,000 ms, the only value with CV at or below 2% in all four combinations |
| Measurement window | `--duration`, default 5 seconds (unchanged) | No window among 1, 3 and 5 seconds met CV 2% in every cell, and the differences between windows were within noise. Variance is reduced by the runs median |

- Request-reply patterns use N_rr instead of N as the batch size. N_rr=1 at 65536 B is set by §1.1.3, so the RTT-loop prohibition in §1.1.2 does not apply.
- Every language uses the same N, warmup and window. C and the binding are measured with the same values, so the lang÷C ratio is what is compared.
- At 65536 B, C throughput with N=64 is lower than with N=1 (58% of the observed peak). This does not affect comparisons that use the same N, and is accepted so that one rule covers every size.

#### 1.1.4 Common Rules

- Calculate throughput and latency only from messages with valid headers received
  within the active window, or completed there for REQREP (§2.1). Receive the rest
  of any batch that crosses the deadline. Exclude messages received after the deadline.
- Do not start a new batch after the active deadline. Receive the rest of the in-progress
  batch and exit. One thread drives both send and receive, so do not use a wire stop token.
- Calculate latency samples and accumulate percentile samples in the receive step.

### 1.2 Execution Contract Invariants

- The smallest measurement unit for `single` is `pattern/transport/size/run`.
- The runner must **relaunch** the perf binary for each size.
- A perf binary process that loops internally through multiple sizes violates the policy.
- The perf binary measures the case for that size and prints only `RESULT` lines.
- The runner reruns the binary for each size, aggregates runs, prints Markdown tables,
  and saves result files.
- Single refactoring must preserve this split in responsibilities. Update automated
  tests with every such refactoring change.

### 1.3 Prohibited Phases and Concepts

Do not add any of the following phases or concepts to `single`.

- `preflight`
- `prime`
- `settle`
- `stable`
- `quiet`
- `expected_ready_count > 1`

Remove any existing item above if it only waits for a single ready event or indirectly
expresses the end of a phase.

> See [PERF_POLICY.md § 1.1](PERF_POLICY.md) for phases prohibited in both suites,
> including `quiescent`.

### 1.4 Poller Wait Timeout and Exit

| Item | Rule |
|------|------|
| Wait for the first message in a batch | Inside the active window, poller wait timeout **`-1`** or blocking recv. Every receive after the deadline, including the first receive of a batch, is bounded by `RCVTIMEO` |
| After the active deadline | Do not start a new batch. Receive the rest of the in-progress batch and exit |
| Exit signal | None. One thread drives both send and receive, so do not use a wire stop token, a `sender_done` flag, or a separate fd |

---

## 2. Phase Rules

```text
[single phase]:
raw pattern      = [ready] -> [warmup] -> [active(duration)] -> [batch finish] -> [done]
PUBSUB            = [ready] -> [post_ready_settle] -> [warmup] -> [active(duration)] -> [batch finish] -> [done]
```

| Phase | Method | Default | Environment Variable |
|-------|------|--------|-----------|
| ready | event-based | raw socket `CONNECTION_READY` | `PERF_CONNECT_READY_TIMEOUT_MS` family of timeouts |
| post-ready settle | bounded stabilization | PUBSUB only | `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` |
| warmup | time-based, same batch loop, not counted | 1,000 ms (§1.1.3) | none (fixed) |
| active | time-based, repeated batches | 5 seconds (§1.1.3) | `PERF_SINGLE_DURATION_SECONDS` |
| batch finish | receive the remaining messages in the in-progress batch (complete them for REQREP). The bound is not renewed per receive: it is one cumulative budget that ends batch finish at `deadline + RCVTIMEO` | all patterns | timeout bound from the `PERF_SINGLE_RCVTIMEO_MS` family |

### 2.0.1 Fixed Handshake per Single Pattern

The table defines the handshake contract for each pattern in the `bindings/c/perf`
single runner and benchmark binary. Other bindings' single perf implementations must
use the same ready source, active start condition, and exit signal.

| Pattern | Execution Model | ready gate | Start of Active Window | Exit |
|------|-----------|------------|-------------|------|
| `PAIR` | One thread owns both sockets | raw socket `CONNECTION_READY` | `phase=active` immediately after passing the ready gate | Exit after receiving the in-progress batch |
| `DEALER_DEALER` | One thread owns both sockets | raw socket `CONNECTION_READY` | `phase=active` immediately after passing the ready gate | Exit after receiving the in-progress batch |
| `DEALER_ROUTER` | One thread owns both sockets | raw socket `CONNECTION_READY`, at most one routing self-check | `phase=active` immediately after passing the ready gate and self-check | Exit after receiving the in-progress batch |
| `ROUTER_ROUTER` | One thread owns both sockets | raw socket `CONNECTION_READY`, at most one routing self-check | `phase=active` immediately after passing the ready gate and self-check | Exit after receiving the in-progress batch |
| `DEALER_ROUTER_REQREP` | One thread owns the requester and replier sockets | raw socket `CONNECTION_READY`, at most one routing self-check | `phase=active` immediately after passing the ready gate and self-check | Exit after completing the replies in the in-progress batch |
| `ROUTER_ROUTER_REQREP` | One thread owns the requester and replier sockets | raw socket `CONNECTION_READY`, at most one routing self-check | `phase=active` immediately after passing the ready gate and self-check | Exit after completing the replies in the in-progress batch |
| `PUBSUB` | One thread owns the publisher and subscriber sockets | raw socket `CONNECTION_READY` followed by bounded post-ready settle | `phase=active` immediately after post-ready settle | Exit after receiving the in-progress batch |

- Do not add runner stdin/stdout `READY` / `CLIENT_READY` / `START` orchestration to the
  single suite. The single handshake ends at the ready gate on the same thread.
- The C reference defines a bounded post-ready settle procedure for `PUBSUB`.
  Do not extend it to other patterns or use it as a separate sleep-based ready gate.
- Allow `setup_connected_pair()` only as a helper that encapsulates a low-cost
  monitoring ready gate. Do not treat it as an independent start gate.
- If the active recv/send structure of `PAIR`, `DEALER_DEALER`, and `PUBSUB` is nearly
  identical, as in the C binding, it may be shared in `single/common`. The pattern
  files must still show the zlink API calls and ready rules used by each pattern.
- The low-cost ready event for each pattern is the official start gate for single
  measurements. Use the monitoring event to determine readiness before the benchmark
  starts. Do not use a custom handshake loop, sleep, or monitor snapshot polling in
  the perf file in its place.
- Exception for `PUBSUB`. Perform bounded post-ready settle after passing the ready gate.
- Pattern files may wrap the ready check in a shared helper of the form
  `wait_*ready*()`. The ready source must match the pattern contract in the table.
- Calculate throughput and latency only within the active window.
- `single` has no separate settle or prime phase.
- Perform the following procedures as defined in this document.
  - post-ready settle applies to `PUBSUB`.
  - batch finish receives the rest of the in-progress batch for all patterns (§1.4).
- Accumulate latency samples internally in nanoseconds. Display them in milliseconds
  in RESULT lines and human-readable reports and tables.
- Restart in a separate process for the next size.
- Allow only one protocol self-check when needed after monitor-ready. Sleep-based
  adjustments are prohibited except for `PUBSUB`.
- When the C reference uses `perf_socket_poll(NULL, 0, N)` at the same point, that idle
  wait is not a sleep-based adjustment. Binding perf implementations may express it through a public
  empty-poll API or a public timer/poller-based idle helper. Do not extend it into a
  progress fallback absent from the C reference.

### 2.1 Header-Based Counting (Required)

Count results within the active window using only the metric header in the payload.

- The official non-STREAM application wire format for single measurements is
  **2-part `[payload, empty]`**. The ROUTER routing identity is outside the application
  parts, so ROUTER patterns also have no third application part.
- `--part-count 1` is an explicit diagnostic run for direct-send comparison. Keep its
  results separate from comparisons against the official 2-part baseline.

- Exclude messages that fail decoding.
- Exclude messages that fail `magic`, `phase`, or `msg_size` validation.
- Exclude messages with a mismatched `run_id`.
- Exclude messages whose received frame byte length differs from the expected payload
  size. The mismatch only excludes the message from counting. The runner continues.
- Include only messages with valid headers in throughput counts and latency samples.
- A valid single one-way message has a valid header, has `phase == active`, and
  **is received before the active deadline**. Use the monotonic time when the receive step
  processes the message. Ignore the payload's `sent_ts_ns` for this check. Exclude
  messages received after the active deadline (the rest of a batch that crosses the
  deadline). Consume them only to finish the batch before exit. Apply this rule
  uniformly to all one-way patterns and bindings.
- A valid single request-reply round trip submits a request with `phase == active`
  within the active window and **completes the reply before the active deadline**.
  Use the monotonic time when the completion is processed. Use that same time to
  calculate round-trip latency. Process remaining completions in a batch that crosses
  the deadline solely for cleanup. Exclude them from throughput and latency.

Throughput and latency use the same set of valid messages or completions.

---

## 3. Validity Criteria (Single Only)

> See [PERF_POLICY.md § 7](PERF_POLICY.md) for common failure-handling policies,
> including status classification (success / unsupported / skip / fail), the
> prohibition on retries, and restrictions on the use of UNSUPPORTED.

### 3.1 Completion Criteria

```text
expected_result_lines = (requested combinations - unsupported - skipped) * 5
actual_result_lines   = number of RESULT lines printed successfully
status                = (expected_result_lines == actual_result_lines) ? "complete" : "partial"
```

| status | Condition |
|--------|------|
| complete | `expected_result_lines == actual_result_lines` |
| partial | `expected_result_lines != actual_result_lines` |

- When the default full matrix for C single perf finishes with status `complete`,
  also save the same result file to `bindings/c/perf/baseline/` for the next regression
  comparison. Partial runs, smoke runs, and runs limited to specific patterns,
  transports, or sizes do not update the baseline. Explicit transport or size
  selections still count as the full matrix if they match the suite defaults exactly.
- Save the result file even for a partial run.

### 3.2 UNSUPPORTED Classification (Single Engine Behavior)

- The single execution engine recognizes only the `UNSUPPORTED` token on stdout.
- Only the multi engine supports automatic classification based on
  `protocol not supported` on stderr.

---

## 4. Result Storage (Single Only)

> See [PERF_POLICY.md § 2.1–2.3, § 4.3](PERF_POLICY.md) for the common rules,
> including the filename format (`perf_<lang>_<suite>_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt`),
> storage path (`<suite>/report/`), and retention limit (100 files).

Write the following to the result file in order.

1. `## Effective Options (start)` — Bulleted list (lang, suite, runs, patterns, transports, msg_sizes, pin_cpu)
2. Execution logs and tables by pattern and transport
3. `## Socket Options` — Socket SNDHWM and RCVHWM (both must be 0) and batch size N
   actually applied by the benchmark process for each single pattern. The benchmark prints one
   `SOCKET_OPTIONS,<sender|receiver>,<sndhwm>,<rcvhwm>,<N>` line per socket to stderr, and the runner prefixes it
   with `pattern,transport,size,run` (run counts from 1 for each combination) and passes it to the shared renderer (`bindings/python/perf/perf_report.py`).
4. `## Effective Options (result)` — Bulleted list
5. `## Result Data` — Include this section only when a combination succeeds. Include
   only `RESULT,current,...` lines for successful combinations. Exclude `UNSUPPORTED`,
   `SKIP`, and `FAIL` tokens.
6. Completion (`status`, `expected_result_lines`, `actual_result_lines`)
7. `Saved result file: ... (status=...)`

If there are failures, write the `## Failures` section before `## Socket Options`,
as in the C single reference. Use the following format.

```text
## Failures
- PAIR current tcp 64B: timeout
```

- `Effective Options` must include `lang` and `suite`.
- The single engine hardcodes the file limit at 100 and ignores `PERF_RESULTS_MAX_FILES`.
- The single runner disables auto-HWM. It sets `SNDHWM 0` and `RCVHWM 0` on all sockets (§1).

---

## 5. Running the Benchmarks

> See [PERF_POLICY.md § 3](PERF_POLICY.md) for the list of compliant runners and
> common execution options.
>
> Verification after changes must include a single smoke run. Follow
> [PERF_POLICY.md § 3.2](PERF_POLICY.md) for the smoke test definition and execution rules.

### 5.1 CLI Options

| Option | Description | Default |
|------|------|--------|
| `--pattern NAME` | Comma-separated list of patterns | `ALL` |
| `--runs N` | Number of runs per combination | 1 |
| `--duration N` | Active window duration (seconds) | 5 |
| `--build-dir PATH` | Build directory | Auto-detected |
| `--results-dir PATH` | Results root directory | `bindings/c/perf/results` |
| `--results-tag NAME` | Tag for the result filename | None |
| `--output PATH` | File for teeing console output | None |
| `--pin-cpu` | CPU pinning | off |
| `--io-threads N` | context I/O threads | Environment or default |
| `--msg-sizes LIST` | List of message sizes | Policy defaults |
| `--transports LIST` | List of transports | Pattern defaults |
| `--batch N` | Batch size N (§1.1.3). Official measurements use only the default | §1.1.3 |
| `--hwm N` | Debug-only fallback for send and receive HWM. Requires `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`. Official measurements use 0 | 0 |
| `--send-hwm N` | Debug-only send HWM value that takes precedence. Requires `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` | `--hwm` |
| `--recv-hwm N` | Debug-only receive HWM value that takes precedence. Requires `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` | `--hwm` |
| `--buf SIZE` | Debug-only shared override for send and receive OS buffers. Requires `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` | `-1` |
| `--sndbuf SIZE` | Debug-only send OS buffer override. Requires `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` | `--buf` |
| `--rcvbuf SIZE` | Debug-only receive OS buffer override. Requires `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` | `--buf` |

### 5.2 Running the Binary Directly

```bash
<binary> <lib_name> <transport> <size>
# Example
./core/build/linux-x64/bin/perf_pair current tcp 1024
```

---

## 6. Pattern & Transport Matrix

### 6.1 Supported Patterns

The official `--pattern ALL` selects exactly these seven patterns.

- PAIR
- PUBSUB
- DEALER_DEALER
- DEALER_ROUTER
- ROUTER_ROUTER
- DEALER_ROUTER_REQREP
- ROUTER_ROUTER_REQREP

> The single suite excludes STREAM patterns (STREAM).

#### Supported recv Modes

| Pattern | Allowed Mode |
|------|-----------|
| PAIR | `recv` |
| PUBSUB | `recv` |
| DEALER_DEALER | `recv` |
| DEALER_ROUTER | `recv` |
| ROUTER_ROUTER | `recv` |
| DEALER_ROUTER_REQREP | `request-reply` |
| ROUTER_ROUTER_REQREP | `request-reply` |

Policy:

- One-way patterns use recv test mode. The `*_REQREP` patterns use request-reply.
- Do not change the mode of the existing `DEALER_ROUTER` and `ROUTER_ROUTER` patterns
  or add request-reply to them through an option. Measure request-reply only in the
  separate `*_REQREP` patterns.

#### Ready Gate Criteria

Use the official raw socket monitor event to determine when single can start sending
and receiving. Perf adds no preconditions (`FILTER_APPLIED` or relaxed quorum).
If messaging fails after this contract is met, treat it as a core bug and fix it.

| Pattern | Send Start Criterion | Receive Start Criterion |
|------|----------------|----------------|
| PAIR | `CONNECTION_READY` | `CONNECTION_READY` |
| PUBSUB | `CONNECTION_READY` | `CONNECTION_READY` |
| DEALER_DEALER | `CONNECTION_READY` | `CONNECTION_READY` |
| DEALER_ROUTER | `CONNECTION_READY` | `CONNECTION_READY` |
| ROUTER_ROUTER | `CONNECTION_READY` | `CONNECTION_READY` |
| DEALER_ROUTER_REQREP | `CONNECTION_READY` | `CONNECTION_READY` |
| ROUTER_ROUTER_REQREP | `CONNECTION_READY` | `CONNECTION_READY` |

- The single policy prohibits `event.value` and `snapshot.ready_count` gates.
- The single policy also excludes delivery-ready event gates.
- `PUBSUB` must perform one bounded post-ready settle after `CONNECTION_READY` to
  stabilize subscription propagation.

#### Patterns by Direction

| Direction | Patterns | Throughput Unit |
|------|------|----------------|
| one-way | PAIR, PUBSUB, DEALER_DEALER, DEALER_ROUTER, ROUTER_ROUTER | `msg/s` |
| request-reply | DEALER_ROUTER_REQREP, ROUTER_ROUTER_REQREP | `ops/s` |

> **Implementation note**. The single runner reports **Kmsg/s** and calculates
> bandwidth as `throughput × size / 1,000,000`. The `*_REQREP` patterns report round-trip completions in the same format.

### 6.2 Standard Message Sizes

`[64, 256, 1024, 4096, 16384, 65536]`

Adjust the measured sizes so the average across sizes better reflects binding
performance. Messages of 64 KiB or larger are rare in server-to-server communication,
and copying and allocation costs for large payloads obscure the binding's per-message
cost. Remeasure every language using the new sizes. Keep the multi suite sizes under
a separate policy.

### 6.3 Transport

| Pattern Group | Transport |
|--------|-----------|
| PAIR / PUBSUB / DEALER / ROUTER | tcp, tls, ws, wss, inproc, ipc (Windows excludes ipc) |

---

## 7. Environment Variables (Single Only)

> See [PERF_POLICY.md § 8](PERF_POLICY.md) for common environment variables
> (`PERF_DEBUG`, `PERF_IO_THREADS`, `PERF_MSG_SIZES`, `PERF_TRANSPORTS`, `PERF_TASKSET`,
> `PERF_FAIL_FAST`, `PERF_DISABLE_RESOURCE_METRICS`, `PERF_MAX_SOCKETS`).

The default `PERF_IO_THREADS` for single perf is `1` for all languages and patterns.
Record runs that explicitly set `--io-threads` or `PERF_IO_THREADS` as deliberate
diagnostic runs, not reference comparisons.

### 7.1 Phase and Timeout

| Variable | Description | Default |
|------|------|--------|
| `PERF_SINGLE_DURATION_SECONDS` | Active window duration (seconds) | 5 |
| `PERF_SINGLE_TIMEOUT_SECONDS` | Process timeout (seconds) | `max(30, duration*6+15)` |
| `PERF_TRANSPORT_TRANSITION_MS` | Runner-level wait after switching transports and before starting the next case (ms). It keeps socket cleanup from the previous transport out of the next measurement and is outside the benchmark phases. Before an `inproc` case that follows `ws` or `wss`, wait at least 30,000 ms, so websocket teardown does not leak into `inproc`, the most sensitive follow-up transport (C reference constant `SINGLE_WS_TO_INPROC_COOLDOWN_MS`) | 3000 (`ws`/`wss` → `inproc`: at least 30000) |

### 7.2 HWM and Timeout

| Variable | Description | Default |
|------|------|--------|
| `PERF_SINGLE_BATCH` | Batch size N. Official measurements use only the default | §1.1.3 |
| `PERF_SINGLE_HWM` | Debug-only shared fallback for socket HWM. Used only when `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`. Official measurements use 0 | 0 |
| `PERF_SINGLE_SNDHWM` | Debug-only send HWM value that takes precedence | `PERF_SINGLE_HWM` |
| `PERF_SINGLE_RCVHWM` | Debug-only receive HWM value that takes precedence | `PERF_SINGLE_HWM` |
| `PERF_SINGLE_SNDBUF` | Debug-only `SNDBUF` override | Disabled |
| `PERF_SINGLE_RCVBUF` | Debug-only `RCVBUF` override | Disabled |
| `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES` | Allows manual HWM/SNDBUF/RCVBUF overrides in the single runner | 0 |
| `PERF_SINGLE_SNDTIMEO_MS` | Send timeout (ms). At least 1 (0 is a usage error) | 200 |
| `PERF_SINGLE_RCVTIMEO_MS` | Receive timeout (ms). At least 1 (0 is a usage error) | 200 |
| `PERF_SINGLE_PUBSUB_RCVTIMEO_MS` | PUBSUB receive timeout (ms). At least 1 (0 is a usage error) | `PERF_SINGLE_RCVTIMEO_MS` |
| `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` | PUBSUB post-ready settle (ms) | 1000 |
| `PERF_SINGLE_LATENCY_SAMPLE_CAP` | Maximum number of samples kept for percentile calculation by implementations other than the C perf engine | 1,000,000 |
| `PERF_SINGLE_PUBSUB_XPUB_NODROP` | Default `ZLINK_XPUB_NODROP` for PUBSUB | (per binary) |

- See [PERF_POLICY.md § 1.1](PERF_POLICY.md#11-공통-원칙) for the percentile
  formula and Python behavior for different sample inputs.
- Keep backpressure verification in `core/tests/integration`. One-way integration
  coverage includes `DEALER_DEALER`, `DEALER_ROUTER`, `ROUTER_ROUTER`, and `PUBSUB`.
  It excludes `STREAM`, echo, and `PAIR`.

---

## 8. Changelog

- **v3.0 (2026-12-08)** — Decision by the CEO, 2026-12-08 08:56·08:57 (#6740)
  - Narrowed the purpose of single to measuring the cost to the binding of sending
    and receiving one message. One process and one thread own both send and receive
    sockets and repeat batches of N sends followed by N receives. Run with backpressure
    off (`SNDHWM 0` and `RCVHWM 0`).
  - Removed two-thread execution, backpressure waits, wire stop tokens, idle drain,
    and auto-HWM from single. Multi measures real-world throughput and backpressure
    behavior. This removes the effect of language-specific parallel execution models
    (Python GIL and Node workers) on results (#5748: PAIR 64B, Python with two threads
    2,164 / send in a separate process 1,239 / Node 1,308 ns).
  - Reduced role placement rules (per language) from 7 to 1 and exit signals
    from 2 (stop token and idle drain) to 0.
  - Set batch size N (one rule based on message size) and a 1,000 ms warmup from
    the C prototype measurement (§1.1.3).

- **v2.3 (2026-09-07)**
  - **Reverted** the revision that removed the request-reply model from the single
    suite (D-BP3). Restored `DEALER_ROUTER_REQREP` and `ROUTER_ROUTER_REQREP` as official
    patterns (D-BP6). Rewrote §1.1 around the execution model to clarify that synchronous
    execution allows more than one in-flight message and that admission and reply
    are separate events.
  - Set the one-way active message validity criterion to “monotonic receive time <
    active deadline” and documented wire frame length mismatch as grounds for exclusion
    from counting.
  - Defined the retry for transient one-way send failures as “wait 1 ms and restamp
    `sent_ts_ns`.”
  - Applied the revised rules to measurements taken after the revision. Earlier
    completed paired determinations retain their validity (D-BP4).
- **v2.2 (2026-08-28)**
  - Moved Spot performance tests to the Framework suite and fixed the official
    binding single list at seven patterns.
- **v2.1 (2026-07-18)**
  - Specified the default latency sample cap.
- **v2.0 (2026-04-07)**
  - Consolidated common policies in [PERF_POLICY.md](PERF_POLICY.md) and removed duplication.
  - Retained only single-specific content.
- **v1.9 (2026-03-21)**
  - Aligned common principles and binding parity criteria.
- **v1.6 (2026-03-03)**
  - Removed baseline, mode, trend, and gate policies.
  - Consolidated result storage under a single `report/` path.
  - Specified concurrent measurement of throughput and latency within the active window.
  - Documented the rule to count only messages that pass header decoding and validation.
  - Specified that drain and retry are disabled.
