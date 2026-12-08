# Python PERF

Policy-aligned perf suite for `bindings/python`.

This tree is the official Python binding performance surface. It must stay
aligned with:

- `bindings/README.md` perf policy
- `doc/perf/PERF_POLICY.md`
- `doc/perf/PERF_SINGLE_TEST_POLICY.md`
- `doc/perf/PERF_MULTI_TEST_POLICY.md`

The goal is to measure Python binding boundary cost on the canonical public
surface, not to hide extra work behind helper wrappers.

## Entrypoints

- `./perf/run_benchmarks.sh`
- `./perf/run_benchmarks_multi.sh`
- `./perf/single/run_benchmarks.sh`
- `./perf/multi/run_benchmarks.sh`

Top-level wrappers must stay thin and forward directly to the suite-specific
runner so the documented execution path matches the real measurement path.

## Layout

- `perf/single/`
- `perf/multi/`
- `perf/run_benchmarks.sh`
- `perf/run_benchmarks_multi.sh`

Each pattern keeps its own executable source file. This preserves visible
ownership of the hot path and avoids a shallow mega-runner that obscures
pattern-specific costs.

## Single Suite

`--pattern ALL` selects the five one-way patterns (`PAIR`, `PUBSUB`,
`DEALER_DEALER`, `DEALER_ROUTER`, `ROUTER_ROUTER`) and two request-reply
patterns (`DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`).

Policy transport matrix:

- `PAIR`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `PUBSUB`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `DEALER_DEALER`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `DEALER_ROUTER`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `ROUTER_ROUTER`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `DEALER_ROUTER_REQREP`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `ROUTER_ROUTER_REQREP`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`

Windows runs skip `ipc`.

Each pattern, transport, size, and run launches its own benchmark process.
One thread creates and drives both sockets. Both sockets set `SNDHWM 0` and
`RCVHWM 0` before binding or connecting. A rejected submission or nonzero HWM
readback fails the case. Manual HWM overrides require explicit opt-in.
Each batch submits N messages and receives N messages. Request-reply submits
N requests, receives and replies to N requests, then completes N replies on
that same thread. The official wire format has two application parts,
`[payload, empty]`. `--part-count 1` selects a diagnostic wire format.

After `CONNECTION_READY` and the PUBSUB-only settle, the benchmark runs the
same batch loop during the warmup. The active window defaults to 5 s. See
[the single policy §1.1.3](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창)
for the warmup duration and batch size defaults.
A batch that crosses the active deadline finishes before the process exits.
Throughput and latency use only valid header messages received or replies
completed during the active window. Invalid part counts, nonempty tails,
payload lengths, and headers are excluded. A case with zero valid active
messages or completions fails. Latency includes batch wait time and serves as a
reference metric.

REQREP rejects sizes outside the policy table.
The official baseline uses these defaults. `--batch N` takes precedence over
`PERF_SINGLE_BATCH` for diagnostic runs. Each benchmark emits one stderr line
per socket in the format `SOCKET_OPTIONS,<sender|receiver>,<sndhwm>,<rcvhwm>,<N>`.
The shared renderer lists those readbacks and the actual batch size under
`## Socket Options` for each pattern, transport, message size, and run.

| Option | Default |
| --- | --- |
| `--pattern` | `ALL` |
| `--runs` | 1 |
| `--duration` | `PERF_SINGLE_DURATION_SECONDS` or 5 s |
| `--msg-sizes` | `PERF_MSG_SIZES` or 64,256,1024,4096,16384,65536 B |
| `--transports` | `PERF_TRANSPORTS` or the policy matrix |
| `--build-dir` | `bindings/python/src`, containing the in-place native extension |
| `--results-dir` | `bindings/python/perf/results` |
| `--results-tag`, `--output` | unset |
| `--pin-cpu` | off, enabled by `PERF_TASKSET=1` |
| `--io-threads` | `PERF_IO_THREADS` or 1 (positive integer) |
| `--batch` | `PERF_SINGLE_BATCH` or the one-way or REQREP default above |
| `--hwm`, `--send-hwm`, `--recv-hwm` | debug only, defaults to 0 for both directions |
| `--buf`, `--sndbuf`, `--rcvbuf` | debug only, defaults to inactive |
| `--core-version` | workspace Core unless a release or explicit library is selected |
| `--part-count` | `PERF_PART_COUNT` or 2 |
| `--smoke` | off, the runner saves a report by default |

Debug socket options require `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1`.
Their environment equivalents are `PERF_SINGLE_HWM`, `PERF_SINGLE_SNDHWM`,
`PERF_SINGLE_RCVHWM`, `PERF_SINGLE_SNDBUF`, and `PERF_SINGLE_RCVBUF`.
The runner accepts the buffer flags for policy CLI compatibility. An active
OS buffer override fails because the Python binding exposes no public raw
socket option for it.

`PERF_SINGLE_TIMEOUT_SECONDS` sets the process timeout, defaulting to
`max(30, ceil(duration * 6) + 15)` seconds. `PERF_TRANSPORT_TRANSITION_MS`
sets the runner pause between transports. See
[the single policy §7.1](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout)
for defaults, including the transition from `ws` or `wss` to `inproc`.
`PERF_SINGLE_SNDTIMEO_MS` and `PERF_SINGLE_RCVTIMEO_MS` default to 200 ms.
Both accept values from 1 to 2,147,483,647 ms.
`PERF_SINGLE_RCVTIMEO_MS` sets one budget for finishing a batch after its
active deadline. Each blocking receive and REQREP completion wait uses the time
remaining until the active deadline plus that budget. PUBSUB uses
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS` when set. Blocking receives during warmup and
before the active deadline wait indefinitely. REQREP uses the
[Core default request timeout](../../../core/doc/spec/core/socket/README.en.md#request-and-reply).
The runner's case timeout bounds a stalled case.
Each socket waits up to `PERF_CONNECT_READY_TIMEOUT_MS` (default 1000 ms) for readiness.
PUBSUB settles for `PERF_SINGLE_PUBSUB_READY_SETTLE_MS` (default 1000 ms)
and uses `PERF_SINGLE_PUBSUB_XPUB_NODROP` (default 1).
`PERF_SINGLE_LATENCY_SAMPLE_CAP` defaults to 1,000,000 samples.
`PERF_MAX_SOCKETS` can override the context's socket limit.

The runner reports combinations outside the policy transport matrix as
`UNSUPPORTED` and skips IPC on Windows. Runtime errors on defined transports
are failures. The shared renderer records the loaded Core's revision and build
type. It displays `unknown` when the runtime metadata cannot establish a value.

## Multi Suite

The multi suite is process-isolated. The policy transport matrix for the multi
suite is `tcp`, `tls`, `ws`, `wss`. Combinations outside that matrix, or
runtimes that report `protocol not supported`, are reported as
`UNSUPPORTED,current,...`; other failures remain `fail`.

The multi runner exposes the same common CLI surface plus `--clients`.
Python multi defaults server and client context I/O threads to `4`, the same
C-baseline resource condition as every other binding. `--io-threads 1` (or
`PERF_IO_THREADS=1`) runs the one-thread variant: on ws1 it was 2-8% faster at
1KiB and below but 1.6-2.3x slower at 16KiB and above (ab98, 2026-12-03,
`doc/perf/PERF_POLICY.md` multi defaults).

Patterns:

- `DEALER_DEALER`
- `DEALER_ROUTER_SENDSEND` (`DEALER_ROUTER` input alias)
- `ROUTER_ROUTER_SENDSEND` (`ROUTER_ROUTER` input alias)
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER_REQREP`
- `PUBSUB`
- `STREAM`

Shared component contract:

- `STREAM` client uses the shared core `perf_stream_client` path required
  by the perf policy and execution guide. Python sets
  `--completion-wait-ms` to `PERF_MULTI_STREAM_COMPLETION_WAIT_MS`, then
  `PERF_STREAM_COMPLETION_WAIT_MS`, then `10000` so the shared client can wait
  for the slower public Python stream server's in-flight replies after the
  active window.

## Cost Model Rules

Python perf must measure the canonical binding path, so hot paths should avoid:

- hidden payload copies
- hidden list rebuilding beyond multipart shape requirements
- unnecessary UTF-8 encoding or decoding
- helper-specific fallback behavior that the real API does not use
- benchmark-only wrappers that materially change ownership or receive shape

Fastpath helpers may exist for verification, but they must stay clearly
separated from the default canonical perf path.

## Output

Each runnable pattern prints official-style:

```text
RESULT,current,...
```

lines so the output can be consumed by the same reporting flow as other binding
perf suites.

Runner output and saved reports include:

- `## Effective Options (start)`
- `RESULT,current,...` lines
- a markdown summary table
- result files under `results/{single|multi}/report/`
- filenames shaped as `perf_<lang>_<suite>_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt`

## Smoke

For single, set `ZLINK_LIBRARY_PATH` to an approved Core or wheel runtime,
select a release with `--core-version VERSION`, or use the default workspace
Core. The runner prints the resolved path and SHA-256. Multi has its own
runtime and build options in [the multi README](multi/README.md).

The runners use the source-tree package and its in-place native extension.
Prepare the extension once per checkout from the repository root (Linux).

```bash
# 1. Copy the approved Core runtime into the package payload directory that
#    setup.py checks (libzlink.so, libzlink.so.<ABI>, libzlink.so.<version>).
source bindings/tools/local_core_runtime.sh
mkdir -p bindings/python/src/zlink/native/linux-x86_64
zlink_sync_linux_native_dir "$PWD/bindings/python/src/zlink/native/linux-x86_64"

# 2. Build the C extension in place against that payload.
(cd bindings/python && python3 setup.py build_ext --inplace --force)
```

`local_core_runtime.sh` resolves the Core release for the repository `VERSION`
(`ZLINK_CORE_PACKAGE_PREFIX` selects an already fetched package). Rebuild the
extension after changing the checkout or the Core runtime.

From `bindings/python`, run the smoke checks.

```bash
ZLINK_LIBRARY_PATH=/absolute/path/to/libzlink.so \
  ./perf/run_benchmarks.sh --smoke --pattern PAIR --msg-sizes 64 \
  --transports inproc --duration 1 --runs 1

ZLINK_LIBRARY_PATH=/absolute/path/to/libzlink.so \
  ./perf/run_benchmarks_multi.sh --smoke --pattern DEALER_ROUTER \
  --msg-sizes 64 --transports tcp --clients 1 --duration 1 --runs 1
```

Smoke mode checks lifecycle, required `RESULT` rows and exit status. Single
smoke requires at least one case with valid `RESULT` metrics. It does not
write an official report.
