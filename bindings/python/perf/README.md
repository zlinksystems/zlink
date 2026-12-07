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

Single-suite measurements use the recv path only and expose the official
shared CLI:

- `--pattern`
- `--duration`
- `--msg-sizes`
- `--transports`
- `--runs`
- `--results-dir`
- `--results-tag`

Patterns:

- `PAIR`
- `PUBSUB`
- `DEALER_DEALER`
- `DEALER_ROUTER`
- `ROUTER_ROUTER`

Policy transport matrix:

- `PAIR`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `PUBSUB`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `DEALER_DEALER`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `DEALER_ROUTER`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`
- `ROUTER_ROUTER`: `tcp`, `tls`, `ws`, `wss`, `inproc`, `ipc`

Process model: the sender role (the replier role in the `*_REQREP`
patterns) runs in a separate Python process with its own context, and the
receiver/requester role runs in the runner process. Python threads share one
GIL, so two roles in one process never run in parallel; a process is Python's
unit of parallel execution, matching the Node runner's `worker_threads` worker
(a separate isolate). Measured on ws2 (tcp, 64 B, ns per message, two threads
-> separate sender process / Node): PAIR 2,164 -> 1,239 / 1,308,
DEALER_DEALER 2,383 -> 1,381 / 1,397, PUBSUB 3,557 -> 1,622 / 1,739.
`inproc` cannot cross processes, so `inproc` cases keep the sender on a
`threading.Thread` in the runner process. The ready gate and active-phase
handshake with the sender process use `multiprocessing` primitives; the wire
stop token is unchanged. Policy:
[PERF_SINGLE_TEST_POLICY.md](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md)
"프로세스/스레드 모델" (decision 2026-12-08).

When a selected combination is outside the policy transport matrix, or the
runtime reports `protocol not supported`, the runner emits
`UNSUPPORTED,current,...` for that case. Other execution failures remain `fail`
so regressions are not hidden as unsupported cases.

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

Perf requires the approved Core or wheel runtime to be supplied explicitly.
The runner prints its resolved path and SHA-256 and does not fall back to the
repository build directory.

The runners use the source-tree package and its in-place native extension
(`run_benchmarks*.sh` rejects build options). Prepare the extension once per
checkout, from the repository root (Linux):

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

```bash
ZLINK_LIBRARY_PATH=/absolute/path/to/libzlink.so \
  ./perf/run_benchmarks.sh --smoke --pattern PAIR --msg-sizes 64 \
  --transports inproc --duration 1 --runs 1

ZLINK_LIBRARY_PATH=/absolute/path/to/libzlink.so \
  ./perf/run_benchmarks_multi.sh --smoke --pattern DEALER_ROUTER \
  --msg-sizes 64 --transports tcp --clients 1 --duration 1 --runs 1
```

Smoke mode checks lifecycle, required `RESULT` rows and exit status. It does
not write an official report.
