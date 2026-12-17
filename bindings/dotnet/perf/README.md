# Dotnet PERF

`bindings/dotnet/perf` is the official performance surface for the .NET
binding. It exists to measure binding-layer cost, expose regressions, and keep
scenario shape aligned with the C reference.

- [Common performance policy](../../../doc/perf/PERF_POLICY.md)
- [Single performance policy](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md)
- [Multi performance policy](../../../doc/perf/PERF_MULTI_TEST_POLICY.md)

## Entrypoints

- `./perf/run_benchmarks.sh`
- `./perf/run_benchmarks.ps1`
- `./perf/run_benchmarks_multi.sh`
- `./perf/run_benchmarks_multi.ps1`
- `./perf/single/run_benchmarks.sh`
- `./perf/multi/run_benchmarks.sh`
- `./perf/run_comparison.py`

Top-level shell scripts are the stable user entrypoints. They dispatch to the
local single or multi runner in this directory. The compatibility adapter
`run_comparison.py` accepts the older core-style invocation and forwards to the
same local runners. Its `--suite single|multi` option supplies the mode
explicitly; the default is `single`.

## Current Scope

The current suite exposes the entrypoints and patterns wired in this
repository. Single and multi shell entrypoints follow the perf policy surface
for CLI names, defaults, result file naming, and the
`## Effective Options (start)` report header.

- single:
  - patterns: `PAIR`, `PUBSUB`, `DEALER_DEALER`, `DEALER_ROUTER`, `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER`, `ROUTER_ROUTER_REQREP`
  - public receive surface: `recv` for one-way patterns and request/reply completion for `*_REQREP`
  - default transports: `tcp,tls,ws,wss,inproc,ipc`. On Windows, the default list omits IPC and explicitly requested IPC cases are skipped.
  - default sizes: `64,256,1024,4096,16384,65536`
- multi:
  - entrypoint: `./perf/run_benchmarks_multi.sh`
  - default patterns: `DEALER_DEALER`, `DEALER_ROUTER_SENDSEND`, `ROUTER_ROUTER_SENDSEND`, `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`, `PUBSUB`, `STREAM`
  - public receive surface: `recv`
  - default transports: `tcp,tls,ws,wss`
  - default clients: `100` for all multi patterns, including `STREAM`
  - default sizes: `64,256,1024,4096,16384,65536`
  - stream default sizes: `64,256,1024,4096,16384,65536`
  - runner behavior: the client is pointed at the server's emitted `READY,<endpoint>` value so the measured path matches the actual bind endpoint
  - `STREAM` keeps a single canonical pattern surface in the runner and report output

## Design Constraints

- Perf code is not sample code. Convenience is secondary to measurement fidelity.
- Each messaging pattern keeps its own source file under `single/.../src` or `multi/.../src`.
- Hot-path send/recv/publish/subscribe logic stays visible in the pattern file instead of being hidden behind broad helper layers.
- Results use the official `RESULT,current,...` metric format so they can be
  compared with the core perf shape.
- Multi mode is selected by the multi entrypoint or the compatibility runner's
  explicit `--suite multi` option, not inferred from the pattern name.
- Multi reports and processes use the same unprefixed pattern token.
- Multi STREAM keeps a single canonical `STREAM` public surface.
- Multi STREAM uses the shared core stream client path required by policy.

## Execution

Examples:

```bash
./perf/run_benchmarks.sh --pattern PAIR --transports inproc --msg-sizes 64 --duration 1
./perf/run_benchmarks_multi.sh --pattern DEALER_DEALER --transports tcp --msg-sizes 64 --clients 4 --duration 1
python3 ./perf/run_comparison.py PAIR --duration 1
python3 ./perf/run_comparison.py ROUTER_ROUTER --suite multi --duration 1
```

The single runner builds the .NET 8 Release benchmark by default. Use
`--reuse-build` to run an existing output or `--build-dir PATH` to select its
directory. The runner uses the workspace Core by default and accepts
`--core-version VERSION` to select a released Core runtime.
The report records the Core source revision and build type. Workspace revisions
include a `-dirty` suffix when files under `core/` have changes. The build type is
`unknown` when the selected Core runtime has no build configuration metadata.

### Single measurement

Each pattern, transport, size, and run starts its own process. One application
thread owns both sockets and sets `SNDHWM=0` and `RCVHWM=0` on each. After
connection ready and the PUBSUB post-ready settle, the same batch loop warms up.
The active window defaults to 5 seconds. At its deadline, the current batch
finishes. Only valid active messages received before the deadline, or
valid request/reply completions before it, contribute to the five RESULT
metrics. Batch latency includes time spent waiting within the batch.

Each one-way batch submits N messages and receives N messages on the same
thread. Each request/reply batch submits N requests, receives and replies to N
requests, then completes N replies. See the single test policy for the warmup,
default batch sizes, and supported REQREP message sizes.
[Single test policy §1.1.3](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#113-묶음-크기와-측정-창)

Set `PERF_SINGLE_BATCH` or use `--batch N` to override the batch size. The
command-line value takes precedence.
The benchmark writes a `SOCKET_OPTIONS` record for each socket to stderr. The
runner passes those records to the shared report renderer, which displays the
observed batch size and HWM for the sender and receiver. The default application
message has two parts
`[payload, empty]`. The default context I/O thread count is one.

Waits during active measurement have no receive timeout. After the deadline,
receive and completion waits share the remaining batch finish budget, including
the first receive. They check for queued data or completions without waiting
before applying the remaining budget. That budget ends at the deadline plus
`PERF_SINGLE_RCVTIMEO_MS`.
`PERF_SINGLE_PUBSUB_RCVTIMEO_MS` overrides the budget for PUBSUB. The send and
receive timeout variables accept positive integers.
[Single test policy §7.2](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#72-hwmtimeout)

The benchmark uses the Core request timeout default.
[Core request and reply contract](../../../core/doc/spec/core/socket/README.en.md#request-and-reply)

A single run must measure at least one case with valid RESULT metrics. If every
case is skipped or unsupported, the runner saves the report and exits with a
usage error.

See the single test policy for case timeouts and transport cooldown.
[Single test policy §7.1](../../../doc/perf/PERF_SINGLE_TEST_POLICY.md#71-phasetimeout)

`--part-count 1`, `--io-threads N`, and `PERF_IO_THREADS` also mark diagnostic
runs. Set `PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1` to use debug socket
overrides. `--send-hwm` and `--recv-hwm` take precedence over `--hwm`. The
environment equivalents are `PERF_SINGLE_SNDHWM`, `PERF_SINGLE_RCVHWM`, and
`PERF_SINGLE_HWM`. For OS buffers, use `--buf`, `--sndbuf`, `--rcvbuf`,
`PERF_SINGLE_SNDBUF`, or `PERF_SINGLE_RCVBUF`.

### Multi measurement

Multi runs spawn separate server/client processes and write raw logs under
`results/multi/tmp/` before extracting report metrics.
Managed runs set `DOTNET_TieredCompilation=1`,
`DOTNET_TC_QuickJitForLoops=1`, and `DOTNET_ReadyToRun=1` so the measured
active window uses the same tiered-runtime policy as `doc/perf/PERF_POLICY.md`.

Multi uses `PERF_IO_THREADS=4` by default for both server and client processes,
matching the C multi policy. Benchmark processes set the current message size
as `Context.Options.AutoHwmMessageUnitBytes` and then call context auto-HWM
recalculation before active measurement.

## Results

Results are stored under:

- `results/single/report`
- `results/multi/report`
- `results/multi/tmp`

Report filenames follow:

- `perf_dotnet_<suite>_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt`

Saved reports start with:

- `## Effective Options (start)`

and include the required metrics:

- `throughput`
- `bandwidth`
- `latency`
- `latency_p95`
- `latency_p99`

The report includes a markdown summary table for each pattern and transport,
with per-metric medians when a combination is measured more than once. Single
reports include `## Socket Options` with the batch size and actual send and
receive HWM for both sockets in each run. The `## Result Data` section contains
`RESULT,current,...` lines for successful combinations.

## Review Notes

When changing perf code or docs, verify all of the following:

- the edited entrypoint still has working `--help`
- at least one single pattern runs end-to-end
- if multi perf was changed, confirm the touched pattern runs end-to-end before treating the result as policy-complete
- the documented scope matches the patterns actually supported by the scripts
- no new wrapper hides the benchmarked hot path
