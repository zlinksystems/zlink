# Python Multi PERF

Python multi perf provides the official process-isolated performance surface
under `perf/multi/`.

This suite must stay aligned with:

- `bindings/README.md` perf policy
- `doc/perf/PERF_POLICY.md`
- `doc/perf/PERF_MULTI_TEST_POLICY.md`
- [README.md](../README.md)

## Entrypoints

- `./perf/multi/run_benchmarks.sh`
- `./perf/run_benchmarks_multi.sh`

The shell wrapper delegates directly to `run_benchmarks.py`, which orchestrates
server and client processes without introducing a second benchmark contract.

Set the latency window in positive whole seconds with `--latency-duration N`.
The runner uses `PERF_MULTI_LATENCY_DURATION_SECONDS` when the option is omitted
and defaults to the effective `--duration` when that variable is empty or unset.

## Patterns

Canonical multi patterns are:

- `DEALER_DEALER`
- `DEALER_ROUTER_SENDSEND` (`DEALER_ROUTER` input alias)
- `ROUTER_ROUTER_SENDSEND` (`ROUTER_ROUTER` input alias)
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER_REQREP`
- `PUBSUB`
- `STREAM`

Result line names emitted by the suite are:

- `DEALER_DEALER`
- `DEALER_ROUTER_SENDSEND`
- `ROUTER_ROUTER_SENDSEND`
- `DEALER_ROUTER_REQREP`
- `ROUTER_ROUTER_REQREP`
- `PUBSUB`
- `STREAM`

Each pattern keeps its own server entrypoint. Client entrypoints stay explicit
except for `STREAM`, which uses the shared core `perf_stream_client` contract
required by the perf policy and execution guide.

## Transport And Receive Modes

- policy transport matrix: `tcp`, `tls`, `ws`, `wss`
- combinations outside that matrix, or runtimes that report `protocol not
  supported`, are reported as `UNSUPPORTED,current,...`; other execution
  failures remain `fail`

The suite uses the recv path only. Server and client context I/O threads
default to `4`, the same C-baseline resource condition as every other binding.
`--io-threads 1` (or `PERF_IO_THREADS=1`) runs the one-thread variant, which
was 2-8% faster at 1KiB and below but 1.6-2.3x slower at 16KiB and above on
ws1 (ab98, 2026-12-03, `doc/perf/PERF_POLICY.md` multi defaults).

`STREAM` uses the shared core `perf_stream_client`. Python passes a
stream completion wait to that client so the slower public Python stream server
can finish in-flight replies after the active window. Override the default
`10000` ms with `PERF_MULTI_STREAM_COMPLETION_WAIT_MS` or
`PERF_STREAM_COMPLETION_WAIT_MS`.

## Verification

Normal smoke path:

```bash
ZLINK_LIBRARY_PATH=/absolute/path/to/libzlink.so \
  ./perf/multi/run_benchmarks.sh --smoke --pattern DEALER_ROUTER \
  --msg-sizes 64 --transports tcp --clients 1 --duration 1 --runs 1
```

The runtime path is mandatory. The runner prints its SHA-256 and smoke mode
does not write an official report.

Output must contain `RESULT,current,...` lines for the selected pattern.
Saved reports must use `results/multi/report/perf_<lang>_<suite>_<platform>_...txt`.
