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

Every category is `parallel-safe` by default. When a test is `serial` or needs a `RESOURCE_LOCK` is decided by
[Execution Mode Policy](TEST_REFACTOR_POLICY_SPEC.md#execution-mode-policy).

Important:

- there is no separate `integration-fast` or `integration-heavy` lane today
- the repository keeps a single `integration` lane
- fast/heavy distinction is enforced by registration policy, not by extra lane
- heavy scale, matrix, long-sequence, and historical flake coverage should
  move to `regression`, not stay in the default `integration` lane

`RUN_SERIAL` and `RESOURCE_LOCK` only coordinate tests inside one `ctest` process. Do not run
several `ctest` commands for Core on one machine at the same time.

CI on Windows and macOS runs `ctest` through `scripts/ci/core-ctest.py`, which leaves the tests listed in
`core/tests/ci-exclusions.txt` out of the main run. A test of kind `fails` runs alone first, and CI fails once it passes.
The file explains each field. Delete the line with the fix.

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
ctest --test-dir core/build --output-on-failure -L integration -j"$(nproc)"
ctest --test-dir core/build --output-on-failure -L e2e -j"$(nproc)"
ctest --test-dir core/build --output-on-failure -L regression -j"$(nproc)"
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

Thread-safe contract TSan runner:

```bash
./core/tests/run_thread_safe_contract_tsan.sh
./core/tests/run_thread_safe_contract_tsan.sh --build-dir core/build-tsan-clang
```

Default runner behavior:

- runs one lane after another, and the tests of a lane in parallel
- `unittest` and `integration` always
- `e2e` only when `--include-e2e` is specified; the build must be configured with
  `-DZLINK_CORE_BUILD_BINDING_INTEGRATION_TESTS=ON`, or the lane has no test and fails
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
- Write new tests to run in parallel: let the OS choose ports, and make file and IPC names unique to the
  process.
- Do not add retry logic or sleep-based retry loops. Use deterministic events
  and hard timeouts.

## Notes

- Some scenario-style e2e tests still live outside `core/tests/` because they
  are tied to benchmark/source-stack fixtures under `bindings/c/bench/`.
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
- `run_thread_safe_contract_tsan.sh` configures a dedicated TSan build and
  runs the same raw monitor thread-safe regression lane against that build
  tree.
- CURVE/libsodium and GSSAPI are not supported in zlink.
