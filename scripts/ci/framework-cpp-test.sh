#!/usr/bin/env bash
set -e
# No test is excluded. sample_parity and layout_contract were once
# believed to fail on main; they pass, and both read only the source
# tree, so BUILD_SAMPLES=OFF above does not change their result.
parallel_args=()
if [[ "${ZLINK_SINGLE_WORKER}" == "true" ]]; then
  parallel_args=(--parallel 1)
fi
# DIAG (not for merge): main, spot_close_conformance shard 5 only (ActorHostRelocation.AfterRemoteActorJoin), 30 runs, output kept.
ctest --preset linux-ninja-release --output-on-failure --repeat until-fail:30 \
  -R '^test_cpp_framework_spot_close_conformance_shard_5$'
