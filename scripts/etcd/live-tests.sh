#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Run after building the language and its test dependencies. CI can supply
# the plain endpoint through test-etcd. Standalone runs own both containers.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
if [[ -n ${ZLINK_LIVE_RESULTS:-} ]]; then
  mkdir -p "$ZLINK_LIVE_RESULTS"
  results=$(realpath "$ZLINK_LIVE_RESULTS")
fi
cd "$root"
language=${1:?expected cpp, java, dotnet or node}
tmp=$(mktemp -d)
logs=$tmp/results
mkdir -p "$logs"

secure_container=
cleanup() {
  local status=$?
  set +e
  if [[ -n $secure_container ]]; then docker rm -f "$secure_container" >/dev/null || status=1; fi
  if [[ -f $tmp/env ]]; then
    source "$tmp/env"
    if [[ -n ${ZLINK_TEST_ETCD_CLOCK_PID:-} ]]; then kill "$ZLINK_TEST_ETCD_CLOCK_PID" || true; fi
    if [[ -n ${ZLINK_TEST_ETCD_CONTAINER:-} ]]; then docker rm -f "$ZLINK_TEST_ETCD_CONTAINER" >/dev/null || status=1; fi
  fi
  if [[ -n ${results:-} ]]; then cp -R "$logs/." "$results/" || status=1; fi
  rm -rf "$tmp" || status=1
  exit "$status"
}
trap cleanup EXIT
if [[ -z ${ZLINK_ETCD_ENDPOINTS:-} ]]; then
  unset ZLINK_TEST_ETCD_CLOCK_PID ZLINK_TEST_ETCD_CONTAINER
  GITHUB_ENV="$tmp/env" RUNNER_TEMP="$tmp" \
    bash scripts/etcd/start-test-etcd.sh
  set -a
  source "$tmp/env"
  set +a
fi
: "${ZLINK_ETCD_NAMESPACE:?missing test namespace}"
source scripts/etcd/secure-fixture.sh
start_secure_etcd "$tmp/tls" "$(node -p "require('./scripts/etcd/etcd-version.json').image")"

case "$language" in
  cpp)
    cd framework/languages/cpp/build/linux-ninja-release
    export ZLINK_ETCD_TEST_ENDPOINT=${ZLINK_ETCD_ENDPOINTS%%,*}
    GTEST_OUTPUT="xml:$logs/" ctest -L '^live-etcd$' --no-tests=error --output-on-failure
    ;;
  java)
    cd framework/languages/java
    gradle_status=0
    bash gradlew --no-daemon --max-workers=2 --continue -Pzlink.includeSamples=false \
      :zlink-framework-locations-etcd:integrationTest --rerun \
      :zlink-framework-core:test --rerun --tests '*.ZLinkAuthorityIsolationProviderTest.etcd' || gradle_status=$?
    shopt -s nullglob
    reports=(zlink-framework-locations-etcd/build/test-results/integrationTest/TEST-*.xml
      zlink-framework-core/build/test-results/test/TEST-*AuthorityIsolationProviderTest.xml)
    if (( ${#reports[@]} )); then cp "${reports[@]}" "$logs/"; fi
    if (( gradle_status )); then exit "$gradle_status"; fi
    ;;
  dotnet)
    cd framework/languages/dotnet
    export ZLinkFrameworkTargetFrameworks=net10.0
    dotnet test tests/Zlink.Framework.Locations.Etcd.Tests -c Release -f net10.0 --no-build \
      --filter 'FullyQualifiedName~EtcdIntegrationTests|FullyQualifiedName~EtcdConnectionRecoveryTests' \
      --results-directory "$logs" --logger 'trx;LogFileName=live.trx'
    dotnet test tests/Zlink.Framework.ContractTests -c Release -f net10.0 --no-build \
      --filter 'FullyQualifiedName~AuthorityIsolationContracts.Etcd|FullyQualifiedName~EtcdCreationContentionContracts' \
      --results-directory "$logs" --logger 'trx;LogFileName=contracts.trx'
    ;;
  node)
    cd framework/languages/node
    export ZLINK_ETCD_TEST_LOG_DIR="$tmp/node-logs"
    export ZLINK_ETCD_INTEGRATION=1 ZLINK_ETCD_TEST_ENDPOINT=${ZLINK_ETCD_ENDPOINTS%%,*}
    # Discover fixture consumers as well as direct environment gates. The
    # inventory matrix and conformance harness have their own orchestration.
    mapfile -t files < <(grep -lE 'helpers/etcd-fixture|ZLINK_ETCD_(INTEGRATION|TEST_ENDPOINT|SECURITY_CONFIG|ENDPOINTS)' \
      test/contract/*.test.js | grep -v '/relocation-aggregate-inventory-matrix.test.js$')
    node --test --test-concurrency=1 --test-reporter=spec --test-reporter-destination=stdout \
      --test-reporter=junit --test-reporter-destination="$logs/node.xml" "${files[@]}"
    ;;
  *) exit 2 ;;
esac
python3 "$root/scripts/location-server/provider-summary.py" "$language" "$logs" success --live
