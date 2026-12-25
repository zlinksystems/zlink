#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

root=$(git rev-parse --show-toplevel)
source "$root/scripts/location-server/ready.sh"
language=${1:?language required}
logs="$root/provider-logs"
mkdir -p "$logs"
tmp=$(mktemp -d)
server=
stop_server() {
  local result=0
  kill -TERM "$server" || result=1
  if ! timeout 30 tail --pid="$server" -f /dev/null; then
    kill -KILL "$server" || true
    result=1
  fi
  wait "$server" || result=1
  server=
  return "$result"
}

cleanup() {
  if [[ -n $server ]] && kill -0 "$server" 2>/dev/null; then
    stop_server || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT

printf '{"data":"store","listen":"127.0.0.1:0","namespace":"zlink"}\n' > "$tmp/config.json"
binary="$root/dist/linux-x64/zlink-location"
chmod +x "$binary"
"$binary" --config "$tmp/config.json" > "$logs/server.stdout" 2> "$logs/server.stderr" &
server=$!
if ! endpoint=$(wait_for_location "$logs/server.stdout" kill -0 "$server"); then
  cat "$logs/server.stderr" >&2
  exit 1
fi
export ZLINK_ETCD_ENDPOINTS="$endpoint" ZLINK_ETCD_TEST_ENDPOINT="$endpoint" ZLINK_ETCD_NAMESPACE=zlink
echo "Location Server: $endpoint"

cpp() {
  cd "$root/framework/languages/cpp/build/linux-ninja-release" || return 1
  export LD_LIBRARY_PATH="$ZLINK_LOCAL_PACKAGE_ROOT/install/zlink-core/$(sed -n 's/^LIBZLINK_VERSION=//p' "$root/VERSION")/lib:${LD_LIBRARY_PATH:-}"
  local status=0
  ./test_cpp_framework_locations_etcd --gtest_filter='EtcdLive.*' \
    --gtest_output="xml:$logs/live.xml" || status=1
  ./test_cpp_framework_location_store_counters --gtest_filter='Etcd/*' \
    --gtest_output="xml:$logs/counters.xml" || status=1
  return "$status"
}

dotnet_tests() {
  cd "$root/framework/languages/dotnet" || return 1
  local status=0
  dotnet test tests/Zlink.Framework.Locations.Etcd.Tests -f net8.0 \
    --filter 'FullyQualifiedName~EtcdIntegrationTests' \
    --results-directory "$logs" --logger 'trx;LogFileName=live.trx' || status=1
  dotnet test tests/Zlink.Framework.ContractTests -f net8.0 \
    --filter 'FullyQualifiedName~AuthorityIsolationContracts.Etcd' \
    --results-directory "$logs" --logger 'trx;LogFileName=authority.trx' || status=1
  return "$status"
}

java_tests() {
  cd "$root/framework/languages/java" || return 1
  local status=0
  bash ./gradlew --no-daemon --max-workers=2 --continue -Pzlink.includeSamples=false \
    :zlink-framework-locations-etcd:integrationTest \
    :zlink-framework-core:test --tests '*.ZLinkAuthorityIsolationProviderTest.etcd' || status=1
  cp zlink-framework-locations-etcd/build/test-results/integrationTest/TEST-*.xml "$logs/" || status=1
  cp zlink-framework-core/build/test-results/test/TEST-*AuthorityIsolationProviderTest.xml "$logs/" || status=1
  return "$status"
}

node_tests() {
  cd "$root/framework/languages/node" || return 1
  node --test --test-reporter=spec --test-reporter-destination=stdout \
    --test-reporter=junit --test-reporter-destination="$logs/node.xml" \
    --test-name-pattern='etcd' test/contract/location-provider-redis-etcd-spi.test.js \
    test/contract/location-creation-request-1mib.test.js test/contract/location-store-counter.test.js \
    test/contract/location-opaque-store-version.test.js
}

case $language in
  cpp) suite=cpp ;;
  dotnet) suite=dotnet_tests ;;
  java) suite=java_tests ;;
  node) suite=node_tests ;;
  *) exit 2 ;;
esac
status=0
( "$suite" ) 2>&1 | tee "$logs/$language.log" || status=$?
stop_server || status=1
exit "$status"
