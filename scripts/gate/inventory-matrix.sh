#!/usr/bin/env bash
# §8.3 Redis inventory interoperability. Build the Redis C++ test target,
# the .NET Redis test project (net8.0), and the Node packages before running.
set -euo pipefail

if [[ $# != 2 ]]; then
    echo "Usage: ZLINK_REDIS_TEST_ENDPOINT=host:port $0 <cpp-redis-test-binary> <log-directory>" >&2
    exit 2
fi
: "${ZLINK_REDIS_TEST_ENDPOINT:?Set the endpoint of an isolated Redis instance}"
cpp_test=$(realpath "$1")
test -x "$cpp_test"
command -v python3 redis-cli >/dev/null
mkdir -p "$2"
logs=$(realpath "$2")
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
sha=$(git -C "$root" rev-parse HEAD)
export ZLINK_INVENTORY_MATRIX_GOLDEN="$root/framework/runtime/wire/golden/aggregate-storage-v1.json"
export MSBUILDDISABLENODEREUSE=1 DOTNET_CLI_USE_MSBUILD_SERVER=0

java_dir="$root/framework/languages/java"
java_results="$java_dir/zlink-framework-core/build/test-results/integrationTest"
dotnet_tests="$root/framework/languages/dotnet/tests/Zlink.Framework.Locations.Redis.Tests"
node_dir="$root/framework/languages/node"
run_prefix="inventory-matrix:${sha:0:12}:$(date -u +%Y%m%dT%H%M%S%N):$$"
languages=(cpp dotnet java node)
writer_tests=0
mutation_tests=0
reader_cells=0
reader_tests=0
reader_accepted=0
reader_rejected=0
reader_skipped=0
reader_failed=0

cleanup() {
    local status=$?
    if ! redis-cli -e -u "redis://$ZLINK_REDIS_TEST_ENDPOINT" --scan --pattern "$run_prefix:*" |
        xargs -r -d '\n' redis-cli -e -u "redis://$ZLINK_REDIS_TEST_ENDPOINT" UNLINK >/dev/null; then
        echo "Redis cleanup failed for $run_prefix" >&2
        status=1
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

run() {
    local mode=$1 writer=$2 language=$3 name report test_status=0 report_status=0 counts
    local tests expected skipped failed accepted rejected
    name="$mode-$writer-$language"
    case "$language" in
        dotnet) report="$logs/$name.trx" ;;
        node) report="$logs/$name.tap" ;;
        *) report="$logs/$name.xml" ;;
    esac
    rm -f -- "$report" || return
    (
        printf '%s\n' "$sha"
        printf 'mode=%s writer=%s language=%s namespace=%s\n' \
            "$mode" "$writer" "$language" "$run_prefix:$writer"
        date -u +%FT%TZ
        uptime
        free -g
        export ZLINK_INVENTORY_MATRIX_MODE="$mode"
        export ZLINK_INVENTORY_MATRIX_PREFIX="$run_prefix:$writer"
        case "$language" in
            cpp)
                nice -n 10 "$cpp_test" --gtest_filter='redis/redis_aggregate_inventory_matrix_t.*' \
                    --gtest_output="xml:$report"
                ;;
            dotnet)
                nice -n 10 dotnet test "$dotnet_tests" --no-build -f net8.0 -m:2 \
                    --filter 'FullyQualifiedName~RedisAggregateInventoryMatrixTests' \
                    --logger 'console;verbosity=normal' --results-directory "$logs" \
                    --logger "trx;LogFileName=$name.trx" -- RunConfiguration.TreatNoTestsAsError=true
                ;;
            java)
                cd "$java_dir" || exit "$?"
                xml="$java_results/TEST-systems.zlink.framework.runtime.internal.locations.ZLinkRedisAggregateInventoryMatrixTest.xml"
                rm -f -- "$xml" || exit "$?"
                java_status=0
                ZLINK_CI_TEST_PROGRESS=true nice -n 10 bash gradlew --no-daemon --max-workers=4 \
                    :zlink-framework-core:integrationTest --tests '*ZLinkRedisAggregateInventoryMatrixTest' || java_status=$?
                if [[ -f "$xml" ]]; then cp "$xml" "$report" || exit "$?"; fi
                exit "$java_status"
                ;;
            node)
                cd "$node_dir" || exit "$?"
                node_status=0
                nice -n 10 node --test-reporter=tap test/contract/relocation-aggregate-inventory-redis-matrix.test.js \
                    > "$report" || node_status=$?
                cat "$report"
                exit "$node_status"
                ;;
        esac
    ) > "$logs/$name.log" 2>&1 || test_status=$?
    counts=$(python3 "$root/scripts/gate/inventory-matrix-results.py" \
        "$mode" "$language" "$report" "$ZLINK_INVENTORY_MATRIX_GOLDEN" 2>> "$logs/$name.log") || report_status=$?
    if [[ -n "$counts" ]]; then
        read -r tests expected skipped failed accepted rejected <<< "$counts"
        printf '%s: tests=%d expected=%d skipped=%d failed=%d accepted=%d rejected=%d\n' \
            "$name" "$tests" "$expected" "$skipped" "$failed" "$accepted" "$rejected"
        case "$mode" in
            write) writer_tests=$((writer_tests + tests)) ;;
            mutate) mutation_tests=$((mutation_tests + tests)) ;;
            read)
                reader_cells=$((reader_cells + 1))
                reader_tests=$((reader_tests + tests))
                reader_accepted=$((reader_accepted + accepted))
                reader_rejected=$((reader_rejected + rejected))
                reader_skipped=$((reader_skipped + skipped))
                reader_failed=$((reader_failed + failed))
                ;;
        esac
    else
        printf '%s: result unavailable (%s)\n' "$name" "$logs/$name.log"
    fi
    ((test_status == 0 && report_status == 0))
}

status=0
for writer in "${languages[@]}"; do
    if ! run write "$writer" "$writer"; then
        printf '%s: writer failed (%s)\n' "$writer" "$logs/write-$writer-$writer.log"
        status=1
        continue
    fi
    if ! run mutate "$writer" node; then
        printf '%s: mutation failed (%s)\n' "$writer" "$logs/mutate-$writer-node.log"
        status=1
        continue
    fi
    for reader in "${languages[@]}"; do
        if run read "$writer" "$reader"; then
            printf '%s -> %s: passed\n' "$writer" "$reader"
        else
            printf '%s -> %s: failed (%s)\n' "$writer" "$reader" "$logs/read-$writer-$reader.log"
            status=1
        fi
    done
done
printf 'setup total: writer_tests=%d mutation_tests=%d\n' "$writer_tests" "$mutation_tests"
printf 'reader total: cells=%d/%d tests=%d accepted=%d rejected=%d skipped=%d failed=%d\n' \
    "$reader_cells" "$((${#languages[@]} ** 2))" "$reader_tests" "$reader_accepted" "$reader_rejected" \
    "$reader_skipped" "$reader_failed"
exit "$status"
