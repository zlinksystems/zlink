#!/usr/bin/env bash
# §8.3 inventory interoperability against an isolated test etcd.
set -euo pipefail

if [[ $# != 2 ]]; then
    echo "Usage: ZLINK_ETCD_TEST_ENDPOINT=http://host:port $0 <cpp-etcd-test-binary> <log-directory>" >&2
    exit 2
fi
: "${ZLINK_ETCD_TEST_ENDPOINT:?Set the endpoint of an isolated etcd instance}"
cpp_test=$(realpath "$1")
test -x "$cpp_test"
export ZLINK_ETCD_ENDPOINTS="$ZLINK_ETCD_TEST_ENDPOINT"
mkdir -p "$2"
logs=$(realpath "$2")
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
sha=$(git -C "$root" rev-parse HEAD)
export ZLINK_INVENTORY_MATRIX_GOLDEN="$root/framework/runtime/wire/golden/aggregate-storage-v1.json"
export MSBUILDDISABLENODEREUSE=1 DOTNET_CLI_USE_MSBUILD_SERVER=0

java_dir="$root/framework/languages/java"
java_results="$java_dir/zlink-framework-core/build/test-results/integrationTest"
dotnet_tests="$root/framework/languages/dotnet/tests/Zlink.Framework.Locations.Etcd.Tests"
node_dir="$root/framework/languages/node"
run_prefix="inv-$(openssl rand -hex 6)"
languages=(cpp dotnet java node)
writer_tests=0
mutation_tests=0
reader_cells=0
reader_tests=0
reader_accepted=0
reader_rejected=0
reader_skipped=0
reader_failed=0

# Each vector uses a separate namespace. Seed the same fixed clock as the Node fixture.
namespaces() {
    python3 - "$run_prefix" "$@" <<'PYTHON'
import base64, json, os, sys, urllib.request

prefix = sys.argv[1].encode() + b":"
endpoint = os.environ["ZLINK_ETCD_TEST_ENDPOINT"]
def rpc(method, **fields):
    data = json.dumps({k: base64.b64encode(v).decode() for k, v in fields.items()})
    with urllib.request.urlopen(endpoint + "/v3/kv/" + method, data.encode(), timeout=10) as reply:
        if "error" in json.load(reply):
            raise RuntimeError("etcd namespace setup or cleanup failed")

if sys.argv[2] == "clean":
    rpc("deleterange", key=prefix, range_end=prefix[:-1] + b";")
else:
    with open(os.environ["ZLINK_INVENTORY_MATRIX_GOLDEN"]) as source:
        golden = json.load(source)
    for writer in sys.argv[2:]:
        for case in golden["cases"] + golden["rejected"] + [golden["directJoin"]]:
            ns = prefix + writer.encode() + b":" + case["name"].encode()
            rpc("put", key=ns + b"\0c", value=(1700000000000).to_bytes(8, "big"))
PYTHON
}
trap 'namespaces clean' EXIT
namespaces "${languages[@]}"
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
                nice -n 10 "$cpp_test" --gtest_filter='etcd/etcd_aggregate_inventory_matrix_t.*' \
                    --gtest_output="xml:$report"
                ;;
            dotnet)
                nice -n 10 dotnet test "$dotnet_tests" --no-build -c Release -f net10.0 -m:2 \
                    --filter 'FullyQualifiedName~EtcdAggregateInventoryMatrixTests.SharedInventory' \
                    --logger 'console;verbosity=normal' --results-directory "$logs" \
                    --logger "trx;LogFileName=$name.trx" -- RunConfiguration.TreatNoTestsAsError=true
                ;;
            java)
                cd "$java_dir" || exit "$?"
                xml="$java_results/TEST-systems.zlink.framework.runtime.internal.locations.ZLinkAggregateInventoryMatrixTest.xml"
                rm -f -- "$xml" || exit "$?"
                java_status=0
                ZLINK_CI_TEST_PROGRESS=true nice -n 10 bash gradlew --no-daemon --max-workers=4 \
                    :zlink-framework-core:integrationTest --rerun --tests '*ZLinkAggregateInventoryMatrixTest' || java_status=$?
                if [[ -f "$xml" ]]; then cp "$xml" "$report" || exit "$?"; fi
                exit "$java_status"
                ;;
            node)
                cd "$node_dir" || exit "$?"
                node_status=0
                nice -n 10 node --test-reporter=tap test/contract/relocation-aggregate-inventory-matrix.test.js \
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
