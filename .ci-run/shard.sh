# shard.sh <n>: a third of the contract tests with the official runner
. $D/lib.sh
cp $D/wf-original.yml ../../../.github/workflows/framework-node.yml   # release-gate.test.js reads it
npm run typecheck > $O/tc 2>&1; echo "typecheck rc=$?"
sed -i "/^run('typecheck'/,/^]);/d;/^run('lint'/,/^]);/d" scripts/run_node_runtime_gate.js
export ZLINK_NODE_RUNTIME_GATE_SKIP_TESTS=$(find test packages/*/test -name '*.test.*js' -not -path '*/node_modules/*' | sort | awk -v n=$1 'NR%3!=n' | paste -sd,)
node scripts/run_node_runtime_gate.js > $O/gate 2>&1; echo "gate rc=$? (2 = only the other shards are left out)"
grep -vE "^-- .*# SKIP" $O/gate | grep -E "^-- (runtime|left)|failed|incomplete" | cut -c1-1500
echo "ok $(grep -cE '^ok ' $O/gate) not ok $(grep -cE '^not ok ' $O/gate) skip $(grep -cE '^ok .*# SKIP' $O/gate)"
grep -E "^ok .*# SKIP" $O/gate | head -30
awk '/^ *not ok /{p=45} p>0{print; p--}' $O/gate | head -1500
