# Tests that failed for reasons of the runner: the same tests on the source before the change
. $D/lib.sh; build
one test/contract/release-gate.test.js
node scripts/verify_node_abi_matrix.js 2>&1 | tail -15
