#!/usr/bin/env bash
# Serialized framework gate on the current core/build-dev + local packages: 7 samples per language,
# node npm test (incl. M6A), all JVM test source sets, dotnet sample-regression + unit tests.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh" || exit $?
cd "$Z" || exit
check_playwright || exit $?
require_quiet || exit 2
unset ZLINK_LIBRARY_PATH; : > "$LOGS/results.txt"
export ZLINK_TEST_FULL=1  # a release gate runs every written repetition
# Formatting first: it is the cheapest step and the guides excerpt these sources as they are
# (doc/principal/dev/source-formatting.ko.md).
run format-check . bash scripts/format/format.sh --check
# One sample per invocation. A batch runner let a stalled sample hold the
# whole language's run and made interference between samples indistinguishable
# from a defect in any one of them (#405).
SAMPLES="Bingo DeliveryDispatch GameQuest ShoppingMall SupportChat TicTacToe ZoneWorld"
for s in $SAMPLES; do
  TMPDIR=/dev/shm/zlink-tmp-gate run "cpp-sample-$s" framework/languages/cpp bash "samples/$s/run_sample.sh"
done
for s in $SAMPLES; do
  TMPDIR=/dev/shm/zlink-tmp-java run "java-sample-$s" framework/languages/java bash "samples/java/$s/run_sample.sh"
  TMPDIR=/dev/shm/zlink-tmp-java run "kotlin-sample-$s" framework/languages/java bash "samples/kotlin/$s/run_sample.sh"
done
# run_sample.sh runs a sample without compiling its tests; the examples mirror builds them (#1971).
TMPDIR=/dev/shm/zlink-tmp-java run jvm-sample-tests framework/languages/java ./gradlew --no-daemon -p samples test
# Node names its TypeScript samples with a .Ts suffix; ZoneWorld has none.
for s in $SAMPLES; do
  d="$s.Ts"; [ -d "framework/languages/node/samples/$d" ] || d="$s"
  TMPDIR=/dev/shm/zlink-tmp-node run "node-sample-$s" framework/languages/node bash "samples/$d/run_sample.sh"
done
for s in $SAMPLES; do
  ( dotnet_env; run "dotnet-sample-$s" framework/languages/dotnet bash "samples/$s/run_sample.sh" )
done
( dotnet_env; run dotnet-zoneworld-2 framework/languages/dotnet bash samples/ZoneWorld/run_sample.sh )
TMPDIR=/dev/shm/zlink-tmp-node run node-npmtest framework/languages/node npm test
TMPDIR=/dev/shm/zlink-tmp-node run node-context-contract framework/languages/node npm run verify:context-contract
run node-unity-bundle-check . git diff --quiet -- framework/languages/unity
TMPDIR=/dev/shm/zlink-tmp-node run node-sample-tests framework/languages/node npm run test:samples
# Node npm test builds the connector dist consumed by JavaNodeStreamInteropTest;
# its standalone Gradle test task also declares that build prerequisite.
redis-cli -h 127.0.0.1 -p 6379 ping | grep -qx PONG || { echo "Redis is required for JVM location tests" >&2; exit 1; }
ZLINK_REDIS_TEST_ENDPOINT=127.0.0.1:6379 TMPDIR=/dev/shm/zlink-tmp-java run java-tests framework/languages/java ./gradlew --no-daemon test contractTest fakeBackendTest integrationTest sampleTest consumerTest --continue
( dotnet_env; run dotnet-sampleregression framework/languages/dotnet dotnet test tests/Zlink.Framework.SampleRegressionTests )
( dotnet_env; run dotnet-unit-main framework/languages/dotnet dotnet test tests/Zlink.Framework.UnitTests --filter 'FullyQualifiedName!~CanonicalActorJoinIngressReplyTests' --blame-hang --blame-hang-timeout 10m )
( dotnet_env; run dotnet-unit-join framework/languages/dotnet dotnet test tests/Zlink.Framework.UnitTests --filter 'FullyQualifiedName~CanonicalActorJoinIngressReplyTests' --blame-hang --blame-hang-timeout 10m )
# Build-only: the with-grpc benches (5 languages) must keep compiling against the current runtime (bench plan S6).
( export ZLINK_CORE_PACKAGE_PREFIX="${ZLINK_GATE_CORE_PREFIX:-$Z/core/build-dev}" ZLINK_LOCAL_PACKAGE_ROOT="$Z/.artifacts/wsl"; run bench-build framework/bench/grpc bash build_all.sh )
echo "GATE_DONE $TAG"
finish_gate gate.done
