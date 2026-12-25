#!/bin/bash
bash ../../../scripts/ci/framework-java-samples.sh test --continue 2>&1 | grep -E "error:|^e: |What went wrong|FAILED|BUILD|tests completed|symbol:|location:" | head -n 80; echo samples=${PIPESTATUS[0]}
./gradlew --no-daemon --max-workers=3 -Pzlink.includeSamples=false :zlink-framework-testkit:contractTest 2>&1 | tail -n 60; echo contract=${PIPESTATUS[0]}
for t in runner-common-test.sh gamequest-owner-loss-test.sh zoneworld-rid-observation-test.sh; do bash samples/$t > /tmp/jls-$t.log 2>&1; echo "$t=$?"; grep -v '^ok ' /tmp/jls-$t.log | tail -n 15; rm -f /tmp/jls-$t.log; done
docker run --rm --name jls-rg -v "$PWD/../../..:/src:ro" -w /src/framework/languages/java alpine:3.22 sh -c 'apk add -q bash ripgrep git >/dev/null && bash validate_sample_e2e_configuration_policy.sh'; echo policy=$?
