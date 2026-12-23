#!/usr/bin/env bash
# framework-java-samples.sh [test]: compiles the samples and their tests; "test" also runs those tests.
./gradlew --no-daemon --max-workers=2 -p samples classes testClasses "$@"
