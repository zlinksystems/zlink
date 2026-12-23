#!/usr/bin/env bash
./gradlew --no-daemon --max-workers=2 -p samples classes testClasses
