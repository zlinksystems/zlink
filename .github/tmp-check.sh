#!/bin/bash
# Runs in framework/languages/java. Builds the Location server image and this tree's packages, then runs the Java templates
# the way framework-templates.yml does with source=local.
TEMPLATES="starter board-tables mmo-world-channels"
LOCAL_RUN="starter board-tables mmo-world-channels"   # also run on the host JVM (--local)
INTERRUPT=starter
R=$(git rev-parse --show-toplevel); cd "$R" || exit 8
export TEMPLATE_WORK=$HOME/tpl TEMPLATE_SOURCE=local PACKAGES_DIR=$HOME/tpl-packages
export FRAMEWORK_VERSION=$(sed -n 's/^ZLINK_FRAMEWORK_VERSION=//p' framework/languages/java/VERSION)
mkdir -p "$TEMPLATE_WORK" "$PACKAGES_DIR/maven" .artifacts/go .artifacts/location-dist
image=$(grep -rhoE 'ghcr\.io/zlinksystems/zlink-location:[0-9.]+' framework/languages/java/templates/java --include=docker-compose.yml | sort -u)
[ "$(wc -l <<<"$image")" = 1 ] || { echo "several images: $image"; exit 8; }
( set -e
  export LOCATION_SERVER_VERSION=${image##*:}
  docker run --rm -u "$(id -u):$(id -g)" -v "$R:/src" -w /src -e HOME=/tmp -e GOPATH=/src/.artifacts/go -e GOFLAGS=-modcacherw \
    -e LOCATION_SERVER_VERSION -e LOCATION_DIST=/src/.artifacts/location-dist golang:1.27.5 bash scripts/location-server/build.sh linux-x64
  bash scripts/location-server/image.sh "$image" linux/amd64 .artifacts/location-dist/linux-x64 ) > "$HOME/image.log" 2>&1 \
  || { tail -n 40 "$HOME/image.log"; exit 8; }
docker image inspect -f 'image {{.Id}}' "$image" || exit 8
( set -e
  mkdir -p "$HOME/.gradle/init.d"; cp scripts/ci/gradle/ci-mirror.gradle "$HOME/.gradle/init.d/"
  cd framework/languages/java
  MAVEN_REPOSITORY_URL="file://$PACKAGES_DIR/maven" ./gradlew --no-daemon publish -Pzlink.includeSamples=false ) > "$HOME/publish.log" 2>&1 \
  || { tail -n 60 "$HOME/publish.log"; exit 8; }
# The binding of this tree may not be published, so the copies take it from the same local repository.
cp -Rn "$ZLINK_LOCAL_PACKAGE_ROOT/maven/." "$PACKAGES_DIR/maven/"
ls "$PACKAGES_DIR"/maven/systems/zlink | tr '\n' ' '; echo; echo "packages ready at ${SECONDS}s"
left() { echo "$(docker ps -aq --filter name=my-game | wc -l) containers, $(docker network ls -q --filter name=my-game | wc -l) networks"; }
bad=0
for t in $TEMPLATES; do
  s=$SECONDS; o=$HOME/$t.log
  bash scripts/templates/run-template.sh java "$t" "framework/languages/java/templates/java/$t/my-game" java > "$o" 2>&1; rc=$?
  echo "RESULT $t rc=$rc sec=$((SECONDS-s)) $(cat "$TEMPLATE_WORK/result/java-$t.json" 2>/dev/null) left: $(left)"
  g=$TEMPLATE_WORK/java-$t/my-game
  if [ $rc != 0 ]; then
    bad=1; tail -n 40 "$o" | cut -c1-300
    find "$g/.logs" -name '*-stderr.log' -o -name 'location*.log' | head -n 12 | while read -r f; do echo "--- ${f#"$g"/}"; grep -v 'message_flow' "$f" | tail -n 15 | cut -c1-300; done
  fi
  s=$SECONDS; (cd "$g" && ./gradlew --no-daemon --max-workers=4 test) > "$HOME/$t-test.log" 2>&1; rc=$?
  echo "UNIT $t rc=$rc sec=$((SECONDS-s))"; [ $rc = 0 ] || { bad=1; grep -nE 'error:|FAILED|went wrong' -A4 "$HOME/$t-test.log" | head -n 40; }
  case " $LOCAL_RUN " in *" $t "*)
    s=$SECONDS; (cd "$g" && ./run-e2e.sh --local --no-build) > "$HOME/$t-local.log" 2>&1 < /dev/null; rc=$?
    echo "LOCAL $t rc=$rc sec=$((SECONDS-s)) $(grep -o 'Scenarios: .*' "$HOME/$t-local.log" | tail -n 1) left: $(left)"
    [ $rc = 0 ] || { bad=1; tail -n 40 "$HOME/$t-local.log" | cut -c1-300; } ;;
  esac
done
if [ -n "$INTERRUPT" ]; then
  g=$TEMPLATE_WORK/java-$INTERRUPT/my-game; o=$HOME/interrupt.log
  (cd "$g" && exec setsid ./run-e2e.sh) > "$o" 2>&1 < /dev/null & p=$!
  for _ in $(seq 1 3000); do [ -n "$(docker ps -q --filter name=-location-)" ] && break; kill -0 $p 2>/dev/null || break; sleep 0.1; done
  during=$(left); kill -TERM -- "-$p"; wait $p; echo "INTERRUPTED rc=$? during: $during left: $(left)"
fi
exit $bad
