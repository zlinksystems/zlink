#!/bin/bash
# Kotlin templates against the packages and the Location server image of this commit.
# Runs in framework/languages/java. Change TEMPLATES to split the work over several runners.
TEMPLATES="starter board-tables mmo-world-channels fps-entry-lobby fps-http-lobby match-entry-lobby match-http-lobby mmo-megaserver mmo-seamless morpg-channel-town morpg-fields-instances morpg-lobby-instances"
# These also run on the host, where Compose starts the Location server.
LOCAL_TEMPLATES=" starter board-tables mmo-world-channels fps-http-lobby "
VERSION=0.37.0
cd "$(git rev-parse --show-toplevel)" || exit 8
ROOT=$PWD; T=$ROOT/framework/languages/java/templates; LOG=$RUNNER_TEMP/tpl; mkdir -p "$LOG"

# 1. Image. docker-compose.yml of the first template names it; all templates must name the same one.
tag=$(sed -n 's/.*&location-image //p' "$T/kotlin/starter/my-game/docker-compose.yml")
[ "$(grep -rhoE 'ghcr\.io/zlinksystems/zlink-location:[0-9.]+' "$T"/kotlin/*/my-game | sort | uniq -c | awk '{print $1, $2}')" = "12 $tag" ] || { echo "templates name different images"; exit 8; }
mkdir -p .artifacts/go .artifacts/location-dist
export LOCATION_SERVER_VERSION=${tag##*:}
{ docker run --rm -u "$(id -u):$(id -g)" -v "$ROOT:/src" -w /src -e HOME=/tmp -e GOPATH=/src/.artifacts/go -e GOFLAGS=-modcacherw \
    -e LOCATION_SERVER_VERSION -e LOCATION_DIST=/src/.artifacts/location-dist golang:1.27.5 bash scripts/location-server/build.sh linux-x64 &&
  bash scripts/location-server/image.sh "$tag" linux/amd64 .artifacts/location-dist/linux-x64; } > "$LOG/image.log" 2>&1 || { tail -n 40 "$LOG/image.log"; exit 8; }
docker image inspect -f "image $tag {{.Id}}" "$tag" || exit 8

# 2. Framework packages of this commit under a version that no registry has.
# An older sync-version.py does not know the image version key of TEMPLATE_VERSIONS.
grep -q LOCATION_SERVER scripts/local-package/sync-version.py || sed -i '/LOCATION_SERVER/d' "$T/TEMPLATE_VERSIONS"
for f in framework/languages/*/VERSION; do echo "ZLINK_FRAMEWORK_VERSION=$VERSION" > "$f"; done
{ python3 scripts/local-package/sync-version.py --write --local-packages && python3 scripts/local-package/sync-version.py --check; } > "$LOG/sync.log" 2>&1 || { tail -n 20 "$LOG/sync.log"; exit 5; }
export PACKAGES_DIR=$ROOT/dist/template-packages FRAMEWORK_VERSION=$VERSION TEMPLATE_SOURCE=local TEMPLATE_WORK=$RUNNER_TEMP/tpl-work
mkdir -p "$PACKAGES_DIR/maven" "$HOME/.gradle/init.d"; cp scripts/ci/gradle/ci-mirror.gradle "$HOME/.gradle/init.d/"
( cd framework/languages/java && MAVEN_REPOSITORY_URL="file://$PACKAGES_DIR/maven" ./gradlew --no-daemon --max-workers=4 publish -Pzlink.includeSamples=false ) > "$LOG/publish.log" 2>&1 || { tail -n 40 "$LOG/publish.log"; exit 5; }
# The copies take the binding of this commit too, not the published one with the same version.
cp -Rn "$ZLINK_LOCAL_PACKAGE_ROOT/maven/." "$PACKAGES_DIR/maven/" || exit 5
ls "$PACKAGES_DIR/maven/systems/zlink" | tr '\n' ' '; echo

# 3. Templates: host build, Docker e2e, and for some the host e2e.
left() { docker ps -aq | wc -l; }
show() { grep -nE '^e: |error:|Exception|✗|FAILED|not ready|failed:' "$1" | head -n 25; tail -n 30 "$1" | cut -c1-300; }
bad=0
for t in $TEMPLATES; do
  s=$SECONDS; game=$TEMPLATE_WORK/kotlin-$t/my-game; host=-
  timeout -k 30 1500 bash scripts/templates/run-template.sh kotlin "$t" "framework/languages/java/templates/kotlin/$t/my-game" java > "$LOG/$t.log" 2>&1; rc=$?
  containers=$(left)
  if [ $rc = 0 ] && [[ $LOCAL_TEMPLATES == *" $t "* ]]; then
    ( cd "$game" && timeout -k 30 900 ./run-e2e.sh --local --no-build ) > "$LOG/$t-host.log" 2>&1 < /dev/null; host=$?
  fi
  # The e2e build of these leaves their unit tests out.
  case $t in fps-entry-lobby|fps-http-lobby|mmo-megaserver)
    ( cd "$game" && ./gradlew --no-daemon --max-workers=4 test ) > "$LOG/$t-test.log" 2>&1; unit=$?
    echo "UNIT $t rc=$unit"; [ $unit = 0 ] || { bad=1; grep -nE '^e: |FAILED|went wrong' -A4 "$LOG/$t-test.log" | head -n 40; } ;;
  esac
  servers=$(find "$game/.logs" -name 'location*.log' 2>/dev/null | wc -l)
  echo "RESULT $t rc=$rc host=$host sec=$((SECONDS-s)) $(tail -n 1 "$LOG/$t.log") servers=$servers left=$containers/$(left) networks=$(docker network ls -q --filter name=my-game | wc -l)"
  if [ $rc != 0 ]; then
    bad=1; show "$LOG/$t.log"
    find "$game/.logs" -name '*-stderr.log' -size +0 2>/dev/null | head -n 8 | while read -r f; do echo "--- ${f#"$game"/}"; grep -nE 'Exception|Caused by|ERROR' "$f" | head -n 8; done
    for f in "$game"/.logs/docker-*/build.log; do [ -f "$f" ] && grep -nE '^#.*(e: |error|FAILED)' "$f" | head -n 15; done
  fi
  [ "$host" = - ] || [ "$host" = 0 ] || { bad=1; echo "--- host"; show "$LOG/$t-host.log"; }
  docker image prune -f > /dev/null 2>&1; df -h --output=avail / | tail -n 1
done

# 4. A run that is stopped while its Location server is up must remove the server too.
game=$TEMPLATE_WORK/kotlin-starter/my-game
if [ -d "$game" ]; then
  ( cd "$game" && exec setsid ./run-e2e.sh ) > "$LOG/interrupt.log" 2>&1 < /dev/null & p=$!
  during=
  for _ in $(seq 1 3000); do
    during=$(docker ps -q --filter label=my-game.e2e --filter name=-location-)
    [ -n "$during" ] && break; kill -0 $p 2>/dev/null || break; sleep 0.1
  done
  kill -TERM -- "-$p" 2>/dev/null; wait $p; rc=$?
  after=$(docker ps -aq --filter name=my-game | wc -l)
  echo "INTERRUPT rc=$rc server_seen=$([ -n "$during" ] && echo yes || echo no) left=$after networks=$(docker network ls -q --filter name=my-game | wc -l)"
  [ -n "$during" ] && [ "$after" = 0 ] || { bad=1; tail -n 20 "$LOG/interrupt.log"; }
fi
exit $bad
