#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Tests the scripts that name, build and publish the Location server image with a fake docker, whose
# registry is a folder. No network and no container.
set -euo pipefail

SOURCE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
TEST_ROOT=$(mktemp -d)
trap 'rm -rf -- "$TEST_ROOT"' EXIT
SCRIPTS="$SOURCE_ROOT/scripts/location-server"
IMAGE=registry.example/location:1.2.3
DIGEST=sha256:$(printf '%064d' 7)
PASS=0

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    cat "$TEST_ROOT/log" "$TEST_ROOT/stderr" >&2 || true
    exit 1
}
pass() {
    PASS=$((PASS + 1))
    printf 'ok %d - %s\n' "$PASS" "$1"
}

mkdir "$TEST_ROOT/bin" "$TEST_ROOT/images"
cat >"$TEST_ROOT/bin/docker" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
published() { printf '%s/registry/%s' "$FAKE" "${1//[\/:]/_}"; }
case "$1 $2" in
    'buildx imagetools')
        if [[ $3 == create ]]; then
            [[ $4 == --tag ]]
            for source in "${@:6}"; do [[ -f $(published "$source") ]]; done
            echo "create $5 from ${*:6}" >>"$FAKE/log"
            touch "$(published "$5")"
        elif [[ ${FAKE_HIDDEN:-} == always || ( -n ${FAKE_HIDDEN:-} && ! -s $FAKE/log ) ]]; then
            echo 'ERROR: failed to authorize: unexpected status from GET request to https://registry.example/token: 403 Forbidden' >&2
            exit 1
        elif [[ -f $(published "$4") ]]; then
            printf '"%s"' "$FAKE_DIGEST"
        else
            echo "ERROR: ${FAKE_ANSWER:-$4: not found}" >&2
            exit 1
        fi
        ;;
    'load -i') cp "$3" "$FAKE/loaded"; echo 'Loaded image: tested:latest' ;;
    'image inspect') cat "$FAKE/loaded" ;;
    'tag tested:latest') ;;
    push\ *)
        [[ $2 != "${FAKE_REFUSED_PUSH:-}" ]] || { echo 'push refused' >&2; exit 1; }
        echo "push $2 $(cat "$FAKE/loaded")" >>"$FAKE/log"
        touch "$(published "$2")"
        ;;
    save\ *) echo "saved $2" ;;
    *) echo "unexpected: docker $*" >&2; exit 99 ;;
esac
FAKE
chmod +x "$TEST_ROOT/bin/docker"
export PATH="$TEST_ROOT/bin:$PATH" FAKE="$TEST_ROOT" FAKE_DIGEST="$DIGEST"

new_registry() {
    rm -rf "$TEST_ROOT/registry"
    mkdir "$TEST_ROOT/registry"
    : >"$TEST_ROOT/log"
    echo linux/amd64 >"$TEST_ROOT/images/linux-x64.tar.gz"
    echo linux/arm64 >"$TEST_ROOT/images/linux-arm64.tar.gz"
}
# publish EXPECTED_EXIT [VARIABLE=VALUE ...]; the output is in $OUTPUT.
publish() {
    local expected=$1 status=0
    shift
    OUTPUT=$(env "$@" bash "$SCRIPTS/publish-image.sh" "$IMAGE" "$TEST_ROOT/images" 2>"$TEST_ROOT/stderr") || status=$?
    [[ $status == "$expected" ]] || fail "exit $status, expected $expected"
}
expect_log() { [[ $(cat "$TEST_ROOT/log") == "$1" ]] || fail "docker did something else than: $1"; }

PUBLISHED="push $IMAGE-amd64 linux/amd64
push $IMAGE-arm64 linux/arm64
create $IMAGE from $IMAGE-amd64 $IMAGE-arm64"

new_registry
publish 0
expect_log "$PUBLISHED"
[[ $OUTPUT == "$DIGEST" ]] || fail "printed $OUTPUT"
pass 'the version tag is written last, from both tested images, and the digest is printed'

: >"$TEST_ROOT/log"
publish 0
expect_log ''
[[ $OUTPUT == "$DIGEST" ]] || fail "printed $OUTPUT"
pass 'a published version is left as it is'

new_registry
publish 0 FAKE_HIDDEN=until-first-push
expect_log "$PUBLISHED"
pass 'the first image of a package is published'

new_registry
publish 2 FAKE_HIDDEN=always
expect_log "push $IMAGE-amd64 linux/amd64
push $IMAGE-arm64 linux/arm64"
pass 'the version tag is not written while the registry hides the package'

new_registry
touch "$TEST_ROOT/registry/${IMAGE//[\/:]/_}"
publish 2 FAKE_HIDDEN=until-first-push
expect_log "push $IMAGE-amd64 linux/amd64
push $IMAGE-arm64 linux/arm64"
pass 'a published version that the registry hid at first is not written again'

for answer in 'dial tcp: lookup registry.example: no such host' \
    'unexpected status from HEAD request to https://registry.example/v2/: 500 Internal Server Error' \
    'unexpected status from HEAD request to https://registry.example/v2/: 429 Too Many Requests'; do
    new_registry
    publish 2 FAKE_ANSWER="$answer"
    expect_log ''
done
pass 'nothing is pushed when the registry does not say whether the version exists'

new_registry
publish 1 FAKE_REFUSED_PUSH="$IMAGE-arm64"
expect_log "push $IMAGE-amd64 linux/amd64"
: >"$TEST_ROOT/log"
publish 0
expect_log "$PUBLISHED"
pass 'a publication that stopped half way has no version tag and can be repeated'

new_registry
echo linux/amd64 >"$TEST_ROOT/images/linux-arm64.tar.gz"
publish 1
expect_log "push $IMAGE-amd64 linux/amd64"
pass 'an image for another platform is refused'

# The other scripts read the checkout they are in, so they run in a small one.
REPO="$TEST_ROOT/repo"
mkdir -p "$REPO/scripts/location-server" "$REPO/scripts/wire" "$REPO/framework/location-server"
cp "$SCRIPTS/image-name.sh" "$SCRIPTS/image-archive.sh" "$REPO/scripts/location-server/"
echo 'ZLINK_LOCATION_SERVER_VERSION=1.2.3' >"$REPO/framework/location-server/VERSION"
echo 'echo wire >>"$FAKE/log"' >"$REPO/scripts/wire/fetch-wire.sh"
echo 'echo "build $1 version $LOCATION_SERVER_VERSION" >>"$FAKE/log"' >"$REPO/scripts/location-server/image.sh"
NAME=ghcr.io/zlinksystems/zlink-location:1.2.3

: >"$TEST_ROOT/log"
bash "$REPO/scripts/location-server/image-archive.sh" "$TEST_ROOT/out/image.tar.gz"
expect_log "wire
build $NAME version 1.2.3"
[[ $(gzip -dc "$TEST_ROOT/out/image.tar.gz") == "saved $NAME" ]] || fail 'the archive holds another image'
pass 'the archive holds the image of the declared version'

echo 'ZLINK_LOCATION_SERVER_VERSION=dev' >"$REPO/framework/location-server/VERSION"
if bash "$REPO/scripts/location-server/image-name.sh" 2>"$TEST_ROOT/stderr"; then fail 'accepted the version dev'; fi
pass 'a version that is not X.Y.Z is refused'

printf '1..%d\n' "$PASS"
