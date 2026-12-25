#!/usr/bin/env bash
# Tests framework/languages/java/scripts/upload-central-bundle.sh with a throwaway key, a fake staging
# repository and a fake curl: a run that does not publish never signs, so without this test the
# signing would run for the first time on the day of a release. No network.

set -euo pipefail

TEST_ROOT=$(mktemp -d /tmp/zlink-central-bundle-test.XXXXXX)
SOURCE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
SCRIPT="$SOURCE_ROOT/framework/languages/java/scripts/upload-central-bundle.sh"
VERSION="$(sed -n 's/^ZLINK_FRAMEWORK_VERSION=//p' "$SOURCE_ROOT/framework/languages/java/VERSION")"
STAGING="$TEST_ROOT/staging"
PASS=0

# Never the user's keyring, not even when the script under test forgets to set its own.
export GNUPGHOME="$TEST_ROOT/caller"

cleanup() {
    local home
    for home in "$TEST_ROOT/key" "$TEST_ROOT/public" "$TEST_ROOT/caller"; do
        GNUPGHOME="$home" gpgconf --kill all >/dev/null 2>&1 || true
    done
    # The agents of a script that did not clean up.
    pkill -f "gpg-agent --homedir $TEST_ROOT/" >/dev/null 2>&1 || true
    rm -rf -- "$TEST_ROOT"
}
trap cleanup EXIT

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

pass() {
    PASS=$((PASS + 1))
    printf 'ok %d - %s\n' "$PASS" "$1"
}

mkdir -p "$TEST_ROOT/bin" "$TEST_ROOT/run"
mkdir -m 700 "$TEST_ROOT/key" "$TEST_ROOT/public" "$TEST_ROOT/caller"

# The key has a signing subkey, which gpg would choose by default and Maven Central would refuse.
PASSPHRASE="passphrase-$RANDOM$RANDOM"
echo 's2k-count 65536' >"$TEST_ROOT/key/gpg-agent.conf" # A quick key derivation, for a quick test.
KEY_GPG=(env GNUPGHOME="$TEST_ROOT/key" gpg --batch --quiet --pinentry-mode loopback --passphrase "$PASSPHRASE")
"${KEY_GPG[@]}" --quick-gen-key 'Release test <release-test@example.invalid>' ed25519 cert,sign never 2>/dev/null
PRIMARY="$("${KEY_GPG[@]}" --list-secret-keys --with-colons 2>/dev/null | awk -F: '$1 == "fpr" && !seen++ { print $10 }')"
"${KEY_GPG[@]}" --quick-add-key "$PRIMARY" ed25519 sign never
KEY="$("${KEY_GPG[@]}" --armor --export-secret-keys "$PRIMARY" | base64 -w0)"
"${KEY_GPG[@]}" --export "$PRIMARY" | GNUPGHOME="$TEST_ROOT/public" gpg --batch --quiet --import

# The component list is the script's own.
mapfile -t COMPONENTS < <(sed -n '/^artifact_ids=(/,/^)/{//!p}' "$SCRIPT" | tr -d ' ')
[[ "${#COMPONENTS[@]}" -gt 0 ]] || fail "no artifact_ids in $SCRIPT"
component_dir() { printf '%s/systems/zlink/%s/%s' "$STAGING" "$1" "$VERSION"; }
# Gradle stages every module, so the staging repository also holds those that are not published.
grep -q '^unpublished_ids=(' "$SCRIPT" || fail "no unpublished_ids in $SCRIPT"
read -ra UNPUBLISHED < <(sed -n 's/^unpublished_ids=(\(.*\))$/\1/p' "$SCRIPT")
for component in "${COMPONENTS[@]}" "${UNPUBLISHED[@]}"; do
    dir="$(component_dir "$component")"
    mkdir -p "$dir"
    for suffix in .jar -sources.jar -javadoc.jar .pom .module; do
        printf '%s%s\n' "$component" "$suffix" >"$dir/$component-$VERSION$suffix"
        # Gradle writes these too; the bundle must carry the script's own.
        for sum in md5 sha1 sha256 sha512; do echo stale >"$dir/$component-$VERSION$suffix.$sum"; done
    done
done

cat >"$TEST_ROOT/bin/curl" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$@" >"$UPLOAD/args"
for arg in "$@"; do
    case "$arg" in bundle=@*) arg="${arg#bundle=@}"; cp "${arg%%;*}" "$UPLOAD/bundle.zip" ;; esac
done
echo fake-deployment
SH
chmod +x "$TEST_ROOT/bin/curl"

# Runs the script with the given environment on top of a valid one, then checks what holds for every
# run, good or bad: nothing is left behind and no secret is printed.
run_script() {
    rm -rf "$TEST_ROOT/upload"
    mkdir "$TEST_ROOT/upload"
    STATUS=0
    env PATH="$TEST_ROOT/bin:$PATH" UPLOAD="$TEST_ROOT/upload" RUNNER_TEMP="$TEST_ROOT/run" \
        MAVEN_CENTRAL_BUNDLE_DIR="$STAGING" MAVEN_CENTRAL_USERNAME=user-secret \
        MAVEN_CENTRAL_PASSWORD=password-secret SIGNING_KEY="$KEY" SIGNING_PASSPHRASE="$PASSPHRASE" \
        "$@" bash "$SCRIPT" >"$TEST_ROOT/output" 2>&1 || STATUS=$?
    [[ -z "$(ls -A "$TEST_ROOT/run")" ]] || fail "left in RUNNER_TEMP: $(ls -A "$TEST_ROOT/run")"
    ! pgrep -f "gpg-agent --homedir $TEST_ROOT/run/" >/dev/null || fail "a gpg-agent is still running"
    [[ -z "$(ls -A "$TEST_ROOT/caller")" ]] || fail "the script used the caller's GNUPGHOME"
    local secret
    for secret in "$PASSPHRASE" "$KEY" "PRIVATE KEY" password-secret \
        "$(printf user-secret:password-secret | base64)"; do
        ! grep -qF -- "$secret" "$TEST_ROOT/output" || fail "the output shows a secret"
    done
}

run_script
[[ "$STATUS" -eq 0 ]] || { cat "$TEST_ROOT/output" >&2; fail "a complete staging repository: exit $STATUS"; }
grep -qxF "Authorization: Bearer $(printf user-secret:password-secret | base64)" "$TEST_ROOT/upload/args" ||
    { grep -q '^Authorization' "$TEST_ROOT/upload/args" && fail "wrong Authorization header"; fail "no upload"; }
mkdir "$TEST_ROOT/bundle"
unzip -q "$TEST_ROOT/upload/bundle.zip" -d "$TEST_ROOT/bundle"
pass 'a complete staging repository is uploaded'

(cd "$STAGING" && find "${COMPONENTS[@]/#/./systems/zlink/}" -type f ! -name '*.md5' ! -name '*.sha*' | sort) \
    >"$TEST_ROOT/artifacts"
while IFS= read -r artifact; do
    printf '%s\n' "$artifact" "$artifact.asc" "$artifact.md5" "$artifact.sha1"
done <"$TEST_ROOT/artifacts" | sort >"$TEST_ROOT/expected"
(cd "$TEST_ROOT/bundle" && find . -type f | sort) | diff "$TEST_ROOT/expected" - ||
    fail "the bundle does not hold each artifact with its signature and checksums"
pass 'the bundle holds each listed artifact with its signature and checksums, and nothing else'

while IFS= read -r artifact; do
    file="$TEST_ROOT/bundle/$artifact"
    cmp -s "$STAGING/$artifact" "$file" || fail "$artifact differs from the staged file"
    # VALIDSIG: field 3 is the key that signed, the last field its primary key.
    signer="$(GNUPGHOME="$TEST_ROOT/public" gpg --batch --status-fd 1 --verify "$file.asc" "$file" 2>/dev/null |
        awk '$2 == "VALIDSIG" { print $3 }')" || fail "$artifact.asc does not verify"
    [[ "$signer" == "$PRIMARY" ]] || fail "$artifact.asc is not signed by the primary key"
    [[ "$(<"$file.md5")" == "$(md5sum <"$file" | cut -d' ' -f1)" ]] || fail "$artifact.md5 is wrong"
    [[ "$(<"$file.sha1")" == "$(sha1sum <"$file" | cut -d' ' -f1)" ]] || fail "$artifact.sha1 is wrong"
done <"$TEST_ROOT/artifacts"
pass 'each signature verifies its own file with the primary key, and each checksum matches'

# usage: refuses <what> <message the script has to print> [NAME=value...]
refuses() {
    local what=$1 message=$2
    shift 2
    run_script "$@"
    [[ "$STATUS" -ne 0 ]] || fail "$what: the script succeeded"
    [[ -z "$(ls -A "$TEST_ROOT/upload")" ]] || fail "$what: something was uploaded"
    grep -qF -- "$message" "$TEST_ROOT/output" || { cat "$TEST_ROOT/output" >&2; fail "$what: no '$message'"; }
    pass "$what: nothing is uploaded"
}

last="${COMPONENTS[-1]}"
for suffix in .jar -sources.jar -javadoc.jar .pom; do
    file="$(component_dir "$last")/$last-$VERSION$suffix"
    mv "$file" "$TEST_ROOT/moved"
    refuses "a component without its $suffix" 'Required Maven artifact is missing'
    mv "$TEST_ROOT/moved" "$file"
done
mv "$(component_dir "$last")" "$TEST_ROOT/moved"
refuses 'a missing component' 'Staged Maven component is missing'
mv "$TEST_ROOT/moved" "$(component_dir "$last")"
mkdir "$STAGING/systems/zlink/zlink-forgotten"
refuses 'a module in neither list' 'in neither artifact_ids nor unpublished_ids: zlink-forgotten'
rmdir "$STAGING/systems/zlink/zlink-forgotten"

for name in MAVEN_CENTRAL_USERNAME MAVEN_CENTRAL_PASSWORD SIGNING_KEY SIGNING_PASSPHRASE; do
    refuses "an empty $name" "Required environment variable is missing: $name" "$name="
done
refuses 'a wrong passphrase' 'Bad passphrase' SIGNING_PASSPHRASE=wrong
refuses 'a SIGNING_KEY that is base64 but not a key' 'no valid OpenPGP data found' "SIGNING_KEY=$(echo text | base64)"
refuses 'a SIGNING_KEY that is not base64' 'invalid input' 'SIGNING_KEY=-----'

printf '1..%d\n' "$PASS"
