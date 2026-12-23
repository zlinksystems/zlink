#!/usr/bin/env bash
set -euo pipefail

# Signs the staged Maven publications, zips them and uploads the zip to the Central Portal.
# The signing key is needed only here, so the job that builds the publications never holds it.
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
java_root="$(cd "$script_dir/.." && pwd)"
version="$(sed -n 's/^ZLINK_FRAMEWORK_VERSION=//p' "$java_root/VERSION" | head -n1)"
staging_dir="${MAVEN_CENTRAL_BUNDLE_DIR:-$java_root/build/central-staging}"

if [[ -z "$version" ]]; then
  echo "framework version is missing from $java_root/VERSION" >&2
  exit 1
fi
if [[ ! -d "$staging_dir" ]]; then
  echo "Central staging repository is missing: $staging_dir" >&2
  exit 1
fi
for secret_name in MAVEN_CENTRAL_USERNAME MAVEN_CENTRAL_PASSWORD SIGNING_KEY SIGNING_PASSPHRASE; do
  if [[ -z "${!secret_name:-}" ]]; then
    echo "Required environment variable is missing: $secret_name" >&2
    exit 1
  fi
done

work_dir="$(mktemp -d "${RUNNER_TEMP:-/tmp}/zlink-framework-java-central.XXXXXX")"
bundle_path="$work_dir/zlink-framework-java-$version-central-bundle.zip"
# A keyring of its own: neither the key nor the agent outlives this script.
export GNUPGHOME="$work_dir/gnupg"
mkdir -m 700 "$GNUPGHOME"
# The agent derives the key from the passphrase again for every signature. A high count protects
# nothing here, where the passphrase is next to the key, and costs up to half a second per file.
echo 's2k-count 65536' >"$GNUPGHOME/gpg-agent.conf"
trap 'gpgconf --kill all || true; rm -rf -- "$work_dir"' EXIT

# Gradle stages every module. Those in unpublished_ids stay out of the bundle; one in neither list
# is refused here and by release-check.sh, so a new module cannot be forgotten.
unpublished_ids=(zlink-framework-locations-postgresql)
artifact_ids=(
  zlink-framework-binding-internal
  zlink-framework-codec-msgpack
  zlink-framework-codec-protobuf
  zlink-framework-core
  zlink-framework-json-internal
  zlink-framework-kotlin
  zlink-framework-locations-etcd
  zlink-framework-locations-redis
  zlink-framework-provider-abstractions
  zlink-framework-spring-boot-starter
  zlink-framework-testkit
  zlink-http-client
  zlink-http-client-kotlin
  zlink-stream-connector
)

for staged_dir in "$staging_dir"/systems/zlink/*/; do
  staged_id="$(basename "$staged_dir")"
  if [[ " ${artifact_ids[*]} ${unpublished_ids[*]} " != *" $staged_id "* ]]; then
    echo "Staged Maven module is in neither artifact_ids nor unpublished_ids: $staged_id" >&2
    exit 1
  fi
done

for artifact_id in "${artifact_ids[@]}"; do
  source_dir="$staging_dir/systems/zlink/$artifact_id/$version"
  target_dir="$work_dir/systems/zlink/$artifact_id/$version"
  if [[ ! -d "$source_dir" ]]; then
    echo "Staged Maven component is missing: systems.zlink:$artifact_id:$version" >&2
    exit 1
  fi
  mkdir -p "$target_dir"
  cp -a "$source_dir/." "$target_dir/"
  find "$target_dir" -type f \( \
    -name '*.md5' -o -name '*.sha1' -o \
    -name '*.sha256' -o -name '*.sha512' \) -delete

  for suffix in .jar -sources.jar -javadoc.jar .pom; do
    artifact="$target_dir/$artifact_id-$version$suffix"
    if [[ ! -f "$artifact" ]]; then
      echo "Required Maven artifact is missing: $artifact" >&2
      exit 1
    fi
  done
done

base64 --decode <<<"$SIGNING_KEY" | gpg --batch --quiet --import
# Maven Central verifies against the primary key; "!" keeps gpg from choosing a signing subkey.
signing_key_id="$(gpg --batch --list-secret-keys --with-colons |
  awk -F: '$1 == "fpr" && !seen++ { print $10 }')!"

# sort reads the whole list before the loop adds files next to the artifacts.
while IFS= read -r -d '' artifact; do
  gpg --batch --quiet --armor --detach-sign --local-user "$signing_key_id" \
    --pinentry-mode loopback --passphrase-fd 0 "$artifact" <<<"$SIGNING_PASSPHRASE"
  md5sum "$artifact" | awk '{print $1}' >"$artifact.md5"
  sha1sum "$artifact" | awk '{print $1}' >"$artifact.sha1"
done < <(find "$work_dir/systems" -type f -print0 | sort -z)

(
  cd "$work_dir"
  zip -q -r "$bundle_path" systems
)

authorization="$(printf '%s:%s' \
  "$MAVEN_CENTRAL_USERNAME" "$MAVEN_CENTRAL_PASSWORD" \
  | base64 | tr -d '\n')"
deployment_id="$(curl --fail-with-body --silent --show-error \
  --request POST \
  --header "Authorization: Bearer $authorization" \
  --form "bundle=@$bundle_path;type=application/octet-stream" \
  "https://central.sonatype.com/api/v1/publisher/upload?name=zlink-framework-java-$version&publishingType=AUTOMATIC")"
unset authorization

echo "Central Portal deployment created (AUTOMATIC): $deployment_id"
