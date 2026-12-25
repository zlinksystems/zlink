#!/usr/bin/env bash
# Puts the published systems.zlink:zlink binding into a Maven repository directory.
# Usage: java-published-binding.sh <maven repository root>
set -euo pipefail
repository="${1:?usage: java-published-binding.sh <maven repository root>}"
catalog="$(dirname "${BASH_SOURCE[0]}")/../../framework/languages/java/gradle/libs.versions.toml"
version="$(sed -n 's/^zlinkBindings = "\(.*\)"$/\1/p' "${catalog}")"
if ! [[ "${version}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "::error::Invalid zlinkBindings version in libs.versions.toml: ${version:-<missing>}" >&2
  exit 1
fi

module_path="systems/zlink/zlink/${version}"
# Central answers 429 to some hosted runners for as long as they ask, and its mirror gets a new
# version hours later. The GitHub release of the binding has the same files from the start.
maven_sources=(
  "https://repo1.maven.org/maven2/${module_path}"
  "https://maven-central.storage-download.googleapis.com/maven2/${module_path}"
)
github_repository="${GITHUB_REPOSITORY:-zlinksystems/zlink}"
release_tag="java/v${version}"
download="$(mktemp -d)"
trap 'rm -rf "${download}"' EXIT

fail() {
  echo "::error::$*" >&2
  exit 1
}
get() { curl -sSfL --connect-timeout 20 --max-time 120 "$@"; }

fetch_from_maven() {
  local name="$1" source sha1
  for source in "${maven_sources[@]}"; do
    if get -o "${download}/${name}" "${source}/${name}" && sha1="$(get "${source}/${name}.sha1")"; then
      [[ "${sha1}" =~ ^[0-9a-f]{40}$ ]] \
        && echo "${sha1}  ${download}/${name}" | sha1sum --check --status \
        || fail "${name} does not match its published SHA-1"
      return 0
    fi
  done
  return 1
}

# The release names its files zlink-java-<version>*; GitHub reports the SHA-256 of each one.
fetch_from_release() {
  local name="$1" asset="zlink-java-${1#zlink-}" digest
  digest="$(gh api "repos/${github_repository}/releases/tags/${release_tag}" \
    --jq ".assets[] | select(.name == \"${asset}\") | .digest")" || return 1
  [[ "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]] || return 1
  get -o "${download}/${name}" \
    "https://github.com/${github_repository}/releases/download/${release_tag}/${asset}" || return 1
  echo "${digest#sha256:}  ${download}/${name}" | sha256sum --check --status \
    || fail "${asset} does not match the SHA-256 of release ${release_tag}"
}

# A framework release can follow the binding release by minutes, before any source serves every
# file. All files together wait at most 9 times, one minute each.
attempt=1
fetch() {
  local name="$1"
  until fetch_from_maven "${name}" || fetch_from_release "${name}"; do
    if [ "${attempt}" -ge 10 ]; then
      fail "${name} is not available from Maven Central, its mirror or GitHub release ${release_tag}" \
        "after ${attempt} attempts"
    fi
    echo "attempt ${attempt}: ${name} is not available yet; waiting 60s"
    sleep 60
    attempt=$((attempt + 1))
  done
}

fetch "zlink-${version}.pom"
# The POM redirects Gradle to the module metadata, which names the JAR of each variant.
fetch "zlink-${version}.module"
files="$(node -p '
  const { variants } = JSON.parse(require("fs").readFileSync(0, "utf8"));
  const files = variants.flatMap(({ files }) => files);
  [...new Set(files.map(({ url, sha256 }) => `${sha256}  ${url}`))].join("\n")
' <"${download}/zlink-${version}.module")"
while read -r _ name; do
  fetch "${name}"
done <<<"${files}"
(cd "${download}" && sha256sum --check --status <<<"${files}") \
  || fail "a binding file does not match the SHA-256 in zlink-${version}.module"

# Copied only when complete, so a failed run leaves no partial repository for Gradle.
mkdir -p "${repository}/${module_path}"
cp "${download}"/* "${repository}/${module_path}/"
ls -l "${repository}/${module_path}"
