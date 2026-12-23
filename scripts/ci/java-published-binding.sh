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
# Central answers 429 to some hosted runners for as long as they ask. The mirror gets a new
# version later than Central, so it comes second.
sources=(
  "https://repo1.maven.org/maven2/${module_path}"
  "https://maven-central.storage-download.googleapis.com/maven2/${module_path}"
)
download="$(mktemp -d)"
trap 'rm -rf "${download}"' EXIT

# A framework release can follow the binding release by minutes, before Maven Central
# serves every file. All files together wait at most 44 times, one minute each.
attempt=1
get() { curl -sSfL --connect-timeout 20 --max-time 120 "$@"; }
fetch_once() {
  local name="$1" source
  for source in "${sources[@]}"; do
    if get -o "${download}/${name}" "${source}/${name}" && sha1="$(get "${source}/${name}.sha1")"; then
      return 0
    fi
  done
  return 1
}
fetch() {
  local name="$1" sha1
  until fetch_once "${name}"; do
    if [ "${attempt}" -ge 45 ]; then
      echo "::error::${name} is not available from Maven Central or its mirror after ${attempt} attempts" >&2
      exit 1
    fi
    echo "attempt ${attempt}: ${name} is not available yet; waiting 60s"
    sleep 60
    attempt=$((attempt + 1))
  done
  if ! echo "${sha1}  ${download}/${name}" | sha1sum --check --status; then
    echo "::error::${name} does not match its published SHA-1" >&2
    exit 1
  fi
}

fetch "zlink-${version}.pom"
# The POM redirects Gradle to the module metadata, which names the JAR of each variant.
fetch "zlink-${version}.module"
files="$(node -p '
  const { variants } = JSON.parse(require("fs").readFileSync(0, "utf8"));
  [...new Set(variants.flatMap(({ files }) => files.map(({ url }) => url)))].join("\n")
' <"${download}/zlink-${version}.module")"
for name in ${files}; do
  fetch "${name}"
done

# Copied only when complete, so a failed run leaves no partial repository for Gradle.
mkdir -p "${repository}/${module_path}"
cp "${download}"/* "${repository}/${module_path}/"
ls -l "${repository}/${module_path}"
