#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(git -C "$script_dir" rev-parse --show-toplevel)"
python3 "$repo_root/scripts/local-package/sync-version.py" --check >/dev/null
artifact_root="${ZLINK_LOCAL_PACKAGE_ROOT:-$repo_root/.artifacts/wsl}"
core_prefix="${ZLINK_CORE_PACKAGE_PREFIX:-}"

usage() {
  cat <<'EOF'
Usage: build-wsl.sh [--core-prefix ABSOLUTE_DIR[:ABSOLUTE_DIR...]]

Publishes systems.zlink:zlink:<bindings/java/VERSION> to the local Maven
repository, with the Core of every given prefix.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --core-prefix) core_prefix="${2:-}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "$core_prefix" = /* ]] || { echo "--core-prefix must be absolute" >&2; exit 2; }
binding_version="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' "$repo_root/bindings/java/VERSION")"
mkdir -p "$artifact_root/maven"
summary="$(python3 "$script_dir/core-summary.py" "$core_prefix")"

# The binding targets JDK 25 (bindings/java/gradle/libs.versions.toml) and Gradle
# toolchain auto-download stays off, so the JDK that runs Gradle must be 25+.
java_bin="${JAVA_HOME:+$JAVA_HOME/bin/}java"
java_major="$("$java_bin" -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -n1)"
if [[ -z "$java_major" || "$java_major" -lt 25 ]]; then
  echo "bindings/java needs JDK 25 or newer to run Gradle; found: $("$java_bin" -version 2>&1 | head -n1). Set JAVA_HOME to a JDK 25 install." >&2
  exit 1
fi

(
  cd "$repo_root/bindings/java"
  ZLINK_CORE_PACKAGE_PREFIX="$core_prefix" \
  ZLINK_CORE_PACKAGE_SUMMARY="$summary" \
  MAVEN_REPOSITORY_URL="file://$artifact_root/maven" \
    ./gradlew --no-daemon clean publishMavenJavaPublicationToReleaseRepoRepository
)

[[ -f "$artifact_root/maven/systems/zlink/zlink/$binding_version/zlink-$binding_version.jar" ]] || {
  echo "Maven binding package is missing" >&2
  exit 1
}
echo "Java local package: $artifact_root/maven/systems/zlink/zlink/$binding_version"
