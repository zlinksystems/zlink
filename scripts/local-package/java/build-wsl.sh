#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(git -C "$script_dir" rev-parse --show-toplevel)"
python3 "$repo_root/scripts/local-package/sync-version.py" --check >/dev/null
artifact_root="${ZLINK_LOCAL_PACKAGE_ROOT:-$repo_root/.artifacts/wsl}"
core_prefix="${ZLINK_CORE_PACKAGE_PREFIX:-}"

usage() {
  cat <<'EOF'
Usage: build-wsl.sh [--core-prefix ABSOLUTE_DIR]

Publishes systems.zlink:zlink:<bindings/java/VERSION> to the local Maven
repository.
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
core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' "$repo_root/VERSION")"
if [[ -f "$core_prefix/lib/libzlink.dylib" ]]; then
  # bindings/java/build.gradle finds the Core only by its Linux file names, so a macOS Core gets them in a
  # copy of the prefix. A Mac cannot load the Core from this JAR (#794); it needs ZLINK_LIBRARY_PATH.
  staged_prefix="$(mktemp -d)"
  trap 'rm -rf "$staged_prefix"' EXIT
  cp -a "$core_prefix/." "$staged_prefix/"
  for name in libzlink.so libzlink.so.0 "libzlink.so.$core_version"; do
    ln -s libzlink.dylib "$staged_prefix/lib/$name"
  done
  core_prefix="$staged_prefix"
fi
core_prefix="$(readlink -f "$core_prefix")"
binding_version="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' "$repo_root/bindings/java/VERSION")"
manifest="$core_prefix/share/zlink/core-package-provenance.json"
# macOS has no sha256sum.
if command -v sha256sum >/dev/null; then sha256=(sha256sum); else sha256=(shasum -a 256); fi
manifest_sha="$("${sha256[@]}" "$manifest" | awk '{print $1}')"
runtime_sha="$("${sha256[@]}" "$core_prefix/lib/libzlink.so.$core_version" | awk '{print $1}')"
summary="$artifact_root/maven/core-package-summary.json"
mkdir -p "$artifact_root/maven"
cat >"$summary" <<EOF
{
  "version": "$core_version",
  "prefix": "$core_prefix",
  "provenanceSha256": "$manifest_sha",
  "runtime": {"sha256": "$runtime_sha", "soname": "libzlink.so.0"}
}
EOF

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
  ZLINK_CORE_PACKAGE_SUMMARY="$(tr -d '\n' < "$summary")" \
  MAVEN_REPOSITORY_URL="file://$artifact_root/maven" \
    ./gradlew --no-daemon clean publishMavenJavaPublicationToReleaseRepoRepository
)

[[ -f "$artifact_root/maven/systems/zlink/zlink/$binding_version/zlink-$binding_version.jar" ]] || {
  echo "Maven binding package is missing" >&2
  exit 1
}
echo "Java local package: $artifact_root/maven/systems/zlink/zlink/$binding_version"
