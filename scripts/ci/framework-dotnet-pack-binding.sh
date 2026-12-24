#!/usr/bin/env bash
set -eo pipefail
binding_version=$(sed -n 's/^ZLINK_BINDING_VERSION=//p' bindings/dotnet/VERSION)
core_version=$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)
test -n "${binding_version}" || { echo "::error::binding version is missing" >&2; exit 1; }
test -n "${core_version}" || { echo "::error::Core version is missing" >&2; exit 1; }
package_root="${RUNNER_TEMP}/zlink-dotnet-binding"
mkdir -p "${package_root}"
# Test the package that the release depends on: the published one.
curl -sSfL -o "${package_root}/Zlink.${binding_version}.nupkg" \
  "https://api.nuget.org/v3-flatcontainer/zlink/${binding_version}/zlink.${binding_version}.nupkg"
test -s "${package_root}/Zlink.${binding_version}.nupkg" || {
  echo "::error::binding package was not created" >&2
  exit 1
}
artifact_name="zlink-dotnet-binding-${binding_version}"
echo "binding_version=${binding_version}" >> "${GITHUB_OUTPUT}"
echo "artifact_name=${artifact_name}" >> "${GITHUB_OUTPUT}"
