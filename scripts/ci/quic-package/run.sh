#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Build an app from released packages only, outside the repository, and exchange a message over
# udp:// with the Core QUIC listener in the same packages.
set -euo pipefail

usage() {
  echo "usage: $0 dotnet <Zlink.nupkg> <Zlink.Stream.Connector.nupkg>" >&2
  echo "       $0 cpp <install prefix>...   (CMAKE_CXX_COMPILER, CMAKE_GENERATOR are honored)" >&2
  exit 2
}
[[ $# -ge 2 ]] || usage
kind=$1
shift
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
# The packages must be enough on their own.
unset LD_LIBRARY_PATH ZLINK_LIBRARY_PATH

case "$kind" in
  dotnet)
    [[ $# == 2 ]] || usage
    package_version() {
      local name
      name=$(basename "$1" .nupkg)
      [[ "$name" == "$2".[0-9]* ]] || { echo "$1 is not a $2 package" >&2; exit 1; }
      printf '%s\n' "${name#"$2".}"
    }
    zlink_version=$(package_version "$1" Zlink)
    connector_version=$(package_version "$2" Zlink.Stream.Connector)
    mkdir "$work/feed" "$work/app"
    cp "$1" "$2" "$work/feed/"
    cp "$here/dotnet/QuicPackageApp.csproj" "$here/dotnet/Program.cs" "$work/app/"
    cat > "$work/app/nuget.config" <<'XML'
<configuration>
  <packageSources>
    <clear />
    <add key="feed" value="../feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="feed"><package pattern="Zlink*" /></packageSource>
    <packageSource key="nuget.org"><package pattern="*" /></packageSource>
  </packageSourceMapping>
</configuration>
XML
    # A private package folder keeps an installed package of the same version out.
    export NUGET_PACKAGES="$work/packages"
    dotnet build "$work/app/QuicPackageApp.csproj" -c Release -o "$work/out" \
      "-p:ZlinkVersion=$zlink_version" "-p:ConnectorVersion=$connector_version"
    timeout 60 dotnet "$work/out/QuicPackageApp.dll"
    ;;
  cpp)
    prefixes=$(IFS=';'; echo "$*")
    cp -R "$here/cpp" "$work/app"
    cmake -S "$work/app" -B "$work/build" -DCMAKE_BUILD_TYPE=Release "-DCMAKE_PREFIX_PATH=$prefixes" \
      ${CMAKE_CXX_COMPILER:+"-DCMAKE_CXX_COMPILER=$CMAKE_CXX_COMPILER"}
    cmake --build "$work/build"
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=localhost \
      -addext 'subjectAltName=DNS:localhost' -keyout "$work/server.key" -out "$work/server.crt" 2>/dev/null
    client=$(ldd "$work/build/quic_package_app" | awk '$1 == "libzlink_quic_client.so" { print $3 }')
    for prefix in "$@"; do
      if [[ -n "$client" && "$(realpath "$client")" == "$(realpath "$prefix")"/* ]]; then
        echo "QUIC client: ${client#"$prefix"/}"
        timeout 60 "$work/build/quic_package_app" "$work/server.crt" "$work/server.key"
        exit
      fi
    done
    echo "the app does not load libzlink_quic_client.so from the packages: ${client:-not linked}" >&2
    exit 1
    ;;
  *) usage ;;
esac
