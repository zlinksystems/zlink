#!/usr/bin/env bash
# Usage: run_publish_tests.sh [Zlink.<version>.nupkg]
# Installs the package in PublishApp, then runs it with dotnet run and from every supported publish layout.
# Given a package, which has to be complete, PublishApp also calls the UDP libraries. Without one, this
# packs the binding with the Core release runtime that ZLINK_LIBRARY_PATH names; the apps run without it.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
PACKAGE="${1:-}"

WORK="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/zlink-dotnet-publish.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT
EXE=
case "$(uname -s)-$(uname -m)" in
  MINGW*|MSYS*) RID=win-x64; EXE=.exe; WORK="$(cygpath -m "$WORK")" ;;
  Darwin-arm64) RID=osx-arm64 ;;
  Linux-aarch64) RID=linux-arm64 ;;
  Linux-x86_64) RID=linux-x64 ;;
  *) echo "unsupported platform: $(uname -sm)" >&2; exit 2 ;;
esac
# The apps print paths without symbolic links; the temporary folder of macOS is behind one.
if [[ "$RID" != win-* ]]; then WORK="$(cd "$WORK" && pwd -P)"; fi
BINDING_VERSION="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' "$REPO_ROOT/bindings/dotnet/VERSION")"

SHAPES=(run portable framework-dependent self-contained single-file single-file-extract)
shape_args() { # <shape> -> ARGS
  case "$1" in
    portable) ARGS=() ;;
    framework-dependent) ARGS=(-r "$RID" --self-contained false) ;;
    self-contained) ARGS=(-r "$RID" --self-contained true) ;;
    single-file) shape_args self-contained; ARGS+=(-p:PublishSingleFile=true) ;;
    single-file-extract) shape_args single-file; ARGS+=(-p:IncludeNativeLibrariesForSelfExtract=true) ;;
  esac
}

# The package cache is private to this run: the package under test has the version of a released one.
# NuGet resolves these relative paths from the folder of this file.
cat > "$WORK/nuget.config" <<'EOF'
<configuration>
  <config><add key="globalPackagesFolder" value="packages" /></config>
  <packageSources>
    <clear />
    <add key="local" value="feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="local"><package pattern="Zlink" /></packageSource>
    <packageSource key="nuget.org"><package pattern="*" /></packageSource>
  </packageSourceMapping>
</configuration>
EOF

mkdir "$WORK/feed"
if [[ -n "$PACKAGE" ]]; then
  cp "$PACKAGE" "$WORK/feed/Zlink.$BINDING_VERSION.nupkg"
  APP_ARGS=(udp); LIBRARIES=3
else
  : "${ZLINK_LIBRARY_PATH:?must name the Core release runtime to pack}"
  NATIVE_ROOT="$(dirname "$ZLINK_LIBRARY_PATH")"
  case "$RID" in
    win-x64)
      NATIVE_ROOT_PROPERTY=ZLinkWindowsX64NativeRoot
      NATIVE_ROOT="$(cygpath -m "$(dirname "$(cygpath -u "$ZLINK_LIBRARY_PATH")")")"
      ;;
    linux-x64) NATIVE_ROOT_PROPERTY=ZLinkLinuxX64NativeRoot ;;
    *) echo "$RID needs a complete package" >&2; exit 2 ;;
  esac
  CORE_VERSION="$(sed -n 's/^LIBZLINK_VERSION=//p' "$REPO_ROOT/VERSION")"
  dotnet pack "$REPO_ROOT/bindings/dotnet/src/Zlink/Zlink.csproj" -c Release -o "$WORK/feed" \
    --disable-build-servers -p:ZLinkCoreSource=local "-p:ZLinkCoreVersion=$CORE_VERSION" \
    "-p:$NATIVE_ROOT_PROPERTY=$NATIVE_ROOT"
  APP_ARGS=(); LIBRARIES=1
fi

run_shape() { # <shape>
  local root="$WORK/$1" extract output loaded library
  local app=("$root/out/PublishApp$EXE")
  cp -r "$SCRIPT_DIR/PublishApp" "$root"
  rm -rf "$root/bin" "$root/obj"
  if [[ "$1" == run ]]; then
    app=(dotnet run --no-build -c Release --project "$root/PublishApp.csproj" --)
    env -u NUGET_PACKAGES dotnet build "$root/PublishApp.csproj" -c Release \
      --disable-build-servers "-p:ZLinkBindingVersion=$BINDING_VERSION"
  else
    shape_args "$1"
    env -u NUGET_PACKAGES dotnet publish "$root/PublishApp.csproj" -c Release -o "$root/out" \
      --disable-build-servers "-p:ZLinkBindingVersion=$BINDING_VERSION" ${ARGS[@]+"${ARGS[@]}"}
    echo "[publish-tests] native files:"
    (cd "$root/out" && find . -name '*zlink*' ! -name 'Systems.Zlink*')
  fi
  # LoadLibrary needs backslashes in the folder the single-file host extracts to.
  extract="$root/extract"
  if [[ "$RID" == win-* ]]; then extract="$(cygpath -w "$extract")"; fi
  mkdir -p "$extract"
  output="$(env -u ZLINK_LIBRARY_PATH -u LD_LIBRARY_PATH -u NUGET_PACKAGES \
    DOTNET_BUNDLE_EXTRACT_BASE_DIR="$extract" "${app[@]}" ${APP_ARGS[@]+"${APP_ARGS[@]}"})"
  output="${output//\\//}"
  output="${output//$'\r'/}"
  echo "$output"
  loaded="$(sed -n 's/^loaded: //p' <<<"$output")"
  [[ "$(grep -c . <<<"$loaded")" == "$LIBRARIES" ]] || { echo "expected $LIBRARIES loaded libraries"; return 1; }
  while IFS= read -r library; do
    [[ "$library" == "$root"/* ]] || { echo "loaded from outside $root: $library"; return 1; }
  done <<<"$loaded"
}

for shape in "${SHAPES[@]}"; do
  while (( $(jobs -rp | wc -l) >= 4 )); do sleep 0.2; done
  ( run_shape "$shape"; echo passed > "$WORK/$shape.status" ) > "$WORK/$shape.log" 2>&1 &
done
wait || true

failed=0
for shape in "${SHAPES[@]}"; do
  echo "RUN,$shape"
  cat "$WORK/$shape.log"
  if [[ -f "$WORK/$shape.status" ]]; then echo "OK,$shape"; else echo "FAIL,$shape"; failed=$((failed + 1)); fi
done
echo "SUMMARY,passed,$(( ${#SHAPES[@]} - failed )),failed,$failed,total,${#SHAPES[@]}"
(( failed == 0 ))
