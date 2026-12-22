#!/usr/bin/env bash
# Packs the binding, publishes PublishApp from that package in every supported layout, and runs each result.
# ZLINK_LIBRARY_PATH names the Core release runtime to pack; the published apps run without it.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
: "${ZLINK_LIBRARY_PATH:?must name the Core release runtime to pack}"

WORK="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/zlink-dotnet-publish.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT
case "$(uname -s)" in
  MINGW*|MSYS*)
    RID=win-x64; NATIVE_ROOT_PROPERTY=ZLinkWindowsX64NativeRoot; EXE=.exe
    WORK="$(cygpath -m "$WORK")"
    NATIVE_ROOT="$(cygpath -m "$(dirname "$(cygpath -u "$ZLINK_LIBRARY_PATH")")")"
    ;;
  *)
    RID=linux-x64; NATIVE_ROOT_PROPERTY=ZLinkLinuxX64NativeRoot; EXE=
    NATIVE_ROOT="$(dirname "$ZLINK_LIBRARY_PATH")"
    ;;
esac
CORE_VERSION="$(sed -n 's/^LIBZLINK_VERSION=//p' "$REPO_ROOT/VERSION")"
BINDING_VERSION="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' "$REPO_ROOT/bindings/dotnet/VERSION")"

SHAPES=(portable framework-dependent self-contained single-file single-file-extract)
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

dotnet pack "$REPO_ROOT/bindings/dotnet/src/Zlink/Zlink.csproj" -c Release -o "$WORK/feed" \
  --disable-build-servers -p:ZLinkCoreSource=local "-p:ZLinkCoreVersion=$CORE_VERSION" \
  "-p:$NATIVE_ROOT_PROPERTY=$NATIVE_ROOT"

run_shape() { # <shape>
  local root="$WORK/$1" extract loaded
  shape_args "$1"
  cp -r "$SCRIPT_DIR/PublishApp" "$root"
  rm -rf "$root/bin" "$root/obj"
  env -u NUGET_PACKAGES dotnet publish "$root/PublishApp.csproj" -c Release -o "$root/out" \
    --disable-build-servers "-p:ZLinkBindingVersion=$BINDING_VERSION" ${ARGS[@]+"${ARGS[@]}"}
  echo "[publish-tests] native files:"
  (cd "$root/out" && find . -name '*zlink*' ! -name 'Systems.Zlink*')
  # LoadLibrary needs backslashes in the folder the single-file host extracts to.
  extract="$root/extract"
  if [[ "$RID" == win-* ]]; then extract="$(cygpath -w "$extract")"; fi
  mkdir -p "$extract"
  loaded="$(env -u ZLINK_LIBRARY_PATH -u LD_LIBRARY_PATH \
    DOTNET_BUNDLE_EXTRACT_BASE_DIR="$extract" "$root/out/PublishApp$EXE")"
  loaded="${loaded//\\//}"
  loaded="${loaded%$'\r'}"
  echo "[publish-tests] loaded: $loaded"
  [[ "$loaded" == "$root"/* ]]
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
