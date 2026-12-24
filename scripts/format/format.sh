#!/usr/bin/env bash
# Formats (or checks) the framework/languages/<lang> source trees used by the guides and runtimes.
# One formatter per language, one pinned version each; the rule the output has to satisfy is in
# doc/principal/dev/source-formatting.ko.md. Build scripts (csproj, kts, CMake) are not formatted.
#
#   scripts/format/format.sh [--check] [cpp|dotnet|java|node ...]
#   scripts/format/format.sh --print-roots-regex   (path regex of every formatted root, for CI filters)
#
# With no language every language runs. --check exits 1 when a file would change and rewrites
# nothing. Tool locations:
#   dotnet  CSharpier, pinned in framework/languages/dotnet/.config/dotnet-tools.json
#   node    Prettier,  pinned in framework/languages/node/package.json (devDependencies)
#   java    google-java-format (--aosp) and ktfmt (--kotlinlang-style), pinned below and fetched
#           from Maven Central into .artifacts/format/ on first use
#   cpp     clang-format, major version pinned below; runs from PATH (WSL/Linux: clang-format-18)
set -euo pipefail

GJF_VERSION=1.36.1
GJF_SHA256=25b400f003089d23cc5320cdaf1a16cabee19b8aa3434d0ff021b3d9f42154b4
KTFMT_VERSION=0.54
KTFMT_SHA256=5e7eb28a0b2006d1cefbc9213bfc73a8191ec2f85d639ec4fc4ec0cd04212e82
CLANG_FORMAT_MAJOR=18

Z=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
CACHE="$Z/.artifacts/format"
CHECK=0
PRINT_ROOTS_REGEX=0
LANGS=()
for arg in "$@"; do
    case "$arg" in
        --check) CHECK=1 ;;
        cpp|dotnet|java|node) LANGS+=("$arg") ;;
        --print-roots-regex) PRINT_ROOTS_REGEX=1 ;;
        -h|--help) sed -n '2,15p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done
((${#LANGS[@]})) || LANGS=(cpp dotnet java node)

die() { echo "format: $*" >&2; exit 1; }

# Every language uses this source selection, so generated and build output exclusions stay in one place.
# Roots are repository-relative; `--print-roots-regex` prints the same list for CI path filters.
ROOT_LANGS=(cpp dotnet java node)
relative_roots() { # <lang>
    local base="framework/languages/$1"
    case "$1" in
        cpp) RELATIVE_ROOTS=(
            "$base/quickstart" "$base/tutorial" "$base/samples"
            "$base/framework" "$base/http-client" "$base/connector"
            "$base/extensions" "$base/cross-language" "$base/tests"
        ) ;;
        dotnet) RELATIVE_ROOTS=(
            "$base/quickstart" "$base/tutorial" "$base/samples"
            "$base/src" "$base/tests" "$base/contract"
            "$base/cross-language" "$base/testapps"
            "framework/languages/engines/Server"
        ) ;;
        java) RELATIVE_ROOTS=("$base/quickstart" "$base/tutorial" "$base/samples" "$base/gradle/test-events" "$base/zlink-*") ;;
        node) RELATIVE_ROOTS=(
            "$base/quickstart" "$base/tutorial" "$base/samples"
            "$base/packages" "$base/test" "$base/cross-language"
        ) ;;
        *) die "unknown source language: $1" ;;
    esac
}

source_roots() { # <lang>
    relative_roots "$1"
    SOURCE_ROOTS=()
    local relative
    for relative in "${RELATIVE_ROOTS[@]}"; do
        # Unquoted on purpose: java's zlink-* expands to its module directories.
        # shellcheck disable=SC2206
        SOURCE_ROOTS+=($Z/$relative)
    done
}

# Prints one extended regex matching every path under a formatted root or this script's folder.
print_roots_regex() {
    local lang relative parts=()
    for lang in "${ROOT_LANGS[@]}"; do
        relative_roots "$lang"
        for relative in "${RELATIVE_ROOTS[@]}"; do
            relative=${relative//./\\.}
            parts+=("${relative//\*/[^/]+}")
        done
    done
    local IFS='|'
    printf '^((%s)/|scripts/format/)\n' "${parts[*]}"
}

source_excludes() {
    SOURCE_EXCLUDES=(
        \( -type d \( -name generated -o -name obj -o -name bin -o -name 'build*' \
            -o -name dist -o -name node_modules -o -name .gradle \) \
            -o -type f \( -name '*.g.cs' -o -name '*.generated.*' -o -name '*_generated.*' \
            -o -name '*.pb.*' -o -name '*_pb.*' -o -name '*.msgpack.*' -o -name '*_msgpack.*' \) \) \
        -prune -o
    )
}

sources() { # <lang> <suffix>...
    local lang=$1; shift
    local names=() sep=()
    for s in "$@"; do names+=("${sep[@]}" -name "$s"); sep=(-o); done
    source_roots "$lang"
    source_excludes
    find "${SOURCE_ROOTS[@]}" "${SOURCE_EXCLUDES[@]}" -type f \( "${names[@]}" \) -print
}

fetch_jar() { # <name> <url> <sha256> -> path
    local name=$1 url=$2 sha256=$3 path="$CACHE/$1" tmp="$CACHE/$1.tmp"
    if [ ! -s "$path" ]; then
        mkdir -p "$CACHE"
        curl -fsSL -o "$tmp" "$url" || { rm -f "$tmp"; echo "format: cannot download $name from $url" >&2; return 1; }
        if ! printf '%s  %s\n' "$sha256" "$tmp" | sha256sum --check --status; then
            rm -f "$tmp"
            echo "format: SHA-256 mismatch for downloaded $name" >&2
            return 1
        fi
        mv "$tmp" "$path"
    elif ! printf '%s  %s\n' "$sha256" "$path" | sha256sum --check --status; then
        echo "format: SHA-256 mismatch for cached $name" >&2
        return 1
    fi
    printf '%s\n' "$path"
}

format_dotnet() {
    local mode=format; ((CHECK)) && mode=check
    local dir="$Z/framework/languages/dotnet"
    local files=()
    mapfile -t files < <(sources dotnet '*.cs')
    ((${#files[@]})) || return 0
    (
        cd "$dir"
        dotnet tool restore >/dev/null
        # csharpier needs about half a second for each argument, so it gets the roots, not the files.
        # framework/languages/.csharpierignore repeats source_excludes; the counts differ when the two do.
        source_roots dotnet
        local output rc=0
        output=$(dotnet csharpier "$mode" --config-path "$dir/.csharpierrc" "${SOURCE_ROOTS[@]}" 2>&1) || rc=1
        printf '%s\n' "$output"
        if ! grep -qE "^(Checked|Formatted) ${#files[@]} files " <<<"$output"; then
            echo "format: csharpier did not cover the ${#files[@]} .NET sources; compare framework/languages/.csharpierignore with source_excludes" >&2
            rc=1
        fi
        exit "$rc"
    )
}

format_node() {
    local dir="$Z/framework/languages/node" prettier
    if [ -x "$dir/node_modules/.bin/prettier" ]; then
        prettier=("$dir/node_modules/.bin/prettier")
    else
        local version
        version=$(node -p "require('$dir/package.json').devDependencies.prettier")
        prettier=(npx --yes "prettier@$version")
    fi
    local mode=--write; ((CHECK)) && mode=--check
    local files=()
    mapfile -t files < <(sources node '*.ts')
    ((${#files[@]})) || return 0
    (cd "$dir" && "${prettier[@]}" "$mode" "${files[@]}")
}

format_java() {
    local gjf ktfmt
    gjf=$(fetch_jar "google-java-format-$GJF_VERSION.jar" \
        "https://repo.maven.apache.org/maven2/com/google/googlejavaformat/google-java-format/$GJF_VERSION/google-java-format-$GJF_VERSION-all-deps.jar" "$GJF_SHA256") || return 1
    ktfmt=$(fetch_jar "ktfmt-$KTFMT_VERSION.jar" \
        "https://repo.maven.apache.org/maven2/com/facebook/ktfmt/$KTFMT_VERSION/ktfmt-$KTFMT_VERSION-jar-with-dependencies.jar" "$KTFMT_SHA256") || return 1
    local gjf_mode=(--replace) ktfmt_mode=()
    if ((CHECK)); then gjf_mode=(--dry-run --set-exit-if-changed); ktfmt_mode=(--dry-run --set-exit-if-changed); fi
    #  Called from an `||` list, so `set -e` is off in here: both runs report explicitly.
    local rc=0
    sources java '*.java' | xargs java -jar "$gjf" --aosp --skip-reflowing-long-strings "${gjf_mode[@]}" || rc=1
    sources java '*.kt' | xargs java -jar "$ktfmt" --kotlinlang-style "${ktfmt_mode[@]}" || rc=1
    return $rc
}

format_cpp() {
    local bin
    for bin in "clang-format-$CLANG_FORMAT_MAJOR" clang-format; do command -v "$bin" >/dev/null && break; bin=; done
    [ -n "$bin" ] || die "clang-format $CLANG_FORMAT_MAJOR not found (WSL/Linux: apt install clang-format-$CLANG_FORMAT_MAJOR)"
    "$bin" --version | grep -q "version $CLANG_FORMAT_MAJOR\." \
        || die "clang-format major $CLANG_FORMAT_MAJOR required, found: $("$bin" --version)"
    local mode=(-i); ((CHECK)) && mode=(--dry-run -Werror)
    sources cpp '*.cpp' '*.hpp' '*.h' | xargs "$bin" "${mode[@]}"
}

if ((PRINT_ROOTS_REGEX)); then print_roots_regex; exit 0; fi

status=0
for lang in "${LANGS[@]}"; do
    echo "== $lang"
    "format_$lang" || { status=1; echo "== $lang: FAILED"; }
done
exit $status
