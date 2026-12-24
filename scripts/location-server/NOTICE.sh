#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

out=${1:?output file required}
case $out in /*|[A-Za-z]:/*) ;; *) out="$PWD/$out" ;; esac
root=$(git rev-parse --show-toplevel)
cd "$root/framework/location-server"
export GOTOOLCHAIN=local CGO_ENABLED=0
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

for target in linux/amd64 linux/arm64 windows/amd64 darwin/arm64; do
  IFS=/ read -r os arch <<< "$target"
  GOOS=$os GOARCH=$arch go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}} {{$.Dir}}{{end}}{{end}}' \
    ./cmd/zlink-location >> "$tmp/modules"
done
LC_ALL=C sort -u "$tmp/modules" > "$tmp/sorted"
test -s "$tmp/sorted"

append() {
  printf '\n===== %s =====\n' "$1"
  cat "$2"
  printf '\n'
}

{
  printf 'Third-party notices for zlink-location\n'
  append 'Go standard library / LICENSE' "$(go env GOROOT)/LICENSE"
  append 'Go standard library / PATENTS' "$(go env GOROOT)/PATENTS"
  declare -A visited=() missing=()
  previous=
  shopt -s nullglob
  while read -r module version dir package; do
    [[ -n $module ]] || continue
    if [[ ! -d $dir ]]; then
      printf 'Missing source for %s %s\n' "$module" "$version" >&2
      exit 1
    fi
    # Go prints Windows paths with backslashes.
    dir=${dir//\\//}
    package=${package//\\//}
    if [[ $module != "$previous" ]]; then
      found=false
      previous=$module
    fi
    while [[ $package == "$dir" || $package == "$dir/"* ]]; do
      if [[ -n ${visited[$package]:-} ]]; then break; fi
      visited[$package]=1
      files=("$package"/LICENSE* "$package"/NOTICE* "$package"/PATENTS* "$package"/COPYING*)
      if [[ $package == "$dir" ]]; then files+=("$dir"/COPYRIGHT*); fi
      for file in "${files[@]}"; do
        [[ -f $file ]] || continue
        if [[ ${file##*/} == LICENSE* ]]; then found=true; fi
        append "$module $version / ${file#"$dir"/}" "$file"
      done
      if [[ $package == "$dir" ]]; then break; fi
      package=${package%/*}
    done
    if [[ $found != true ]]; then
      missing[$module]=1
    else
      unset 'missing[$module]'
    fi
  done < "$tmp/sorted"
  if ((${#missing[@]})); then
    printf 'Missing LICENSE for %s\n' "${!missing[@]}" >&2
    exit 1
  fi
} > "$tmp/notices"
cp "$tmp/notices" "$out"
