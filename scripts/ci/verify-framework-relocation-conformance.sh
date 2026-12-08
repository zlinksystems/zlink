#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# The inventory reads wire golden files (framework/runtime/wire), which are fetched, not committed.
bash "$script_dir/../wire/fetch-wire.sh"
node "$script_dir/../run-framework-relocation-conformance.mjs" --list
