#!/usr/bin/env bash
set -euo pipefail

# Hosted images can get 403 from this source; these jobs use Ubuntu archive packages only.
if [[ "${RUNNER_ENVIRONMENT:-}" == github-hosted ]]; then
  { grep -l -r packages.microsoft.com /etc/apt/sources.list.d/ || true; } | xargs -r sudo rm -f
fi
