#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

bash scripts/ci/apt-drop-microsoft-source.sh
sudo apt-get -o DPkg::Lock::Timeout=600 update
sudo apt-get -o DPkg::Lock::Timeout=600 install -y --no-install-recommends \
  build-essential cmake ninja-build git pkg-config curl openssl libssl-dev bison flex time
