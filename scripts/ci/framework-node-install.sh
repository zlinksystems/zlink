#!/usr/bin/env bash
# package.json pins @zlink-systems/http-client to a tarball built by the local-package scripts.
if ! compgen -G "../../../.artifacts/node-install/npm/zlink-systems-http-client-*.tgz" >/dev/null; then
  echo "missing .artifacts/node-install/npm/zlink-systems-http-client-*.tgz; build it before npm ci:" >&2
  echo "  scripts/local-package/build-wsl.sh node && scripts/local-package/http-client/build-wsl.sh node" >&2
  exit 1
fi
# The audit request took 30 to 46 seconds; npm ci only prints its result and never fails on it.
npm ci --no-audit --no-fund
