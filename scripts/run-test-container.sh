#!/usr/bin/env bash
# Provision a test store before the readiness or application deadline starts.
set -eu
seconds=$(<"$(dirname "$0")/container-setup-seconds")
status=0
timeout -k 2s "${seconds}s" docker run "$@" || status=$?
case "$status" in
  0) ;;
  124|137) echo "Container run did not finish within $seconds seconds (exit=$status)" >&2 ;;
  *) echo "Container run failed (exit=$status)" >&2 ;;
esac
exit "$status"
