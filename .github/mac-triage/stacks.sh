#!/usr/bin/env bash
# Prints every thread's stack of a running process, or runs a program and prints the stacks when it dies.
#   stacks.sh attach <pid> <out>
#   stacks.sh run <seconds> <out> <program> [args...]
set -uo pipefail

limited() { # seconds, command...
  perl -e 'my $s = shift; my $p = fork; if (!$p) { setpgrp(0, 0); exec @ARGV; exit 127 }
    $SIG{ALRM} = sub { kill "KILL", -$p; }; alarm $s; waitpid $p, 0; exit($? >> 8 || ($? & 127 ? 124 : 0));' "$@"
}

case "$1" in
  attach)
    pid="$2" out="$3"
    limited 120 sudo lldb --batch -p "${pid}" -o "thread backtrace all" -o detach >"${out}" 2>&1
    if [[ "$(grep -c 'frame #' "${out}")" -lt 3 ]]; then
      echo "lldb gave no stacks; using sample" >>"${out}"
      limited 60 sudo sample "${pid}" 1 -mayDie >>"${out}" 2>&1
    fi
    ;;
  run)
    seconds="$2" out="$3"
    shift 3
    # lldb is a system binary, so DYLD_* does not survive its start. It is given back to the program.
    settings=()
    if [[ -n "${TRIAGE_DYLD_LIBRARY_PATH:-}" ]]; then
      settings=(-o "settings set target.env-vars DYLD_LIBRARY_PATH=${TRIAGE_DYLD_LIBRARY_PATH}")
    fi
    limited "${seconds}" lldb --batch ${settings[@]+"${settings[@]}"} \
      -o "process handle SIGPIPE -n false -p true -s false" -o run \
      -k "thread backtrace all" -k "quit 1" -- "$@" >"${out}" 2>&1
    ;;
esac
grep -c 'frame #' "${out}"
