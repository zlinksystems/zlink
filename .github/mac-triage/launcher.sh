#!/usr/bin/env bash
# Compiler launcher. Two product files each get their own copy of libc++ with its own switch. Every
# other file is compiled exactly as before, so the compiler cache still matches.
args=("$@")
copy=""
case " $* " in
  *"/serial_execution_queue.cpp "*) copy=queue ;;
  *"/state_lane.cpp "*) copy=lane ;;
esac
if [[ -n "${copy}" ]]; then
  for i in "${!args[@]}"; do
    if [[ "${args[$i]}" == "${LIBCXX_COPY}" ]]; then args[$i]="${LIBCXX_COPY}-${copy}"; fi
  done
fi
exec ccache "${args[@]}"
