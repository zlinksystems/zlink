#!/usr/bin/env bash
# README의 내려받기와 설치·빌드·실행·검증 절에서 뽑은 명령을 돌린다. 명령은 README가
# 정의한 그대로여야 하며, 문서에 해당 platform block이 없으면 즉시 실패한다.
# .github/workflows/examples-smoke.yml이 checkout 없는 job에서 쓴다.
#
# 사용: run_readme_step.sh <README 경로> <절 이름> <linux|windows> [each]
#
# each: 블록의 명령 줄을 하나씩 따로 돌린다. 하나가 실패해도 다음 줄로 가고, 줄마다의 결과를
# 표로 남긴 뒤 실패가 있으면 1로 끝난다. 여러 줄에 걸친 명령이 있는 블록에는 쓰지 못한다.
set -euo pipefail

if [ "$#" -lt 3 ] || [ "$#" -gt 4 ] || [ "${4:-each}" != each ]; then
  echo "usage: $0 <README> <section> <linux|windows> [each]" >&2
  exit 2
fi
readme="$1"; section="$2"; platform="$3"; mode="${4:-}"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Without UTF-8 mode, Python on an English Windows runner cannot print a block that has Korean in it.
block="$(PYTHONUTF8=1 python3 "${script_dir}/extract_readme_step.py" "${readme}" "${section}" "${platform}")"

# Runs its argument, README text, and returns its exit code.
run_commands() {
  local commands="$1"
  if [ "${platform}" = "windows" ]; then
    # A "windows"-titled block is PowerShell (the README convention pairs
    # platform=windows with a ```powershell fence); linux blocks are bash.
    # `-Command` reports only the last command, so stop after the first top-level
    # statement that leaves $? false: a cmdlet, a native command, or a script
    # that ends with `exit 1`. $PSNativeCommandUseErrorActionPreference misses
    # the script, and the sample scripts would inherit it and abort on a taskkill
    # or docker failure they allow.
    pwsh -NoProfile -Command "
\$ErrorActionPreference = 'Stop'
\$block = [scriptblock]::Create(@'
${commands}
'@)
\$checked = \$block.Ast.EndBlock.Statements | ForEach-Object {
  \$_.Extent.Text
  'if (-not \$?) { throw \"README block failed at line ' + \$_.Extent.StartLineNumber + '\" }'
}
. ([scriptblock]::Create(\$checked -join [Environment]::NewLine))
"
  else
    # A README run block may leave server/client processes in the background for
    # the following verify step. Give the block its own process group and retain
    # that group id; the workflow's cleanup step can then terminate exactly what
    # this job's README block started without matching process names.
    local pid_file=".readme-step.pgids"
    # The child records its own group id before it runs the block. Reading the
    # group from outside right after the fork is a race: until setsid(2) has
    # taken effect ps still reports this script's group, and retaining that
    # would make the workflow's cleanup step kill the runner itself (exit 143).
    # -e: a block lists several commands, for example one sample per line. Without it only the
    # last one decides the result, and a sample that crashed was reported as success.
    # pipefail: the same for a sample whose output is piped to tee or grep.
    setsid bash -c 'ps -o pgid= -p "$$" | tr -d " " >> "$1"; shift; exec bash -eo pipefail -c "$1"' \
      _ "${pid_file}" "${commands}" &
    wait "$!"
  fi
}

if [ "${mode}" != each ]; then
  echo "README extraction: running the '${section}' (${platform}) block from ${readme} verbatim"
  run_commands "${block}"
  exit
fi

commands=()
while IFS= read -r line; do
  line="${line%$'\r'}"  # Python on Windows ends its lines with CRLF.
  [[ "${line}" =~ ^[[:space:]]*(#|$) ]] && continue
  if [[ "${line}" =~ [\\\`][[:space:]]*$ ]]; then
    echo "::error::'${section}' (${platform}) in ${readme} has a command that continues on the next line: ${line}" >&2
    exit 1
  fi
  commands+=("${line}")
done <<< "${block}"
if [ "${#commands[@]}" -eq 0 ]; then
  echo "::error::'${section}' (${platform}) in ${readme} has no command to run" >&2
  exit 1
fi

echo "README extraction: running the ${#commands[@]} commands of the '${section}' (${platform}) block from ${readme} one by one"
failed=0
table="### ${section} (${platform})"$'\n\n| Command | Result | Seconds |\n|---|---|---:|'
for command in "${commands[@]}"; do
  echo "::group::${command}"
  started="${SECONDS}"
  if run_commands "${command}"; then
    result=ok
  else
    result="**failed (exit $?)**"
    failed=1
  fi
  echo "::endgroup::"
  table+=$'\n'"| \`${command//|/\\|}\` | ${result} | $((SECONDS - started)) |"
done
printf '%s\n' "${table}" | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
exit "${failed}"
