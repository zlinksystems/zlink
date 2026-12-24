#!/usr/bin/env bash
# check_jvm_packages.sh <built example directory> <maven repository>: fails unless every ZLink Framework jar the
# installed applications carry is, byte for byte, a file of the repository. A run that publishes takes the binding
# (systems.zlink:zlink) from Maven Central, so it is compared only when the repository has it.
# .github/workflows/examples-smoke.yml runs it in the jobs without a checkout.
set -euo pipefail
ours=0
others=0
while IFS= read -r -d '' jar; do
  name="$(basename "${jar}")"
  [[ "${name}" =~ ^zlink-[0-9] && ! -d "$2/systems/zlink/zlink" ]] && continue
  package="$(find "$2" -name "${name}" -print -quit)"
  if [[ -n "${package}" ]] && cmp -s "${jar}" "${package}"; then
    ours=$((ours + 1))
  else
    others=$((others + 1))
    echo "::error::${jar} is not a package of this run"
  fi
done < <(find "$1" -path '*/lib/zlink-*.jar' -print0)
echo "$1: ${ours} jars are packages of this run, ${others} are not"
[[ "${ours}" -gt 0 && "${others}" -eq 0 ]]
