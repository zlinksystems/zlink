#!/usr/bin/env bash
# 임시 도구다. main에 합치지 않는다. framework-kind6-cross-language.yml(이 가지의 내용)만 부른다.
#
#   stages.sh list                 돌릴 stage의 목록을 run_cross_language_smoke.sh에서 뽑는다
#   stages.sh run <결과 폴더>      목록을 차례로 돌린다. 하나가 실패해도 다음으로 간다
#   stages.sh summary <결과 폴더>  결과를 Markdown 표로 찍는다. 실패했거나 덜 돌았으면 1로 끝난다
#
# 목록의 사본을 두지 않는다. 스크립트 자신의 분기 코드에서 stage 함수만 이름 찍기로 바꿔 돌려,
# 선택 이름마다 어떤 stage 함수를 어떤 인자로 부르는지 받아 온다. 빌드 없이 된다.
#
# list의 열(탭): 방법, 이름, 기본 실행(all)에 드는가, 방법에 넘기는 값
#   selector  환경 변수(;로 나눔)로 stage를 골라 부른다. 칸이 많은 stage는 칸마다 한 줄이다
#   call      선택 이름이 없다. 기본 실행이 부르는 함수 하나만 부른다
#   node      Node 쪽 언어 사이 시험(npm run verify:cross-language)
#   skip      따로 돌리지 않는다
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cross="${repo}/framework/languages/cpp/cross-language"
smoke="${cross}/run_cross_language_smoke.sh"
conformance="${repo}/framework/runtime/conformance"
dispatch='case "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" in'
scratch=""
derived=""
trap 'rm -rf "${scratch}" "${derived}"' EXIT

# 함수 정의까지만 남긴 스크립트. 자기 폴더를 기준으로 다른 파일을 찾으므로 같은 폴더에 둔다.
prelude() { awk -v stop="${dispatch}" '$0 == stop { found = 1; exit } { print } END { exit !found }' "${smoke}"; }
new_derived() { rm -f "${derived}"; derived="$(mktemp "${cross}/.xlang-probe.XXXXXX.sh")"; }

selectors() {
  # 분기 앞에서 바로 다른 스크립트로 넘어가는 이름
  sed -nE 's/^if \[\[ "\$\{ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all\}" == "([^"]+)" \]\]; then$/early \1/p' "${smoke}"
  awk -v start="${dispatch}" '$0 == start { on = 1; next } on && $0 == "esac" { exit } on' "${smoke}" \
    | sed -E ':join; /\\$/ { N; s/\\\n *//; b join }' \
    | sed -nE 's/^  ([a-z0-9*|-]+)\)$/\1/p' | tr '|' '\n' | sed -E '/^\*$/d; s/^/case /'
}

list() {
  scratch="$(mktemp -d)"
  mkdir "${scratch}/bin"
  install -m 0755 /dev/null "${scratch}/bin/zlink_cpp_cross_language_host"
  new_derived
  {
    prelude
    cat <<'STUB'
print_instead() { local name; for name in "$@"; do eval "${name}() { echo \"${name}\${*:+ \$*}\" >&3; }"; done; }
print_instead run_quarantine_guard $(compgen -A function stage_)
source() { print_instead $(sed -nE 's/^(stage_[a-z_]+)\(\).*/\1/p' "$1"); }
STUB
    awk -v start="${dispatch}" '$0 == start { on = 1 } on' "${smoke}"
  } >"${derived}"
  python3 - "${smoke}" "${derived}" "${conformance}" "${scratch}/bin" <(selectors) <<'PYTHON'
from concurrent.futures import ThreadPoolExecutor
import json, os, pathlib, re, subprocess, sys

smoke, derived, conformance, bin_dir, selectors = sys.argv[1:]


def load(name):
    return json.loads((pathlib.Path(conformance) / name).read_text(encoding="utf-8"))


def text(name):
    return pathlib.Path(smoke).with_name(name).read_text(encoding="utf-8")


fixture = load("actor-join-sealed-remote-v1.json")
# 한 번에 다 돌리면 stage 하나의 시간 제한을 넘는 stage. 두 stage가 이미 받는 환경 변수로 칸마다 나눈다.
cells = {
    "actor-destroy": ("ZLINK_CPP_CROSS_ACTOR_DESTROY_CELL", list(load("actor-destroy-v1.json")["crossLanguageCells"])),
    "login-admission-queue": ("ZLINK_LOGIN_QUEUE_CELLS", re.search(
        r"<<'MATRIX'\n(.+?)\nMATRIX", text("login_admission_queue.sh"), re.S)[1].splitlines()),
}
early, names, blocked = [], [], {}
for line in pathlib.Path(selectors).read_text().splitlines():
    kind, name = line.split(" ", 1)
    if kind == "early":
        early.append(name)
    elif name == "actor-join-sealed-remote-*-*":
        for sender in fixture["senderLanguages"]:
            for owner, status in fixture["ownerLanguages"].items():
                cell = f"actor-join-sealed-remote-{sender}-{owner}"
                names.append(cell)
                if status != "enabled":
                    blocked[cell] = f"fixture가 막아 둔 칸: {status}"
    elif "*" in name:
        sys.exit(f"unknown wildcard selector: {name}")
    else:
        names.append(name)


def calls(name):
    env = {**os.environ, "ZLINK_CPP_CROSS_LANGUAGE_STAGE": name, "ZLINK_CPP_BUILD_DIR": bin_dir}
    read, write = os.pipe()
    process = subprocess.Popen(["bash", "-c", 'exec 3>&"$1" && exec bash "$2"', "probe", str(write), derived],
                               env=env, pass_fds=(write,), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    os.close(write)
    with os.fdopen(read) as stream:
        found = stream.read().splitlines()
    error = process.communicate()[1]
    if process.returncode or not found:
        sys.exit(f"cannot resolve selector {name} (exit {process.returncode}): {error}")
    return found


with ThreadPoolExecutor(4) as pool:
    plan = dict(zip(names, pool.map(calls, names)))
default = plan.pop("all")
covered, kept = set(), set()
for name in sorted(plan, key=lambda item: len(plan[item])):  # 작은 것부터. 묶음은 새로 더하는 것이 있을 때만 돈다
    if not covered.issuperset(plan[name]):
        kept.add(name)
        covered.update(plan[name])

reached = {call.split()[0] for found in (default, *plan.values()) for call in found}
script = text(pathlib.Path(smoke).name)
sources = [script, *map(text, re.findall(r'source "\$\{SCRIPT_DIR\}/([\w.]+)"', script))]
defined = {name for source in sources for name in re.findall(r"^(stage_\w+)\(\)", source, re.M)}
if defined != reached - {"run_quarantine_guard"}:
    sys.exit(f"stage functions and selectors disagree: {sorted(defined ^ (reached - {'run_quarantine_guard'}))}")

rows = [("call", call.split()[0].removeprefix("stage_"), "yes", call) for call in default if call not in covered]
select = "ZLINK_CPP_CROSS_LANGUAGE_STAGE={}".format
rows += [("selector", name, "no", select(name)) for name in early]
for name, found in plan.items():
    in_default = "yes" if set(found) <= set(default) else "no"
    if name in blocked:
        rows.append(("skip", name, in_default, blocked[name]))
    elif name in cells:
        variable, values = cells.pop(name)
        rows += [("selector", f"{name}-{re.sub('[ :]', '-', value)}", in_default, f"{select(name)};{variable}={value}")
                 for value in values]
    elif name in kept:
        rows.append(("selector", name, in_default, select(name)))
    else:
        rows.append(("skip", name, in_default, f"묶음: {len(found)}개가 모두 다른 이름으로 돈다"))
if cells:
    sys.exit(f"no selector for {sorted(cells)}")
rows.append(("node", "node-smoke", "no", "npm run verify:cross-language"))
for row in rows:
    print("\t".join(row))
PYTHON
}

# 표에 넣을 한 줄. 오류로 보이는 마지막 줄, 없으면 마지막 줄.
last_error() {
  local line
  line="$(grep -vE '^(runDir=|[[:space:]]*$)' "$1" | grep -iE 'error|fail|timed out|missing|unexpected|exception|unknown' | tail -n 1)" \
    || line="$(grep -vE '^(runDir=|[[:space:]]*$)' "$1" | tail -n 1)" || line="출력 없음"
  line="$(printf '%s' "${line}" | tr -d '\000-\010\013-\037' | tr '\t' ' ')"
  printf '%s' "${line:0:200}"
}

run() {
  local out="$1" limit="${XLANG_STAGE_SECONDS:-600}" budget="${XLANG_BUDGET_SECONDS:-17400}"
  local mode name in_default detail log tmp began seconds rc pid reason index=0 started=${SECONDS}
  mkdir -p "${out}/logs"
  : >"${out}/results.tsv"
  list | awk -F'\t' -v want="^(${XLANG_ONLY})$" '$2 ~ want' >"${out}/plan.tsv"
  while IFS=$'\t' read -r -u 9 mode name in_default detail; do
    if [[ "${mode}" == skip ]]; then
      printf '%s\t건너뜀\t0\t%s\n' "${name}" "${detail}" >>"${out}/results.tsv"
      continue
    fi
    if ((SECONDS - started >= budget)); then
      echo "::error::실행에 쓸 시간 ${budget}초를 다 써서 ${name}부터는 돌리지 않는다"
      break
    fi
    index=$((index + 1))
    log="${out}/logs/${name}.log"
    # 짧아야 한다. .NET이 이 폴더에 만드는 Unix socket의 경로는 108자를 넘지 못한다.
    tmp="/tmp/xl/${index}"
    rm -rf "${tmp}"
    mkdir -p "${tmp}"
    local -a command selection
    case "${mode}" in
      selector)
        IFS=';' read -r -a selection <<<"${detail}"
        command=(env "${selection[@]}" bash "${smoke}")
        ;;
      node) command=(npm --prefix "${repo}/framework/languages/node" run verify:cross-language) ;;
      call)
        new_derived
        { prelude; printf '%s\n' "${detail}"; } >"${derived}"
        command=(env -u ZLINK_CPP_CROSS_LANGUAGE_STAGE bash "${derived}")
        ;;
      *) echo "unknown mode ${mode}" >&2; return 1 ;;
    esac
    began=${SECONDS}
    rc=0
    # timeout이 자기 process group을 만들므로, 끝난 뒤 남은 역할 프로세스를 그 group으로 정리한다.
    TMPDIR="${tmp}" ZLINK_CPP_CROSS_KEEP_RUN_DIR=1 \
      timeout -k 30 "${limit}" "${command[@]}" >"${log}" 2>&1 </dev/null 9<&- &
    pid=$!
    wait "${pid}" || rc=$?
    kill -KILL -- "-${pid}" 2>/dev/null || true
    seconds=$((SECONDS - began))
    if ((rc == 0)); then
      printf '%s\t통과\t%s\t\n' "${name}" "${seconds}" >>"${out}/results.tsv"
      echo "통과 ${name} ${seconds}초"
      grep -rh '^probe-' "${tmp}" || true
      rm -rf "${tmp}"
      continue
    fi
    reason="$(last_error "${log}")"
    if ((rc == 124 || rc == 137)); then reason="제한 ${limit}초를 넘김. ${reason}"; fi
    printf '%s\t실패\t%s\t%s\n' "${name}" "${seconds}" "${reason}" >>"${out}/results.tsv"
    echo "실패 ${name} ${seconds}초 (exit ${rc})"
    echo "::group::${name} 로그 끝 60줄"
    tail -n 60 "${log}"
    echo "::endgroup::"
    grep -rh '^probe-' "${tmp}" || true
    mv "${tmp}" "${out}/logs/${name}.run"  # 역할마다의 로그
  done 9<"${out}/plan.tsv"
}

summary() {
  python3 - "$1" <<'PYTHON'
import os, pathlib, sys

out = pathlib.Path(sys.argv[1])


def rows(file):
    path = out / file
    return [line.split("\t") for line in path.read_text(encoding="utf-8").splitlines()] if path.is_file() else []


def cell(text):
    return text.replace("|", "\\|").replace("<", "&lt;")


def minutes(value):
    return f"{int(value) // 60}분 {int(value) % 60}초" if value else "기록 없음"


results = {name: (result, int(seconds), reason) for name, result, seconds, reason in rows("results.tsv")}
counts = dict.fromkeys(("통과", "실패", "건너뜀", "안 돎"), 0)
total = default = 0
print("## 언어 사이 시험\n\n| stage | 기본 실행 | 결과 | 초 | 까닭 |\n|---|---|---|---:|---|")
for mode, name, in_default, _ in rows("plan.tsv"):
    result, seconds, reason = results.get(name, ("안 돎", 0, "앞에서 멈췄다"))
    counts[result] += 1
    total += seconds
    default += seconds if in_default == "yes" else 0
    ran = result in ("통과", "실패")
    print(f"| {name} | {'예' if in_default == 'yes' else ''} | {result} | {seconds if ran else ''} | {cell(reason)} |")
print("\n| 합계 | 값 |\n|---|---|")
print(f"| 결과 | {', '.join(f'{name} {count}' for name, count in counts.items())} |")
print(f"| 빌드 job(C++) | {minutes(os.environ.get('XLANG_BUILD_SECONDS'))}, 그중 Framework C++ {minutes(os.environ.get('XLANG_CPP_SECONDS'))} |")
print(f"| 실행 job의 준비(Java, .NET, Node) | {minutes(os.environ.get('XLANG_PREPARE_SECONDS'))} |")
print(f"| stage 실행 | {minutes(str(total))}, 그중 기본 실행에 드는 것 {minutes(str(default))} |")
print("\n기본 실행은 stage를 고르지 않고 스크립트를 부를 때 도는 것이다.")
if counts["통과"] + counts["실패"] == 0:
    sys.exit("돌린 stage가 없다")
if counts["안 돎"] or counts["실패"]:
    sys.exit(f"실패 {counts['실패']}, 안 돎 {counts['안 돎']}")
PYTHON
}

case "${1:-}:$#" in
  list:1) list ;;
  run:2) run "$2" ;;
  summary:2) summary "$2" ;;
  *) echo "Usage: $0 list | run <dir> | summary <dir>" >&2; exit 2 ;;
esac
