#!/usr/bin/env bash
# To distinguish client send gaps from server delay, compare loop_start_delay_us and state_submit_monotonic_us in the client CSV.
# A large loop_start_delay_us or a stale state_submit_monotonic_us identifies a gap in client state submissions.
# If submissions stay regular while server state_age_us rises, investigate server processing or packet delivery.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BUILD="${BUILD:-$ROOT/build-load}"
JOB="${JOB:-/tmp/zlink-udp-load}"
RUN_LOAD="${RUN_LOAD:-1}"
RUN_AGE="${RUN_AGE:-0}"
ONLY_PHASE="${ONLY_PHASE:-all}"
ulimit -n 32768
mkdir -p "$JOB/logs" "$JOB/csv"
ACTIVE_PIDS=()
cleanup() {
    local pid
    for pid in "${ACTIVE_PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
    for pid in "${ACTIVE_PIDS[@]}"; do wait "$pid" 2>/dev/null || true; done
}
forget_pid() {
    local target="$1" pid kept=()
    for pid in "${ACTIVE_PIDS[@]}"; do [[ "$pid" == "$target" ]] || kept+=("$pid"); done
    ACTIVE_PIDS=("${kept[@]}")
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
host_activity() {
    python3 - <<'PYACT'
import os, time, re
def sample():
    out={}
    for name in os.listdir('/proc'):
        if not name.isdigit(): continue
        try:
            s=open(f'/proc/{name}/stat').read(); tail=s[s.rfind(')')+2:].split()
            out[int(name)]=(s[ s.find('(')+1:s.rfind(')') ],int(tail[11])+int(tail[12]),tail[0])
        except (OSError,ValueError,IndexError): pass
    return out
a=sample(); started=time.monotonic(); time.sleep(1); b=sample(); duration=time.monotonic()-started; hz=os.sysconf('SC_CLK_TCK'); hot=cc=ct=clients=servers=builds=0
for pid,(comm,ticks,state) in b.items():
    if comm=='cc1plus': cc+=1
    if comm=='udp_load_client': clients+=1
    try: cmd=open(f'/proc/{pid}/cmdline','rb').read().replace(b'\0',b' ').decode(errors='ignore')
    except OSError: cmd=''
    if (comm=='ctest' or 'testhost.dll' in cmd or 'run_cross.py' in cmd or
        ('gradle-wrapper.jar' in cmd and re.search(r':[^ ]+:(test|integrationTest|contractTest)',cmd)) or
        'surefirebooter' in cmd): ct+=1
    if cmd.split(' ',1)[0].rsplit('/',1)[-1]=='zlink_udp_server': servers+=1
    old=a.get(pid)
    cpu_pct=0 if not old else (ticks-old[1])*100/hz/duration
    if comm=='cc1plus' or 'tsc -b' in cmd or re.search(r'(^|/)(cmake --build|ninja|make|javac|cargo build|mvn .*compile|gradle .*build)( |$)|dotnet build|npm (ci|install|pack|run (build|compile))|pnpm (install|build)|yarn (install|build)',cmd):
        if cpu_pct>=1 or state in ('R','D'): builds+=1
    if pid in (os.getpid(),os.getppid()): continue
    if cpu_pct>=20: hot+=1
print(cc,ct,hot,clients,servers,builds)
PYACT
}
prebuild_waits=0
while :; do
    read -r active_comp active_test active_hot active_clients active_servers active_builds <<<"$(host_activity)"
    ((active_comp==0 && active_test==0 && active_clients==0 && active_servers==0 && active_builds==0 && active_hot<=3)) && break
    if ((prebuild_waits>=360)); then echo "PREBUILD_HOST_NOT_CLEAN_TIMEOUT cc1plus=$active_comp ctest=$active_test build_processes=$active_builds load_clients=$active_clients udp_servers=$active_servers" >&2; exit 8; fi
    echo "WAIT_PREBUILD cc1plus=$active_comp ctest=$active_test build_processes=$active_builds hot_external_processes=$active_hot load_clients=$active_clients udp_servers=$active_servers $(date -Is)" >&2
    sleep 20; ((prebuild_waits+=1))
done
cmake -S "$ROOT" -B "$BUILD" -DCMAKE_BUILD_TYPE=Release -DZLINK_UDP_CRYPTO=sodium
cmake --build "$BUILD" -j8

readonly PROTOCOL=0x11223344556677
readonly KEY=0000000000000000000000000000000000000000000000000000000000000000
LISTENER_CAPACITY="$(awk '$1 == "const" && $2 == "int" && $3 == "MaxClients" && $4 == "=" && $5 ~ /^[1-9][0-9]*;$/ {
    sub(/;$/, "", $5); print $5
}' "$ROOT/external/yojimbo/include/yojimbo_constants.h")"
if [[ ! "$LISTENER_CAPACITY" =~ ^[1-9][0-9]*$ ]]; then
    echo "could not read UDP listener capacity from yojimbo_constants.h" >&2
    exit 2
fi
readonly LISTENER_CAPACITY
readonly CPU_COUNT="$(nproc)"
readonly PROC_TICKS="$(getconf CLK_TCK)"
mapfile -t AVAILABLE_CPUS < <(python3 - <<'PYCPU'
import os
for cpu in sorted(os.sched_getaffinity(0)): print(cpu)
PYCPU
)
GENERATOR_PROCESSES="${GENERATOR_PROCESSES:-8}"
SERVER_PROCESSES_N="${SERVER_PROCESSES_N:-8}"

make_ports() {
    local base="$1" count="$2"; local result=(); local i
    for ((i=0; i<count; ++i)); do result+=("127.0.0.1:$((base+i))"); done
    local IFS=,
    echo "${result[*]}"
}

host_state() {
    local label="$1" path="$2"
    {
        echo "label=$label timestamp=$(date -Is)"
        uptime
        printf 'cc1plus='; ps -eo comm | awk '$1=="cc1plus"{n++} END{print n+0}'
        printf 'ctest='; ps -eo comm | awk '$1=="ctest"{n++} END{print n+0}'
        printf 'build_processes='; ps -eo args | awk '/(^|[[:space:]])(cc1plus|ninja|make|javac|tsc -b|cargo build)([[:space:]]|$)|dotnet build|cmake --build/ && !/awk/ {n++} END{print n+0}'
        printf 'load_clients='; ps -eo comm | awk '$1=="udp_load_client"{n++} END{print n+0}'
    printf 'udp_servers='; ps -eo args | awk '$1 ~ /(^|\/)zlink_udp_server$/ {n++} END{print n+0}'
        ps -eo pid,comm,pcpu,args --sort=-pcpu | head -20
        awk '/MemAvailable:/ {print}' /proc/meminfo
        grep '^Udp:' /proc/net/snmp
        ss -u -a -n -m 2>/dev/null | head -240
    } >"$path"
}

sample_processes() {
    local label="$1" output="$2" server_count="$3" sampler_cpu="$4"; shift 4
    taskset -c "$sampler_cpu" python3 - "$label" "$output" "$CPU_COUNT" "$PROC_TICKS" "$server_count" "$@" <<'PY'
import csv, os, sys, time, subprocess
label, path = sys.argv[1:3]
cpus, ticks, server_count = int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
pids = [int(x) for x in sys.argv[6:]]
def cpu_ticks(pid):
    try:
        s = open(f"/proc/{pid}/stat").read(); tail = s[s.rfind(')')+2:].split()
        return int(tail[11]) + int(tail[12])
    except (OSError, ValueError, IndexError): return None
def rss_kib(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith('VmRSS:'): return int(line.split()[1])
    except OSError: pass
    return 0
def count(name):
    n=0
    for x in os.listdir('/proc'):
        if not x.isdigit(): continue
        try: n += os.path.basename(open(f'/proc/{x}/cmdline','rb').read().split(b'\0',1)[0].decode(errors='ignore'))==name
        except OSError: pass
    return n
def all_process_ticks():
    result={}
    for x in os.listdir('/proc'):
        if not x.isdigit(): continue
        try:
            stat=open(f'/proc/{x}/stat').read(); comm=open(f'/proc/{x}/comm').read().strip()
            tail=stat[stat.rfind(')')+2:].split(); result[int(x)]=(comm,int(tail[11])+int(tail[12]))
        except (OSError,ValueError,IndexError): pass
    return result
def udp_stats(pid):
    try:
        inodes=set()
        for fd in os.listdir(f'/proc/{pid}/fd'):
            target=os.readlink(f'/proc/{pid}/fd/{fd}')
            if target.startswith('socket:['): inodes.add(target[8:-1])
        drops=rxq=sockets=0
        for table in ('/proc/net/udp','/proc/net/udp6'):
            try: lines=open(table).read().splitlines()[1:]
            except OSError: continue
            for line in lines:
                cols=line.split()
                if len(cols)>12 and cols[9] in inodes:
                    sockets+=1; rxq+=int(cols[4].split(':')[1],16); drops+=int(cols[12])
        return sockets,rxq,drops
    except OSError: return 0,0,0
with open(path, 'w', newline='') as f:
    w=csv.writer(f); w.writerow(['phase','elapsed_s','monotonic_s','pid','role','cpu_pct_one_core','cpu_pct_machine','rss_kib','memavailable_kib','load1','cc1plus','ctest','udp_load_client','udp_sockets','udp_rx_queue_bytes','udp_socket_drops','udp_server_processes','other_hot_processes','build_processes','cpu'])
    prev={p:cpu_ticks(p) for p in pids}; all_prev=all_process_ticks(); last=time.monotonic(); start=last
    while any(os.path.exists(f'/proc/{p}') for p in pids):
        time.sleep(1); now=time.monotonic(); dt=now-last
        try: mem=int(next(x.split()[1] for x in open('/proc/meminfo') if x.startswith('MemAvailable:')))
        except (OSError, StopIteration, ValueError): mem=0
        try: load=float(open('/proc/loadavg').read().split()[0])
        except (OSError, ValueError): load=0
        cc=count('cc1plus'); ct=count('ctest'); lc=count('udp_load_client'); us=count('zlink_udp_server')
        all_now=all_process_ticks(); builds=0
        for q,(name,ticks_now) in all_now.items():
            try: cmd=open(f'/proc/{q}/cmdline','rb').read().replace(b'\0',b' ').decode(errors='ignore')
            except OSError: cmd=''
            old=all_prev.get(q)
            cpu_pct=0 if not old or now<=last else (ticks_now-old[1])/ticks/(now-last)*100
            try: state=open(f'/proc/{q}/stat').read().split(') ',1)[1][0]
            except (OSError,IndexError): state=''
            if (name=='cc1plus' or any(token in cmd for token in ('cmake --build','ninja','make ','javac','tsc -b','cargo build','dotnet build','mvn ','npm ci','npm install','npm pack','npm run build','npm run compile','pnpm build','pnpm install','yarn build','yarn install','gradle '))) and (cpu_pct>=1 or state in ('R','D')): builds+=1
        hot=0
        for q,(name,ticks_now) in all_now.items():
            if q in pids or q in (os.getpid(),os.getppid()): continue
            old=all_prev.get(q)
            if old and now>last and (ticks_now-old[1])/ticks/(now-last)*100>=20: hot+=1
        for idx,p in enumerate(pids):
            cur=cpu_ticks(p)
            if cur is None: continue
            old=prev.get(p); cpu=0 if old is None or dt<=0 else max(0,(cur-old)/ticks/dt*100)
            role=f'server{idx+1}' if idx < server_count else f'client{idx-server_count+1}'
            sockets,rxq,drops=udp_stats(p) if idx < server_count else (0,0,0)
            try: assigned_cpu=int(open(f'/proc/{p}/status').read().split('Cpus_allowed_list:')[1].splitlines()[0].strip().split(',')[0].split('-')[0])
            except (OSError,IndexError,ValueError): assigned_cpu=-1
            w.writerow([label,round(now-start,3),round(now,9),p,role,round(cpu,3),round(cpu/cpus,3),rss_kib(p),mem,load,cc,ct,lc,sockets,rxq,drops,us,hot,builds,assigned_cpu])
        f.flush(); prev={p:cpu_ticks(p) for p in pids}; all_prev=all_now; last=now
PY
}

wait_for_clean_host() {
    local comp tests hot active_clients active_servers builds counts waits=0
    while :; do
        counts="$(host_activity)"
        read -r comp tests hot active_clients active_servers builds <<<"$counts"
        if ((comp==0 && tests==0 && active_clients==0 && active_servers==0 && builds==0 && hot<=3)); then return 0; fi
        if ((waits>=360)); then echo "HOST_NOT_CLEAN_TIMEOUT cc1plus=$comp ctest=$tests build_processes=$builds hot_external_processes=$hot load_clients=$active_clients udp_servers=$active_servers" | tee -a "$JOB/logs/wait-host.log"; return 8; fi
        echo "WAIT_HOST_BUILD_TEST cc1plus=$comp ctest=$tests build_processes=$builds hot_external_processes=$hot load_clients=$active_clients udp_servers=$active_servers $(date -Is)" | tee -a "$JOB/logs/wait-host.log"
        sleep 20; ((waits+=1))
    done
}

run_phase_once() {
    local clients="$1" processes="$2" base="$3" label="$4" attempt="$5"
    local suffix="${label}-attempt${attempt}"
    local object_count=$(((clients+LISTENER_CAPACITY-1)/LISTENER_CAPACITY))
    # Each server process needs a listener even when fewer listeners can hold the clients.
    if ((object_count < processes)); then object_count="$processes"; fi
    local all_ports; all_ports="$(make_ports "$base" "$object_count")"
    local -a ports=(); IFS=, read -r -a ports <<< "$all_ports"
    local -a server_pids=() client_pids=() local_ports=()
    local index=0 p port_count
    local generator_cpu_count=$(( ${#AVAILABLE_CPUS[@]} - processes - 1 ))
    host_state "${suffix}-before" "$JOB/logs/state-${suffix}-before.log"
    for ((p=0; p<processes; ++p)); do
        port_count=$(((object_count-p+processes-1)/processes)); local_ports=()
        for ((; index<object_count && ${#local_ports[@]}<port_count; ++index)); do local_ports+=("${ports[index]#*:}"); done
        if ((${#local_ports[@]}==0)); then break; fi
        local joined; local saved_ifs="$IFS"; IFS=,; joined="${local_ports[*]}"; IFS="$saved_ifs"
        ZLINK_UDP_SERVER_METRICS="$JOB/csv/server-${suffix}-${p}.csv" taskset -c "${AVAILABLE_CPUS[p]}" \
            "$BUILD/zlink_udp_server" "$joined" "$PROTOCOL" "$KEY" 60 >"$JOB/logs/server-${suffix}-${p}.log" 2>&1 & server_pids+=("$!")
        ACTIVE_PIDS+=("${server_pids[-1]}")
    done
    sleep 2
    for p in "${server_pids[@]}"; do
        local state; state="$(ps -o stat= -p "$p" 2>/dev/null || true)"
        if [[ -z "$state" || "$state" == Z* ]]; then
            echo "server failed to start pid=$p phase=$suffix" >&2
            for q in "${server_pids[@]}"; do kill -INT "$q" 2>/dev/null || true; done
            for q in "${server_pids[@]}"; do wait "$q" 2>/dev/null || true; done
            for q in "${server_pids[@]}"; do forget_pid "$q"; done
            return 2
        fi
    done
    local port_arg; port_arg="$(IFS=,; echo "${ports[*]}")"
    local base_per=$((clients/GENERATOR_PROCESSES)) extra=$((clients%GENERATOR_PROCESSES)) g n
    for ((g=0;g<GENERATOR_PROCESSES;++g)); do
        n=$base_per; ((g<extra)) && ((n+=1))
        ((n==0)) && continue
        local client_index_base=$((g*base_per + (g<extra ? g : extra)))
        taskset -c "${AVAILABLE_CPUS[$((processes + g % generator_cpu_count))]}" "$BUILD/udp_load_client" --ports "$port_arg" --clients "$n" --client-id-base "$((100000+client_index_base))" \
            --duration 80 --ramp-seconds 20 --idle-percent 70 --hz20-percent 20 --hz60-percent 10 --unreliable-bytes 64 --reliable-bytes 256 --reliable-ms 1000 \
            --csv "$JOB/csv/client-${suffix}-${g}.csv" >"$JOB/logs/client-${suffix}-${g}.log" 2>&1 & client_pids+=("$!"); ACTIVE_PIDS+=("${client_pids[-1]}")
    done
    sample_processes "$suffix" "$JOB/csv/process-${suffix}.csv" "${#server_pids[@]}" "${AVAILABLE_CPUS[$((${#AVAILABLE_CPUS[@]}-1))]}" "${server_pids[@]}" "${client_pids[@]}" & local sampler_pid=$!; ACTIVE_PIDS+=("$sampler_pid")
    local stopped=0
    while :; do
        local alive=0; for p in "${client_pids[@]}"; do kill -0 "$p" 2>/dev/null && ((alive+=1)); done
        ((alive==0)) && break
        for p in "${server_pids[@]}"; do local ps_state; ps_state="$(ps -o stat= -p "$p" 2>/dev/null || true)"; if [[ -z "$ps_state" || "$ps_state" == Z* ]]; then echo "server exited during measurement pid=$p phase=$suffix" >&2; return 11; fi; done
        if (( $(awk '/MemAvailable:/ {print $2}' /proc/meminfo) < 6291456 )); then
            stopped=1; for p in "${client_pids[@]}"; do kill -INT "$p" 2>/dev/null || true; done; break
        fi
        sleep 1
    done
    local client_status=0
    for p in "${client_pids[@]}"; do wait "$p" || client_status=$?; forget_pid "$p"; done
    local client_end; client_end="$(python3 -c 'import time; print(f"{time.monotonic():.9f}")')"
    kill -INT "${server_pids[@]}" 2>/dev/null || true
    local server_status=0
    for p in "${server_pids[@]}"; do wait "$p" || server_status=$?; forget_pid "$p"; done
    wait "$sampler_pid" || true; forget_pid "$sampler_pid"
    host_state "${suffix}-after" "$JOB/logs/state-${suffix}-after.log"
    if ((stopped)); then echo "STOPPED_MEMAVAILABLE_BELOW_6G phase=$suffix" | tee -a "$JOB/logs/stop-$suffix.log"; fi
    if ! python3 "$ROOT/tests/load/summarize.py" "$JOB" "$suffix" "$label" "$clients" "$client_end"; then
        echo "AGGREGATION_OR_TARGET_FAILED phase=$suffix" >&2
        return 12
    fi
    local overlap high_cpu
    overlap="$(python3 - "$JOB/csv/process-${suffix}.csv" "$JOB/csv/client-${suffix}-*.csv" "$clients" "$client_end" "$GENERATOR_PROCESSES" "$processes" <<'PYOVERLAP'
import csv,glob,sys
path,pattern,expected,end,generators,servers=sys.argv[1:]
end=float(end); expected=int(expected); generators=int(generators); servers=int(servers)
rows=list(csv.DictReader(open(path)))
groups=[list(csv.DictReader(open(p))) for p in sorted(glob.glob(pattern))]
starts=[max(float(group[i]['monotonic_s']) for group in groups) for i in range(min(map(len,groups)))
        if sum(int(float(group[i]['clients'])) for group in groups)==expected and sum(int(float(group[i]['connected'])) for group in groups)==expected]
if not starts: print(1); raise SystemExit
start=min(starts)
print(sum(1 for r in rows if start<=float(r['monotonic_s'])<end and (int(r['cc1plus'])>0 or int(r['ctest'])>0 or int(r['udp_load_client'])>generators or int(r['udp_server_processes'])!=servers or int(r['other_hot_processes'])>3 or int(r['build_processes'])>0)))
PYOVERLAP
)"
    if ! high_cpu="$(python3 - "$JOB/csv/process-${suffix}.csv" "$JOB/csv/client-${suffix}-*.csv" "$clients" "$client_end" <<'PYCPU'
import csv,glob,sys
groups={}
path,pattern,expected,end=sys.argv[1:]
clients=[list(csv.DictReader(open(p))) for p in sorted(glob.glob(pattern))]
starts=[max(float(group[i]['monotonic_s']) for group in clients) for i in range(min(map(len,clients)))
        if sum(int(float(group[i]['clients'])) for group in clients)==int(expected) and sum(int(float(group[i]['connected'])) for group in clients)==int(expected)]
start=min(starts) if starts else float('inf')
for r in csv.DictReader(open(path)):
    if r['role'].startswith('client') and start <= float(r['monotonic_s']) < float(end):
        key=(r['elapsed_s'],r['cpu']); groups[key]=groups.get(key,0)+float(r['cpu_pct_one_core'])
print(sum(v>=80 for v in groups.values()))
PYCPU
)"; then echo "CPU aggregation failed phase=$suffix" >&2; return 12; fi
    if ((server_status!=0 && server_status!=130 && server_status!=143)); then echo "server exit status=$server_status phase=$suffix" >&2; return 11; fi
    if ((high_cpu>0)); then return 10; fi
    if ((overlap>0)); then return 9; fi
    return "$client_status"
}

run_phase() {
    local clients="$1" processes="$2" base="$3" label="$4" attempt=1 status=0
    if (( ${#AVAILABLE_CPUS[@]} < processes + 2 )); then
        echo "need enough allowed CPUs for generators, servers, and sampler" >&2
        return 2
    fi
    while :; do
        wait_for_clean_host
        run_phase_once "$clients" "$processes" "$base" "$label" "$attempt" || status=$?
        if ((status==9)); then
            echo "INVALID_OVERLAP phase=$label attempt=$attempt; retrying" | tee -a "$JOB/logs/retries.log"
            ((attempt+=1)); status=0; ((attempt<=3)) || return 9; continue
        fi
        if ((status==10)); then
            local generator_cpu_count=$(( ${#AVAILABLE_CPUS[@]} - processes - 1 ))
            local max_clients=$((generator_cpu_count * 2))
            ((max_clients>clients)) && max_clients=$clients
            if ((GENERATOR_PROCESSES < max_clients)); then
                local next=$((GENERATOR_PROCESSES * 2)); ((next>max_clients)) && next=$max_clients
                echo "INVALID_GENERATOR_CPU phase=$label clients=$GENERATOR_PROCESSES; retrying with $next" | tee -a "$JOB/logs/retries.log"
                GENERATOR_PROCESSES=$next; ((attempt+=1)); status=0; ((attempt<=3)) || return 10; continue
            fi
            echo "INVALID_GENERATOR_CPU_LIMIT phase=$label clients=$GENERATOR_PROCESSES" | tee -a "$JOB/logs/retries.log"
            return 10
        fi
        return "$status"
    done
}

STATE_LOG="$JOB/logs/start-state-$(date +%Y%m%d-%H%M%S).log"
echo "START $(date -Is)" | tee "$STATE_LOG"
uptime | tee -a "$STATE_LOG"
awk '/MemAvailable:/ {print}' /proc/meminfo | tee -a "$STATE_LOG"
printf 'nofile_soft=%s nofile_hard=%s\n' "$(ulimit -Sn)" "$(ulimit -Hn)" | tee -a "$STATE_LOG"

if [[ "$RUN_LOAD" == 1 ]]; then
    if [[ "$ONLY_PHASE" == all || "$ONLY_PHASE" == 1000x1p ]]; then run_phase 1000 1 24000 1000x1p; fi
    if [[ "$ONLY_PHASE" == all || "$ONLY_PHASE" == 1000x${SERVER_PROCESSES_N}p ]]; then run_phase 1000 "$SERVER_PROCESSES_N" 26000 "1000x${SERVER_PROCESSES_N}p"; fi
    if [[ "$ONLY_PHASE" == all || "$ONLY_PHASE" == 5000x1p ]]; then run_phase 5000 1 24400 5000x1p; fi
    if [[ "$ONLY_PHASE" == all || "$ONLY_PHASE" == 5000x${SERVER_PROCESSES_N}p ]]; then run_phase 5000 "$SERVER_PROCESSES_N" 27000 "5000x${SERVER_PROCESSES_N}p"; fi
    if [[ "$ONLY_PHASE" == all || "$ONLY_PHASE" == 10000x1p ]]; then run_phase 10000 1 24800 10000x1p; fi
    if [[ "$ONLY_PHASE" == all || "$ONLY_PHASE" == 10000x${SERVER_PROCESSES_N}p ]]; then run_phase 10000 "$SERVER_PROCESSES_N" 28000 "10000x${SERVER_PROCESSES_N}p"; fi
fi

if [[ "$RUN_AGE" == 1 ]]; then
    age_port=25200
    for rtt in 30 80 150; do
        latency_ms="$(awk -v rtt="$rtt" 'BEGIN {printf "%.1f",rtt/2}')"
        for loss in 1 5; do
            label="age-rtt${rtt}-loss${loss}"
            age_attempt=1
            while :; do
                wait_for_clean_host
                suffix="${label}-attempt${age_attempt}"
                ZLINK_UDP_SIMULATOR_LATENCY_MS="$latency_ms" ZLINK_UDP_SIMULATOR_LOSS_PERCENT="$loss" \
                ZLINK_UDP_SERVER_METRICS="$JOB/csv/server-${suffix}.csv" \
                ZLINK_UDP_SERVER_AGE_CSV="$JOB/load-${suffix}-raw.csv" \
                    "$BUILD/zlink_udp_server" "$age_port" "$PROTOCOL" "$KEY" 60 >"$JOB/logs/server-${suffix}.log" 2>&1 & age_server=$!; ACTIVE_PIDS+=("$age_server")
                sleep 2
                "$BUILD/udp_load_client" --ports "127.0.0.1:$age_port" --clients 1 --duration 65 --ramp-seconds 1 \
                    --idle-percent 0 --hz20-percent 0 --hz60-percent 100 --unreliable-bytes 64 --reliable-bytes 256 --reliable-ms 1000 \
                    --sim-rtt-ms "$rtt" --sim-loss-percent "$loss" --csv "$JOB/csv/client-${suffix}.csv" \
                    >"$JOB/logs/client-${suffix}.log" 2>&1 & age_client=$!; ACTIVE_PIDS+=("$age_client")
                sample_processes "$label" "$JOB/csv/process-${suffix}.csv" 1 "${AVAILABLE_CPUS[${#AVAILABLE_CPUS[@]}-1]}" "$age_server" "$age_client" & age_sampler=$!; ACTIVE_PIDS+=("$age_sampler")
                client_status=0; wait "$age_client" || client_status=$?
                client_end="$(python3 -c 'import time; print(f"{time.monotonic():.9f}")')"
                forget_pid "$age_client"
                kill -INT "$age_server" 2>/dev/null || true
                server_status=0; wait "$age_server" || server_status=$?
                forget_pid "$age_server"
                wait "$age_sampler" || true; forget_pid "$age_sampler"
                ((client_status==0)) || exit "$client_status"
                ((server_status==0 || server_status==130 || server_status==143)) || { echo "age server exit status=$server_status phase=$suffix" >&2; exit 11; }
                overlap="$(python3 - "$JOB/csv/process-${suffix}.csv" "$client_end" <<'PYAGE'
import csv,sys
end=float(sys.argv[2]); rows=list(csv.DictReader(open(sys.argv[1])))
print(sum(1 for r in rows if float(r['monotonic_s'])<end and (int(r['cc1plus'])>0 or int(r['ctest'])>0 or int(r['udp_load_client'])!=1 or int(r['udp_server_processes'])!=1 or int(r['other_hot_processes'])>3 or int(r['build_processes'])>0)))
PYAGE
)"
                if ((overlap>0)); then
                    echo "INVALID_AGE_OVERLAP phase=$label attempt=$age_attempt; retrying" | tee -a "$JOB/logs/retries.log"
                    ((age_attempt+=1)); ((age_attempt<=3)) || exit 9
                    continue
                fi
                python3 "$ROOT/tests/load/summarize.py" "$JOB/load-${suffix}-raw.csv" "$JOB/load-${label}.csv" age "$rtt" "$loss" "$client_end" "$JOB/csv/client-${suffix}.csv"
                break
            done
            ((age_port+=1))
        done
    done
fi

echo "END $(date -Is)" | tee -a "$STATE_LOG"
