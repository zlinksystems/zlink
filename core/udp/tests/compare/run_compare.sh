#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Run: bash core/udp/tests/compare/run_compare.sh OUTPUT_DIR
# Set ZLINK_COMPARE_UDP_ONLY=1 to measure only UDP.
set -euo pipefail
if [[ ${ZLINK_COMPARE_IN_DOCKER:-0} != 1 ]]; then
    if [[ $# != 1 ]]; then
        echo "usage: bash $0 OUTPUT_DIR" >&2
        exit 64
    fi
    WT=$(cd "$(dirname "$0")/../../../../.." && pwd)
    JOB=$1
    mkdir -p "$JOB"
    printf 'run,timestamp_utc,monotonic_s,phase,load1,load5,load15,cc1plus_count,ctest_count\n' > "$JOB/host_metrics.csv"
    host_metrics() {
        while :; do
            read -r load1 load5 load15 _ < /proc/loadavg
            mono=$(cut -d' ' -f1 /proc/uptime)
            cc1plus=$(ps -eo comm= | awk '$1 == "cc1plus" { n++ } END { print n+0 }')
            ctest=$(ps -eo comm= | awk '$1 == "ctest" { n++ } END { print n+0 }')
            printf '1,%s,%s,running,%s,%s,%s,%s,%s\n' "$(date -u +%Y-%m-%dT%H:%M:%S%:z)" \
                "$mono" "$load1" "$load5" "$load15" "$cc1plus" "$ctest" >> "$JOB/host_metrics.csv"
            sleep 1
        done
    }
    host_metrics &
    metrics_pid=$!
    finish_metrics() { kill "$metrics_pid" 2>/dev/null || true; wait "$metrics_pid" 2>/dev/null || true; }
    trap finish_metrics EXIT
    docker run --rm --cap-add NET_ADMIN -e ZLINK_COMPARE_IN_DOCKER=1 \
        -e ZLINK_COMPARE_UDP_ONLY="${ZLINK_COMPARE_UDP_ONLY:-0}" \
        -e ZLINK_COMPARE_RTT_MS="${ZLINK_COMPARE_RTT_MS:-}" \
        -e ZLINK_COMPARE_LOSS_PERCENT="${ZLINK_COMPARE_LOSS_PERCENT:-}" \
        -v "$WT:/src" -v "$JOB:/out" ubuntu:24.04 bash /src/core/udp/tests/compare/run_compare.sh
    exit $?
fi
apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq build-essential cmake python3 iproute2 iputils-ping libssl-dev
SRC=/src/core/udp
BUILD=/tmp/zlink-udp-build
cmake -S "$SRC" -B "$BUILD" -DZLINK_UDP_CRYPTO=sodium -DZLINK_UDP_CROSS_CHILD=ON -DCMAKE_BUILD_TYPE=Release >/out/build-configure.log
cmake --build "$BUILD" --target zlink_udp_server udp_load_client -j8 >/out/build.log
transports=(udp)
if [[ ${ZLINK_COMPARE_UDP_ONLY:-0} != 1 ]]; then
    transports=(tcp udp)
    g++ -O2 -std=c++17 -pthread "$SRC/tests/compare/tcp_age.cpp" -o /tmp/tcp_age
fi
printf 'rtt_ms,loss_percent,ping_samples,ping_avg_ms,ping_min_ms,ping_max_ms\n' > /out/ping.csv
printf 'rtt_ms,loss_percent,transport,p50_us,p95_us,p99_us,samples\n' > /out/measurements.csv
: > /out/scenarios.log
read -r -a rtts <<< "${ZLINK_COMPARE_RTT_MS:-30 80 150}"
read -r -a losses <<< "${ZLINK_COMPARE_LOSS_PERCENT:-1 5}"
for rtt in "${rtts[@]}"; do
  for loss in "${losses[@]}"; do
    tc qdisc del dev lo root 2>/dev/null || true
    tc qdisc add dev lo root netem delay "$((rtt / 2))ms" loss "${loss}%"
    ping -n -c 5 -i 0.2 127.0.0.1 >"/out/ping_rtt${rtt}_loss${loss}.txt"
    python3 - "$rtt" "$loss" "/out/ping_rtt${rtt}_loss${loss}.txt" >> /out/ping.csv <<'PY'
import re,sys
rtt,loss,path=sys.argv[1:]
s=open(path).read()
m=re.search(r'rtt min/avg/max/(?:mdev|stddev) = ([0-9.]+)/([0-9.]+)/([0-9.]+)',s)
if not m: raise SystemExit('ping RTT summary not found: '+path)
print(f'{rtt},{loss},5,{m[2]},{m[1]},{m[3]}')
PY
    for transport in "${transports[@]}"; do
      tag="rtt${rtt}_loss${loss}_${transport}"
      if [[ $transport == tcp ]]; then
        /tmp/tcp_age server 127.0.0.1 41000 "/out/${tag}_age.csv" >"/out/${tag}_server.log" 2>&1 & server_pid=$!
        sleep 0.2
        /tmp/tcp_age client 127.0.0.1 41000 "/out/${tag}_end_us.txt" >"/out/${tag}_client.log" 2>&1
      else
        ZLINK_UDP_SERVER_AGE_CSV="/out/${tag}_age.csv" "$BUILD/zlink_udp_server" 41001 0x11223344556677 0000000000000000000000000000000000000000000000000000000000000000 60 >"/out/${tag}_server.log" 2>&1 & server_pid=$!
        sleep 0.2
        "$BUILD/udp_load_client" --ports 127.0.0.1:41001 --clients 1 --duration 60 --ramp-seconds 0 --idle-percent 0 --hz20-percent 0 --hz60-percent 100 --csv "/out/${tag}_load.csv" --age-raw-csv "/out/${tag}_client_age.csv" --unreliable-bytes 64 --reliable-bytes 8 --reliable-ms 1000 --sim-rtt-ms 0 --sim-loss-percent 0 >"/out/${tag}_client.log" 2>&1
        kill -TERM "$server_pid"
        # The server handles SIGTERM and exits with status 0. With set -e, wait
        # aborts the run if shutdown fails, before the age CSV is processed.
        wait "$server_pid"
        server_pid=
        # The prototype server retains a disconnected netcode client until timeout; exclude ticks after the 60 s client run.
        python3 - "/out/${tag}_age.csv" <<'PY'
import csv,sys
p=sys.argv[1]
with open(p,newline='') as f: rows=list(csv.DictReader(f))
with open(p,'w',newline='') as f:
 w=csv.DictWriter(f,fieldnames=['elapsed_s','monotonic_s','port','client_index','state_age_us']); w.writeheader()
 w.writerows(r for r in rows if float(r['elapsed_s']) <= 60.0)
PY
      fi
      if [[ -n ${server_pid:-} ]]; then wait "$server_pid"; fi
      if [[ $transport == tcp ]]; then
        python3 - "/out/${tag}_age.csv" "/out/${tag}_end_us.txt" <<'PY'
import csv,sys
path,end_path=sys.argv[1:]
end_us=int(open(end_path).read())
with open(path,newline='') as f: rows=list(csv.DictReader(f))
with open(path,'w',newline='') as f:
 w=csv.DictWriter(f,fieldnames=['elapsed_s','monotonic_s','state_age_us']); w.writeheader()
 w.writerows(r for r in rows if float(r['monotonic_s'])*1e6 <= end_us)
PY
      fi
      python3 - "$tag" "/out/${tag}_age.csv" >> /out/measurements.csv <<'PY'
import csv,sys
tag,path=sys.argv[1:]
values=[]
with open(path,newline='') as f:
 for row in csv.DictReader(f): values.append(float(row['state_age_us']))
values.sort()
if not values: raise SystemExit('no age samples: '+path)
def q(p): return values[max(0, int((len(values)-1)*p+0.5))]
condition,transport=tag.rsplit('_',1)
rtt=int(condition.split('_')[0][3:]); loss=int(condition.split('_')[1][4:])
print(f'{rtt},{loss},{transport},{q(.50):.0f},{q(.95):.0f},{q(.99):.0f},{len(values)}')
PY
      echo "$tag complete" >> /out/scenarios.log
    done
    tc qdisc del dev lo root
  done
done
cp /out/measurements.csv /out/raw_age_summary.csv
printf 'loopback qdisc netem delay RTT/2 in each egress direction; ping to 127.0.0.1 verified applied RTT; simulator disabled\n' > /out/netem.txt
