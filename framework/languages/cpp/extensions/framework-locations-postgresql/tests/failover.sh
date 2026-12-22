#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
set -euo pipefail

container=${1:?Usage: failover.sh POSTGRES_CONTAINER TEST_BINARY}
test_binary=${2:?Usage: failover.sh POSTGRES_CONTAINER TEST_BINARY}
# The test-postgres action publishes these two container ports for a failover pair.
primary_port=35432
standby_port=35433
replica_name=failover_standby

run_db() { docker exec -u postgres "$container" "$@"; }
sql() { run_db psql -XqAt -v ON_ERROR_STOP=1 -p "$primary_port" -d postgres -c "$1"; }
control=$(mktemp -d)
data=$(run_db mktemp -d)
primary_data=$data/primary
standby_data=$data/standby
test_pid=
cleanup() {
    if [[ -n $test_pid ]]; then
        kill "$test_pid" 2>/dev/null || true
        wait "$test_pid" 2>/dev/null || true
    fi
    run_db pg_ctl -D "$standby_data" -m immediate -w stop >/dev/null 2>&1 || true
    run_db pg_ctl -D "$primary_data" -m immediate -w stop >/dev/null 2>&1 || true
    run_db rm -rf "$data"
    rm -r "$control"
}
trap cleanup EXIT

# Connect through the published ports: Docker Desktop does not route the container address to the host.
published() { docker port "$container" "$1/tcp" | head -n 1; }
primary_address=$(published "$primary_port")
standby_address=$(published "$standby_port")
password=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
run_db sh -c 'printf "%s\n" "$1" > "$2"' sh "$password" "$data/password"
run_db initdb -D "$primary_data" -A scram-sha-256 --auth-local=trust --pwfile="$data/password"
run_db sh -c 'printf "\nhost all all all scram-sha-256\n" >> "$1/pg_hba.conf"' sh "$primary_data"
run_db pg_ctl -D "$primary_data" -l "$data/primary.log" -o "-p $primary_port -c listen_addresses=*" -w start
run_db pg_basebackup -R -d "host=127.0.0.1 port=$primary_port user=postgres password=$password application_name=$replica_name" -D "$standby_data"
run_db pg_ctl -D "$standby_data" -l "$data/standby.log" -o "-p $standby_port -c listen_addresses=*" -w start
sql "ALTER SYSTEM SET synchronous_commit = 'remote_apply'"
sql "ALTER SYSTEM SET synchronous_standby_names = '$replica_name'"
sql 'SELECT pg_reload_conf()'

wait_until() {
    local attempt
    for ((attempt=0; attempt<100; ++attempt)); do
        "$@" && return 0
        if [[ -n $test_pid ]] && ! kill -0 "$test_pid" 2>/dev/null; then
            echo "Failover test exited while waiting for $*" >&2
            return 1
        fi
        sleep .1
    done
    echo "Timed out waiting for $*" >&2
    return 1
}
replica_is_synchronous() {
    [[ $(sql "SELECT sync_state FROM pg_stat_replication WHERE application_name='$replica_name'") == sync ]]
}
commit_waits_for_replica() {
    [[ $(sql "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event='SyncRep' AND query='COMMIT')") == t ]]
}
wait_until replica_is_synchronous

export ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING="host=${primary_address%:*} port=${primary_address##*:} dbname=postgres user=postgres password=$password"
export ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING="host=${standby_address%:*} port=${standby_address##*:} dbname=postgres user=postgres password=$password"
export ZLINK_POSTGRESQL_FAILOVER_TEST=1
export ZLINK_POSTGRESQL_FAILOVER_CONTROL_DIR=$control
"$test_binary" --gtest_filter='PostgreSqlFailover.SynchronousCommitAndPromotion' &
test_pid=$!
wait_until test -f "$control/stop-standby"
run_db pg_ctl -D "$standby_data" -m fast -w stop
touch "$control/standby-stopped"
wait_until test -f "$control/await-commit"
wait_until commit_waits_for_replica
run_db pg_ctl -D "$primary_data" -m immediate -w stop
run_db pg_ctl -D "$standby_data" -l "$data/standby.log" -o "-p $standby_port -c listen_addresses=*" -w start
run_db pg_ctl -D "$standby_data" -w promote
touch "$control/standby-promoted"
wait "$test_pid"
test_pid=
