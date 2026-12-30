#!/usr/bin/env bash
# Set ZLINK_POSTGRESQL_FAILOVER_CONTROL to this executable to run PostgresqlFailoverTests.
# ZLINK_POSTGRESQL_FAILOVER_CLUSTER is the complete cluster name passed by the test.
# reset prints two loopback connection strings (primary first), and destroy removes the pair.
set -euo pipefail

cluster=${ZLINK_POSTGRESQL_FAILOVER_CLUSTER:?Set the cluster name}
[[ "$cluster" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]*$ ]]
primary="$cluster-primary"
standby="$cluster-standby"
image=postgres:18
password=zlink-failover-test

query() {
    local node=$1 sql=$2
    docker exec -e PGPASSWORD="$password" "$node" psql -X -h 127.0.0.1 -U postgres \
        -v ON_ERROR_STOP=1 -Atc "$sql"
}

wait_for() {
    local node=$1 sql=$2 expected=$3
    for ((attempt=0; attempt<120; attempt++)); do
        if [[ "$(query "$node" "$sql" 2>/dev/null)" == "$expected" ]]; then
            return
        fi
        sleep 0.25
    done
    docker logs "$node" >&2
    return 1
}

connection_string() {
    local port
    port=$(docker port "$1" 5432/tcp)
    printf 'Host=127.0.0.1;Port=%s;Username=postgres;Password=%s;SSL Mode=Disable\n' "${port##*:}" "$password"
}

destroy() {
    docker rm -fv "$standby" "$primary" >/dev/null 2>&1 || true
    docker network rm "$cluster" >/dev/null 2>&1 || true
}

reset() {
    destroy
    docker network create "$cluster" >/dev/null
    "$(dirname "$0")/../../../../../../scripts/run-test-container.sh" -d --name "$primary" --network "$cluster" --publish 127.0.0.1::5432 \
        --tmpfs /var/lib/postgresql \
        -e POSTGRES_PASSWORD="$password" "$image" -c synchronous_commit=remote_apply >/dev/null
    wait_for "$primary" 'SELECT NOT pg_is_in_recovery()' t
    docker exec "$primary" bash -ec '
        echo "host replication postgres all scram-sha-256" >> "$PGDATA/pg_hba.conf"
    '
    query "$primary" 'SELECT pg_reload_conf()' >/dev/null
    "$(dirname "$0")/../../../../../../scripts/run-test-container.sh" -d --name "$standby" --network "$cluster" --publish 127.0.0.1::5432 \
        --tmpfs /var/lib/postgresql \
        -e REPLICATION_PRIMARY="$primary" -e PGPASSWORD="$password" --entrypoint bash "$image" -ec '
            install -d -o postgres -g postgres -m 0700 "$PGDATA"
            gosu postgres pg_basebackup -D "$PGDATA" -X stream -R --checkpoint=fast \
                -d "host=$REPLICATION_PRIMARY user=postgres application_name=zlink_sync password=$PGPASSWORD"
            exec gosu postgres postgres -c listen_addresses="*" -c synchronous_commit=remote_apply
        ' >/dev/null
    wait_for "$standby" 'SELECT pg_is_in_recovery()' t
    query "$primary" "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (zlink_sync)'" >/dev/null
    query "$primary" 'SELECT pg_reload_conf()' >/dev/null
    wait_for "$primary" "SELECT sync_state FROM pg_stat_replication WHERE application_name='zlink_sync'" sync
    connection_string "$primary"
    connection_string "$standby"
}

case ${1:-} in
    reset) reset ;;
    destroy) destroy ;;
    stop-primary) docker kill "$primary" >/dev/null ;;
    pause-standby)
        query "$standby" 'SELECT pg_wal_replay_pause()' >/dev/null
        wait_for "$standby" 'SELECT pg_get_wal_replay_pause_state()' paused
        ;;
    disconnect-standby)
        docker stop "$standby" >/dev/null
        wait_for "$primary" 'SELECT count(*) FROM pg_stat_replication' 0
        ;;
    promote-standby)
        query "$standby" 'SELECT pg_wal_replay_resume()' >/dev/null
        docker exec --user postgres "$standby" bash -ec 'pg_ctl -D "$PGDATA" promote -w' >/dev/null
        wait_for "$standby" 'SELECT NOT pg_is_in_recovery()' t
        ;;
    *) echo "Unknown PostgreSQL failover control command." >&2; exit 2 ;;
esac
